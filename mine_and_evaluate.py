"""
Mine the CFD  zip -> city, state  two ways and score violation-detection
quality against ground truth, directly over the ClickHouse table filled
by the Kafka consumer.

STATIC detector:
  Mine the "pattern tableau" (Golab/Karloff/Korn/Srivastava, "Data Auditor:
  Exploring Data Quality and Semantics using Pattern Tableaux", VLDB 2010 /
  "Discovering Data Quality Rules", VLDB 2008) ONCE from the first 20% of
  the stream (training window), freeze it, and apply it unchanged to every
  later record.

ADAPTIVE detector:
  Re-mine the same pattern tableau every WINDOW records using only the
  CURRENT window's data (not the whole history), so it re-learns the
  dominant zip->city,state mapping as soon as the reference data drifts.

For both detectors, a record is flagged as a VIOLATION if its (city,state)
disagrees with the mined mapping for its zip (mined mapping = most frequent
(city,state) pair for that zip within the relevant window, i.e. the
pattern-tableau "pattern" for that zip with support >= MIN_SUPPORT).

We then compare flags against the ground-truth labels written by
generate_stream.py:
  - is_true_violation=1  -> a real injected DQ error (garbage city)
  - is_drift_record=1    -> a legitimate reference-data update, NOT an error
  - both 0               -> a clean, conforming record

Metrics per detector: precision/recall/F1 on true-violation detection,
plus false positives specifically caused by drift records (the key
contrast the paper's "conditional"/contextual framing predicts: a frozen
rule treats legitimate drift as noise, while a rule that is periodically
re-mined from recent data adapts and stops flagging it).
"""
import sys

import clickhouse_connect

DB = "dq_streaming_cfd"
WINDOW = 6000
MIN_SUPPORT = 0.6  # pattern tableau: mapping must cover >=60% of the zip's rows in-window


def mine_mapping(client, where_clause):
    """Return {zip: (city, state)} = dominant (city,state) per zip meeting MIN_SUPPORT."""
    q = f"""
        SELECT zip, city, state, cnt, total, cnt/total AS support
        FROM (
            SELECT zip, city, state, count() AS cnt,
                   sum(count()) OVER (PARTITION BY zip) AS total
            FROM {DB}.orders
            WHERE {where_clause}
            GROUP BY zip, city, state
        )
        WHERE support >= {MIN_SUPPORT}
        ORDER BY zip, cnt DESC
    """
    rows = client.query(q).result_rows
    mapping = {}
    for zip_, city, state, cnt, total, support in rows:
        if zip_ not in mapping:  # first row per zip = highest support (ORDER BY cnt DESC)
            mapping[zip_] = (city, state)
    return mapping


def score(records, mapping):
    tp = fp = fn = tn = 0
    fp_from_drift = 0
    fp_from_unknown_zip = 0
    for (zip_, city, state, is_true_violation, is_drift_record) in records:
        expected = mapping.get(zip_)
        flagged = expected is not None and (city, state) != expected
        if is_true_violation:
            if flagged:
                tp += 1
            else:
                fn += 1
        else:
            if flagged:
                fp += 1
                if is_drift_record:
                    fp_from_drift += 1
                else:
                    fp_from_unknown_zip += 1
            else:
                tn += 1
    precision = tp / (tp + fp) if (tp + fp) else float("nan")
    recall = tp / (tp + fn) if (tp + fn) else float("nan")
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) and precision == precision and recall == recall and (precision + recall) > 0 else float("nan")
    return dict(tp=tp, fp=fp, fn=fn, tn=tn, precision=precision, recall=recall, f1=f1,
                fp_from_drift=fp_from_drift, fp_from_unknown_zip=fp_from_unknown_zip)


def fetch_window(client, lo, hi):
    q = f"""
        SELECT zip, city, state, is_true_violation, is_drift_record
        FROM {DB}.orders WHERE id >= {lo} AND id < {hi} ORDER BY id
    """
    return client.query(q).result_rows


def main():
    client = clickhouse_connect.get_client(host="localhost", port=8123)
    total = client.query(f"SELECT count() FROM {DB}.orders").result_rows[0][0]
    print(f"Total rows in {DB}.orders: {total}")

    train_end = int(total * 0.2)
    static_mapping = mine_mapping(client, f"id < {train_end}")
    print(f"\n[STATIC] mined {len(static_mapping)} zip patterns from id<{train_end} (frozen forever)")

    # Evaluate STATIC detector on everything AFTER the training window.
    eval_records = fetch_window(client, train_end, total)
    static_scores = score(eval_records, static_mapping)
    print(f"[STATIC] eval on {len(eval_records)} post-training records: {static_scores}")

    # ADAPTIVE detector: re-mine per WINDOW using only that window's data,
    # evaluate each window with the mapping mined from thqt SAME window,
    # (i.e. "continuous re-mining": fresh rules keep pace with reality).
    adaptive_totals = dict(tp=0, fp=0, fn=0, tn=0, fp_from_drift=0, fp_from_unknown_zip=0)
    win_start = train_end
    windows_detail = []
    while win_start < total:
        win_end = min(win_start + WINDOW, total)
        window_mapping = mine_mapping(client, f"id >= {win_start} AND id < {win_end}")
        window_records = fetch_window(client, win_start, win_end)
        s = score(window_records, window_mapping)
        windows_detail.append((win_start, win_end, len(window_mapping), s))
        for k in adaptive_totals:
            adaptive_totals[k] += s[k]
        win_start = win_end

    tp, fp, fn = adaptive_totals["tp"], adaptive_totals["fp"], adaptive_totals["fn"]
    precision = tp / (tp + fp) if (tp + fp) else float("nan")
    recall = tp / (tp + fn) if (tp + fn) else float("nan")
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else float("nan")
    adaptive_totals["precision"] = precision
    adaptive_totals["recall"] = recall
    adaptive_totals["f1"] = f1
    print(f"\n[ADAPTIVE] re-mined every {WINDOW} records, evaluated per-window then summed:")
    for (lo, hi, n_patterns, s) in windows_detail:
        print(f"  window [{lo},{hi}) patterns={n_patterns} tp={s['tp']} fp={s['fp']} "
              f"(drift-caused={s['fp_from_drift']}) fn={s['fn']} precision={s['precision']:.3f} recall={s['recall']:.3f}")
    print(f"[ADAPTIVE] totals across post-training windows: {adaptive_totals}")

    print("\n=== SUMMARY (post-training-window evaluation, same records for both) ===")
    print(f"STATIC   : precision={static_scores['precision']:.3f} recall={static_scores['recall']:.3f} "
          f"f1={static_scores['f1']:.3f}  FP={static_scores['fp']} (of which drift-caused={static_scores['fp_from_drift']})")
    print(f"ADAPTIVE : precision={precision:.3f} recall={recall:.3f} f1={f1:.3f}  "
          f"FP={fp} (of which drift-caused={adaptive_totals['fp_from_drift']})")

    # --- Honest, lagged variant: a true streaming detector cannot mine a
    # window and evaluate on the SAME window (that's mining from the future
    # relative to arrival order within it). Re-run ADAPTIVE using the
    # mapping mined from the PREVIOUS window to evaluate the CURRENT one,
    # which is what a real continuously-re-mined monitor would do.
    print("\n[ADAPTIVE-LAGGED] mapping mined from window i-1, applied to window i:")
    lagged_totals = dict(tp=0, fp=0, fn=0, tn=0, fp_from_drift=0, fp_from_unknown_zip=0)
    prev_mapping = static_mapping  # bootstrap: first lagged window uses the static/training mapping
    win_start = train_end
    while win_start < total:
        win_end = min(win_start + WINDOW, total)
        window_records = fetch_window(client, win_start, win_end)
        s = score(window_records, prev_mapping)
        print(f"  window [{win_start},{win_end}) using PREVIOUS window's mapping: "
              f"tp={s['tp']} fp={s['fp']} (drift-caused={s['fp_from_drift']}) fn={s['fn']} "
              f"precision={s['precision']:.3f} recall={s['recall']:.3f}")
        for k in lagged_totals:
            lagged_totals[k] += s[k]
        # now mine THIS window's mapping to use for the NEXT window
        prev_mapping = mine_mapping(client, f"id >= {win_start} AND id < {win_end}")
        win_start = win_end

    ltp, lfp, lfn = lagged_totals["tp"], lagged_totals["fp"], lagged_totals["fn"]
    lprecision = ltp / (ltp + lfp) if (ltp + lfp) else float("nan")
    lrecall = ltp / (ltp + lfn) if (ltp + lfn) else float("nan")
    lf1 = 2 * lprecision * lrecall / (lprecision + lrecall) if (lprecision + lrecall) else float("nan")
    print(f"[ADAPTIVE-LAGGED] totals: precision={lprecision:.3f} recall={lrecall:.3f} f1={lf1:.3f} "
          f"FP={lfp} (of which drift-caused={lagged_totals['fp_from_drift']})")

    print("\n=== FINAL THREE-WAY SUMMARY ===")
    print(f"STATIC          : precision={static_scores['precision']:.3f} recall={static_scores['recall']:.3f} FP={static_scores['fp']}")
    print(f"ADAPTIVE (oracle, same-window): precision={precision:.3f} recall={recall:.3f} FP={fp}")
    print(f"ADAPTIVE-LAGGED (realistic)   : precision={lprecision:.3f} recall={lrecall:.3f} FP={lfp}")


if __name__ == "__main__":
    main()
