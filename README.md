# Streaming CFD Discovery & Monitoring: Static vs. Adaptive Rule Mining

A weekend prototype inspired by Dr. Lukasz Golab's (University of Waterloo,
Data Systems Group) work on data-quality rule discovery and monitoring over
dynamic/temporal data.

## Motivation & the papers behind it

Dr. Golab's group has a long line of work on automatically discovering and
applying contextual data-quality rules instead of hand-written ones:

- Golab, Karloff, Korn, Srivastava, **"Discovering Data Quality Rules"**,
  *PVLDB* 1(1), 2008 — mines **Conditional Functional Dependencies (CFDs)**
  (functional dependencies that only hold over part of a relation) and flags
  the records that violate them.
- Golab, Karloff, Korn, Srivastava, **"Data Auditor: Exploring Data Quality
  and Semantics using Pattern Tableaux"**, *PVLDB* 3(2), 2010 — introduces
  **pattern tableaux**: instead of asking "does this FD hold everywhere?",
  find the *subset* of the data (a "pattern") over which it holds with high
  confidence/support, and use that to separate conformant from
  non-conformant records.
- Golab, Karloff, Korn, Saha, Srivastava, **"Sequential Dependencies"**,
  *VLDB* 2009, and the related **"Data Quality for Temporal Streams"**
  line of work — frame data-quality checking as a problem over *streams*
  that evolve over time, where the "ideal" model of the data has to be
  re-estimated as the stream drifts, rather than fixed once.

The common real-world problem these three papers point at, and the one I
hit constantly running Airflow→ClickHouse pipelines at Mediana: **reference
data drifts**. A mapping that was a valid, 100%-confidence functional
dependency last month (e.g. postal-code → city, SKU → category, device-id →
firmware-version) silently changes — a vendor re-zones delivery regions, a
new partner feed joins with a different taxonomy, a schema gets a one-time
backfill. A **frozen** validation rule written once at pipeline-launch time
then does one of two bad things: it keeps blocking perfectly legitimate new
data as "violations" (alert fatigue, on-call pages for nothing), or someone
disables the check entirely out of frustration and *real* errors slip
through unnoticed. This project builds a small, real, measured comparison of
a **static (mine-once, freeze-forever)** rule against a **continuously
re-mined (adaptive)** rule, over a Kafka→ClickHouse pipeline, to see exactly
how large that cost is and whether re-mining actually fixes it.

## What the project does

1. **Generates a synthetic, labeled order stream** (60,000 records) with an
   embedded CFD `zip -> city, state`. The CFD is 100% valid in "Phase 1"
   (first 40% of the stream). In "Phase 2" (40–70%), 6 of 20 zip codes get
   **silently remapped** to new (city, state) values — simulating a
   legitimate reference-data update, *not* an error. In "Phase 3" (70–100%),
   the new mapping is simply the new normal. Independently of phase, ~3% of
   all records get a genuinely **dirty** city value injected (garbage
   string) — these are always true data-quality violations, in every phase.
   Every record carries ground-truth labels (`is_true_violation`,
   `is_drift_record`) used only for scoring, never for detection.
2. **Streams the records through Kafka** (topic `tahamiri-dq-streaming-cfd`)
   and a consumer loads them into **ClickHouse** (`dq_streaming_cfd.orders`),
   simulating a real ingestion pipeline.
3. **Mines a pattern tableau** for the CFD `zip -> city, state` directly in
   SQL: for each zip, find the `(city, state)` pair with the highest support
   (fraction of that zip's rows it covers) within a window, keep it if
   support ≥ 0.6 — this *is* the pattern-tableau idea from the Data Auditor
   paper, implemented as a `GROUP BY` + windowed `count()`.
4. Compares **three monitoring strategies**, scored against ground truth on
   identical held-out records:
   - **STATIC**: mine the tableau once from the first 20% of the stream
     (pure Phase 1, no drift yet), freeze it, apply unchanged to everything
     after.
   - **ADAPTIVE (oracle)**: re-mine the tableau fresh from each 6,000-record
     window and evaluate violations on *that same window* — an optimistic
     upper bound (the monitor "sees" the whole window before scoring it).
   - **ADAPTIVE-LAGGED (realistic)**: re-mine the tableau from window *i-1*
     and apply it to window *i* — what a real streaming monitor can
     actually do (it can only have learned from data it has already seen).

## Architecture

```
generate_stream.py  →  stream.jsonl (60k labeled records, 3 phases)
        │
        ▼
produce.py  →  Kafka topic "tahamiri-dq-streaming-cfd"  (own topic, shared broker)
        │
        ▼
consume_to_clickhouse.py  →  ClickHouse DB "dq_streaming_cfd", table "orders"
        │                     (own database, shared ClickHouse server)
        ▼
mine_and_evaluate.py  →  SQL-based pattern-tableau mining (GROUP BY + support)
                          + precision/recall/F1 scoring vs ground truth
                          for STATIC / ADAPTIVE / ADAPTIVE-LAGGED
```

Kafka and ClickHouse containers are shared dev infrastructure already
running on the host (`kafka`, `clickhouse`, both `--network host`), reused
via `localhost:9092` / `localhost:8123`. This project uses its own Kafka
topic prefix and its own ClickHouse database — no shared table/topic names.

## Running it

```bash
python3 -m venv venv && ./venv/bin/pip install kafka-python clickhouse-connect

./venv/bin/python generate_stream.py 60000 stream.jsonl
./venv/bin/python produce.py stream.jsonl
./venv/bin/python consume_to_clickhouse.py
./venv/bin/python mine_and_evaluate.py
```

## Actual results (real run, 60,000 records, 2026-12-31)

Training window: first 12,000 records (20%, pure Phase 1). Evaluation:
the remaining 48,000 records, scored identically for all three strategies.
Window size for re-mining: 6,000 records.

| Strategy                         | Precision | Recall | False positives | Notes |
|-----------------------------------|----------:|-------:|-----------------:|-------|
| **STATIC** (mine once, frozen)    | 0.125     | 1.000  | 10,491           | Every one of the 10,491 FPs is a drift record wrongly flagged as an error |
| **ADAPTIVE (oracle, same-window)**| 1.000     | 1.000  | 0                | Upper bound — re-mines and scores the same window |
| **ADAPTIVE-LAGGED (realistic)**   | 0.469     | 1.000  | 1,696            | All 1,696 FPs land in exactly ONE window: [24000, 30000), the window immediately following the start of drift at record 24,000 |

Raw console output of the actual run is saved in `run_output.txt` in this
repo.

**Key finding**: recall is 1.0 in every strategy (all 1,500 genuinely dirty
records get caught regardless, since garbage city strings never match any
mined pattern). The entire story is in **precision**. A frozen rule drowns
real alerts in an 8:1 noise-to-signal ratio once reference data drifts
(10,491 false alarms vs. 1,500 real ones). A monitor that re-mines from the
*immediately preceding* window recovers almost all of that precision
(0.469 vs 0.125) and, critically, **self-heals within exactly one window**
— the false-positive spike is isolated entirely to the single window that
straddles the drift boundary, then drops back to zero false positives for
every subsequent window as the mined pattern catches up with reality.

## Honesty note

- This is a **simplified single-LHS/single-RHS pattern tableau** (`zip ->
  city, state`), not a general CFD/OFD discovery engine. The real papers
  discover arbitrary minimal CFDs over many candidate attribute subsets with
  pruning (lattice search); this project fixes the one dependency and mines
  its pattern directly via `GROUP BY`, trading generality for something
  buildable and measurable in a weekend.
- The synthetic drift (6 of 20 zips remapped at a fixed point) is a clean,
  controlled injection, not real-world messy drift (e.g. gradual drift,
  partial/inconsistent updates, multiple concurrent attribute drifts). Real
  reference-data drift is rarely this discrete.
- "Support ≥ 0.6" and "window = 6,000 records" are fixed constants I picked
  for this run, not tuned/validated against a held-out configuration space —
  the real papers study threshold sensitivity and cost-based tuning in more
  depth.
- The ADAPTIVE (oracle) number is explicitly flagged as optimistic (mines
  and scores the same window) and is NOT the headline comparison — the
  ADAPTIVE-LAGGED number is the fair, deployable one, and it's the one
  reported in the email/outreach.
- No formal CFD minimality/soundness proofs, axiomatization, or candidate
  pruning — this is a measurement of the *detection quality trade-off*
  between freezing vs. re-mining rules, not a new discovery algorithm.
