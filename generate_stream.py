"""
Generates a synthetic order stream embodying a conditional functional
dependency (CFD): zip -> city, state  (holds within each "region era", but
the mapping for a subset of zips changes partway through the stream to
simulate real-world reference-data drift, e.g. postal boundary redraws,
courier re-zoning, M&A of two regional datasets, etc.)

Each record also may be independently injected as a *true data-quality
violation* (a typo/garbage city for an otherwise-valid zip), unrelated to
the drift. Ground truth labels are attached so we can score detectors
without peeking.

Stream phases (total N records):
  Phase 1 [0, N*0.4)   : 20 "legacy" zips -> fixed city/state mapping.
  Phase 2 [N*0.4, N*0.7): legacy mapping continues, but 6 of the 20 zips
                          get silently RE-MAPPED to new city names (legit
                          reference-data drift -- these are NOT errors).
  Phase 3 [N*0.7, N)   : drift is now the norm; old mapping is gone.

Independent of phase, ~3% of records in all phases get a genuinely dirty
city value (random garbage) injected -- these ARE true DQ violations in
every phase and should always be flagged.
"""
import json
import random
import sys

random.seed(42)

N = int(sys.argv[1]) if len(sys.argv) > 1 else 60000
OUT = sys.argv[2] if len(sys.argv) > 2 else "stream.jsonl"

LEGACY_ZIPS = [f"Z{i:03d}" for i in range(20)]
STATES = ["ON", "QC", "BC", "AB", "NS"]
LEGACY_CITY = {z: f"LegacyCity{i%7}" for i, z in enumerate(LEGACY_ZIPS)}
LEGACY_STATE = {z: STATES[i % len(STATES)] for i, z in enumerate(LEGACY_ZIPS)}

DRIFTED_ZIPS = LEGACY_ZIPS[:6]  # these get remapped in phase 2/3
NEW_CITY = {z: f"NewCity{i}" for i, z in enumerate(DRIFTED_ZIPS)}
NEW_STATE = {z: STATES[(i + 2) % len(STATES)] for i, z in enumerate(DRIFTED_ZIPS)}

GARBAGE_CITIES = ["###ERR", "", "null", "UNKNOWN_9x", "12345", "N/A"]

PRODUCT_CATS = ["electronics", "grocery", "apparel", "toys", "books"]


def record_for_phase(i, phase):
    zip_ = random.choice(LEGACY_ZIPS)
    if phase == 1:
        city, state = LEGACY_CITY[zip_], LEGACY_STATE[zip_]
    elif phase == 2:
        if zip_ in DRIFTED_ZIPS:
            city, state = NEW_CITY[zip_], NEW_STATE[zip_]
        else:
            city, state = LEGACY_CITY[zip_], LEGACY_STATE[zip_]
    else:  # phase 3
        if zip_ in DRIFTED_ZIPS:
            city, state = NEW_CITY[zip_], NEW_STATE[zip_]
        else:
            city, state = LEGACY_CITY[zip_], LEGACY_STATE[zip_]

    is_dirty = False
    if random.random() < 0.03:
        city = random.choice(GARBAGE_CITIES)
        is_dirty = True

    return {
        "id": i,
        "zip": zip_,
        "city": city,
        "state": state,
        "product_category": random.choice(PRODUCT_CATS),
        "price": round(random.uniform(5, 500), 2),
        "phase": phase,
        "is_true_violation": is_dirty,
        "is_drift_record": (not is_dirty) and phase >= 2 and zip_ in DRIFTED_ZIPS,
    }


def main():
    p1_end = int(N * 0.4)
    p2_end = int(N * 0.7)
    with open(OUT, "w") as f:
        for i in range(N):
            phase = 1 if i < p1_end else (2 if i < p2_end else 3)
            rec = record_for_phase(i, phase)
            f.write(json.dumps(rec) + "\n")
    print(f"Wrote {N} records to {OUT} (phase1<{p1_end}, phase2<{p2_end}, phase3<{N})")


if __name__ == "__main__":
    main()
