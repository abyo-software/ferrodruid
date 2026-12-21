# SPDX-License-Identifier: BUSL-1.1
# Copyright 2026 abyo software 合同会社 (abyo software LLC)
#
# v1.5.0 W-A follow-up — sparse-blob format probe, phase 1 spec.
#
# Generates spec_probe.json: ONE datasource (hu_sparse_probe) with 3000
# rows, one DISTINCT user per row (p0000..p2999), rollup=false, single
# segment.  Every row then carries a SINGLE-USER sparse hyperUnique blob
# whose one non-zero register position is directly observable via
# dump-segment — a 3000-sample census of the sparse position space.
#
# What the census settles (black-box, no Druid source):
#   * position BASE — if sparse positions are PAGE-relative byte indexes
#     (0..1023), ~3000*7/1024 ≈ 20 users land in 0..6 and none at or past
#     1024; if they are BUFFER-relative (7-byte header included, 7..1030),
#     none land below 7 and ~20 land in 1024..1030.  The two hypotheses
#     are mutually exclusive at this sample size.
#   * BOTH-NIBBLES material — users whose registers share one page byte
#     (same position, opposite nibbles) are identified for the phase-2
#     folded-pair fixture (analyze_probe.py picks them).
#
# Run:  python3 gen_probe_spec.py   (idempotent; writes into this dir)

import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))

NUM_USERS = 3000


def probe_inline_data():
    # One event per user, distinct second-resolution timestamps, all on
    # 2024-01-01 (3000 s < 1 h).
    lines = []
    for n in range(NUM_USERS):
        hh, mm, ss = n // 3600, (n // 60) % 60, n % 60
        lines.append(json.dumps(
            {"timestamp": f"2024-01-01T{hh:02}:{mm:02}:{ss:02}Z",
             "user": f"p{n:04}"},
            separators=(",", ":")))
    return "\n".join(lines)


SPEC = {
    "type": "index_parallel",
    "spec": {
        "dataSchema": {
            "dataSource": "hu_sparse_probe",
            "timestampSpec": {"column": "timestamp", "format": "iso"},
            "dimensionsSpec": {"dimensions": [
                {"type": "string", "name": "user"}]},
            "metricsSpec": [
                {"type": "count", "name": "events"},
                {"type": "hyperUnique", "name": "uu", "fieldName": "user"},
            ],
            "granularitySpec": {
                "type": "uniform",
                "segmentGranularity": "DAY",
                "queryGranularity": "NONE",
                "rollup": False,
            },
        },
        "ioConfig": {
            "type": "index_parallel",
            "inputSource": {"type": "inline", "data": probe_inline_data()},
            "inputFormat": {"type": "json"},
        },
        "tuningConfig": {
            "type": "index_parallel",
            "maxRowsPerSegment": 5000000,
            "maxRowsInMemory": 25000,
        },
    },
}

if __name__ == "__main__":
    path = os.path.join(HERE, "spec_probe.json")
    with open(path, "w") as f:
        json.dump(SPEC, f, indent=2)
        f.write("\n")
    print(f"wrote {path}")
