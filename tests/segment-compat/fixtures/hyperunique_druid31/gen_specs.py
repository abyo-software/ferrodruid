# SPDX-License-Identifier: BUSL-1.1
# Copyright 2026 abyo software 合同会社 (abyo software LLC)
#
# v1.5.0 W-A — generate the three hyperUnique oracle ingestion specs.
#
# One shared 24-event dataset (2 days x 12 events, users u01..u12) with
# EXACT known distinct counts, emitted as three specs:
#
#   spec_rollup_false.json  (a) rollup=false  -> every row carries a
#                               single-user hyperUnique blob
#   spec_rollup_day.json    (b) rollup=true   -> per (day,country) FOLDED
#                               blobs (4 rows across 2 DAY segments)
#   spec_multiseg.json      (c) rollup=false + dynamic maxRowsPerSegment=5
#                               -> 3 shards per DAY  = 6 segments; the
#                               broker must fold blobs ACROSS segments
#                               (the v1.1.1 post-agg bug class shape)
#
# plus a SEPARATE high-cardinality dataset (hu_dense) to force the DENSE
# register form of the blob (the 24-event dataset only ever produces the
# sparse (position,value)-pair form):
#
#   spec_dense.json         (d) rollup=true, 1 day, 1200 distinct users
#                               (US=u0001..u0700, JP=u0501..u1200; 200
#                               user overlap) -> one folded blob per
#                               country with ~700 distinct inputs each,
#                               far past the sparse->dense crossover.
#                               Estimates here are APPROXIMATE — the
#                               oracle answer is whatever Druid returns.
#
# Ground truth (exact, low cardinality => HLL estimates are exact too):
#   total distinct users            = 12  (u01..u12)
#   day 2024-01-01 distinct         = 8   (u01..u08)
#   day 2024-01-02 distinct         = 10  (u01,u02,u05,u06,u07,u08,u09,u10,u11,u12)
#   US distinct (both days)         = 8   (u01,u02,u03,u04,u05,u09,u10,u11)
#   JP distinct (both days)         = 6   (u02,u05,u06,u07,u08,u12)
#   day1 US = 4, day1 JP = 4, day2 US = 5, day2 JP = 5
#
# Run:  python3 gen_specs.py   (idempotent; writes into this directory)

import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))

DAY1 = [
    ("00", "US", "u01"), ("01", "US", "u02"), ("02", "US", "u03"),
    ("03", "US", "u01"), ("04", "US", "u04"), ("05", "US", "u02"),
    ("06", "JP", "u05"), ("07", "JP", "u06"), ("08", "JP", "u07"),
    ("09", "JP", "u08"), ("10", "JP", "u05"), ("11", "JP", "u08"),
]
DAY2 = [
    ("00", "US", "u05"), ("01", "US", "u09"), ("02", "US", "u10"),
    ("03", "US", "u09"), ("04", "US", "u01"), ("05", "US", "u11"),
    ("06", "JP", "u08"), ("07", "JP", "u12"), ("08", "JP", "u07"),
    ("09", "JP", "u12"), ("10", "JP", "u06"), ("11", "JP", "u02"),
]


def inline_data():
    lines = []
    for day, events in (("2024-01-01", DAY1), ("2024-01-02", DAY2)):
        for hour, country, user in events:
            lines.append(json.dumps(
                {"timestamp": f"{day}T{hour}:00:00Z",
                 "country": country, "user": user},
                separators=(",", ":")))
    return "\n".join(lines)


def dense_inline_data():
    # 1400 events on 2024-01-01: US = u0001..u0700, JP = u0501..u1200.
    # 1200 distinct users total, 200 in both countries.  One event per
    # (country, user); second-resolution timestamps keep them distinct.
    lines = []
    n = 0
    for country, lo, hi in (("US", 1, 700), ("JP", 501, 1200)):
        for u in range(lo, hi + 1):
            hh, mm, ss = n // 3600, (n // 60) % 60, n % 60
            lines.append(json.dumps(
                {"timestamp": f"2024-01-01T{hh:02}:{mm:02}:{ss:02}Z",
                 "country": country, "user": f"u{u:04}"},
                separators=(",", ":")))
            n += 1
    return "\n".join(lines)


def spec(datasource, rollup, query_gran, dims, tuning, data=None):
    return {
        "type": "index_parallel",
        "spec": {
            "dataSchema": {
                "dataSource": datasource,
                "timestampSpec": {"column": "timestamp", "format": "iso"},
                "dimensionsSpec": {"dimensions": dims},
                "metricsSpec": [
                    {"type": "count", "name": "events"},
                    {"type": "hyperUnique", "name": "uu", "fieldName": "user"},
                ],
                "granularitySpec": {
                    "type": "uniform",
                    "segmentGranularity": "DAY",
                    "queryGranularity": query_gran,
                    "rollup": rollup,
                },
            },
            "ioConfig": {
                "type": "index_parallel",
                "inputSource": {"type": "inline",
                                "data": data if data is not None else inline_data()},
                "inputFormat": {"type": "json"},
            },
            "tuningConfig": tuning,
        },
    }


TUNING_ONE_SHARD = {
    "type": "index_parallel",
    "maxRowsPerSegment": 5000000,
    "maxRowsInMemory": 25000,
}

# 12 rows per DAY interval / maxRowsPerSegment=5  =>  3 shards per day.
TUNING_MULTI_SHARD = {
    "type": "index_parallel",
    "partitionsSpec": {"type": "dynamic", "maxRowsPerSegment": 5},
    "maxRowsInMemory": 25000,
}

SPECS = {
    # (a) every row keeps its own single-user blob
    "spec_rollup_false.json": spec(
        "hu_rollup_false", False, "NONE",
        [{"type": "string", "name": "country"},
         {"type": "string", "name": "user"}],
        TUNING_ONE_SHARD),
    # (b) folded blobs: user must NOT be a dimension so rollup folds it
    "spec_rollup_day.json": spec(
        "hu_rollup_day", True, "DAY",
        [{"type": "string", "name": "country"}],
        TUNING_ONE_SHARD),
    # (c) multi-segment / multi-shard: broker-side folding required
    "spec_multiseg.json": spec(
        "hu_multiseg", False, "NONE",
        [{"type": "string", "name": "country"},
         {"type": "string", "name": "user"}],
        TUNING_MULTI_SHARD),
    # (d) dense register form: ~700 distinct users folded per blob
    "spec_dense.json": spec(
        "hu_dense", True, "DAY",
        [{"type": "string", "name": "country"}],
        TUNING_ONE_SHARD,
        data=dense_inline_data()),
}

if __name__ == "__main__":
    for name, s in SPECS.items():
        path = os.path.join(HERE, name)
        with open(path, "w") as f:
            json.dump(s, f, indent=2)
            f.write("\n")
        print(f"wrote {path}")
