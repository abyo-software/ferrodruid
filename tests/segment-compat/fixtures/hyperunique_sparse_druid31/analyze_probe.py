# SPDX-License-Identifier: BUSL-1.1
# Copyright 2026 abyo software 合同会社 (abyo software LLC)
#
# v1.5.0 W-A follow-up — sparse-blob format probe, phase-1 analysis +
# phase-2 spec generation.
#
# Input: dumps/hu_sparse_probe/segment_0_rows.jsonl (dump-segment JSONL,
# one row per probe user, field "uu" = base64 blob).
#
# 1. Decodes every single-user blob STRUCTURALLY only (7-byte header +
#    one 3-byte entry — position u16 BE + packed value byte); asserts the
#    invariant single-user shape; writes probe_map.tsv
#    (user <TAB> position <TAB> value-byte-hex <TAB> blob-hex).
# 2. Prints the position CENSUS that settles the sparse position base:
#    counts in [0,6] (page-relative-only zone), [7,1016] (ambiguous),
#    [1017,1023] (page tail), [1024,1030] (buffer-relative-only zone),
#    plus min/max.
# 3. Picks the phase-2 target users:
#      * pair (both-nibbles byte): two users, SAME position, one with a
#        LOW-nibble value byte (0x0X) and one with a HIGH-nibble value
#        byte (0xY0);
#      * tail user: the largest position observed;
#      * low user: the smallest position observed;
#      * fresh users: two users OUTSIDE the mix day-1 range.
# 4. Writes spec_pair.json (hu_sparse_pair: rollup fold of exactly the
#    pair users -> ONE sparse blob with a both-nibbles byte) and
#    spec_mixmerge.json (hu_sparse_mix: day1 = p0001..p0900 -> DENSE
#    blob; day2 = {tail, low, pair users if in-range, fresh} -> SPARSE
#    blob; granularity-all queries then make real Druid fold
#    sparse (+) dense as the merge oracle).
#
# Run:  python3 analyze_probe.py   (from anywhere; paths are script-relative)

import base64
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DUMP = os.path.join(HERE, "dumps", "hu_sparse_probe", "segment_0_rows.jsonl")

DAY1_LO, DAY1_HI = 1, 900  # mix day-1 users p0001..p0900


def load_map():
    """user -> (position, value_byte, blob_bytes); asserts single-user shape."""
    m = {}
    with open(DUMP) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            user, b64 = row["user"], row["uu"]
            blob = base64.b64decode(b64)
            if len(blob) != 10:
                sys.exit(f"user {user}: unexpected blob length {len(blob)} "
                         f"(hex {blob.hex()}) — not the single-user shape")
            if blob[:7] != bytes([1, 0, 0, 1, 0, 0, 0]):
                sys.exit(f"user {user}: unexpected header {blob[:7].hex()}")
            pos = int.from_bytes(blob[7:9], "big")
            val = blob[9]
            if val == 0:
                sys.exit(f"user {user}: zero value byte")
            if user in m:
                sys.exit(f"user {user}: duplicate row")
            m[user] = (pos, val, blob)
    return m


def census(m):
    zones = {"[0,6] page-relative-only": 0,
             "[7,1016] ambiguous": 0,
             "[1017,1023] page tail": 0,
             "[1024,1030] buffer-relative-only": 0,
             ">1030": 0}
    for pos, _, _ in m.values():
        if pos <= 6:
            zones["[0,6] page-relative-only"] += 1
        elif pos <= 1016:
            zones["[7,1016] ambiguous"] += 1
        elif pos <= 1023:
            zones["[1017,1023] page tail"] += 1
        elif pos <= 1030:
            zones["[1024,1030] buffer-relative-only"] += 1
        else:
            zones[">1030"] += 1
    return zones


def pick_targets(m):
    by_pos = {}
    for user, (pos, val, _) in sorted(m.items()):
        by_pos.setdefault(pos, []).append((user, val))

    pair = None
    for pos in sorted(by_pos):
        lows = [(u, v) for u, v in by_pos[pos] if v & 0xF0 == 0]
        highs = [(u, v) for u, v in by_pos[pos] if v & 0x0F == 0]
        if lows and highs:
            pair = (pos, lows[0], highs[0])
            break
    if pair is None:
        sys.exit("no both-nibbles pair found (unexpected at n=3000)")

    tail_user = max(m, key=lambda u: m[u][0])
    low_user = min(m, key=lambda u: m[u][0])

    def in_day1(user):
        return user.startswith("p") and DAY1_LO <= int(user[1:]) <= DAY1_HI

    fresh = [u for u in sorted(m) if int(u[1:]) > 2900][:2]
    return pair, tail_user, low_user, fresh, in_day1


def spec(datasource, data, rollup=True):
    return {
        "type": "index_parallel",
        "spec": {
            "dataSchema": {
                "dataSource": datasource,
                "timestampSpec": {"column": "timestamp", "format": "iso"},
                "dimensionsSpec": {"dimensions": []},
                "metricsSpec": [
                    {"type": "count", "name": "events"},
                    {"type": "hyperUnique", "name": "uu",
                     "fieldName": "user"},
                ],
                "granularitySpec": {
                    "type": "uniform",
                    "segmentGranularity": "DAY",
                    "queryGranularity": "DAY",
                    "rollup": rollup,
                },
            },
            "ioConfig": {
                "type": "index_parallel",
                "inputSource": {"type": "inline", "data": data},
                "inputFormat": {"type": "json"},
            },
            "tuningConfig": {
                "type": "index_parallel",
                "maxRowsPerSegment": 5000000,
                "maxRowsInMemory": 25000,
            },
        },
    }


def rows(day, users):
    out = []
    for n, user in enumerate(users):
        hh, mm, ss = n // 3600, (n // 60) % 60, n % 60
        out.append(json.dumps(
            {"timestamp": f"{day}T{hh:02}:{mm:02}:{ss:02}Z", "user": user},
            separators=(",", ":")))
    return "\n".join(out)


def main():
    m = load_map()
    print(f"probe users decoded: {len(m)}")

    with open(os.path.join(HERE, "probe_map.tsv"), "w") as f:
        f.write("# user\tposition\tvalue_byte_hex\tblob_hex\n")
        for user in sorted(m):
            pos, val, blob = m[user]
            f.write(f"{user}\t{pos}\t{val:02x}\t{blob.hex()}\n")

    zones = census(m)
    positions = [pos for pos, _, _ in m.values()]
    print("position census (settles the sparse position base):")
    for zone, count in zones.items():
        print(f"  {zone:36} {count}")
    print(f"  min position observed: {min(positions)}")
    print(f"  max position observed: {max(positions)}")

    pair, tail_user, low_user, fresh, in_day1 = pick_targets(m)
    pos, (lo_u, lo_v), (hi_u, hi_v) = pair
    print(f"both-nibbles pair: position {pos}: "
          f"{lo_u} value {lo_v:#04x} (low nibble) + "
          f"{hi_u} value {hi_v:#04x} (high nibble)")
    print(f"tail user: {tail_user} position {m[tail_user][0]} "
          f"value {m[tail_user][1]:#04x} (in day1 range: {in_day1(tail_user)})")
    print(f"low user:  {low_user} position {m[low_user][0]} "
          f"value {m[low_user][1]:#04x}")
    print(f"fresh users (not in day1): {fresh}")

    # phase-2 target manifest, for the record + downstream checks
    targets = {
        "pair_position": pos,
        "pair_low": {"user": lo_u, "value": lo_v},
        "pair_high": {"user": hi_u, "value": hi_v},
        "tail_user": {"user": tail_user, "position": m[tail_user][0],
                      "value": m[tail_user][1],
                      "in_day1": in_day1(tail_user)},
        "low_user": {"user": low_user, "position": m[low_user][0],
                     "value": m[low_user][1]},
        "fresh_users": fresh,
        "day1_range": [DAY1_LO, DAY1_HI],
    }
    with open(os.path.join(HERE, "targets.json"), "w") as f:
        json.dump(targets, f, indent=2)
        f.write("\n")

    # spec_pair: exactly the two both-nibbles users, folded into one row
    with open(os.path.join(HERE, "spec_pair.json"), "w") as f:
        json.dump(spec("hu_sparse_pair", rows("2024-01-01", [lo_u, hi_u])),
                  f, indent=2)
        f.write("\n")

    # spec_mixmerge: day1 = p0001..p0900 (dense), day2 = targeted sparse
    day1_users = [f"p{n:04}" for n in range(DAY1_LO, DAY1_HI + 1)]
    day2_users = sorted({tail_user, low_user, lo_u, hi_u, *fresh})
    data = rows("2024-01-01", day1_users) + "\n" + rows("2024-01-02",
                                                        day2_users)
    with open(os.path.join(HERE, "spec_mixmerge.json"), "w") as f:
        json.dump(spec("hu_sparse_mix", data), f, indent=2)
        f.write("\n")
    print(f"mix day2 users: {day2_users} "
          f"(in day1: {[u for u in day2_users if in_day1(u)]})")
    print("wrote probe_map.tsv, targets.json, spec_pair.json, "
          "spec_mixmerge.json")


if __name__ == "__main__":
    main()
