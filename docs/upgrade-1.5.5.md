<!-- SPDX-License-Identifier: BUSL-1.1 -->
<!-- Copyright 2026 abyo software 合同会社 (abyo software LLC) -->

# Upgrading to 1.5.5

1.5.5 corrects one thing: how a number with a decimal point is read from JSON.
It opens the data directory of 1.5.4 as it is.

**The upgrade does not change data that is already stored.** Values that an
earlier version stored wrongly stay wrong until you ingest them again. Until
then, a native query that compares such a number exactly can miss old rows that
it found before: see [section 4](#4-what-can-look-different-after-the-upgrade).

If you come from 1.5.3 or earlier, read [upgrade-1.5.4.md](upgrade-1.5.4.md) too.

## 1. Is my data affected?

All versions up to and including 1.5.4 are affected, if **both** of these are
true:

- the rows came in as **JSON**: a batch task with an inline or a local input
  source, or a Kafka supervisor; and
- the JSON has numbers **without quotes** that have
  - a **decimal point** and **16 digits or more** (zeros at the start and at the
    end count), or
  - an **exponent**, such as `9.1e30`, or
  - **more than 19 digits** without a decimal point.

Not affected: whole numbers with up to 19 digits, without a decimal point and
without an exponent; decimals with up to 15 digits and no exponent, such as
prices; numbers in quotes; CSV, TSV and Parquet. `FLOAT` columns were never off in
our tests.

Kinesis uses the same code to read a record, so expect the same there, before
and after the upgrade. We did not test it with a real Kinesis stream.

What was stored, measured with 1.5.4:

| In the JSON | Column | Stored by 1.5.4 | How often |
|---|---|---|---|
| a decimal, `123.45678901234567` | `DOUBLE`, `doubleSum`, string dimension | off in the last digit, by 1 step of the 64-bit number, rarely by 2 | 16 digits: about 1 in 13. 17 digits: about 1 in 5 |
| a very large or very small number, `9.1e30` | `DOUBLE`, `doubleSum`, string dimension | off in the last digit, as above | also with few digits: about 1 in 4 above `e22` and below `e-22`. Not seen from `e1` to `e22` with up to 6 digits |
| a whole number with 20 digits or more, no point | `DOUBLE` | off in the last digit of the 64-bit number, as above | about 1 in 4 |
| a whole number with zeros after the point, `372981154487481.00` | `LONG`, `longSum` | **1 too small**: `372981154487480` | from 9 digits before the point and 17 digits in all: up to 1 in 8. Not seen with fewer |
| a time in milliseconds with zeros after the point, `1701370876586.000000` | `__time` | **1 millisecond too early** | with exactly 6 zeros: about 1 in 8. Not seen with 1 to 5 zeros |

For times after the middle of 2028, 7 zeros or more do the same as 6. A time on
a whole second was never off with 6 zeros, and a time on a whole minute never at
all. So no row went into the wrong hour or day because of a time on its edge.

A decimal with a fraction is cut to a whole number in a `LONG` column or a
`longSum`. In rare cases that result was 1 off, too.

The task reports `SUCCESS`, and the server log shows nothing.

## 2. Check your source data

This counts the lines of a JSON file that have a number of this form. It needs
GNU grep, as on Linux:

```sh
grep -cP '[:\[,]\s*-?(?=[0-9]*[.eE])([0-9]\.?){16,}|[:\[,]\s*-?[0-9.]+[eE]|[:\[,]\s*-?[0-9]{20,}' events.json
```

- **0**: the data from this file is right. You are done.
- **More than 0**: these lines *can* be affected. Only a part of them is, see the
  table. In our tests with 173,000 numbers, the command found all 19,854 that
  were stored wrongly.

Leave out `-c` to see the lines. For a Kafka topic, pipe the records into the
same command:

```sh
kafka-console-consumer.sh --bootstrap-server BROKER --topic TOPIC \
  --from-beginning --timeout-ms 10000 | grep -cP '...'
```

The stored data alone does not show which values are off. You need the source.

## 3. Ingest again

Upgrade first. Then, for data that is affected:

**Batch.** Send the same task again, with `"appendToExisting": false`, over the
same rows. It replaces the time buckets that receive rows. If a bucket has rows
from several files or tasks, put all of them into one task: rows that are not in
it are gone from that bucket.

**Kafka.** If the topic still has the records, create a supervisor with the same
spec, another `dataSource` and `"useEarliestOffset": true`. When the row counts
are equal, send your queries to the new datasource. If the topic no longer has
them, ingest from your own copy of the records.

**Rolled-up data.** A sum over many rows carries the errors of all its rows.
Ingest it again from the rows, not from the rolled-up table.

If you did not keep the source data, the right values cannot be recovered.

## 4. What can look different after the upgrade

- **An exact comparison with a long decimal in a native query.** Up to 1.5.4 the
  number in a native query was misread in the same way as the number in the data,
  so the two matched. 1.5.5 reads the query exactly, but the old data stays as it
  is. A `selector`, `in` or `range` filter with such a number, without quotes, then
  misses some old rows: in our test, 41 of 400. After ingesting again it finds all
  of them. SQL found the same rows before and after the upgrade: it already missed
  those 41 in 1.5.4.

  An example. The JSON had `123.45678901234567`, and 1.5.4 stored
  `123.45678901234568`. This filter found the row in 1.5.4, and does not find it in
  1.5.5 until you ingest it again:

  ```json
  {"type": "selector", "dimension": "d", "value": 123.45678901234567}
  ```

  A small range finds the row before and after you ingest it again:

  ```json
  {"type": "range", "column": "d", "matchValueType": "DOUBLE",
   "lower": 123.4567890122, "upper": 123.4567890124}
  ```
- **Grouping by a string dimension that holds such numbers.** Old rows and new
  rows of the same number can have different texts, until you ingest the old rows
  again.

## 5. Going back to 1.5.4

1.5.4 opens a data directory that 1.5.5 has written. Stop the server and start
the 1.5.4 binary on the same directory. Nothing has to be converted. We tested
1.5.4 → 1.5.5 → 1.5.4 → 1.5.5 on one directory, with batch data, rollup and a
Kafka supervisor that went on reading at every step. The answers were the same
and no record was missing or stored twice.

What 1.5.5 ingested stays right. What you ingest with 1.5.4 has the old fault
again.

Stop the server and copy the data directory before you upgrade, as always.
