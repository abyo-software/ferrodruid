<!-- SPDX-License-Identifier: BUSL-1.1 -->
<!-- Copyright 2026 abyo software 合同会社 (abyo software LLC) -->

# Upgrading to 1.5.4

1.5.4 corrects batch ingestion and overwriting. It opens
the data directory of 1.5.3 as it is. Two things need your attention:

1. [Data that 1.5.3 or earlier ingested](#1-data-that-153-or-earlier-ingested)
   is not corrected by the upgrade. Check whether yours is affected.
2. [Requests that worked before can now be refused](#2-requests-that-are-refused-now)
   or answered differently. Check your ingestion specs before the upgrade.

1.5.4 does not change the answers of queries. Some are wrong without an error, as
in 1.5.3, for example SQL on rows before 1970. See
[CL-D11](known-limitations.md#cl-d11--queries-that-answer-with-a-wrong-result-and-no-error-open).

Stop the server and copy the data directory before you upgrade.

## 1. Data that 1.5.3 or earlier ingested

### 1.1 Days that an overwrite removed — can be restored

**Who is affected:** you ran a batch task with `appendToExisting: false` (the
default) whose rows left out a time bucket between the first and the last one.
The rows of that bucket disappeared, and the task reported `SUCCESS`.

**How to check.** The removed segments are still on disk, marked as unused. Stop
the server, copy the data directory, and list the candidates:

```sh
sqlite3 DATA_DIR/metadata/ferrodruid.db "
  SELECT o.dataSource, o.id, o.start, o.\"end\" FROM druid_segments o
  WHERE o.used = 0 AND EXISTS (
    SELECT 1 FROM druid_segments n
    WHERE n.dataSource = o.dataSource AND n.used = 1
      AND n.created_date > o.created_date
      AND n.start <= o.start AND n.\"end\" >= o.\"end\")
  ORDER BY 1, 3"
```

An entry is only a candidate: most of them were replaced on purpose. Start the
server and count the rows in the time of each one:

```sql
SELECT COUNT(*) FROM "my_datasource"
WHERE __time >= TIMESTAMP '2024-01-02 05:00:00' AND __time < TIMESTAMP '2024-01-03 00:00:00'
```

Use the whole time bucket of your `segmentGranularity`. If the count is not 0,
the bucket has new rows: **do not restore that segment, its rows would count
twice.** If it is 0 and you did not remove the data yourself, the overwrite
removed it.

**How to restore.** Stop the server and mark that segment as used:

```sh
sqlite3 DATA_DIR/metadata/ferrodruid.db \
  "UPDATE druid_segments SET used = 1 WHERE id = 'THE_SEGMENT_ID'"
```

Start the server and compare the counts with your source. We tested this with
1.5.3 and with 1.5.4, before and after the upgrade. With a PostgreSQL or MySQL
metadata store, run the same statements there (in MySQL, quote `end` with
backticks). If a bucket was removed and the files are gone, ingest it again.

### 1.2 Values that were stored wrongly — ingest again

The stored data does not contain what is missing. If one of these applies, ingest
the source again with 1.5.4, over the same interval.

| Look for this in your specs | What 1.5.3 stored |
|---|---|
| `longMin`, `longMax`, `doubleMin`, `doubleMax`, `floatMin`, `floatMax` with `rollup: true` (batch, Kafka, Kinesis) | the sum of the values |
| any other aggregator than `count` and `Sum`, `Min`, `Max` (for example `thetaSketch`, `HLLSketchBuild`, `hyperUnique`, `quantilesDoublesSketch`, `filtered`) | a sum or null under that name, not a sketch |
| `longSum`, `longMin`, `longMax` over values above 2^53, or over values with decimals | the last digits are lost, or decimals counted that Druid cuts off |
| no `dimensions`, or an empty list | none of the fields |
| `flattenSpec` | null for the flattened fields |
| `granularitySpec.intervals` | also the rows outside the intervals |
| `queryGranularity` with `rollup: false` | the full time instead of the coarser one |
| `timestampSpec.missingValue`, `dimensionExclusions`, `includeAllDimensions`, `maxParseExceptions`, `multiValueHandling` in a supervisor | the option had no effect |
| CSV or TSV with text such as `00123` in a string dimension | `123` |
| Parquet columns of type `LIST`, `DECIMAL` or `DATE` | nothing for the first two, the number of days for `DATE` |
| Kafka or Kinesis with a LONG dimension above 2^53 that other records leave out | some of these records were skipped |
| a Kafka supervisor, and the server was started while no broker could be reached | the records that the topic still held, a second time at each such start. Compare the row count with the topic |
| a Kafka topic whose producer uses transactions, or a compacted topic, and the server or the supervisor was restarted | records twice, possibly most of them at each restart. Compare the row count with the topic |
| Druid segments attached with `ferrodruid-migrate` that have a dimension without any value | the dimension is missing; attach them again |

A quick check for rolled-up minimums and maximums: a `min` metric that is larger
than any value in the source, or a `max` metric of a summed size.

If you did not keep the source data, the values above cannot be recovered.

### 1.3 Data that was disabled

1.5.4 does not enable what a later task replaced. For data that 1.5.3 or earlier
disabled, it cannot always tell, and then refuses to enable the datasource
(HTTP 500, nothing is changed). Ingest that data again, or mark single segments
as in 1.1.

## 2. Requests that are refused now

1.5.3 answered these with 200 and then ignored a part of the request, or never
ran it. 1.5.4 answers 400 and names the field.

- **Batch specs** with an unsupported aggregator, an aggregator over an
  `expression`, `useSchemaDiscovery`, `spatialDimensions`, a `timeZone` in a
  granularity, an `origin` off its bucket edges, the granularity type
  `arbitrary`, an unknown `queryGranularity` or `multiValueHandling`, `jq` or
  wildcard paths in `flattenSpec`, or `flattenSpec` on a format other than JSON.
- **Task types** that nothing runs: `compact`, `kill` and unknown ones.
- **Supervisors** other than `kafka` and `kinesis`, and supervisor specs with
  options that have no effect. Supervisors that are already stored go on.
- **Retention rules that drop data.** FerroDruid runs no retention rules.
- **NaN, infinite and too large floating-point values** (they were stored as
  null). A batch task fails; Kafka and Kinesis skip and count the record.
- **More than 10,000 segments in one task.** Use a coarser `segmentGranularity`.

## 3. What behaves differently

- A batch task writes one segment for each `segmentGranularity` bucket, not one
  in all. Overwriting replaces exactly the buckets that receive rows; with
  `dropExisting: true`, all buckets of `intervals`.
- Without `dimensions`, the fields of the rows become string dimensions: a spec
  that worked before can add columns.
- `longSum`, `longMin` and `longMax` columns are `BIGINT`. Segments of an earlier
  version stay `DOUBLE`; both can be queried together, but as long as old
  segments are there, `MAX` and `GROUP BY` on such a column are not exact above
  2^53, and `INFORMATION_SCHEMA` shows `DOUBLE`.
- Lists in a string dimension are sorted, as in Druid, unless
  `multiValueHandling` is `ARRAY`.
- A row without a readable time is skipped instead of failing the task.
- Disabling and enabling data takes effect at once, not after a restart.
- An append can stay `RUNNING`, and stopping a supervisor can fail, while a
  PostgreSQL or MySQL metadata store does not answer.

- If no Kafka broker can be reached when the server starts, a supervisor that has
  stored records waits for one instead of reading the topic again. It can take up
  to 5 minutes to begin after the broker is back. Creating such a supervisor then
  fails with an error.

Not changed: deleting and creating a Kafka topic again while its supervisor runs
gives wrong counts. Stop the supervisor first. See
[CL-9](known-limitations.md#cl-9--kafka-deleting-and-creating-a-topic-again-while-its-supervisor-runs-open).

Not changed: a Kinesis supervisor that could not save a segment can still store
records twice or skip the first ones. See
[CL-8](known-limitations.md#cl-8--kinesis-a-failed-save-can-store-records-twice-or-skip-the-first-ones-open).

The [changelog](../CHANGELOG.md) has the complete list.

## 4. Going back to 1.5.3

1.5.3 opens a data directory that 1.5.4 has written. Stop the server, start the
1.5.3 binary on the same directory. Nothing has to be converted. We tested it with
data of both versions, after appends, overwrites, rollup, and disabling in 1.5.4:
1.5.3 gave the same answers and could ingest more.

While you run 1.5.3 again:

- **Its faults are back.** An overwrite deletes days without new rows again (1.1),
  and specs that 1.5.4 refuses are accepted and stored wrongly.
- **Do not enable a datasource that was overwritten.** 1.5.3 enables everything,
  also the segments that were replaced, and counts those rows twice.
- A Kafka or Kinesis supervisor can read records again whose segment was replaced
  or disabled.

If you want to be able to undo the upgrade completely, with the state from before
it, keep the copy of the data directory that you made.

