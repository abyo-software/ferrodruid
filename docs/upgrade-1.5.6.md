<!-- SPDX-License-Identifier: BUSL-1.1 -->
<!-- Copyright 2026 abyo software 合同会社 (abyo software LLC) -->

# Upgrading to 1.5.6

1.5.6 corrects one thing: the order in which batch tasks for the same time take
effect. It opens the data directory of 1.5.5 as it is.

**The upgrade does not change data that is already stored.** If the fault hit
your data, correct it once, as in [section 3](#3-correct-it).

If you come from 1.5.4 or earlier, read [upgrade-1.5.5.md](upgrade-1.5.5.md) too,
and from 1.5.3 or earlier also [upgrade-1.5.4.md](upgrade-1.5.4.md).

## 1. What went wrong, and when

If you submitted a batch task while an earlier one for the same datasource and
the same time was still running, the later task could be done first. The earlier
one then took effect **after** it:

| Earlier task | Later task | What the datasource held in the end |
|---|---|---|
| replaces (`appendToExisting` false or not set) | replaces | the **older** rows. The newer ones were gone |
| replaces | appends | the rows of the earlier task only. The **appended rows were missing** |
| appends | replaces | the new rows, and the appended ones that **should have been replaced** |

Every task reported `SUCCESS`, and the log had no warning.

You can be affected if **all** of these are true:

- you use native batch tasks (`index_parallel` or `index`);
- you submit a task without waiting for the `SUCCESS` of the one before it;
- the two are for the same datasource and touch the same time;
- at least one of them replaces rows.

The typical case is a large load that is followed at once by a small correction.
In our tests, 4 rows submitted right after 35,000 rows were lost in 10 of 10
tries. The larger the first task, the longer the time in which this can happen.

Not affected: tasks for different datasources or for time ranges that do not
overlap, appends among themselves, Kafka and Kinesis supervisors, and scripts that
wait for each task before they submit the next.

We saw the fault in every version from 1.5.0 to 1.5.5, each one tested.

**Until you upgrade:** submit the next task for the same time only after
`GET /druid/indexer/v1/task/{taskId}/status` says `SUCCESS` or `FAILED` for the
one before.

## 2. Check whether it happened

The metadata database keeps which task wrote each segment, and when the task was
submitted. Stop the server, copy the data directory, and run this. It only reads.
It needs the `sqlite3` command (on the AMI: `sudo dnf install sqlite`; the data
directory there is `/var/lib/ferrodruid`).

```sh
sqlite3 -header -column DATA_DIR/metadata/ferrodruid.db "
  SELECT e.dataSource, e.start,
    CASE l.used WHEN 1 THEN 'both' ELSE 'replaced' END AS rows_of_later,
    et.id AS earlier_task, lt.id AS later_task,
    e.id AS earlier_segment, l.id AS later_segment
  FROM druid_segments e
  JOIN druid_segments l ON l.dataSource = e.dataSource
    AND l.start < e.\"end\" AND l.\"end\" > e.start
  JOIN druid_task_status et ON et.id = json_extract(e.payload, '$.taskId')
  JOIN druid_task_status lt ON lt.id = json_extract(l.payload, '$.taskId')
  WHERE e.used = 1 AND et.created_date < lt.created_date
    AND e.created_date >= l.created_date
  ORDER BY 1, 2, lt.created_date"
```

- **No line:** no task overtook another one in the data that is there now.
- **`replaced`:** the rows of `later_task` were replaced by those of
  `earlier_task`, which was submitted before it. This is the fault.
- **`both`:** the rows of both tasks are there. That is right if `later_task`
  appended. If it was meant to **replace**, the rows of `earlier_task` should not
  be there: this is the fault, too.

In our tests with 700 tables and all versions from 1.5.0 to 1.5.5, the query found
every table with wrong rows and, read as above, named no table that was right.

The query is for SQLite, the default. If you use PostgreSQL or MySQL for the
metadata, write to aws-support@abyo.net.

## 3. Correct it

Upgrade first. Then use one of these ways for each datasource that the query
lists.

**Ingest again (always works).** Submit your tasks for the affected time again, in
the right order. Begin with one that **replaces** all of that time, so that no rows
stay from before. If you begin with a task that appends, its rows count twice.

**Restore from the disk (if you no longer have the rows).** FerroDruid keeps the
files of replaced segments. This works if a time bucket (`start`) has only one
line with a fault; if it has more, ingest again. Stop the server, copy the data
directory, and then, with the segment names from the query:

| `rows_of_later` | `later_task` was meant to | Run |
|---|---|---|
| `replaced` | replace | `used = 1` for `later_segment`, and `used = 0` for `earlier_segment` |
| `replaced` | append | `used = 1` for `later_segment` |
| `both` | replace | `used = 0` for `earlier_segment` |

```sh
sqlite3 DATA_DIR/metadata/ferrodruid.db \
  "UPDATE druid_segments SET used = 1 WHERE id = 'THE_SEGMENT_ID'"
```

Run it as the user that owns the files. Start the server and compare the row
counts with your source. If the two segments of a line do not cover the same time
(you changed `segmentGranularity`), ingest again instead.

## 4. What is different after the upgrade

- **A task can stay `RUNNING` longer.** Just before a task makes its rows visible,
  it waits for the tasks that were submitted before it to the same datasource, if
  both touch the same time and at least one of them replaces rows. The log says
  once which task it waits for. If the earlier task fails or is shut down, the
  later one goes on.
- There is no time limit for this. If an earlier task hangs, shut it down:
  `POST /druid/indexer/v1/task/{taskId}/shutdown`.
- **Name the time if you can.** A task without `granularitySpec.intervals` can
  touch any time until it has read its input. A later task that replaces another
  day waits that long, too. With `intervals` in both specs it does not.
- An append with a coarse `segmentGranularity`, such as `MONTH`, can make a task
  for another day of the same month wait. The rows are right.
- A task without `intervals` that has to try again, and finds that its input files
  have changed and now touch more time than before, fails. Submit it again.

## 5. Going back to 1.5.5

1.5.5 opens a data directory that 1.5.6 has written. Stop the server and start
the 1.5.5 binary on the same directory. Nothing has to be converted. We tested
1.5.5 → 1.5.6 → 1.5.5 → 1.5.6 on one directory. What 1.5.6 stored stays right.
Overlapping tasks on 1.5.5 have the old fault again.

Stop the server and copy the data directory before you upgrade, as always.
