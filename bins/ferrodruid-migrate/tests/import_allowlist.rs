// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 allowlist tests for `import-druid-metadata` (plan (ii)): a data
//! source is imported only when its used source rows are positively
//! verified — one version, numbered / hashed shard specs with a complete
//! core partition set, no tombstone, every row decodable and importable, a
//! complete source read — and the target holds only rows such a run wrote.
//! Everything else is rejected with the "How to fix" steps,
//! nothing of the data source is written, and the run exits non-zero.
//!
//! Drives the real binary, then the real next-startup bootstrap reload,
//! and queries through the Historical.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use ferrodruid_deep_storage::{DeepStorage, LocalDeepStorage};
use ferrodruid_metadata::MetadataStore;
use ferrodruid_segment::{SegmentDataBuilder, write_segment_v9};
use serde_json::json;

const DAY_MS: i64 = 86_400_000;
/// 2024-01-01T00:00:00Z.
const D1: i64 = 1_704_067_200_000;

fn iso(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .expect("ts")
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// Write a Druid `index.zip` holding `(__time, value)` rows; return its path.
fn make_blob(root: &Path, name: &str, rows: &[(i64, f64)]) -> PathBuf {
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(rows.iter().map(|r| r.0).collect())
        .add_string_column("tag", rows.iter().map(|_| name.to_string()).collect())
        .add_double_column("value", true, rows.iter().map(|r| r.1).collect())
        .build()
        .expect("build");
    let staging = tempfile::tempdir().expect("staging");
    write_segment_v9(&seg, staging.path()).expect("v9");
    let dir = root.join(name).join("0");
    std::fs::create_dir_all(&dir).expect("mkdir");
    let zip_path = dir.join("index.zip");
    let mut zip = zip::ZipWriter::new(std::fs::File::create(&zip_path).expect("zip"));
    let opts = zip::write::SimpleFileOptions::default();
    let mut names: Vec<_> = std::fs::read_dir(staging.path())
        .expect("ls")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    for n in names {
        zip.start_file(&n, opts).expect("start");
        zip.write_all(&std::fs::read(staging.path().join(&n)).expect("read"))
            .expect("write");
    }
    zip.finish().expect("finish");
    zip_path
}

/// One source row: (id, ds, start, end, version, loadSpec JSON).
type SourceRow = (String, String, i64, i64, String, serde_json::Value);

fn data_row(ds: &str, (s, e): (i64, i64), version: &str, zip: &Path) -> SourceRow {
    (
        format!("{ds}_{}_{}_{version}", iso(s), iso(e)),
        ds.to_string(),
        s,
        e,
        version.to_string(),
        json!({"type": "local", "path": zip.to_str().expect("utf8")}),
    )
}

fn tombstone_row(ds: &str, (s, e): (i64, i64), version: &str) -> SourceRow {
    (
        format!("{ds}_{}_{}_{version}", iso(s), iso(e)),
        ds.to_string(),
        s,
        e,
        version.to_string(),
        json!({"path": null, "type": "tombstone"}),
    )
}

/// A Druid-shaped SQLite `druid_segments` table with every row USED.
async fn make_source_db(dir: &Path, rows: &[SourceRow]) -> PathBuf {
    let db = dir.join("druid-source.db");
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db)
            .create_if_missing(true),
    )
    .await
    .expect("source db");
    sqlx::query(
        "CREATE TABLE druid_segments (id VARCHAR(255) NOT NULL PRIMARY KEY, \
         dataSource VARCHAR(255) NOT NULL, created_date VARCHAR(255) NOT NULL, \
         \"start\" VARCHAR(255) NOT NULL, \"end\" VARCHAR(255) NOT NULL, \
         partitioned BOOLEAN NOT NULL, version VARCHAR(255) NOT NULL, \
         used BOOLEAN NOT NULL, payload TEXT NOT NULL)",
    )
    .execute(&pool)
    .await
    .expect("create");
    for (id, ds, s, e, version, load_spec) in rows {
        let tombstone = load_spec["type"] == "tombstone";
        let payload = json!({
            "dataSource": ds,
            "interval": format!("{}/{}", iso(*s), iso(*e)),
            "version": version,
            "loadSpec": load_spec,
            "dimensions": if tombstone { "" } else { "tag" },
            "metrics": if tombstone { "" } else { "value" },
            "shardSpec": if tombstone {
                json!({"type": "tombstone", "partitionNum": 0, "partitions": 0})
            } else {
                json!({"type": "numbered", "partitionNum": 0, "partitions": 1})
            },
            "binaryVersion": if tombstone { serde_json::Value::Null } else { json!(9) },
            "size": 1,
            "identifier": id,
        });
        sqlx::query(
            "INSERT INTO druid_segments (id, dataSource, created_date, \"start\", \"end\", \
             partitioned, version, used, payload) \
             VALUES (?, ?, '2026-12-18T00:00:00.000Z', ?, ?, 1, ?, 1, ?)",
        )
        .bind(id)
        .bind(ds)
        .bind(iso(*s))
        .bind(iso(*e))
        .bind(version)
        .bind(payload.to_string())
        .execute(&pool)
        .await
        .expect("insert");
    }
    pool.close().await;
    db
}

/// Bootstrap-reload the target store, then (count, sum(value)) of `ds`.
async fn serve_and_query(ferro: &Path, db: &Path, ds: &str) -> (i64, f64) {
    let store = MetadataStore::new_sqlite(db.to_str().expect("utf8"))
        .await
        .expect("open");
    store.initialize().await.expect("init");
    let cache = tempfile::tempdir().expect("cache");
    let historical = Arc::new(ferrodruid_historical::Historical::new(
        cache.path().to_path_buf(),
        10_000_000,
    ));
    let deep: Arc<dyn DeepStorage> = Arc::new(LocalDeepStorage::new(ferro.to_path_buf()));
    ferrodruid_overlord::Overlord::with_executor(Arc::new(store), Arc::clone(&historical))
        .with_deep_storage(deep)
        .bootstrap_reload_segments()
        .await
        .expect("bootstrap");
    let query: ferrodruid_query::DruidQuery = serde_json::from_value(json!({
        "queryType": "timeseries",
        "dataSource": {"type": "table", "name": ds},
        "intervals": ["2000-01-01T00:00:00.000Z/2100-01-01T00:00:00.000Z"],
        "granularity": "all",
        "aggregations": [
            {"type": "count", "name": "cnt"},
            {"type": "doubleSum", "name": "s", "fieldName": "value"},
        ]
    }))
    .expect("query");
    let (mut cnt, mut sum) = (0i64, 0f64);
    for r in historical.execute_query(&query).expect("execute") {
        if let ferrodruid_query::QueryResult::Timeseries(ts) = r {
            for row in ts {
                cnt += row
                    .result
                    .get("cnt")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(0);
                sum += row
                    .result
                    .get("s")
                    .and_then(serde_json::Value::as_f64)
                    .unwrap_or(0.0);
            }
        }
    }
    (cnt, sum)
}

/// Run the import; return (exit success, stdout).
fn import(src: &Path, blobs: &Path, ferro: &Path, target: &Path, extra: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
        .arg("import-druid-metadata")
        .args(extra)
        .arg("--source-uri")
        .arg(src)
        .arg("--deep-storage")
        .arg(blobs)
        .arg("--ferro-deep-storage")
        .arg(ferro)
        .arg("--metadata-uri")
        .arg(target)
        .output()
        .expect("spawn import");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let rejected = stdout.lines().any(|l| l.starts_with("FAILED"));
    assert_eq!(
        out.status.success(),
        !rejected,
        "the exit status follows the report: {stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), stdout)
}

/// Insert one raw source row with explicit `start` / `end` column strings
/// and payload.
async fn insert_raw(
    src: &Path,
    id: &str,
    ds: &str,
    (start, end): (&str, &str),
    version: &str,
    payload: serde_json::Value,
) {
    let pool =
        sqlx::SqlitePool::connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(src))
            .await
            .expect("reopen");
    sqlx::query(
        "INSERT INTO druid_segments (id, dataSource, created_date, \"start\", \"end\", \
         partitioned, version, used, payload) VALUES (?, ?, '2026-12-18', ?, ?, 1, ?, 1, ?)",
    )
    .bind(id)
    .bind(ds)
    .bind(start)
    .bind(end)
    .bind(version)
    .bind(payload.to_string())
    .execute(&pool)
    .await
    .expect("insert");
    pool.close().await;
}

/// A Druid segment payload.
fn payload(
    ds: &str,
    interval: &str,
    version: &str,
    load_spec: serde_json::Value,
    shard: serde_json::Value,
) -> serde_json::Value {
    json!({
        "dataSource": ds, "interval": interval, "version": version,
        "loadSpec": load_spec, "dimensions": "tag", "metrics": "value",
        "shardSpec": shard, "binaryVersion": 9, "size": 1, "identifier": "x",
    })
}

fn local(zip: &Path) -> serde_json::Value {
    json!({"type": "local", "path": zip.to_str().expect("utf8")})
}

fn day_iv(start: i64) -> (String, String) {
    (iso(start), iso(start + DAY_MS))
}

/// Positive: one version, two days — day 1 with two numbered partitions
/// (core 2), day 2 with one hashed partition — imported and served in
/// full; a re-run skips every row and exits 0.
#[tokio::test]
async fn the_simple_allowed_layout_imports_and_serves() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let src = make_source_db(holder.path(), &[]).await;
    let (s1, e1) = day_iv(D1);
    let (s2, e2) = day_iv(D1 + DAY_MS);
    let iv1 = format!("{s1}/{e1}");
    let iv2 = format!("{s2}/{e2}");
    let p0 = make_blob(blobs.path(), "ok_p0", &[(D1, 1.0)]);
    let p1 = make_blob(blobs.path(), "ok_p1", &[(D1 + 1, 2.0)]);
    let h0 = make_blob(
        blobs.path(),
        "ok_h0",
        &[(D1 + DAY_MS, 4.0), (D1 + DAY_MS + 1, 8.0)],
    );
    for (id, iv, zip, shard) in [
        (
            "ok_a",
            &iv1,
            &p0,
            json!({"type": "numbered", "partitionNum": 0, "partitions": 2}),
        ),
        (
            "ok_b",
            &iv1,
            &p1,
            json!({"type": "numbered", "partitionNum": 1, "partitions": 2}),
        ),
        (
            "ok_c",
            &iv2,
            &h0,
            json!({"type": "hashed", "partitionNum": 0, "partitions": 1, "numBuckets": 1}),
        ),
    ] {
        let (s, e) = iv.split_once('/').expect("iv");
        insert_raw(
            &src,
            id,
            "ok",
            (s, e),
            "v1",
            payload("ok", iv, "v1", local(zip), shard),
        )
        .await;
    }
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("3 imported"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), &target, "ok").await,
        (4, 15.0)
    );
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(
        ok && stdout.contains("3 skipped (already present)"),
        "{stdout}"
    );
}

/// Extra round 2 High 1: a used source row whose interval cannot be parsed
/// (Druid's ALL interval, beyond the supported date range) next to an older
/// day version rejects the data source — nothing imports.
#[tokio::test]
async fn an_all_interval_row_rejects_the_data_source() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let day0 = (D1, D1 + DAY_MS);
    let v1 = make_blob(blobs.path(), "al_v1", &[(D1, 1.0)]);
    let v2 = make_blob(blobs.path(), "al_v2", &[(D1, 2.0)]);
    let src = make_source_db(holder.path(), &[data_row("al", day0, "v1", &v1)]).await;
    let (s, e) = (
        "-146136543-09-08T08:23:32.096Z",
        "146140482-04-24T15:36:27.903Z",
    );
    insert_raw(
        &src,
        "al_all",
        "al",
        (s, e),
        "v1",
        payload(
            "al",
            &format!("{s}/{e}"),
            "v1",
            local(&v2),
            json!({"type": "numbered", "partitionNum": 0, "partitions": 1}),
        ),
    )
    .await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("0 imported"), "{stdout}");
    assert!(
        stdout.contains("not a pair of ISO-8601 instants"),
        "{stdout}"
    );
    assert!(
        stdout.contains("How to fix a rejected data source"),
        "{stdout}"
    );
    assert_eq!(serve_and_query(ferro.path(), &target, "al").await, (0, 0.0));
}

/// Extra round 2 High 2: a segment-lock overwrite shard whose loadSpec
/// cannot be decoded, next to the complete root partition of the same
/// version, rejects the data source (the root is not imported).
#[tokio::test]
async fn an_undecodable_overwrite_shard_rejects_the_data_source() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let day0 = (D1, D1 + DAY_MS);
    let root = make_blob(blobs.path(), "uo_v1", &[(D1, 1.0)]);
    let src = make_source_db(holder.path(), &[data_row("uo", day0, "v1", &root)]).await;
    let (s, e) = day_iv(D1);
    insert_raw(
        &src,
        "uo_ow",
        "uo",
        (&s, &e),
        "v1",
        payload(
            "uo",
            &format!("{s}/{e}"),
            "v1",
            json!({"type": "cassandra", "keyspace": "k"}),
            json!({"type": "numbered_overwrite", "partitionId": 32768,
                   "startRootPartitionId": 0, "endRootPartitionId": 1,
                   "minorVersion": 1, "atomicUpdateGroupSize": 1}),
        ),
    )
    .await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("0 imported"), "{stdout}");
    assert!(stdout.contains("cannot be decoded"), "{stdout}");
    assert_eq!(serve_and_query(ferro.path(), &target, "uo").await, (0, 0.0));
}

/// Extra round 2 High 5: a stored v1 segment and a newer source row whose
/// shard spec is a tombstone but whose loadSpec is a data blob — the data
/// source is rejected and the import exits NON-zero (the stored row is
/// left as is, and the operator is told).
#[tokio::test]
async fn a_mismatched_tombstone_fails_the_import() {
    let blobs = tempfile::tempdir().expect("blobs");
    let h1 = tempfile::tempdir().expect("holder 1");
    let h2 = tempfile::tempdir().expect("holder 2");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let day0 = (D1, D1 + DAY_MS);
    let v1 = make_blob(blobs.path(), "mt_v1", &[(D1, 1.0)]);
    let src1 = make_source_db(h1.path(), &[data_row("mt", day0, "v1", &v1)]).await;
    let (ok, stdout) = import(&src1, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("1 imported"), "{stdout}");
    let v2 = make_blob(blobs.path(), "mt_v2", &[(D1, 2.0)]);
    let src2 = make_source_db(h2.path(), &[]).await;
    let (s, e) = day_iv(D1);
    insert_raw(
        &src2,
        "mt_tomb",
        "mt",
        (&s, &e),
        "v2",
        payload(
            "mt",
            &format!("{s}/{e}"),
            "v2",
            local(&v2),
            json!({"type": "tombstone", "partitionNum": 0, "partitions": 0}),
        ),
    )
    .await;
    for extra in [&["--dry-run"][..], &[]] {
        let (ok, stdout) = import(&src2, blobs.path(), ferro.path(), &target, extra);
        assert!(!ok, "{extra:?}: {stdout}");
        assert!(stdout.contains("Druid tombstone"), "{extra:?}: {stdout}");
    }
    assert_eq!(serve_and_query(ferro.path(), &target, "mt").await, (1, 1.0));
}

/// The remaining non-allowlisted layouts are rejected: several versions, a
/// real tombstone, a range shard, a numbered shard without a core count,
/// an incomplete core set, a truncated source read.
#[tokio::test]
async fn every_unverified_source_layout_is_rejected() {
    let day0 = (D1, D1 + DAY_MS);
    let (s, e) = day_iv(D1);
    let iv = format!("{s}/{e}");
    let shard_cases = [
        (
            "range",
            json!({"type": "range", "partitionNum": 0, "numCorePartitions": 1}),
            "\"range\"",
        ),
        (
            "nocore",
            json!({"type": "numbered", "partitionNum": 0}),
            "missing field `partitions`",
        ),
        (
            "negative core",
            json!({"type": "numbered", "partitionNum": 0, "partitions": -1}),
            "no core partition count",
        ),
        (
            "hashed without core",
            json!({"type": "hashed", "partitionNum": 0, "partitions": 0, "numBuckets": 1}),
            "no core partition count",
        ),
        (
            "partial",
            json!({"type": "numbered", "partitionNum": 0, "partitions": 2}),
            "partition 1 of 2",
        ),
    ];
    for (name, shard, needle) in shard_cases {
        let blobs = tempfile::tempdir().expect("blobs");
        let holder = tempfile::tempdir().expect("holder");
        let ferro = tempfile::tempdir().expect("ferro");
        let meta = tempfile::tempdir().expect("meta");
        let target = meta.path().join("ferrodruid.db");
        let b = make_blob(blobs.path(), "sh", &[(D1, 1.0)]);
        let src = make_source_db(holder.path(), &[]).await;
        insert_raw(
            &src,
            "sh",
            "sh",
            (&s, &e),
            "v1",
            payload("sh", &iv, "v1", local(&b), shard),
        )
        .await;
        let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
        assert!(!ok && stdout.contains(needle), "{name}: {stdout}");
        assert_eq!(
            serve_and_query(ferro.path(), &target, "sh").await,
            (0, 0.0),
            "{name}"
        );
    }
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let a = make_blob(blobs.path(), "a", &[(D1, 1.0)]);
    let b = make_blob(blobs.path(), "b", &[(D1, 2.0)]);
    let src = make_source_db(
        holder.path(),
        &[
            data_row("aa", day0, "v1", &a),
            data_row("vv", day0, "v1", &a),
            data_row("vv", day0, "v2", &b),
            data_row("tb", day0, "v1", &a),
            tombstone_row("tb", (D1 + DAY_MS, D1 + 2 * DAY_MS), "v2"),
            data_row("zz", day0, "v1", &a),
        ],
    )
    .await;
    let (ok, stdout) = import(
        &src,
        blobs.path(),
        ferro.path(),
        &target,
        &["--max-segments", "2"],
    );
    // The truncated read holds the valid `aa` — it is still not imported.
    assert!(
        !ok && stdout.contains("0 imported") && stdout.contains("the discovery is incomplete"),
        "{stdout}"
    );
    assert_eq!(serve_and_query(ferro.path(), &target, "aa").await, (0, 0.0));
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("2 imported"), "{stdout}");
    assert!(
        stdout.contains("2 versions") && stdout.contains("Druid tombstone"),
        "{stdout}"
    );
    assert_eq!(serve_and_query(ferro.path(), &target, "vv").await, (0, 0.0));
    assert_eq!(serve_and_query(ferro.path(), &target, "tb").await, (0, 0.0));
    assert_eq!(serve_and_query(ferro.path(), &target, "zz").await, (1, 1.0));
}

/// Plan (ii) round 1 (High 1/2): a target row the source no longer lists
/// (Druid dropped partition 1; the source now holds 0 and 2) rejects the
/// data source instead of completing the core set; and two spellings of
/// one interval (bare dates vs timestamps) are one segment, not two.
#[tokio::test]
async fn stored_rows_must_still_be_listed_and_spellings_meet() {
    let blobs = tempfile::tempdir().expect("blobs");
    let h1 = tempfile::tempdir().expect("holder 1");
    let h2 = tempfile::tempdir().expect("holder 2");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let (s, e) = day_iv(D1);
    let iv = format!("{s}/{e}");
    let shard = |p: u32| json!({"type": "numbered", "partitionNum": p, "partitions": 2});
    let z: Vec<PathBuf> = (0..3)
        .map(|p| make_blob(blobs.path(), &format!("dp{p}"), &[(D1 + i64::from(p), 1.0)]))
        .collect();
    let src1 = make_source_db(h1.path(), &[]).await;
    for p in [0u32, 1] {
        insert_raw(
            &src1,
            &format!("dp_{p}"),
            "dp",
            (&s, &e),
            "v1",
            payload("dp", &iv, "v1", local(&z[p as usize]), shard(p)),
        )
        .await;
    }
    let (ok, stdout) = import(&src1, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("2 imported"), "{stdout}");
    let src2 = make_source_db(h2.path(), &[]).await;
    for p in [0u32, 2] {
        insert_raw(
            &src2,
            &format!("dp_{p}"),
            "dp",
            (&s, &e),
            "v1",
            payload("dp", &iv, "v1", local(&z[p as usize]), shard(p)),
        )
        .await;
    }
    let (ok, stdout) = import(&src2, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("does not list"), "{stdout}");
    assert_eq!(serve_and_query(ferro.path(), &target, "dp").await, (2, 2.0));

    let h3 = tempfile::tempdir().expect("holder 3");
    let src3 = make_source_db(h3.path(), &[]).await;
    let one = json!({"type": "numbered", "partitionNum": 0, "partitions": 1});
    insert_raw(
        &src3,
        "sp_a",
        "sp",
        ("2024-01-01", "2024-01-02"),
        "v1",
        payload(
            "sp",
            "2024-01-01/2024-01-02",
            "v1",
            local(&z[0]),
            one.clone(),
        ),
    )
    .await;
    insert_raw(
        &src3,
        "sp_b",
        "sp",
        (&s, &e),
        "v1",
        payload("sp", &iv, "v1", local(&z[1]), one),
    )
    .await;
    let (ok, stdout) = import(&src3, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("claim one segment"), "{stdout}");
    assert_eq!(serve_and_query(ferro.path(), &target, "sp").await, (0, 0.0));
}

/// Plan (ii) round 1 (High 7): a source row whose dataSource column cannot
/// be read (over the reader's identity-column cap) could belong to any data
/// source, so nothing is imported.
#[tokio::test]
async fn an_unreadable_data_source_column_stops_everything() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let day0 = (D1, D1 + DAY_MS);
    let a = make_blob(blobs.path(), "h7", &[(D1, 1.0)]);
    let src = make_source_db(holder.path(), &[data_row("h7", day0, "v1", &a)]).await;
    let (s, e) = day_iv(D1);
    let huge = "x".repeat(70 * 1024);
    insert_raw(
        &src,
        "zz_huge",
        &huge,
        (&s, &e),
        "v2",
        payload(
            &huge,
            &format!("{s}/{e}"),
            "v2",
            local(&a),
            json!({"type": "numbered", "partitionNum": 0, "partitions": 1}),
        ),
    )
    .await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("0 imported"), "{stdout}");
    assert!(stdout.contains("the discovery is incomplete"), "{stdout}");
    assert_eq!(serve_and_query(ferro.path(), &target, "h7").await, (0, 0.0));
}

/// The "How to fix" steps for the import: a superseded version that is still
/// used rejects the data source; once Druid marked it unused the import is
/// accepted although the files of the old version are still there.
#[tokio::test]
async fn superseded_rows_block_the_import_only_while_they_are_used() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let day = (D1, D1 + DAY_MS);
    let old = make_blob(blobs.path(), "fix_old", &[(D1, 99.0)]);
    let new = make_blob(blobs.path(), "fix_new", &[(D1, 1.0)]);
    let src = make_source_db(
        holder.path(),
        &[
            data_row("fix", day, "v1", &old),
            data_row("fix", day, "v2", &new),
        ],
    )
    .await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("2 versions"), "{stdout}");
    assert_eq!(
        stdout
            .matches("\nHow to fix a rejected data source")
            .count(),
        1,
        "{stdout}"
    );
    assert_eq!(
        serve_and_query(ferro.path(), &target, "fix").await,
        (0, 0.0)
    );

    let pool = sqlx::SqlitePool::connect(src.to_str().expect("utf8"))
        .await
        .expect("source db");
    sqlx::query("UPDATE druid_segments SET used = 0 WHERE version = 'v1'")
        .execute(&pool)
        .await
        .expect("mark unused");
    pool.close().await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("1 imported"), "{stdout}");
    assert!(!stdout.contains("How to fix"), "{stdout}");
    assert!(old.exists(), "the files of the old version are still there");
    assert_eq!(
        serve_and_query(ferro.path(), &target, "fix").await,
        (1, 1.0)
    );
}

/// Relaxed rules (1.5.3) for the import: days loaded by separate tasks and
/// append-only partitions (core count 0) import, a later day is added by a
/// second run, and two used versions of one day are still rejected.
#[tokio::test]
async fn ordinary_daily_and_append_only_rows_import() {
    let blobs = tempfile::tempdir().expect("blobs");
    let holder = tempfile::tempdir().expect("holder");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let target = meta.path().join("ferrodruid.db");
    let src = make_source_db(holder.path(), &[]).await;
    let add = async |day: i64, version: &str, p: u32, core: u32, value: f64| {
        let (s, e) = day_iv(D1 + day * DAY_MS);
        let name = format!("dd_{day}_{version}_{p}");
        let zip = make_blob(blobs.path(), &name, &[(D1 + day * DAY_MS, value)]);
        insert_raw(
            &src,
            &name,
            "dd",
            (&s, &e),
            version,
            payload(
                "dd",
                &format!("{s}/{e}"),
                version,
                local(&zip),
                json!({"type": "numbered", "partitionNum": p, "partitions": core}),
            ),
        )
        .await;
    };
    add(0, "v7", 0, 0, 1.0).await;
    add(0, "v7", 1, 0, 2.0).await;
    add(1, "v3", 0, 1, 4.0).await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("3 imported"), "{stdout}");
    assert_eq!(serve_and_query(ferro.path(), &target, "dd").await, (3, 7.0));
    add(2, "v5", 0, 1, 8.0).await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(ok && stdout.contains("1 imported"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), &target, "dd").await,
        (4, 15.0)
    );
    add(1, "v9", 0, 1, 100.0).await;
    let (ok, stdout) = import(&src, blobs.path(), ferro.path(), &target, &[]);
    assert!(!ok && stdout.contains("2 versions"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), &target, "dd").await,
        (4, 15.0)
    );
}
