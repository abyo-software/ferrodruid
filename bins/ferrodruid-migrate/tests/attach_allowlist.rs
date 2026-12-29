// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 allowlist tests for `attach` (plan (ii)): a data source is attached
//! only when its layout is positively verified — one version, numbered /
//! hashed shard specs with a complete core partition set, a complete
//! discovery, and a target holding only rows such a run wrote; everything
//! else is rejected with the "How to fix" steps and a
//! non-zero exit.  Also the serving side of stores written by v1.5.2.
//!
//! Each test lays out a Druid local deep-storage tree with FerroDruid's
//! v9 writer, runs the REAL `ferrodruid-migrate attach` binary, then the
//! REAL next-startup path (`Overlord::bootstrap_reload_segments`), and
//! queries through the Historical.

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

/// 1.5.3: the `--druid-segments` list (Druid's used segments) for every
/// segment artifact under `root` that `assess` identifies — the shard spec
/// from its descriptor.json when that states a type, else `numbered` with
/// the number of partitions of its interval and version as the core count.
fn druid_segments_for(root: &Path) -> PathBuf {
    let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
        .args(["assess", "--json", "--deep-storage"])
        .arg(root)
        .output()
        .expect("assess");
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap_or(json!({}));
    let segs = report["segments"].as_array().cloned().unwrap_or_default();
    let key = |s: &serde_json::Value| {
        (
            s["data_source"].as_str().map(str::to_string),
            s["interval"].as_str().map(str::to_string),
            s["version"].as_str().map(str::to_string),
        )
    };
    let mut items = Vec::new();
    for s in &segs {
        let (Some(ds), Some(iv), Some(ver)) = key(s) else {
            continue;
        };
        let Some(p) = s["partition"].as_str().and_then(|p| p.parse::<u64>().ok()) else {
            continue;
        };
        let interval = if iv.contains('/') {
            iv.clone()
        } else {
            iv.replacen('_', "/", 1)
        };
        let core = segs.iter().filter(|o| key(o) == key(s)).count();
        let path = Path::new(s["path"].as_str().unwrap_or(""));
        let descriptor = [
            path.join("descriptor.json"),
            path.parent()
                .map(|d| d.join("descriptor.json"))
                .unwrap_or_default(),
        ]
        .iter()
        .find_map(|d| std::fs::read_to_string(d).ok())
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok());
        let mut shard = descriptor
            .as_ref()
            .and_then(|d| d.get("shardSpec"))
            .filter(|s| s.get("type").is_some())
            .cloned()
            .unwrap_or_else(|| json!({"type": "numbered", "partitions": core}));
        if shard.get("partitionNum").is_none() && shard.get("partitionId").is_none() {
            shard["partitionNum"] = json!(p);
        }
        items.push(json!({
            "dataSource": ds, "interval": interval, "version": ver, "shardSpec": shard,
            "loadSpec": {"type": "local", "path": s["path"]},
        }));
    }
    let file = root.join("druid-segments.json");
    std::fs::write(&file, serde_json::Value::Array(items).to_string()).expect("write list");
    file
}

/// Write one Druid-layout segment `<root>/<ds>/<start>_<end>/<version>/0/`
/// (raw smoosh `index/` + partition-level `descriptor.json`) holding
/// `rows` of `(__time, value)`.
fn write_druid_segment(
    root: &Path,
    ds: &str,
    (start, end): (i64, i64),
    version: &str,
    rows: &[(i64, f64)],
) {
    let part = root
        .join(ds)
        .join(format!("{}_{}", iso(start), iso(end)))
        .join(version)
        .join("0");
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(rows.iter().map(|r| r.0).collect())
        .add_string_column("tag", rows.iter().map(|_| version.to_string()).collect())
        .add_double_column("value", true, rows.iter().map(|r| r.1).collect())
        .build()
        .expect("build segment");
    std::fs::create_dir_all(part.join("index")).expect("mkdir");
    write_segment_v9(&seg, &part.join("index")).expect("write v9");
    std::fs::write(
        part.join("descriptor.json"),
        json!({
            "dataSource": ds,
            "interval": format!("{}/{}", iso(start), iso(end)),
            "version": version,
            "shardSpec": {"type": "numbered", "partitionNum": 0, "partitions": 1},
        })
        .to_string(),
    )
    .expect("descriptor");
}

/// Run attach over `druid_root` into a fresh ferro deep storage + store;
/// return (attach stdout, ferro base, store path).
fn attach(druid_root: &Path, dry_run: bool) -> (String, tempfile::TempDir, tempfile::TempDir) {
    let ferro = tempfile::tempdir().expect("ferro base");
    let meta = tempfile::tempdir().expect("meta dir");
    let db = meta.path().join("ferrodruid.db");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"));
    cmd.arg("attach")
        .arg("--deep-storage")
        .arg(druid_root)
        .arg("--druid-segments")
        .arg(druid_segments_for(druid_root))
        .arg("--ferro-deep-storage")
        .arg(ferro.path())
        .arg("--metadata-uri")
        .arg(&db);
    if dry_run {
        cmd.arg("--dry-run");
    }
    let out = cmd.output().expect("spawn attach");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let rejected = stdout.lines().any(|l| l.starts_with("FAILED"));
    assert_eq!(
        out.status.success(),
        !rejected,
        "the exit status follows the report: {stdout} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    (stdout, ferro, meta)
}

/// Bootstrap-reload the attached store (the next `serve` startup) and
/// return (rows, sum(value), reloaded segment count).
async fn serve_and_query(ferro: &Path, meta: &Path, ds: &str) -> (i64, f64, usize) {
    let store = MetadataStore::new_sqlite(meta.join("ferrodruid.db").to_str().expect("utf8"))
        .await
        .expect("open store");
    store.initialize().await.expect("init");
    let cache = tempfile::tempdir().expect("cache");
    let historical = Arc::new(ferrodruid_historical::Historical::new(
        cache.path().to_path_buf(),
        10_000_000,
    ));
    let deep: Arc<dyn DeepStorage> = Arc::new(LocalDeepStorage::new(ferro.to_path_buf()));
    let overlord =
        ferrodruid_overlord::Overlord::with_executor(Arc::new(store), Arc::clone(&historical))
            .with_deep_storage(deep);
    let reloaded = overlord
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
    (cnt, sum, reloaded)
}

/// Write one partition `<root>/<ds>/<start>_<end>/<version>/<partition>/`
/// with an explicit `shardSpec` (`None`: no descriptor.json at all, the
/// layout Druid's own deep storage writes).
fn write_partition(
    root: &Path,
    ds: &str,
    (start, end): (i64, i64),
    version: &str,
    partition: u32,
    shard: Option<serde_json::Value>,
    rows: &[(i64, f64)],
) {
    let part = root
        .join(ds)
        .join(format!("{}_{}", iso(start), iso(end)))
        .join(version)
        .join(partition.to_string());
    let seg = SegmentDataBuilder::new()
        .add_timestamp_column(rows.iter().map(|r| r.0).collect())
        .add_string_column("tag", rows.iter().map(|_| version.to_string()).collect())
        .add_double_column("value", true, rows.iter().map(|r| r.1).collect())
        .build()
        .expect("build segment");
    std::fs::create_dir_all(part.join("index")).expect("mkdir");
    write_segment_v9(&seg, &part.join("index")).expect("write v9");
    if let Some(shard) = shard {
        std::fs::write(
            part.join("descriptor.json"),
            json!({
                "dataSource": ds,
                "interval": format!("{}/{}", iso(start), iso(end)),
                "version": version,
                "shardSpec": shard,
            })
            .to_string(),
        )
        .expect("descriptor");
    }
}

fn numbered(partition: u32, core: u32) -> Option<serde_json::Value> {
    Some(json!({"type": "numbered", "partitionNum": partition, "partitions": core}))
}

/// Positive: one version, two days, numbered (core 2, both present) and
/// hashed (core 1) shard specs — attached and served in full; a re-run
/// skips every segment and still exits 0.
#[tokio::test]
async fn the_simple_allowed_layout_attaches_and_serves() {
    let druid = tempfile::tempdir().expect("druid root");
    let d2 = (D1 + DAY_MS, D1 + 2 * DAY_MS);
    write_partition(
        druid.path(),
        "ok",
        (D1, D1 + DAY_MS),
        "v1",
        0,
        numbered(0, 2),
        &[(D1, 1.0)],
    );
    write_partition(
        druid.path(),
        "ok",
        (D1, D1 + DAY_MS),
        "v1",
        1,
        numbered(1, 2),
        &[(D1 + 1, 2.0)],
    );
    write_partition(
        druid.path(),
        "ok",
        d2,
        "v1",
        0,
        Some(json!({"type": "hashed", "partitionNum": 0, "partitions": 1, "numBuckets": 1})),
        &[(d2.0, 4.0), (d2.0 + 1, 8.0)],
    );
    let (stdout, ferro, meta) = attach(druid.path(), false);
    assert!(
        stdout.contains("3 attached") && stdout.contains("0 failed"),
        "{stdout}"
    );
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "ok").await,
        (4, 15.0, 3)
    );
    let rerun = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
        .arg("attach")
        .arg("--deep-storage")
        .arg(druid.path())
        .arg("--druid-segments")
        .arg(druid_segments_for(druid.path()))
        .arg("--ferro-deep-storage")
        .arg(ferro.path())
        .arg("--metadata-uri")
        .arg(meta.path().join("ferrodruid.db"))
        .output()
        .expect("re-run");
    let out = String::from_utf8_lossy(&rerun.stdout).into_owned();
    assert!(rerun.status.success(), "{out}");
    assert!(out.contains("3 skipped (already attached)"), "{out}");
}

/// Every non-allowlisted layout is rejected with the remedy, writes nothing,
/// and exits non-zero: several versions, an incomplete core set, a path-only
/// range / numbered_overwrite shards, a numbered shard without a core
/// count.
#[tokio::test]
async fn every_unverified_layout_is_rejected() {
    let day = (D1, D1 + DAY_MS);
    type Build = Box<dyn Fn(&Path)>;
    let cases: Vec<(&str, Build, &str)> = vec![
        (
            "versions",
            Box::new(move |r: &Path| {
                write_partition(r, "x", day, "v1", 0, numbered(0, 1), &[(D1, 1.0)]);
                write_partition(r, "x", day, "v2", 0, numbered(0, 1), &[(D1, 2.0)]);
            }),
            "2 versions",
        ),
        (
            "incomplete",
            Box::new(move |r: &Path| {
                write_partition(r, "x", day, "v1", 0, numbered(0, 2), &[(D1, 1.0)]);
            }),
            "partition 1 of 2 is missing",
        ),
        (
            "range",
            Box::new(move |r: &Path| {
                write_partition(
                    r,
                    "x",
                    day,
                    "v1",
                    0,
                    Some(json!({"type": "range", "partitionNum": 0, "numCorePartitions": 1})),
                    &[(D1, 1.0)],
                );
            }),
            "\"range\"",
        ),
        (
            "overwrite",
            Box::new(move |r: &Path| {
                write_partition(r, "x", day, "v1", 0, numbered(0, 1), &[(D1, 1.0)]);
                write_partition(
                    r,
                    "x",
                    day,
                    "v1",
                    32_768,
                    Some(json!({"type": "numbered_overwrite", "partitionId": 32768,
                                "startRootPartitionId": 0, "endRootPartitionId": 1,
                                "minorVersion": 1, "atomicUpdateGroupSize": 1})),
                    &[(D1, 9.0)],
                );
            }),
            "numbered_overwrite",
        ),
        (
            "no-core",
            Box::new(move |r: &Path| {
                write_partition(
                    r,
                    "x",
                    day,
                    "v1",
                    0,
                    Some(json!({"type": "numbered", "partitionNum": 0})),
                    &[(D1, 1.0)],
                );
            }),
            "no core partition count",
        ),
    ];
    for (name, build, needle) in cases {
        let druid = tempfile::tempdir().expect("druid root");
        build(druid.path());
        let (stdout, ferro, meta) = attach(druid.path(), false);
        assert!(stdout.contains("0 attached"), "{name}: {stdout}");
        assert!(stdout.contains(needle), "{name}: {stdout}");
        assert!(
            stdout.contains("How to fix a rejected data source"),
            "{name}: {stdout}"
        );
        assert_eq!(
            serve_and_query(ferro.path(), meta.path(), "x").await,
            (0, 0.0, 0),
            "{name}"
        );
    }
}

/// Extra round 2 High 3: a target that already holds a DISABLED (unused)
/// segment-lock overwrite row of the data source rejects the attach of
/// its root partition (re-enabling would serve both).
#[tokio::test]
async fn a_disabled_overwrite_row_in_the_target_rejects_the_data_source() {
    let day = (D1, D1 + DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "dis",
        day,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    {
        let store = MetadataStore::new_sqlite(db.to_str().expect("utf8"))
            .await
            .expect("store");
        store.initialize().await.expect("init");
        store
            .insert_segment(&ferrodruid_metadata::SegmentMetadataRow {
                id: format!("dis_{}_{}_v1_32768", iso(day.0), iso(day.1)),
                data_source: "dis".to_string(),
                created_date: "2026-01-01T00:00:00.000Z".to_string(),
                start: iso(day.0),
                end: iso(day.1),
                version: "v1".to_string(),
                used: false,
                payload: json!({"attachedFrom": "/1.5.2", "dataSource": "dis",
                                "druidPartitionNum": 32768}),
            })
            .await
            .expect("stored disabled overwrite row");
    }
    let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
        .arg("attach")
        .arg("--deep-storage")
        .arg(druid.path())
        .arg("--druid-segments")
        .arg(druid_segments_for(druid.path()))
        .arg("--ferro-deep-storage")
        .arg(ferro.path())
        .arg("--metadata-uri")
        .arg(&db)
        .output()
        .expect("attach");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(!out.status.success(), "{stdout}");
    assert!(stdout.contains("0 attached"), "{stdout}");
    assert!(stdout.contains("unused (disabled or dropped)"), "{stdout}");
}

/// Extra round 2 High 4: a directory of the tree that cannot be read makes
/// the discovery incomplete, so nothing is attached (the unreadable
/// directory could hold a newer version).
#[cfg(unix)]
#[tokio::test]
async fn an_unreadable_directory_rejects_everything() {
    use std::os::unix::fs::PermissionsExt as _;
    let day = (D1, D1 + DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "io",
        day,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    write_partition(
        druid.path(),
        "io",
        day,
        "v2",
        0,
        numbered(0, 1),
        &[(D1, 2.0)],
    );
    let hidden = druid
        .path()
        .join("io")
        .join(format!("{}_{}", iso(day.0), iso(day.1)))
        .join("v2");
    std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o000)).expect("chmod");
    if std::fs::read_dir(&hidden).is_ok() {
        // Running as root: permissions do not hide the directory.
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        eprintln!("skipped: the directory stays readable (root)");
        return;
    }
    let (stdout, ferro, meta) = attach(druid.path(), false);
    std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    assert!(stdout.contains("0 attached"), "{stdout}");
    assert!(stdout.contains("the discovery is incomplete"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "io").await,
        (0, 0.0, 0)
    );
}

/// A discovery stopped by --max-segments, and a second version into a
/// store that already holds the first, are rejected.
#[tokio::test]
async fn truncated_discovery_and_a_second_version_are_rejected() {
    let day = (D1, D1 + DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "t",
        day,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    write_partition(
        druid.path(),
        "u",
        day,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let run = |root: &Path, extra: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
            .arg("attach")
            .args(extra)
            .arg("--deep-storage")
            .arg(root)
            .arg("--druid-segments")
            .arg(druid_segments_for(root))
            .arg("--ferro-deep-storage")
            .arg(ferro.path())
            .arg("--metadata-uri")
            .arg(&db)
            .output()
            .expect("attach");
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        )
    };
    let (ok, stdout) = run(druid.path(), &["--max-segments", "1"]);
    assert!(
        !ok && stdout.contains("0 attached") && stdout.contains("--max-segments"),
        "{stdout}"
    );
    let (ok, stdout) = run(druid.path(), &[]);
    assert!(ok && stdout.contains("2 attached"), "{stdout}");
    let newer = tempfile::tempdir().expect("newer root");
    write_partition(
        newer.path(),
        "t",
        day,
        "v2",
        0,
        numbered(0, 1),
        &[(D1, 5.0)],
    );
    let (ok, stdout) = run(newer.path(), &[]);
    assert!(!ok && stdout.contains("does not list"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "t").await,
        (1, 1.0, 2)
    );
}

/// A store written by 1.5.2 (both versions attached) is still served
/// through the Druid timeline at startup (only the newest version).
#[tokio::test]
async fn a_v152_store_with_both_versions_serves_the_newest() {
    let day = (D1, D1 + DAY_MS);
    let r1 = tempfile::tempdir().expect("root 1");
    let r2 = tempfile::tempdir().expect("root 2");
    write_druid_segment(r1.path(), "old", day, "v1", &[(D1, 1.0), (D1 + 1, 2.0)]);
    write_druid_segment(r2.path(), "old", day, "v2", &[(D1, 5.0)]);
    let ferro = tempfile::tempdir().expect("ferro");
    let m1 = tempfile::tempdir().expect("meta 1");
    let m2 = tempfile::tempdir().expect("meta 2");
    for (root, meta) in [(r1.path(), m1.path()), (r2.path(), m2.path())] {
        let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
            .arg("attach")
            .arg("--deep-storage")
            .arg(root)
            .arg("--druid-segments")
            .arg(druid_segments_for(root))
            .arg("--ferro-deep-storage")
            .arg(ferro.path())
            .arg("--metadata-uri")
            .arg(meta.join("ferrodruid.db"))
            .output()
            .expect("spawn attach");
        assert!(String::from_utf8_lossy(&out.stdout).contains("1 attached"));
    }
    // Merge store 2's row into store 1, as a 1.5.2 attach of both would.
    let s1 = MetadataStore::new_sqlite(m1.path().join("ferrodruid.db").to_str().expect("utf8"))
        .await
        .expect("s1");
    let s2 = MetadataStore::new_sqlite(m2.path().join("ferrodruid.db").to_str().expect("utf8"))
        .await
        .expect("s2");
    // A real v1.5.2 row carries none of the 1.5.3 timeline fields.
    for mut row in s1
        .get_used_segments("old")
        .await
        .expect("rows")
        .into_iter()
        .chain(s2.get_used_segments("old").await.expect("rows"))
    {
        if let Some(obj) = row.payload.as_object_mut() {
            obj.remove("druidPartitionNum");
            obj.remove("druidCorePartitions");
        }
        s1.insert_segment(&row).await.expect("merge");
    }
    drop((s1, s2));
    assert_eq!(
        serve_and_query(ferro.path(), m1.path(), "old").await,
        (1, 5.0, 1)
    );
}

/// Full-diff review: a v1.5.2 store with a PARTLY overlapping newer version
/// (no 1.5.3 timeline fields) is served Druid's way at startup.
#[tokio::test]
async fn a_v152_store_with_a_partial_overlap_serves_the_uncovered_part() {
    let r1 = tempfile::tempdir().expect("root 1");
    let r2 = tempfile::tempdir().expect("root 2");
    write_druid_segment(
        r1.path(),
        "pp",
        (D1, D1 + 2 * DAY_MS),
        "v1",
        &[(D1, 1.0), (D1 + DAY_MS, 2.0)],
    );
    write_druid_segment(
        r2.path(),
        "pp",
        (D1 + DAY_MS, D1 + 2 * DAY_MS),
        "v2",
        &[(D1 + DAY_MS, 7.0)],
    );
    let ferro = tempfile::tempdir().expect("ferro");
    let m1 = tempfile::tempdir().expect("meta 1");
    let m2 = tempfile::tempdir().expect("meta 2");
    for (root, meta) in [(r1.path(), m1.path()), (r2.path(), m2.path())] {
        let out = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"))
            .arg("attach")
            .arg("--deep-storage")
            .arg(root)
            .arg("--druid-segments")
            .arg(druid_segments_for(root))
            .arg("--ferro-deep-storage")
            .arg(ferro.path())
            .arg("--metadata-uri")
            .arg(meta.join("ferrodruid.db"))
            .output()
            .expect("spawn attach");
        assert!(String::from_utf8_lossy(&out.stdout).contains("1 attached"));
    }
    let s1 = MetadataStore::new_sqlite(m1.path().join("ferrodruid.db").to_str().expect("utf8"))
        .await
        .expect("s1");
    let s2 = MetadataStore::new_sqlite(m2.path().join("ferrodruid.db").to_str().expect("utf8"))
        .await
        .expect("s2");
    for mut row in s1
        .get_used_segments("pp")
        .await
        .expect("rows")
        .into_iter()
        .chain(s2.get_used_segments("pp").await.expect("rows"))
    {
        if let Some(obj) = row.payload.as_object_mut() {
            obj.remove("druidPartitionNum");
            obj.remove("druidCorePartitions");
        }
        s1.insert_segment(&row).await.expect("merge");
    }
    drop((s1, s2));
    assert_eq!(
        serve_and_query(ferro.path(), m1.path(), "pp").await,
        (2, 8.0, 2)
    );
}

/// Run attach over `root` into `ferro` / `db` with an explicit
/// `--druid-segments` file (or none); return (exit success, stdout).
fn attach_with(root: &Path, ferro: &Path, db: &Path, list: Option<&Path>) -> (bool, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ferrodruid-migrate"));
    cmd.arg("attach")
        .arg("--deep-storage")
        .arg(root)
        .arg("--ferro-deep-storage")
        .arg(ferro)
        .arg("--metadata-uri")
        .arg(db);
    if let Some(list) = list {
        cmd.arg("--druid-segments").arg(list);
    }
    let out = cmd.output().expect("attach");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    (out.status.success(), stdout)
}

/// Extra round 2 / plan (ii) round 1 (High 3/4/8): deep storage alone cannot
/// tell which segments Druid serves. Without `--druid-segments` nothing is
/// attached; an artifact the list does not hold (a dropped / overwritten
/// segment whose files Druid keeps), a listed segment without an artifact,
/// and a listed tombstone each reject the data source. A path-only tree
/// (what Druid writes) with the list is attached and served.
#[tokio::test]
async fn the_used_segment_list_decides() {
    let d1 = (D1, D1 + DAY_MS);
    let d2 = (D1 + DAY_MS, D1 + 2 * DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(druid.path(), "p", d1, "v1", 0, None, &[(D1, 1.0)]);
    write_partition(druid.path(), "p", d2, "v1", 0, None, &[(d2.0, 2.0)]);
    let full = druid_segments_for(druid.path());
    let items: Vec<serde_json::Value> =
        serde_json::from_str(&std::fs::read_to_string(&full).expect("list")).expect("json");
    assert_eq!(items.len(), 2);
    let lists = tempfile::tempdir().expect("lists");
    let write = |name: &str, v: Vec<serde_json::Value>| {
        let f = lists.path().join(name);
        std::fs::write(&f, serde_json::Value::Array(v).to_string()).expect("write");
        f
    };
    let only_first = write("first.json", vec![items[0].clone()]);
    let mut extra = items.clone();
    let mut ghost = items[0].clone();
    ghost["interval"] = json!(format!("{}/{}", iso(D1 + 2 * DAY_MS), iso(D1 + 3 * DAY_MS)));
    extra.push(ghost);
    let extra = write("extra.json", extra);
    let mut tomb = items.clone();
    let mut t = items[0].clone();
    t["version"] = json!("v2");
    t["shardSpec"] = json!({"type": "tombstone", "partitionNum": 0, "partitions": 0});
    t["loadSpec"] = json!({"type": "tombstone", "path": null});
    tomb.push(t);
    let tomb = write("tomb.json", tomb);
    for (name, list, needle) in [
        ("no list", None, "without --druid-segments"),
        (
            "unlisted artifact",
            Some(only_first.as_path()),
            "is not a used segment",
        ),
        (
            "listed without artifact",
            Some(extra.as_path()),
            "has no artifact",
        ),
        ("listed tombstone", Some(tomb.as_path()), "Druid tombstone"),
    ] {
        let ferro = tempfile::tempdir().expect("ferro");
        let meta = tempfile::tempdir().expect("meta");
        let db = meta.path().join("ferrodruid.db");
        let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, list);
        assert!(!ok && stdout.contains("0 attached"), "{name}: {stdout}");
        assert!(stdout.contains(needle), "{name}: {stdout}");
        assert_eq!(
            serve_and_query(ferro.path(), meta.path(), "p").await,
            (0, 0.0, 0),
            "{name}"
        );
    }
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&full));
    assert!(ok && stdout.contains("2 attached"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "p").await,
        (2, 3.0, 2)
    );
    // Round 2 (High 1): the listed shard spec is what is stored, so a
    // re-run accepts its own rows.
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&full));
    assert!(ok && stdout.contains("2 skipped"), "{stdout}");
}

/// Plan (ii) round 2 (High 1): the shard spec of the used-segment list wins
/// over a descriptor's — a descriptor claiming 2 core partitions next to a
/// list stating 1 is attached complete and served.
#[tokio::test]
async fn the_listed_shard_spec_is_persisted() {
    let day = (D1, D1 + DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "ls",
        day,
        "v1",
        0,
        numbered(0, 2),
        &[(D1, 1.0)],
    );
    let lists = tempfile::tempdir().expect("lists");
    let list = lists.path().join("list.json");
    std::fs::write(
        &list,
        json!([{
            "dataSource": "ls",
            "interval": format!("{}/{}", iso(day.0), iso(day.1)),
            "version": "v1",
            "shardSpec": {"type": "numbered", "partitionNum": 0, "partitions": 1},
            "loadSpec": {"type": "local", "path": "/x"},
        }])
        .to_string(),
    )
    .expect("list");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(ok && stdout.contains("1 attached"), "{stdout}");
    // Round 3 (Low): read the stored spec back — a row without one would
    // still be served, as a legacy row.
    assert_eq!(stored_shards(&db, "ls").await, [numbered_core(1)]);
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "ls").await,
        (1, 1.0, 1)
    );
    // And a re-run with the conflicting descriptor accepts its own row.
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(ok && stdout.contains("1 skipped"), "{stdout}");
    assert_eq!(stored_shards(&db, "ls").await, [numbered_core(1)]);
}

/// The `(druidShardType, druidCorePartitions)` payload values of every
/// stored row of `ds`.
async fn stored_shards(db: &Path, ds: &str) -> Vec<(serde_json::Value, serde_json::Value)> {
    MetadataStore::new_sqlite(db.to_str().expect("utf8"))
        .await
        .expect("store")
        .get_segments_of(ds)
        .await
        .expect("rows")
        .iter()
        .map(|r| {
            (
                r.payload["druidShardType"].clone(),
                r.payload["druidCorePartitions"].clone(),
            )
        })
        .collect()
}

fn numbered_core(core: u32) -> (serde_json::Value, serde_json::Value) {
    (json!("numbered"), json!(core))
}

/// Plan (ii) round 3 (High): two data sources whose segments share one
/// `_`-joined id. One is listed with 1 core partition; the other is an
/// unlisted artifact whose descriptor states 2. The rejected one must not
/// lend its shard spec to the accepted one (stored with 2 core partitions,
/// the only segment would be suppressed as an incomplete set). Both roles
/// are tried, so the scan order does not matter.
#[tokio::test]
async fn a_rejected_artifact_with_the_same_id_does_not_change_the_stored_shard_spec() {
    const Y2020: i64 = 1_577_836_800_000;
    const Y2021: i64 = 1_609_459_200_000;
    const Y2022: i64 = 1_640_995_200_000;
    let long_version = format!("{}_v", iso(Y2022));
    let long_ds = format!("x_{}", iso(Y2020));
    let segments = [
        ("x", (Y2020, Y2021), long_version.as_str()),
        (long_ds.as_str(), (Y2021, Y2022), "v"),
    ];
    for accepted in 0..segments.len() {
        let druid = tempfile::tempdir().expect("druid root");
        for (i, (ds, iv, version)) in segments.iter().enumerate() {
            let core = if i == accepted { 1 } else { 2 };
            let shard = numbered(0, core);
            write_partition(druid.path(), ds, *iv, version, 0, shard, &[(iv.0, 1.0)]);
        }
        let (ds, iv, version) = segments[accepted];
        let lists = tempfile::tempdir().expect("lists");
        let list = lists.path().join("list.json");
        std::fs::write(
            &list,
            json!([{
                "dataSource": ds,
                "interval": format!("{}/{}", iso(iv.0), iso(iv.1)),
                "version": version,
                "shardSpec": {"type": "numbered", "partitionNum": 0, "partitions": 1},
                "loadSpec": {"type": "local", "path": "/x"},
            }])
            .to_string(),
        )
        .expect("list");
        let ferro = tempfile::tempdir().expect("ferro");
        let meta = tempfile::tempdir().expect("meta");
        let db = meta.path().join("ferrodruid.db");
        let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
        // The unlisted data source is rejected, so the run is not a success.
        assert!(!ok && stdout.contains("1 attached"), "{ds}: {stdout}");
        assert_eq!(
            stored_shards(&db, ds).await,
            [numbered_core(1)],
            "{ds}: {stdout}"
        );
        assert_eq!(
            serve_and_query(ferro.path(), meta.path(), ds).await,
            (1, 1.0, 1),
            "{ds}"
        );
    }
}

/// Plan (ii) round 2 (Medium 3): a stored row without a recorded sha256
/// cannot be compared with the source, so the data source is rejected.
#[tokio::test]
async fn a_stored_row_without_a_digest_rejects_the_data_source() {
    let day = (D1, D1 + DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "nd",
        day,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    let list = druid_segments_for(druid.path());
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let (ok, _) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(ok);
    let store = MetadataStore::new_sqlite(db.to_str().expect("utf8"))
        .await
        .expect("store");
    let mut row = store.get_segments_of("nd").await.expect("rows").remove(0);
    if let Some(ls) = row
        .payload
        .get_mut("loadSpec")
        .and_then(serde_json::Value::as_object_mut)
    {
        ls.remove("sha256");
    }
    store
        .delete_segments(std::slice::from_ref(&row.id))
        .await
        .expect("delete");
    store.insert_segment(&row).await.expect("reinsert");
    drop(store);
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(
        !ok && stdout.contains("sha256 differs or is missing"),
        "{stdout}"
    );
}

/// Plan (ii) rounds 1-2 (High 5 / High 2): when a write of a data source
/// fails after others of it were uploaded, none of its rows is committed
/// (one transaction per data source), and the run exits non-zero.
#[tokio::test]
async fn a_failed_write_rolls_the_data_source_back() {
    let d1 = (D1, D1 + DAY_MS);
    let d2 = (D1 + DAY_MS, D1 + 2 * DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "rb",
        d1,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    write_partition(
        druid.path(),
        "rb",
        d2,
        "v1",
        0,
        numbered(0, 1),
        &[(d2.0, 2.0)],
    );
    let list = druid_segments_for(druid.path());
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    // The second segment's blob directory is taken by a plain file.
    let second = format!("rb_{}_{}_v1_0", iso(d2.0), iso(d2.1));
    std::fs::create_dir_all(ferro.path().join("rb")).expect("mkdir");
    std::fs::write(ferro.path().join("rb").join(&second), b"in the way").expect("block");
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(!ok, "{stdout}");
    assert!(stdout.contains("not committed"), "{stdout}");
    let store = MetadataStore::new_sqlite(db.to_str().expect("utf8"))
        .await
        .expect("store");
    assert!(
        store.get_segments_of("rb").await.expect("rows").is_empty(),
        "{stdout}"
    );
}

/// Plan (ii) round 1 (High 6): a segment already in the target is validated
/// again — a source artifact that no longer reads rejects the data source,
/// and its new segments are not written.
#[tokio::test]
async fn an_existing_segment_is_validated_again() {
    let d1 = (D1, D1 + DAY_MS);
    let d2 = (D1 + DAY_MS, D1 + 2 * DAY_MS);
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(
        druid.path(),
        "ev",
        d1,
        "v1",
        0,
        numbered(0, 1),
        &[(D1, 1.0)],
    );
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let (ok, stdout) = attach_with(
        druid.path(),
        ferro.path(),
        &db,
        Some(&druid_segments_for(druid.path())),
    );
    assert!(ok && stdout.contains("1 attached"), "{stdout}");
    write_partition(
        druid.path(),
        "ev",
        d2,
        "v1",
        0,
        numbered(0, 1),
        &[(d2.0, 2.0)],
    );
    let list = druid_segments_for(druid.path());
    let smoosh = druid
        .path()
        .join("ev")
        .join(format!("{}_{}", iso(d1.0), iso(d1.1)))
        .join("v1")
        .join("0")
        .join("index")
        .join("meta.smoosh");
    std::fs::write(&smoosh, b"not a smoosh file").expect("corrupt");
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&list));
    assert!(!ok && stdout.contains("0 attached"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "ev").await,
        (1, 1.0, 1)
    );
}

/// The "How to fix" steps, in the states a real Druid 31 goes through
/// (2026-12-19 run): after compaction the old segments are still used (two
/// versions); once they are unused their files remain, so attach still
/// rejects; only after the kill task removed those files does it attach.
#[tokio::test]
async fn the_remedy_steps_lead_to_an_attach() {
    let days = [(D1, D1 + DAY_MS), (D1 + DAY_MS, D1 + 2 * DAY_MS)];
    let druid = tempfile::tempdir().expect("druid root");
    for (i, day) in days.iter().enumerate() {
        let rows = [(day.0, 1.0 + i as f64)];
        write_partition(druid.path(), "fix", *day, "old", 0, None, &[(day.0, 99.0)]);
        write_partition(druid.path(), "fix", *day, "new", 0, None, &rows);
    }
    let both = druid_segments_for(druid.path());
    let items: Vec<serde_json::Value> =
        serde_json::from_str(&std::fs::read_to_string(&both).expect("list")).expect("json");
    assert_eq!(items.len(), 4);
    let current: Vec<_> = items.iter().filter(|s| s["version"] == "new").collect();
    let lists = tempfile::tempdir().expect("lists");
    let used = lists.path().join("used.json");
    std::fs::write(&used, json!(current).to_string()).expect("write list");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");

    // Right after compaction, then once the Coordinator marked the old
    // segments unused: rejected both times, with the steps printed ONCE.
    for (list, needle) in [(&both, "2 versions"), (&used, "is not a used segment")] {
        let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(list));
        assert!(!ok && stdout.contains("0 attached"), "{stdout}");
        assert!(stdout.contains(needle), "{stdout}");
        assert_eq!(
            stdout
                .matches("\nHow to fix a rejected data source")
                .count(),
            1,
            "{stdout}"
        );
        for step in [
            "import-druid-metadata",
            "\"type\": \"compact\"",
            "\"type\": \"kill\"",
            "THIS DELETES DATA FOR GOOD. Back up",
            "UNUSED segment",
            "First rule out a wrong list",
            "Wait until the task status is SUCCESS",
            "Note the versions",
            "/unusedSegments?interval=<start>_<end>",
        ] {
            assert!(stdout.contains(step), "{step}: {stdout}");
        }
    }
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "fix").await,
        (0, 0.0, 0)
    );

    // The kill task removed the files of the old version.
    for (s, e) in days {
        let interval = format!("{}_{}", iso(s), iso(e));
        std::fs::remove_dir_all(druid.path().join("fix").join(interval).join("old"))
            .expect("remove the old version");
    }
    let (ok, stdout) = attach_with(druid.path(), ferro.path(), &db, Some(&used));
    assert!(ok && stdout.contains("2 attached"), "{stdout}");
    assert!(!stdout.contains("How to fix"), "{stdout}");
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "fix").await,
        (2, 3.0, 2)
    );
}

/// One `--druid-segments` item.
fn listed(
    ds: &str,
    (s, e): (i64, i64),
    version: &str,
    partition: u32,
    core: u32,
) -> serde_json::Value {
    json!({
        "dataSource": ds, "interval": format!("{}/{}", iso(s), iso(e)), "version": version,
        "shardSpec": {"type": "numbered", "partitionNum": partition, "partitions": core},
        "loadSpec": {"type": "local", "path": "/x"},
    })
}

/// Attach `root` with exactly `list` into a fresh target; returns
/// (exit ok, stdout, (rows, sum, reloaded)).
async fn attach_listed(
    root: &Path,
    ds: &str,
    list: &[serde_json::Value],
) -> (bool, String, (i64, f64, usize)) {
    let lists = tempfile::tempdir().expect("lists");
    let file = lists.path().join("used.json");
    std::fs::write(&file, json!(list).to_string()).expect("write list");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let (ok, stdout) = attach_with(root, ferro.path(), &db, Some(&file));
    let served = serve_and_query(ferro.path(), meta.path(), ds).await;
    (ok, stdout, served)
}

/// One segment of a test tree: (interval, version, partition, core, value);
/// `core == None` leaves it out of the used list.
type Piece = ((i64, i64), &'static str, u32, Option<u32>, f64);

async fn attach_pieces(pieces: &[Piece]) -> (bool, String, (i64, f64, usize)) {
    let druid = tempfile::tempdir().expect("druid root");
    let mut list = Vec::new();
    for (iv, version, p, core, value) in pieces {
        write_partition(druid.path(), "r", *iv, version, *p, None, &[(iv.0, *value)]);
        if let Some(core) = core {
            list.push(listed("r", *iv, version, *p, *core));
        }
    }
    attach_listed(druid.path(), "r", &list).await
}

fn days(from: i64, n: i64) -> (i64, i64) {
    (D1 + from * DAY_MS, D1 + (from + n) * DAY_MS)
}

/// Relaxed rules (1.5.3): versions may differ between intervals that do not
/// overlap, appended-only partitions (core count 0) are all served, and a
/// file Druid no longer serves is skipped when newer listed segments cover
/// its whole interval.
#[tokio::test]
async fn ordinary_daily_and_append_only_layouts_attach() {
    const H: i64 = DAY_MS / 24;
    let hour = |h: i64| (D1 + h * H, D1 + (h + 1) * H);
    /// Name, pieces, (count, sum, days) and the expected skip count.
    type Case<'a> = (&'a str, Vec<Piece>, (i64, f64, usize), &'a str);
    let cases: Vec<Case<'_>> = vec![
        (
            "one load per day",
            vec![
                (days(0, 1), "v3", 0, Some(1), 1.0),
                (days(1, 1), "v1", 0, Some(1), 2.0),
                (days(2, 1), "v2", 0, Some(1), 4.0),
            ],
            (3, 7.0, 3),
            "0 superseded",
        ),
        (
            "append only, with a missing partition number",
            vec![
                (days(0, 1), "v1", 0, Some(0), 1.0),
                (days(0, 1), "v1", 2, Some(0), 2.0),
                (days(1, 1), "v2", 1, Some(0), 4.0),
            ],
            (3, 7.0, 3),
            "0 superseded",
        ),
        (
            "core set plus an appended partition",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(0, 1), "v1", 1, Some(1), 2.0),
            ],
            (2, 3.0, 2),
            "0 superseded",
        ),
        (
            "hour, day and month side by side",
            vec![
                (hour(0), "v5", 0, Some(1), 1.0),
                (hour(1), "v4", 0, Some(0), 2.0),
                (days(1, 1), "v1", 0, Some(1), 4.0),
                (days(2, 29), "v9", 0, Some(1), 8.0),
            ],
            (4, 15.0, 4),
            "0 superseded",
        ),
        (
            "old files of an overwritten day",
            vec![
                (days(0, 1), "v1", 0, None, 100.0),
                (days(0, 1), "v1", 1, None, 100.0),
                (days(0, 1), "v2", 0, Some(1), 1.0),
                (days(1, 1), "v1", 0, Some(1), 2.0),
            ],
            (2, 3.0, 2),
            "2 superseded",
        ),
        (
            "an old three-day file covered by three newer versions",
            vec![
                (days(0, 3), "v1", 0, None, 100.0),
                (days(0, 1), "v2", 0, Some(1), 1.0),
                (days(1, 1), "v3", 0, Some(0), 2.0),
                (days(2, 1), "v4", 0, Some(1), 4.0),
            ],
            (3, 7.0, 3),
            "1 superseded",
        ),
    ];
    for (name, pieces, served, skipped) in cases {
        let (ok, stdout, got) = attach_pieces(&pieces).await;
        assert!(ok, "{name}: {stdout}");
        assert!(stdout.contains(skipped), "{name}: {stdout}");
        assert_eq!(got, served, "{name}: {stdout}");
    }
}

/// What the relaxed rules must still reject, with nothing written.
#[tokio::test]
async fn undecidable_layouts_are_still_rejected() {
    let cases: Vec<(&str, Vec<Piece>, &str)> = vec![
        (
            "two versions of one interval",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(0, 1), "v2", 0, Some(1), 2.0),
                (days(1, 1), "v1", 0, Some(1), 4.0),
            ],
            "2 versions",
        ),
        (
            "two versions of one append-only interval",
            vec![
                (days(0, 1), "v1", 0, Some(0), 1.0),
                (days(0, 1), "v2", 1, Some(0), 2.0),
            ],
            "2 versions",
        ),
        (
            "partial overwrite: a newer day inside a three-day segment",
            vec![
                (days(0, 3), "v1", 0, Some(1), 1.0),
                (days(1, 1), "v2", 0, Some(1), 2.0),
            ],
            "overlapping intervals",
        ),
        (
            "overlap of the same version",
            vec![
                (days(0, 3), "v1", 0, Some(1), 1.0),
                (days(2, 3), "v1", 0, Some(1), 2.0),
            ],
            "overlapping intervals",
        ),
        (
            "a missing core partition next to a good day",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(1, 1), "v2", 1, Some(2), 2.0),
            ],
            "partition 0 of 2 is missing",
        ),
        (
            "core counts 0 and 1 in one interval",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(0, 1), "v1", 1, Some(0), 2.0),
            ],
            "disagree on the core partition count",
        ),
        (
            "an unlisted file that nothing covers (dropped, or an old list)",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(1, 1), "v1", 0, None, 2.0),
            ],
            "is not a used segment",
        ),
        (
            "an unlisted file only partly covered",
            vec![
                (days(0, 3), "v1", 0, None, 100.0),
                (days(0, 1), "v2", 0, Some(1), 1.0),
                (days(2, 1), "v2", 0, Some(1), 2.0),
            ],
            "is not a used segment",
        ),
        (
            "an unlisted file NEWER than the list",
            vec![
                (days(0, 1), "v1", 0, Some(1), 1.0),
                (days(0, 1), "v2", 0, None, 2.0),
            ],
            "is not a used segment",
        ),
        (
            "an unlisted partition of the listed version",
            vec![
                (days(0, 1), "v1", 0, Some(0), 1.0),
                (days(0, 1), "v1", 1, None, 2.0),
            ],
            "is not a used segment",
        ),
    ];
    for (name, pieces, needle) in cases {
        let (ok, stdout, got) = attach_pieces(&pieces).await;
        assert!(!ok && stdout.contains("0 attached"), "{name}: {stdout}");
        assert!(stdout.contains(needle), "{name}: {stdout}");
        assert_eq!(got, (0, 0.0, 0), "{name}");
    }
    // The old version's file is there, but the newer one Druid serves is
    // not: the old file must not be what makes the data source look empty.
    let druid = tempfile::tempdir().expect("druid root");
    write_partition(druid.path(), "r", days(0, 1), "v1", 0, None, &[(D1, 1.0)]);
    let (ok, stdout, got) =
        attach_listed(druid.path(), "r", &[listed("r", days(0, 1), "v2", 0, 1)]).await;
    assert!(!ok && stdout.contains("has no artifact"), "{stdout}");
    assert_eq!(got, (0, 0.0, 0));
}

/// Later runs into the same data source: a new day and a newly appended
/// partition are added to what is there; a day Druid overwrote since is
/// rejected and the stored rows stay as they were.
#[tokio::test]
async fn later_runs_add_intervals_but_never_replace_one() {
    let druid = tempfile::tempdir().expect("druid root");
    let lists = tempfile::tempdir().expect("lists");
    let file = lists.path().join("used.json");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let add = |iv: (i64, i64), version: &str, p: u32, value: f64| {
        write_partition(druid.path(), "r", iv, version, p, None, &[(iv.0, value)]);
    };
    let run = |list: &[serde_json::Value]| {
        std::fs::write(&file, json!(list).to_string()).expect("write list");
        attach_with(druid.path(), ferro.path(), &db, Some(&file))
    };
    add(days(0, 1), "v1", 0, 1.0);
    let mut list = vec![listed("r", days(0, 1), "v1", 0, 0)];
    let (ok, stdout) = run(&list);
    assert!(ok && stdout.contains("1 attached"), "{stdout}");

    add(days(0, 1), "v1", 1, 2.0);
    add(days(1, 1), "v2", 0, 4.0);
    list.push(listed("r", days(0, 1), "v1", 1, 0));
    list.push(listed("r", days(1, 1), "v2", 0, 1));
    let (ok, stdout) = run(&list);
    assert!(
        ok && stdout.contains("2 attached") && stdout.contains("1 skipped"),
        "{stdout}"
    );
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "r").await,
        (3, 7.0, 3)
    );

    add(days(1, 1), "v3", 0, 100.0);
    list[2] = listed("r", days(1, 1), "v3", 0, 1);
    let (ok, stdout) = run(&list);
    assert!(
        !ok && stdout.contains("0 attached") && stdout.contains("does not list"),
        "{stdout}"
    );
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "r").await,
        (3, 7.0, 3),
        "the stored rows stay as they were"
    );
}

/// One column with different types in different days is answered differently
/// from Druid (2026-12-19 run: `GROUP BY` over LONG and DOUBLE days merged
/// 1.5 into 1), so the data source is rejected; a column some days do not
/// have is fine. The second run checks the stored segments too.
#[tokio::test]
async fn a_column_must_have_one_type_in_every_segment() {
    let write = |root: &Path, day: i64, seg: ferrodruid_segment::segment::SegmentData| {
        let (s, e) = days(day, 1);
        let dir = root
            .join("ct")
            .join(format!("{}_{}", iso(s), iso(e)))
            .join(format!("v{day}"))
            .join("0/index");
        std::fs::create_dir_all(&dir).expect("mkdir");
        write_segment_v9(&seg, &dir).expect("write v9");
    };
    let base = |day: i64| {
        SegmentDataBuilder::new()
            .add_timestamp_column(vec![D1 + day * DAY_MS])
            .add_string_column("tag", vec!["a".to_string()])
    };
    let used = |n: i64| -> Vec<serde_json::Value> {
        (0..n)
            .map(|d| listed("ct", days(d, 1), &format!("v{d}"), 0, 1))
            .collect()
    };
    let druid = tempfile::tempdir().expect("druid root");
    let lists = tempfile::tempdir().expect("lists");
    let file = lists.path().join("used.json");
    let ferro = tempfile::tempdir().expect("ferro");
    let meta = tempfile::tempdir().expect("meta");
    let db = meta.path().join("ferrodruid.db");
    let run = |n: i64, ferro: &Path, db: &Path| {
        std::fs::write(&file, json!(used(n)).to_string()).expect("write list");
        attach_with(druid.path(), ferro, db, Some(&file))
    };
    let double = |v: f64| vec![v];
    write(
        druid.path(),
        0,
        base(0)
            .add_double_column("value", true, double(1.5))
            .build()
            .expect("build"),
    );
    write(druid.path(), 1, base(1).build().expect("build"));
    let (ok, stdout) = run(2, ferro.path(), &db);
    assert!(ok && stdout.contains("2 attached"), "{stdout}");
    write(
        druid.path(),
        2,
        base(2)
            .add_long_column("value", true, vec![1])
            .build()
            .expect("build"),
    );
    let fresh = tempfile::tempdir().expect("fresh");
    for (ferro_dir, db_path) in [
        (ferro.path(), db.clone()),
        (fresh.path(), fresh.path().join("fresh.db")),
    ] {
        let (ok, stdout) = run(3, ferro_dir, &db_path);
        assert!(!ok && stdout.contains("0 attached"), "{stdout}");
        assert!(
            stdout.contains("column \"value\" is")
                && stdout.contains("DOUBLE")
                && stdout.contains("LONG"),
            "{stdout}"
        );
    }
    assert_eq!(
        serve_and_query(ferro.path(), meta.path(), "ct").await,
        (2, 1.5, 2),
        "the stored days stay as they were"
    );
}
