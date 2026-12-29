// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Shared fixture for the multi-segment correctness tests.
//!
//! Every test loads the same rows twice: split over several segments, and
//! all in one segment.  A correct broker returns the same answer for both.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use ferrodruid_auth::AuthStore;
use ferrodruid_authz::Authorizer;
use ferrodruid_bitmap::DruidBitmap;
use ferrodruid_broker::Broker;
use ferrodruid_coordinator::Coordinator;
use ferrodruid_historical::Historical;
use ferrodruid_metadata::MetadataStore;
use ferrodruid_msq::MsqManager;
use ferrodruid_overlord::Overlord;
use ferrodruid_rest::{AppState, create_router};
use ferrodruid_segment::SegmentData;
use ferrodruid_segment::column::{ColumnData, StringColumnData};
use serde_json::{Value, json};
use tower::ServiceExt;

/// 2024-01-01T00:00:00Z.
pub const T0: i64 = 1_704_067_200_000;
/// One hour in milliseconds.
pub const HOUR: i64 = 3_600_000;
/// Interval that covers every fixture row.
pub const ALL_TIME: &str = "2024-01-01T00:00:00.000Z/2024-02-01T00:00:00.000Z";

/// One fixture row.
#[derive(Debug, Clone)]
pub struct Row {
    /// Event time.
    pub ts: i64,
    /// Nullable string dimension.
    pub k: Option<String>,
    /// Second string dimension.
    pub city: String,
    /// LONG dimension.
    pub code: i64,
    /// Non-null LONG metric.
    pub v: i64,
    /// Nullable LONG metric.
    pub nv: Option<i64>,
    /// Nullable DOUBLE metric.
    pub x: Option<f64>,
}

impl Row {
    /// A row with neutral values for everything but the key and the metric.
    pub fn new(ts: i64, k: &str, v: i64) -> Self {
        Self {
            ts,
            k: Some(k.to_string()),
            city: "c".to_string(),
            code: 0,
            v,
            nv: None,
            x: None,
        }
    }
}

/// `count` rows per `(key, count)` pair, `v = 1` each.
pub fn counted(ts: i64, counts: &[(&str, usize)]) -> Vec<Row> {
    let mut rows = Vec::new();
    for (key, count) in counts {
        for _ in 0..*count {
            rows.push(Row::new(ts + rows.len() as i64, key, 1));
        }
    }
    rows
}

/// Build a heap segment from fixture rows.
pub fn segment(rows: &[Row]) -> SegmentData {
    let strings = |values: Vec<Option<String>>| {
        ColumnData::String(StringColumnData::from_nullable_values(&values))
    };
    let mut nv_nulls = DruidBitmap::new();
    for (i, row) in rows.iter().enumerate() {
        if row.nv.is_none() {
            nv_nulls.insert(u32::try_from(i).expect("row index"));
        }
    }
    let mut columns = HashMap::new();
    columns.insert(
        "__time".to_string(),
        ColumnData::Long(rows.iter().map(|r| r.ts).collect()),
    );
    columns.insert(
        "k".to_string(),
        strings(rows.iter().map(|r| r.k.clone()).collect()),
    );
    columns.insert(
        "city".to_string(),
        strings(rows.iter().map(|r| Some(r.city.clone())).collect()),
    );
    columns.insert(
        "code".to_string(),
        ColumnData::Long(rows.iter().map(|r| r.code).collect()),
    );
    columns.insert(
        "v".to_string(),
        ColumnData::Long(rows.iter().map(|r| r.v).collect()),
    );
    columns.insert(
        "nv".to_string(),
        ColumnData::LongNullable(rows.iter().map(|r| r.nv.unwrap_or(0)).collect(), nv_nulls),
    );
    columns.insert(
        "x".to_string(),
        ColumnData::Double(rows.iter().map(|r| r.x.unwrap_or(f64::NAN)).collect()),
    );
    let start = rows.iter().map(|r| r.ts).min().unwrap_or(T0);
    let end = rows.iter().map(|r| r.ts).max().unwrap_or(T0);
    SegmentData {
        version: 9,
        num_rows: rows.len(),
        interval: ferrodruid_segment::Interval {
            start_millis: start,
            end_millis: end + 1,
        },
        dimensions: vec!["k".to_string(), "city".to_string(), "code".to_string()],
        metrics: vec!["v".to_string(), "nv".to_string(), "x".to_string()],
        columns,
        time_sorted: rows.windows(2).all(|w| w[0].ts <= w[1].ts),
    }
}

/// Start the REST router over datasource `ev` holding one segment per entry.
pub async fn app(segments: &[Vec<Row>]) -> Router {
    let metadata = MetadataStore::new_in_memory()
        .await
        .expect("create metadata store");
    metadata.initialize().await.expect("initialize schema");
    let metadata = Arc::new(metadata);
    let cache_dir = tempfile::tempdir().expect("tempdir");
    let historical = Historical::new(cache_dir.path().to_path_buf(), 1_000_000_000);
    for (i, rows) in segments.iter().enumerate() {
        let id = format!("ev_seg_{i:03}");
        historical
            .load_segment_with_datasource(&id, "ev", segment(rows))
            .expect("load segment");
    }
    let state = Arc::new(AppState {
        coordinator: Arc::new(Coordinator::new(Arc::clone(&metadata))),
        overlord: Arc::new(Overlord::new(Arc::clone(&metadata))),
        metadata,
        auth_store: Arc::new(parking_lot::RwLock::new(AuthStore::new())),
        auth_cred_dir: None,
        authorizer: Arc::new(Authorizer::new().with_admin_role()),
        auth_enabled: false,
        broker: Arc::new(Broker::new()),
        historicals: vec![Arc::new(historical)],
        start_time: chrono::Utc::now(),
        lookup_manager: Arc::new(ferrodruid_lookup::LookupManager::new()),
        metrics: Arc::new(ferrodruid_telemetry::Metrics::new()),
        msq_manager: Arc::new(MsqManager::new()),
        rate_limit_max_concurrent: 0,
    });
    std::mem::forget(cache_dir);
    create_router(state)
}

/// `(split, single)` routers over the same rows.
pub async fn split_and_single(segments: &[Vec<Row>]) -> (Router, Router) {
    let all: Vec<Row> = segments.iter().flatten().cloned().collect();
    (app(segments).await, app(&[all]).await)
}

/// POST a JSON body, returning the status and the decoded answer.
pub async fn post(app: &Router, uri: &str, body: &Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(body).expect("serialize")))
                .expect("build request"),
        )
        .await
        .expect("send request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, value)
}

/// Run a SQL query.
pub async fn sql(app: &Router, query: &str) -> (StatusCode, Value) {
    post(app, "/druid/v2/sql", &json!({ "query": query })).await
}

/// Run a SQL query with a context.
pub async fn sql_ctx(app: &Router, query: &str, context: Value) -> (StatusCode, Value) {
    post(
        app,
        "/druid/v2/sql",
        &json!({ "query": query, "context": context }),
    )
    .await
}

/// Run a native query.
pub async fn native(app: &Router, query: &Value) -> (StatusCode, Value) {
    post(app, "/druid/v2", query).await
}

/// Run a SQL query that must succeed.
pub async fn sql_ok(app: &Router, query: &str) -> Value {
    let (status, body) = sql(app, query).await;
    assert_eq!(status, StatusCode::OK, "{query}\n{body}");
    body
}

/// Run a native query that must succeed.
pub async fn native_ok(app: &Router, query: &Value) -> Value {
    let (status, body) = native(app, query).await;
    assert_eq!(status, StatusCode::OK, "{query}\n{body}");
    body
}

/// The split and the single-segment answers must both equal `expected`.
pub async fn assert_sql(segments: &[Vec<Row>], query: &str, expected: Value) {
    let (split, single) = split_and_single(segments).await;
    assert_eq!(
        sql_ok(&single, query).await,
        expected,
        "one segment: {query}"
    );
    assert_eq!(sql_ok(&split, query).await, expected, "split: {query}");
}

/// Native twin of [`assert_sql`].
pub async fn assert_native(segments: &[Vec<Row>], query: &Value, expected: Value) {
    let (split, single) = split_and_single(segments).await;
    assert_eq!(
        native_ok(&single, query).await,
        expected,
        "one segment: {query}"
    );
    assert_eq!(native_ok(&split, query).await, expected, "split: {query}");
}

/// Both layouts must refuse the SQL text with a client error naming `needle`.
pub async fn assert_sql_refused(segments: &[Vec<Row>], query: &str, needle: &str) {
    let (split, single) = split_and_single(segments).await;
    for app in [&split, &single] {
        let (status, body) = sql(app, query).await;
        assert!(status.is_client_error(), "{query} -> {status} {body}");
        assert!(body.to_string().contains(needle), "{query} -> {body}");
    }
}

/// Native twin of [`assert_sql_refused`].
pub async fn assert_native_refused(segments: &[Vec<Row>], query: &Value, needle: &str) {
    let (split, single) = split_and_single(segments).await;
    for app in [&split, &single] {
        let (status, body) = native(app, query).await;
        assert!(!status.is_success(), "{query} -> {status} {body}");
        assert!(body.to_string().contains(needle), "{query} -> {body}");
    }
}
