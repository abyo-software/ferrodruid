// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! Over HTTP: a spec that would lose values and a retention rule that would
//! never run are answered 400 with nothing saved, and a disabled datasource
//! is gone from the next query on.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use ferrodruid_auth::AuthStore;
use ferrodruid_authz::Authorizer;
use ferrodruid_broker::Broker;
use ferrodruid_coordinator::Coordinator;
use ferrodruid_deep_storage::LocalDeepStorage;
use ferrodruid_historical::Historical;
use ferrodruid_lookup::LookupManager;
use ferrodruid_metadata::MetadataStore;
use ferrodruid_msq::MsqManager;
use ferrodruid_overlord::Overlord;
use ferrodruid_rest::{AppState, create_router};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn app(dir: &std::path::Path) -> Router {
    let metadata = Arc::new(MetadataStore::new_in_memory().await.expect("store"));
    metadata.initialize().await.expect("init");
    let historical = Arc::new(Historical::new(dir.join("h"), 50_000_000));
    let overlord = Overlord::with_executor(Arc::clone(&metadata), Arc::clone(&historical))
        .with_deep_storage(Arc::new(LocalDeepStorage::new(dir.join("deep"))));
    create_router(Arc::new(AppState {
        coordinator: Arc::new(Coordinator::new(Arc::clone(&metadata))),
        overlord: Arc::new(overlord),
        metadata,
        auth_store: Arc::new(parking_lot::RwLock::new(AuthStore::new())),
        auth_cred_dir: None,
        authorizer: Arc::new(Authorizer::new().with_admin_role()),
        auth_enabled: false,
        broker: Arc::new(Broker::new()),
        historicals: vec![historical],
        start_time: chrono::Utc::now(),
        lookup_manager: Arc::new(LookupManager::new()),
        metrics: Arc::new(ferrodruid_telemetry::Metrics::new()),
        msq_manager: Arc::new(MsqManager::new()),
        rate_limit_max_concurrent: 0,
    }))
}

async fn call(app: &Router, method: &str, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn spec(metric: &str) -> Value {
    json!({
        "type": "index_parallel",
        "spec": {
            "dataSchema": {
                "dataSource": "t",
                "timestampSpec": {"column": "ts", "format": "iso"},
                "dimensionsSpec": {"dimensions": ["k"]},
                "metricsSpec": [{"type": metric, "name": "m", "fieldName": "v"}]
            },
            "ioConfig": {
                "type": "index_parallel",
                "inputSource": {"type": "inline",
                    "data": "{\"ts\":\"2024-01-01T00:00:00Z\",\"k\":\"a\",\"v\":1}"},
                "inputFormat": {"type": "json"}
            }
        }
    })
}

const TASK: &str = "/druid/indexer/v1/task";
const DATASOURCES: &str = "/druid/coordinator/v1/datasources";

async fn count(app: &Router) -> (StatusCode, Value) {
    let q = json!({"query": "SELECT COUNT(*) AS c FROM t"});
    call(app, "POST", "/druid/v2/sql", Some(q)).await
}

#[tokio::test]
async fn a_lossy_spec_is_refused_without_a_task() {
    let dir = tempfile::tempdir().expect("dir");
    let app = app(dir.path()).await;
    let (status, body) = call(&app, "POST", TASK, Some(spec("thetaSketch"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let message = body["errorMessage"].as_str().expect("message");
    assert!(
        message.contains("'m'") && message.contains("thetaSketch"),
        "{message}"
    );
    let (_, tasks) = call(&app, "GET", "/druid/indexer/v1/tasks", None).await;
    assert_eq!(tasks, json!([]));
}

#[tokio::test]
async fn a_disabled_datasource_is_gone_at_once() {
    let dir = tempfile::tempdir().expect("dir");
    let app = app(dir.path()).await;
    let (status, body) = call(&app, "POST", TASK, Some(spec("longSum"))).await;
    assert_eq!(status, StatusCode::OK);
    let uri = format!("{TASK}/{}/status", body["task"].as_str().expect("id"));
    for _ in 0..500 {
        let (_, s) = call(&app, "GET", &uri, None).await;
        if s.to_string().contains("SUCCESS") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(count(&app).await.1, json!([{"c": 1}]));

    let ds = format!("{DATASOURCES}/t");
    assert_eq!(call(&app, "DELETE", &ds, None).await.0, StatusCode::OK);
    let (status, body) = count(&app).await;
    assert!(
        status != StatusCode::OK || body != json!([{"c": 1}]),
        "still answers from the disabled segment: {body}"
    );
    assert_eq!(call(&app, "GET", DATASOURCES, None).await.1, json!([]));

    assert_eq!(call(&app, "POST", &ds, None).await.0, StatusCode::OK);
    assert_eq!(count(&app).await.1, json!([{"c": 1}]));
    assert_eq!(call(&app, "GET", DATASOURCES, None).await.1, json!(["t"]));
}

#[tokio::test]
async fn rules_that_would_drop_data_are_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let app = app(dir.path()).await;
    let uri = "/druid/coordinator/v1/rules/t";
    let replicas = json!({"_default_tier": 1});
    let keep = json!([
        {"type": "loadByPeriod", "period": "P30D", "tieredReplicants": replicas},
        {"type": "loadForever", "tieredReplicants": replicas},
        {"type": "dropForever"}
    ]);
    assert_eq!(
        call(&app, "POST", uri, Some(keep.clone())).await.0,
        StatusCode::OK
    );
    for (rules, named) in [
        (
            json!([{"type": "loadByPeriod", "period": "P30D"}, {"type": "dropForever"}]),
            "dropForever",
        ),
        (
            json!([{"type": "dropByPeriod", "period": "P30D"}, {"type": "loadForever"}]),
            "dropByPeriod",
        ),
        (json!([{"type": "nope"}]), "nope"),
        (json!([{"type": "loadByPeriod"}]), "period"),
    ] {
        let (status, body) = call(&app, "POST", uri, Some(rules)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{named}");
        assert!(body["errorMessage"].to_string().contains(named), "{body}");
    }
    assert_eq!(
        call(&app, "GET", uri, None).await.1,
        keep,
        "nothing was saved"
    );
}
