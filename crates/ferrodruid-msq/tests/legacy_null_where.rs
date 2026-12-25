// SPDX-License-Identifier: BUSL-1.1
// Copyright 2026 abyo software 合同会社 (abyo software LLC)

//! 1.5.3 (Codex R6): under the legacy null latch the MSQ WHERE reads a
//! numeric NULL as 0, as the segment reader does (`n < 0` does not match
//! it). **This test binary latches the legacy-null mode ON.**

use ferrodruid_msq::engine::{EngineConfig, RowSignature, Value};
use ferrodruid_msq::executor::{InputTable, execute_msq_with_input, plan_msq};
use ferrodruid_msq::{MsqManager, MsqTaskSpec};

#[tokio::test]
async fn legacy_numeric_null_reads_as_zero_in_where() {
    assert!(ferrodruid_common::null_mode::init_legacy_null_mode(true));
    let q = "SELECT n FROM t WHERE n < 0";
    let manager = MsqManager::new();
    let task_id = manager
        .submit(MsqTaskSpec {
            query: q.to_owned(),
            context: serde_json::Value::Null,
            parameters: vec![],
        })
        .expect("submit");
    let plan = plan_msq(q).expect("plan");
    let input = InputTable {
        signature: RowSignature::new(&[("n", "BIGINT")]),
        rows: vec![vec![Value::Null], vec![Value::Long(-1)]],
    };
    let cfg = EngineConfig {
        workers: 1,
        spill_threshold_bytes: usize::MAX,
    };
    let results = execute_msq_with_input(&plan, input, &cfg, &manager, &task_id)
        .await
        .expect("exec");
    assert_eq!(results.results.len(), 1, "{:?}", results.results);

    // Codex R7: the NULL input IS 0 for the returned values too.
    let q = "SELECT n FROM t WHERE n = 0";
    let task_id = manager
        .submit(MsqTaskSpec {
            query: q.to_owned(),
            context: serde_json::Value::Null,
            parameters: vec![],
        })
        .expect("submit");
    let plan = plan_msq(q).expect("plan");
    let input = InputTable {
        signature: RowSignature::new(&[("n", "BIGINT")]),
        rows: vec![vec![Value::Null], vec![Value::Long(-1)]],
    };
    let results = execute_msq_with_input(&plan, input, &cfg, &manager, &task_id)
        .await
        .expect("exec");
    assert_eq!(results.results, vec![serde_json::json!({"n": 0})]);

    // Full-diff review: a legacy '' VARCHAR input IS the null string.
    let q = "SELECT s FROM t WHERE s IS NULL";
    let task_id = manager
        .submit(MsqTaskSpec {
            query: q.to_owned(),
            context: serde_json::Value::Null,
            parameters: vec![],
        })
        .expect("submit");
    let plan = plan_msq(q).expect("plan");
    let input = InputTable {
        signature: RowSignature::new(&[("s", "VARCHAR")]),
        rows: vec![
            vec![Value::Str(String::new())],
            vec![Value::Null],
            vec![Value::Str("a".to_string())],
        ],
    };
    let results = execute_msq_with_input(&plan, input, &cfg, &manager, &task_id)
        .await
        .expect("exec");
    assert_eq!(results.results.len(), 2, "{:?}", results.results);
}
