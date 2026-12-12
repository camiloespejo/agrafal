use crate::checkpoint::{Checkpoint, RunId, RunStatus};
use crate::context::Context;
use crate::error::{ContextError, ExecutionError, ValidationError};
use crate::executor::ExecutionOptions;
use crate::graph::Graph;
use crate::node::{FailureStrategy, JitterStrategy, JoinPolicy, NodeStatus, RetryPolicy};
use crate::observer::{ExecutionEvent, InMemoryObserver, WorkflowOutcome};
#[cfg(feature = "influxdb")]
use crate::telemetry::{
    InfluxBuffer, InfluxClient, InfluxConfig, InfluxPoint, TelemetryError,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::sleep;

#[test]
fn test_execute_futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}

    let graph = Graph::new("send_check");
    let ctx = Context::default();

    assert_send(&graph.execute(ctx.clone(), ExecutionOptions::new()));
    assert_send(&graph.execute_all(ctx.clone()));
    assert_send(&graph.execute_all_with_report(ctx.clone()));
    assert_send(&graph.execute_all_with_timeout(ctx.clone(), Duration::from_secs(1)));
    assert_send(&graph.execute_from(0, ctx.clone()));
    assert_send(&graph.execute_from_by_id("a", ctx.clone()));
    let cp = Checkpoint::from_report(
        RunId::generate(),
        "send_check",
        RunStatus::Failed,
        &ctx,
        &crate::node::ExecutionReport::default(),
    );
    assert_send(&graph.resume(cp.clone(), ExecutionOptions::new()));
    assert_send(&graph.resume_with_context(cp, ctx, ExecutionOptions::new()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_execute_can_be_spawned_on_tokio() {
    let mut graph = Graph::new("spawnable");
    graph
        .node("a")
        .run(|ctx| async move {
            ctx.set("ok", true);
            Ok(())
        })
        .unwrap();

    let graph = Arc::new(graph);
    let ctx = Context::default();
    let handle = tokio::spawn({
        let graph = Arc::clone(&graph);
        let ctx = ctx.clone();
        async move { graph.execute_all_with_report(ctx).await }
    });

    let report = handle.await.unwrap().unwrap();
    assert!(report.is_success());
    assert_eq!(ctx.get::<bool>("ok"), Some(true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_async_success_execution() {
    let mut graph = Graph::new("any");

    let node_a = graph
        .add_node(
            "Save Payload".into(),
            "Saves the payload".into(),
            |ctx| async move {
                sleep(Duration::from_millis(5)).await;
                ctx.set("step1", "Saved");
                Ok(())
            },
        )
        .unwrap();

    let node_b = graph
        .add_node(
            "Process Data".into(),
            "Processes the data".into(),
            |ctx| async move {
                ctx.set("step2", "Processed");
                Ok(())
            },
        )
        .unwrap();

    graph.try_add_edge(node_a, node_b).expect("valid edge");

    let ctx = Context::default();
    let result = graph.execute_all(ctx.clone()).await;

    assert!(result.is_ok());
    assert_eq!(ctx.get::<String>("step1").as_deref(), Some("Saved"));
    assert_eq!(ctx.get::<String>("step2").as_deref(), Some("Processed"));
}

#[tokio::test]
async fn test_empty_graph_succeeds() {
    let graph = Graph::new("empty");
    let report = graph
        .execute_all_with_report(Context::default())
        .await
        .unwrap();
    assert!(report.is_success());
    assert!(report.node_results.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_halt_on_error_and_cancel_siblings() {
    let mut graph = Graph::new("test-halt");

    graph
        .add_node(
            "Failing Node".into(),
            "Fails quickly".into(),
            |_ctx| async move {
                sleep(Duration::from_millis(5)).await;
                Err("Primary payment failed".into())
            },
        )
        .unwrap();

    graph
        .add_node(
            "Slow Sibling".into(),
            "Should be cancelled when sibling fails".into(),
            |ctx| async move {
                let token = ctx.token();
                tokio::select! {
                    _ = token.cancelled() => Ok(()),
                    _ = sleep(Duration::from_millis(100)) => {
                        ctx.set("sibling_completed", true);
                        Ok(())
                    }
                }
            },
        )
        .unwrap();

    let ctx = Context::default();
    let err = graph.execute_all(ctx.clone()).await.unwrap_err();

    match err {
        ExecutionError::TaskFailed {
            node_id,
            error,
            report,
            ..
        } => {
            assert_eq!(node_id, "Failing Node");
            assert_eq!(error, "Primary payment failed");
            assert!(matches!(
                report.get_status("Failing Node"),
                Some(NodeStatus::Failed { .. })
            ));
        }
        other => panic!("Expected TaskFailed, got: {other:?}"),
    }
    assert!(!ctx.contains_key("sibling_completed"));
}

#[tokio::test]
async fn test_cycle_detection_via_validate() {
    let mut graph = Graph::new("cycle");

    let a = graph
        .add_node("A".into(), "".into(), |_| async { Ok(()) })
        .unwrap();
    let b = graph
        .add_node("B".into(), "".into(), |_| async { Ok(()) })
        .unwrap();
    let c = graph
        .add_node("C".into(), "".into(), |_| async { Ok(()) })
        .unwrap();

    graph.try_add_edge(a, b).expect("valid edge");
    graph.try_add_edge(b, c).expect("valid edge");
    graph.try_add_edge(c, a).expect("valid edge");

    let validation = graph.validate();
    assert!(validation.is_err());
    match validation.unwrap_err() {
        ValidationError::CycleDetected { cyclic_nodes } => {
            assert_eq!(cyclic_nodes.len(), 3);
        }
        other => panic!("Expected CycleDetected, got: {other:?}"),
    }

    let ctx = Context::default();
    let res = graph.execute_all(ctx).await;
    assert!(matches!(
        res,
        Err(ExecutionError::Validation(
            ValidationError::CycleDetected { .. }
        ))
    ));
}

#[tokio::test]
async fn test_duplicate_node_id_rejected_everywhere() {
    let mut graph = Graph::new("dup_ids");

    graph
        .add_node("Step".into(), "".into(), |_| async { Ok(()) })
        .unwrap();
    assert_eq!(
        graph.add_node("Step".into(), "".into(), |_| async { Ok(()) }),
        Err(ValidationError::DuplicateNodeId { id: "Step".into() })
    );
    assert_eq!(
        graph.add_node_with_retry(
            "Step".into(),
            "".into(),
            RetryPolicy::default(),
            |_| async { Ok(()) }
        ),
        Err(ValidationError::DuplicateNodeId { id: "Step".into() })
    );
    assert_eq!(
        graph.node("Step").run(|_| async { Ok(()) }),
        Err(ValidationError::DuplicateNodeId { id: "Step".into() })
    );
}

#[tokio::test]
async fn test_duplicate_edge_and_self_loop_prevention() {
    let mut graph = Graph::new("edges");

    let a = graph
        .add_node("A".into(), "".into(), |_| async { Ok(()) })
        .unwrap();
    let b = graph
        .add_node("B".into(), "".into(), |_| async { Ok(()) })
        .unwrap();

    assert_eq!(
        graph.try_add_edge(a, a),
        Err(ValidationError::SelfLoop { node: a })
    );

    assert!(graph.try_add_edge(a, b).is_ok());
    assert_eq!(
        graph.try_add_edge(a, b),
        Err(ValidationError::DuplicateEdge { from: a, to: b })
    );
    assert_eq!(graph.nodes()[b].in_degree(), 1);
}

#[tokio::test]
async fn test_zero_max_concurrency_rejected() {
    let mut graph = Graph::new("zero_conc");
    graph.node("a").run(|_| async { Ok(()) }).unwrap();

    let err = graph
        .execute_all_bounded(Context::default(), Some(0))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ExecutionError::Validation(ValidationError::InvalidConfiguration { .. })
    ));

    let opt_err = ExecutionOptions::new()
        .try_with_max_concurrency(0)
        .unwrap_err();
    assert!(matches!(
        opt_err,
        ValidationError::InvalidConfiguration { .. }
    ));
}

#[tokio::test]
async fn test_named_node_ids_and_edges() {
    let mut graph = Graph::new("named_pipeline");

    let fetch = graph
        .add_node_with_id(
            "fetch_user",
            "Fetch User".into(),
            "Fetches user from database".into(),
            |ctx| async move {
                ctx.set("user", "Alice");
                Ok(())
            },
        )
        .expect("unique id");

    let bill = graph
        .add_node_with_id(
            "bill_user",
            "Bill User".into(),
            "Charges the customer card".into(),
            |ctx| async move {
                let user: String = ctx.get("user").unwrap();
                ctx.set("billed", user);
                Ok(())
            },
        )
        .expect("unique id");

    assert_eq!(graph.get_node_index("fetch_user"), Some(fetch));
    assert_eq!(graph.get_node_index("bill_user"), Some(bill));

    let dup = graph.add_node_with_id(
        "fetch_user",
        "Fetch User Duplicate".into(),
        "".into(),
        |_| async { Ok(()) },
    );
    assert_eq!(
        dup.unwrap_err(),
        ValidationError::DuplicateNodeId {
            id: "fetch_user".into()
        }
    );

    assert!(graph.try_add_edge_by_id("fetch_user", "bill_user").is_ok());

    assert_eq!(
        graph.try_add_edge_by_id("fetch_user", "unknown_node"),
        Err(ValidationError::NodeNotFound {
            id: "unknown_node".into()
        })
    );

    let ctx = Context::default();
    let result = graph.execute_all(ctx.clone()).await;
    assert!(result.is_ok());
    assert_eq!(ctx.get::<String>("billed").as_deref(), Some("Alice"));
}

#[tokio::test]
async fn test_node_retry_policy_recovers_after_transient_failures() {
    let mut graph = Graph::new("retry_pipeline");
    let attempts = Arc::new(AtomicU32::new(0));

    let attempts_clone = attempts.clone();
    let retry_policy = RetryPolicy::new(3, Duration::from_millis(5)).with_backoff_multiplier(1.5);

    graph
        .add_node_with_retry(
            "Flaky Node".into(),
            "Fails twice, succeeds on third attempt".into(),
            retry_policy,
            move |ctx| {
                let attempts = attempts_clone.clone();
                async move {
                    let count = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if count < 3 {
                        Err(format!("Transient error on attempt {count}").into())
                    } else {
                        ctx.set("recovered", true);
                        Ok(())
                    }
                }
            },
        )
        .unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();

    assert!(report.is_success());
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(ctx.get::<bool>("recovered"), Some(true));
    assert!(matches!(
        report.get_status("Flaky Node"),
        Some(NodeStatus::Succeeded { attempts: 3, .. })
    ));
}

#[tokio::test]
async fn test_node_retry_policy_respects_retry_if_predicate() {
    let mut graph = Graph::new("retry_predicate");
    let attempts = Arc::new(AtomicU32::new(0));
    let attempts_clone = attempts.clone();

    let policy = RetryPolicy::new(5, Duration::from_millis(1))
        .with_retry_if(|err| err.to_string().contains("transient"));

    graph
        .node("permanent_fail")
        .retry_policy(policy)
        .run(move |_| {
            let attempts = attempts_clone.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                Err("400 Bad Request: invalid input".into())
            }
        })
        .unwrap();

    let err = graph.execute_all(Context::default()).await.unwrap_err();
    assert!(matches!(err, ExecutionError::TaskFailed { .. }));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_node_retry_policy_fails_after_exceeding_max_retries() {
    let mut graph = Graph::new("retry_exhausted");
    let attempts = Arc::new(AtomicU32::new(0));

    let attempts_clone = attempts.clone();
    let retry_policy = RetryPolicy::new(2, Duration::from_millis(5));

    graph
        .add_node_with_retry(
            "Permanently Failing".into(),
            "Always fails".into(),
            retry_policy,
            move |_| {
                let attempts = attempts_clone.clone();
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err("Permanent network down".into())
                }
            },
        )
        .unwrap();

    let ctx = Context::default();
    let err = graph.execute_all(ctx).await.unwrap_err();

    match err {
        ExecutionError::TaskFailed { error, .. } => {
            assert_eq!(error, "Permanent network down");
        }
        other => panic!("Expected TaskFailed, got: {other:?}"),
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[test]
fn test_retry_policy_backoff_edge_cases_and_jitter() {
    let policy = RetryPolicy::new(5, Duration::from_micros(500))
        .with_max_backoff(Duration::from_millis(10))
        .with_backoff_multiplier(2.0);

    assert_eq!(policy.backoff_duration(0), Duration::ZERO);
    assert_eq!(policy.backoff_duration(1), Duration::from_micros(500));
    assert_eq!(policy.backoff_duration(2), Duration::from_millis(1));
    assert_eq!(policy.backoff_duration(u32::MAX), Duration::from_millis(10));

    let bad_mult = RetryPolicy::new(3, Duration::from_millis(5)).with_backoff_multiplier(f64::NAN);
    assert_eq!(bad_mult.backoff_duration(2), Duration::from_millis(5));

    let full_jitter =
        RetryPolicy::new(3, Duration::from_millis(100)).with_jitter(JitterStrategy::Full);
    for _ in 0..20 {
        let d = full_jitter.next_backoff(1);
        assert!(d <= Duration::from_millis(100));
    }

    let equal_jitter =
        RetryPolicy::new(3, Duration::from_millis(100)).with_jitter(JitterStrategy::Equal);
    for _ in 0..20 {
        let d = equal_jitter.next_backoff(1);
        assert!(d >= Duration::from_millis(50) && d <= Duration::from_millis(100));
    }
}

#[tokio::test]
async fn test_per_node_timeout_triggers_retry() {
    let mut graph = Graph::new("node_timeout");
    let attempts = Arc::new(AtomicU32::new(0));
    let attempts_clone = attempts.clone();

    graph
        .node("slow_first_attempt")
        .timeout(Duration::from_millis(20))
        .retry_policy(RetryPolicy::new(1, Duration::from_millis(1)))
        .run(move |ctx| {
            let attempts = attempts_clone.clone();
            async move {
                let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    sleep(Duration::from_millis(100)).await;
                }
                ctx.set("completed_on", n);
                Ok(())
            }
        })
        .unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
    assert!(report.is_success());
    assert_eq!(ctx.get::<u32>("completed_on"), Some(2));
}

#[tokio::test]
async fn test_graph_timeout() {
    let mut graph = Graph::new("timeout");

    graph
        .add_node(
            "Hanging Task".into(),
            "Sleeps indefinitely".into(),
            |_| async move {
                sleep(Duration::from_secs(10)).await;
                Ok(())
            },
        )
        .unwrap();

    let ctx = Context::default();
    let err = graph
        .execute_all_with_timeout(ctx.clone(), Duration::from_millis(20))
        .await
        .unwrap_err();

    assert!(matches!(err, ExecutionError::TimedOut { .. }));
    assert!(err.to_string().contains("timed out"));
    assert!(ctx.is_cancelled());
}

#[tokio::test]
async fn test_external_cancellation_aborts_running_tasks() {
    let mut graph = Graph::new("external_cancel");
    let started = Arc::new(Notify::new());
    let started_clone = Arc::clone(&started);

    graph
        .node("waiter")
        .run(move |_| {
            let started = Arc::clone(&started_clone);
            async move {
                started.notify_one();
                sleep(Duration::from_secs(10)).await;
                Ok(())
            }
        })
        .unwrap();

    let ctx = Context::default();
    let cancel_ctx = ctx.clone();
    tokio::spawn(async move {
        started.notified().await;
        cancel_ctx.cancel();
    });

    let err = graph.execute_all(ctx).await.unwrap_err();
    assert!(matches!(err, ExecutionError::Cancelled { .. }));
}

#[tokio::test]
async fn test_task_panic_is_caught_with_node_id() {
    let mut graph = Graph::new("panic_test");

    graph
        .node("exploding_node")
        .run(|_| async move {
            panic!("boom from task");
        })
        .unwrap();

    let err = graph.execute_all(Context::default()).await.unwrap_err();
    match err {
        ExecutionError::TaskPanicked {
            node_id,
            message,
            report,
        } => {
            assert_eq!(
                node_id.as_ref().map(|id| id.as_str()),
                Some("exploding_node")
            );
            assert!(message.contains("boom from task"));
            assert!(matches!(
                report.get_status("exploding_node"),
                Some(NodeStatus::Failed { .. })
            ));
        }
        other => panic!("Expected TaskPanicked, got: {other:?}"),
    }
}

#[tokio::test]
async fn test_edge_predicate_panic_is_caught_and_cancels_ctx() {
    let mut graph = Graph::new("predicate_panic");
    let a = graph.node("a").run(|_| async { Ok(()) }).unwrap();
    let b = graph.node("b").run(|_| async { Ok(()) }).unwrap();

    graph
        .try_add_conditional_edge(a, b, |_| panic!("predicate exploded"))
        .unwrap();

    let ctx = Context::default();
    let err = graph.execute_all(ctx.clone()).await.unwrap_err();
    assert!(ctx.is_cancelled());
    match err {
        ExecutionError::PredicatePanicked {
            from, to, message, ..
        } => {
            assert_eq!(from, "a");
            assert_eq!(to, "b");
            assert!(message.contains("predicate exploded"));
        }
        other => panic!("Expected PredicatePanicked, got: {other:?}"),
    }
}

#[tokio::test]
async fn test_concurrency_bounding_and_permit_released_during_backoff() {
    let mut graph = Graph::new("concurrency");
    let running_count = Arc::new(AtomicUsize::new(0));
    let max_observed = Arc::new(AtomicUsize::new(0));

    for i in 0..10 {
        let running = running_count.clone();
        let max_obs = max_observed.clone();
        graph
            .add_node(format!("Task {i}"), "".into(), move |_| {
                let running = running.clone();
                let max_obs = max_obs.clone();
                async move {
                    let current = running.fetch_add(1, Ordering::SeqCst) + 1;
                    max_obs.fetch_max(current, Ordering::SeqCst);
                    sleep(Duration::from_millis(10)).await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(())
                }
            })
            .unwrap();
    }

    let ctx = Context::default();
    let res = graph.execute_all_bounded(ctx, Some(2)).await;

    assert!(res.is_ok());
    assert!(
        max_observed.load(Ordering::SeqCst) <= 2,
        "Max observed concurrency should never exceed 2"
    );
}

#[tokio::test]
async fn test_permit_released_while_retrying_allows_sibling_progress() {
    let mut graph = Graph::new("backoff_no_starve");
    let failed_once = Arc::new(AtomicU32::new(0));
    let failed_once_clone = Arc::clone(&failed_once);

    graph
        .node("retrying")
        .retry_policy(RetryPolicy::new(1, Duration::from_millis(80)))
        .run(move |ctx| {
            let failed_once = Arc::clone(&failed_once_clone);
            async move {
                if failed_once.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err("transient".into());
                }
                ctx.set("retrying_saw_sibling", ctx.contains_key("fast_done"));
                Ok(())
            }
        })
        .unwrap();

    graph
        .node("fast")
        .run(|ctx| async move {
            ctx.set("fast_done", true);
            Ok(())
        })
        .unwrap();

    let ctx = Context::default();
    let report = graph
        .execute_all_with_report_bounded(ctx.clone(), Some(1))
        .await
        .unwrap();
    assert!(report.is_success());
    assert_eq!(ctx.get::<bool>("fast_done"), Some(true));
    assert_eq!(ctx.get::<bool>("retrying_saw_sibling"), Some(true));
}

#[tokio::test]
async fn test_continue_on_error_strategy() {
    let mut graph = Graph::new("continue_on_error");

    let fail_idx = graph
        .add_node(
            "Optional Service".into(),
            "Fails but pipeline should continue".into(),
            |_| async { Err("Third party notification down".into()) },
        )
        .unwrap();
    graph
        .set_failure_strategy(fail_idx, FailureStrategy::ContinueOnError)
        .unwrap();

    let child_idx = graph
        .add_node(
            "Dependent Task".into(),
            "Should be skipped".into(),
            |ctx| async move {
                ctx.set("dependent_ran", true);
                Ok(())
            },
        )
        .unwrap();
    graph.try_add_edge(fail_idx, child_idx).unwrap();

    let _independent_idx = graph
        .add_node(
            "Critical Path".into(),
            "Must still run successfully".into(),
            |ctx| async move {
                ctx.set("critical_ran", true);
                Ok(())
            },
        )
        .unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();

    assert_eq!(ctx.get::<bool>("critical_ran"), Some(true));
    assert_eq!(ctx.get::<bool>("dependent_ran"), None);

    match report.get_status("Optional Service").unwrap() {
        NodeStatus::Failed { error, .. } => {
            assert!(error.contains("Third party notification down"));
        }
        other => panic!("Expected Failed, got: {other:?}"),
    }

    match report.get_status("Dependent Task").unwrap() {
        NodeStatus::Skipped { reason } => {
            assert!(reason.contains("Optional Service"));
        }
        other => panic!("Expected Skipped, got: {other:?}"),
    }

    match report.get_status("Critical Path").unwrap() {
        NodeStatus::Succeeded { .. } => {}
        other => panic!("Expected Succeeded, got: {other:?}"),
    }
}

#[tokio::test]
async fn test_diamond_convergence_skips_when_continue_on_error_branch_fails() {
    let mut graph = Graph::new("billing_diamond");

    graph.node("verify").run(|_| async { Ok(()) }).unwrap();
    graph
        .node("charge_card")
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run(|_| async { Err("Card declined".into()) })
        .unwrap();
    graph
        .node("generate_invoice")
        .run(|_| async { Ok(()) })
        .unwrap();
    graph
        .node("finalize_default_none_failed")
        .run(|ctx| async move {
            ctx.set("finalized", true);
            Ok(())
        })
        .unwrap();
    graph
        .node("alert_any_parent")
        .join_policy(JoinPolicy::AnyParent)
        .run(|ctx| async move {
            ctx.set("alerted", true);
            Ok(())
        })
        .unwrap();

    graph.try_add_edge_by_id("verify", "charge_card").unwrap();
    graph
        .try_add_edge_by_id("verify", "generate_invoice")
        .unwrap();
    graph
        .try_add_edge_by_id("charge_card", "finalize_default_none_failed")
        .unwrap();
    graph
        .try_add_edge_by_id("generate_invoice", "finalize_default_none_failed")
        .unwrap();
    graph
        .try_add_edge_by_id("charge_card", "alert_any_parent")
        .unwrap();
    graph
        .try_add_edge_by_id("generate_invoice", "alert_any_parent")
        .unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();

    assert!(!report.is_success());
    assert_eq!(ctx.get::<bool>("finalized"), None);
    assert_eq!(ctx.get::<bool>("alerted"), Some(true));
    assert!(matches!(
        report.get_status("finalize_default_none_failed"),
        Some(NodeStatus::Skipped { reason }) if reason.contains("charge_card")
    ));
    assert!(matches!(
        report.get_status("alert_any_parent"),
        Some(NodeStatus::Succeeded { .. })
    ));
}

#[tokio::test]
async fn test_conditional_branching_and_cascading_skips() {
    let mut graph = Graph::new("fraud_pipeline");

    let eval_idx = graph
        .add_node(
            "Evaluate Risk".into(),
            "Determines fraud risk score".into(),
            |ctx| async move {
                ctx.set("fraud_score", 95u32);
                Ok(())
            },
        )
        .unwrap();

    let review_idx = graph
        .add_node(
            "Manual Review".into(),
            "Flag for human review".into(),
            |ctx| async move {
                ctx.set("decision", "MANUAL_REVIEW");
                Ok(())
            },
        )
        .unwrap();

    let auto_charge_idx = graph
        .add_node(
            "Auto Charge".into(),
            "Instant Stripe payment".into(),
            |ctx| async move {
                ctx.set("decision", "AUTO_CHARGED");
                Ok(())
            },
        )
        .unwrap();

    let receipt_idx = graph
        .add_node(
            "Send Auto Receipt".into(),
            "Only for auto charges".into(),
            |ctx| async move {
                ctx.set("receipt_sent", true);
                Ok(())
            },
        )
        .unwrap();

    let notify_idx = graph
        .add_node(
            "Notify User".into(),
            "Customer notification".into(),
            |ctx| async move {
                ctx.set("notified", true);
                Ok(())
            },
        )
        .unwrap();

    graph
        .try_add_conditional_edge(eval_idx, review_idx, |ctx| {
            ctx.get::<u32>("fraud_score").unwrap_or(0) >= 80
        })
        .unwrap();

    graph
        .try_add_conditional_edge(eval_idx, auto_charge_idx, |ctx| {
            ctx.get::<u32>("fraud_score").unwrap_or(0) < 80
        })
        .unwrap();

    graph.try_add_edge(auto_charge_idx, receipt_idx).unwrap();
    graph.try_add_edge(review_idx, notify_idx).unwrap();
    graph.try_add_edge(receipt_idx, notify_idx).unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();

    assert!(report.is_success());
    assert_eq!(
        ctx.get::<String>("decision").as_deref(),
        Some("MANUAL_REVIEW")
    );
    assert_eq!(ctx.get::<bool>("receipt_sent"), None);
    assert_eq!(ctx.get::<bool>("notified"), Some(true));

    assert!(matches!(
        report.get_status("Evaluate Risk").unwrap(),
        NodeStatus::Succeeded { .. }
    ));
    assert!(matches!(
        report.get_status("Manual Review").unwrap(),
        NodeStatus::Succeeded { .. }
    ));
    assert!(matches!(
        report.get_status("Auto Charge").unwrap(),
        NodeStatus::Skipped { .. }
    ));
    assert!(matches!(
        report.get_status("Send Auto Receipt").unwrap(),
        NodeStatus::Skipped { .. }
    ));
    assert!(matches!(
        report.get_status("Notify User").unwrap(),
        NodeStatus::Succeeded { .. }
    ));
}

#[tokio::test]
async fn test_execute_from_subgraph_and_by_id() {
    let mut graph = Graph::new("subgraph");

    graph
        .node("root")
        .run(|ctx| async move {
            ctx.set("root_ran", true);
            Ok(())
        })
        .unwrap();
    graph
        .node("mid")
        .run(|ctx| async move {
            ctx.set("mid_ran", true);
            Ok(())
        })
        .unwrap();
    graph
        .node("leaf")
        .run(|ctx| async move {
            ctx.set("leaf_ran", true);
            Ok(())
        })
        .unwrap();
    graph
        .node("unrelated")
        .run(|ctx| async move {
            ctx.set("unrelated_ran", true);
            Ok(())
        })
        .unwrap();

    graph.try_add_edge_by_id("root", "mid").unwrap();
    graph.try_add_edge_by_id("mid", "leaf").unwrap();

    let ctx = Context::default();
    let report = graph
        .execute(ctx.clone(), ExecutionOptions::new().with_start_node("mid"))
        .await
        .unwrap();

    assert!(report.is_success());
    assert_eq!(report.node_results.len(), 2);
    assert_eq!(ctx.get::<bool>("root_ran"), None);
    assert_eq!(ctx.get::<bool>("mid_ran"), Some(true));
    assert_eq!(ctx.get::<bool>("leaf_ran"), Some(true));
    assert_eq!(ctx.get::<bool>("unrelated_ran"), None);
}

#[test]
fn test_context_try_get_and_try_set_errors() {
    let ctx = Context::new();
    assert!(matches!(
        ctx.try_get::<u32>("missing"),
        Err(ContextError::NotFound { .. })
    ));

    ctx.try_set("score", "not_a_number").unwrap();
    assert!(matches!(
        ctx.try_get::<u32>("score"),
        Err(ContextError::Deserialization { .. })
    ));
    assert_eq!(ctx.get::<u32>("score"), None);
    assert_eq!(ctx.len(), 1);

    // Dirty delta drains only keys mutated since last drain
    let delta1 = ctx.take_dirty_delta();
    assert_eq!(delta1.len(), 1);
    assert_eq!(delta1.get("score"), Some(&serde_json::json!("not_a_number")));
    assert!(ctx.take_dirty_delta().is_empty());

    assert!(ctx.remove("score").is_some());
    assert!(ctx.is_empty());
}

#[test]
fn test_mermaid_escaping_and_topological_plan() {
    let mut graph = Graph::new("fmt");
    let b = graph
        .node("b")
        .name("Step \"B\" <2>")
        .description("Runs after A & C")
        .run(|_| async { Ok(()) })
        .unwrap();
    let a = graph.node("a").run(|_| async { Ok(()) }).unwrap();
    graph.try_add_edge(a, b).unwrap();

    let mermaid = graph.to_mermaid();
    assert!(mermaid.contains("Step &quot;B&quot; &lt;2&gt;"));
    assert!(mermaid.contains("Runs after A &amp; C"));

    let order = graph.topological_order().unwrap();
    assert_eq!(order, vec![a, b]);

    let plan = graph.format_plan().unwrap();
    let pos_a = plan.find("[a]").unwrap();
    let pos_b = plan.find("[b]").unwrap();
    assert!(pos_a < pos_b);
}

#[tokio::test]
async fn test_fluent_node_builder_pattern() {
    let mut graph = Graph::new("builder_pipeline");

    let _fetch_idx = graph
        .build_node("fetch_customer")
        .name("Fetch Customer")
        .description("Retrieves customer account")
        .retry_policy(RetryPolicy::new(2, Duration::from_millis(5)))
        .failure_strategy(FailureStrategy::FailFast)
        .run(|ctx| async move {
            ctx.set("customer_id", 42u64);
            Ok(())
        })
        .expect("unique node id");

    let _process_idx = graph
        .node("process_order")
        .name("Process Order")
        .description("Processes order items")
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run(|ctx| async move {
            let cid: u64 = ctx.get("customer_id").unwrap();
            ctx.set("order_placed", cid);
            Ok(())
        })
        .expect("unique node id");

    graph
        .try_add_edge_by_id("fetch_customer", "process_order")
        .expect("valid edge");

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();

    assert!(report.is_success());
    assert_eq!(ctx.get::<u64>("order_placed"), Some(42));
    assert!(matches!(
        report.get_status("fetch_customer").unwrap(),
        NodeStatus::Succeeded { .. }
    ));
    assert!(matches!(
        report.get_status("process_order").unwrap(),
        NodeStatus::Succeeded { .. }
    ));
}

#[tokio::test]
async fn test_execution_observer_receives_full_lifecycle_events() {
    let graph_observer = InMemoryObserver::new();
    let run_observer = InMemoryObserver::new();
    let attempts = Arc::new(AtomicU32::new(0));
    let attempts_clone = Arc::clone(&attempts);

    let mut graph = Graph::new("observer_pipeline").with_observer(graph_observer.clone());
    graph
        .node("flaky")
        .retry_policy(RetryPolicy::new(1, Duration::from_millis(1)))
        .run(move |_| {
            let attempts = Arc::clone(&attempts_clone);
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err("transient blip".into());
                }
                Ok(())
            }
        })
        .unwrap();

    let report = graph
        .execute(
            Context::default(),
            ExecutionOptions::new().with_observer(run_observer.clone()),
        )
        .await
        .unwrap();
    assert!(report.is_success());

    let events = graph_observer.events();
    assert_eq!(events, run_observer.events());
    assert!(matches!(
        events.first(),
        Some(ExecutionEvent::WorkflowStarted {
            workflow_id,
            total_nodes: 1
        }) if workflow_id == "observer_pipeline"
    ));
    assert!(events.iter().any(|e| matches!(
        e,
        ExecutionEvent::NodeRetryScheduled {
            node_id,
            attempt: 1,
            ..
        } if node_id == "flaky"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        ExecutionEvent::NodeCompleted {
            node_id,
            status: NodeStatus::Succeeded { attempts: 2, .. },
            ..
        } if node_id == "flaky"
    )));
    assert!(matches!(
        events.last(),
        Some(ExecutionEvent::WorkflowCompleted {
            outcome: WorkflowOutcome::Succeeded,
            succeeded_nodes: 1,
            failed_nodes: 0,
            skipped_nodes: 0,
            cancelled_nodes: 0,
            ..
        })
    ));
}

#[tokio::test]
async fn test_execution_observer_emits_workflow_completed_on_timeout_and_failure() {
    let observer = InMemoryObserver::new();
    let mut timeout_graph = Graph::new("timeout_obs").with_observer(observer.clone());
    timeout_graph
        .node("slow")
        .run(|_| async {
            sleep(Duration::from_secs(5)).await;
            Ok(())
        })
        .unwrap();

    let err = timeout_graph
        .execute_all_with_timeout(Context::default(), Duration::from_millis(15))
        .await
        .unwrap_err();
    assert!(matches!(err, ExecutionError::TimedOut { .. }));
    assert!(observer.events().iter().any(|e| matches!(
        e,
        ExecutionEvent::WorkflowCompleted {
            outcome: WorkflowOutcome::TimedOut,
            ..
        }
    )));

    observer.clear();
    let mut fail_graph = Graph::new("fail_obs").with_observer(observer.clone());
    fail_graph
        .node("boom")
        .run(|_| async { Err("hard error".into()) })
        .unwrap();
    let err = fail_graph.execute_all(Context::default()).await.unwrap_err();
    assert!(matches!(err, ExecutionError::TaskFailed { .. }));
    assert!(observer.events().iter().any(|e| matches!(
        e,
        ExecutionEvent::WorkflowCompleted {
            outcome: WorkflowOutcome::Failed,
            failed_nodes: 1,
            ..
        }
    )));
}

#[cfg(feature = "influxdb")]
#[test]
fn test_influx_line_protocol_formatting_escaping_and_validation() {
    let point = InfluxPoint::new("dag_node")
        .tag("workflow_id", "BILL-01")
        .tag("node_id", "Charge Card")
        .tag("status", "succeeded")
        .tag("empty_tag", "")
        .field_int("duration_ms", 15)
        .field_int("attempts", 1)
        .field_str("message", "Line 1\nLine \"2\"\\end")
        .field_bool("is_cold_start", false);

    let line = point.try_to_line_protocol().unwrap();

    assert!(
        line.starts_with("dag_node,node_id=Charge\\ Card,status=succeeded,workflow_id=BILL-01 ")
    );
    assert!(!line.contains("empty_tag"));
    assert!(line.contains("duration_ms=15i"));
    assert!(line.contains("attempts=1i"));
    assert!(line.contains("message=\"Line 1\\nLine \\\"2\\\"\\\\end\""));
    assert!(line.contains("is_cold_start=f"));
    assert!(!line.contains('\n'));
    assert!(line.ends_with(&point.timestamp_ns.to_string()));

    assert_eq!(
        InfluxPoint::new("").field_int("x", 1).try_to_line_protocol(),
        Err(TelemetryError::EmptyMeasurement)
    );
    assert_eq!(
        InfluxPoint::new("m").try_to_line_protocol(),
        Err(TelemetryError::NoFields)
    );
    assert_eq!(
        InfluxPoint::new("m")
            .field_float("bad", f64::NAN)
            .try_to_line_protocol(),
        Err(TelemetryError::InvalidFloat {
            field: "bad".into()
        })
    );
}

#[cfg(feature = "influxdb")]
#[test]
fn test_influx_config_redacts_token_and_encodes_query_params() {
    let cfg = InfluxConfig::new("http://influx.internal:8086/", "my org&co", "metrics=prod")
        .with_token("super-secret-token");
    let rendered = format!("{cfg:?}");
    assert!(!rendered.contains("super-secret-token"));
    assert!(rendered.contains("[REDACTED]"));

    let url = cfg.write_url().unwrap();
    assert_eq!(
        url.as_str(),
        "http://influx.internal:8086/api/v2/write?org=my+org%26co&bucket=metrics%3Dprod&precision=ns"
    );
}

#[cfg(feature = "influxdb")]
#[tokio::test]
async fn test_influx_telemetry_batching_and_deterministic_flush() {
    let mut graph = Graph::new("telemetry_pipeline");

    let buffer = InfluxBuffer::new();
    let influx_client = InfluxClient::in_memory(buffer.clone());
    graph.set_influx(influx_client.clone());

    let step_a = graph
        .node("step_a")
        .run(|ctx| async move {
            ctx.set("score", 100u32);
            Ok(())
        })
        .unwrap();

    let step_b = graph.node("step_b").run(|_| async move { Ok(()) }).unwrap();

    graph
        .try_add_conditional_edge(step_a, step_b, |ctx| {
            ctx.get::<u32>("score").unwrap_or(0) < 50
        })
        .unwrap();

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx).await.unwrap();
    assert!(report.is_success());

    // Deterministic flush — no sleeps and no outbound network traffic
    influx_client.flush().await.unwrap();
    assert_eq!(influx_client.dropped_points(), 0);

    let points = buffer.get_points().await;
    assert_eq!(
        points.len(),
        3,
        "Expected exactly 3 telemetry points (step_a, step_b, workflow), got {}",
        points.len()
    );

    let lines = buffer.get_lines().await;

    assert!(
        lines.iter().any(|l| l.contains("dag_node")
            && l.contains("node_id=step_a")
            && l.contains("status=succeeded")),
        "Missing step_a succeeded point in: {lines:#?}"
    );

    assert!(
        lines.iter().any(|l| l.contains("dag_node")
            && l.contains("node_id=step_b")
            && l.contains("status=skipped")),
        "Missing step_b skipped point in: {lines:#?}"
    );

    assert!(
        lines.iter().any(|l| l.contains("dag_workflow")
            && l.contains("workflow_id=telemetry_pipeline")
            && l.contains("status=succeeded")
            && l.contains("succeeded_nodes=1i")
            && l.contains("skipped_nodes=1i")),
        "Missing dag_workflow summary point in: {lines:#?}"
    );

    influx_client.shutdown().await.unwrap();
}

#[test]
fn test_run_id_generation_is_unique() {
    let id1 = RunId::generate();
    let id2 = RunId::generate();
    assert_ne!(id1, id2);
    assert!(id1.as_str().starts_with("run-"));
}

#[tokio::test]
async fn test_resume_skips_succeeded_nodes_and_completes_from_failure() {
    let step_a_runs = Arc::new(AtomicU32::new(0));
    let step_a_runs_clone = Arc::clone(&step_a_runs);

    let mut graph = Graph::new("resume_pipeline");
    graph
        .node("step_a")
        .run(move |ctx| {
            let runs = Arc::clone(&step_a_runs_clone);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                ctx.set("from_a", "preserved_value");
                Ok(())
            }
        })
        .unwrap();
    graph
        .node("step_b")
        .run(|ctx| async move {
            if !ctx.get::<bool>("allow_b").unwrap_or(false) {
                return Err("step_b temporary outage".into());
            }
            let val: String = ctx.get("from_a").unwrap();
            ctx.set("from_b", format!("{val}+b"));
            Ok(())
        })
        .unwrap();
    graph
        .node("step_c")
        .run(|ctx| async move {
            let val: String = ctx.get("from_b").unwrap();
            ctx.set("final", format!("{val}+c"));
            Ok(())
        })
        .unwrap();

    graph.try_add_edge_by_id("step_a", "step_b").unwrap();
    graph.try_add_edge_by_id("step_b", "step_c").unwrap();

    // Run 1: step_a succeeds, step_b fails
    let ctx1 = Context::default();
    let run_id = RunId::generate();
    let err = graph.execute_all(ctx1.clone()).await.unwrap_err();
    let checkpoint = Checkpoint::from_error(run_id, graph.id(), &ctx1, &err).unwrap();
    assert_eq!(checkpoint.status, RunStatus::Failed);
    assert!(checkpoint.is_resumable());
    assert_eq!(step_a_runs.load(Ordering::SeqCst), 1);

    // Verify full JSON roundtrip serialization of Checkpoint (as Postgres JSONB would store)
    let serialized = serde_json::to_string(&checkpoint).unwrap();
    let restored: Checkpoint = serde_json::from_str(&serialized).unwrap();

    // Run 2: resume with override allowing step_b to succeed
    let ctx2 = Context::default();
    ctx2.set("allow_b", true);
    let report = graph
        .resume_with_context(restored, ctx2.clone(), ExecutionOptions::new())
        .await
        .unwrap();

    assert!(report.is_success());
    assert_eq!(
        step_a_runs.load(Ordering::SeqCst),
        1,
        "step_a must not re-run when resuming from a succeeded checkpoint"
    );
    assert_eq!(
        ctx2.get::<String>("final").as_deref(),
        Some("preserved_value+b+c")
    );
    assert!(matches!(
        report.get_status("step_a"),
        Some(NodeStatus::Succeeded { .. })
    ));
    assert!(matches!(
        report.get_status("step_b"),
        Some(NodeStatus::Succeeded { .. })
    ));
    assert!(matches!(
        report.get_status("step_c"),
        Some(NodeStatus::Succeeded { .. })
    ));
}

#[tokio::test]
async fn test_resume_preserves_conditional_branch_skips_and_diamond_convergence() {
    let eval_runs = Arc::new(AtomicU32::new(0));
    let eval_runs_clone = Arc::clone(&eval_runs);

    let mut graph = Graph::new("conditional_resume");
    let eval = graph
        .node("eval")
        .run(move |ctx| {
            let runs = Arc::clone(&eval_runs_clone);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                ctx.set("score", 95u32);
                Ok(())
            }
        })
        .unwrap();
    let review = graph
        .node("manual_review")
        .run(|ctx| async move {
            if !ctx.get::<bool>("reviewer_online").unwrap_or(false) {
                return Err("reviewer service unavailable".into());
            }
            ctx.set("reviewed", true);
            Ok(())
        })
        .unwrap();
    let auto_charge = graph
        .node("auto_charge")
        .run(|ctx| async move {
            ctx.set("auto_charged", true);
            Ok(())
        })
        .unwrap();
    let receipt = graph
        .node("receipt")
        .run(|ctx| async move {
            ctx.set("receipt_sent", true);
            Ok(())
        })
        .unwrap();
    let notify = graph
        .node("notify")
        .run(|ctx| async move {
            ctx.set("notified", true);
            Ok(())
        })
        .unwrap();

    graph
        .try_add_conditional_edge(eval, review, |ctx| {
            ctx.get::<u32>("score").unwrap_or(0) >= 80
        })
        .unwrap();
    graph
        .try_add_conditional_edge(eval, auto_charge, |ctx| {
            ctx.get::<u32>("score").unwrap_or(0) < 80
        })
        .unwrap();
    graph.try_add_edge(auto_charge, receipt).unwrap();
    graph.try_add_edge(review, notify).unwrap();
    graph.try_add_edge(receipt, notify).unwrap();

    let ctx1 = Context::default();
    let err = graph.execute_all(ctx1.clone()).await.unwrap_err();
    let cp = Checkpoint::from_error(RunId::generate(), graph.id(), &ctx1, &err).unwrap();

    let ctx2 = Context::default();
    ctx2.set("reviewer_online", true);
    let report = graph
        .resume_with_context(cp, ctx2.clone(), ExecutionOptions::new())
        .await
        .unwrap();

    assert!(report.is_success());
    assert_eq!(eval_runs.load(Ordering::SeqCst), 1);
    assert_eq!(ctx2.get::<bool>("reviewed"), Some(true));
    assert_eq!(ctx2.get::<bool>("auto_charged"), None);
    assert_eq!(ctx2.get::<bool>("receipt_sent"), None);
    assert_eq!(ctx2.get::<bool>("notified"), Some(true));
    assert!(matches!(
        report.get_status("auto_charge"),
        Some(NodeStatus::Skipped { .. })
    ));
    assert!(matches!(
        report.get_status("receipt"),
        Some(NodeStatus::Skipped { .. })
    ));
    assert!(matches!(
        report.get_status("notify"),
        Some(NodeStatus::Succeeded { .. })
    ));
}

#[tokio::test]
async fn test_resume_already_succeeded_checkpoint_is_noop() {
    let runs = Arc::new(AtomicU32::new(0));
    let runs_clone = Arc::clone(&runs);

    let mut graph = Graph::new("noop_resume");
    graph
        .node("only")
        .run(move |_| {
            let runs = Arc::clone(&runs_clone);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .unwrap();

    let ctx = Context::default();
    let report1 = graph.execute_all_with_report(ctx.clone()).await.unwrap();
    let cp = graph.snapshot_checkpoint(RunId::generate(), RunStatus::Succeeded, &ctx, &report1);
    assert!(!cp.is_resumable());

    let report2 = graph.resume(cp, ExecutionOptions::new()).await.unwrap();
    assert!(report2.is_success());
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_resume_rejects_workflow_mismatch_and_unknown_nodes() {
    let mut graph = Graph::new("wf_v2");
    graph.node("a").run(|_| async { Ok(()) }).unwrap();

    let mut wrong_wf = Checkpoint::from_report(
        RunId::generate(),
        "wf_v1",
        RunStatus::Failed,
        &Context::default(),
        &crate::node::ExecutionReport::default(),
    );
    let err = graph
        .resume(wrong_wf.clone(), ExecutionOptions::new())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ExecutionError::Validation(ValidationError::InvalidConfiguration { .. })
    ));

    wrong_wf.workflow_id = "wf_v2".to_string();
    wrong_wf.node_results.insert(
        "removed_node".into(),
        NodeStatus::Succeeded {
            attempts: 1,
            duration_ms: 1,
        },
    );
    let err = graph
        .resume(wrong_wf, ExecutionOptions::new())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ExecutionError::Validation(ValidationError::NodeNotFound { .. })
    ));
}

#[tokio::test]
async fn test_ergonomic_after_run_sync_run_blocking_and_topology_shorthands() {
    let mut graph = Graph::new("ergonomic_dag");

    graph
        .node("ingest")
        .run_sync(|ctx| {
            ctx.set("val", 10i64);
            ctx.set("flag", true);
            Ok(())
        })
        .unwrap();

    graph
        .node("double")
        .after("ingest")
        .run_blocking(|ctx| {
            let v: i64 = ctx.get("val").unwrap();
            ctx.set("doubled", v * 2);
            Ok(())
        })
        .unwrap();

    graph
        .node("triple")
        .after_if("ingest", |ctx| ctx.get::<bool>("flag").unwrap_or(false))
        .run_sync(|ctx| {
            let v: i64 = ctx.get("val").unwrap();
            ctx.set("tripled", v * 3);
            Ok(())
        })
        .unwrap();

    graph
        .node("sum")
        .after_all(["double", "triple"])
        .run_sync(|ctx| {
            let d: i64 = ctx.get("doubled").unwrap();
            let t: i64 = ctx.get("tripled").unwrap();
            ctx.set("total", d + t);
            Ok(())
        })
        .unwrap();

    // Missing parent in .after() must fail atomically without leaving a dangling node
    let missing_err = graph
        .node("orphan")
        .after("does_not_exist")
        .run_sync(|_| Ok(()))
        .unwrap_err();
    assert!(matches!(missing_err, ValidationError::NodeNotFound { .. }));
    assert!(graph.get_node("orphan").is_none());

    let ctx = Context::default();
    let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
    assert!(report.is_success());
    assert_eq!(ctx.get::<i64>("total"), Some(50));

    // Verify chain / fan_out / fan_in shorthands
    let mut g2 = Graph::new("shorthands");
    for id in ["a", "b", "c", "d", "e"] {
        g2.node(id).run_sync(|_| Ok(())).unwrap();
    }
    g2.chain(["a", "b"]).unwrap();
    g2.fan_out("b", ["c", "d"]).unwrap();
    g2.fan_in(["c", "d"], "e").unwrap();
    assert!(g2.validate().is_ok());
    assert_eq!(g2.get_node("e").unwrap().in_degree(), 2);
}

#[tokio::test]
async fn test_context_log_emits_node_log_events_to_observer() {
    use crate::observer::LogLevel;

    let observer = InMemoryObserver::new();
    let mut graph = Graph::new("log_test").with_observer(observer.clone());

    graph
        .node("worker")
        .run_sync(|ctx| {
            ctx.log("processing batch");
            ctx.log_warn("high latency detected");
            ctx.log_error("retrying fallback");
            Ok(())
        })
        .unwrap();

    graph.execute_all(Context::default()).await.unwrap();
    let logs: Vec<_> = observer
        .events()
        .into_iter()
        .filter_map(|e| match e {
            ExecutionEvent::NodeLog {
                node_id,
                level,
                message,
                ..
            } => Some((node_id.into_inner(), level, message)),
            _ => None,
        })
        .collect();

    assert_eq!(
        logs,
        vec![
            ("worker".to_string(), LogLevel::Info, "processing batch".to_string()),
            ("worker".to_string(), LogLevel::Warn, "high latency detected".to_string()),
            ("worker".to_string(), LogLevel::Error, "retrying fallback".to_string()),
        ]
    );
}
