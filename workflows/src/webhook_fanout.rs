use agrafal_engine::{FailureStrategy, Graph, JitterStrategy, JoinPolicy, RetryPolicy};
use std::time::Duration;

/// Demonstrates resilient multi-channel fan-out with `ContinueOnError`, retries,
/// and `JoinPolicy::AnyParent` summary aggregation:
///
/// ```text
///   prepare_event
///     ├── notify_slack   (ContinueOnError) ──┐
///     ├── notify_email   (RetryPolicy)     ──┼── record_delivery_summary (JoinPolicy::AnyParent)
///     └── push_analytics (ContinueOnError) ──┘
/// ```
pub fn build_webhook_fanout_workflow() -> Graph {
    let mut graph = Graph::new("WEBHOOK-01");

    graph
        .node("prepare_event")
        .name("Prepare Event")
        .description("Formats canonical webhook payload and event ID")
        .run_sync(|ctx| {
            let event_type: String = ctx
                .get("event_type")
                .unwrap_or_else(|| "invoice.paid".to_string());
            ctx.log(format!("Prepared webhook payload for '{event_type}'"));
            ctx.set("event_type", event_type);
            ctx.set("payload_ready", true);
            Ok(())
        })
        .expect("unique node: prepare_event");

    graph
        .node("notify_slack")
        .name("Notify Slack")
        .description("Posts notification to Slack (non-critical: ContinueOnError)")
        .after("prepare_event")
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run_sync(|ctx| {
            if ctx.get::<bool>("simulate_slack_down").unwrap_or(false) {
                ctx.log_warn("Slack webhook timed out (non-fatal)");
                return Err("Slack API 503 Service Unavailable".into());
            }
            ctx.log("Delivered Slack notification");
            ctx.set("slack_delivered", true);
            Ok(())
        })
        .expect("valid node: notify_slack");

    let email_retry = RetryPolicy::new(2, Duration::from_millis(20))
        .with_jitter(JitterStrategy::Full);

    graph
        .node("notify_email")
        .name("Notify Email")
        .description("Sends transactional email with full-jitter retry backoff")
        .after("prepare_event")
        .retry_policy(email_retry)
        .run_sync(|ctx| {
            ctx.log("Delivered transactional email");
            ctx.set("email_delivered", true);
            Ok(())
        })
        .expect("valid node: notify_email");

    graph
        .node("push_analytics")
        .name("Push Analytics")
        .description("Forwards event to analytics sink (non-critical: ContinueOnError)")
        .after("prepare_event")
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run_sync(|ctx| {
            if ctx.get::<bool>("simulate_analytics_down").unwrap_or(false) {
                ctx.log_warn("Analytics sink unavailable (non-fatal)");
                return Err("Analytics endpoint unreachable".into());
            }
            ctx.log("Pushed analytics event");
            ctx.set("analytics_delivered", true);
            Ok(())
        })
        .expect("valid node: push_analytics");

    graph
        .node("record_delivery_summary")
        .name("Record Delivery Summary")
        .description("Tallies channel outcomes via JoinPolicy::AnyParent even if optional sinks failed")
        .after_all(["notify_slack", "notify_email", "push_analytics"])
        .join_policy(JoinPolicy::AnyParent)
        .run_sync(|ctx| {
            let delivered = [
                ctx.get::<bool>("slack_delivered").unwrap_or(false),
                ctx.get::<bool>("email_delivered").unwrap_or(false),
                ctx.get::<bool>("analytics_delivered").unwrap_or(false),
            ]
            .into_iter()
            .filter(|ok| *ok)
            .count();

            ctx.log(format!("Webhook fan-out complete: {delivered}/3 channels succeeded"));
            ctx.set("channels_delivered", delivered);
            Ok(())
        })
        .expect("valid node: record_delivery_summary");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::{Context, NodeStatus};

    #[tokio::test]
    async fn test_webhook_fanout_records_summary_even_when_slack_fails() {
        let graph = build_webhook_fanout_workflow();
        let ctx = Context::default();
        ctx.set("simulate_slack_down", true);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(!report.is_success());
        assert_eq!(ctx.get::<usize>("channels_delivered"), Some(2));
        assert!(matches!(
            report.get_status("notify_slack"),
            Some(NodeStatus::Failed { .. })
        ));
        assert!(matches!(
            report.get_status("record_delivery_summary"),
            Some(NodeStatus::Succeeded { .. })
        ));
    }
}
