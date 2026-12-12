use agrafal_engine::Graph;

/// Demonstrates conditional branching, cascading skips, and diamond convergence:
///
/// ```text
///   score_transaction
///     ├── [score >= 75] hold_for_review ──────────────────────┐
///     └── [score < 75]  approve_payment ──▶ send_receipt ─────┴── notify_customer
/// ```
pub fn build_fraud_screening_workflow() -> Graph {
    let mut graph = Graph::new("FRAUD-01");

    graph
        .node("score_transaction")
        .name("Score Transaction")
        .description("Evaluates amount and velocity rules to assign a 0-100 risk score")
        .run_sync(|ctx| {
            let amount: f64 = ctx.get("amount").unwrap_or(120.0);
            if !amount.is_finite() || amount <= 0.0 {
                return Err("Transaction amount must be a positive number".into());
            }
            let explicit_score: Option<u32> = ctx.get("risk_score");
            let score = explicit_score.unwrap_or(if amount >= 2_000.0 { 88 } else { 22 });

            ctx.log(format!("Scored transaction (${amount:.2}) -> risk_score={score}"));
            ctx.set("risk_score", score);
            Ok(())
        })
        .expect("unique node: score_transaction");

    graph
        .node("hold_for_review")
        .name("Hold for Review")
        .description("Places high-risk transaction in compliance review queue")
        .after_if("score_transaction", |ctx| {
            ctx.get::<u32>("risk_score").unwrap_or(0) >= 75
        })
        .run_sync(|ctx| {
            ctx.log_warn("Transaction held for manual compliance review");
            ctx.set("decision", "HELD_FOR_REVIEW");
            Ok(())
        })
        .expect("valid node: hold_for_review");

    graph
        .node("approve_payment")
        .name("Approve Payment")
        .description("Captures low-risk payment automatically")
        .after_if("score_transaction", |ctx| {
            ctx.get::<u32>("risk_score").unwrap_or(0) < 75
        })
        .run_sync(|ctx| {
            if ctx.get::<bool>("simulate_gateway_error").unwrap_or(false) {
                return Err("Payment gateway error: upstream 502".into());
            }
            ctx.log("Payment approved and captured");
            ctx.set("decision", "APPROVED");
            Ok(())
        })
        .expect("valid node: approve_payment");

    graph
        .node("send_receipt")
        .name("Send Receipt")
        .description("Generates and emails receipt (automatically skipped when held)")
        .after("approve_payment")
        .run_sync(|ctx| {
            ctx.log("Sent payment receipt");
            ctx.set("receipt_sent", true);
            Ok(())
        })
        .expect("valid node: send_receipt");

    graph
        .node("notify_customer")
        .name("Notify Customer")
        .description("Converges both branches and notifies customer of final status")
        .after_all(["hold_for_review", "send_receipt"])
        .run_sync(|ctx| {
            let decision: String = ctx.get("decision").unwrap_or_else(|| "UNKNOWN".to_string());
            ctx.log(format!("Notified customer with decision={decision}"));
            ctx.set("customer_notified", true);
            Ok(())
        })
        .expect("valid node: notify_customer");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::{Context, NodeStatus};

    #[tokio::test]
    async fn test_fraud_screening_high_risk_cascades_skip() {
        let graph = build_fraud_screening_workflow();
        let ctx = Context::default();
        ctx.set("amount", 5_000.0);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(report.is_success());
        assert_eq!(
            ctx.get::<String>("decision").as_deref(),
            Some("HELD_FOR_REVIEW")
        );
        assert_eq!(ctx.get::<bool>("receipt_sent"), None);
        assert_eq!(ctx.get::<bool>("customer_notified"), Some(true));
        assert!(matches!(
            report.get_status("approve_payment"),
            Some(NodeStatus::Skipped { .. })
        ));
        assert!(matches!(
            report.get_status("send_receipt"),
            Some(NodeStatus::Skipped { .. })
        ));
    }
}
