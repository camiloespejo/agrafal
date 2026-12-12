use agrafal_engine::{FailureStrategy, Graph, JitterStrategy, JoinPolicy, RetryPolicy};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// Idiomatic showcase DAG demonstrating Agrafal's ergonomic builder API and resilience features:
///
/// - `.run_sync(...)` for lightweight synchronous validation
/// - `.run_blocking(...)` for CPU-bound work on Tokio's blocking pool
/// - `.after(...)`, `.after_all([...])`, and `.after_if(...)` inline dependency wiring
/// - `RetryPolicy` with `JitterStrategy::Equal`, `retry_if`, and per-node `.timeout(...)`
/// - `FailureStrategy::ContinueOnError` (optional CRM sync)
/// - Conditional branching + cascading skips (`auto_approve` vs `manual_review`)
/// - `JoinPolicy::NoneFailed` (default branch convergence) vs `JoinPolicy::AnyParent` (`audit_log`)
///
/// ```text
///   validate_input (sync)
///     ├── score_risk (blocking) ──┬── [score < 70]  auto_approve  ──┐
///     │                           └── [score >= 70] manual_review ──┴── finalize_onboarding
///     ├── verify_kyc (retry+timeout) ────────────────────────────────────┘
///     └── sync_crm (ContinueOnError) ──▶ crm_welcome ──┐
///                                                       ├── audit_log (JoinPolicy::AnyParent)
///       (finalize_onboarding) ──────────────────────────┘
/// ```
pub fn build_feature_showcase_workflow() -> Graph {
    let mut graph = Graph::new("SHOWCASE-01");
    let kyc_attempts = Arc::new(AtomicU32::new(0));

    // 1. Synchronous validation
    graph
        .node("validate_input")
        .name("Validate Input")
        .description("Normalizes applicant email and reads risk/simulation flags")
        .run_sync(|ctx| {
            let email: String = ctx
                .get("email")
                .unwrap_or_else(|| "dev@agrafal.io".to_string());
            let clean = email.trim().to_lowercase();
            if !clean.contains('@') {
                return Err("Invalid email address".into());
            }
            ctx.log(format!("Validated applicant {clean}"));
            ctx.set("applicant_email", clean);
            Ok(())
        })
        .expect("unique node: validate_input");

    // 2a. Blocking/CPU task offloaded automatically to Tokio's blocking pool
    graph
        .node("score_risk")
        .name("Score Risk")
        .description("Computes risk score on Tokio blocking pool")
        .after("validate_input")
        .run_blocking(|ctx| {
            let score: u32 = ctx.get("risk_score").unwrap_or(35);
            let tier = if score < 70 { "LOW" } else { "HIGH" };
            ctx.log(format!("Computed risk_score={score} tier={tier}"));
            ctx.set("risk_score", score);
            ctx.set("risk_tier", tier);
            Ok(())
        })
        .expect("valid node: score_risk");

    // 2b. Resilient async call with exponential backoff, Equal jitter, retry_if, and per-node timeout
    let kyc_policy = RetryPolicy::new(2, Duration::from_millis(25))
        .with_jitter(JitterStrategy::Equal)
        .with_retry_if(|err| err.to_string().contains("transient"));

    let kyc_counter = Arc::clone(&kyc_attempts);
    graph
        .node("verify_kyc")
        .name("Verify KYC")
        .description("Retries transient KYC glitches with Equal jitter and a 2s node timeout")
        .after("validate_input")
        .retry_policy(kyc_policy)
        .timeout(Duration::from_secs(2))
        .run(move |ctx| {
            let counter = Arc::clone(&kyc_counter);
            async move {
                let flaky = ctx.get::<bool>("simulate_kyc_flaky").unwrap_or(false);
                if flaky {
                    let prev = counter.fetch_add(1, Ordering::SeqCst);
                    if prev.is_multiple_of(2) {
                        ctx.log_warn("KYC provider returned transient 503; scheduling retry");
                        return Err("KYC provider transient 503".into());
                    }
                }
                ctx.log("KYC identity verification passed");
                ctx.set("kyc_verified", true);
                Ok(())
            }
        })
        .expect("valid node: verify_kyc");

    // 2c. Optional side-effect branch using ContinueOnError
    graph
        .node("sync_crm")
        .name("Sync CRM")
        .description("Non-critical CRM sync (ContinueOnError so outages never block onboarding)")
        .after("validate_input")
        .failure_strategy(FailureStrategy::ContinueOnError)
        .run_sync(|ctx| {
            if ctx.get::<bool>("simulate_crm_outage").unwrap_or(false) {
                return Err("CRM webhook unreachable (non-fatal)".into());
            }
            ctx.set("crm_synced", true);
            Ok(())
        })
        .expect("valid node: sync_crm");

    // 2d. Child of ContinueOnError node — automatically skipped if sync_crm fails
    graph
        .node("crm_welcome")
        .name("CRM Welcome Tag")
        .description("Tags contact in CRM (skipped automatically if Sync CRM fails)")
        .after("sync_crm")
        .run_sync(|ctx| {
            ctx.set("crm_tagged", true);
            Ok(())
        })
        .expect("valid node: crm_welcome");

    // 3a. Conditional branch: Low risk -> Auto Approve
    graph
        .node("auto_approve")
        .name("Auto Approve")
        .description("Approves low-risk applicants automatically (risk_score < 70)")
        .after_if("score_risk", |ctx| {
            ctx.get::<u32>("risk_score").unwrap_or(0) < 70
        })
        .run_sync(|ctx| {
            ctx.set("decision", "AUTO_APPROVED");
            Ok(())
        })
        .expect("valid node: auto_approve");

    // 3b. Conditional branch: High risk -> Manual Review
    graph
        .node("manual_review")
        .name("Manual Review")
        .description("Queues high-risk applicants for analyst review (risk_score >= 70)")
        .after_if("score_risk", |ctx| {
            ctx.get::<u32>("risk_score").unwrap_or(0) >= 70
        })
        .run_sync(|ctx| {
            ctx.set("decision", "MANUAL_REVIEW");
            Ok(())
        })
        .expect("valid node: manual_review");

    // 4. Default JoinPolicy::NoneFailed converges the conditional branches + KYC cleanly
    graph
        .node("finalize_onboarding")
        .name("Finalize Onboarding")
        .description("Converges decision branch and KYC verification")
        .after_all(["auto_approve", "manual_review", "verify_kyc"])
        .run_sync(|ctx| {
            let decision: String = ctx.get("decision").unwrap_or_else(|| "UNKNOWN".to_string());
            ctx.set("onboarding_status", format!("DONE:{decision}"));
            Ok(())
        })
        .expect("valid node: finalize_onboarding");

    // 5. JoinPolicy::AnyParent ensures audit logging still runs even if optional CRM branch failed
    graph
        .node("audit_log")
        .name("Write Audit Log")
        .description("Always records audit trail via JoinPolicy::AnyParent even if CRM fails")
        .after_all(["finalize_onboarding", "crm_welcome"])
        .join_policy(JoinPolicy::AnyParent)
        .run_sync(|ctx| {
            ctx.set("audit_recorded", true);
            Ok(())
        })
        .expect("valid node: audit_log");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::{Context, NodeStatus};

    #[tokio::test]
    async fn test_feature_showcase_low_risk_and_flaky_kyc_recovery() {
        let graph = build_feature_showcase_workflow();
        let ctx = Context::default();
        ctx.set("email", "Alice@Example.com");
        ctx.set("risk_score", 25u32);
        ctx.set("simulate_kyc_flaky", true);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(report.is_success());
        assert_eq!(
            ctx.get::<String>("applicant_email").as_deref(),
            Some("alice@example.com")
        );
        assert_eq!(
            ctx.get::<String>("onboarding_status").as_deref(),
            Some("DONE:AUTO_APPROVED")
        );
        assert_eq!(ctx.get::<bool>("audit_recorded"), Some(true));
        assert!(matches!(
            report.get_status("verify_kyc"),
            Some(NodeStatus::Succeeded { attempts: 2, .. })
        ));
        assert!(matches!(
            report.get_status("manual_review"),
            Some(NodeStatus::Skipped { .. })
        ));
    }

    #[tokio::test]
    async fn test_feature_showcase_high_risk_with_continue_on_error_crm_outage() {
        let graph = build_feature_showcase_workflow();
        let ctx = Context::default();
        ctx.set("risk_score", 92u32);
        ctx.set("simulate_crm_outage", true);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        // CRM failed under ContinueOnError, yet onboarding + audit_log still succeeded!
        assert!(!report.is_success());
        assert_eq!(
            ctx.get::<String>("onboarding_status").as_deref(),
            Some("DONE:MANUAL_REVIEW")
        );
        assert_eq!(ctx.get::<bool>("audit_recorded"), Some(true));
        assert_eq!(ctx.get::<bool>("crm_tagged"), None);
        assert!(matches!(
            report.get_status("sync_crm"),
            Some(NodeStatus::Failed { .. })
        ));
        assert!(matches!(
            report.get_status("crm_welcome"),
            Some(NodeStatus::Skipped { .. })
        ));
        assert!(matches!(
            report.get_status("auto_approve"),
            Some(NodeStatus::Skipped { .. })
        ));
        assert!(matches!(
            report.get_status("audit_log"),
            Some(NodeStatus::Succeeded { .. })
        ));
    }
}
