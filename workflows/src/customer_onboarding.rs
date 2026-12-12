use agrafal_engine::Graph;

/// Demonstrates parallel fan-out and diamond convergence for new customer onboarding:
///
/// ```text
///   validate_signup
///     ├── provision_workspace    ──┐
///     └── create_billing_profile ──┴── send_welcome_email
/// ```
pub fn build_customer_onboarding_workflow() -> Graph {
    let mut graph = Graph::new("ONBOARD-01");

    graph
        .node("validate_signup")
        .name("Validate Signup")
        .description("Normalizes company name and verifies email format")
        .run_sync(|ctx| {
            let email: String = ctx
                .get("email")
                .unwrap_or_else(|| "founder@acme.io".to_string());
            if !email.contains('@') {
                return Err("Validation error: email must contain '@'".into());
            }
            let company: String = ctx
                .get("company")
                .unwrap_or_else(|| "Acme Corp".to_string());
            let slug = company.trim().to_lowercase().replace(' ', "-");

            ctx.log(format!("Validated signup for {email} ({slug})"));
            ctx.set("normalized_email", email.trim().to_lowercase());
            ctx.set("workspace_slug", slug);
            Ok(())
        })
        .expect("unique node: validate_signup");

    graph
        .node("provision_workspace")
        .name("Provision Workspace")
        .description("Allocates tenant namespace and default role bindings")
        .after("validate_signup")
        .run(|ctx| async move {
            let slug: String = ctx.get("workspace_slug").unwrap_or_default();
            ctx.log(format!("Provisioned workspace '{slug}'"));
            ctx.set("workspace_url", format!("https://{slug}.agrafal.app"));
            Ok(())
        })
        .expect("valid node: provision_workspace");

    graph
        .node("create_billing_profile")
        .name("Create Billing Profile")
        .description("Initializes trial plan and billing customer ID")
        .after("validate_signup")
        .run(|ctx| async move {
            let plan: String = ctx.get("plan").unwrap_or_else(|| "starter".to_string());
            ctx.log(format!("Created billing profile on plan '{plan}'"));
            ctx.set("billing_plan", plan);
            ctx.set("trial_days", 14u32);
            Ok(())
        })
        .expect("valid node: create_billing_profile");

    graph
        .node("send_welcome_email")
        .name("Send Welcome Email")
        .description("Emails workspace URL and trial details once provisioning completes")
        .after_all(["provision_workspace", "create_billing_profile"])
        .run_sync(|ctx| {
            let email: String = ctx.get("normalized_email").unwrap_or_default();
            let url: String = ctx.get("workspace_url").unwrap_or_default();
            ctx.log(format!("Sent welcome email to {email} ({url})"));
            ctx.set("onboarding_complete", true);
            Ok(())
        })
        .expect("valid node: send_welcome_email");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::Context;

    #[tokio::test]
    async fn test_customer_onboarding_happy_path() {
        let graph = build_customer_onboarding_workflow();
        let ctx = Context::default();
        ctx.set("email", "Alice@Startup.io");
        ctx.set("company", "Nova Labs");
        ctx.set("plan", "pro");

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(report.is_success());
        assert_eq!(
            ctx.get::<String>("workspace_url").as_deref(),
            Some("https://nova-labs.agrafal.app")
        );
        assert_eq!(ctx.get::<bool>("onboarding_complete"), Some(true));
    }
}
