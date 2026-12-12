use agrafal_engine::Graph;
use std::time::Duration;

/// Demonstrates a multi-stage CI/CD release pipeline with 3-way parallel checks,
/// build convergence, conditional environment routing, and final smoke verification:
///
/// ```text
///   checkout_commit
///     ├── run_unit_tests ──┐
///     ├── run_linter     ──┼── build_artifact
///     └── security_scan  ──┘     ├── [deploy_prod=true]  deploy_production ──┐
///                                └── [deploy_prod=false] deploy_staging    ──┴── smoke_test
/// ```
pub fn build_ci_release_pipeline_workflow() -> Graph {
    let mut graph = Graph::new("RELEASE-01");

    graph
        .node("checkout_commit")
        .name("Checkout Commit")
        .description("Fetches commit SHA and release target configuration")
        .run_sync(|ctx| {
            let sha: String = ctx.get("git_sha").unwrap_or_else(|| "a1b2c3d".to_string());
            let deploy_prod: bool = ctx.get("deploy_prod").unwrap_or(false);
            ctx.log(format!("Checked out commit {sha} (deploy_prod={deploy_prod})"));
            ctx.set("git_sha", sha);
            ctx.set("deploy_prod", deploy_prod);
            Ok(())
        })
        .expect("unique node: checkout_commit");

    graph
        .node("run_unit_tests")
        .name("Run Unit Tests")
        .description("Executes automated test suite in parallel")
        .after("checkout_commit")
        .timeout(Duration::from_secs(10))
        .run_sync(|ctx| {
            if ctx.get::<bool>("simulate_test_failure").unwrap_or(false) {
                return Err("Unit test suite failed: 1 assertion failed".into());
            }
            ctx.log("All unit tests passed");
            ctx.set("tests_passed", true);
            Ok(())
        })
        .expect("valid node: run_unit_tests");

    graph
        .node("run_linter")
        .name("Run Linter")
        .description("Checks formatting and static analysis rules")
        .after("checkout_commit")
        .run_sync(|ctx| {
            ctx.log("Zero linter warnings");
            ctx.set("lint_passed", true);
            Ok(())
        })
        .expect("valid node: run_linter");

    graph
        .node("security_scan")
        .name("Security Scan")
        .description("Audits dependencies for known advisories")
        .after("checkout_commit")
        .run_sync(|ctx| {
            ctx.log("Dependency audit clean");
            ctx.set("audit_passed", true);
            Ok(())
        })
        .expect("valid node: security_scan");

    graph
        .node("build_artifact")
        .name("Build Artifact")
        .description("Compiles release binary after all quality gates pass")
        .after_all(["run_unit_tests", "run_linter", "security_scan"])
        .run_sync(|ctx| {
            let sha: String = ctx.get("git_sha").unwrap_or_default();
            let image = format!("registry.agrafal.io/app:{sha}");
            ctx.log(format!("Built release artifact {image}"));
            ctx.set("artifact_image", image);
            Ok(())
        })
        .expect("valid node: build_artifact");

    graph
        .node("deploy_production")
        .name("Deploy Production")
        .description("Rolls out release artifact to production cluster")
        .after_if("build_artifact", |ctx| {
            ctx.get::<bool>("deploy_prod").unwrap_or(false)
        })
        .run_sync(|ctx| {
            ctx.log("Deployed to production");
            ctx.set("deployed_env", "production");
            Ok(())
        })
        .expect("valid node: deploy_production");

    graph
        .node("deploy_staging")
        .name("Deploy Staging")
        .description("Rolls out release artifact to staging environment")
        .after_if("build_artifact", |ctx| {
            !ctx.get::<bool>("deploy_prod").unwrap_or(false)
        })
        .run_sync(|ctx| {
            ctx.log("Deployed to staging");
            ctx.set("deployed_env", "staging");
            Ok(())
        })
        .expect("valid node: deploy_staging");

    graph
        .node("smoke_test")
        .name("Smoke Test")
        .description("Verifies /healthz on the deployed environment")
        .after_all(["deploy_production", "deploy_staging"])
        .run_sync(|ctx| {
            let env_name: String = ctx.get("deployed_env").unwrap_or_default();
            ctx.log(format!("Smoke tests passed on {env_name}"));
            ctx.set("release_verified", true);
            Ok(())
        })
        .expect("valid node: smoke_test");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::{Context, NodeStatus};

    #[tokio::test]
    async fn test_ci_release_pipeline_staging_route() {
        let graph = build_ci_release_pipeline_workflow();
        let ctx = Context::default();
        ctx.set("git_sha", "9f8e7d6");
        ctx.set("deploy_prod", false);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(report.is_success());
        assert_eq!(
            ctx.get::<String>("deployed_env").as_deref(),
            Some("staging")
        );
        assert_eq!(ctx.get::<bool>("release_verified"), Some(true));
        assert!(matches!(
            report.get_status("deploy_production"),
            Some(NodeStatus::Skipped { .. })
        ));
    }
}
