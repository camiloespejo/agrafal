use agrafal_engine::Graph;
use std::time::Duration;

/// Demonstrates CPU-bound parallel `.run_blocking` aggregation with per-node timeouts:
///
/// ```text
///   load_parameters
///     ├── compute_sales_metrics (blocking) ──┐
///     └── compute_churn_metrics (blocking) ──┴── render_summary ──▶ publish_digest
/// ```
pub fn build_report_generation_workflow() -> Graph {
    let mut graph = Graph::new("REPORT-01");

    graph
        .node("load_parameters")
        .name("Load Parameters")
        .description("Resolves reporting window and target department")
        .run_sync(|ctx| {
            let period: String = ctx.get("period").unwrap_or_else(|| "2026-Q4".to_string());
            let sample_orders: u64 = ctx.get("sample_orders").unwrap_or(2_500);
            ctx.log(format!("Preparing report for period={period} ({sample_orders} orders)"));
            ctx.set("period", period);
            ctx.set("sample_orders", sample_orders);
            Ok(())
        })
        .expect("unique node: load_parameters");

    graph
        .node("compute_sales_metrics")
        .name("Compute Sales Metrics")
        .description("Runs CPU aggregation on Tokio blocking pool with 5s timeout")
        .after("load_parameters")
        .timeout(Duration::from_secs(5))
        .run_blocking(|ctx| {
            let orders: u64 = ctx.get("sample_orders").unwrap_or(1_000);
            let total_cents: u64 = (1..=orders).map(|i| 2_500 + (i % 750) * 10).sum();
            let revenue_usd = (total_cents as f64) / 100.0;

            ctx.log(format!("Computed sales revenue: ${revenue_usd:.2}"));
            ctx.set("gross_revenue_usd", revenue_usd);
            Ok(())
        })
        .expect("valid node: compute_sales_metrics");

    graph
        .node("compute_churn_metrics")
        .name("Compute Churn Metrics")
        .description("Computes retention cohort metrics in parallel on Tokio blocking pool")
        .after("load_parameters")
        .timeout(Duration::from_secs(5))
        .run_blocking(|ctx| {
            let orders: u64 = ctx.get("sample_orders").unwrap_or(1_000);
            let retained = orders.saturating_sub(orders / 25);
            let retention_pct = ((retained as f64 / orders.max(1) as f64) * 10_000.0).round() / 100.0;

            ctx.log(format!("Computed retention rate: {retention_pct:.2}%"));
            ctx.set("retention_pct", retention_pct);
            Ok(())
        })
        .expect("valid node: compute_churn_metrics");

    graph
        .node("render_summary")
        .name("Render Summary")
        .description("Combines parallel KPIs into executive digest payload")
        .after_all(["compute_sales_metrics", "compute_churn_metrics"])
        .run_sync(|ctx| {
            let period: String = ctx.get("period").unwrap_or_default();
            let rev: f64 = ctx.get("gross_revenue_usd").unwrap_or(0.0);
            let ret: f64 = ctx.get("retention_pct").unwrap_or(0.0);
            let headline = format!("{period}: ${rev:.2} gross revenue | {ret:.2}% retention");

            ctx.log(format!("Rendered summary: {headline}"));
            ctx.set("digest_headline", headline);
            Ok(())
        })
        .expect("valid node: render_summary");

    graph
        .node("publish_digest")
        .name("Publish Digest")
        .description("Marks executive report published")
        .after("render_summary")
        .run_sync(|ctx| {
            ctx.log("Published executive digest");
            ctx.set("report_status", "PUBLISHED");
            Ok(())
        })
        .expect("valid node: publish_digest");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;
    use agrafal_engine::Context;

    #[tokio::test]
    async fn test_report_generation_pipeline() {
        let graph = build_report_generation_workflow();
        let ctx = Context::default();
        ctx.set("period", "2026-Q4");
        ctx.set("sample_orders", 500u64);

        let report = graph.execute_all_with_report(ctx.clone()).await.unwrap();
        assert!(report.is_success());
        assert_eq!(
            ctx.get::<String>("report_status").as_deref(),
            Some("PUBLISHED")
        );
        assert!(ctx.get::<f64>("gross_revenue_usd").unwrap() > 0.0);
    }
}
