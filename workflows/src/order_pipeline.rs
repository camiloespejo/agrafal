use agrafal_engine::{Context, Graph};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct CartItem {
    pub name: String,
    pub price: f64,
    pub quantity: u32,
}

/// Builds an order processing DAG that ingests, validates, calculates discounts,
/// computes taxes & shipping concurrently, and outputs a final order summary.
pub fn build_order_pipeline_workflow() -> Graph {
    let mut graph = Graph::new("ORDER-PIPELINE".into());

    // --- Node 0: Ingest & Validate Input Data ---
    // Reads: "customer_name", "items"
    // Writes: "customer", "raw_subtotal", "item_count"
    let validate_idx = graph.add_node(
        "Ingest & Validate".into(),
        "Sanitizes customer name, checks items array, and computes raw subtotal".into(),
        |ctx: Context| async move {
            let customer: String = ctx
                .get("customer_name")
                .unwrap_or_else(|| "Anonymous".to_string());
            let clean_customer = customer.trim().to_uppercase();

            let items: Vec<CartItem> = ctx.get("items").unwrap_or_default();
            if items.is_empty() {
                return Err("Validation Error: 'items' array cannot be empty".into());
            }

            let raw_subtotal: f64 = items
                .iter()
                .map(|item| item.price * (item.quantity as f64))
                .sum();

            ctx.set("customer", clean_customer);
            ctx.set("raw_subtotal", raw_subtotal);
            ctx.set("item_count", items.len());
            Ok(())
        },
    );

    // --- Node 1: Apply Discount ---
    // Reads: "raw_subtotal", "coupon_code"
    // Writes: "discount_applied", "subtotal_after_discount"
    let discount_idx = graph.add_node(
        "Apply Discount".into(),
        "Applies coupon discount (SAVE20 = 20%, SAVE10 = 10%)".into(),
        |ctx: Context| async move {
            let raw_subtotal: f64 = ctx.get("raw_subtotal").unwrap_or(0.0);
            let coupon: Option<String> = ctx.get("coupon_code");

            let discount_rate = match coupon.as_deref() {
                Some("SAVE20") => 0.20,
                Some("SAVE10") => 0.10,
                _ => 0.0,
            };

            let discount_amount = (raw_subtotal * discount_rate * 100.0).round() / 100.0;
            let subtotal_after_discount = raw_subtotal - discount_amount;

            ctx.set("discount_applied", discount_amount);
            ctx.set("subtotal_after_discount", subtotal_after_discount);
            Ok(())
        },
    );

    // --- Node 2: Calculate Tax (Runs concurrent with Shipping) ---
    // Reads: "subtotal_after_discount"
    // Writes: "tax_amount"
    let tax_idx = graph.add_node(
        "Calculate Tax".into(),
        "Calculates 8% sales tax on discounted subtotal".into(),
        |ctx: Context| async move {
            let subtotal: f64 = ctx.get("subtotal_after_discount").unwrap_or(0.0);
            let tax = ((subtotal * 0.08) * 100.0).round() / 100.0;

            ctx.set("tax_amount", tax);
            Ok(())
        },
    );

    // --- Node 3: Calculate Shipping (Runs concurrent with Tax) ---
    // Reads: "subtotal_after_discount"
    // Writes: "shipping_fee"
    let shipping_idx = graph.add_node(
        "Calculate Shipping".into(),
        "Free shipping for orders >= $100, otherwise $15.00 flat rate".into(),
        |ctx: Context| async move {
            let subtotal: f64 = ctx.get("subtotal_after_discount").unwrap_or(0.0);
            let shipping = if subtotal >= 100.0 { 0.0 } else { 15.0 };

            ctx.set("shipping_fee", shipping);
            Ok(())
        },
    );

    // --- Node 4: Finalize Order (Convergence of Tax & Shipping) ---
    // Reads: "subtotal_after_discount", "tax_amount", "shipping_fee"
    // Writes: "grand_total", "order_status", "invoice_number"
    let finalize_idx = graph.add_node(
        "Finalize Order".into(),
        "Aggregates all components into final order total and confirms order".into(),
        |ctx: Context| async move {
            let subtotal: f64 = ctx.get("subtotal_after_discount").unwrap_or(0.0);
            let tax: f64 = ctx.get("tax_amount").unwrap_or(0.0);
            let shipping: f64 = ctx.get("shipping_fee").unwrap_or(0.0);

            let grand_total = ((subtotal + tax + shipping) * 100.0).round() / 100.0;

            ctx.set("grand_total", grand_total);
            ctx.set("order_status", "CONFIRMED");
            ctx.set("invoice_number", "INV-2026-0042");
            Ok(())
        },
    );

    // --- Dependency Wiring (Diamond DAG) ---
    // Ingest -> Discount -> (Tax & Shipping in parallel) -> Finalize
    graph
        .try_add_edge(validate_idx, discount_idx)
        .expect("valid edge: validate -> discount");
    graph
        .try_add_edge(discount_idx, tax_idx)
        .expect("valid edge: discount -> tax");
    graph
        .try_add_edge(discount_idx, shipping_idx)
        .expect("valid edge: discount -> shipping");
    graph
        .try_add_edge(tax_idx, finalize_idx)
        .expect("valid edge: tax -> finalize");
    graph
        .try_add_edge(shipping_idx, finalize_idx)
        .expect("valid edge: shipping -> finalize");

    graph
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_order_pipeline_transformation() {
        let graph = build_order_pipeline_workflow();
        let ctx = Context::default();

        ctx.set("customer_name", "alice");
        ctx.set("coupon_code", "SAVE20");
        ctx.set(
            "items",
            vec![
                CartItem {
                    name: "Keyboard".into(),
                    price: 100.0,
                    quantity: 1,
                },
                CartItem {
                    name: "Mouse".into(),
                    price: 25.0,
                    quantity: 2,
                },
            ],
        );

        let result = graph.execute_all(ctx.clone()).await;
        assert!(result.is_ok());

        assert_eq!(ctx.get::<String>("customer").as_deref(), Some("ALICE"));
        assert_eq!(ctx.get::<f64>("raw_subtotal"), Some(150.0));
        assert_eq!(ctx.get::<f64>("discount_applied"), Some(30.0));
        assert_eq!(ctx.get::<f64>("subtotal_after_discount"), Some(120.0));
        assert_eq!(ctx.get::<f64>("tax_amount"), Some(9.6));
        assert_eq!(ctx.get::<f64>("shipping_fee"), Some(0.0));
        assert_eq!(ctx.get::<f64>("grand_total"), Some(129.6));
        assert_eq!(
            ctx.get::<String>("order_status").as_deref(),
            Some("CONFIRMED")
        );
        assert_eq!(
            ctx.get::<String>("invoice_number").as_deref(),
            Some("INV-2026-0042")
        );
    }
}
