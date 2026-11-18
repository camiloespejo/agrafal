use agrafal_engine::Graph;

/// Builds the billing DAG without executing it
pub fn build_billing_workflow() -> Graph {
    let mut graph = Graph::new("BILL-01".into());

    // --- 1. The Root Node (Top of Diamond) ---
    let verify_idx = graph.add_node(
        "Verify Slot".into(),
        "Check database to ensure appointment slot is still open".into(),
        |_| async move {
            // Logic to check DB
            Err("Stripe API Error: Card Declined".into())
            // Ok(())
        },
    );

    // --- 2. The Branches (Middle of Diamond) ---
    let charge_idx = graph.add_node(
        "Charge Card".into(),
        "Hits Stripe API to process the payment".into(),
        |_| async move {
            // Stripe logic here
            // Err("Stripe API Error: Card Declined".into())
            Ok(())
        },
    );

    let invoice_idx = graph.add_node(
        "Generate Invoice".into(),
        "Generates a PDF receipt for the transaction".into(),
        |_| async move {
            // PDF generation logic here
            Ok(())
        },
    );

    // --- 3. The Convergence Node (Bottom of Diamond) ---
    let finalize_idx = graph.add_node(
        "Finalize & Email".into(),
        "Emails the user the confirmation and PDF invoice".into(),
        |_| async move {
            // Email logic here
            // Err("API Gateway Timeout (504)".into())
            Ok(())
        },
    );

    // --- Wire up the Diamond Dependencies ---

    // Both charging and invoicing wait for verification to pass
    graph
        .try_add_edge(verify_idx, charge_idx)
        .expect("valid edge: verify -> charge");
    graph
        .try_add_edge(verify_idx, invoice_idx)
        .expect("valid edge: verify -> invoice");

    // The final email waits for BOTH the charge and the invoice to finish
    graph
        .try_add_edge(charge_idx, finalize_idx)
        .expect("valid edge: charge -> finalize");
    graph
        .try_add_edge(invoice_idx, finalize_idx)
        .expect("valid edge: invoice -> finalize");

    graph
}
