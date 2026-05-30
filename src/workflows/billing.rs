use crate::graph::Graph;

/// Builds the billing DAG without executing it
pub fn build_billing_workflow() -> Graph {
    let mut graph = Graph::new();

    // --- 1. The Root Node (Top of Diamond) ---
    let verify_idx = graph.add_node(
        "Verify Slot".into(),
        "Check database to ensure appointment slot is still open".into(),
        || async {
            // Logic to check DB
            Err("Stripe API Error: Card Declined".into())
            // Ok(())
        },
    );

    // --- 2. The Branches (Middle of Diamond) ---
    let charge_idx = graph.add_node(
        "Charge Card".into(),
        "Hits Stripe API to process the payment".into(),
        || async {
            // Stripe logic here
            // Err("Stripe API Error: Card Declined".into())
            Ok(())
        },
    );

    let invoice_idx = graph.add_node(
        "Generate Invoice".into(),
        "Generates a PDF receipt for the transaction".into(),
        || async {
            // PDF generation logic here
            Ok(())
        },
    );

    // --- 3. The Convergence Node (Bottom of Diamond) ---
    let finalize_idx = graph.add_node(
        "Finalize & Email".into(),
        "Emails the user the confirmation and PDF invoice".into(),
        || async {
            // Email logic here
            // Err("API Gateway Timeout (504)".into())
            Ok(())
        },
    );

    // --- Wire up the Diamond Dependencies ---

    // Both charging and invoicing wait for verification to pass
    graph.add_edge(verify_idx, charge_idx);
    graph.add_edge(verify_idx, invoice_idx);

    // The final email waits for BOTH the charge and the invoice to finish
    graph.add_edge(charge_idx, finalize_idx);
    graph.add_edge(invoice_idx, finalize_idx);

    graph
}
