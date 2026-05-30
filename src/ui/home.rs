use gloo_net::http::Request;
use serde::Deserialize;
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, InputEvent, KeyboardEvent};
use yew::prelude::*;

const API_BASE: &str = "http://127.0.0.1:8081";

#[derive(Clone, PartialEq, Deserialize)]
struct NodeInfo {
    id: usize,
    name: String,
    description: String,
}

#[derive(Clone, PartialEq, Deserialize)]
struct RunResult {
    executed: Vec<usize>,
}

#[derive(Clone, PartialEq)]
enum NodeStatus {
    Idle,
    Success,
    Error,
}

fn status_class(status: &NodeStatus) -> &'static str {
    match status {
        NodeStatus::Idle => "idle",
        NodeStatus::Success => "success",
        NodeStatus::Error => "error",
    }
}

#[component]
fn App() -> Html {
    let labels = use_state(|| {
        vec![
            "Inbox".to_string(),
            "Design".to_string(),
            "Backend".to_string(),
            "QA".to_string(),
        ]
    });
    {
        let labels = labels.clone();
        use_effect_with((), move |_| {
            spawn_local(async move {
                let response = Request::get(&format!("{API_BASE}/api/get_workflows"))
                    .send()
                    .await;

                let Ok(response) = response else {
                    return;
                };
                let Ok(text) = response.text().await else {
                    return;
                };
                let Ok(items) = serde_json::from_str::<Vec<String>>(&text) else {
                    return;
                };

                labels.set(items);
            });
            || ()
        });
    }
    let query = use_state(String::new);
    let selected = use_state(|| None::<String>);
    let nodes = use_state(Vec::<NodeInfo>::new);
    let node_statuses = use_state(Vec::<NodeStatus>::new);
    let selected_node = use_state(|| None::<usize>);

    {
        let nodes = nodes.clone();
        let node_statuses = node_statuses.clone();
        let selected_node = selected_node.clone();
        let selected = selected.clone();
        use_effect_with((*selected).clone(), move |workflow| {
            if let Some(workflow) = workflow.clone() {
                let nodes = nodes.clone();
                let node_statuses = node_statuses.clone();
                let selected_node = selected_node.clone();
                spawn_local(async move {
                    let url = format!("{API_BASE}/api/workflows/{}/nodes", workflow);
                    let response = Request::get(&url).send().await;
                    let Ok(response) = response else {
                        return;
                    };
                    if !(200..300).contains(&response.status()) {
                        nodes.set(Vec::new());
                        node_statuses.set(Vec::new());
                        selected_node.set(None);
                        return;
                    }
                    let Ok(text) = response.text().await else {
                        return;
                    };
                    let Ok(items) = serde_json::from_str::<Vec<NodeInfo>>(&text) else {
                        return;
                    };

                    let len = items.len();
                    let first_id = items.first().map(|node| node.id);
                    nodes.set(items);
                    node_statuses.set(vec![NodeStatus::Idle; len]);
                    selected_node.set(first_id);
                });
            } else {
                nodes.set(Vec::new());
                node_statuses.set(Vec::new());
                selected_node.set(None);
            }

            || ()
        });
    }

    let oninput = {
        let query = query.clone();
        Callback::from(move |event: InputEvent| {
            let input: HtmlInputElement = event.target_unchecked_into();
            query.set(input.value());
        })
    };

    let onkeydown = {
        let labels = labels.clone();
        let query = query.clone();
        let selected = selected.clone();
        Callback::from(move |event: KeyboardEvent| {
            if event.key() != "Enter" {
                return;
            }

            let value = query.trim().to_string();
            if value.is_empty() {
                return;
            }

            let query_lower = value.to_lowercase();
            let has_matches = labels
                .iter()
                .any(|label| label.to_lowercase().contains(&query_lower));

            if has_matches {
                return;
            }

            let mut updated = (*labels).clone();
            updated.push(value.clone());
            labels.set(updated);
            selected.set(Some(value));
            query.set(String::new());
        })
    };

    let on_run_dag = {
        let selected = selected.clone();
        let node_statuses = node_statuses.clone();
        let nodes = nodes.clone();
        Callback::from(move |_| {
            let Some(workflow) = (*selected).clone() else {
                return;
            };
            let count = nodes.len();
            node_statuses.set(vec![NodeStatus::Idle; count]);
            let node_statuses = node_statuses.clone();
            spawn_local(async move {
                let url = format!("{API_BASE}/api/workflows/{}/run", workflow);
                let response = Request::post(&url).send().await;
                let Ok(response) = response else {
                    node_statuses.set(vec![NodeStatus::Error; count]);
                    return;
                };
                if !(200..300).contains(&response.status()) {
                    node_statuses.set(vec![NodeStatus::Error; count]);
                    return;
                }
                let Ok(text) = response.text().await else {
                    node_statuses.set(vec![NodeStatus::Error; count]);
                    return;
                };
                let Ok(result) = serde_json::from_str::<RunResult>(&text) else {
                    node_statuses.set(vec![NodeStatus::Error; count]);
                    return;
                };

                let mut updated = vec![NodeStatus::Idle; count];
                for id in result.executed {
                    if id < updated.len() {
                        updated[id] = NodeStatus::Success;
                    }
                }
                node_statuses.set(updated);
            });
        })
    };

    let query_lower = query.trim().to_lowercase();
    let filtered: Vec<String> = labels
        .iter()
        .filter(|label| {
            if query_lower.is_empty() {
                true
            } else {
                label.to_lowercase().contains(&query_lower)
            }
        })
        .cloned()
        .collect();
    let show_add_hint = !query_lower.is_empty() && filtered.is_empty();

    let selected_node_info = selected_node
        .as_ref()
        .and_then(|id| nodes.iter().find(|node| node.id == *id));
    let has_workflow = selected.is_some();

    html! {
        <div class="app">
            <style>{r#"
                :root {
                    color-scheme: light dark;
                    --bg: #f8f9fb;
                    --panel: #ffffff;
                    --border: #e1e4ea;
                    --text: #1f2937;
                    --muted: #6b7280;
                    --hover: #f1f5f9;
                    --accent: #2563eb;
                    --accent-bg: #dbeafe;
                    --status-idle: #9ca3af;
                    --status-success: #22c55e;
                    --status-error: #ef4444;
                }
                @media (prefers-color-scheme: dark) {
                    :root {
                        --bg: #0f1115;
                        --panel: #171a21;
                        --border: #2a2f3a;
                        --text: #f3f4f6;
                        --muted: #9aa3b2;
                        --hover: #232a36;
                        --accent: #60a5fa;
                        --accent-bg: #1f3b66;
                        --status-idle: #6b7280;
                        --status-success: #34d399;
                        --status-error: #f87171;
                    }
                }
                body {
                    margin: 0;
                    background: var(--bg);
                    color: var(--text);
                }
                .app {
                    display: flex;
                    height: 100vh;
                    font-family: "Inter", "Segoe UI", system-ui, -apple-system, sans-serif;
                }
                .sidebar {
                    width: 280px;
                    border-right: 1px solid var(--border);
                    padding: 16px;
                    background: var(--panel);
                    box-sizing: border-box;
                }
                .search {
                    width: 100%;
                    padding: 10px 12px;
                    border-radius: 10px;
                    border: 1px solid var(--border);
                    font-size: 0.95rem;
                    box-sizing: border-box;
                    background: transparent;
                    color: var(--text);
                    outline: none;
                }
                .search:focus {
                    border-color: var(--accent);
                    box-shadow: 0 0 0 2px color-mix(in srgb, var(--accent) 35%, transparent);
                }
                .list {
                    margin-top: 12px;
                    display: flex;
                    flex-direction: column;
                    gap: 6px;
                    max-height: calc(100vh - 90px);
                    overflow-y: auto;
                }
                .label {
                    padding: 8px 10px;
                    border-radius: 10px;
                    cursor: pointer;
                    transition: background 0.15s ease, color 0.15s ease;
                }
                .label:hover {
                    background: var(--hover);
                }
                .label.active {
                    background: var(--accent-bg);
                    color: var(--accent);
                    font-weight: 600;
                }
                .legend {
                    margin-top: 12px;
                    color: var(--muted);
                    font-size: 0.9rem;
                }
                .content {
                    flex: 1;
                    position: relative;
                    padding: 24px;
                    box-sizing: border-box;
                }
                .content-header {
                    position: relative;
                    min-height: 72px;
                }
                .content-title {
                    position: absolute;
                    top: 8px;
                    left: 50%;
                    transform: translateX(-50%);
                    text-align: center;
                    max-width: 520px;
                }
                .content-title .title {
                    font-size: 1.1rem;
                    font-weight: 600;
                }
                .content-title .subtitle {
                    margin-top: 4px;
                    font-size: 0.9rem;
                    color: var(--muted);
                }
                .dag-actions {
                    position: absolute;
                    top: 8px;
                    right: 0;
                    display: flex;
                    gap: 8px;
                }
                .btn {
                    padding: 8px 14px;
                    border-radius: 10px;
                    border: 1px solid var(--border);
                    background: var(--panel);
                    color: var(--text);
                    font-weight: 600;
                    cursor: pointer;
                }
                .btn:hover {
                    background: var(--hover);
                }
                .btn:disabled {
                    cursor: not-allowed;
                    opacity: 0.6;
                }
                .node-list {
                    margin-top: 80px;
                    display: flex;
                    flex-direction: column;
                    gap: 10px;
                }
                .node-item {
                    display: flex;
                    align-items: flex-start;
                    gap: 12px;
                    padding: 12px;
                    border: 1px solid var(--border);
                    border-radius: 12px;
                    background: var(--panel);
                    cursor: pointer;
                    transition: border-color 0.15s ease, box-shadow 0.15s ease;
                }
                .node-item.active {
                    border-color: var(--accent);
                    box-shadow: 0 0 0 1px var(--accent);
                }
                .status-dot {
                    width: 10px;
                    height: 10px;
                    border-radius: 4px;
                    margin-top: 6px;
                    background: var(--status-idle);
                    flex-shrink: 0;
                }
                .status-dot.success {
                    background: var(--status-success);
                }
                .status-dot.error {
                    background: var(--status-error);
                }
                .node-info {
                    flex: 1;
                }
                .node-name {
                    font-weight: 600;
                }
                .node-desc {
                    margin-top: 4px;
                    color: var(--muted);
                    font-size: 0.9rem;
                }
                .node-play {
                    border: none;
                    background: var(--hover);
                    color: var(--text);
                    padding: 6px 10px;
                    border-radius: 8px;
                    cursor: pointer;
                    font-size: 0.9rem;
                }
                .node-play:hover {
                    background: var(--accent-bg);
                    color: var(--accent);
                }
                .placeholder {
                    margin-top: 80px;
                    text-align: center;
                    color: var(--muted);
                }
                .placeholder.inline {
                    margin-top: 12px;
                }
            "#}</style>
            <aside class="sidebar">
                <input
                    class="search"
                    type="text"
                    placeholder="Search or add label"
                    value={(*query).clone()}
                    {oninput}
                    {onkeydown}
                />
                <div class="list">
                    { for filtered.iter().map(|label| {
                        let label = label.clone();
                        let label_text = label.clone();
                        let selected = selected.clone();
                        let is_selected = selected
                            .as_ref()
                            .map(|value| value == &label)
                            .unwrap_or(false);
                        let onclick = Callback::from(move |_| selected.set(Some(label.clone())));
                        html! {
                            <div class={classes!("label", is_selected.then_some("active"))} {onclick}>
                                {label_text}
                            </div>
                        }
                    })}
                </div>
                { if show_add_hint {
                    html! { <p class="legend">{"press enter to add"}</p> }
                } else {
                    html! {}
                }}
            </aside>
            <section class="content">
                { if has_workflow {
                    let nodes_empty = nodes.is_empty();
                    html! {
                        <>
                            <div class="content-header">
                                <div class="content-title">
                                    { if let Some(node) = selected_node_info {
                                        html! {
                                            <>
                                                <div class="title">{node.name.clone()}</div>
                                                <div class="subtitle">{node.description.clone()}</div>
                                            </>
                                        }
                                    } else {
                                        html! {
                                            <>
                                                <div class="title">{"Select a node"}</div>
                                                <div class="subtitle">{"Pick a node to view its description."}</div>
                                            </>
                                        }
                                    }}
                                </div>
                                <div class="dag-actions">
                                    <button class="btn" onclick={on_run_dag} disabled={nodes_empty}>{"Run DAG"}</button>
                                </div>
                            </div>
                            <div class="node-list">
                                { if nodes_empty {
                                    html! { <div class="placeholder inline">{"No nodes found for this workflow."}</div> }
                                } else {
                                    html! {
                                        <>
                                            { for nodes.iter().map(|node| {
                                                let node_id = node.id;
                                                let name = node.name.clone();
                                                let description = node.description.clone();
                                                let status = node_statuses
                                                    .get(node_id)
                                                    .cloned()
                                                    .unwrap_or(NodeStatus::Idle);
                                                let status_class = status_class(&status);
                                                let selected_node = selected_node.clone();
                                                let is_selected = selected_node
                                                    .as_ref()
                                                    .map(|value| *value == node_id)
                                                    .unwrap_or(false);
                                                let on_select = Callback::from(move |_| selected_node.set(Some(node_id)));

                                                let selected = selected.clone();
                                                let node_statuses = node_statuses.clone();
                                                let nodes_len = nodes.len();
                                                let on_run_node = Callback::from(move |_| {
                                                    let Some(workflow) = (*selected).clone() else {
                                                        return;
                                                    };
                                                    node_statuses.set(vec![NodeStatus::Idle; nodes_len]);
                                                    let node_statuses = node_statuses.clone();
                                                    spawn_local(async move {
                                                        let url = format!("{API_BASE}/api/workflows/{}/nodes/{}/run", workflow, node_id);
                                                        let response = Request::post(&url).send().await;
                                                        let Ok(response) = response else {
                                                            node_statuses.set(vec![NodeStatus::Error; nodes_len]);
                                                            return;
                                                        };
                                                        if !(200..300).contains(&response.status()) {
                                                            node_statuses.set(vec![NodeStatus::Error; nodes_len]);
                                                            return;
                                                        }
                                                        let Ok(text) = response.text().await else {
                                                            node_statuses.set(vec![NodeStatus::Error; nodes_len]);
                                                            return;
                                                        };
                                                        let Ok(result) = serde_json::from_str::<RunResult>(&text) else {
                                                            node_statuses.set(vec![NodeStatus::Error; nodes_len]);
                                                            return;
                                                        };

                                                        let mut updated = vec![NodeStatus::Idle; nodes_len];
                                                        for id in result.executed {
                                                            if id < updated.len() {
                                                                updated[id] = NodeStatus::Success;
                                                            }
                                                        }
                                                        node_statuses.set(updated);
                                                    });
                                                });

                                                html! {
                                                    <div class={classes!("node-item", is_selected.then_some("active"))} onclick={on_select}>
                                                        <span class={classes!("status-dot", status_class)}></span>
                                                        <div class="node-info">
                                                            <div class="node-name">{name}</div>
                                                            <div class="node-desc">{description}</div>
                                                        </div>
                                                        <button class="node-play" onclick={on_run_node} title="Run node">{"▶"}</button>
                                                    </div>
                                                }
                                            }) }
                                        </>
                                    }
                                }}
                            </div>
                        </>
                    }
                } else {
                    html! { <div class="placeholder">{"Select a workflow to view nodes."}</div> }
                }}
            </section>
        </div>
    }
}

#[allow(dead_code)]
fn main() {
    yew::Renderer::<App>::new().render();
}
