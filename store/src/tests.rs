use crate::{
    ArtifactStore, CheckpointingObserver, InMemoryArtifactStore, InMemoryStateStore,
    LocalArtifactStore, RunFilter, RunRecord, StateStore, StoreError,
};
use agrafal_engine::{Context, ExecutionOptions, Graph, NodeId, NodeStatus, RunId, RunStatus};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

async fn run_store_contract_suite(store: Arc<dyn StateStore>) {
    let run_id = RunId::generate();
    let mut input = HashMap::new();
    input.insert("customer".to_string(), serde_json::json!("Alice"));

    let record = RunRecord::new(
        run_id.clone(),
        "order_pipeline",
        "ORDER-PIPELINE",
        input,
        Some(format!("idem-{}", run_id)),
    );
    store.create_run(&record).await.unwrap();

    // Duplicate run_id -> Conflict
    assert!(matches!(
        store.create_run(&record).await,
        Err(StoreError::Conflict { .. })
    ));

    // Duplicate idempotency key -> Conflict
    let dup_idem = RunRecord::new(
        RunId::generate(),
        "order_pipeline",
        "ORDER-PIPELINE",
        HashMap::new(),
        record.idempotency_key.clone(),
    );
    assert!(matches!(
        store.create_run(&dup_idem).await,
        Err(StoreError::Conflict { .. })
    ));

    // Lookup by idempotency key
    let found = store
        .find_by_idempotency_key(record.idempotency_key.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.run_id, run_id);

    // Save node status + context snapshot
    let mut snap = HashMap::new();
    snap.insert("customer".to_string(), serde_json::json!("ALICE"));
    snap.insert("subtotal".to_string(), serde_json::json!(150.0));
    store
        .save_node_status(
            &run_id,
            &NodeId::new("ingest_validate"),
            &NodeStatus::Succeeded {
                attempts: 1,
                duration_ms: 4,
            },
            Some(&snap),
        )
        .await
        .unwrap();

    // Load checkpoint reflects saved node and snapshot
    let cp = store.load_checkpoint(&run_id).await.unwrap().unwrap();
    assert_eq!(cp.workflow_id, "ORDER-PIPELINE");
    assert_eq!(cp.context_snapshot.get("customer"), Some(&serde_json::json!("ALICE")));
    assert!(matches!(
        cp.node_results.get("ingest_validate"),
        Some(NodeStatus::Succeeded { attempts: 1, .. })
    ));

    // List + filter
    let listed = store
        .list_runs(RunFilter {
            workflow_name: Some("order_pipeline".to_string()),
            status: Some(RunStatus::Pending),
            limit: Some(10),
            offset: Some(0),
        })
        .await
        .unwrap();
    assert!(listed.iter().any(|r| r.run_id == run_id));

    // Durable job queue lifecycle
    store.enqueue_job(&run_id, "order_pipeline").await.unwrap();
    let job = store.claim_next_job("worker-1").await.unwrap().unwrap();
    assert_eq!(job.run_id, run_id);
    assert_eq!(job.locked_by.as_deref(), Some("worker-1"));
    assert_eq!(job.attempts, 1);

    // Already locked -> no job available for worker-2
    assert!(store.claim_next_job("worker-2").await.unwrap().is_none());

    // Stale lock recovery
    let requeued = store.requeue_stale_jobs(u64::MAX).await.unwrap();
    assert_eq!(requeued, 1);

    let reclaimed = store.claim_next_job("worker-2").await.unwrap().unwrap();
    assert_eq!(reclaimed.run_id, run_id);
    assert_eq!(reclaimed.attempts, 2);

    store.complete_job(&run_id).await.unwrap();
    assert!(store.claim_next_job("worker-2").await.unwrap().is_none());

    // Delta merge preserves untouched keys in context_snapshot
    let mut delta2 = HashMap::new();
    delta2.insert("discount".to_string(), serde_json::json!(15.0));
    store
        .save_node_status(
            &run_id,
            &NodeId::new("apply_discount"),
            &NodeStatus::Succeeded {
                attempts: 1,
                duration_ms: 2,
            },
            Some(&delta2),
        )
        .await
        .unwrap();

    let merged = store.get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(
        merged.context_snapshot.get("customer"),
        Some(&serde_json::json!("ALICE")),
        "earlier keys must be preserved by delta merge"
    );
    assert_eq!(
        merged.context_snapshot.get("discount"),
        Some(&serde_json::json!(15.0))
    );

    // Watermark CRUD
    let wm_key = format!("ts_{}", run_id);
    assert!(
        store
            .get_watermark("heavy_data_pipeline", &wm_key)
            .await
            .unwrap()
            .is_none()
    );
    let saved_wm = store
        .set_watermark("heavy_data_pipeline", &wm_key, "1730150000")
        .await
        .unwrap();
    assert_eq!(saved_wm.cursor_value, "1730150000");

    let fetched_wm = store
        .get_watermark("heavy_data_pipeline", &wm_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_wm.cursor_value, "1730150000");

    let all_wms = store.list_watermarks("heavy_data_pipeline").await.unwrap();
    assert!(all_wms.iter().any(|w| w.cursor_key == wm_key));
}

#[tokio::test]
async fn test_in_memory_state_store_contract() {
    let store = Arc::new(InMemoryStateStore::new());
    run_store_contract_suite(store).await;
}

#[tokio::test]
async fn test_artifact_stores_put_get_delete_and_reject_traversal() {
    let mem = InMemoryArtifactStore::new();
    let r = mem
        .put("runs/r1/flagged.ndjson", "application/x-ndjson", b"{\"a\":1}\n".to_vec())
        .await
        .unwrap();
    mem.put("runs/r1/summary.json", "application/json", b"{}".to_vec())
        .await
        .unwrap();
    mem.put("runs/r2/other.json", "application/json", b"{}".to_vec())
        .await
        .unwrap();
    assert_eq!(r.uri, "mem://runs/r1/flagged.ndjson");
    assert_eq!(r.size_bytes, 8);
    assert!(mem.exists("runs/r1/flagged.ndjson").await.unwrap());
    assert_eq!(
        mem.get("runs/r1/flagged.ndjson").await.unwrap().as_deref(),
        Some(b"{\"a\":1}\n".as_slice())
    );
    let mem_listed = mem.list("runs/r1/").await.unwrap();
    assert_eq!(
        mem_listed.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["runs/r1/flagged.ndjson", "runs/r1/summary.json"]
    );
    assert!(mem.list("../escape").await.is_err());
    assert!(mem.delete("runs/r1/flagged.ndjson").await.unwrap());
    assert!(!mem.exists("runs/r1/flagged.ndjson").await.unwrap());

    let root = std::env::temp_dir().join(format!("agrafal-artifacts-test-{}", RunId::generate()));
    let local = LocalArtifactStore::new(&root);
    let local_ref = local
        .put("batch/quarantine.ndjson", "application/x-ndjson", b"bad\n".to_vec())
        .await
        .unwrap();
    local
        .put("batch/clean.ndjson", "application/x-ndjson", b"ok\n".to_vec())
        .await
        .unwrap();
    local
        .put("other/file.txt", "text/plain", b"x".to_vec())
        .await
        .unwrap();
    assert!(local_ref.uri.starts_with("file://"));
    assert_eq!(local_ref.size_bytes, 4);
    assert_eq!(
        local.get("batch/quarantine.ndjson").await.unwrap().as_deref(),
        Some(b"bad\n".as_slice())
    );
    let local_listed = local.list("batch/").await.unwrap();
    assert_eq!(
        local_listed.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["batch/clean.ndjson", "batch/quarantine.ndjson"]
    );

    // Path traversal must be rejected
    assert!(local.put("../escape.txt", "text/plain", b"x".to_vec()).await.is_err());
    assert!(local.get("/etc/passwd").await.is_err());
    assert!(local.list("../").await.is_err());

    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_checkpointing_observer_enables_end_to_end_resume() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let step1_runs = Arc::new(AtomicU32::new(0));
    let step1_clone = Arc::clone(&step1_runs);

    let mut graph = Graph::new("STORE-RESUME");
    graph
        .node("step_1")
        .run(move |ctx| {
            let runs = Arc::clone(&step1_clone);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                ctx.set("token", "abc-123");
                Ok(())
            }
        })
        .unwrap();
    graph
        .node("step_2")
        .run(|ctx| async move {
            if !ctx.get::<bool>("ready").unwrap_or(false) {
                return Err("downstream unavailable".into());
            }
            let tok: String = ctx.get("token").unwrap();
            ctx.set("result", format!("done:{tok}"));
            Ok(())
        })
        .unwrap();
    graph.try_add_edge_by_id("step_1", "step_2").unwrap();

    // Run 1: persist live checkpoints via CheckpointingObserver, fails at step_2
    let run_id = RunId::generate();
    let ctx1 = Context::default();
    let record = RunRecord::new(
        run_id.clone(),
        "store_resume",
        graph.id(),
        ctx1.snapshot(),
        None,
    );
    store.create_run(&record).await.unwrap();

    let observer = CheckpointingObserver::new(run_id.clone(), ctx1.clone(), Arc::clone(&store), 64);
    let err = graph
        .execute(
            ctx1.clone(),
            ExecutionOptions::new().with_observer(observer.clone()),
        )
        .await
        .unwrap_err();
    observer.shutdown().await.unwrap();
    assert_eq!(observer.dropped_events(), 0);

    let err_report = err.report().unwrap();
    store
        .finish_run(
            &run_id,
            RunStatus::Failed,
            err_report,
            &ctx1.snapshot(),
            Some(&err.to_string()),
        )
        .await
        .unwrap();

    // Load checkpoint from store and resume with override
    let cp = store.load_checkpoint(&run_id).await.unwrap().unwrap();
    assert_eq!(cp.status, RunStatus::Failed);
    assert!(matches!(
        cp.node_results.get("step_1"),
        Some(NodeStatus::Succeeded { .. })
    ));

    let ctx2 = Context::default();
    ctx2.set("ready", true);
    let observer2 = CheckpointingObserver::new(run_id.clone(), ctx2.clone(), Arc::clone(&store), 64);
    let report = graph
        .resume_with_context(
            cp,
            ctx2.clone(),
            ExecutionOptions::new().with_observer(observer2.clone()),
        )
        .await
        .unwrap();
    observer2.shutdown().await.unwrap();
    store
        .finish_run(&run_id, RunStatus::Succeeded, &report, &ctx2.snapshot(), None)
        .await
        .unwrap();

    assert!(report.is_success());
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);

    let final_record = store.get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(final_record.status, RunStatus::Succeeded);
    assert_eq!(
        final_record.context_snapshot.get("result"),
        Some(&serde_json::json!("done:abc-123"))
    );
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn test_postgres_state_store_contract_if_database_url_set() {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        return;
    };
    let store = crate::PostgresStateStore::connect(&database_url, 5)
        .await
        .expect("connect to Postgres");
    store.migrate().await.expect("run migrations");
    run_store_contract_suite(Arc::new(store)).await;
}

#[cfg(feature = "s3")]
#[test]
fn test_s3_config_redacts_secret_and_enables_http_for_local_endpoint() {
    let cfg = crate::S3Config::new("data-lake")
        .with_prefix("/raw/events/")
        .with_region("us-east-1")
        .with_endpoint("http://127.0.0.1:9000")
        .with_credentials("AKIAEXAMPLE", "super-secret-value-123");

    assert_eq!(cfg.prefix.as_deref(), Some("raw/events"));
    assert!(cfg.allow_http);

    let dbg = format!("{cfg:?}");
    assert!(dbg.contains("[REDACTED]"));
    assert!(!dbg.contains("super-secret-value-123"));
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn test_s3_artifact_store_operations_with_in_memory_backend() {
    let backend = Arc::new(object_store::memory::InMemory::new());
    let store = crate::S3ArtifactStore::from_object_store(
        "analytics-bucket",
        Some("/raw/".to_string()),
        backend,
    );

    assert_eq!(store.bucket(), "analytics-bucket");
    assert_eq!(store.prefix(), Some("raw"));

    let put_ref = store
        .put("2026/part-01.csv", "text/csv", b"id,amount\n1,42\n".to_vec())
        .await
        .unwrap();
    assert_eq!(put_ref.uri, "s3://analytics-bucket/raw/2026/part-01.csv");
    assert_eq!(put_ref.key, "2026/part-01.csv");
    assert_eq!(put_ref.size_bytes, 15);

    store
        .put("2026/part-02.csv", "text/csv", b"id,amount\n2,99\n".to_vec())
        .await
        .unwrap();
    store
        .put("2026/summary.json", "application/json", b"{}".to_vec())
        .await
        .unwrap();
    store
        .put("2025/archive.csv", "text/csv", b"old".to_vec())
        .await
        .unwrap();

    assert!(store.exists("2026/part-01.csv").await.unwrap());
    assert!(!store.exists("2026/missing.csv").await.unwrap());
    assert_eq!(
        store.get_string("2026/part-01.csv").await.unwrap().as_deref(),
        Some("id,amount\n1,42\n")
    );
    assert!(store.get("2026/missing.csv").await.unwrap().is_none());

    // Directory prefix listing strips configured base prefix
    let year_files = store.list("2026/").await.unwrap();
    assert_eq!(
        year_files.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["2026/part-01.csv", "2026/part-02.csv", "2026/summary.json"]
    );
    assert_eq!(
        year_files[0].uri,
        "s3://analytics-bucket/raw/2026/part-01.csv"
    );

    // Partial filename prefix listing matches InMemory/Local semantics
    let part_files = store.list("2026/part-").await.unwrap();
    assert_eq!(
        part_files.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(),
        vec!["2026/part-01.csv", "2026/part-02.csv"]
    );

    // Path traversal rejected
    assert!(store.get("../secret").await.is_err());
    assert!(store.list("../").await.is_err());

    // Delete works and second delete returns false
    assert!(store.delete("2026/part-01.csv").await.unwrap());
    assert!(!store.delete("2026/part-01.csv").await.unwrap());
    assert!(!store.exists("2026/part-01.csv").await.unwrap());
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn test_s3_artifact_store_live_if_bucket_set() {
    if std::env::var("AGRAFAL_S3_BUCKET").is_err() {
        return;
    }
    let store = crate::S3ArtifactStore::from_env().expect("build S3ArtifactStore from env");
    let key = format!("agrafal-smoke/{}.txt", RunId::generate());
    let put_ref = store
        .put(&key, "text/plain", b"agrafal-s3-ok".to_vec())
        .await
        .expect("put to S3");
    assert!(put_ref.uri.starts_with("s3://"));
    assert_eq!(
        store.get_string(&key).await.expect("get from S3").as_deref(),
        Some("agrafal-s3-ok")
    );
    assert!(store.delete(&key).await.expect("delete from S3"));
}
