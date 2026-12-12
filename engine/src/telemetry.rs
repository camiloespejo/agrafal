use crate::node::NodeStatus;
use crate::observer::{ExecutionEvent, ExecutionObserver};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, warn};

/// Errors produced when validating or serializing InfluxDB Line Protocol points.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TelemetryError {
    EmptyMeasurement,
    NoFields,
    InvalidFloat { field: String },
}

impl fmt::Display for TelemetryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TelemetryError::EmptyMeasurement => {
                write!(f, "InfluxPoint measurement name cannot be empty")
            }
            TelemetryError::NoFields => {
                write!(f, "InfluxPoint must contain at least one field")
            }
            TelemetryError::InvalidFloat { field } => {
                write!(
                    f,
                    "InfluxPoint float field '{field}' must be finite (not NaN or infinity)"
                )
            }
        }
    }
}

impl std::error::Error for TelemetryError {}

/// Value types supported by InfluxDB Line Protocol.
#[derive(Clone, Debug, PartialEq)]
pub enum InfluxValue {
    Integer(i64),
    Float(f64),
    String(String),
    Boolean(bool),
}

/// A structured telemetry data point ready for serialization to InfluxDB Line Protocol.
#[derive(Clone, Debug, PartialEq)]
pub struct InfluxPoint {
    pub measurement: String,
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, InfluxValue)>,
    pub timestamp_ns: u128,
}

impl InfluxPoint {
    /// Creates a new metric point with the current system timestamp.
    pub fn new(measurement: impl Into<String>) -> Self {
        let timestamp_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_nanos();

        Self {
            measurement: measurement.into(),
            tags: Vec::new(),
            fields: Vec::new(),
            timestamp_ns,
        }
    }

    /// Adds an indexed string tag to the metric point.
    pub fn tag(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.tags.push((key.into(), val.into()));
        self
    }

    /// Adds an integer field to the metric point.
    pub fn field_int(mut self, key: impl Into<String>, val: i64) -> Self {
        self.fields.push((key.into(), InfluxValue::Integer(val)));
        self
    }

    /// Adds a float field to the metric point.
    pub fn field_float(mut self, key: impl Into<String>, val: f64) -> Self {
        self.fields.push((key.into(), InfluxValue::Float(val)));
        self
    }

    /// Adds a string field to the metric point.
    pub fn field_str(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.fields
            .push((key.into(), InfluxValue::String(val.into())));
        self
    }

    /// Adds a boolean field to the metric point.
    pub fn field_bool(mut self, key: impl Into<String>, val: bool) -> Self {
        self.fields.push((key.into(), InfluxValue::Boolean(val)));
        self
    }

    /// Validates and serializes this point into standard InfluxDB Line Protocol format.
    ///
    /// - Rejects empty measurement names, points with no fields, and non-finite floats.
    /// - Drops tags with empty keys or empty values (which InfluxDB rejects with HTTP 400).
    /// - Deduplicates tags and fields by key (last write wins) and sorts tags lexicographically.
    /// - Escapes special characters including backslashes, commas, spaces, equals, quotes, and newlines.
    pub fn try_to_line_protocol(&self) -> Result<String, TelemetryError> {
        if self.measurement.is_empty() {
            return Err(TelemetryError::EmptyMeasurement);
        }

        // Deduplicate fields (last write wins) while skipping empty keys
        let mut field_map: BTreeMap<&str, &InfluxValue> = BTreeMap::new();
        for (k, v) in &self.fields {
            if !k.is_empty() {
                field_map.insert(k.as_str(), v);
            }
        }
        if field_map.is_empty() {
            return Err(TelemetryError::NoFields);
        }

        let mut line = escape_measurement(&self.measurement);

        // Sort and deduplicate non-empty tags (InfluxDB best practice for TSM compression)
        let mut tag_map: BTreeMap<&str, &str> = BTreeMap::new();
        for (k, v) in &self.tags {
            if !k.is_empty() && !v.is_empty() {
                tag_map.insert(k.as_str(), v.as_str());
            }
        }
        for (k, v) in tag_map {
            line.push(',');
            line.push_str(&escape_tag_or_field_key(k));
            line.push('=');
            line.push_str(&escape_tag_or_field_key(v));
        }

        line.push(' ');

        for (i, (k, val)) in field_map.into_iter().enumerate() {
            if i > 0 {
                line.push(',');
            }
            line.push_str(&escape_tag_or_field_key(k));
            line.push('=');
            match val {
                InfluxValue::Integer(v) => line.push_str(&format!("{v}i")),
                InfluxValue::Float(v) => {
                    if !v.is_finite() {
                        return Err(TelemetryError::InvalidFloat {
                            field: k.to_string(),
                        });
                    }
                    line.push_str(&format!("{v}"));
                }
                InfluxValue::String(v) => {
                    line.push('"');
                    line.push_str(&escape_string_field(v));
                    line.push('"');
                }
                InfluxValue::Boolean(v) => line.push(if *v { 't' } else { 'f' }),
            }
        }

        line.push(' ');
        line.push_str(&self.timestamp_ns.to_string());
        Ok(line)
    }

    /// Serializes this point into standard InfluxDB Line Protocol format, returning an empty string
    /// if the point is structurally invalid. Prefer [`try_to_line_protocol`](Self::try_to_line_protocol)
    /// when validation errors should be handled explicitly.
    pub fn to_line_protocol(&self) -> String {
        self.try_to_line_protocol().unwrap_or_default()
    }
}

fn escape_measurement(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            ',' => out.push_str("\\,"),
            ' ' => out.push_str("\\ "),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

fn escape_tag_or_field_key(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            ',' => out.push_str("\\,"),
            ' ' => out.push_str("\\ "),
            '=' => out.push_str("\\="),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

fn escape_string_field(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

/// Configuration settings for connecting to InfluxDB and controlling background batching.
#[derive(Clone)]
pub struct InfluxConfig {
    pub url: String,
    pub org: String,
    pub bucket: String,
    pub token: Option<String>,
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub queue_capacity: usize,
    pub http_timeout: Duration,
}

impl fmt::Debug for InfluxConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InfluxConfig")
            .field("url", &self.url)
            .field("org", &self.org)
            .field("bucket", &self.bucket)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("batch_size", &self.batch_size)
            .field("flush_interval", &self.flush_interval)
            .field("queue_capacity", &self.queue_capacity)
            .field("http_timeout", &self.http_timeout)
            .finish()
    }
}

impl InfluxConfig {
    /// Creates a new `InfluxConfig` with sensible batching defaults.
    pub fn new(url: impl Into<String>, org: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            url: url.into().trim_end_matches('/').to_string(),
            org: org.into(),
            bucket: bucket.into(),
            token: None,
            batch_size: 100,
            flush_interval: Duration::from_millis(500),
            queue_capacity: 1024,
            http_timeout: Duration::from_secs(5),
        }
    }

    /// Sets an authorization token (redacted in `Debug` output).
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Sets the maximum number of points accumulated before flushing a batch (minimum 1).
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Sets the maximum duration before pending points are flushed automatically.
    pub fn with_flush_interval(mut self, flush_interval: Duration) -> Self {
        self.flush_interval = flush_interval.max(Duration::from_millis(1));
        self
    }

    /// Sets the bounded background channel capacity (minimum 1).
    pub fn with_queue_capacity(mut self, queue_capacity: usize) -> Self {
        self.queue_capacity = queue_capacity.max(1);
        self
    }

    /// Sets the HTTP request timeout for InfluxDB writes.
    pub fn with_http_timeout(mut self, timeout: Duration) -> Self {
        self.http_timeout = timeout;
        self
    }

    /// Builds the percent-encoded InfluxDB v2 write endpoint URL.
    pub fn write_url(&self) -> Result<reqwest::Url, String> {
        let base = format!("{}/api/v2/write", self.url);
        reqwest::Url::parse_with_params(
            &base,
            &[
                ("org", self.org.as_str()),
                ("bucket", self.bucket.as_str()),
                ("precision", "ns"),
            ],
        )
        .map_err(|err| format!("Invalid InfluxDB URL '{base}': {err}"))
    }
}

/// In-memory buffer of InfluxDB points for testing, inspection, or custom draining.
#[derive(Clone, Default, Debug)]
pub struct InfluxBuffer {
    points: Arc<Mutex<Vec<InfluxPoint>>>,
}

impl InfluxBuffer {
    pub fn new() -> Self {
        Self {
            points: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub async fn push(&self, point: InfluxPoint) {
        let mut guard = self.points.lock().await;
        guard.push(point);
    }

    pub async fn push_batch(&self, points: &[InfluxPoint]) {
        let mut guard = self.points.lock().await;
        guard.extend_from_slice(points);
    }

    pub async fn get_points(&self) -> Vec<InfluxPoint> {
        let guard = self.points.lock().await;
        guard.clone()
    }

    pub async fn get_lines(&self) -> Vec<String> {
        let guard = self.points.lock().await;
        guard
            .iter()
            .filter_map(|p| p.try_to_line_protocol().ok())
            .collect()
    }

    pub async fn clear(&self) {
        let mut guard = self.points.lock().await;
        guard.clear();
    }
}

enum BatchCommand {
    Point(InfluxPoint),
    Batch(Vec<InfluxPoint>),
    Flush(oneshot::Sender<Result<(), String>>),
    Shutdown(oneshot::Sender<Result<(), String>>),
}

/// Asynchronous, bounded, batching client for sending telemetry points to InfluxDB.
///
/// Implements [`ExecutionObserver`] so it can be attached directly to a [`crate::Graph`]
/// or [`crate::ExecutionOptions`].
#[derive(Clone)]
pub struct InfluxClient {
    config: InfluxConfig,
    http: reqwest::Client,
    buffer: Option<InfluxBuffer>,
    send_http: bool,
    sender: mpsc::Sender<BatchCommand>,
    pending_rx: Arc<std::sync::Mutex<Option<mpsc::Receiver<BatchCommand>>>>,
    dropped_points: Arc<AtomicU64>,
}

impl fmt::Debug for InfluxClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InfluxClient")
            .field("config", &self.config)
            .field("send_http", &self.send_http)
            .field("has_buffer", &self.buffer.is_some())
            .field("dropped_points", &self.dropped_points())
            .finish()
    }
}

impl InfluxClient {
    /// Creates a new `InfluxClient` connected to the provided configuration.
    pub fn new(config: InfluxConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(config.http_timeout)
            .build()
            .unwrap_or_default();
        let (sender, rx) = mpsc::channel(config.queue_capacity.max(1));

        Self {
            config,
            http,
            buffer: None,
            send_http: true,
            sender,
            pending_rx: Arc::new(std::sync::Mutex::new(Some(rx))),
            dropped_points: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Creates an in-memory `InfluxClient` that batches points into `buffer` without making HTTP calls.
    pub fn in_memory(buffer: InfluxBuffer) -> Self {
        Self::new(InfluxConfig::new("http://in-memory", "local", "local"))
            .with_buffer(buffer)
            .without_http()
    }

    /// Attaches an in-memory buffer to mirror all flushed points written by this client.
    pub fn with_buffer(mut self, buffer: InfluxBuffer) -> Self {
        self.buffer = Some(buffer);
        self
    }

    /// Disables outbound HTTP requests (useful for unit tests and dry runs with an [`InfluxBuffer`]).
    pub fn without_http(mut self) -> Self {
        self.send_http = false;
        self
    }

    /// Returns the cumulative number of points dropped because the bounded queue was full.
    pub fn dropped_points(&self) -> u64 {
        self.dropped_points.load(Ordering::Relaxed)
    }

    fn ensure_worker_started(&self) {
        let mut guard = self.pending_rx.lock().unwrap_or_else(|e| e.into_inner());
        let Some(rx) = guard.take() else {
            return;
        };

        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let transport = InfluxTransport {
                    config: self.config.clone(),
                    http: self.http.clone(),
                    buffer: self.buffer.clone(),
                    send_http: self.send_http,
                };
                handle.spawn(run_batch_worker(rx, transport));
            }
            Err(_) => {
                // Put receiver back so a subsequent call inside a Tokio runtime can start it
                *guard = Some(rx);
                warn!("InfluxClient background worker deferred: no active Tokio runtime");
            }
        }
    }

    /// Asynchronously writes a batch of metric points directly to InfluxDB (and/or buffer).
    pub async fn write_batch(&self, points: &[InfluxPoint]) -> Result<(), String> {
        let transport = InfluxTransport {
            config: self.config.clone(),
            http: self.http.clone(),
            buffer: self.buffer.clone(),
            send_http: self.send_http,
        };
        transport.write_batch(points).await
    }

    /// Enqueues a single point onto the bounded background batching worker without blocking.
    pub fn emit_background(&self, point: InfluxPoint) {
        self.ensure_worker_started();
        if self.sender.try_send(BatchCommand::Point(point)).is_err() {
            let dropped = self.dropped_points.fetch_add(1, Ordering::Relaxed) + 1;
            warn!(
                dropped_points = dropped,
                "InfluxDB telemetry queue full or closed; dropping point"
            );
        }
    }

    /// Enqueues a batch of points onto the bounded background batching worker without blocking.
    pub fn emit_batch_background(&self, points: Vec<InfluxPoint>) {
        if points.is_empty() {
            return;
        }
        self.ensure_worker_started();
        let count = points.len() as u64;
        if self.sender.try_send(BatchCommand::Batch(points)).is_err() {
            let dropped = self.dropped_points.fetch_add(count, Ordering::Relaxed) + count;
            warn!(
                dropped_points = dropped,
                "InfluxDB telemetry queue full or closed; dropping batch"
            );
        }
    }

    /// Flushes all currently queued points and awaits completion of the write.
    pub async fn flush(&self) -> Result<(), String> {
        self.ensure_worker_started();
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sender
            .send(BatchCommand::Flush(ack_tx))
            .await
            .map_err(|_| "InfluxDB batch worker is closed".to_string())?;
        ack_rx
            .await
            .map_err(|_| "InfluxDB batch worker terminated before flush completed".to_string())?
    }

    /// Flushes all queued points and cleanly stops the background batching worker.
    pub async fn shutdown(&self) -> Result<(), String> {
        self.ensure_worker_started();
        let (ack_tx, ack_rx) = oneshot::channel();
        self.sender
            .send(BatchCommand::Shutdown(ack_tx))
            .await
            .map_err(|_| "InfluxDB batch worker is already closed".to_string())?;
        ack_rx
            .await
            .map_err(|_| "InfluxDB batch worker terminated before shutdown completed".to_string())?
    }
}

impl ExecutionObserver for InfluxClient {
    fn on_event(&self, event: &ExecutionEvent) {
        match event {
            ExecutionEvent::NodeCompleted {
                workflow_id,
                node_id,
                status,
            } => {
                let point = match status {
                    NodeStatus::Succeeded {
                        attempts,
                        duration_ms,
                    } => InfluxPoint::new("dag_node")
                        .tag("workflow_id", workflow_id)
                        .tag("node_id", node_id.as_str())
                        .tag("status", "succeeded")
                        .field_int("duration_ms", i64::try_from(*duration_ms).unwrap_or(i64::MAX))
                        .field_int("attempts", i64::from(*attempts)),
                    NodeStatus::Failed {
                        error,
                        attempts,
                        duration_ms,
                    } => InfluxPoint::new("dag_node")
                        .tag("workflow_id", workflow_id)
                        .tag("node_id", node_id.as_str())
                        .tag("status", "failed")
                        .field_int("duration_ms", i64::try_from(*duration_ms).unwrap_or(i64::MAX))
                        .field_int("attempts", i64::from(*attempts))
                        .field_str("error", error),
                    NodeStatus::Skipped { reason } => InfluxPoint::new("dag_node")
                        .tag("workflow_id", workflow_id)
                        .tag("node_id", node_id.as_str())
                        .tag("status", "skipped")
                        .field_int("duration_ms", 0)
                        .field_int("attempts", 0)
                        .field_str("skip_reason", reason),
                    NodeStatus::Cancelled {
                        attempts,
                        duration_ms,
                    } => InfluxPoint::new("dag_node")
                        .tag("workflow_id", workflow_id)
                        .tag("node_id", node_id.as_str())
                        .tag("status", "cancelled")
                        .field_int("duration_ms", i64::try_from(*duration_ms).unwrap_or(i64::MAX))
                        .field_int("attempts", i64::from(*attempts)),
                };
                self.emit_background(point);
            }
            ExecutionEvent::WorkflowCompleted {
                workflow_id,
                outcome,
                total_nodes,
                duration_ms,
                succeeded_nodes,
                failed_nodes,
                skipped_nodes,
                cancelled_nodes,
            } => {
                let point = InfluxPoint::new("dag_workflow")
                    .tag("workflow_id", workflow_id)
                    .tag("status", outcome.as_str())
                    .field_int("duration_ms", i64::try_from(*duration_ms).unwrap_or(i64::MAX))
                    .field_int("total_nodes", i64::try_from(*total_nodes).unwrap_or(i64::MAX))
                    .field_int(
                        "succeeded_nodes",
                        i64::try_from(*succeeded_nodes).unwrap_or(i64::MAX),
                    )
                    .field_int(
                        "failed_nodes",
                        i64::try_from(*failed_nodes).unwrap_or(i64::MAX),
                    )
                    .field_int(
                        "skipped_nodes",
                        i64::try_from(*skipped_nodes).unwrap_or(i64::MAX),
                    )
                    .field_int(
                        "cancelled_nodes",
                        i64::try_from(*cancelled_nodes).unwrap_or(i64::MAX),
                    );
                self.emit_background(point);
            }
            ExecutionEvent::WorkflowStarted { .. }
            | ExecutionEvent::NodeStarted { .. }
            | ExecutionEvent::NodeLog { .. }
            | ExecutionEvent::NodeRetryScheduled { .. } => {}
        }
    }
}

struct InfluxTransport {
    config: InfluxConfig,
    http: reqwest::Client,
    buffer: Option<InfluxBuffer>,
    send_http: bool,
}

impl InfluxTransport {
    async fn write_batch(&self, points: &[InfluxPoint]) -> Result<(), String> {
        if points.is_empty() {
            return Ok(());
        }

        let mut valid_points = Vec::with_capacity(points.len());
        let mut lines = Vec::with_capacity(points.len());

        for point in points {
            match point.try_to_line_protocol() {
                Ok(line) => {
                    valid_points.push(point.clone());
                    lines.push(line);
                }
                Err(err) => {
                    warn!(error = %err, "Skipping invalid InfluxPoint");
                }
            }
        }

        if lines.is_empty() {
            return Ok(());
        }

        if let Some(ref buf) = self.buffer {
            buf.push_batch(&valid_points).await;
        }

        if !self.send_http {
            return Ok(());
        }

        let body = lines.join("\n");
        let write_url = self.config.write_url()?;

        let mut req = self
            .http
            .post(write_url)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(body);

        if let Some(ref token) = self.config.token {
            req = req.header(AUTHORIZATION, format!("Token {token}"));
        }

        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                debug!(points_count = lines.len(), "Wrote points to InfluxDB");
                Ok(())
            }
            Ok(resp) => {
                let status = resp.status();
                let err_text = resp.text().await.unwrap_or_default();
                warn!(status = %status, err = %err_text, "InfluxDB write returned error response");
                Err(format!("InfluxDB HTTP {status}: {err_text}"))
            }
            Err(err) => {
                warn!(error = %err, "Failed to connect to InfluxDB");
                Err(err.to_string())
            }
        }
    }
}

async fn run_batch_worker(mut rx: mpsc::Receiver<BatchCommand>, transport: InfluxTransport) {
    let batch_size = transport.config.batch_size.max(1);
    let mut pending: Vec<InfluxPoint> = Vec::with_capacity(batch_size);
    let mut ticker = interval(transport.config.flush_interval.max(Duration::from_millis(1)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate initial tick
    ticker.tick().await;

    loop {
        tokio::select! {
            cmd = rx.recv() => {
                match cmd {
                    Some(BatchCommand::Point(point)) => {
                        pending.push(point);
                        if pending.len() >= batch_size {
                            let batch = std::mem::take(&mut pending);
                            if let Err(err) = transport.write_batch(&batch).await {
                                debug!(error = %err, "Background InfluxDB batch write failed");
                            }
                        }
                    }
                    Some(BatchCommand::Batch(points)) => {
                        pending.extend(points);
                        while pending.len() >= batch_size {
                            let batch: Vec<_> = pending.drain(..batch_size).collect();
                            if let Err(err) = transport.write_batch(&batch).await {
                                debug!(error = %err, "Background InfluxDB batch write failed");
                            }
                        }
                    }
                    Some(BatchCommand::Flush(ack)) => {
                        let batch = std::mem::take(&mut pending);
                        let res = transport.write_batch(&batch).await;
                        let _ = ack.send(res);
                    }
                    Some(BatchCommand::Shutdown(ack)) => {
                        // Drain any already-queued points before exiting
                        while let Ok(extra) = rx.try_recv() {
                            match extra {
                                BatchCommand::Point(p) => pending.push(p),
                                BatchCommand::Batch(ps) => pending.extend(ps),
                                BatchCommand::Flush(inner_ack) | BatchCommand::Shutdown(inner_ack) => {
                                    let _ = inner_ack.send(Ok(()));
                                }
                            }
                        }
                        let batch = std::mem::take(&mut pending);
                        let res = transport.write_batch(&batch).await;
                        let _ = ack.send(res);
                        break;
                    }
                    None => {
                        if !pending.is_empty() {
                            let batch = std::mem::take(&mut pending);
                            if let Err(err) = transport.write_batch(&batch).await {
                                debug!(error = %err, "Final InfluxDB flush failed");
                            }
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !pending.is_empty() {
                    let batch = std::mem::take(&mut pending);
                    if let Err(err) = transport.write_batch(&batch).await {
                        debug!(error = %err, "Periodic InfluxDB flush failed");
                    }
                }
            }
        }
    }
}
