use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// Minimal, zero-dependency structured `tracing::Subscriber` writing to `stderr`
/// so all `agrafal-engine` and `agrafal-server` events are captured cleanly.
struct StderrSubscriber {
    max_level: Level,
    next_span_id: AtomicU64,
}

impl StderrSubscriber {
    fn new(level_str: &str) -> Self {
        let max_level = match level_str.trim().to_ascii_lowercase().as_str() {
            "error" => Level::ERROR,
            "warn" => Level::WARN,
            "debug" => Level::DEBUG,
            "trace" => Level::TRACE,
            _ => Level::INFO,
        };
        Self {
            max_level,
            next_span_id: AtomicU64::new(1),
        }
    }
}

struct FieldFormatter {
    message: Option<String>,
    fields: Vec<String>,
}

impl FieldFormatter {
    fn new() -> Self {
        Self {
            message: None,
            fields: Vec::new(),
        }
    }
}

impl Visit for FieldFormatter {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = Some(format!("{value:?}"));
        } else {
            self.fields.push(format!("{}={value:?}", field.name()));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.fields.push(format!("{}={value}", field.name()));
        }
    }
}

impl Subscriber for StderrSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= self.max_level
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(self.next_span_id.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if !self.enabled(event.metadata()) {
            return;
        }

        let mut visitor = FieldFormatter::new();
        event.record(&mut visitor);

        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);

        let msg = visitor.message.unwrap_or_default();
        let fields = if visitor.fields.is_empty() {
            String::new()
        } else {
            format!(" {}", visitor.fields.join(" "))
        };

        eprintln!(
            "{ts_ms} [{:>5}] {}: {msg}{fields}",
            event.metadata().level(),
            event.metadata().target(),
        );
    }

    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

/// Initializes the global `tracing` subscriber once.
pub fn init_tracing(level: &str) {
    let subscriber = StderrSubscriber::new(level);
    let _ = tracing::subscriber::set_global_default(subscriber);
}
