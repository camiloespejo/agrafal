use std::env;
use std::num::NonZeroUsize;
use std::time::Duration;

/// Runtime configuration for `agrafal-server`, loaded from environment variables with safe defaults.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub cors_origins: Vec<String>,
    pub max_payload_bytes: usize,
    pub default_timeout: Duration,
    pub max_concurrency: Option<NonZeroUsize>,
    pub max_concurrent_runs: NonZeroUsize,
    pub shutdown_grace_period: Duration,
    pub database_url: Option<String>,
    pub db_max_connections: u32,
    pub api_key: Option<String>,
    pub log_level: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8081,
            cors_origins: vec![
                "http://localhost:3000".to_string(),
                "http://localhost:5173".to_string(),
                "http://127.0.0.1:3000".to_string(),
                "http://127.0.0.1:5173".to_string(),
            ],
            max_payload_bytes: 1024 * 1024, // 1 MiB
            default_timeout: Duration::from_secs(30),
            max_concurrency: NonZeroUsize::new(16),
            max_concurrent_runs: NonZeroUsize::new(8).expect("8 is non-zero"),
            shutdown_grace_period: Duration::from_secs(10),
            database_url: None,
            db_max_connections: 10,
            api_key: None,
            log_level: "info".to_string(),
        }
    }
}

impl ServerConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();

        if let Ok(host) = env::var("AGRAFAL_HOST")
            && !host.trim().is_empty()
        {
            cfg.host = host;
        }
        if let Ok(port) = env::var("AGRAFAL_PORT")
            && let Ok(parsed) = port.parse::<u16>()
        {
            cfg.port = parsed;
        }
        if let Ok(origins) = env::var("AGRAFAL_CORS_ORIGINS") {
            let parsed: Vec<String> = origins
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            if !parsed.is_empty() {
                cfg.cors_origins = parsed;
            }
        }
        if let Ok(limit) = env::var("AGRAFAL_MAX_PAYLOAD_BYTES")
            && let Ok(parsed) = limit.parse::<usize>()
            && parsed > 0
        {
            cfg.max_payload_bytes = parsed;
        }
        if let Ok(secs) = env::var("AGRAFAL_DEFAULT_TIMEOUT_SECS")
            && let Ok(parsed) = secs.parse::<u64>()
            && parsed > 0
        {
            cfg.default_timeout = Duration::from_secs(parsed);
        }
        if let Ok(conc) = env::var("AGRAFAL_MAX_CONCURRENCY")
            && let Ok(parsed) = conc.parse::<usize>()
        {
            cfg.max_concurrency = NonZeroUsize::new(parsed);
        }
        if let Ok(runs) = env::var("AGRAFAL_MAX_CONCURRENT_RUNS")
            && let Ok(parsed) = runs.parse::<usize>()
            && let Some(nz) = NonZeroUsize::new(parsed)
        {
            cfg.max_concurrent_runs = nz;
        }
        if let Ok(grace) = env::var("AGRAFAL_SHUTDOWN_GRACE_SECS")
            && let Ok(parsed) = grace.parse::<u64>()
        {
            cfg.shutdown_grace_period = Duration::from_secs(parsed);
        }
        if let Ok(db_url) = env::var("DATABASE_URL")
            && !db_url.trim().is_empty()
        {
            cfg.database_url = Some(db_url);
        }
        if let Ok(conns) = env::var("AGRAFAL_DB_MAX_CONNECTIONS")
            && let Ok(parsed) = conns.parse::<u32>()
            && parsed > 0
        {
            cfg.db_max_connections = parsed;
        }
        if let Ok(key) = env::var("AGRAFAL_API_KEY")
            && !key.trim().is_empty()
        {
            cfg.api_key = Some(key);
        }
        if let Ok(level) = env::var("RUST_LOG")
            && !level.trim().is_empty()
        {
            cfg.log_level = level;
        }

        cfg
    }
}
