use std::env;
use std::path::{Path, PathBuf};

use config::{Config as ConfigSource, Environment, File};
use serde::Deserialize;

/// Error raised while loading configuration. A missing file (when none was
/// explicitly requested) and unset variables both fall back to documented
/// defaults and are *not* errors; a malformed file, an unparsable value, or a
/// missing database URL is, so a misconfigured deployment refuses to start
/// instead of silently running on defaults.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("failed to load configuration: {0}")]
    Source(#[from] config::ConfigError),

    #[error(
        "a database URL is required: set `postgres.url` or the DATABASE_URL env var \
         (e.g. postgres://user:pass@host:5432/lineage)"
    )]
    MissingDatabaseUrl,

    #[error(
        "invalid ui.base_path {0:?}: only letters, digits, and `-._~/` are allowed \
         (e.g. /lineage)"
    )]
    InvalidBasePath(String),

    #[error("host must not be empty: set `host` or HEADWATERS__HOST (e.g. 0.0.0.0)")]
    EmptyHost,

    #[error(
        "invalid {field}: must be greater than 0 (got {value}) — a zero interval, \
         buffer/channel size, or pool size would panic a worker or wedge the \
         connection pool at startup"
    )]
    NonPositive { field: &'static str, value: u64 },

    #[error(
        "auth.mode = \"olai-auth\" needs `auth.olai.{0}`{hint}",
        hint = auth_hint(.0)
    )]
    MissingAuthSetting(&'static str),

    #[error("invalid auth.olai.{field}: {reason}")]
    InvalidAuthSetting { field: &'static str, reason: String },

    #[error(
        "auth.mode = \"olai-auth\" needs a headwaters built with the `olai-auth` cargo feature"
    )]
    AuthNotCompiled,
}

/// Where a missing [`OlaiAuthConfig`] setting can also come from.
fn auth_hint(field: &str) -> &'static str {
    match field {
        "issuer" => " (or the NEON_AUTH_BASE_URL env var)",
        "jwks_url" => " (or the NEON_AUTH_JWKS_URL env var)",
        "audiences" => {
            " (at least one, e.g. HEADWATERS__AUTH__OLAI__AUDIENCES=https://lineage.example.com)"
        }
        "database_url" => " (or `postgres.url` / DATABASE_URL)",
        _ => "",
    }
}

fn default_pool_size() -> u32 {
    10
}

fn default_projection_interval_ms() -> u64 {
    500
}

/// How the projection that folds `events` into the read tables is hosted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionMode {
    /// A background task polls the log every `projection_interval_ms`. Right
    /// for the standalone server and other long-lived processes.
    #[default]
    Background,
    /// No background task. Events are folded only when the host asks: after
    /// ingest (`embed::Service::settle`) or through the trigger route (see
    /// `projection_trigger_secret`). For runtimes that don't keep background
    /// work alive between requests, such as Neon Functions (ADR 0016).
    OnDemand,
}

/// Postgres connection + projection settings.
///
/// The DSN is read from `postgres.url` or, preferentially, the `DATABASE_URL`
/// environment variable (so the credential never needs to live in the
/// checked-in config file). [`PostgresConfig::resolve_url`] enforces that one of
/// them is present.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct PostgresConfig {
    /// Connection DSN. Falls back to `DATABASE_URL` (overlaid at load time).
    pub url: Option<String>,
    /// Connection pool size.
    pub pool_size: u32,
    /// How often the projection worker polls the event log for new rows.
    pub projection_interval_ms: u64,
    /// Whether projection runs as a background loop or on demand.
    pub projection_mode: ProjectionMode,
    /// Shared secret for `POST /internal/projection/run`, which folds the log
    /// on request (e.g. from an external cron). The route is mounted only when
    /// this is set and not empty, and callers must send
    /// `Authorization: Bearer <secret>`.
    pub projection_trigger_secret: Option<String>,
    /// Optional separate DSN for the startup schema check. That check holds a
    /// session-level advisory lock, which a transaction-mode pooler (PgBouncer)
    /// can't keep pinned to one backend; point this at a direct connection when
    /// [`url`](Self::url) goes through such a pooler. Defaults to `url`.
    pub schema_check_url: Option<String>,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            url: None,
            pool_size: default_pool_size(),
            projection_interval_ms: default_projection_interval_ms(),
            projection_mode: ProjectionMode::default(),
            projection_trigger_secret: None,
            schema_check_url: None,
        }
    }
}

impl PostgresConfig {
    /// The resolved DSN, or [`ConfigError::MissingDatabaseUrl`] when neither
    /// `postgres.url` nor `DATABASE_URL` is set.
    pub fn resolve_url(&self) -> Result<&str, ConfigError> {
        self.url
            .as_deref()
            .filter(|u| !u.is_empty())
            .ok_or(ConfigError::MissingDatabaseUrl)
    }
}

/// Tuning for the asynchronous buffered writer that sits between HTTP
/// ingestion and the event log.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default)]
pub struct WriterConfig {
    /// Flush once this many events are buffered.
    pub buffer_size: usize,
    /// Flush at least this often, even below `buffer_size`.
    pub flush_interval_ms: u64,
    /// Bounded ingestion channel depth; `enqueue` applies backpressure once
    /// full.
    pub channel_capacity: usize,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            buffer_size: 100,
            flush_interval_ms: 500,
            channel_capacity: 1000,
        }
    }
}

fn default_port() -> u16 {
    8091
}

fn default_host() -> String {
    "0.0.0.0".to_string()
}

fn default_serve_ui() -> bool {
    true
}

/// Web UI serving settings.
///
/// By default the bundled single-page app is served from the service root (`/`).
/// Set [`base_path`](UiConfig::base_path) to serve it (and every API route) under
/// a sub-path instead — the "static prefix" pattern used when Headwaters sits
/// behind a gateway at e.g. `https://platform.example.com/lineage/`. The value is
/// normalized at load time (see [`Config::normalize`]): leading slash enforced,
/// trailing slash stripped, so `lineage`, `/lineage`, and `/lineage/` all become
/// `/lineage`; empty means "serve at root", unchanged from the default.
///
/// The bundled UI is one consumer of the read API; Headwaters also ships its core
/// UI components so others can build their own front-ends against the same API.
/// Set [`serve`](UiConfig::serve) to `false` to run the service API-only — the SPA
/// routes are not mounted and the bundle on disk is ignored — for deployments that
/// embed a custom UI (or none) and want only the ingest + read surface.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct UiConfig {
    /// URL prefix the UI and all API routes are served under. Empty = root.
    pub base_path: String,
    /// Whether to serve the bundled single-page app. `true` (default) mounts the
    /// SPA routes; `false` runs API-only (ingest + read), even if a bundle is on
    /// disk. The CLI `--no-ui` flag and `HEADWATERS__UI__SERVE=false` both set
    /// this.
    pub serve: bool,
}

impl Default for UiConfig {
    fn default() -> Self {
        Self {
            base_path: String::new(),
            serve: default_serve_ui(),
        }
    }
}

/// How callers of the ingest and read APIs are authenticated.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthMode {
    /// No authentication: every caller is accepted. The default, for
    /// standalone deployments behind their own gateway.
    #[default]
    Anonymous,
    /// Callers present `Authorization: Bearer` with a JWT from the configured
    /// issuer (Neon Auth) or an `olai-auth` `olk_` API key; see
    /// [`OlaiAuthConfig`]. Needs the `olai-auth` cargo feature.
    OlaiAuth,
}

/// Caller authentication for the ingest (`/api/v1/lineage`, `/batch`) and read
/// (REST + ConnectRPC) APIs. `/health`, `/version`, the projection trigger
/// (which has its own secret) and the bundled UI's static files stay public.
///
/// ```toml
/// [auth]
/// mode = "olai-auth"
/// [auth.olai]
/// audiences = ["https://lineage.example.com"]
/// ```
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    /// `anonymous` (default) or `olai-auth`.
    pub mode: AuthMode,
    /// The `olai-auth` settings; read only in that mode.
    pub olai: OlaiAuthConfig,
}

fn default_true() -> bool {
    true
}

fn default_authz_schema() -> String {
    "authz".into()
}

fn default_users_schema() -> String {
    "neon_auth".into()
}

/// The settings of [`AuthMode::OlaiAuth`], after mangrove's server.
///
/// A JWT must be EdDSA-signed by a key of [`jwks_url`](Self::jwks_url), carry
/// exactly [`issuer`](Self::issuer) as `iss` and one of
/// [`audiences`](Self::audiences) in `aud`, and be unexpired; its user must exist
/// in `neon_auth."user"` and not be banned. An `olk_` API key must be live in
/// `authz.api_keys`. On Neon the issuer and the JWKS URL come from the
/// `NEON_AUTH_BASE_URL` and `NEON_AUTH_JWKS_URL` env vars, so only the audience
/// needs configuring.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct OlaiAuthConfig {
    /// The exact `iss` of accepted tokens, e.g. the Neon Auth URL
    /// (`…/neondb/auth`). Falls back to `NEON_AUTH_BASE_URL`.
    pub issuer: Option<String>,
    /// Where the issuer publishes its signing keys. Falls back to
    /// `NEON_AUTH_JWKS_URL`.
    pub jwks_url: Option<String>,
    /// Accepted `aud` values; at least one is required. From the environment as
    /// a comma-separated list (`HEADWATERS__AUTH__OLAI__AUDIENCES=a,b`).
    pub audiences: Vec<String>,
    /// Also accept Neon Auth session tokens, whose `iss` and `aud` are both the
    /// origin of [`issuer`](Self::issuer). Off by default: OAuth access tokens
    /// minted for one of [`audiences`](Self::audiences) are the narrower grant.
    pub accept_session_tokens: bool,
    /// Accept `olk_` API keys of service accounts (default `true`).
    #[serde(default = "default_true")]
    pub api_keys: bool,
    /// Schema of the `api_keys` and `service_accounts` tables (default `authz`).
    #[serde(default = "default_authz_schema")]
    pub authz_schema: String,
    /// Schema of Neon Auth's `user` table (default `neon_auth`).
    #[serde(default = "default_users_schema")]
    pub users_schema: String,
    /// The database holding those tables. Defaults to the lineage database
    /// (`postgres.url` / `DATABASE_URL`).
    pub database_url: Option<String>,
    /// This server's OAuth resource identifier. When set,
    /// `/.well-known/oauth-protected-resource` (RFC 9728) is served, unauthenticated.
    pub resource: Option<String>,
    /// The metadata document's URL, sent as `resource_metadata` in the
    /// `WWW-Authenticate` challenge of a rejected request.
    pub resource_metadata_url: Option<String>,
}

impl Default for OlaiAuthConfig {
    fn default() -> Self {
        Self {
            issuer: None,
            jwks_url: None,
            audiences: Vec::new(),
            accept_session_tokens: false,
            api_keys: default_true(),
            authz_schema: default_authz_schema(),
            users_schema: default_users_schema(),
            database_url: None,
            resource: None,
            resource_metadata_url: None,
        }
    }
}

/// [`OlaiAuthConfig`] with every required setting present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedOlaiAuth {
    pub issuer: String,
    pub jwks_url: String,
    pub audiences: Vec<String>,
    pub accept_session_tokens: bool,
    pub api_keys: bool,
    pub authz_schema: String,
    pub users_schema: String,
    pub database_url: String,
    pub resource: Option<String>,
    pub resource_metadata_url: Option<String>,
}

/// Environment variables Neon sets on a branch with Neon Auth enabled.
pub const NEON_AUTH_BASE_URL_ENV: &str = "NEON_AUTH_BASE_URL";
pub const NEON_AUTH_JWKS_URL_ENV: &str = "NEON_AUTH_JWKS_URL";

impl OlaiAuthConfig {
    /// The settings with defaults applied: the database URL falls back to the
    /// lineage database's. Errors name the first missing setting.
    pub fn resolve(&self, postgres: &PostgresConfig) -> Result<ResolvedOlaiAuth, ConfigError> {
        let present = |v: &Option<String>| v.as_deref().filter(|v| !v.is_empty()).map(String::from);
        let issuer = present(&self.issuer).ok_or(ConfigError::MissingAuthSetting("issuer"))?;
        let jwks_url =
            present(&self.jwks_url).ok_or(ConfigError::MissingAuthSetting("jwks_url"))?;
        let audiences: Vec<String> = self
            .audiences
            .iter()
            .map(|a| a.trim())
            .filter(|a| !a.is_empty())
            .map(String::from)
            .collect();
        if audiences.is_empty() {
            return Err(ConfigError::MissingAuthSetting("audiences"));
        }
        let database_url = present(&self.database_url)
            .or_else(|| postgres.resolve_url().ok().map(String::from))
            .ok_or(ConfigError::MissingAuthSetting("database_url"))?;
        Ok(ResolvedOlaiAuth {
            issuer,
            jwks_url,
            audiences,
            accept_session_tokens: self.accept_session_tokens,
            api_keys: self.api_keys,
            authz_schema: self.authz_schema.clone(),
            users_schema: self.users_schema.clone(),
            database_url,
            resource: present(&self.resource),
            resource_metadata_url: present(&self.resource_metadata_url),
        })
    }
}

/// Top-level service configuration: defaults, overlaid by an optional config
/// file, overlaid by `HEADWATERS__*` environment variables.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Host/interface the HTTP + ConnectRPC server binds. Default `0.0.0.0`
    /// (all interfaces); set e.g. `127.0.0.1` to bind loopback only.
    pub host: String,
    /// TCP port the HTTP + ConnectRPC server listens on.
    pub port: u16,
    /// Postgres connection + projection settings.
    pub postgres: PostgresConfig,
    /// Buffered-writer tuning for the ingest path.
    pub writer: WriterConfig,
    /// Web UI serving settings (e.g. a static URL prefix).
    pub ui: UiConfig,
    /// Caller authentication for the ingest and read APIs. Off by default.
    pub auth: AuthConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: default_host(),
            port: default_port(),
            postgres: PostgresConfig::default(),
            writer: WriterConfig::default(),
            ui: UiConfig::default(),
            auth: AuthConfig::default(),
        }
    }
}

/// Environment variable holding the path to the config file. Also accepted as
/// the binary's first positional argument (see `main`).
pub const CONFIG_PATH_ENV: &str = "HEADWATERS_CONFIG";

/// Prefix and separator for environment overrides of structured config keys,
/// e.g. `HEADWATERS__PORT=9000` or `HEADWATERS__WRITER__BUFFER_SIZE=200`.
const ENV_PREFIX: &str = "HEADWATERS";
const ENV_SEPARATOR: &str = "__";

impl Config {
    /// Load configuration by layering, lowest precedence first:
    ///
    /// 1. struct defaults,
    /// 2. the config file (TOML/YAML/… — `path` if given, otherwise the
    ///    `HEADWATERS_CONFIG` path if set; a missing file is only an error when
    ///    the path was explicitly requested),
    /// 3. `HEADWATERS__*` environment overrides (e.g. `HEADWATERS__PORT=9000`).
    ///
    /// The Postgres DSN is then overlaid from `DATABASE_URL` if set, so the
    /// credential never needs to live in the checked-in file.
    pub fn load(path: Option<impl AsRef<Path>>) -> Result<Self, ConfigError> {
        let path = path
            .map(|p| p.as_ref().to_path_buf())
            .or_else(|| env::var_os(CONFIG_PATH_ENV).map(PathBuf::from));

        let mut builder = ConfigSource::builder();
        if let Some(path) = path {
            // Explicitly requested -> the file must exist and parse.
            builder = builder.add_source(File::from(path).required(true));
        }
        builder = builder.add_source(env_source());

        let mut cfg: Config = builder.build()?.try_deserialize()?;
        cfg.overlay_env(|name| env::var(name).ok());
        cfg.normalize();
        cfg.validate()?;
        Ok(cfg)
    }

    /// Fill settings left unset from their conventional env vars, deferring to
    /// explicit config: the DSN from `DATABASE_URL`, and the olai-auth issuer
    /// and JWKS URL from the `NEON_AUTH_*` vars Neon sets.
    fn overlay_env(&mut self, var: impl Fn(&str) -> Option<String>) {
        let fill = |slot: &mut Option<String>, name: &str| {
            if slot.is_none() {
                *slot = var(name);
            }
        };
        fill(&mut self.postgres.url, "DATABASE_URL");
        fill(&mut self.auth.olai.issuer, NEON_AUTH_BASE_URL_ENV);
        fill(&mut self.auth.olai.jwks_url, NEON_AUTH_JWKS_URL_ENV);
    }

    /// Canonicalize values that accept loose input. Currently just the UI base
    /// path: trim surrounding whitespace, drop any trailing slashes, and ensure a
    /// single leading slash, so `lineage`, `/lineage`, and `/lineage/` all become
    /// `/lineage` and the empty string (serve at root) stays empty.
    fn normalize(&mut self) {
        self.ui.base_path = normalize_base_path(&self.ui.base_path);
    }

    /// The `host:port` the server binds. Used by `headwaters::run`.
    pub fn bind_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// The URL a local health probe should GET (see the `healthcheck`
    /// subcommand). The wildcard bind hosts `0.0.0.0` / `::` are not connectable
    /// targets, so they map to the corresponding loopback address; any other
    /// host is used verbatim. A literal IPv6 host is wrapped in brackets so the
    /// authority parses (`http://[2001:db8::1]:8091/...`, per RFC 3986). The UI
    /// base path is deliberately *not* applied: `/health` is mounted at the bind
    /// root regardless of `ui.base_path` (see `http::operational_router`), so the
    /// probe stays independent of gateway routing.
    pub fn health_url(&self) -> String {
        let host = match self.host.as_str() {
            "0.0.0.0" => "127.0.0.1".to_string(),
            "::" | "[::]" => "[::1]".to_string(),
            // A literal IPv6 address (contains `:`, not already bracketed) must be
            // bracketed in a URL authority or the host/port split is ambiguous.
            h if h.contains(':') && !h.starts_with('[') => format!("[{h}]"),
            h => h.to_string(),
        };
        format!("http://{host}:{}/health", self.port)
    }

    /// Validate cross-cutting invariants that serde can't express on its own.
    pub fn validate(&self) -> Result<(), ConfigError> {
        // A DSN must be resolvable so a misconfigured deployment fails at
        // startup rather than on the first write.
        self.postgres.resolve_url()?;

        // An empty host would produce a `:port` bind addr that fails to parse.
        if self.host.trim().is_empty() {
            return Err(ConfigError::EmptyHost);
        }

        // Zero-valued timers/sizes are caught here so a misconfig fails fast at
        // load rather than panicking a background task later:
        // `tokio::time::interval(Duration::ZERO)` and `mpsc::channel(0)` both
        // panic, a 0-connection pool can never hand out a connection (every
        // query hangs/times out), and a 0 buffer_size would flush a one-event
        // batch on every event.
        let positive = |field: &'static str, value: u64| -> Result<(), ConfigError> {
            if value == 0 {
                Err(ConfigError::NonPositive { field, value })
            } else {
                Ok(())
            }
        };
        positive("writer.flush_interval_ms", self.writer.flush_interval_ms)?;
        positive("writer.buffer_size", self.writer.buffer_size as u64)?;
        positive(
            "writer.channel_capacity",
            self.writer.channel_capacity as u64,
        )?;
        positive(
            "postgres.projection_interval_ms",
            self.postgres.projection_interval_ms,
        )?;
        positive("postgres.pool_size", self.postgres.pool_size as u64)?;
        // The base path is interpolated verbatim into the served index.html (a
        // `<base href>` attribute and a JS string) and used to rewrite request
        // paths, so restrict it to safe URL-path characters. This rejects quotes,
        // angle brackets, whitespace, and control characters at startup — closing
        // an HTML/JS-injection vector and guaranteeing it parses as a URI path.
        let bp = &self.ui.base_path;
        if !bp.is_empty()
            && !bp
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'/'))
        {
            return Err(ConfigError::InvalidBasePath(bp.clone()));
        }
        if self.auth.mode == AuthMode::OlaiAuth {
            if !cfg!(feature = "olai-auth") {
                return Err(ConfigError::AuthNotCompiled);
            }
            self.auth.olai.resolve(&self.postgres)?;
        }
        Ok(())
    }
}

/// The `HEADWATERS__*` environment layer. `auth.olai.audiences` is the one list
/// setting, read comma-separated.
fn env_source() -> Environment {
    Environment::with_prefix(ENV_PREFIX)
        .separator(ENV_SEPARATOR)
        .try_parsing(true)
        .list_separator(",")
        .with_list_parse_key("auth.olai.audiences")
}

/// Canonicalize a UI base path: empty stays empty; otherwise exactly one leading
/// `/` and no trailing `/` (e.g. `lineage/` -> `/lineage`, `/` -> empty).
fn normalize_base_path(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("/{trimmed}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deserialize a TOML body into `Config` the way `load` does (defaults +
    /// file), without touching the process environment.
    fn from_toml(body: &str) -> Result<Config, config::ConfigError> {
        ConfigSource::builder()
            .add_source(File::from_str(body, config::FileFormat::Toml))
            .build()?
            .try_deserialize()
    }

    #[test]
    fn test_defaults() {
        let cfg = Config::default();
        assert_eq!(cfg.host, "0.0.0.0");
        assert_eq!(cfg.port, 8091);
        assert_eq!(cfg.postgres.pool_size, 10);
        assert_eq!(cfg.postgres.projection_interval_ms, 500);
        assert!(cfg.postgres.url.is_none());
    }

    #[test]
    fn test_host_parses_from_file() {
        let cfg = from_toml(r#"host = "127.0.0.1""#).unwrap();
        assert_eq!(cfg.host, "127.0.0.1");
    }

    #[test]
    fn test_validate_rejects_empty_host() {
        let mut c = Config {
            postgres: PostgresConfig {
                url: Some("postgres://u:p@db/lineage".into()),
                ..PostgresConfig::default()
            },
            ..Config::default()
        };
        c.host = "  ".into();
        assert!(matches!(c.validate(), Err(ConfigError::EmptyHost)));
    }

    #[test]
    fn test_bind_addr() {
        let c = Config {
            host: "127.0.0.1".into(),
            port: 9000,
            ..Config::default()
        };
        assert_eq!(c.bind_addr(), "127.0.0.1:9000");
    }

    #[test]
    fn test_health_url_maps_wildcard_to_loopback() {
        // 0.0.0.0 -> 127.0.0.1, :: -> [::1], a real host stays verbatim, and the
        // UI base path is folded in.
        let mut c = Config::default();
        assert_eq!(c.health_url(), "http://127.0.0.1:8091/health");

        c.host = "::".into();
        assert_eq!(c.health_url(), "http://[::1]:8091/health");

        c.host = "myhost".into();
        c.port = 9000;
        assert_eq!(c.health_url(), "http://myhost:9000/health");

        // A configured base path does NOT move the probe: `/health` lives at the
        // bind root regardless, so liveness is independent of gateway routing.
        c.host = "0.0.0.0".into();
        c.port = 8091;
        c.ui.base_path = "/lineage".into();
        assert_eq!(c.health_url(), "http://127.0.0.1:8091/health");

        // A literal (non-wildcard) IPv6 host must be bracketed, and one that is
        // already bracketed is left as-is.
        let mut c = Config {
            host: "2001:db8::1".into(),
            ..Config::default()
        };
        assert_eq!(c.health_url(), "http://[2001:db8::1]:8091/health");
        c.host = "[2001:db8::1]".into();
        assert_eq!(c.health_url(), "http://[2001:db8::1]:8091/health");
    }

    #[test]
    fn test_empty_file_is_all_defaults() {
        let cfg = from_toml("").unwrap();
        assert_eq!(cfg.port, 8091);
        assert_eq!(cfg.writer.buffer_size, 100);
    }

    #[test]
    fn test_partial_file_overrides_only_named_fields() {
        let cfg = from_toml(
            r#"
            port = 9000
            [postgres]
            url = "postgres://u:p@db/lineage"
            pool_size = 25
            "#,
        )
        .unwrap();
        assert_eq!(cfg.port, 9000);
        assert_eq!(
            cfg.postgres.url.as_deref(),
            Some("postgres://u:p@db/lineage")
        );
        assert_eq!(cfg.postgres.pool_size, 25);
        // Untouched fields keep their defaults.
        assert_eq!(cfg.postgres.projection_interval_ms, 500);
        assert_eq!(cfg.writer.flush_interval_ms, 500);
    }

    #[test]
    fn test_validate_rejects_zero_intervals_and_pool_size() {
        let url = "postgres://u:p@db/lineage";
        let base = || {
            let mut c = Config::default();
            c.postgres.url = Some(url.into());
            c
        };
        base().validate().expect("valid defaults pass");

        let mut c = base();
        c.writer.flush_interval_ms = 0;
        assert!(matches!(
            c.validate(),
            Err(ConfigError::NonPositive {
                field: "writer.flush_interval_ms",
                ..
            })
        ));

        let mut c = base();
        c.postgres.projection_interval_ms = 0;
        assert!(matches!(
            c.validate(),
            Err(ConfigError::NonPositive {
                field: "postgres.projection_interval_ms",
                ..
            })
        ));

        let mut c = base();
        c.postgres.pool_size = 0;
        assert!(matches!(
            c.validate(),
            Err(ConfigError::NonPositive {
                field: "postgres.pool_size",
                ..
            })
        ));

        // `mpsc::channel(0)` panics — must be rejected at load too.
        let mut c = base();
        c.writer.channel_capacity = 0;
        assert!(matches!(
            c.validate(),
            Err(ConfigError::NonPositive {
                field: "writer.channel_capacity",
                ..
            })
        ));
    }

    #[test]
    fn test_writer_settings_parse_from_file() {
        let cfg = from_toml(
            r#"
            [writer]
            buffer_size = 250
            "#,
        )
        .unwrap();
        assert_eq!(cfg.writer.buffer_size, 250);
    }

    #[test]
    fn test_projection_mode_parses_from_file() {
        assert_eq!(
            Config::default().postgres.projection_mode,
            ProjectionMode::Background
        );
        let cfg = from_toml(
            r#"
            [postgres]
            projection_mode = "on_demand"
            projection_trigger_secret = "s3cret"
            "#,
        )
        .unwrap();
        assert_eq!(cfg.postgres.projection_mode, ProjectionMode::OnDemand);
        assert_eq!(
            cfg.postgres.projection_trigger_secret.as_deref(),
            Some("s3cret")
        );
        assert!(from_toml("[postgres]\nprojection_mode = \"sometimes\"").is_err());
    }

    #[test]
    fn test_malformed_value_is_error() {
        assert!(from_toml("port = \"not-a-port\"").is_err());
    }

    #[test]
    fn test_resolve_url_present() {
        let cfg = PostgresConfig {
            url: Some("postgres://u:p@db/lineage".into()),
            ..PostgresConfig::default()
        };
        assert_eq!(cfg.resolve_url().unwrap(), "postgres://u:p@db/lineage");
    }

    #[test]
    fn test_resolve_url_missing_errors() {
        let cfg = PostgresConfig::default();
        assert!(matches!(
            cfg.resolve_url(),
            Err(ConfigError::MissingDatabaseUrl)
        ));
    }

    #[test]
    fn test_validate_missing_url_errors() {
        let cfg = Config::default();
        assert!(matches!(
            cfg.validate(),
            Err(ConfigError::MissingDatabaseUrl)
        ));
    }

    #[test]
    fn test_load_missing_explicit_path_is_error() {
        assert!(Config::load(Some("/nonexistent/headwaters.toml")).is_err());
    }

    #[test]
    fn test_ui_base_path_defaults_to_empty() {
        assert_eq!(Config::default().ui.base_path, "");
        let cfg = from_toml("").unwrap();
        assert_eq!(cfg.ui.base_path, "");
    }

    #[test]
    fn test_ui_base_path_parses_from_file() {
        let cfg = from_toml(
            r#"
            [ui]
            base_path = "/lineage"
            "#,
        )
        .unwrap();
        assert_eq!(cfg.ui.base_path, "/lineage");
    }

    #[test]
    fn test_ui_serve_defaults_to_true() {
        assert!(Config::default().ui.serve);
        let cfg = from_toml("").unwrap();
        assert!(cfg.ui.serve);
    }

    #[test]
    fn test_ui_serve_parses_from_file() {
        let cfg = from_toml(
            r#"
            [ui]
            serve = false
            "#,
        )
        .unwrap();
        assert!(!cfg.ui.serve);
    }

    #[test]
    fn test_normalize_base_path() {
        // Empty / root-only collapse to "serve at root".
        assert_eq!(normalize_base_path(""), "");
        assert_eq!(normalize_base_path("   "), "");
        assert_eq!(normalize_base_path("/"), "");
        assert_eq!(normalize_base_path("///"), "");
        // Leading slash enforced, trailing slash(es) stripped, inner kept.
        assert_eq!(normalize_base_path("lineage"), "/lineage");
        assert_eq!(normalize_base_path("/lineage"), "/lineage");
        assert_eq!(normalize_base_path("/lineage/"), "/lineage");
        assert_eq!(normalize_base_path("  /lineage/  "), "/lineage");
        assert_eq!(normalize_base_path("a/b"), "/a/b");
    }

    #[test]
    fn test_validate_accepts_safe_base_paths() {
        for bp in ["", "/lineage", "/data-lineage", "/v2/lineage", "/a_b.c~d"] {
            let cfg = Config {
                postgres: PostgresConfig {
                    url: Some("postgres://u:p@db/lineage".into()),
                    ..PostgresConfig::default()
                },
                ui: UiConfig {
                    base_path: bp.into(),
                    ..UiConfig::default()
                },
                ..Config::default()
            };
            assert!(cfg.validate().is_ok(), "should accept {bp:?}");
        }
    }

    #[test]
    fn test_validate_rejects_unsafe_base_paths() {
        // Quotes / angle brackets / whitespace would let a base path break out of
        // the injected `<base href>` attribute or JS string in index.html.
        for bp in ["/x\"><script>", "/has space", "/quote\"here", "/semi;colon"] {
            let cfg = Config {
                postgres: PostgresConfig {
                    url: Some("postgres://u:p@db/lineage".into()),
                    ..PostgresConfig::default()
                },
                ui: UiConfig {
                    base_path: bp.into(),
                    ..UiConfig::default()
                },
                ..Config::default()
            };
            assert!(
                matches!(cfg.validate(), Err(ConfigError::InvalidBasePath(_))),
                "should reject {bp:?}"
            );
        }
    }

    fn olai_auth_toml() -> &'static str {
        r#"
        [postgres]
        url = "postgres://db/lineage"
        [auth]
        mode = "olai-auth"
        [auth.olai]
        issuer = "https://auth.example.com/neondb/auth"
        jwks_url = "https://auth.example.com/neondb/auth/.well-known/jwks.json"
        audiences = ["https://headwaters.example.com"]
        "#
    }

    #[test]
    fn test_auth_is_off_by_default() {
        assert_eq!(Config::default().auth.mode, AuthMode::Anonymous);
        assert_eq!(from_toml("").unwrap().auth.mode, AuthMode::Anonymous);
    }

    #[test]
    fn test_olai_auth_parses_from_file() {
        let cfg = from_toml(olai_auth_toml()).unwrap();
        assert_eq!(cfg.auth.mode, AuthMode::OlaiAuth);
        let resolved = cfg.auth.olai.resolve(&cfg.postgres).unwrap();
        assert_eq!(resolved.issuer, "https://auth.example.com/neondb/auth");
        assert_eq!(resolved.audiences, ["https://headwaters.example.com"]);
        // Defaults: API keys on, session tokens off, the standard schemas, and
        // the lineage database as the identity database.
        assert!(resolved.api_keys);
        assert!(!resolved.accept_session_tokens);
        assert_eq!(resolved.authz_schema, "authz");
        assert_eq!(resolved.users_schema, "neon_auth");
        assert_eq!(resolved.database_url, "postgres://db/lineage");
        assert_eq!(resolved.resource, None);
        assert!(from_toml("[auth]\nmode = \"oauth\"").is_err());
    }

    #[cfg(feature = "olai-auth")]
    #[test]
    fn test_validate_accepts_complete_olai_auth() {
        from_toml(olai_auth_toml()).unwrap().validate().unwrap();
    }

    #[cfg(not(feature = "olai-auth"))]
    #[test]
    fn test_validate_rejects_olai_auth_without_the_feature() {
        let cfg = from_toml(olai_auth_toml()).unwrap();
        assert!(matches!(cfg.validate(), Err(ConfigError::AuthNotCompiled)));
    }

    #[test]
    fn test_olai_auth_requires_its_settings() {
        let base = || from_toml(olai_auth_toml()).unwrap();
        let missing = |cfg: Config| match cfg.auth.olai.resolve(&cfg.postgres) {
            Err(ConfigError::MissingAuthSetting(field)) => field,
            other => panic!("expected a missing setting, got {other:?}"),
        };

        let mut c = base();
        c.auth.olai.issuer = None;
        assert_eq!(missing(c), "issuer");

        let mut c = base();
        c.auth.olai.jwks_url = Some(String::new());
        assert_eq!(missing(c), "jwks_url");

        let mut c = base();
        c.auth.olai.audiences = vec!["  ".into()];
        assert_eq!(missing(c), "audiences");

        let mut c = base();
        c.postgres.url = None;
        assert_eq!(missing(c), "database_url");

        // An explicit identity database wins over the lineage one.
        let mut c = base();
        c.auth.olai.database_url = Some("postgres://auth-db/neondb".into());
        let resolved = c.auth.olai.resolve(&c.postgres).unwrap();
        assert_eq!(resolved.database_url, "postgres://auth-db/neondb");
    }

    #[test]
    fn test_overlay_env_fills_only_unset_settings() {
        let vars = |name: &str| match name {
            "DATABASE_URL" => Some("postgres://env-db/lineage".to_string()),
            NEON_AUTH_BASE_URL_ENV => Some("https://neon.example.com/neondb/auth".to_string()),
            NEON_AUTH_JWKS_URL_ENV => Some("https://neon.example.com/jwks.json".to_string()),
            _ => None,
        };
        let mut c = Config::default();
        c.overlay_env(vars);
        assert_eq!(c.postgres.url.as_deref(), Some("postgres://env-db/lineage"));
        assert_eq!(
            c.auth.olai.issuer.as_deref(),
            Some("https://neon.example.com/neondb/auth")
        );
        assert_eq!(
            c.auth.olai.jwks_url.as_deref(),
            Some("https://neon.example.com/jwks.json")
        );

        let mut c = from_toml(olai_auth_toml()).unwrap();
        c.overlay_env(vars);
        assert_eq!(c.postgres.url.as_deref(), Some("postgres://db/lineage"));
        assert_eq!(
            c.auth.olai.issuer.as_deref(),
            Some("https://auth.example.com/neondb/auth")
        );
    }

    #[test]
    fn test_auth_settings_parse_from_env() {
        let vars = [
            ("HEADWATERS__AUTH__MODE", "olai-auth"),
            (
                "HEADWATERS__AUTH__OLAI__AUDIENCES",
                "https://a.example.com,https://b.example.com",
            ),
            ("HEADWATERS__AUTH__OLAI__ACCEPT_SESSION_TOKENS", "true"),
            ("HEADWATERS__AUTH__OLAI__API_KEYS", "false"),
            // Not a list key: a comma stays in the value.
            ("HEADWATERS__POSTGRES__PROJECTION_TRIGGER_SECRET", "a,b"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let cfg: Config = ConfigSource::builder()
            .add_source(env_source().source(Some(vars)))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(cfg.auth.mode, AuthMode::OlaiAuth);
        assert_eq!(
            cfg.auth.olai.audiences,
            ["https://a.example.com", "https://b.example.com"]
        );
        assert!(cfg.auth.olai.accept_session_tokens);
        assert!(!cfg.auth.olai.api_keys);
        assert_eq!(
            cfg.postgres.projection_trigger_secret.as_deref(),
            Some("a,b")
        );
    }
}
