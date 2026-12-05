//! HTTP ingestion surface.
//!
//! Accepts OpenLineage JSON on the spec-conventional endpoints and hands every
//! parsed event to the [`BufferedWriter`](crate::writer::buffered) via a
//! cloneable handle. Handlers do not block on lakehouse writes — they return
//! `202 Accepted` once an event is parsed and buffered.
//!
//! Replaces the Go ingest service's REST handlers
//! (`services/lineage/internal/ingest/handler.go`); the batch response shape is
//! preserved.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{Query, State};
use axum::http::header;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Json, Response};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;

use crate::auth::CallerAuth;
use crate::connect_gen::headwaters::read::v1::ReadServiceExt;
use crate::ingest::{convert_batch, convert_event};
use crate::projection::ProjectionHandle;
use crate::read::{self, LineageStore};
use crate::writer::buffered::BufferedWriterHandle;

/// Shared handler state: a handle onto the buffered writer.
#[derive(Clone)]
pub struct AppState {
    /// Enqueue handle onto the buffered writer for the ingest endpoints.
    pub writer: BufferedWriterHandle,
    /// Read-only handle onto the events table for the Marquez-compatible API.
    pub store: LineageStore,
    /// Mounts [`PROJECTION_TRIGGER_PATH`] when set.
    pub projection_trigger: Option<ProjectionTrigger>,
    /// Authenticates callers of the ingest and read APIs (ADR 0018);
    /// [`CallerAuth::anonymous`] lets everyone through.
    pub auth: CallerAuth,
}

/// Folds the event log on request, e.g. from an external cron when
/// projection runs on demand (ADR 0016). Mounted at the root, next to
/// `/health`, and only when a [`ProjectionTrigger`] is configured.
pub const PROJECTION_TRIGGER_PATH: &str = "/internal/projection/run";

/// How long a triggered run may fold when the caller doesn't pass `budget_ms`.
const DEFAULT_TRIGGER_BUDGET: Duration = Duration::from_secs(30);

/// What [`PROJECTION_TRIGGER_PATH`] drives, and the secret that guards it.
#[derive(Clone)]
pub struct ProjectionTrigger {
    pub projection: ProjectionHandle,
    /// Callers must send `Authorization: Bearer <secret>`.
    pub secret: Arc<str>,
}

/// The ConnectRPC service path prefix. Every generated RPC method POSTs to
/// `/headwaters.read.v1.ReadService/<Method>`, so the dispatcher is mounted at
/// this prefix (rather than as a global fallback) to leave the fallback free for
/// the SPA. The dispatcher matches on the *full* request path, so this is wired
/// with `route_service` (which preserves the URI) and not `nest_service` (which
/// would strip the prefix and break dispatch).
const CONNECT_PREFIX: &str = "/headwaters.read.v1.ReadService";

/// Directory the bundled single-page app is served from, relative to the
/// process working directory. The Docker image places the built bundle here (see
/// `Dockerfile`); when it's absent — e.g. local API-only runs where the UI is
/// served by the Vite dev server instead — these paths simply 404.
const UI_DIR: &str = "web";

/// Build the service router: `/health`, `/version`, the OpenLineage ingest
/// endpoints, the Marquez-compatible read API under `/api/v1`, and the
/// ConnectRPC read service under [`CONNECT_PREFIX`].
///
/// With `serve_ui` on (the default), anything not matched by an API route falls
/// back to the bundled single-page app in [`UI_DIR`]: real files come off disk,
/// and any other path (deep links like `/jobs`) falls back to `index.html` so the
/// SPA's client-side router takes over. API routes are matched first, so they are
/// never shadowed. When [`UI_DIR`] has no bundle (local API-only runs), those
/// paths 404.
///
/// When `base_path` is non-empty (e.g. `/lineage`) the UI, REST API, and
/// ConnectRPC are mounted under that prefix, so the service can sit behind a
/// gateway at a sub-path. See [`mount_under_base`]. The operational endpoints
/// (`/health`, `/version`) are the exception: they stay at the bind root
/// regardless of `base_path` (see [`operational_router`]), so liveness probes
/// are independent of gateway routing. The bundle's
/// asset URLs are relative (Vite `base: "./"`) and the served `index.html` is
/// rewritten to carry the prefix (see [`serve_index`]), so one image works at
/// any prefix without a rebuild.
///
/// When `serve_ui` is `false` the service runs API-only: the SPA routes (root,
/// `index.html`, and the deep-link/asset fallback) are not mounted, and any
/// non-API path 404s regardless of whether a bundle is on disk. This is for
/// deployments that embed their own UI (built on the shipped components) or serve
/// none. The REST API, ConnectRPC, `/health`, and `/version` are unaffected.
///
/// A permissive [`CorsLayer`] is applied because a separately-hosted web UI
/// (e.g. the Marquez reference UI, or the Vite dev server) calls these endpoints
/// directly from another origin.
pub fn router(state: AppState, base_path: &str, serve_ui: bool) -> Router {
    router_in(state, UI_DIR, base_path, serve_ui)
}

/// [`router`], with the SPA directory injected — the seam is so tests can point
/// at a fixture bundle instead of the hardcoded [`UI_DIR`], and exercise the
/// base-path mounting with a known prefix.
fn router_in(state: AppState, ui_dir: impl AsRef<Path>, base_path: &str, serve_ui: bool) -> Router {
    let ui_dir = ui_dir.as_ref().to_path_buf();
    let read_routes = read::http::router(state.store.clone());

    // The read API also speaks ConnectRPC, served on this same listener so the
    // web UI can use generated typed clients. `LineageStore` implements the
    // generated `ReadService` trait (see `read::connect`), delegating to the same
    // store the REST handlers use — one model, two surfaces.
    let connect_router =
        ReadServiceExt::register(Arc::new(state.store.clone()), connectrpc::Router::new());

    // Like `/health`, the trigger is merged at the root, outside the base path:
    // it is for schedulers, not for the UI's gateway route.
    let trigger_routes = match &state.projection_trigger {
        Some(_) => Router::new()
            .route(PROJECTION_TRIGGER_PATH, post(run_projection))
            .with_state(state.clone()),
        None => Router::new(),
    };

    let auth = state.auth.clone();
    let ingest_routes = Router::new()
        .route("/api/v1/lineage", post(ingest_event))
        .route("/api/v1/lineage/batch", post(ingest_batch))
        .with_state(state);

    let base_path = base_path.to_string();

    let api = ingest_routes
        .merge(read_routes)
        // Mount the Connect dispatcher under its own path prefix. `route_service`
        // (not `nest_service`) keeps the full URI intact, which the dispatcher
        // needs since it routes on the fully-qualified `service/method` path.
        .route_service(
            &format!("{CONNECT_PREFIX}/{{*rest}}"),
            connect_router.into_axum_service(),
        );

    // Caller authentication covers exactly the API routes above: ingest, the
    // read REST API and ConnectRPC. The SPA (static files, no data), and the
    // root-level `/health`, `/version` and trigger routes merged below, stay
    // public, as does CORS preflight (answered by the outer `CorsLayer`).
    let app = auth.protect(api);

    // The SPA routes are mounted only when UI serving is enabled. With them off
    // the service is API-only: non-API paths fall through to a plain 404 (axum's
    // default fallback), and the bundle on disk — if any — is never read.
    let app = if serve_ui {
        mount_spa(app, &ui_dir, &base_path)
    } else {
        app
    };

    let app = mount_under_base(app, &base_path);

    // Operational endpoints are merged at the ROOT, *outside* the base-path
    // wrapper, so `/health` and `/version` are always reachable at the address the
    // server binds — regardless of `base_path`. This is what the `healthcheck`
    // subcommand and the Docker `HEALTHCHECK` probe (both target root `/health`
    // via `Config::health_url`), and it keeps liveness independent of gateway
    // routing (k8s/LB probes hit a fixed root path, not the app sub-path). Merged
    // last so nothing — including the SPA fallback — can shadow them.
    operational_router()
        .merge(trigger_routes)
        .merge(app)
        // Per-request tracing (method, path, status, latency) for operability;
        // verbosity is controlled by the `RUST_LOG`/`tower_http` env filter.
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
}

/// The operational endpoints — `/health` and `/version` — mounted at the bind
/// root, independent of any configured base path. Kept separate from the app
/// router so [`router_in`] can merge them outside [`mount_under_base`]: liveness
/// probes and version checks must not move when the surface is mounted under a
/// gateway sub-path.
fn operational_router() -> Router {
    Router::new()
        .route("/health", get(|| async { "OK" }))
        // The crate version, which release-plz bumps and which the Docker image
        // is tagged with — so this is the single way to confirm, against a
        // running service, exactly which release (binary + bundled UI) is live.
        .route("/version", get(version))
}

/// Layer the bundled single-page app onto `app`: the templated entry at `/` and
/// `/index.html`, and a `ServeDir` fallback that serves real asset files off disk
/// and falls back to the templated entry for deep links. Returns `app` augmented
/// with those routes; callers gate this on the UI being enabled.
///
/// The SPA entry (`index.html`) is always served through a handler so the base
/// path is injected — never straight off disk. The bundle is static, so the
/// rewritten entry is rendered ONCE here (at startup) and shared; requests just
/// clone the cached `Arc` body, with no per-request disk read or string work.
/// `None` (no bundle on disk — API-only runs) means the handler 404s. The handler
/// factory stamps out one zero-arg handler per route that needs it (the explicit
/// index routes and the deep-link fallback).
fn mount_spa(app: Router, ui_dir: &Path, base_path: &str) -> Router {
    let index_html: Arc<Option<String>> = Arc::new(render_index(ui_dir, base_path));
    let index_handler = || {
        let index_html = index_html.clone();
        get(move || {
            let index_html = index_html.clone();
            async move { serve_index(&index_html) }
        })
    };

    // ServeDir serves only the real, hashed asset files. Directory-index appending
    // is OFF so it never serves `index.html` itself off disk (that must go through
    // `serve_index` for the base-path injection). Its own fallback handles deep
    // links: any path that isn't a real file -> the templated SPA entry, so the
    // client-side router takes over (and a missing bundle -> 404).
    let serve_assets = ServeDir::new(ui_dir)
        .append_index_html_on_directories(false)
        .fallback(index_handler());

    app
        // The SPA entry, templated, at the root and its explicit file name —
        // ServeDir would otherwise serve these straight off disk, un-injected.
        .route("/", index_handler())
        .route("/index.html", index_handler())
        // Everything else: real asset files off disk, else the templated SPA entry.
        .fallback_service(serve_assets)
}

/// Mount `app` under `base_path`, or return it unchanged when the prefix is
/// empty (serve at root — today's behavior, byte-for-byte).
///
/// Rather than `Router::nest` — whose trailing-slash handling at the mount root
/// is fiddly (`/{prefix}` vs `/{prefix}/` resolve inconsistently against the
/// inner `/` route) — this strips the prefix from the request path *before* the
/// inner router routes, then delegates to the unchanged inner `app`. The strip
/// runs as a layer wrapping the whole router **as a service** (via
/// `ServiceBuilder`), not `Router::layer` — the latter runs only after a route is
/// matched, too late to influence routing. The inner router (including the
/// ConnectRPC dispatcher, which routes on the fully-qualified service path) then
/// sees exactly the path it expects, and both `/{prefix}` and `/{prefix}/` map
/// cleanly to `/`. Requests outside the prefix get a 404.
fn mount_under_base(app: Router, base_path: &str) -> Router {
    if base_path.is_empty() {
        return app;
    }
    let prefix = base_path.to_string();
    let stripped = tower::ServiceBuilder::new()
        .layer(axum::middleware::from_fn(
            move |mut req: axum::extract::Request, next: axum::middleware::Next| {
                let prefix = prefix.clone();
                async move {
                    let path = req.uri().path();
                    // Strip the prefix; `/{prefix}` and `/{prefix}/` -> `/`.
                    let new_path = match path.strip_prefix(&prefix) {
                        Some("") => Some("/".to_string()),
                        Some(rest) if rest.starts_with('/') => Some(rest.to_string()),
                        // A path that merely *starts* with the prefix as a
                        // substring (e.g. `/{prefix}foo`) is not under it -> 404.
                        _ => None,
                    };
                    match new_path {
                        Some(new_path) => {
                            rewrite_path(&mut req, &new_path);
                            next.run(req).await
                        }
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            },
        ))
        .service(app);
    Router::new().fallback_service(stripped)
}

/// Replace the path of `req`'s URI in place, preserving the query string.
fn rewrite_path(req: &mut axum::extract::Request, new_path: &str) {
    let uri = req.uri();
    let path_and_query = match uri.query() {
        Some(q) => format!("{new_path}?{q}"),
        None => new_path.to_string(),
    };
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(
        path_and_query
            .parse()
            .expect("rewritten path-and-query is valid"),
    );
    if let Ok(new_uri) = axum::http::Uri::from_parts(parts) {
        *req.uri_mut() = new_uri;
    }
}

/// The global the SPA reads on boot to learn the prefix it is served under (see
/// `node/app/src/main.tsx`). Empty string = served at root.
const BASE_PATH_GLOBAL: &str = "__HEADWATERS_BASE_PATH__";

/// Render the SPA entry point (`index.html`) with the active base path injected,
/// once at startup. Returns `None` when no bundle is on disk (API-only runs), so
/// the index routes 404 and the server stays up.
///
/// Two things are injected just inside `<head>`:
///   - `<base href="{base_path}/">` so the bundle's *relative* asset URLs
///     (Vite is built with `base: "./"`) resolve under the prefix;
///   - `<script>window.__HEADWATERS_BASE_PATH__ = "{base_path}"</script>` so the
///     client-side router and the ConnectRPC transport pick up the prefix.
///
/// `base_path` is validated to safe URL-path characters at config load (see
/// [`crate::config`]), so interpolating it verbatim here is injection-safe. When
/// it is empty the base href is `/` and the global is `""` — the SPA behaves
/// exactly as a root deployment.
fn render_index(ui_dir: &Path, base_path: &str) -> Option<String> {
    let html = std::fs::read_to_string(ui_dir.join("index.html")).ok()?;

    // `<base href>` needs a trailing slash so relative URLs resolve as
    // `/{base_path}/assets/...`; root is just `/`.
    let base_href = if base_path.is_empty() {
        "/".to_string()
    } else {
        format!("{base_path}/")
    };
    let injection = format!(
        "<base href=\"{base_href}\">\
         <script>window.{BASE_PATH_GLOBAL} = \"{base_path}\";</script>"
    );

    // Inject right after the opening <head>; if (unexpectedly) absent, prepend so
    // the tags still take effect.
    let rewritten = match html.find("<head>") {
        Some(idx) => {
            let cut = idx + "<head>".len();
            format!("{}{injection}{}", &html[..cut], &html[cut..])
        }
        None => format!("{injection}{html}"),
    };
    Some(rewritten)
}

/// Serve the pre-rendered SPA entry (the catch-all fallback for deep links like
/// `/jobs`, and the prefix root). 404s when there is no bundle (see
/// [`render_index`]).
fn serve_index(index_html: &Option<String>) -> axum::response::Response {
    match index_html {
        Some(html) => (
            [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
            Html(html.clone()),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Serialize)]
struct VersionBody {
    version: &'static str,
}

/// `GET /version` — the running `headwaters` crate version, as
/// `{"version": "x.y.z"}`. release-plz bumps this version and tags the Docker
/// image with it, so a deployed instance reports exactly the release it is.
async fn version() -> Json<VersionBody> {
    Json(VersionBody {
        version: env!("CARGO_PKG_VERSION"),
    })
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

fn bad_request(msg: impl Into<String>) -> (StatusCode, Json<ErrorBody>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorBody { error: msg.into() }),
    )
}

#[derive(Serialize)]
struct AcceptedBody {
    status: &'static str,
}

#[derive(Deserialize)]
struct TriggerParams {
    /// Fold for at most this long (checked between batches).
    budget_ms: Option<u64>,
}

/// `POST /internal/projection/run[?budget_ms=N]`: wait for buffered events to
/// be written, then fold for up to the budget. Answers with the
/// [`ProjectionRun`](crate::projection::ProjectionRun).
async fn run_projection(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<TriggerParams>,
) -> Response {
    let Some(trigger) = &state.projection_trigger else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    if !presented.is_some_and(|p| constant_time_eq(p.as_bytes(), trigger.secret.as_bytes())) {
        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
    }
    let budget = params
        .budget_ms
        .map_or(DEFAULT_TRIGGER_BUDGET, Duration::from_millis);
    match trigger.projection.settle(&state.writer, budget).await {
        Ok(run) => Json(run).into_response(),
        Err(e) => {
            tracing::error!("triggered projection failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, "projection failed").into_response()
        }
    }
}

/// Compare without an early exit, so response timing doesn't reveal how much
/// of the secret a guess got right.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `POST /api/v1/lineage` — one OpenLineage event.
async fn ingest_event(State(state): State<AppState>, body: axum::body::Bytes) -> impl IntoResponse {
    let event = match convert_event(&body) {
        Ok(ev) => ev,
        Err(e) => return bad_request(e.to_string()).into_response(),
    };
    if state.writer.enqueue(event).await.is_err() {
        return (StatusCode::SERVICE_UNAVAILABLE, "writer unavailable").into_response();
    }
    (
        StatusCode::ACCEPTED,
        Json(AcceptedBody { status: "accepted" }),
    )
        .into_response()
}

#[derive(Serialize)]
struct BatchSummary {
    received: usize,
    successful: usize,
    failed: usize,
}

#[derive(Serialize)]
struct FailedEvent {
    index: usize,
    reason: String,
    retriable: bool,
}

#[derive(Serialize)]
struct BatchResponse {
    status: &'static str,
    summary: BatchSummary,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failed_events: Vec<FailedEvent>,
}

/// `POST /api/v1/lineage/batch` — a JSON array of OpenLineage events. Per-event
/// parse failures are reported in the response rather than failing the request;
/// only a non-array body is a 400.
async fn ingest_batch(State(state): State<AppState>, body: axum::body::Bytes) -> impl IntoResponse {
    let outcome = match convert_batch(&body) {
        Ok(o) => o,
        Err(e) => return bad_request(e.to_string()).into_response(),
    };

    let received = outcome.received;
    let failed = outcome.failures.len();
    let mut successful = 0;

    for event in outcome.events {
        if state.writer.enqueue(event).await.is_err() {
            return (StatusCode::SERVICE_UNAVAILABLE, "writer unavailable").into_response();
        }
        successful += 1;
    }

    let failed_events = outcome
        .failures
        .into_iter()
        .map(|f| FailedEvent {
            index: f.index,
            reason: f.reason,
            retriable: false,
        })
        .collect();

    let status = if failed > 0 {
        "partial_success"
    } else {
        "success"
    };

    (
        StatusCode::ACCEPTED,
        Json(BatchResponse {
            status,
            summary: BatchSummary {
                received,
                successful,
                failed,
            },
            failed_events,
        }),
    )
        .into_response()
}

// SPA static-serving wiring tests. These exercise the router's fallback shape
// (API routes win; everything else serves the bundle, deep links -> index.html)
// without a live Postgres: the store wraps a *lazy* pool and none of the routes
// under test issue a query.
#[cfg(test)]
mod serve_ui_tests {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt; // for `oneshot`

    use super::*;
    use crate::writer::buffered::{BufferedWriter, BufferedWriterConfig};

    fn test_state() -> AppState {
        // A lazy pool never connects until first query; the routes exercised here
        // (`/health`, the SPA fallback) never query, so no Postgres is needed.
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/headwaters_test")
            .expect("lazy pool");
        let writer = BufferedWriter::spawn(Vec::new(), BufferedWriterConfig::default());
        AppState {
            writer: writer.handle(),
            store: LineageStore::new(pool),
            projection_trigger: None,
            auth: CallerAuth::anonymous(),
        }
    }

    fn write_bundle() -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        // A realistic Vite-built entry: a <head> for the base-path injection and
        // a *relative* asset URL (Vite `base: "./"`) that <base href> resolves.
        std::fs::write(
            dir.path().join("index.html"),
            "<!doctype html><html><head><title>spa</title></head>\
             <body><script src=\"assets/app.js\"></script></body></html>",
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("assets")).unwrap();
        std::fs::write(dir.path().join("assets").join("app.js"), "console.log(1)").unwrap();
        dir
    }

    async fn body_string(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn api_routes_are_not_shadowed_by_the_spa_fallback() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_string(resp).await, "OK");
    }

    #[tokio::test]
    async fn projection_trigger_is_not_mounted_without_a_secret() {
        let app = router_in(test_state(), "/nonexistent", "", false);
        let resp = app
            .oneshot(
                Request::post(PROJECTION_TRIGGER_PATH)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn version_reports_the_crate_version() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(Request::get("/version").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            body_string(resp).await,
            format!(r#"{{"version":"{}"}}"#, env!("CARGO_PKG_VERSION"))
        );
    }

    #[tokio::test]
    async fn deep_links_fall_back_to_index_html() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        // A client-side route with no matching file -> index.html, 200.
        let resp = app
            .oneshot(
                Request::get("/jobs/some/deep/link")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(body_string(resp).await.contains("<title>spa</title>"));
    }

    #[tokio::test]
    async fn real_assets_are_served_from_disk() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(Request::get("/assets/app.js").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_string(resp).await, "console.log(1)");
    }

    #[tokio::test]
    async fn a_missing_bundle_404s_instead_of_serving_the_spa() {
        // API-only runs (no bundle copied in): non-API paths just 404, the
        // server stays up.
        let dir = tempfile::tempdir().expect("tempdir"); // empty: no index.html
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(Request::get("/jobs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn connect_rpc_prefix_still_routes_to_the_dispatcher() {
        // The Connect path prefix reaches the dispatcher rather than the SPA
        // fallback (a bare GET is rejected by Connect, not served index.html).
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(
                Request::get("/headwaters.read.v1.ReadService/ListNamespaces")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // Whatever Connect returns for a malformed GET, it must not be the SPA.
        assert!(!body_string(resp).await.contains("<title>spa</title>"));
    }

    #[tokio::test]
    async fn index_html_carries_base_href_and_global_at_root() {
        // Even at root (empty prefix) the entry is rewritten: base href `/`, the
        // global as the empty string. The SPA then behaves as a root deployment.
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", true);
        let resp = app
            .oneshot(Request::get("/jobs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_string(resp).await;
        assert!(body.contains(r#"<base href="/">"#), "body: {body}");
        assert!(
            body.contains(r#"window.__HEADWATERS_BASE_PATH__ = "";"#),
            "body: {body}"
        );
    }

    // Base-path mounting: with a prefix configured, the UI/API surface lives under
    // it. Root paths 404, prefixed paths behave as the unprefixed ones did, and
    // the served index.html carries the prefix. The operational endpoints
    // (`/health`, `/version`) are the exception — they stay at the bind root.
    const PREFIX: &str = "/lineage";

    #[tokio::test]
    async fn health_stays_at_root_regardless_of_prefix() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);

        // Even with a prefix set, `/health` is reachable at the bind root, so the
        // healthcheck probe and k8s/LB liveness checks are unaffected by routing.
        let ok = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(body_string(ok).await, "OK");

        // And it is NOT moved under the prefix — the operational router is mounted
        // outside `mount_under_base`, so `/{prefix}/health` is not the health
        // endpoint. (With the SPA on, that path resolves to the deep-link index
        // fallback, so assert on the body rather than the status: it must never be
        // the plain-text health response.)
        let under_prefix = app
            .oneshot(Request::get("/lineage/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_ne!(
            body_string(under_prefix).await,
            "OK",
            "/{{prefix}}/health must not be the operational health endpoint",
        );
    }

    #[tokio::test]
    async fn version_stays_at_root_regardless_of_prefix() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);

        // `/version` shares the operational router with `/health`, so it too stays
        // at the bind root when a base path is configured.
        let resp = app
            .oneshot(Request::get("/version").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            body_string(resp).await,
            format!(r#"{{"version":"{}"}}"#, env!("CARGO_PKG_VERSION"))
        );
    }

    #[tokio::test]
    async fn prefixed_deep_link_serves_index_with_injected_prefix() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);
        let resp = app
            .oneshot(
                Request::get("/lineage/jobs/deep/link")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_string(resp).await;
        assert!(body.contains(r#"<base href="/lineage/">"#), "body: {body}");
        assert!(
            body.contains(r#"window.__HEADWATERS_BASE_PATH__ = "/lineage";"#),
            "body: {body}"
        );
        assert!(body.contains("<title>spa</title>"), "body: {body}");
    }

    #[tokio::test]
    async fn prefixed_assets_are_served_from_disk() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);
        let resp = app
            .oneshot(
                Request::get("/lineage/assets/app.js")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_string(resp).await, "console.log(1)");
    }

    #[tokio::test]
    async fn prefixed_connect_rpc_reaches_the_dispatcher() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);
        let resp = app
            .oneshot(
                Request::get("/lineage/headwaters.read.v1.ReadService/ListNamespaces")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // Reached Connect (not the SPA fallback), so not the bundle HTML.
        assert!(!body_string(resp).await.contains("<title>spa</title>"));
    }

    #[tokio::test]
    async fn prefix_root_with_and_without_trailing_slash_both_serve_index() {
        // Both `/lineage` and `/lineage/` map to the SPA entry (the injected
        // `<base href>` is absolute, so a missing trailing slash still resolves
        // assets correctly — no redirect needed).
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);
        for path in ["/lineage", "/lineage/"] {
            let resp = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "path {path}");
            let body = body_string(resp).await;
            assert!(
                body.contains(r#"<base href="/lineage/">"#),
                "path {path} body: {body}"
            );
        }
    }

    #[tokio::test]
    async fn paths_outside_the_prefix_404() {
        // A path that only shares the prefix as a substring is not under it.
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, true);
        let resp = app
            .oneshot(Request::get("/lineagex/jobs").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    // UI opt-out (`serve_ui = false`): the API surface stays up, but the SPA
    // routes are gone — even with a bundle on disk — so non-API paths 404 and the
    // bundle is never served.
    #[tokio::test]
    async fn ui_disabled_keeps_api_routes() {
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", false);
        let resp = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(body_string(resp).await, "OK");
    }

    #[tokio::test]
    async fn ui_disabled_does_not_serve_the_bundle() {
        // A bundle is on disk, but with the UI off the root, the entry file, and
        // assets all 404 — nothing is served off disk.
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", false);
        for path in ["/", "/index.html", "/assets/app.js", "/jobs/deep/link"] {
            let resp = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "path {path}");
        }
    }

    #[tokio::test]
    async fn ui_disabled_still_routes_connect_rpc() {
        // The Connect dispatcher is part of the API surface, so it stays mounted
        // when the UI is off.
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), "", false);
        let resp = app
            .oneshot(
                Request::get("/headwaters.read.v1.ReadService/ListNamespaces")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // Reached Connect, not a 404 from a missing route.
        assert_ne!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn ui_disabled_under_a_base_path_serves_api_only() {
        // With both a prefix and the UI off, the API lives under the prefix and
        // the SPA is absent: a prefixed API route is reachable, prefixed deep
        // links 404. (Health/version stay at root, so they can't stand in for the
        // API here — probe the ingest endpoint instead.)
        let dir = write_bundle();
        let app = router_in(test_state(), dir.path(), PREFIX, false);
        let reached = app
            .clone()
            .oneshot(
                Request::post("/lineage/api/v1/lineage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        // The route exists under the prefix (an empty body is a 4xx from the
        // handler, not a routing 404).
        assert_ne!(reached.status(), StatusCode::NOT_FOUND);

        let gone = app
            .oneshot(
                Request::get("/lineage/jobs/deep/link")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(gone.status(), StatusCode::NOT_FOUND);
    }
}

// Caller authentication on the real router (ADR 0018): olai-auth over pushed
// keys and stub identity stores, so no issuer or Postgres is needed. The pool
// points at a closed port, so a read that gets past auth fails fast with a 500
// instead of a 401.
#[cfg(all(test, feature = "olai-auth"))]
mod auth_tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use serde_json::json;
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt;

    use super::*;
    use crate::auth::test_support::{
        API_KEY, AUDIENCE, BANNED, ISSUER, ORIGIN, USER, caller_auth, claims, now, token,
    };
    use crate::projection::Projector;
    use crate::writer::buffered::{BufferedWriter, BufferedWriterConfig};

    const SECRET: &str = "trigger-s3cret";

    const EVENT: &str = r#"{"eventType":"COMPLETE","eventTime":"2023-11-14T22:13:20Z",
        "producer":"test-producer","run":{"runId":"run-a"},
        "job":{"namespace":"etl","name":"a"}}"#;

    fn state(auth: CallerAuth) -> AppState {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(500))
            .connect_lazy("postgres://127.0.0.1:1/headwaters_test")
            .expect("lazy pool");
        let writer = BufferedWriter::spawn(Vec::new(), BufferedWriterConfig::default());
        let projection = Projector::on_demand(pool.clone(), Vec::new()).handle();
        AppState {
            writer: writer.handle(),
            store: LineageStore::new(pool),
            projection_trigger: Some(ProjectionTrigger {
                projection,
                secret: SECRET.into(),
            }),
            auth,
        }
    }

    fn app(session_tokens: bool) -> Router {
        router_in(
            state(caller_auth(session_tokens)),
            "/nonexistent",
            "",
            false,
        )
    }

    fn bearer(token: &str) -> String {
        format!("Bearer {token}")
    }

    fn user_token() -> String {
        token(&claims(ISSUER, AUDIENCE, USER))
    }

    /// The three API surfaces: ingest, read REST, read ConnectRPC.
    fn api_requests(auth: Option<&str>) -> Vec<Request<Body>> {
        let with_auth = |mut req: axum::http::request::Builder| {
            if let Some(auth) = auth {
                req = req.header(header::AUTHORIZATION, auth);
            }
            req
        };
        vec![
            with_auth(Request::post("/api/v1/lineage"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(EVENT))
                .unwrap(),
            with_auth(Request::post("/api/v1/lineage/batch"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(format!("[{EVENT}]")))
                .unwrap(),
            with_auth(Request::get("/api/v1/namespaces"))
                .body(Body::empty())
                .unwrap(),
            with_auth(Request::post(format!("{CONNECT_PREFIX}/ListNamespaces")))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        ]
    }

    async fn status(app: &Router, req: Request<Body>) -> StatusCode {
        app.clone().oneshot(req).await.unwrap().status()
    }

    async fn assert_all_rejected(app: &Router, auth: Option<&str>, expected: StatusCode) {
        for req in api_requests(auth) {
            let path = req.uri().path().to_string();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), expected, "{path} with {auth:?}");
            if expected == StatusCode::UNAUTHORIZED {
                let challenge = resp.headers()[header::WWW_AUTHENTICATE].to_str().unwrap();
                assert!(challenge.starts_with("Bearer"), "{path}: {challenge}");
            }
        }
    }

    /// Ingest answers 202; the reads got past auth and failed on the (absent)
    /// database.
    async fn assert_all_authenticated(app: &Router, auth: &str) {
        let expected = [
            StatusCode::ACCEPTED,
            StatusCode::ACCEPTED,
            StatusCode::INTERNAL_SERVER_ERROR,
        ];
        for (req, expected) in api_requests(Some(auth)).into_iter().zip(expected) {
            let path = req.uri().path().to_string();
            assert_eq!(status(app, req).await, expected, "{path}");
        }
        // The Connect error status for an internal error isn't a 401 either.
        let connect = api_requests(Some(auth)).pop().unwrap();
        let got = status(app, connect).await;
        assert!(
            got != StatusCode::UNAUTHORIZED && got != StatusCode::FORBIDDEN,
            "ConnectRPC with {auth:?}: {got}"
        );
    }

    #[tokio::test]
    async fn a_valid_jwt_is_accepted() {
        assert_all_authenticated(&app(false), &bearer(&user_token())).await;
    }

    #[tokio::test]
    async fn an_api_key_is_accepted() {
        assert_all_authenticated(&app(false), &bearer(API_KEY)).await;
    }

    #[tokio::test]
    async fn a_missing_token_is_challenged() {
        assert_all_rejected(&app(false), None, StatusCode::UNAUTHORIZED).await;
    }

    #[tokio::test]
    async fn bad_credentials_are_rejected() {
        let app = app(false);
        let expired = json!({
            "iss": ISSUER, "aud": [AUDIENCE], "sub": USER,
            "iat": now() - 3600, "exp": now() - 600,
        });
        let wrong_secret = format!("{}0", &API_KEY[..API_KEY.len() - 1]);
        for credential in [
            token(&claims(ISSUER, "https://other.example.com", USER)), // wrong audience
            token(&expired),
            token(&claims("https://evil.example.com", AUDIENCE, USER)), // wrong issuer
            token(&claims(ISSUER, AUDIENCE, "unknown-user")),
            format!("{}x", user_token()), // bad signature
            wrong_secret,
            "not-a-token".into(),
        ] {
            assert_all_rejected(&app, Some(&bearer(&credential)), StatusCode::UNAUTHORIZED).await;
        }
        // Only the Bearer scheme.
        assert_all_rejected(
            &app,
            Some(&format!("Basic {}", user_token())),
            StatusCode::UNAUTHORIZED,
        )
        .await;
    }

    #[tokio::test]
    async fn a_banned_user_is_forbidden() {
        let banned = token(&claims(ISSUER, AUDIENCE, BANNED));
        assert_all_rejected(&app(false), Some(&bearer(&banned)), StatusCode::FORBIDDEN).await;
    }

    #[tokio::test]
    async fn session_tokens_only_when_enabled() {
        let session = bearer(&token(&claims(ORIGIN, ORIGIN, USER)));
        assert_all_rejected(&app(false), Some(&session), StatusCode::UNAUTHORIZED).await;
        assert_all_authenticated(&app(true), &session).await;
    }

    #[tokio::test]
    async fn operational_routes_stay_public() {
        let app = app(false);
        for path in ["/health", "/version"] {
            let req = Request::get(path).body(Body::empty()).unwrap();
            assert_eq!(status(&app, req).await, StatusCode::OK, "{path}");
        }
        let req = Request::get("/.well-known/oauth-protected-resource")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(doc["resource"], AUDIENCE);
        assert_eq!(doc["authorization_servers"], json!([ISSUER]));
    }

    #[tokio::test]
    async fn cors_preflight_is_not_challenged() {
        let req = Request::options("/api/v1/lineage")
            .header(header::ORIGIN, "https://ui.example.com")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "authorization")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(&app(false), req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_trigger_keeps_its_own_secret() {
        let app = app(false);
        let trigger = |auth: String| {
            Request::post(PROJECTION_TRIGGER_PATH)
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap()
        };
        // A caller's JWT or API key doesn't open the trigger...
        for credential in [user_token(), API_KEY.to_string()] {
            let got = status(&app, trigger(bearer(&credential))).await;
            assert_eq!(got, StatusCode::UNAUTHORIZED);
        }
        // ...and the trigger secret isn't challenged by olai-auth: it reaches the
        // projection, which fails on the absent database.
        let got = status(&app, trigger(bearer(SECRET))).await;
        assert_eq!(got, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn auth_covers_the_api_under_a_base_path() {
        let app = router_in(state(caller_auth(false)), "/nonexistent", "/lineage", false);
        let req = |auth: Option<String>| {
            let mut req = Request::post("/lineage/api/v1/lineage")
                .header(header::CONTENT_TYPE, "application/json");
            if let Some(auth) = auth {
                req = req.header(header::AUTHORIZATION, auth);
            }
            req.body(Body::from(EVENT)).unwrap()
        };
        assert_eq!(status(&app, req(None)).await, StatusCode::UNAUTHORIZED);
        let got = status(&app, req(Some(bearer(&user_token())))).await;
        assert_eq!(got, StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn anonymous_accepts_unauthenticated_callers() {
        let app = router_in(state(CallerAuth::anonymous()), "/nonexistent", "", false);
        let ingest = api_requests(None).remove(0);
        assert_eq!(status(&app, ingest).await, StatusCode::ACCEPTED);
    }
}
