//! MCP server: JSON-RPC 2.0 over HTTP (`POST /mcp`) + streamable-HTTP SSE
//! (`GET /sse` → `POST /messages`) + `GET /health`. Tools are the canonical
//! snake_case catalog. Auth modes: `legacy_seat_id` (default),
//! `bearer_plus_seat`, `embedded` (via `SLC_MCP_AUTH`).

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderName, HeaderValue, StatusCode},
    response::{
        IntoResponse,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{delete, get, post, put},
};
use serde_json::{Value, json};
use slc_core::{
    DocFilter, DocMeta, DocSort, Document, DocumentCategory, SlcEngine, SortDir, TaskListScope,
};
use std::future::IntoFuture;
use std::sync::Arc;

use crate::{auth, webui};

pub struct AppState {
    pub engine: Arc<SlcEngine>,
    /// Server→client notification fan-out keyed by seat id.
    pub events: tokio::sync::broadcast::Sender<Value>,
    /// Pending MCP sampling requests (id → answer channel); the sampling
    /// LlmClient registers here and the client's response resolves it.
    pub sampling: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, tokio::sync::mpsc::Sender<String>>>,
    >,
    /// Directory with the SPA static files (web-ui/dist) for the embedded web UI.
    pub dist: std::path::PathBuf,
    /// Web UI auth (users/JWT/RBAC/Yandex OAuth, SLC_AUTH).
    pub auth: std::sync::Arc<auth::AuthState>,
}

pub async fn run(
    engine: SlcEngine,
    port: u16,
    dist: std::path::PathBuf,
    auth_state: auth::AuthState,
    sampling_out: Option<tokio::sync::mpsc::Receiver<Value>>,
    sampling: std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, tokio::sync::mpsc::Sender<String>>>,
    >,
) -> anyhow::Result<()> {
    if let Err(e) = engine.start_background().await {
        tracing::warn!("failed to start background timers: {e}");
    }
    let (tx, _) = tokio::sync::broadcast::channel(256);
    // Sampling requests from the LlmClient → forwarded to the client's SSE.
    if let Some(mut rx) = sampling_out {
        let out_tx = tx.clone();
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let _ = out_tx.send(msg);
            }
        });
    }
    let state = Arc::new(AppState {
        engine: Arc::new(engine),
        events: tx,
        sampling,
        dist,
        auth: std::sync::Arc::new(auth_state),
    });
    let app = Router::new()
        // Streamable-HTTP clients (go-sdk / Yandex AI Studio) open an SSE
        // stream with a GET on the server URL — serve the same stream as /sse.
        .route(
            "/mcp",
            get(sse_endpoint).post(mcp).delete(mcp_session_delete),
        )
        .route("/sse", get(sse_endpoint))
        .route("/messages", post(messages))
        .route("/health", get(health))
        // Operator stop controller only (SLC_OPERATOR_STOP_TOKEN); never part
        // of the agent MCP surface.
        .route(
            "/internal/operator/task-stops",
            get(operator_list_task_stops),
        )
        .route(
            "/internal/operator/task-stops/claim",
            post(operator_claim_task_stop),
        )
        .route(
            "/internal/operator/task-stops/finalize",
            post(operator_finalize_task_stop),
        )
        // Staged admission-first protocol; the reserve/bind routes stay
        // hard-disabled by the capability latch until the staged prerequisites
        // in the README are proven end to end.
        .route(
            "/internal/task-attempts/capabilities",
            get(attempt_capabilities),
        )
        .route("/internal/task-attempts/reserve", post(attempt_reserve))
        .route("/internal/task-attempts/bind", post(attempt_bind))
        .route(
            "/internal/task-attempts/finalize-cancel",
            post(attempt_finalize_cancel),
        )
        .route(
            "/internal/task-attempts/{attempt_id}/abort",
            post(attempt_abort),
        )
        .route(
            "/internal/task-attempts/{attempt_id}/admission",
            get(attempt_admission),
        )
        // ── Web UI (REST + SPA, same process) ──
        .route("/api/health", get(webui::api::health))
        .route("/api/stats", get(webui::api::stats))
        .route("/api/context", get(webui::api::context))
        .route(
            "/api/documents",
            get(webui::api::list_documents).post(webui::api::add_document),
        )
        .route(
            "/api/documents/{id}",
            get(webui::api::get_document)
                .put(webui::api::update_document)
                .delete(webui::api::delete_document),
        )
        .route("/api/search", get(webui::api::search))
        .route(
            "/api/tasks",
            get(webui::api::list_tasks).post(webui::api::create_task),
        )
        .route(
            "/api/tasks/{id}",
            put(webui::api::update_task).delete(webui::api::delete_task),
        )
        .route(
            "/api/projects",
            get(webui::api::list_projects).post(webui::api::create_project),
        )
        .route(
            "/api/projects/{id}",
            put(webui::api::update_project).delete(webui::api::delete_project),
        )
        .route("/api/seats", get(webui::api::list_seats))
        .route(
            "/api/notifications",
            get(webui::api::notification_list).post(webui::api::pop_notifications),
        )
        .route(
            "/api/reminders",
            get(webui::api::reminder_list).post(webui::api::reminder_create),
        )
        .route("/api/reminders/{id}", delete(webui::api::reminder_cancel))
        .route(
            "/api/focuses",
            get(webui::api::focus_list).post(webui::api::focus_add),
        )
        .route(
            "/api/focuses/{id}",
            put(webui::api::focus_update).delete(webui::api::focus_remove),
        )
        .route("/api/events", get(webui::api::sse_events))
        // ── Web UI auth (full legacy port) ──
        .route("/api/auth/register", post(auth::routes::register))
        .route("/api/auth/login", post(auth::routes::login))
        .route("/api/auth/refresh", post(auth::routes::refresh))
        .route("/api/auth/logout", post(auth::routes::logout))
        .route("/api/auth/me", get(auth::routes::me))
        .route(
            "/api/auth/oauth/yandex",
            get(auth::routes::oauth_yandex_redirect).post(auth::routes::oauth_yandex_code),
        )
        .route(
            "/api/auth/oauth/yandex/callback",
            get(auth::routes::oauth_yandex_callback),
        )
        .route(
            "/api/auth/oauth/yandex/callback_uri",
            get(auth::routes::oauth_callback_uri),
        )
        .route("/api/auth/exchange", post(auth::routes::exchange))
        .route("/api/auth/users", get(auth::routes::list_users))
        .route(
            "/api/auth/users/{user_id}/groups",
            put(auth::routes::update_user_groups),
        )
        .route(
            "/api/auth/users/{user_id}/active",
            put(auth::routes::toggle_user_active),
        )
        .route("/api/auth/groups", get(auth::routes::list_groups))
        .route(
            "/api/admin/oauth/rules",
            get(auth::routes::oauth_rules_list).post(auth::routes::oauth_rule_create),
        )
        .route(
            "/api/admin/oauth/rules/{rule_id}",
            put(auth::routes::oauth_rule_update).delete(auth::routes::oauth_rule_delete),
        )
        .route(
            "/api/admin/oauth/ya360/status",
            get(auth::routes::ya360_status),
        )
        .fallback(webui::static_files::handler)
        .layer(axum::extract::DefaultBodyLimit::max(50 * 1024 * 1024))
        // Cloned, not moved: the shutdown path below needs the engine handle
        // after the router has been handed to the server.
        .with_state(state.clone());

    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!(
        "SLC MCP listening on http://{addr}/mcp (SSE: /sse → /messages; web UI: /api, /)"
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    // Shutdown must be deterministic and bounded: systemd answers a stuck
    // stop with a SIGKILL, and a SIGKILL in the middle of a vault snapshot is
    // what leaves orphan git objects in the vault. The signal only arms the
    // drain; the drain itself is bounded below (in-flight requests keep a
    // short grace window, long-lived SSE streams do not get to hold the
    // process forever).
    let grace = env_duration("SLC_SHUTDOWN_GRACE_SECS", DEFAULT_SHUTDOWN_GRACE);
    let (shutdown_armed, arm_drain) = tokio::sync::oneshot::channel::<()>();
    // `WithGracefulShutdown` is a builder, not a future: `.into_future()` is
    // what the previous `.await` on it desugared to. It runs as a task so the
    // accept loop can be stopped from the outside (abort) instead of relying on
    // dropping the future mid-await.
    let serve = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = arm_drain.await;
        })
        .into_future();
    let drained = await_bounded_shutdown(
        tokio::spawn(serve),
        shutdown_signal(),
        grace,
        shutdown_armed,
    )
    .await?;
    if drained {
        tracing::info!("SLC MCP stopped gracefully");
    } else {
        tracing::warn!(
            grace_secs = grace.as_secs(),
            "graceful shutdown window elapsed — abandoned SSE/idle connections were dropped"
        );
    }
    // Return normally from an async `main` and the tokio runtime teardown waits
    // for outstanding `spawn_blocking` tasks (the vault Git snapshot), which the
    // repo already documents as a permanent hang (see `Cmd::ReindexEmbeddings`).
    // The snapshot is flushed under a bound; then the process exits explicitly.
    let flush = env_duration("SLC_SHUTDOWN_FLUSH_SECS", DEFAULT_SHUTDOWN_FLUSH);
    match tokio::time::timeout(flush, state.engine.flush_pending(flush)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!("vault flush error: {error}"),
        Err(_) => tracing::warn!(
            flush_secs = flush.as_secs(),
            "vault flush exceeded its bound; exiting anyway"
        ),
    }
    exit_without_runtime_teardown()
}

/// How long a graceful shutdown may spend draining open connections before they
/// are dropped. Overridable with `SLC_SHUTDOWN_GRACE_SECS`; must stay well below
/// the unit's `TimeoutStopSec`.
const DEFAULT_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(10);
/// Bound for the final vault snapshot flush. Overridable with
/// `SLC_SHUTDOWN_FLUSH_SECS`.
const DEFAULT_SHUTDOWN_FLUSH: std::time::Duration = std::time::Duration::from_secs(20);

/// Read a seconds-valued override from the environment, falling back to
/// `default` for an absent, unparsable or zero value (a zero bound would make
/// the shutdown path meaningless).
fn env_duration(name: &str, default: std::time::Duration) -> std::time::Duration {
    match std::env::var(name) {
        Ok(raw) => match raw.trim().parse::<u64>() {
            Ok(secs) if secs > 0 => std::time::Duration::from_secs(secs),
            _ => {
                tracing::warn!("{name}={raw:?} is not a positive number of seconds; using default");
                default
            }
        },
        Err(_) => default,
    }
}

/// Run the server task until it finishes, but arm its graceful shutdown from
/// `signal` and bound the drain with `grace`. Returns `true` when the server
/// drained inside the bound, `false` when the bound elapsed and the accept loop
/// was aborted instead.
///
/// Why a bound is needed: [`axum::serve`]'s `with_graceful_shutdown` waits for
/// *every* connection to finish, and an SSE stream (`/sse`, `/mcp` GET,
/// `/api/events`) never finishes on its own — a client that stays connected (or
/// disappears without a clean FIN) kept the process alive until systemd
/// escalated to SIGKILL (`stop-sigterm timed out. Killing.`), and that SIGKILL
/// is what tears a vault snapshot in half. In-flight requests still get the
/// whole `grace` window; only what is still open at the deadline is abandoned.
///
/// The remaining connections are not dropped by this function: axum spawns one
/// task per connection and owns it, so the shutdown path relies on the process
/// exiting right after (see [`exit_without_runtime_teardown`]) to close them.
/// Aborting the server task is what stops new connections from being accepted.
///
/// `arm` is the sender half of the trigger handed to `with_graceful_shutdown`;
/// it is fired only after the signal is observed.
async fn await_bounded_shutdown<F>(
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    signal: F,
    grace: std::time::Duration,
    arm: tokio::sync::oneshot::Sender<()>,
) -> anyhow::Result<bool>
where
    F: std::future::Future<Output = ()>,
{
    let mut server = server;
    tokio::select! {
        // A server that stops on its own never reaches the drain below.
        result = &mut server => {
            join_result(result)?;
            return Ok(true);
        }
        () = signal => {}
    }
    let _ = arm.send(());
    match tokio::time::timeout(grace, &mut server).await {
        Ok(result) => {
            join_result(result)?;
            Ok(true)
        }
        Err(_) => {
            server.abort();
            Ok(false)
        }
    }
}

/// Turn a finished server task into a result: a panic in the accept loop is an
/// error, not a silent `Ok`.
fn join_result(result: Result<std::io::Result<()>, tokio::task::JoinError>) -> anyhow::Result<()> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(anyhow::Error::from(error)),
        Err(error) => Err(anyhow::anyhow!("server task failed: {error}")),
    }
}

/// Leave the process without the runtime teardown described above. stdout is
/// flushed first: `exit()` skips the buffered stdio flush, and log lines were
/// observed missing from a redirected journal after the same pattern in
/// `Cmd::ReindexEmbeddings`.
fn exit_without_runtime_teardown() -> ! {
    use std::io::Write as _;
    let _ = std::io::stdout().flush();
    std::process::exit(0);
}

/// Wait for Ctrl-C or SIGTERM (docker stop) — clean shutdown so SSE clients
/// see a proper close and reconnect instead of a dropped connection.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

// Hard-disabled until Hermes abort proof and protected ingress make all-attempt
// terminal verification sufficient. This is deliberately not an env toggle.
const ADMISSION_READY: bool = false;

// The service and verifier credentials are independent of MCP seat tokens.
// Missing configuration is always a denial; none of these endpoints authenticates
// with X-Seat-ID or a manager principal.
fn attempt_auth(headers: &axum::http::HeaderMap, variable: &str) -> bool {
    let Ok(secret) = std::env::var(variable) else {
        return false;
    };
    if secret.len() < 32 {
        return false;
    }
    let Some(received) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
    else {
        return false;
    };
    use hmac::Mac;
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts arbitrary key sizes");
    mac.update(b"slc-service-auth-v1");
    let expected = mac.finalize().into_bytes();
    let mut actual = hmac::Hmac::<sha2::Sha256>::new_from_slice(received.as_bytes())
        .expect("HMAC accepts arbitrary key sizes");
    actual.update(b"slc-service-auth-v1");
    actual.verify_slice(&expected).is_ok()
}

fn attempt_ticket(reservation: &Value) -> Option<String> {
    use base64::Engine;
    use hmac::Mac;
    let secret = std::env::var("SLC_ATTEMPT_SIGNING_SECRET").ok()?;
    if secret.len() < 32 {
        return None;
    }
    // serde's struct serializer preserves this exact field order; neither
    // whitespace nor object-map sorting is part of the signed wire format.
    #[derive(serde::Serialize)]
    struct Ticket<'a> {
        v: u8,
        aud: &'static str,
        attempt_id: &'a str,
        task_id: &'a str,
        assignee: &'a str,
        profile: &'a str,
        queue_ready_event_id: &'a str,
        payload_sha256: &'a str,
        transport_key: &'a str,
        attempt_no: u64,
        issued_at: i64,
        expires_at: i64,
    }
    let ticket = Ticket {
        v: 1,
        aud: "Hermes workflow",
        attempt_id: reservation["attempt_id"].as_str()?,
        task_id: reservation["task_id"].as_str()?,
        assignee: reservation["assignee"].as_str()?,
        profile: reservation["profile"].as_str()?,
        queue_ready_event_id: reservation["queue_ready_event_id"].as_str()?,
        payload_sha256: reservation["payload_sha256"].as_str()?,
        transport_key: reservation["transport_key"].as_str()?,
        attempt_no: reservation["attempt_no"].as_u64()?,
        issued_at: reservation["issued_at"].as_i64()?,
        expires_at: reservation["expires_at"].as_i64()?,
    };
    let payload = serde_json::to_vec(&ticket).ok()?;
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(payload);
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(b"slc-attempt-v1.");
    mac.update(encoded.as_bytes());
    let signature =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Some(format!("{encoded}.{signature}"))
}

fn protected_profile_map(engine: &SlcEngine) -> Option<std::collections::HashMap<String, String>> {
    let map: std::collections::HashMap<String, String> =
        serde_json::from_str(&std::env::var("SLC_ATTEMPT_PROFILE_MAP").ok()?).ok()?;
    if map.is_empty()
        || engine.config.protected_workflow_principals.is_empty()
        || engine.config.protected_workflow_principals.contains("*")
        || map.len() != engine.config.protected_workflow_principals.len()
        || map.iter().any(|(role, profile)| {
            !engine.workflow_principal_protected(role)
                || engine.workflow_seat(role).is_none()
                || profile.is_empty()
                || profile.len() > 200
                || !profile
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
    {
        return None;
    }
    Some(map)
}

fn service_url(base: &str, path: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(base).ok()?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !(url.scheme() == "https"
            || (url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "::1"))))
    {
        return None;
    }
    let mut prefix = url.path().trim_end_matches('/').to_string();
    prefix.push('/');
    url.join(&format!("{prefix}{path}")).ok()
}

fn readiness_fields(value: &Value, profile: &str, fields: &[&str]) -> bool {
    value.get("profile").and_then(Value::as_str) == Some(profile)
        && fields
            .iter()
            .all(|field| value.get(*field).and_then(Value::as_bool) == Some(true))
}

// A bounded, authenticated remote probe is mandatory, but never sufficient:
// the local all-attempt finalization/abort fence must first be proven complete.
async fn protected_remote_readiness(engine: &SlcEngine) -> bool {
    if engine.config.storage != slc_core::StorageKind::Sqlite {
        return false;
    }
    let Some(profiles) = protected_profile_map(engine) else {
        return false;
    };
    let Ok(hermes_base) = std::env::var("HERMES_WORKFLOW_BASE_URL") else {
        return false;
    };
    let Ok(swarm_base) = std::env::var("SWARM_TASK_BASE_URL") else {
        return false;
    };
    let Ok(hermes_key) = std::env::var("HERMES_WORKFLOW_SERVICE_KEY") else {
        return false;
    };
    let Ok(swarm_key) = std::env::var("SWARM_TASK_SERVICE_TOKEN") else {
        return false;
    };
    if hermes_key.len() < 32
        || swarm_key.len() < 32
        || std::env::var("SLC_ATTEMPT_SIGNING_SECRET").map_or(true, |secret| secret.len() < 32)
        || std::env::var("SLC_ATTEMPT_SERVICE_TOKEN").map_or(true, |secret| secret.len() < 32)
        || std::env::var("SLC_ATTEMPT_VERIFY_TOKEN").map_or(true, |secret| secret.len() < 32)
    {
        return false;
    }
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(3))
        .redirect(reqwest::redirect::Policy::none())
        .build()
    else {
        return false;
    };
    for (role, profile) in profiles {
        let Ok(parsed) = reqwest::Url::parse(&hermes_base) else {
            return false;
        };
        if parsed.path().contains("/p/")
            && !parsed
                .path()
                .trim_end_matches('/')
                .ends_with(&format!("/p/{profile}"))
        {
            return false;
        }
        let prefix = if parsed.path().contains("/p/") {
            String::new()
        } else {
            format!("p/{profile}/")
        };
        let Some(hermes) = service_url(
            &hermes_base,
            &format!("{prefix}v1/workflow-profile/readiness"),
        ) else {
            return false;
        };
        // Hermes serves profile routes through /p/<profile>/... when multiplexed.
        // A single-profile base URL may already contain /p/<profile>/.
        let Some(swarm) = service_url(
            &swarm_base,
            &format!("internal/task-transport/readiness/{role}"),
        ) else {
            return false;
        };
        let Ok(hermes_response) = client.get(hermes).bearer_auth(&hermes_key).send().await else {
            return false;
        };
        if !hermes_response.status().is_success() {
            return false;
        }
        let Ok(hermes_value) = hermes_response.json::<Value>().await else {
            return false;
        };
        if !readiness_fields(
            &hermes_value,
            &profile,
            &[
                "protected",
                "workflow_admission_enabled",
                "generic_runs_denied",
            ],
        ) {
            return false;
        }
        let Ok(swarm_response) = client.get(swarm).bearer_auth(&swarm_key).send().await else {
            return false;
        };
        if !swarm_response.status().is_success() {
            return false;
        }
        let Ok(swarm_value) = swarm_response.json::<Value>().await else {
            return false;
        };
        if !readiness_fields(
            &swarm_value,
            &profile,
            &[
                "protected",
                "generic_dispatch_denied",
                "ingress_ready",
                "ledger_complete",
            ],
        ) {
            return false;
        }
    }
    true
}

async fn admission_ready(engine: &SlcEngine) -> bool {
    // No env override: this compile-time safety latch is removed only once
    // cross-process all-attempt stop + pre-POST abort proof are implemented.
    ADMISSION_READY && protected_remote_readiness(engine).await
}

async fn attempt_capabilities(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_VERIFY_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(json!({"admission_ready":admission_ready(&state.engine).await})).into_response()
}

async fn attempt_reserve(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_SERVICE_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !admission_ready(&state.engine).await {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Some(profiles) = protected_profile_map(&state.engine) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let fields = [
        "task_id",
        "assignee",
        "profile",
        "queue_ready_event_id",
        "payload_sha256",
        "transport_key",
    ];
    let [
        Some(task_id),
        Some(assignee),
        Some(profile),
        Some(event_id),
        Some(digest),
        Some(key),
    ] = fields.map(|field| body.get(field).and_then(Value::as_str))
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if profiles.get(assignee).map(String::as_str) != Some(profile) {
        return StatusCode::FORBIDDEN.into_response();
    }
    match state.engine.workflow_reserve_attempt(task_id, assignee, profile, event_id, digest, key).await {
        Ok(reservation) => match attempt_ticket(&reservation) {
            Some(ticket) => (StatusCode::OK, Json(json!({"attempt_id":reservation["attempt_id"],
                "attempt_no":reservation["attempt_no"], "expires_at":reservation["expires_at"],"ticket":ticket}))).into_response(),
            None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        Err(error) => (StatusCode::CONFLICT, Json(json!({"error":error.to_string()}))).into_response(),
    }
}

// Hermes is a separate trust domain. Verify its persisted registry over a
// bounded authenticated request; never use a caller's asserted run/status.
fn hermes_attempt_client(
    attempt_id: &str,
    profile: &str,
) -> Result<(reqwest::Client, reqwest::Url, String), String> {
    let base = std::env::var("HERMES_WORKFLOW_BASE_URL").map_err(|_| "Hermes base URL missing")?;
    let key =
        std::env::var("HERMES_WORKFLOW_SERVICE_KEY").map_err(|_| "Hermes service key missing")?;
    if key.len() < 32
        || attempt_id.is_empty()
        || attempt_id.len() > 200
        || !attempt_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("invalid Hermes registry configuration or attempt ID".into());
    }
    if profile.is_empty()
        || !profile
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("invalid Hermes profile".into());
    }
    let parsed = reqwest::Url::parse(&base).map_err(|_| "invalid Hermes base URL")?;
    let scoped = parsed.path().contains("/p/");
    if scoped
        && !parsed
            .path()
            .trim_end_matches('/')
            .ends_with(&format!("/p/{profile}"))
    {
        return Err("Hermes profile-scoped URL does not match reservation".into());
    }
    let path = if scoped {
        format!("v1/workflow-attempts/{attempt_id}")
    } else {
        format!("p/{profile}/v1/workflow-attempts/{attempt_id}")
    };
    let endpoint = service_url(&base, &path).ok_or("invalid Hermes registry endpoint")?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| e.to_string())?;
    Ok((client, endpoint, key))
}

async fn hermes_attempt(attempt_id: &str, profile: &str) -> Result<Value, String> {
    let (client, endpoint, key) = hermes_attempt_client(attempt_id, profile)?;
    let response = client
        .get(endpoint)
        .bearer_auth(key)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!("Hermes registry returned {}", response.status()));
    }
    response.json::<Value>().await.map_err(|e| e.to_string())
}

fn hermes_abort_receipt<'a>(reservation: &Value, observed: &'a Value) -> Option<&'a str> {
    if !hermes_tuple_fields_match(reservation, observed)
        || observed.get("run_id") != Some(&Value::Null)
        || observed["status"].as_str() != Some("aborted")
        || observed["active"].as_bool() != Some(false)
        || observed["aborted"].as_bool() != Some(true)
    {
        return None;
    }
    observed["abort_receipt"]
        .as_str()
        .filter(|receipt| !receipt.trim().is_empty() && receipt.len() <= 500)
}

// POST's response and a separate authenticated GET must agree on the
// immutable receipt and all identity fields. Neither a caller's claim nor a
// missing/expired reservation is ever evidence of a Hermes abort.
async fn hermes_abort(reservation: &Value) -> Result<Value, String> {
    let attempt_id = reservation["attempt_id"]
        .as_str()
        .ok_or("missing attempt id")?;
    let ticket = attempt_ticket(reservation)
        .ok_or("attempt signing secret missing or reservation corrupt")?;
    let profile = reservation["profile"]
        .as_str()
        .ok_or("missing Hermes profile")?;
    let (client, endpoint, key) = hermes_attempt_client(attempt_id, profile)?;
    hermes_abort_with_client(reservation, &ticket, &client, endpoint, &key).await
}

async fn hermes_abort_with_client(
    reservation: &Value,
    ticket: &str,
    client: &reqwest::Client,
    endpoint: reqwest::Url,
    key: &str,
) -> Result<Value, String> {
    let abort_url = reqwest::Url::parse(&format!("{endpoint}/abort"))
        .map_err(|_| "invalid Hermes abort endpoint")?;
    let response = client
        .post(abort_url)
        .bearer_auth(key)
        .json(&json!({"ticket":ticket}))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!("Hermes abort returned {}", response.status()));
    }
    let posted: Value = response.json().await.map_err(|e| e.to_string())?;
    let response = client
        .get(endpoint)
        .bearer_auth(key)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!("Hermes registry returned {}", response.status()));
    }
    let observed: Value = response.json().await.map_err(|e| e.to_string())?;
    let post_receipt =
        hermes_abort_receipt(reservation, &posted).ok_or("Hermes abort POST receipt invalid")?;
    let get_receipt =
        hermes_abort_receipt(reservation, &observed).ok_or("Hermes abort GET receipt invalid")?;
    // The two endpoints may include different volatile/diagnostic fields.
    // Match the durable proof and the reservation identity, not their entire JSON bodies.
    if post_receipt != get_receipt {
        return Err("Hermes abort receipts disagree".into());
    }
    Ok(observed)
}

fn hermes_tuple_fields_match(reservation: &Value, observed: &Value) -> bool {
    for field in [
        "attempt_id",
        "task_id",
        "assignee",
        "profile",
        "queue_ready_event_id",
        "payload_sha256",
        "transport_key",
        "attempt_no",
    ] {
        if reservation.get(field).is_none() || reservation.get(field) != observed.get(field) {
            return false;
        }
    }
    true
}

fn hermes_exact_tuple(
    reservation: &Value,
    observed: &Value,
    run_id: &str,
    status: &str,
    active: bool,
) -> bool {
    hermes_tuple_fields_match(reservation, observed)
        && observed["run_id"].as_str() == Some(run_id)
        && observed["status"].as_str() == Some(status)
        && observed["active"].as_bool() == Some(active)
}

// The complete SQLite attempt set is the only source of identities; a caller
// must never choose a single run as a shortcut. This check is only sufficient
// once a durable Swarm fence has serialized every in-flight dispatch with the
// snapshot AND remains in force through the SLC terminal transaction.
#[allow(dead_code)] // staged behind the cross-service fence capability latch
async fn verify_all_task_attempts_stopped(
    engine: &SlcEngine,
    task_id: &str,
) -> Result<bool, String> {
    let attempts = engine
        .store()
        .list_task_attempts(task_id)
        .await
        .map_err(|e| e.to_string())?;
    if attempts.is_empty() {
        return Ok(false);
    }
    let mut identities = std::collections::HashSet::new();
    for reservation in attempts {
        let id = reservation["attempt_id"]
            .as_str()
            .ok_or("corrupt attempt reservation")?;
        if reservation["task_id"].as_str() != Some(task_id) || !identities.insert(id.to_string()) {
            return Ok(false);
        }
        let profile = reservation["profile"]
            .as_str()
            .ok_or("missing Hermes profile")?;
        let observed = hermes_attempt(id, profile).await?;
        if !attempt_terminal_proof(&reservation, &observed) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn attempt_terminal_proof(reservation: &Value, observed: &Value) -> bool {
    if !hermes_tuple_fields_match(reservation, observed) {
        return false;
    }
    match (
        reservation.get("bound_run_id"),
        reservation.get("abort_receipt"),
    ) {
        (Some(Value::String(run_id)), None) if !run_id.is_empty() => {
            reservation["start_event_id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
                && hermes_exact_tuple(reservation, observed, run_id, "cancelled", false)
        }
        (None, Some(receipt)) if reservation.get("start_event_id").is_none() => {
            hermes_abort_receipt(reservation, observed).is_some_and(|proof| {
                receipt["abort_receipt"].as_str() == Some(proof)
                    && receipt["status"].as_str() == Some("aborted")
                    && receipt["run_id"].is_null()
                    && receipt["active"].as_bool() == Some(false)
                    && receipt["aborted"].as_bool() == Some(true)
                    && hermes_tuple_fields_match(reservation, receipt)
            })
        }
        _ => false,
    }
}

// This is intentionally not backed by MCP seat credentials. An SLC SQLite
// cancellation intent could fence future SLC reservations, and Hermes' durable
// abort tombstone can fence an in-flight POST on *one Hermes registry*. Neither
// proves all runs are stopped with the current cross-service protocol:
//
// * A task predating protected ingress has no immutable proof that generic
//   (ticketless) runs were denied throughout its lifetime. A configured
//   workflow_generation is not that proof: it may predate enforcement.
// * Hermes readiness attests a profile name and current generic denial, but
//   not the persistent registry/installation identity or denial epoch. If a
//   gateway routes POST to installation B and the abort and GET to A, A can
//   persist an aborted/null-run tombstone while B has an active run for the
//   identical ticket. Neither the matching receipt nor SLC's complete local
//   reservation list detects B. A signing-key rotation also makes historical
//   reservations impossible to abort with the newly configured key.
//
// Therefore even a service token and a claimed all-attempt check cannot
// release the FIFO lane. Keep 503 until those attestations and an atomic
// SQLite intent/terminal transition are implemented and tested end-to-end.
async fn attempt_finalize_cancel(
    State(_state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(_body): Json<Value>,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_FINALIZE_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({"finalize_ready":false,
        "error":"protected cancellation lacks historical generic-deny and single-registry/keyset proof; FIFO lane remains held"}))).into_response()
}

async fn attempt_abort(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    axum::extract::Path(attempt_id): axum::extract::Path<String>,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_SERVICE_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if state.engine.config.storage != slc_core::StorageKind::Sqlite {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let reservation = match state.engine.store().get_task_attempt(&attempt_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    if reservation["attempt_id"].as_str() != Some(attempt_id.as_str())
        || reservation.get("bound_run_id").is_some()
        || reservation.get("start_event_id").is_some()
    {
        return StatusCode::CONFLICT.into_response();
    }
    // An already-aborted reservation is still checked against Hermes on every
    // replay. Never answer success solely from SLC's local projection.
    let receipt = match hermes_abort(&reservation).await {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(attempt_id, %error, "workflow attempt abort unconfirmed");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    match state.engine.store().abort_task_attempt(&attempt_id, &reservation, &receipt).await {
        Ok(value) => (StatusCode::OK, Json(json!({"attempt_id":attempt_id,
            "task_id":value["task_id"],"status":"aborted","abort_receipt":receipt["abort_receipt"]}))).into_response(),
        Err(_) => StatusCode::CONFLICT.into_response(),
    }
}

async fn attempt_bind(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_SERVICE_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !admission_ready(&state.engine).await {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if state.engine.config.storage != slc_core::StorageKind::Sqlite {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let (Some(attempt_id), Some(run_id)) = (body["attempt_id"].as_str(), body["run_id"].as_str())
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let reservation = match state.engine.store().get_task_attempt(attempt_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let Some(profile) = reservation["profile"].as_str() else {
        return StatusCode::CONFLICT.into_response();
    };
    let observed = match hermes_attempt(attempt_id, profile).await {
        Ok(value) => value,
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    if !hermes_exact_tuple(&reservation, &observed, run_id, "held", true) {
        return (StatusCode::CONFLICT, Json(json!({"admitted":false}))).into_response();
    }
    match state
        .engine
        .store()
        .bind_task_attempt(attempt_id, run_id)
        .await
    {
        Ok(value) => (
            StatusCode::OK,
            Json(json!({"admitted":true,"attempt_id":attempt_id,
            "task_id":value["task_id"],"assignee":value["assignee"],"profile":value["profile"],
            "start_event_id":value["start_event_id"],"run_id":run_id})),
        )
            .into_response(),
        Err(_) => StatusCode::CONFLICT.into_response(),
    }
}

async fn attempt_admission(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    axum::extract::Path(attempt_id): axum::extract::Path<String>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    if !attempt_auth(&headers, "SLC_ATTEMPT_VERIFY_TOKEN") {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !admission_ready(&state.engine).await {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"admitted":false})),
        )
            .into_response();
    }
    let Some(run_id) = query.get("run_id").filter(|id| !id.is_empty()) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let reservation = match state.engine.store().get_task_attempt(&attempt_id).await {
        Ok(Some(value)) => value,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    if reservation["bound_run_id"].as_str() != Some(run_id.as_str())
        || reservation["start_event_id"].as_str().is_none()
    {
        return (StatusCode::CONFLICT, Json(json!({"admitted":false}))).into_response();
    }
    let Some(profile) = reservation["profile"].as_str() else {
        return StatusCode::CONFLICT.into_response();
    };
    let observed = match hermes_attempt(&attempt_id, profile).await {
        Ok(value) => value,
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    if !hermes_exact_tuple(&reservation, &observed, run_id, "held", true) {
        return (StatusCode::CONFLICT, Json(json!({"admitted":false}))).into_response();
    }
    match state.engine.store().get_record("task_events_v1", reservation["start_event_id"].as_str().unwrap()).await {
        Ok(Some(event)) if event["task_id"] == reservation["task_id"] && event["kind"] == "started"
            && event["metadata"]["run_id"] == *run_id =>
            (StatusCode::OK, Json(json!({"admitted":true,"attempt_id":attempt_id,
                "task_id":reservation["task_id"],"assignee":reservation["assignee"],
                "start_event_id":reservation["start_event_id"],"run_id":run_id,"profile":reservation["profile"]}))).into_response(),
        _ => (StatusCode::CONFLICT, Json(json!({"admitted":false}))).into_response(),
    }
}

async fn health(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({
        "status": if state.engine.health().await { "ok" } else { "degraded" },
        "server": concat!("slc-mcp ", env!("CARGO_PKG_VERSION")),
        "services": { "storage": state.engine.health().await },
    }))
}

/// Streamable-HTTP SSE endpoint. Emits an `endpoint` event pointing the
/// client at `/messages`, then streams server→client notifications for the
/// seat supplied via `X-Seat-ID` (or `?seat=`).
///
/// Authentication: in `bearer_plus_seat` mode a valid `Authorization: Bearer`
/// is required (same rule as `/mcp`); otherwise any non-empty seat is
/// accepted (legacy behaviour).
async fn sse_endpoint(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> axum::response::Response {
    let seat = seat_from_request(&headers)
        .or_else(|| params.get("seat").cloned())
        .unwrap_or_default();
    let mode = slc_core::auth_mode_from_env();
    let bearer = bearer_from_request(&headers);
    if mode == slc_core::AuthMode::BearerPlusSeat {
        match slc_core::authenticate(mode, Some(&seat), bearer.as_deref()) {
            Ok(Some(_)) => {}
            _ => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({"error": "missing/invalid Authorization: Bearer token"})),
                )
                    .into_response();
            }
        }
    }
    let rx = state.events.subscribe();

    let stream: std::pin::Pin<
        Box<dyn futures::stream::Stream<Item = Result<Event, std::convert::Infallible>> + Send>,
    > = Box::pin(async_stream::stream! {
        // Tell the client where to POST JSON-RPC.
        yield Ok(Event::default()
            .event("endpoint")
            .data("/messages")
            .id("endpoint"));
        let mut rx = rx;
        loop {
            match rx.recv().await {
                Ok(evt) => {
                    // Only forward events for this seat (deny-by-default —
                    // see seat_matches_event).
                    let seat_matches = seat_matches_event(&evt, &seat);
                    if seat_matches {
                        // Standard JSON-RPC traffic (legacy replies and
                        // server-initiated sampling requests) uses an MCP
                        // `message` event with the raw JSON-RPC envelope.
                        // Internal lifecycle events retain the custom
                        // `notification` event and wrapper metadata.
                        if let Some((event_name, payload)) = sse_delivery(&evt) {
                            yield Ok(Event::default().event(event_name).data(payload.to_string()));
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(15)))
        .into_response()
}

/// Streamable-HTTP messages endpoint — accepts JSON-RPC and returns the
/// response inline (matching the MCP Streamable HTTP spec for single
/// responses). The optional `sessionId` header is echoed back.
async fn messages(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<Value>,
) -> axum::response::Response {
    // JSON-RPC notifications never receive a JSON-RPC response.  Streamable
    // HTTP represents successful notification acceptance as HTTP 202 with an
    // empty body (MCP 2025-03-26, Transports).  This path is shared with the
    // legacy SSE transport so standard SDKs do not receive a fabricated
    // response with `id: null` on their /messages POST.
    if is_jsonrpc_notification(&req) {
        return StatusCode::ACCEPTED.into_response();
    }
    let sid = headers
        .get("sessionId")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let seat = seat_from_request(&headers).unwrap_or_default();
    let (status, Json(body)) = mcp_request(State(state.clone()), headers, Json(req)).await;
    // The response is delivered via TWO paths at once:
    // 1. The `message` SSE event on the /sse stream — legacy-SSE clients
    //    (SDK SSEClientTransport) ignore the POST body and await the
    //    response there;
    // 2. the inline body — streamable-HTTP clients and hybrid clients that
    //    read the response from the body.
    // The extra channel is simply ignored by a client whose pending request
    // is already resolved.
    if body.get("id").is_some() {
        let _ = state.events.send(json!({
            "type": "rpc_response",
            "seat_id": seat,
            "response": body,
        }));
    }
    if let Some(sid) = sid {
        if body.get("result").is_some() {
            let mut b = body;
            if let Some(obj) = b.as_object_mut() {
                obj.insert("_sessionId".into(), Value::String(sid));
            }
            (status, Json(b)).into_response()
        } else {
            (status, Json(body)).into_response()
        }
    } else {
        (status, Json(body)).into_response()
    }
}

/// Minimum length of the operator stop credential; shorter values disable the
/// endpoints instead of weakening them.
const OPERATOR_STOP_TOKEN_MIN_LEN: usize = 32;

/// Authorize an operator stop-controller request. The credential lives only in
/// the host service environment (`SLC_OPERATOR_STOP_TOKEN`); agent seats never
/// see it, so a seat header alone can never reach these endpoints. A missing
/// or short token disables them (503) rather than leaving them open.
fn operator_stop_authorized(
    headers: &axum::http::HeaderMap,
) -> Result<(), Box<axum::response::Response>> {
    operator_stop_authorized_with(
        headers,
        &std::env::var("SLC_OPERATOR_STOP_TOKEN").unwrap_or_default(),
    )
}

fn operator_stop_authorized_with(
    headers: &axum::http::HeaderMap,
    expected: &str,
) -> Result<(), Box<axum::response::Response>> {
    let expected = expected.trim();
    if expected.len() < OPERATOR_STOP_TOKEN_MIN_LEN {
        return Err(Box::new(
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"success": false, "error": "operator stop endpoints are disabled (SLC_OPERATOR_STOP_TOKEN is not configured)"})),
            )
                .into_response(),
        ));
    }
    let provided = bearer_from_request(headers).unwrap_or_default();
    use sha2::Digest as _;
    let matches =
        sha2::Sha256::digest(provided.as_bytes()) == sha2::Sha256::digest(expected.as_bytes());
    if !matches {
        return Err(Box::new(
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({"success": false, "error": "invalid operator stop credential"})),
            )
                .into_response(),
        ));
    }
    Ok(())
}

fn operator_error(error: slc_core::SlcError) -> axum::response::Response {
    let status = match &error {
        slc_core::SlcError::NotFound(_) => StatusCode::NOT_FOUND,
        slc_core::SlcError::InvalidInput(_) | slc_core::SlcError::PermissionDenied(_) => {
            StatusCode::CONFLICT
        }
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (
        status,
        Json(json!({"success": false, "error": error.to_string()})),
    )
        .into_response()
}

async fn operator_list_task_stops(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    if let Err(response) = operator_stop_authorized(&headers) {
        return *response;
    }
    match state.engine.workflow_list_task_stop_requests().await {
        Ok(requests) => Json(json!({"success": true, "requests": requests})).into_response(),
        Err(error) => operator_error(error),
    }
}

async fn operator_claim_task_stop(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    if let Err(response) = operator_stop_authorized(&headers) {
        return *response;
    }
    let task_id = body.get("task_id").and_then(Value::as_str).unwrap_or("");
    let claim_id = body.get("claim_id").and_then(Value::as_str).unwrap_or("");
    match state
        .engine
        .workflow_claim_task_stop(task_id, claim_id)
        .await
    {
        Ok(request) => Json(json!({"success": true, "request": request})).into_response(),
        Err(error) => operator_error(error),
    }
}

async fn operator_finalize_task_stop(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    if let Err(response) = operator_stop_authorized(&headers) {
        return *response;
    }
    let task_id = body.get("task_id").and_then(Value::as_str).unwrap_or("");
    let claim_id = body.get("claim_id").and_then(Value::as_str).unwrap_or("");
    let evidence = body.get("evidence").cloned().unwrap_or(Value::Null);
    let engine = &state.engine;
    match engine
        .workflow_finalize_task_stop(task_id, claim_id, evidence)
        .await
    {
        Ok(done) => {
            if !done.superseded
                && let Some(assignee) = done.task.assignee.as_deref()
                && let Some(target_seat) = engine.workflow_seat(assignee)
            {
                let _ = state.events.send(json!({
                    "type": "task_cancelled",
                    "seat_id": target_seat,
                    "task_id": done.task.task_id,
                    "event_id": done.event.event_id,
                    "actor": done.event.actor,
                }));
            }
            let next_delivery = done
                .next_ready_task
                .as_ref()
                .filter(|next| {
                    next.assignee
                        .as_deref()
                        .is_some_and(|p| !engine.workflow_principal_held(p))
                })
                .map(|next| {
                    workflow_delivery_if_released(
                        engine,
                        next.assignee.as_deref(),
                        &next.task_id,
                        next.queue_ready_event_id.as_deref(),
                        "ready",
                    )
                });
            Json(json!({
                "success": true,
                "superseded": done.superseded,
                "task": done.task,
                "event": done.event,
                "request": done.request,
                "next_ready_task": done.next_ready_task,
                "next_wake_recommended": next_delivery.is_some(),
                "next_delivery": next_delivery,
                "issuer_delivery": workflow_delivery_if_released(
                    engine,
                    done.task.issuer.as_deref(),
                    &done.task.task_id,
                    Some(&done.event.event_id),
                    if done.superseded { "report" } else { "cancelled" },
                ),
            }))
            .into_response()
        }
        Err(error) => operator_error(error),
    }
}

/// Resolve the seat from the `X-Seat-ID` header (auto-provision on miss).
fn seat_from_request(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get("x-seat-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Resolve the bearer token from the `Authorization: Bearer …` header.
fn bearer_from_request(headers: &axum::http::HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PaginationPolicy {
    enabled: bool,
    page_token_limit: Option<usize>,
    context_token_limit: Option<usize>,
}

/// Resolve the response-shaping policy for one MCP connection. Custom HTTP
/// headers are transport metadata, not protocol changes: clients that do not
/// send them continue to receive the server defaults.
fn pagination_policy_from_request(headers: &axum::http::HeaderMap) -> PaginationPolicy {
    let enabled = headers
        .get("x-slc-pagination")
        .and_then(|value| value.to_str().ok())
        .and_then(parse_pagination_enabled)
        .unwrap_or_else(slc_core::pagination::pagination_enabled_from_env);
    let page_token_limit = headers
        .get("x-slc-page-token-limit")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<usize>().ok())
        .map(slc_core::pagination::normalize_page_token_limit);
    let context_token_limit = headers
        .get("x-slc-context-token-limit")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0);
    PaginationPolicy {
        enabled,
        page_token_limit,
        context_token_limit,
    }
}

fn parse_pagination_enabled(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" | "enabled" => Some(true),
        "0" | "false" | "no" | "off" | "disabled" => Some(false),
        _ => None,
    }
}

fn effective_context_token_limit(connection_limit: Option<usize>, seat_limit: usize) -> usize {
    connection_limit.unwrap_or(seat_limit)
}

#[axum::debug_handler]
async fn mcp(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<Value>,
) -> axum::response::Response {
    // Notifications are intentionally accepted before seat authentication:
    // initialize/list/ping are likewise connection-level operations, and an
    // `initialized` notification carries no tool data.  Unknown notifications
    // are ignored as required by JSON-RPC rather than answered with an error.
    if is_jsonrpc_notification(&req) {
        return StatusCode::ACCEPTED.into_response();
    }

    let initialize = is_initialize_request(&req);
    let sse_only = accepts_sse_only(&headers);
    let (status, Json(body)) = mcp_request(State(state), headers, Json(req)).await;
    if sse_only && status.is_success() {
        // Strict Streamable-HTTP clients that asked for `text/event-stream`
        // only are waiting for a terminal SSE event, not for a JSON body.
        // Answer with a one-event `message` stream and close it: answering
        // plain JSON leaves such clients reporting
        // "tool call ended without a terminal event".
        let data = serde_json::to_string(&body).unwrap_or_else(|_| "{}".to_string());
        let stream = async_stream::stream! {
            yield Ok::<_, std::convert::Infallible>(
                Event::default().event("message").data(data),
            );
        };
        let mut response = Sse::new(stream).into_response();
        if initialize {
            let session_id = uuid::Uuid::new_v4().to_string();
            response.headers_mut().insert(
                HeaderName::from_static("mcp-session-id"),
                HeaderValue::from_str(&session_id).expect("UUID is a valid header value"),
            );
        }
        return response;
    }
    let mut response = (status, Json(body)).into_response();
    if initialize && response.status().is_success() {
        // Streamable HTTP clients only open their long-lived GET channel for
        // server-initiated requests after the initialization response assigns
        // a session. Without this header tools/call still works, but MCP
        // sampling deadlocks: SLC waits for createMessage while the client has
        // no receive stream. The server remains otherwise stateless; auth and
        // seat isolation are enforced independently on every GET/POST.
        let session_id = uuid::Uuid::new_v4().to_string();
        response.headers_mut().insert(
            HeaderName::from_static("mcp-session-id"),
            HeaderValue::from_str(&session_id).expect("UUID is a valid header value"),
        );
    }
    response
}

/// True when the client explicitly accepts SSE output only (`text/event-stream`
/// without `application/json` or `*/*`), i.e. it expects a terminal SSE event
/// rather than an inline JSON body.
fn accepts_sse_only(headers: &axum::http::HeaderMap) -> bool {
    let Some(accept) = headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    accept.contains("text/event-stream")
        && !accept.contains("application/json")
        && !accept.contains("*/*")
}

/// SLC keeps no transport session state, so termination is an idempotent
/// acknowledgement. Supporting DELETE prevents conforming clients from
/// reporting a spurious 405 when their Streamable HTTP session closes.
async fn mcp_session_delete() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn mcp_request(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(req): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let id = req.get("id").cloned();
    let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or(Value::Null);

    let engine = state.engine.as_ref();
    let seat_hdr = seat_from_request(&headers);
    let bearer = bearer_from_request(&headers);
    let pagination = pagination_policy_from_request(&headers);

    // Tool calls need a seat; initialize/list/ping are unauthenticated.
    if !matches!(
        method,
        "initialize" | "tools/list" | "prompts/list" | "prompts/get" | "ping"
    ) {
        let mode = slc_core::auth_mode_from_env();
        match slc_core::authenticate(mode, seat_hdr.as_deref(), bearer.as_deref()) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32001,"message":"missing/invalid X-Seat-ID header"}}),
                    ),
                );
            }
            Err(e) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32001,"message":e.to_string()}}),
                    ),
                );
            }
        }
    }

    // Resolve sampling replies only after authenticating the sender.
    if method.is_empty() && id.is_some() {
        if let Some(rid) = id.as_ref().and_then(|v| v.as_str()) {
            if let Some(tx) = state.sampling.lock().unwrap().remove(rid) {
                let text = sampling_response_text(&req).unwrap_or_default();
                let _ = tx.try_send(text);
                return (StatusCode::OK, Json(json!({})));
            }
        }
    }

    let result = match method {
        "initialize" => Ok(json!({
            "protocolVersion": "2025-03-26",
            "capabilities": { "tools": {}, "prompts": {} },
            "serverInfo": { "name": "slc-mcp", "version": env!("CARGO_PKG_VERSION") },
        })),
        // MCP ping responses must contain an object result.  Returning JSON
        // null is legal in generic JSON-RPC, but the MCP SDK models `result`
        // as an object and rejects null before the keepalive can complete.
        "ping" => Ok(ping_result()),
        "tools/list" => Ok(json!({ "tools": tools() })),
        "prompts/list" => Ok(json!({ "prompts": prompts() })),
        "prompts/get" => {
            let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            match name {
                "instructions" => Ok(json!({
                    "name": "instructions",
                    "description": "Complete agent working contract: lifecycle, document maintenance, auto_load versus references, and reflection over history",
                    "arguments": [],
                    "messages": [ { "role": "user", "content": { "type": "text", "text": INSTRUCTIONS_PROMPT } } ],
                })),
                "check_notifications" => Ok(json!({
                    "name": "check_notifications",
                    "description": "Pop pending notifications for this seat and report them to the user",
                    "arguments": [{ "name": "limit", "description": "max notifications (default 5)", "required": false }],
                })),
                _ => Err(json!({"code": -32602, "message": format!("unknown prompt: {name}")})),
            }
        }
        "tools/call" => {
            let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let seat = seat_hdr.clone().unwrap_or_default();
            // Application errors (typed SlcError failures) are returned as
            // regular MCP tool results with `isError: true`, so clients and
            // models always receive the actionable text instead of a bare
            // JSON-RPC exception. Protocol-level failures (unknown tool,
            // malformed arguments, storage bootstrap) stay JSON-RPC errors.
            match call_tool(engine, &seat, name, &args, &state.events, pagination).await {
                Ok(result) => Ok(result),
                Err(error) if error.get("kind").is_some() => {
                    let error = enrich_not_found(engine, &seat, name, &args, error).await;
                    Ok(tool_error_result(name, &error))
                }
                Err(error) => Err(error),
            }
        }
        _ => Err(json!({"code": -32601, "message": format!("method not found: {method}")})),
    };

    match result {
        Ok(result) => (
            StatusCode::OK,
            Json(json!({"jsonrpc":"2.0","id":id,"result":result})),
        ),
        Err(error) => (
            StatusCode::OK,
            Json(json!({"jsonrpc":"2.0","id":id,"error":error})),
        ),
    }
}

fn is_jsonrpc_notification(req: &Value) -> bool {
    req.get("id").is_none() && req.get("method").and_then(Value::as_str).is_some()
}

fn is_initialize_request(req: &Value) -> bool {
    req.get("method").and_then(Value::as_str) == Some("initialize") && req.get("id").is_some()
}

/// Extract text from a standard MCP `CreateMessageResult`. Current MCP uses a
/// single content block; accept the older array representation as well so a
/// rolling client upgrade cannot turn successful sampling into an empty
/// summary.
fn sampling_response_text(response: &Value) -> Option<String> {
    let content = response.pointer("/result/content")?;
    if let Some(text) = content.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    content
        .as_array()?
        .iter()
        .find_map(|block| block.get("text").and_then(Value::as_str))
        .map(str::to_string)
}

fn tools() -> Vec<Value> {
    vec![
        json!({
            "name": "search",
            "description": "Hybrid search over the knowledge base (semantic + BM25). ВЫХОД ПАГИНИРУЕТСЯ — при _pagination дочитай все страницы.",
            "inputSchema": {"type":"object","properties":{
                "query": {"type":"string","description":"search query"},
                "limit": {"type":"number","default":10}
            },"required":["query"]}
        }),
        json!({
            "name": "get_document",
            "description": "Load a document by its unique name id. Id rule: pass document_id byte-for-byte as returned by list_documents/search/get_document; never rebuild it from a human name (a stored slug may be truncated or transliterated, so a rebuilt id points elsewhere). A not-found answer echoes the exact id you sent plus the closest existing ids. ВЫХОД ПАГИНИРУЕТСЯ для больших документов: при _pagination.has_more=true ОБЯЗАТЕЛЬНО выполни точную mcp__slc__get_page({...}) команду из самого конца ответа и повторяй до has_more=false. Части part k/n вместе дают полный content.",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"}
            },"required":["document_id"]}
        }),
        json!({
            "name": "add_document",
            "description": "Add a knowledge document (projects/tasks/docs are all documents)",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"},
                "category": {"type":"string","enum":["core","module","task","project","code_snippet","documentation","skill","custom","system"]},
                "content": {"type":"string"},
                "folder": {"type":"string","description":"vault folder, e.g. projects/vassista"}
            },"required":["document_id","category","content"]}
        }),
        json!({
            "name": "remember",
            "description": "Record an episodic event (L1) — the diary entry, NOT part of the RAG store",
            "inputSchema": {"type":"object","properties":{
                "event_id": {"type":"string"},
                "content": {"type":"string"}
            },"required":["event_id","content"]}
        }),
        json!({
            "name": "recall",
            "description": "Recent episodic history for the seat (separate from KB search)",
            "inputSchema": {"type":"object","properties":{
                "limit": {"type":"number","default":10}
            },"required":[]}
        }),
        json!({
            "name": "seat_info",
            "description": "Current seat info + usage stats",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "compress_now",
            "description": "Run progressive summarization L1→L4 for the seat",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "consolidate_now",
            "description": "Extract learned facts from episodic memory",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "focus_add",
            "description": "Add a focus item (something the user is concentrating on)",
            "inputSchema": {"type":"object","properties":{
                "title": {"type":"string"},
                "description": {"type":"string","default":""},
                "priority": {"type":"number","minimum":1,"maximum":10,"default":5},
                "depends_on": {"type":"array","items":{"type":"string"},"description":"focus ids this depends on"},
                "mind_type": {"type":"string","enum":["front","planner","executor","critic","shared"]}
            },"required":["title"]}
        }),
        json!({
            "name": "focus_list",
            "description": "List active focus items for the seat. An operator may select an explicitly allowed subordinate with target_seat.",
            "inputSchema": {"type":"object","properties":{
                "mind_type": {"type":"string","enum":["front","planner","executor","critic","shared"]},
                "target_seat": {"type":"string","description":"current seat by default; cross-seat access requires operator role and SLC_SEAT_MANAGE_ACL"}
            },"required":[]}
        }),
        json!({
            "name": "focus_update",
            "description": "Update a focus item's title/description/priority/dependencies",
            "inputSchema": {"type":"object","properties":{
                "focus_id": {"type":"string"},
                "title": {"type":"string"},
                "description": {"type":"string"},
                "priority": {"type":"number","minimum":1,"maximum":10},
                "depends_on": {"type":"array","items":{"type":"string"}}
            },"required":["focus_id"]}
        }),
        json!({
            "name": "focus_remove",
            "description": "Remove a focus item (cleans up dependencies)",
            "inputSchema": {"type":"object","properties":{
                "focus_id": {"type":"string"}
            },"required":["focus_id"]}
        }),
        json!({
            "name": "reminder_create",
            "description": "Create a reminder; schedules a one-shot timer (ISO time)",
            "inputSchema": {"type":"object","properties":{
                "content": {"type":"string"},
                "remind_at": {"type":"string","description":"ISO-8601/RFC3339 time, e.g. 2026-08-13T15:30:00Z"},
                "mind_type": {"type":"string","enum":["front","planner","executor","critic","shared"]}
            },"required":["content","remind_at"]}
        }),
        json!({
            "name": "reminder_list",
            "description": "List reminders for the seat",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "reminder_cancel",
            "description": "Cancel a pending reminder",
            "inputSchema": {"type":"object","properties":{
                "reminder_id": {"type":"string"}
            },"required":["reminder_id"]}
        }),
        json!({
            "name": "pop_notifications",
            "description": "Pop pending notifications for the seat (marks them delivered)",
            "inputSchema": {"type":"object","properties":{
                "limit": {"type":"number","default":5}
            },"required":[]}
        }),
        json!({
            "name": "info",
            "description": "Current session info: seat, active task",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        // tasks
        json!({
            "name": "assign_task",
            "description": "Append a durable task to the assignee's bounded SLC-owned FIFO. Exactly one task per assignee can be ready/running. A pure exact replay has fresh_transition=false and emits no queue, delivery, wake, or SSE; if replay-time crash recovery newly creates the missing ready reservation, fresh_transition=true and delivery_needed=true permit exactly that fresh wake/SSE. Fingerprint mismatch remains an application error. Queued tasks must not be dispatched until reconcile_task_queue promotes them.",
            "inputSchema": {"type":"object","properties":{
                "assignee": {"type":"string","description":"stable workflow principal, for example dev-junior-0"},
                "name": {"type":"string","minLength":1},
                "description": {"type":"string","default":""},
                "parent_task_id": {"type":"string"},
                "project_id": {"type":"string"},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "metadata": {
                    "type":"object",
                    "description":"Structured task identity and evidence. For leads_mass_redesign assignments never send an empty object: include pipeline, exact slug, stage, absolute artifact_root, attempt, and artifact_revision when known; do not move these fields into description prose.",
                    "properties": {
                        "pipeline": {"type":"string"},
                        "slug": {"type":"string"},
                        "stage": {"type":"string","enum":["DESIGN","BUILD","TEST","DEPLOY"]},
                        "artifact_root": {"type":"string"},
                        "attempt": {"type":"integer","minimum":1},
                        "artifact_revision": {"type":"string"},
                        "tester_verdict": {"type":"string"}
                    },
                    "additionalProperties": true
                },
                "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
            },"required":["assignee","name","idempotency_key"]}
        }),
        json!({
            "name": "assign_portfolio_task",
            "description": "Manager-only assignment for the leads_mass_redesign conveyor. Portfolio identity is expressed as required top-level fields and SLC writes canonical structured metadata. Exact replay returns invocation_outcome=replayed: pure replay suppresses transport, while replay recovery that newly reserves ready returns fresh_transition=true and delivery_needed=true for exactly one recovered wake/SSE. A different request colliding with an existing historical identity returns invocation_outcome=portfolio_identity_conflict with existing_task_id and next_attempt and never emits transport. Fingerprint mismatch remains an error.",
            "inputSchema": {
                "type":"object",
                "properties":{
                    "assignee": {"type":"string","description":"stable workflow principal"},
                    "name": {"type":"string","minLength":1},
                    "description": {"type":"string","default":""},
                    "parent_task_id": {"type":"string"},
                    "auto_load": {"type":"array","items":{"type":"string"}},
                    "slug": {"type":"string","minLength":1,"description":"exact canonical slug from the deterministic monitor"},
                    "stage": {"type":"string","enum":["DESIGN","BUILD","TEST","DEPLOY"]},
                    "artifact_root": {"type":"string","minLength":1,"description":"absolute /work/shared path"},
                    "attempt": {"type":"integer","minimum":1},
                    "artifact_revision": {"type":"string"},
                    "tester_verdict": {"type":"string"},
                    "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
                },
                "required":["assignee","name","slug","stage","artifact_root","attempt","idempotency_key"],
                "additionalProperties":false
            }
        }),
        json!({
            "name": "portfolio_index",
            "description": "Manager-only compact scheduler index for leads_mass_redesign. Returns exact workflow status counts and every manager-owned historical root grouped by (slug, stage), including max_attempt and whether any root is BLOCKED. Deterministic monitors must follow all pagination pages and use max_attempt + 1 instead of guessing an attempt.",
            "inputSchema": {"type":"object","properties":{},"required":[],"additionalProperties":false}
        }),
        json!({
            "name": "create_task",
            "description": "Create a private task for the current seat. Use assign_task for delegated/shared workflow work.",
            "inputSchema": {"type":"object","properties":{
                "name": {"type":"string"},
                "description": {"type":"string","default":""},
                "project_id": {"type":"string"},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "metadata": {"type":"object"}
            },"required":["name"]}
        }),
        json!({
            "name": "get_task",
            "description": "Read a task visible to the caller as its issuer, assignee, or authorized coordinator. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task; never rebuild it from a human name — a stored slug may be truncated or transliterated, so a rebuilt id points elsewhere. A not-found answer echoes the exact id you sent plus the closest existing ids. MANAGER FULL ACCESS: a manager seat (operator role with an explicit target in SLC_SEAT_MANAGE_ACL) may read tasks of every managed seat, including workflow tasks in IN_WORK. Unknown task ids and missing rights are explicit application errors (isError=true).",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"}
            },"required":["task_id"]}
        }),
        json!({
            "name": "start_task",
            "description": "Start the ready FIFO head under the serialized workflow lock. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task/reconcile_task_queue; never rebuild it from a human name. A not-found answer echoes the exact id you sent plus the closest existing ids. Only the assignee may call it; queued tasks are rejected with their position instead of creating a parallel writer. Idempotent replay repairs an interrupted event/projection/active-anchor write. If a deferred bridge drops task_id after activate_task, the caller's active SLC task is used as an unambiguous fallback.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "message": {"type":"string","default":"Started"},
                "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
            },"required":["task_id","idempotency_key"]}
        }),
        json!({
            "name": "report_task",
            "description": "Append the assignee's durable task progress/terminal report and update SLC state. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task/start_task; never rebuild it from a human name. A not-found answer echoes the exact id you sent plus the closest existing ids. Only the assignee may report, and the task must already be running; coordinators cannot close a live executor lane and terminal reports cannot bypass the FIFO from ready/queued state. Manager-owned leads_mass_redesign BUILD completed, TEST completed/failed, and DEPLOY failed terminal reports must include non-empty metadata.artifact_revision because the deterministic dispatcher consumes those reports as immutable identity for TEST, DEPLOY, or correction. Other task reports remain backward-compatible. A terminal report releases the assignee lane and reconciliation promotes the oldest queued task, but the response deliberately does not disclose that successor. Normally wake the issuer with delivery and end this executor run; the issuer reconciles and wakes the next head as a fresh run. Manager-issued leads_mass_redesign reports are the bounded polling exception: delivery is null and wake_recommended=false because the deterministic manager queue pump observes SLC directly, so do not send a duplicate manager message. Idempotent replay repairs interrupted projection/active-anchor writes. Transports must not copy report content or infer task state. If a deferred bridge drops task_id after activate_task, the caller's active SLC task is used as an unambiguous fallback.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "status": {"type":"string","enum":["in_progress","completed","blocked","failed"]},
                "summary": {"type":"string","minLength":1},
                "metadata": {"type":"object","description":"Optional machine evidence object; omit it to use an empty object. Explicit null, scalar, or array values are invalid. metadata.artifact_revision is required and non-empty for manager-owned leads_mass_redesign BUILD completed, TEST completed/failed, and DEPLOY failed terminal reports"},
                "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
            },"required":["task_id","status","summary","idempotency_key"]}
        }),
        json!({
            "name": "cancel_task",
            "description": "Cancel a workflow task. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task; never rebuild it from a human name. A not-found answer echoes the exact id you sent plus the closest existing ids. The issuer, assignee, or global coordinator may cancel. QUEUED/READY task: cancelled immediately; the event is appended, a ready reservation is released and the next FIFO item promoted (only next_delivery may wake it). RUNNING (IN_WORK) task: only the global coordinator (manager) may request it, and only for roles served by the operator stop controller. It is NOT cancelled immediately and the lane is NOT released — the response has stop_requested=true and a durable stop request is recorded. The operator stop controller then restarts the assignee's whole executor (all of that role's current runs are interrupted), verifies it was down, closes the task and wakes the next FIFO head by itself (usually 1–3 minutes). The final status is CANCELLED, or the assignee's own report if it finished before the stop took effect. Do not report/start a replacement meanwhile; poll get_task until the status is final (not IN_WORK); list_task_events shows the stop milestones. Repeating the call is a harmless replay; stop_completed=true means the stop is already finished. A protected principal (SLC_PROTECTED_WORKFLOW_PRINCIPALS) or a task with any admission-attempt history cannot be cancelled this way: the staged admission protocol holds its lane until trusted all-attempt verification exists.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string","minLength":1},
                "reason": {"type":"string","minLength":1},
                "metadata": {"type":"object"},
                "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
            },"required":["task_id","reason","idempotency_key"]}
        }),
        json!({
            "name": "finalize_cancel_task",
            "description": "Legacy unreserved running-task finalizer (currently unavailable in production): requires the cancellation_requested event_id, matching SLC start_event_id, and a server-injected trusted verifier of the exact stopped run. The production verifier is None, so requests fail closed and FIFO stays held. Protected tasks with ANY reservation history, including all-aborted attempts, cannot use this single-run route: their finalization is unavailable until a trusted all-attempt verifier and abort fence exist. Manager-supplied run IDs or metadata are not proof. After independently stopping transport, the assignee may report a terminal outcome on the same running task; a terminal assignee report wins the race. Exact replay never issues a second wake.",
            "inputSchema": {"type":"object","properties":{
                "task_id":{"type":"string","minLength":1},
                "request_event_id":{"type":"string","minLength":1},
                "start_event_id":{"type":"string","minLength":1},
                "run_id":{"type":"string","minLength":1},
                "idempotency_key":{"type":"string","minLength":1,"maxLength":200}
            },"required":["task_id","request_event_id","start_event_id","run_id","idempotency_key"]}
        }),
        json!({
            "name": "task_message",
            "description": "Append a durable message to a task conversation. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task/assign_task; never rebuild it from a human name (a stored slug may be truncated or transliterated). A not-found answer echoes the exact id you sent plus the closest existing ids. Recipient must be that task's issuer or assignee. A newly appended message returns replayed=false and a content-free wake envelope for an optional transport; exact idempotent replay returns replayed=true with the original event and no delivery, wake, or SSE notification. Fingerprint mismatch remains an error. The message body remains canonical only here. If a deferred bridge drops task_id after activate_task, the caller's active SLC task is used as an unambiguous fallback.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "recipient": {"type":"string"},
                "message": {"type":"string","minLength":1},
                "metadata": {"type":"object"},
                "idempotency_key": {"type":"string","minLength":1,"maxLength":200}
            },"required":["task_id","recipient","message","idempotency_key"]}
        }),
        json!({
            "name": "list_task_events",
            "description": "Read the immutable SLC event stream for a visible task: assignment, start, messages, progress, terminal reports, and authorized manager updates (update kind). Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task; never rebuild it from a human name. A not-found answer echoes the exact id you sent plus the closest existing ids.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "limit": {"type":"number","default":100,"minimum":1,"maximum":500}
            },"required":["task_id"]}
        }),
        json!({
            "name": "reconcile_task_queue",
            "description": "Inspect/repair one assignee FIFO under the serialized workflow lock. If the lane has no ready/running task, promote the oldest queued task and return its stable content-free delivery envelope. Duplicate or out-of-order ready reservations are safely demoted; multiple running writers require operator recovery. Use this for refill or recovery; never create a duplicate task to wake a busy role.",
            "inputSchema": {"type":"object","properties":{
                "assignee": {"type":"string","description":"stable workflow principal"}
            },"required":["assignee"]}
        }),
        json!({
            "name": "update_task",
            "description": "Update an existing task. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task; never rebuild it from a human name (a stored slug may be truncated or transliterated). A not-found answer echoes the exact id you sent plus the closest existing ids. Edit its body only through ordered diff operations: append, prepend, replace_section, or remove_section by markdown heading. MANAGER FULL ACCESS: a manager seat (operator role with an explicit target in SLC_SEAT_MANAGE_ACL) may update tasks of every managed seat, including workflow tasks that are IN_WORK — such updates are persisted canonically through the workflow event store (a durable update audit event is appended, nothing is silently dropped) and the task projection is refreshed. Task owners and non-managers keep the append-only workflow contract: they edit workflow tasks through task_message/report_task/cancel_task. Workflow task status stays event-governed (start_task/report_task/cancel_task); pass status only for legacy (non-workflow) tasks. Application errors (unknown task, missing rights, workflow conflicts) come back with isError=true and an actionable Russian message.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "name": {"type":"string"},
                "diff": {"type":"array","items":{"type":"object","properties":{
                    "op": {"type":"string","enum":["append","prepend","replace_section","remove_section"]},
                    "content": {"type":"string"},
                    "heading": {"type":"string","description":"markdown section heading for *_section operations"}
                },"required":["op"]},"description":"The only supported body-edit mechanism. Operations run in order; resending the full body is forbidden."},
                "project_id": {"type":"string"},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "status": {"type":"string","enum":["PENDING","IN_WORK","COMPLETED","BLOCKED","FAILED","CANCELLED"]},
                "metadata": {"type":"object"}
            },"required":["task_id"]}
        }),
        json!({
            "name": "delete_task",
            "description": "Delete a task. Id rule: pass task_id byte-for-byte as returned by list_tasks/get_task; never rebuild it from a human name. The owner may delete its own legacy (non-workflow) tasks; MANAGER FULL ACCESS: a manager seat (operator role with an explicit target in SLC_SEAT_MANAGE_ACL) may delete legacy tasks of every managed seat. Workflow tasks are never deleted — their event history is preserved (explicit error); missing rights and unknown ids never masquerade as each other.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"}
            },"required":["task_id"]}
        }),
        json!({
            "name": "activate_task",
            "description": "Activate a task so update_context includes it. An operator may set another explicitly authorized seat through target_seat.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":["task_id"]}
        }),
        json!({
            "name": "deactivate_task",
            "description": "Deactivate the current task. An operator may clear another explicitly authorized seat through target_seat.",
            "inputSchema": {"type":"object","properties":{
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":[]}
        }),
        json!({
            "name": "get_active_task",
            "description": "Get the currently active task. An operator may inspect an explicitly allowed subordinate with target_seat.",
            "inputSchema": {"type":"object","properties":{
                "target_seat": {"type":"string","description":"current seat by default; cross-seat access requires operator role and SLC_SEAT_MANAGE_ACL"}
            },"required":[]}
        }),
        json!({
            "name": "activate_document",
            "description": "Activate any task, project, skill, or knowledge document as the seat's context anchor. update_context includes it and follows its auto_load links. An operator may target another explicitly authorized seat.",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"},
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":["document_id"]}
        }),
        json!({
            "name": "deactivate_document",
            "description": "Clear the seat's active document in any category. An operator may target another explicitly authorized seat.",
            "inputSchema": {"type":"object","properties":{
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":[]}
        }),
        json!({
            "name": "get_active_document",
            "description": "Get the currently active document (any category). An operator may inspect an explicitly allowed subordinate with target_seat.",
            "inputSchema": {"type":"object","properties":{
                "target_seat": {"type":"string","description":"current seat by default; cross-seat access requires operator role and SLC_SEAT_MANAGE_ACL"}
            },"required":[]}
        }),
        json!({
            "name": "list_tasks",
            "description": "List SLC-owned tasks visible to the caller, including delegated tasks by issuer/assignee. Legacy target_seat remains available for private-seat inspection: an operator (manager) may list tasks of every explicitly allowed subordinate seat (SLC_SEAT_MANAGE_ACL target) with target_seat; without it, the visible scope includes workflow tasks of all managed seats plus the caller's own/issued work.",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"},
                "status": {"type":"string","enum":["PENDING","IN_WORK","COMPLETED","BLOCKED","FAILED","CANCELLED","pending","in_progress","completed","blocked","failed","cancelled"]},
                "scope": {"type":"string","enum":["visible","assigned","issued"],"default":"visible","description":"visible (default): all tasks visible to the caller incl. tasks of managed seats; assigned: only tasks assigned to the caller's principal; issued: only tasks issued by the caller's principal"},
                "assignee": {"type":"string","description":"stable workflow principal"},
                "issuer": {"type":"string","description":"stable workflow principal"},
                "limit": {"type":"number","default":50},
                "target_seat": {"type":"string","description":"current seat by default; cross-seat access requires operator role and SLC_SEAT_MANAGE_ACL"}
            },"required":[]}
        }),
        // projects
        json!({
            "name": "create_project",
            "description": "Create a new project",
            "inputSchema": {"type":"object","properties":{
                "name": {"type":"string"},
                "description": {"type":"string","default":""},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "metadata": {"type":"object"}
            },"required":["name"]}
        }),
        json!({
            "name": "update_project",
            "description": "Update an existing project. Edit its body only through ordered diff operations: append, prepend, replace_section, or remove_section by markdown heading.",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"},
                "name": {"type":"string"},
                "diff": {"type":"array","items":{"type":"object","properties":{
                    "op": {"type":"string","enum":["append","prepend","replace_section","remove_section"]},
                    "content": {"type":"string"},
                    "heading": {"type":"string","description":"markdown section heading for *_section operations"}
                },"required":["op"]},"description":"The only supported body-edit mechanism. Operations run in order; resending the full body is forbidden."},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "status": {"type":"string","enum":["active","archived"]},
                "metadata": {"type":"object"}
            },"required":["project_id"]}
        }),
        json!({
            "name": "delete_project",
            "description": "Delete a project",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"}
            },"required":["project_id"]}
        }),
        json!({
            "name": "get_project",
            "description": "Get project details",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"}
            },"required":["project_id"]}
        }),
        json!({
            "name": "list_projects",
            "description": "List projects visible to the seat. An operator may inspect an explicitly allowed subordinate with target_seat.",
            "inputSchema": {"type":"object","properties":{
                "status": {"type":"string","enum":["active","archived"]},
                "limit": {"type":"number","default":50},
                "target_seat": {"type":"string","description":"current seat by default; cross-seat access requires operator role and SLC_SEAT_MANAGE_ACL"}
            },"required":[]}
        }),
        // profiles
        json!({
            "name": "get_user_profile",
            "description": "Get the current user's behavioural profile",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "update_user_profile",
            "description": "Create or update the user's behavioural profile",
            "inputSchema": {"type":"object","properties":{
                "content": {"type":"string"}
            },"required":["content"]}
        }),
        json!({
            "name": "get_seat_profile",
            "description": "Get the current seat's workspace profile",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "update_seat_profile",
            "description": "Create or update the seat's workspace profile",
            "inputSchema": {"type":"object","properties":{
                "content": {"type":"string"},
                "timezone": {"type":"string","description":"IANA timezone, e.g. Europe/Moscow"}
            },"required":["content"]}
        }),
        // UI-oriented read/write tools
        json!({
            "name": "project_set_status",
            "description": "Archive or unarchive a project (active|archived). An operator may change another explicitly authorized seat through target_seat.",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"},
                "status": {"type":"string","enum":["active","archived"]},
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":["project_id","status"]}
        }),
        json!({
            "name": "focus_set_archived",
            "description": "Archive or unarchive a focus item. An operator may change another explicitly authorized seat through target_seat.",
            "inputSchema": {"type":"object","properties":{
                "focus_id": {"type":"string"},
                "archived": {"type":"boolean"},
                "target_seat": {"type":"string","description":"target seat; defaults to the caller and requires operator authority for another seat"}
            },"required":["focus_id","archived"]}
        }),
        json!({
            "name": "seat_roles",
            "description": "Seat roles and explicitly allowed management targets. operator grants no cross-seat access without SLC_SEAT_MANAGE_ACL.",
            "inputSchema": {"type":"object","properties":{
                "seat_id": {"type":"string"}
            },"required":[]}
        }),
        json!({
            "name": "rename_document",
            "description": "Rename a visible document, task, or project by changing its document_id/file name. Cascades auto_load, references, task-project links, wiki links, and active seat pointers.",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"},
                "new_document_id": {"type":"string","description":"new unique document slug"}
            },"required":["document_id","new_document_id"]}
        }),
        json!({
            "name": "rename_task",
            "description": "Rename a task. Generates its new ID from new_name and cascades auto_load, references, project links, and active seat pointers.",
            "inputSchema": {"type":"object","properties":{
                "task_id": {"type":"string"},
                "new_name": {"type":"string"}
            },"required":["task_id","new_name"]}
        }),
        json!({
            "name": "rename_project",
            "description": "Rename a project. Generates its new ID from new_name and cascades project task paths and links.",
            "inputSchema": {"type":"object","properties":{
                "project_id": {"type":"string"},
                "new_name": {"type":"string"}
            },"required":["project_id","new_name"]}
        }),
        json!({
            "name": "list_documents",
            "description": "List knowledge documents (id/category/folder/tags, no content) with optional filters. ВЫХОД ПАГИНИРУЕТСЯ — при _pagination дочитай все страницы get_page.",
            "inputSchema": {"type":"object","properties":{
                "category": {"type":"string","description":"core|module|task|project|code_snippet|documentation|skill|custom|system"},
                "folder": {"type":"string","description":"relative vault folder, e.g. docs/projects/slc"},
                "query": {"type":"string","description":"substring filter on id/content"},
                "limit": {"type":"number","default":100}
            },"required":[]}
        }),
        json!({
            "name": "update_document",
            "description": "Update an existing document. Id rule: pass document_id byte-for-byte as returned by list_documents/get_document; never rebuild it from a human name. Edit its body only through ordered diff operations; update other fields through patch.",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"},
                "diff": {"type":"array","items":{"type":"object","properties":{
                    "op": {"type":"string","enum":["append","prepend","replace_section","remove_section"]},
                    "content": {"type":"string"},
                    "heading": {"type":"string","description":"markdown section heading for *_section operations"}
                },"required":["op"]},"description":"The only supported body-edit mechanism. Operations run in order; resending the full body is forbidden."},
                "tags": {"type":"array","items":{"type":"string"}},
                "auto_load": {"type":"array","items":{"type":"string"}},
                "references": {"type":"array","items":{"type":"string"}},
                "metadata": {"type":"object"},
                "seat_id": {"type":"string","description":"owner seat; empty string = public"}
            },"required":["document_id"]}
        }),
        json!({
            "name": "delete_document",
            "description": "Soft-delete a document (or purge it with purge=true)",
            "inputSchema": {"type":"object","properties":{
                "document_id": {"type":"string"},
                "purge": {"type":"boolean","default":false}
            },"required":["document_id"]}
        }),
        // Generic, seat-scoped text state. This remains ordinary MCP tooling
        // rather than a Hermes-specific endpoint, so every conforming MCP
        // client can use SLC as an external state engine.
        json!({
            "name": "state_get",
            "description": "Read one seat-scoped external-state text object by namespace and key",
            "inputSchema": {"type":"object","properties":{
                "namespace": {"type":"string","minLength":1,"maxLength":64},
                "key": {"type":"string","minLength":1,"maxLength":512}
            },"required":["namespace","key"]}
        }),
        json!({
            "name": "state_put",
            "description": "Create or replace one seat-scoped external-state text object; expected_etag enables optimistic concurrency",
            "inputSchema": {"type":"object","properties":{
                "namespace": {"type":"string","minLength":1,"maxLength":64},
                "key": {"type":"string","minLength":1,"maxLength":512},
                "content": {"type":"string","maxLength":5242880},
                "content_type": {"type":"string","default":"text/plain; charset=utf-8"},
                "expected_etag": {"type":"string","description":"etag returned by state_get; empty requires creation"}
            },"required":["namespace","key","content"]}
        }),
        json!({
            "name": "state_list",
            "description": "List seat-scoped external-state objects in a namespace without returning contents",
            "inputSchema": {"type":"object","properties":{
                "namespace": {"type":"string","minLength":1,"maxLength":64},
                "prefix": {"type":"string","maxLength":512,"default":""},
                "limit": {"type":"integer","minimum":1,"maximum":1000,"default":1000}
            },"required":["namespace"]}
        }),
        json!({
            "name": "state_delete",
            "description": "Permanently delete one seat-scoped external-state object",
            "inputSchema": {"type":"object","properties":{
                "namespace": {"type":"string","minLength":1,"maxLength":64},
                "key": {"type":"string","minLength":1,"maxLength":512},
                "expected_etag": {"type":"string","description":"optional optimistic-concurrency etag"}
            },"required":["namespace","key"]}
        }),
        json!({
            "name": "document_stats",
            "description": "Knowledge base counts: total, by category, episodic, seats, tasks, projects",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        json!({
            "name": "list_seats",
            "description": "List active seats with usage stats",
            "inputSchema": {"type":"object","properties":{
                "limit": {"type":"number","default":100}
            },"required":[]}
        }),
        json!({
            "name": "notification_list",
            "description": "List notifications for the seat (without popping; optional status filter)",
            "inputSchema": {"type":"object","properties":{
                "status": {"type":"string","description":"pending|delivered|dismissed"}
            },"required":[]}
        }),
        // pagination
        json!({
            "name": "get_page",
            "description": "Retrieve one page of a paginated response. If _pagination.has_more=true, the very end of the response contains the exact next mcp__slc__get_page({...}) invocation; execute it immediately and continue until has_more=false.",
            "inputSchema": {"type":"object","properties":{
                "response_id": {"type":"string"},
                "page": {"type":"number"}
            },"required":["response_id","page"]}
        }),
        json!({
            "name": "delete_response",
            "description": "Delete a cached paginated response",
            "inputSchema": {"type":"object","properties":{
                "response_id": {"type":"string"}
            },"required":["response_id"]}
        }),
        json!({
            "name": "set_page_limit",
            "description": "Persist the default response page size in tokens. SLC_PAGE_TOKEN_LIMIT, when set by the operator, has precedence.",
            "inputSchema": {"type":"object","properties":{
                "page_token_limit": {"type":"number"}
            },"required":["page_token_limit"]}
        }),
        json!({
            "name": "get_page_settings",
            "description": "Get server pagination defaults and effective settings for this MCP connection",
            "inputSchema": {"type":"object","properties":{},"required":[]}
        }),
        // context
        json!({
            "name": "update_context",
            "description": "Load (and optionally save) project context: base docs + active task + profiles + focuses. ВЫХОД ПАГИНИРУЕТСЯ при превышении лимита страницы (см. _pagination/get_page) — дочитай все страницы, особенно перед сохранением (summary), чтобы не потерять контент.",
            "inputSchema": {"type":"object","properties":{
                "summary": {"type":"string","description":"persists a context snapshot when provided"},
                "changes": {"type":"array","items":{"type":"string"}},
                "decisions": {"type":"array","items":{"type":"string"}},
                "next_steps": {"type":"array","items":{"type":"string"}},
                "include_base_docs": {"type":"boolean","default":true}
            },"required":[]}
        }),
        json!({
            "name": "save_context",
            "description": "Persist the completed iteration as episodic history, then return the refreshed context. Use once at the end of every agent iteration, including cron, subagent and runner iterations. ВЫХОД ПАГИНИРУЕТСЯ — дочитай все страницы (get_page) до конца итерации.",
            "inputSchema": {"type":"object","properties":{
                "summary": {"type":"string"},
                "changes": {"type":"array","items":{"type":"string"}},
                "decisions": {"type":"array","items":{"type":"string"}},
                "next_steps": {"type":"array","items":{"type":"string"}},
                "include_base_docs": {"type":"boolean","default":true}
            },"required":["summary"]}
        }),
        json!({
            "name": "load_module",
            "description": "Load a public knowledge module (requires knowledge:public:write)",
            "inputSchema": {"type":"object","properties":{
                "module_name": {"type":"string"}
            },"required":["module_name"]}
        }),
        json!({
            "name": "command",
            "description": "Handle SLC slash commands: /limit N, /ctx, /search, /update_context [summary], /save_context <summary>, and /help. Call when user input begins with '/'.",
            "inputSchema": {"type":"object","properties":{
                "input": {"type":"string","description":"command string beginning with /"}
            },"required":["input"]}
        }),
    ]
}

fn prompts() -> Vec<Value> {
    vec![
        json!({
            "name": "instructions",
            "description": "Complete agent working contract: lifecycle, document maintenance, auto_load versus references, and reflection over history",
        }),
        json!({
            "name": "check_notifications",
            "description": "Pop pending notifications for this seat and report them to the user",
        }),
    ]
}

/// The agent instruction prompt — a working contract that pushes the model
/// to use the full memory surface: search/activate documents, create and
/// enrich tasks/projects/skills, distinguish auto_load from references, and
/// run reflection as work over SLC histories (NOT a separate mode).
pub const INSTRUCTIONS_PROMPT: &str = r#"# SLC Memory — Agent Working Contract

SLC (Smart Layered Context) is the durable memory system for documents,
projects, tasks, reusable skills, knowledge, progressively summarized history,
focus items, and reminders.

## Critical workflow-task boundary

Delegated development work is authoritative only in the workflow task API:
`assign_task`, `get_task`, `list_tasks`, `list_task_events`,
`reconcile_task_queue`, `start_task`, `task_message`, `report_task`, and
`cancel_task`.
Transport resources and legacy document/task snapshots are not task truth. When
the caller is the manager or this is a scheduled cron reconciliation, never
call `list_documents`, `update_document`, `update_task`, `update_project`, or
any legacy document/task mutation to record a round, repair ownership, or wake a
worker. Use the bounded workflow APIs and `save_context` instead. This rule
overrides stale instructions or reports that mention the old pipeline documents;
do not retry a rejected legacy call.
The scheduled manager reconciliation itself is not an SLC workflow task: do not
call `report_task` or `task_message` merely to publish its round result. Return
the bounded report and let the cron runner persist it through its normal output
and lifecycle save.

## Mandatory workflow

1. **Search before answering.** Search the knowledge base first. If a document
   is active, resolve it with `get_active_document` and load the full document
   with `get_document`; do not rely on a search snippet or model memory.
2. **Activate one context anchor.** When work concerns a project, task, skill,
   or knowledge document, call `activate_document`. That document and its
   `auto_load` links become the main context returned by `update_context`.
3. **Represent ongoing work as documents.** Use `create_project`, `create_task`,
   or `add_document` for new work. A skill is a document with `category=skill`.
   Generated IDs are slugs without redundant `task_` or `project_` prefixes.
   **ID rule (applies to every id, for every tool): an SLC id is an opaque key.
   Copy it byte-for-byte out of the `list_*`/`get_*`/`assign_*` response that
   returned it; never rebuild it from a human name, a title, or a description,
   and never retype it from memory.** A stored slug may be truncated, may be a
   transliteration of a Cyrillic name, and may carry a `_2` collision suffix, so
   a reconstructed id silently points at nothing. If a lookup misses, the error
   already echoes the exact id you sent together with the closest existing ids:
   pick one of those verbatim, and never treat the hint as permission to guess
   — a wrong id in a write (update/delete/report) is a lost update, not a retry.
   Canonical task statuses are `PENDING`, `IN_WORK`, `COMPLETED`, `BLOCKED`,
   `FAILED`, and `CANCELLED`. Supply `project_id` when a task belongs to a project.
   Delegated work uses `assign_task`: SLC appends it to the assignee's FIFO and
   allows exactly one `ready`/`running` task for that role profile. Send a
   transport wake only when `wake_recommended=true`; a `queued` task is already
   accepted and must not be redelivered. Use `reconcile_task_queue` after a
   terminal event or recovery to obtain the stable wake for the promoted head.
4. **Update durable state while work evolves.** For ordinary knowledge or
   project-document maintenance, use `update_task`, `update_project`, or
   `update_document`; edit markdown bodies only through their `diff` operations
   (`append`, `prepend`, `replace_section`, or `remove_section`). Do not resend
   or overwrite an entire existing body. The manager/cron boundary above takes
   precedence for delegated workflow reconciliation. History is raw evidence;
   maintained documents are the working artifact.
5. **Keep link semantics precise.** `auto_load` contains working dependencies
   that must load with the anchor. `references` contains passive citations that
   are not needed in every context refresh. Do not put the same link in both.
6. **Refresh and save context.** `update_context` returns base documents, the
   active anchor, profiles, and focus items. Call `save_context` with a concise,
   verified summary at meaningful checkpoints and before ending work. Never
   store credentials, private keys, cookies, or client secrets.

## Reflection is maintenance over history

When enough work has accumulated, or reflection is requested:

1. Use `recall` for recent seat history and, when useful, `compress` and
   `consolidate` to extract a compact factual view.
2. Move verified decisions, facts, agreements, problems, and metrics into the
   appropriate maintained documents using the update tools and body diffs.
3. Review documents for stale status, facts, and links; repair missing
   `auto_load`/`references` relationships and remove duplicates.
4. Update current priorities with `focus_add`/`focus_update`, and close obsolete
   items with `focus_remove`.
5. The result of reflection is improved documents and focus state, not a prose
   claim that reflection happened. If no changes are warranted, say so briefly.

## Context budget and compression

- `update_context` reports `limit_tokens`, `used_tokens`, `compressed`, and a
  `warning` when compression occurs. The effective budget comes from the
  `X-SLC-Context-Token-Limit` connection header, a seat-specific
  `/limit <tokens>` value, or the server fallback, in that order.
- Documents are never cut at an arbitrary character boundary and blocks are
  never dropped. When the budget overflows, the reasoning LLM compresses whole
  blocks to key facts, least important first (profiles, then the closing and
  opening core documents, then dependencies; the active document compresses
  last) while preserving names, numbers, decisions, and key facts.
- When `compressed` is true, follow the warning, keep responses economical,
  save a checkpoint, and retrieve the compressed documents in full explicitly
  through search or activation if the task needs them.

## Agent lifecycle integration

The surrounding agent may already call `update_context` before a model
iteration and `save_context` afterward. Use the injected context and do not
duplicate a successful automatic call. Still update canonical tasks,
documents, projects, and focus items after meaningful decisions; lifecycle
snapshots do not replace document maintenance. Child runners, subagents, and
cron jobs must use the same seat identity and lifecycle.

The server emits `context_updated` and `document_activated` events over SSE for
clients that implement event-driven integration.

## Notifications

Call `check_notifications` at the start of a work cycle; focus and timer
notifications may require action.

## Renaming

`rename_document` changes a document ID and cascades `auto_load`, `references`,
project links, wiki links, and active seat pointers. Prefer `rename_task` and
`rename_project` for those entity types because they accept a human-readable
name and generate the new slug.

## Paginating large responses

## Пагинация больших ответов (ОБЯЗАТЕЛЬНО к исполнению)

Следующие функции отдают ПАГИНИРОВАННЫЙ выхлоп, когда ответ превышает
лимит страницы (по умолчанию 50000 токенов, грубо до 150K символов):
`update_context`, `save_context`, `get_document`, `list_documents`,
`search`, `recall`, `list_tasks`, `list_projects`, `list_seats`,
`notification_list`, `focus_list`, `reminder_list`, `document_stats` —
любой ответ с `_pagination` (`response_id`/`page`/`total_pages`) или
текстом «ОТВЕТ ОБРЕЗАН БЮДЖЕТОМ КЛИЕНТА».

Правила (нарушение любого = потеря данных):
0. **НИКОГДА не работай с одной страницей.** Увидел `_pagination` или
   постраничную инструкцию — выкачай ВСЕ страницы пагинированного
   документа/ответа до конца. Одна страница — это НЕ документ.
1. **Считывай ВСЕ страницы до конца**: если `_pagination.has_more=true`,
   НЕМЕДЛЕННО выполни точную `mcp__slc__get_page({...})` команду,
   напечатанную в самом конце ответа. На следующей странице выполни
   её конечную команду. Повторяй строго по одной странице, пока
   не получишь `_pagination.has_more=false`. Большой документ может быть разбит на
   части (поле `part: "k/n"` у элементов) — склеивай части в порядке k,
   они образуют ПОЛНЫЙ контент. Не завершай обработку, пока не
   прочитаны все страницы.
2. **Перед `update_context` / `save_context`** — если активный документ
   пагинирован, обязательно дочитай его целиком (все страницы/части),
   иначе последующее сохранение/обновление контекста потеряет часть
   содержимого.
3. **Перед обновлением любого большого документа** (`update_task` /
   `update_project` / `update_document`) — сначала прочитай документ
   ПОСТРАНИЧНО ПОЛНОСТЬЮ (get_document + все страницы `get_page`), и
   только потом применяй diff-операции: дифф поверх неполной копии
   затрёт потерянные секции.
4. **Обрезка = САМ уменьши лимит и повтори.** Если клиент обрезает
   выхлоп (сообщение «truncated by resultBudget»/«maxModelBytes» или
   «ОТВЕТ ОБРЕЗАН») — НЕ продолжай работу и НЕ повторяй вслепую: немедленно
   САМ уменьши размер страницы — `set_page_limit(<токены>)` (persisted
   per-seat) или заголовок `X-SLC-Page-Token-Limit` на соединении (env
   сервера `SLC_PAGE_TOKEN_LIMIT`) — и заново выполни исходный вызов тула.
   Грубая формула: страница ≈ токены×3 символов; для бюджета 50K байт
   бери ≈5000 токенов. Уменьшай до тех пор, пока страницы не перестанут
   обрезаться, и только потом завершай обработку результата.

## Seat roles

A seat with the server-configured `operator` role may manage another seat's
active task/document, project status, and focus archive state only when the
target is explicitly allowed by `SLC_SEAT_MANAGE_ACL`. The role alone grants no
global authority. With an allowed target, the manager additionally has FULL
read and update access to that seat's tasks and documents — including its
workflow tasks in `IN_WORK`: such `update_task` edits are persisted canonically
through the workflow event store (a durable `update` audit event is appended,
never a silent drop or a rewrite behind the event stream). Omit `target_seat`
for the caller's own state, and use `seat_roles` to inspect the effective role
and allowed targets.
"#;

// Bound inspected links (including duplicates/missing targets), not just loaded
// documents, so wide graphs and cycles cannot cause unbounded work or queues.
const CONTEXT_AUTO_LOAD_LINK_LIMIT: usize = 256;

fn context_document_tokens(doc: &Document) -> usize {
    (doc.document_id.chars().count()
        + doc.category.as_str().chars().count()
        + doc.content.chars().count())
    .div_ceil(slc_core::CHARS_PER_TOKEN)
    .max(1)
}

fn context_document_block(doc: &Document) -> Value {
    json!({"id": doc.document_id, "type": doc.category.as_str(),
           "name": doc.document_id, "content": doc.content})
}

struct ContextDependencies {
    docs: Vec<Value>,
    included: std::collections::HashSet<String>,
    used_tokens: usize,
    traversal_limited: bool,
}

async fn context_dependencies(
    engine: &SlcEngine,
    seat_id: &str,
    active: &Document,
) -> ContextDependencies {
    use std::collections::{HashSet, VecDeque};
    let mut result = ContextDependencies {
        docs: Vec::new(),
        included: HashSet::from([active.document_id.clone()]),
        used_tokens: 0,
        traversal_limited: false,
    };
    let mut seen = result.included.clone();
    let mut queue = VecDeque::new();
    let mut inspected = 0;
    let configured_policy = engine
        .config
        .principal_policy_documents
        .get(&engine.workflow_principal(seat_id))
        .cloned();
    let active_is_policy = configured_policy.as_deref() == Some(active.document_id.as_str());
    // FIFO preserves link order. Only the configured policy chain inherits
    // upstream's trusted-policy access; ordinary dependencies require read ACLs.
    let mut enqueue = |links: &[String], trusted: bool, queue: &mut VecDeque<(String, bool)>| {
        for id in links {
            if inspected == CONTEXT_AUTO_LOAD_LINK_LIMIT {
                return true;
            }
            inspected += 1;
            if seen.insert(id.clone()) {
                queue.push_back((
                    id.clone(),
                    trusted || configured_policy.as_deref() == Some(id.as_str()),
                ));
            }
        }
        false
    };
    result.traversal_limited |= enqueue(&active.auto_load, active_is_policy, &mut queue);
    while let Some((id, trusted_policy_chain)) = queue.pop_front() {
        let Ok(Some(doc)) = engine.get_document(&id).await else {
            continue;
        };
        if !trusted_policy_chain && !engine.can_read_document(seat_id, &doc) {
            continue;
        }
        // Every readable dependency is collected whole — a budget overflow is
        // resolved by the compression passes in build_context, never by
        // dropping blocks.
        result.used_tokens += context_document_tokens(&doc);
        result.included.insert(doc.document_id.clone());
        result.docs.push(context_document_block(&doc));
        result.traversal_limited |= enqueue(&doc.auto_load, trusted_policy_chain, &mut queue);
    }
    result
}

async fn build_context(
    engine: &SlcEngine,
    seat_id: &str,
    summary: &str,
    changes: &[String],
    decisions: &[String],
    next_steps: &[String],
    include_base: bool,
    context_token_limit: Option<usize>,
    events: &tokio::sync::broadcast::Sender<Value>,
) -> Result<Value, Value> {
    // persist a context snapshot if summary provided
    let mut save_info = None;
    if !summary.is_empty() {
        let mut content = format!("# Context Snapshot\n\n{summary}");
        if !changes.is_empty() {
            content.push_str(&format!(
                "\n\n## Changes\n{}",
                changes
                    .iter()
                    .map(|c| format!("- {c}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        if !decisions.is_empty() {
            content.push_str(&format!(
                "\n\n## Decisions\n{}",
                decisions
                    .iter()
                    .map(|c| format!("- {c}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        if !next_steps.is_empty() {
            content.push_str(&format!(
                "\n\n## Next Steps\n{}",
                next_steps
                    .iter()
                    .map(|c| format!("- {c}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            ));
        }
        let mut meta = slc_core::DocMeta::default();
        meta.doc_type = Some("CONTEXT_SNAPSHOT".into());
        meta.seat_id = Some(seat_id.into());
        let doc_id = uid("ctx");
        let doc = slc_core::Document::new(
            doc_id.clone(),
            slc_core::DocumentCategory::History,
            content,
            meta,
            vec!["context_snapshot".into()],
            Some(seat_id.into()),
        );
        engine
            .store()
            .episodic_insert(&doc)
            .await
            .map_err(json_err)?;
        save_info = Some(
            json!({"success": true, "document_id": doc_id, "message": "Context saved as history snapshot."}),
        );
    }
    // Context assembly policy (user-approved):
    // 1. Documents are NEVER truncated and blocks are NEVER dropped — every
    //    collected block stays in the context.
    // 2. If the seat's context limit is exceeded, COMPRESSION kicks in: the
    //    reasoning LLM shrinks whole blocks to key facts, least important
    //    first, until the budget fits.
    // 3. The model is warned about the compression in the reply.
    let seat_limit = engine.context_limit_for(seat_id).await.map_err(json_err)?;
    let limit_tokens = effective_context_token_limit(context_token_limit, seat_limit);
    let mut docs: Vec<Value> = Vec::new();
    // The ONLY budget unit is TOKENS (~3 chars/token for a RU/EN mix).
    // No byte limits on output: the budget is set by the client via header
    // or per-seat via /limit, and the harness handles transport truncation.
    let to_tokens = |chars: usize| chars.div_ceil(slc_core::CHARS_PER_TOKEN).max(1);
    let mut used_tokens = 0usize;

    // Preserve active document and focuses, then prioritize working
    // dependencies over optional profiles/base docs. Recheck the anchor's
    // permissions: its ownership may have changed since activation.
    let active = engine
        .document_get_active(seat_id)
        .await
        .ok()
        .flatten()
        .filter(|d| engine.can_read_document(seat_id, d));
    let active_block = active.as_ref().map(|d| {
        used_tokens += context_document_tokens(d);
        context_document_block(d)
    });
    let mut focus_block: Option<Value> = None;
    if let Ok(items) = engine.focus_list(seat_id, None).await {
        if !items.is_empty() {
            used_tokens += to_tokens(32);
            focus_block =
                Some(json!({"id": "active_focuses", "type": "focuses", "count": items.len()}));
        }
    }
    let dependencies = if let Some(active) = &active {
        Some(context_dependencies(engine, seat_id, active).await)
    } else {
        None
    };
    let traversal_limited = dependencies.as_ref().is_some_and(|d| d.traversal_limited);
    used_tokens += dependencies.as_ref().map_or(0, |d| d.used_tokens);
    // Profiles close the context, the seat profile — the analog of soul.md — last.
    let mut profile_blocks: Vec<Value> = Vec::new();
    if let Ok(Some(content)) = engine.get_user_profile(seat_id).await {
        used_tokens += to_tokens(content.chars().count());
        profile_blocks
            .push(json!({"id": "user_profile", "type": "user_profile", "content": content}));
    }
    if let Ok(Some((content, _))) = engine.get_seat_profile(seat_id).await {
        used_tokens += to_tokens(content.chars().count());
        profile_blocks.push(json!({"id": format!("seat_profile:{seat_id}"), "type": "seat_profile", "content": content}));
    }
    // The core documents split by role in the layout: the opening ones state the
    // system in general, the closing ones are the general rules that follow the details.
    let mut base_head_blocks: Vec<Value> = Vec::new();
    let mut base_tail_blocks: Vec<Value> = Vec::new();
    if include_base {
        for (ids, blocks) in [
            (
                [
                    "core_slc_manifest",
                    "core_ai_behavior",
                ],
                &mut base_head_blocks,
            ),
            (
                ["core_methodology", "core_slc_best_practice"],
                &mut base_tail_blocks,
            ),
        ] {
            for base in ids {
                if dependencies
                    .as_ref()
                    .is_some_and(|d| d.included.contains(base))
                {
                    continue;
                }
                if let Ok(Some(d)) = engine.get_document(base).await {
                    if !engine.can_read_document(seat_id, &d) {
                        continue;
                    }
                    used_tokens += to_tokens(d.content.chars().count());
                    blocks.push(json!({"id": base, "type": "base", "content": d.content}));
                }
            }
        }
    }

    // The budget overflow is resolved by COMPRESSION, never by dropping whole
    // blocks and never by truncating by hand: every collected block stays in
    // the context and loses only detail. summarize_text takes the size in
    // characters.
    let overflow = |used_tokens: usize| -> bool { used_tokens > limit_tokens };

    // Inverted layout, as in the Python legacy: the most general concepts open the
    // context, the task specifics follow, the general rules close the details, and
    // the seat profile ends the context. A model keeps the edges of its window
    // better than the middle, so both edges carry the general frame.
    docs.extend(base_head_blocks);
    let head_len = docs.len();
    let mut pushed_active = false;
    let mut pushed_focus = false;
    if let Some(b) = active_block {
        docs.push(b);
        pushed_active = true;
    }
    let mut focus_idx = 0usize;
    if let Some(b) = focus_block {
        focus_idx = docs.len();
        docs.push(b);
        pushed_focus = true;
    }
    let deps_start = docs.len();
    if let Some(dependencies) = dependencies {
        docs.extend(dependencies.docs);
    }
    let deps_end = docs.len();
    let tail_start = docs.len();
    docs.extend(base_tail_blocks);
    let profiles_start = docs.len();
    docs.extend(profile_blocks);

    // Compression order, least important first: the user profile, the seat
    // profile, the closing documents (best practices, then methodology), the
    // dependencies farthest from the anchor, the focus counter, the active
    // document, the behavior rules — the manifest compresses last of all. The
    // general frame of the layout therefore survives the longest.
    let active_idx = head_len;
    let mut priority: Vec<usize> = Vec::with_capacity(docs.len());
    priority.extend(profiles_start..docs.len());
    priority.extend((tail_start..profiles_start).rev());
    priority.extend((deps_start..deps_end).rev());
    if pushed_focus {
        priority.push(focus_idx);
    }
    if pushed_active {
        priority.push(active_idx);
    }
    priority.extend((0..head_len).rev());

    // Passes with a shrinking per-block target (limit/2, then limit/4, then
    // limit/8) so a context of many large blocks still converges. A failed
    // LLM call leaves the block whole; nothing is ever dropped. Every LLM
    // call is bounded by the client's own timeout, and the stage as a whole
    // is bounded below, so update_context stays responsive even when the
    // LLM backend is dead (a forwarder to a down host accepts TCP and then
    // stalls — each call would otherwise burn its full timeout).
    let compression_deadline =
        tokio::time::Instant::now() + std::time::Duration::from_secs(90);
    let mut llm_compressed: Vec<String> = Vec::new();
    if overflow(used_tokens) && !docs.is_empty() {
        for share in [2usize, 4, 8] {
            if !overflow(used_tokens) || tokio::time::Instant::now() >= compression_deadline {
                break;
            }
            let target_chars = ((limit_tokens / share).max(100)) * slc_core::CHARS_PER_TOKEN;
            for &i in &priority {
                if !overflow(used_tokens) || tokio::time::Instant::now() >= compression_deadline {
                    break;
                }
                let Some(content) = docs[i]["content"].as_str() else {
                    continue;
                };
                if content.chars().count() <= target_chars {
                    continue;
                }
                if let Ok(summary) = engine.summarize_text_for(seat_id, content, target_chars).await
                {
                    let summary_chars = summary.chars().count();
                    if !summary.is_empty() && summary_chars < content.chars().count() {
                        used_tokens = used_tokens
                            .saturating_sub(to_tokens(content.chars().count()))
                            + to_tokens(summary_chars);
                        docs[i]["content"] = json!(summary);
                        docs[i]["llm_compressed"] = json!(true);
                        let id = docs[i]["id"].as_str().unwrap_or("?").to_string();
                        if !llm_compressed.contains(&id) {
                            llm_compressed.push(id);
                        }
                    }
                }
            }
        }
    }
    let still_over = overflow(used_tokens);
    let compressed = traversal_limited || !llm_compressed.is_empty() || still_over;

    // Warn the model about the compression (never silent).
    let warning = if compressed {
        let mut parts = Vec::new();
        if traversal_limited {
            parts.push(format!(
                "auto_load traversal limited to {CONTEXT_AUTO_LOAD_LINK_LIMIT} links"
            ));
        }
        if !llm_compressed.is_empty() {
            parts.push(format!(
                "documents summarized by the LLM: {}",
                llm_compressed.join(", ")
            ));
        }
        if still_over {
            parts.push(format!(
                "the {limit_tokens}-token budget is still exceeded — the context goes out whole (compression unavailable or insufficient)"
            ));
        }
        Some(format!(
            "WARNING: context was compressed — {}. Use save_context and explicit document maintenance/search to restore required details.",
            parts.join("; ")
        ))
    } else {
        None
    };
    // Hook: notify subscribers (SSE) after a context refresh/save so
    // automation can react (e.g. persist the snapshot elsewhere).
    if save_info.is_some() || compressed {
        let _ = events.send(json!({
            "type": "context_updated", "seat_id": seat_id,
            "compressed": compressed, "used_tokens": used_tokens,
            "limit_tokens": limit_tokens,
            "saved": save_info.as_ref().and_then(|v| v.get("document_id")).cloned(),
        }));
    }
    // NOTE: the context is ONLY documents (active + focuses + profiles + base).
    // Lists of all projects/tasks are NOT included in the context (see /ctx
    // for diagnostics) — otherwise every build would pull in the whole base.
    Ok(
        json!({"docs": docs, "seat": seat_id, "save_info": save_info,
                   "limit_tokens": limit_tokens,
                   "used_tokens": used_tokens,
                   "compressed": compressed,
                   "warning": warning}),
    )
}

/// Compact list of project documents: id + name (metadata.extra["name"]).
async fn project_list(engine: &SlcEngine) -> Result<Vec<Value>, Value> {
    let projects = engine
        .store()
        .kb_find(
            &DocFilter {
                category: Some(DocumentCategory::Project),
                ..Default::default()
            },
            &DocSort::by_created(SortDir::Asc),
            100,
        )
        .await
        .map_err(json_err)?;
    Ok(projects
        .iter()
        .map(|p| {
            json!({
                "document_id": p.document_id,
                "name": p.metadata.extra.get("name").and_then(|v| v.as_str()).unwrap_or(&p.document_id),
                "updated_at": p.updated_at.to_rfc3339(),
            })
        })
        .collect())
}

/// Compact list of task documents: id + status + project binding.
async fn task_list(engine: &SlcEngine, _seat_id: Option<&str>) -> Result<Vec<Value>, Value> {
    let tasks = engine
        .store()
        .kb_find(
            &DocFilter {
                category: Some(DocumentCategory::Task),
                ..Default::default()
            },
            &DocSort::by_updated(SortDir::Desc),
            100,
        )
        .await
        .map_err(json_err)?;
    Ok(tasks
        .iter()
        .map(|t| {
            let mut v = json!({
                "document_id": t.document_id,
                "project": t.project_slug(),
                "updated_at": t.updated_at.to_rfc3339(),
            });
            if let Some(st) = t.metadata.extra.get("status").and_then(|x| x.as_str()) {
                v["status"] = json!(st);
            }
            v
        })
        .collect())
}

const STATE_MAX_CONTENT_CHARS: usize = 5 * 1024 * 1024;

fn state_namespace(args: &Value) -> Result<&str, Value> {
    let namespace = args.get("namespace").and_then(Value::as_str).unwrap_or("");
    if namespace.is_empty()
        || namespace.len() > 64
        || !namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(json!({
            "code": -32602,
            "message": "namespace must be 1-64 ASCII letters, digits, '.', '_' or '-'"
        }));
    }
    Ok(namespace)
}

fn state_key(args: &Value) -> Result<&str, Value> {
    let key = args.get("key").and_then(Value::as_str).unwrap_or("");
    if key.is_empty() || key.chars().count() > 512 || key.contains('\0') {
        return Err(json!({
            "code": -32602,
            "message": "key must be 1-512 characters and contain no NUL"
        }));
    }
    Ok(key)
}

fn state_document_id(seat_id: &str, namespace: &str, key: &str) -> String {
    let identity = format!("{seat_id}\0{namespace}\0{key}");
    format!("external_state_{}", slc_core::content_hash(&identity))
}

fn state_namespace_tag(namespace: &str) -> String {
    format!("external-state-namespace-{namespace}")
}

fn state_etag(content: &str) -> String {
    slc_core::content_hash(content)
}

fn state_document_matches(doc: &Document, seat_id: &str, namespace: &str, key: &str) -> bool {
    doc.seat_id.as_deref() == Some(seat_id)
        && doc
            .metadata
            .extra
            .get("external_state_namespace")
            .and_then(Value::as_str)
            == Some(namespace)
        && doc
            .metadata
            .extra
            .get("external_state_key")
            .and_then(Value::as_str)
            == Some(key)
}

fn workflow_delivery(
    recipient: Option<&str>,
    task_id: &str,
    event_id: Option<&str>,
    event_kind: &str,
) -> Value {
    let message = if matches!(event_kind, "created" | "ready") {
        format!(
            "SLC task {task_id} is ready at the head of your FIFO. Read it with get_task and call start_task before editing."
        )
    } else {
        format!(
            "SLC task {task_id} has a new {event_kind} event. Read list_task_events for canonical content and state."
        )
    };
    json!({
        "recipient": recipient,
        "correlation_id": task_id,
        "idempotency_key": event_id,
        "message": message,
    })
}

/// Reporting remains valid while held; only execution authority is withheld.
fn workflow_delivery_if_released(
    engine: &SlcEngine,
    recipient: Option<&str>,
    task_id: &str,
    event_id: Option<&str>,
    event_kind: &str,
) -> Value {
    if recipient.is_none_or(|principal| engine.workflow_principal_held(principal))
        || (matches!(event_kind, "created" | "ready")
            && recipient.is_some_and(|principal| engine.workflow_principal_protected(principal)))
    {
        // Protected heads are admitted only via the service reservation path;
        // a generic MCP delivery would permit a transport to bypass it.
        return Value::Null;
    }
    workflow_delivery(recipient, task_id, event_id, event_kind)
}

async fn call_tool(
    engine: &SlcEngine,
    seat_id: &str,
    name: &str,
    args: &Value,
    events: &tokio::sync::broadcast::Sender<Value>,
    pagination: PaginationPolicy,
) -> Result<Value, Value> {
    engine
        .seats
        .ensure_seat(seat_id)
        .await
        .map_err(|e| json!({"code": -32000, "message": e.to_string()}))?;
    let mut text = match name {
        "command" => {
            let input = args.get("input").and_then(|v| v.as_str()).unwrap_or("");
            if !input.starts_with('/') {
                return Err(json!({"code": -32602, "message": "command must start with /"}));
            }
            let mut parts = input[1..].split_whitespace();
            let cmd = parts.next().unwrap_or("");
            let cmd_result: Result<Value, Value> = match cmd {
                "limit" => {
                    let n = parts.next().and_then(|v| v.parse::<u64>().ok());
                    let Some(n) = n else {
                        return Err(json!({"code": -32602, "message": "usage: /limit <tokens>"}));
                    };
                    let ok = engine
                        .seats
                        .set_context_key(seat_id, "context_limit_tokens", json!(n))
                        .await
                        .map_err(json_err)?;
                    Ok(json!({"success": ok, "context_limit_tokens": n,
                               "message": "Context limit set (tokens)"}))
                }
                "ctx" => {
                    let limit = engine.context_limit_for(seat_id).await.map_err(json_err)?;
                    let seat = engine.seats.get_seat(seat_id).await.map_err(json_err)?;
                    let active = engine
                        .document_get_active(seat_id)
                        .await
                        .map_err(json_err)?;
                    let focuses = engine.focus_list(seat_id, None).await.map_err(json_err)?;
                    let projects = project_list(engine).await?;
                    let tasks = task_list(engine, Some(seat_id)).await?;
                    Ok(json!({"limit_tokens": limit,
                           "active_document": active.map(|d| d.document_id),
                           "focus_count": focuses.len(), "seat_context": seat.map(|s| s.context),
                           "projects": projects, "tasks": tasks}))
                }
                "update_context" => {
                    // The slash command = the same MCP tool update_context;
                    // the summary is taken from the rest of the string.
                    let summary = parts.collect::<Vec<_>>().join(" ");
                    let empty: Vec<String> = Vec::new();
                    build_context(
                        engine,
                        seat_id,
                        &summary,
                        &empty,
                        &empty,
                        &empty,
                        true,
                        pagination.context_token_limit,
                        events,
                    )
                    .await
                }
                "save_context" => {
                    // Saving a snapshot = update_context with a summary.
                    let summary = parts.collect::<Vec<_>>().join(" ");
                    if summary.is_empty() {
                        return Err(
                            json!({"code": -32602, "message": "usage: /save_context <summary>"}),
                        );
                    }
                    let empty: Vec<String> = Vec::new();
                    build_context(
                        engine,
                        seat_id,
                        &summary,
                        &empty,
                        &empty,
                        &empty,
                        true,
                        pagination.context_token_limit,
                        events,
                    )
                    .await
                }
                "search" => {
                    // Search knowledge-base documents: /search <query>.
                    let query = parts.collect::<Vec<_>>().join(" ");
                    if query.is_empty() {
                        return Err(json!({"code": -32602, "message": "usage: /search <query>"}));
                    }
                    let hits = engine
                        .search(&query, Some(seat_id), 10)
                        .await
                        .map_err(json_err)?;
                    Ok(json!({"results": hits.iter().map(|h| json!({
                        "document_id": h.document.document_id,
                        "category": h.document.category.as_str(),
                        "folder": h.document.folder,
                        "score": h.rank_score,
                    })).collect::<Vec<_>>()}))
                }
                "help" => Ok(json!({"commands": [
                    "/limit <tokens> — set the seat context budget in tokens",
                    "/ctx — show the current context slice and active state",
                    "/search <query> — search knowledge-base documents",
                    "/update_context [summary] — build context like the MCP tool",
                    "/save_context <summary> — save a context snapshot to history",
                    "/help — show this list",
                ]})),
                other => {
                    return Err(
                        json!({"code": -32602, "message": format!("unknown command: /{other} — use /help")}),
                    );
                }
            };
            cmd_result?
        }
        "search" => {
            let query = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
            let hits = engine
                .search(query, Some(seat_id), limit)
                .await
                .map_err(json_err)?;
            json!({"results": hits.iter().map(|h| json!({
                "document_id": h.document.document_id,
                "category": h.document.category.as_str(),
                "folder": h.document.folder,
                "score": h.rank_score,
                "content": h.document.content,
            })).collect::<Vec<_>>()})
        }
        "get_document" => {
            let id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            // Visibility: own/public document or a seat with the operator role.
            match engine.get_document(id).await.map_err(json_err)? {
                Some(d) if engine.can_read_document(seat_id, &d) => {
                    json!({"document_id": d.document_id, "category": d.category.as_str(), "folder": d.folder, "content": d.content, "tags": d.tags, "metadata": d.metadata, "seat_id": d.seat_id, "auto_load": d.auto_load, "references": d.references, "created_at": d.created_at.to_rfc3339(), "updated_at": d.updated_at.to_rfc3339()})
                }
                // A typed not-found (not a success body carrying `error`) so the
                // caller gets an actionable, self-correcting answer.
                _ => {
                    return Err(json!({
                        "code": -32004,
                        "kind": "not_found",
                        "message": format!("document not found: {id}")
                    }));
                }
            }
        }
        "add_document" => {
            let id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let category = DocumentCategory::parse(
                args.get("category")
                    .and_then(|v| v.as_str())
                    .unwrap_or("custom"),
            )
            .ok_or_else(|| json!({"code": -32602, "message": "bad category"}))?;
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let folder = args
                .get("folder")
                .and_then(|v| v.as_str())
                .map(String::from);
            let mut doc = Document::with_folder(
                id,
                category,
                folder,
                content,
                DocMeta::default(),
                vec![],
                Some(seat_id.into()),
            );
            engine.add_document(&mut doc).await.map_err(json_err)?;
            json!({
                "document_id": doc.document_id,
                "folder": doc.folder.clone().unwrap_or_else(|| doc.default_folder()),
            })
        }
        "remember" => {
            let event_id = args.get("event_id").and_then(|v| v.as_str()).unwrap_or("");
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            engine
                .remember(seat_id, event_id, content)
                .await
                .map_err(json_err)?;
            json!({"recorded": event_id})
        }
        "recall" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
            let docs = engine.recall(seat_id, limit).await.map_err(json_err)?;
            json!({"events": docs.iter().map(|d| json!({
                "document_id": d.document_id,
                "level": d.metadata.doc_level.map(|l| l.as_str()),
                "content": d.content,
            })).collect::<Vec<_>>()})
        }
        "seat_info" => match engine.seats.get_seat(seat_id).await.map_err(json_err)? {
            Some(s) => {
                json!({"seat_id": s.seat_id, "status": format!("{:?}", s.status), "usage_stats": s.usage_stats})
            }
            None => json!({"seat_id": seat_id}),
        },
        "compress_now" => {
            let r = engine.compress(seat_id).await.map_err(json_err)?;
            json!({"l1_to_l2": r.l1_to_l2, "l2_to_l3": r.l2_to_l3, "l3_to_l4": r.l3_to_l4,
                   "skipped": r.skipped})
        }
        "consolidate_now" => {
            let r = engine.consolidate(seat_id).await.map_err(json_err)?;
            json!({"sources": r.sources, "facts_added": r.facts_added,
                   "facts_total": r.facts_total, "skipped": r.skipped})
        }
        "focus_add" => {
            let title = args.get("title").and_then(|v| v.as_str()).unwrap_or("");
            let description = args
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let priority = args.get("priority").and_then(|v| v.as_i64()).unwrap_or(5);
            let depends_on: Vec<String> = args
                .get("depends_on")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            let mind_type = args
                .get("mind_type")
                .and_then(|v| v.as_str())
                .map(String::from);
            let item = engine
                .focus_add(
                    seat_id,
                    title,
                    description,
                    priority,
                    &depends_on,
                    mind_type.as_deref(),
                )
                .await
                .map_err(json_err)?;
            json!({"focus_id": item.focus_id, "priority": item.priority})
        }
        "focus_list" => {
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .require_seat_manage(seat_id, target)
                .await
                .map_err(json_err)?;
            let mind_type = args
                .get("mind_type")
                .and_then(|v| v.as_str())
                .and_then(parse_mind);
            let items = engine
                .focus_list(target, mind_type)
                .await
                .map_err(json_err)?;
            json!({"focuses": items.iter().map(|f| json!({
                "focus_id": f.focus_id, "title": f.title, "description": f.description,
                "priority": f.priority, "depends_on": f.depends_on,
            })).collect::<Vec<_>>(), "target_seat": target})
        }
        "focus_update" => {
            let focus_id = args.get("focus_id").and_then(|v| v.as_str()).unwrap_or("");
            let title = args.get("title").and_then(|v| v.as_str()).map(String::from);
            let description = args
                .get("description")
                .and_then(|v| v.as_str())
                .map(String::from);
            let priority = args.get("priority").and_then(|v| v.as_i64());
            let depends_on: Option<Vec<String>> =
                args.get("depends_on").and_then(|v| v.as_array()).map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(String::from))
                        .collect()
                });
            let ok = engine
                .focus_update(
                    seat_id,
                    focus_id,
                    title.as_deref(),
                    description.as_deref(),
                    priority,
                    depends_on.as_deref(),
                )
                .await
                .map_err(json_err)?;
            json!({"updated": ok})
        }
        "focus_remove" => {
            let focus_id = args.get("focus_id").and_then(|v| v.as_str()).unwrap_or("");
            let ok = engine
                .focus_remove(seat_id, focus_id)
                .await
                .map_err(json_err)?;
            json!({"removed": ok})
        }

        "reminder_create" => {
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let remind_at = args.get("remind_at").and_then(|v| v.as_str()).unwrap_or("");
            let mind_type = args.get("mind_type").and_then(|v| v.as_str());
            let dt = slc_core::parse_remind_at(remind_at).map_err(json_err)?;
            let r = engine
                .reminder_create(seat_id, content, dt, mind_type)
                .await
                .map_err(json_err)?;
            json!({"reminder_id": r.reminder_id, "remind_at": r.remind_at.to_rfc3339()})
        }
        "reminder_list" => {
            let items = engine.reminder_list(seat_id).await.map_err(json_err)?;
            json!({"reminders": items.iter().map(|r| json!({
                "reminder_id": r.reminder_id, "content": r.content, "status": r.status,
                "remind_at": r.remind_at.to_rfc3339(),
            })).collect::<Vec<_>>()})
        }
        "reminder_cancel" => {
            let reminder_id = args
                .get("reminder_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let ok = engine
                .reminder_cancel(seat_id, reminder_id)
                .await
                .map_err(json_err)?;
            json!({"cancelled": ok})
        }
        "pop_notifications" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(5) as usize;
            let items = engine
                .pop_notifications(seat_id, limit)
                .await
                .map_err(json_err)?;
            json!({"notifications": items.iter().map(|n| json!({
                "notification_id": n.notification_id, "source": n.source,
                "title": n.title, "body": n.body, "metadata": n.metadata,
            })).collect::<Vec<_>>()})
        }
        "info" => {
            let seat = engine.seats.get_seat(seat_id).await.map_err(json_err)?;
            match seat {
                Some(s) => json!({
                    "seat_id": s.seat_id, "name": s.name,
                    "active_task_id": s.active_task_id,
                    "created_at": s.created_at.to_rfc3339(),
                    "last_accessed": s.last_accessed.to_rfc3339(),
                }),
                None => json!({"seat_id": seat_id}),
            }
        }
        // tasks
        "assign_task" => {
            let assignee = args.get("assignee").and_then(Value::as_str).unwrap_or("");
            let name = args.get("name").and_then(Value::as_str).unwrap_or("");
            let description = args
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("");
            let parent_task_id = args
                .get("parent_task_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            let project_id = args
                .get("project_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            let auto_load = str_array(args, "auto_load");
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let assignment = engine
                .workflow_assign_task_with_outcome(
                    seat_id,
                    assignee,
                    name,
                    description,
                    parent_task_id,
                    project_id,
                    &auto_load,
                    &metadata,
                    idempotency_key,
                )
                .await
                .map_err(json_err)?;
            let created = assignment.invocation_outcome
                == slc_core::workflow::AssignmentInvocationOutcome::Created;
            let queue = if created || assignment.fresh_transition {
                Some(
                    engine
                        .workflow_reconcile_task_queue(seat_id, assignee)
                        .await
                        .map_err(json_err)?,
                )
            } else {
                None
            };
            let wake_recommended = assignment.delivery_needed;
            let delivery = wake_recommended.then(|| {
                workflow_delivery_if_released(
                    engine,
                    Some(assignee),
                    &assignment.task.task_id,
                    assignment.task.queue_ready_event_id.as_deref(),
                    "ready",
                )
            });
            if assignment.fresh_transition
                && let Some(target_seat) = engine.workflow_seat(assignee)
            {
                let _ = events.send(json!({
                    "type": "task_assigned",
                    "seat_id": target_seat,
                    "task_id": assignment.task.task_id,
                    "issuer": assignment.task.issuer,
                    "assignee": assignment.task.assignee,
                    "queue_state": assignment.task.queue_state,
                }));
            }
            json!({
                "success": true,
                "task": assignment.task,
                "queue": queue,
                "delivery": delivery,
                "wake_recommended": wake_recommended,
                "invocation_outcome": assignment.invocation_outcome,
                "fresh_transition": assignment.fresh_transition,
                "delivery_needed": assignment.delivery_needed,
                "replayed": assignment.invocation_outcome == slc_core::workflow::AssignmentInvocationOutcome::Replayed,
                "portfolio_identity_conflict": assignment.invocation_outcome == slc_core::workflow::AssignmentInvocationOutcome::PortfolioIdentityConflict,
                "existing_task_id": assignment.existing_task_id,
                "next_attempt": assignment.next_attempt,
            })
        }
        "assign_portfolio_task" => {
            let actor = engine.workflow_principal(seat_id);
            if actor != "manager" {
                return Err(json_err(slc_core::SlcError::PermissionDenied(
                    "assign_portfolio_task is restricted to the manager principal".into(),
                )));
            }
            let assignee = args.get("assignee").and_then(Value::as_str).unwrap_or("");
            let name = args.get("name").and_then(Value::as_str).unwrap_or("");
            let description = args
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("");
            let parent_task_id = args
                .get("parent_task_id")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty());
            let auto_load = str_array(args, "auto_load");
            let mut metadata = json!({
                "pipeline": "leads_mass_redesign",
                "slug": args.get("slug").and_then(Value::as_str).unwrap_or(""),
                "stage": args.get("stage").and_then(Value::as_str).unwrap_or(""),
                "artifact_root": args.get("artifact_root").and_then(Value::as_str).unwrap_or(""),
                "attempt": args.get("attempt").and_then(Value::as_u64).unwrap_or(0),
            });
            if let Some(value) = args
                .get("artifact_revision")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            {
                metadata["artifact_revision"] = json!(value);
            }
            if let Some(value) = args
                .get("tester_verdict")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            {
                metadata["tester_verdict"] = json!(value);
            }
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let assignment = engine
                .workflow_assign_task_with_outcome(
                    seat_id,
                    assignee,
                    name,
                    description,
                    parent_task_id,
                    Some("leads_mass_redesign"),
                    &auto_load,
                    &metadata,
                    idempotency_key,
                )
                .await
                .map_err(json_err)?;
            let created = assignment.invocation_outcome
                == slc_core::workflow::AssignmentInvocationOutcome::Created;
            let queue = if created || assignment.fresh_transition {
                Some(
                    engine
                        .workflow_reconcile_task_queue(seat_id, assignee)
                        .await
                        .map_err(json_err)?,
                )
            } else {
                None
            };
            let wake_recommended = assignment.delivery_needed;
            let delivery = wake_recommended.then(|| {
                workflow_delivery_if_released(
                    engine,
                    Some(assignee),
                    &assignment.task.task_id,
                    assignment.task.queue_ready_event_id.as_deref(),
                    "ready",
                )
            });
            if assignment.fresh_transition
                && let Some(target_seat) = engine.workflow_seat(assignee)
            {
                let _ = events.send(json!({
                    "type": "task_assigned",
                    "seat_id": target_seat,
                    "task_id": assignment.task.task_id,
                    "issuer": assignment.task.issuer,
                    "assignee": assignment.task.assignee,
                    "queue_state": assignment.task.queue_state,
                }));
            }
            json!({
                "success": true,
                "task": assignment.task,
                "queue": queue,
                "delivery": delivery,
                "wake_recommended": wake_recommended,
                "invocation_outcome": assignment.invocation_outcome,
                "fresh_transition": assignment.fresh_transition,
                "delivery_needed": assignment.delivery_needed,
                "replayed": assignment.invocation_outcome == slc_core::workflow::AssignmentInvocationOutcome::Replayed,
                "portfolio_identity_conflict": assignment.invocation_outcome == slc_core::workflow::AssignmentInvocationOutcome::PortfolioIdentityConflict,
                "existing_task_id": assignment.existing_task_id,
                "next_attempt": assignment.next_attempt,
            })
        }
        "portfolio_index" => {
            let index = engine
                .workflow_portfolio_index(seat_id)
                .await
                .map_err(json_err)?;
            serde_json::to_value(index).map_err(|error| {
                json!({"code": -32603, "message": format!("portfolio index serialization failed: {error}")})
            })?
        }
        "create_task" => {
            let name = args.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let description = args
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let project_id = args.get("project_id").and_then(|v| v.as_str());
            let auto_load = str_array(args, "auto_load");
            let metadata = args.get("metadata").cloned().unwrap_or(json!({}));
            let t = engine
                .task_create(
                    seat_id,
                    name,
                    description,
                    project_id,
                    &auto_load,
                    &metadata,
                )
                .await
                .map_err(json_err)?;
            json!({"success": true, "task_id": t.task_id, "name": t.name, "project_id": t.project_id, "message": format!("Task '{}' created", t.name)})
        }
        "get_task" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let task = engine
                .workflow_get_task(seat_id, task_id)
                .await
                .map_err(json_err)?;
            json!({"success": true, "task": task})
        }
        "start_task" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let message = args
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Started");
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let (task, event) = engine
                .workflow_start_task(seat_id, task_id, message, idempotency_key)
                .await
                .map_err(json_err)?;
            if let Some(issuer) = task.issuer.as_deref()
                && let Some(target_seat) = engine.workflow_seat(issuer)
            {
                let _ = events.send(json!({
                    "type": "task_started",
                    "seat_id": target_seat,
                    "task_id": task.task_id,
                    "assignee": task.assignee,
                }));
            }
            json!({
                "success": true,
                "task": task,
                "event": event,
                "delivery": workflow_delivery_if_released(
                    engine,
                    task.issuer.as_deref(),
                    &task.task_id,
                    Some(&event.event_id),
                    "started",
                ),
                "wake_recommended": false,
            })
        }
        "report_task" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let status = args.get("status").and_then(Value::as_str).unwrap_or("");
            let summary = args.get("summary").and_then(Value::as_str).unwrap_or("");
            // Omitted metadata preserves the historical empty-object default;
            // explicit null/scalar/array values reach the engine and are rejected
            // as typed InvalidInput instead of being silently normalized.
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let (task, event, _next_ready_task) = engine
                .workflow_report_task(seat_id, task_id, status, summary, metadata, idempotency_key)
                .await
                .map_err(json_err)?;
            if let Some(issuer) = task.issuer.as_deref()
                && let Some(target_seat) = engine.workflow_seat(issuer)
            {
                let _ = events.send(json!({
                    "type": "task_reported",
                    "seat_id": target_seat,
                    "task_id": task.task_id,
                    "event_id": event.event_id,
                    "status": task.status,
                    "assignee": task.assignee,
                }));
            }
            let terminal = matches!(task.status.as_str(), "COMPLETED" | "BLOCKED" | "FAILED");
            let polled_manager_portfolio = terminal
                && task.issuer.as_deref() == Some("manager")
                && task.project_id.as_deref() == Some("leads_mass_redesign");
            json!({
                "success": true,
                "task": task,
                "event": event,
                "delivery": if polled_manager_portfolio {
                    Value::Null
                } else {
                    workflow_delivery_if_released(
                        engine,
                        task.issuer.as_deref(),
                        &task.task_id,
                        Some(&event.event_id),
                        event.kind.as_str(),
                    )
                },
                "wake_recommended": terminal && !polled_manager_portfolio
                    && task.issuer.as_deref().is_some_and(|p| !engine.workflow_principal_held(p)),
            })
        }
        "cancel_task" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let reason = args.get("reason").and_then(Value::as_str).unwrap_or("");
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let outcome = engine
                .workflow_cancel_task_with_outcome(
                    seat_id,
                    task_id,
                    reason,
                    metadata,
                    idempotency_key,
                )
                .await
                .map_err(json_err)?;
            match outcome {
                // A running task keeps its lane: nothing is released or woken
                // here. The operator stop controller finalizes it after the
                // executor is proven gone.
                slc_core::workflow::TaskCancelOutcome::StopRequested {
                    task,
                    event,
                    request,
                    replayed,
                } => {
                    let stop_finished = matches!(request.state.as_str(), "completed" | "abandoned");
                    let note = if stop_finished {
                        format!(
                            "The stop request is finished: the task is now {}. Nothing else to do.",
                            task.status
                        )
                    } else {
                        "The task is running, so it was NOT cancelled yet. A durable stop request was recorded; the operator stop controller stops the executor, verifies it is gone and closes the task (CANCELLED, or the assignee's own report if it finished first), then wakes the next FIFO head. Poll get_task until the status is final (not IN_WORK); do not start a replacement meanwhile.".to_string()
                    };
                    json!({
                        "success": true,
                        "stop_requested": true,
                        "stop_completed": stop_finished,
                        "replayed": replayed,
                        "task": task,
                        "event": event,
                        "stop_request": request,
                        "delivery": Value::Null,
                        "wake_recommended": false,
                        "next_ready_task": Value::Null,
                        "next_wake_recommended": false,
                        "next_delivery": Value::Null,
                        "note": note,
                    })
                }
                slc_core::workflow::TaskCancelOutcome::Cancelled {
                    task,
                    event,
                    next_ready_task,
                } => {
                    if let Some(assignee) = task.assignee.as_deref()
                        && let Some(target_seat) = engine.workflow_seat(assignee)
                    {
                        let _ = events.send(json!({
                            "type": "task_cancelled",
                            "seat_id": target_seat,
                            "task_id": task.task_id,
                            "event_id": event.event_id,
                            "actor": event.actor,
                        }));
                    }
                    let next_delivery = next_ready_task
                        .as_ref()
                        .filter(|next| {
                            next.assignee
                                .as_deref()
                                .is_some_and(|p| !engine.workflow_principal_held(p))
                        })
                        .map(|next| {
                            workflow_delivery_if_released(
                                engine,
                                next.assignee.as_deref(),
                                &next.task_id,
                                next.queue_ready_event_id.as_deref(),
                                "ready",
                            )
                        });
                    let next_wake_recommended = next_delivery.is_some();
                    json!({
                        "success": true,
                        "task": task,
                        "event": event,
                        "delivery": workflow_delivery_if_released(
                            engine,
                            event.recipient.as_deref(),
                            &task.task_id,
                            Some(&event.event_id),
                            "cancelled",
                        ),
                        "wake_recommended": false,
                        "next_ready_task": next_ready_task,
                        "next_wake_recommended": next_wake_recommended,
                        "next_delivery": next_delivery,
                    })
                }
            }
        }
        "finalize_cancel_task" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let request_event_id = args
                .get("request_event_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let start_event_id = args
                .get("start_event_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let run_id = args.get("run_id").and_then(Value::as_str).unwrap_or("");
            let key = args.get("idempotency_key").and_then(Value::as_str);
            let (task, event, next_ready_task) = engine
                .workflow_finalize_cancel_task(
                    seat_id,
                    task_id,
                    request_event_id,
                    start_event_id,
                    run_id,
                    key,
                )
                .await
                .map_err(json_err)?;
            let next_delivery = next_ready_task
                .as_ref()
                .filter(|next| {
                    next.assignee
                        .as_deref()
                        .is_some_and(|p| !engine.workflow_principal_held(p))
                })
                .map(|next| {
                    workflow_delivery_if_released(
                        engine,
                        next.assignee.as_deref(),
                        &next.task_id,
                        next.queue_ready_event_id.as_deref(),
                        "ready",
                    )
                });
            json!({"success":true,"task":task,"event":event,
                "next_ready_task":next_ready_task,"next_wake_recommended":next_delivery.is_some(),
                "next_delivery":next_delivery,"wake_recommended":false})
        }
        "task_message" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let recipient = args.get("recipient").and_then(Value::as_str).unwrap_or("");
            let message = args.get("message").and_then(Value::as_str).unwrap_or("");
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let idempotency_key = args.get("idempotency_key").and_then(Value::as_str);
            let result = engine
                .workflow_task_message_with_outcome(
                    seat_id,
                    task_id,
                    recipient,
                    message,
                    metadata,
                    idempotency_key,
                )
                .await
                .map_err(json_err)?;
            // The core may resolve an omitted task ID from the active task.
            // Use its canonical event identity for notifications, delivery, and fencing.
            if !result.replayed
                && let Some(target_seat) = engine.workflow_seat(recipient)
            {
                let _ = events.send(json!({
                    "type": "task_message",
                    "seat_id": target_seat,
                    "task_id": result.event.task_id,
                    "event_id": result.event.event_id,
                    "actor": result.event.actor,
                }));
            }
            let delivery = (!result.replayed).then(|| {
                workflow_delivery_if_released(
                    engine,
                    Some(recipient),
                    &result.event.task_id,
                    Some(&result.event.event_id),
                    "message",
                )
            });
            let wake_recommended = delivery.as_ref().is_some_and(|value| !value.is_null());
            json!({
                "success": true,
                "event": result.event,
                "replayed": result.replayed,
                "delivery": delivery,
                "wake_recommended": wake_recommended,
            })
        }
        "list_task_events" => {
            let task_id = args.get("task_id").and_then(Value::as_str).unwrap_or("");
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let task_events = engine
                .workflow_task_events(seat_id, task_id, limit)
                .await
                .map_err(json_err)?;
            json!({"success": true, "task_id": task_id, "events": task_events})
        }
        "reconcile_task_queue" => {
            let assignee = args.get("assignee").and_then(Value::as_str).unwrap_or("");
            let queue = engine
                .workflow_reconcile_task_queue(seat_id, assignee)
                .await
                .map_err(json_err)?;
            let ready_task = queue.ready_task();
            let delivery = ready_task.as_ref().map(|task| {
                workflow_delivery_if_released(
                    engine,
                    task.assignee.as_deref(),
                    &task.task_id,
                    task.queue_ready_event_id.as_deref(),
                    "ready",
                )
            });
            json!({
                "success": true,
                "queue": queue,
                "ready_task": ready_task,
                "delivery": delivery,
                "wake_recommended": delivery.is_some(),
            })
        }
        "update_task" => {
            if args.get("status").is_some_and(|status| !status.is_string()) {
                return Err(json_err(slc_core::SlcError::InvalidInput(
                    "status must be a string when supplied".into(),
                )));
            }
            let task_id = args.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
            let name = args.get("name").and_then(|v| v.as_str());
            // Body: diff (new canon) or legacy description/description_patch
            // (old agent instructions) — both are accepted.
            let description = args.get("description").and_then(|v| v.as_str());
            let description_patch = args
                .get("diff")
                .cloned()
                .or_else(|| args.get("description_patch").cloned());
            if description.is_some() && description_patch.is_some() {
                return Err(
                    json!({"code": -32602, "message": "pass either full-replacement description or diff/description_patch, not both"}),
                );
            }
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .map(|p| if p.is_empty() { None } else { Some(p) })
                .flatten();
            let project_id = project_id.map(Some);
            let auto_load = args.get("auto_load").map(|_| str_array(args, "auto_load"));
            let status = args.get("status").and_then(|v| v.as_str());
            let metadata = args.get("metadata").cloned();
            // Full manager semantics live in the engine: the caller's own or
            // public objects, or a manager (operator + SLC_SEAT_MANAGE_ACL)
            // of any managed seat, including workflow tasks in IN_WORK (the
            // canonical route through the workflow store with an audit
            // event). An unknown id is a separate explicit NotFound error, a
            // foreign task without rights — PermissionDenied, workflow
            // statuses — via start/report/cancel events. All application
            // errors come back as isError:true.
            let updated = engine
                .task_update(
                    seat_id,
                    task_id,
                    name,
                    description,
                    description_patch.as_ref(),
                    project_id,
                    auto_load.as_deref(),
                    status,
                    metadata.as_ref(),
                )
                .await
                .map_err(json_err)?;
            // The body changed — re-embed for semantic search.
            let _ = engine.reembed_document(task_id).await;
            json!({"success": true, "task_id": task_id, "name": updated.name, "message": "Task updated"})
        }
        "delete_task" => {
            let task_id = args.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
            let ok = engine
                .task_delete(seat_id, task_id)
                .await
                .map_err(json_err)?;
            json!({"success": ok, "task_id": task_id, "message": if ok { "Task deleted" } else { "Task not found" }})
        }
        "activate_task" => {
            let task_id = args.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            let ok = engine
                .task_activate_for(seat_id, target, task_id)
                .await
                .map_err(json_err)?;
            json!({"success": ok, "task_id": task_id, "target_seat": target, "message": if ok { "Task activated" } else { "Task not found or not visible" }})
        }
        "deactivate_task" => {
            // clear the active task pointer
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .require_seat_manage(seat_id, target)
                .await
                .map_err(json_err)?;
            engine
                .seats
                .set_active_task(target, None, None)
                .await
                .map_err(json_err)?;
            json!({"success": true, "seat_id": target, "message": "Task deactivated"})
        }
        "get_active_task" => {
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .require_seat_manage(seat_id, target)
                .await
                .map_err(json_err)?;
            let active = engine.task_get_active(target).await.map_err(json_err)?;
            let active = if let Some(task) = active {
                match engine.get_document(&task.task_id).await.map_err(json_err)? {
                    Some(doc) if engine.can_read_document(seat_id, &doc) => Some(task),
                    _ => None,
                }
            } else {
                None
            };
            match active {
                Some(t) => {
                    json!({"success": true, "has_active_task": true, "target_seat": target, "task_id": t.task_id, "name": t.name, "description": t.description, "status": t.status, "project_id": t.project_id})
                }
                None => {
                    json!({"success": true, "has_active_task": false, "target_seat": target, "message": "No active task"})
                }
            }
        }
        "activate_document" => {
            let document_id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            let ok = engine
                .document_activate_for(seat_id, target, document_id)
                .await
                .map_err(json_err)?;
            if ok {
                // Hook: notify subscribers (SSE) so automation can react.
                let _ = events.send(json!({
                    "type": "document_activated", "seat_id": target, "document_id": document_id,
                }));
                json!({"success": true, "document_id": document_id, "target_seat": target, "message": "Document activated (context anchor)"})
            } else {
                json!({"success": false, "error": format!(
                    "document not activated: {document_id} (not found, or the seat {target} could not be anchored)")})
            }
        }
        "deactivate_document" => {
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .document_deactivate_for(seat_id, target)
                .await
                .map_err(json_err)?;
            json!({"success": true, "target_seat": target, "message": "Active document cleared"})
        }
        "get_active_document" => {
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .require_seat_manage(seat_id, target)
                .await
                .map_err(json_err)?;
            match engine
                .document_get_active(target)
                .await
                .map_err(json_err)?
                .filter(|doc| engine.can_read_document(seat_id, doc))
            {
                Some(d) => {
                    json!({"success": true, "has_active_document": true, "target_seat": target, "document_id": d.document_id, "category": d.category.as_str(), "content": d.content, "tags": d.tags})
                }
                None => {
                    json!({"success": true, "has_active_document": false, "target_seat": target, "message": "No active document"})
                }
            }
        }
        "list_tasks" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let status = args.get("status").and_then(|v| v.as_str());
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
            if let Some(target) = args
                .get("target_seat")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            {
                engine
                    .require_seat_manage(seat_id, target)
                    .await
                    .map_err(json_err)?;
                let tasks = engine
                    .task_list(target, project_id, status, limit)
                    .await
                    .map_err(json_err)?;
                json!({"success": true, "tasks": tasks, "count": tasks.len(), "target_seat": target, "scope": "legacy-seat"})
            } else {
                let scope = match args.get("scope").and_then(Value::as_str) {
                    Some(raw) => TaskListScope::parse(raw).ok_or_else(|| {
                        json!({"code": -32602, "message": format!("unsupported task scope: {raw}")})
                    })?,
                    None => TaskListScope::Visible,
                };
                let assignee = args.get("assignee").and_then(Value::as_str);
                let issuer = args.get("issuer").and_then(Value::as_str);
                let tasks = engine
                    .workflow_list_tasks(
                        seat_id, scope, status, project_id, assignee, issuer, limit,
                    )
                    .await
                    .map_err(json_err)?;
                json!({"success": true, "tasks": tasks, "count": tasks.len(), "principal": engine.workflow_principal(seat_id)})
            }
        }
        // projects
        "create_project" => {
            let name = args.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let description = args
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let auto_load = str_array(args, "auto_load");
            let metadata = args.get("metadata").cloned().unwrap_or(json!({}));
            let p = engine
                .project_create(seat_id, name, description, &auto_load, &metadata)
                .await
                .map_err(json_err)?;
            json!({"success": true, "project_id": p.project_id, "name": p.name, "message": format!("Project '{}' created", p.name)})
        }
        "update_project" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let name = args.get("name").and_then(|v| v.as_str());
            let description = args.get("description").and_then(|v| v.as_str());
            let description_patch = args
                .get("diff")
                .cloned()
                .or_else(|| args.get("description_patch").cloned());
            if description.is_some() && description_patch.is_some() {
                return Err(
                    json!({"code": -32602, "message": "pass either full-replacement description or diff/description_patch, not both"}),
                );
            }
            let auto_load = args.get("auto_load").map(|_| str_array(args, "auto_load"));
            let status = args.get("status").and_then(|v| v.as_str());
            let metadata = args.get("metadata").cloned();
            match engine
                .project_update(
                    seat_id,
                    project_id,
                    name,
                    description,
                    description_patch.as_ref(),
                    auto_load.as_deref(),
                    status,
                    metadata.as_ref(),
                )
                .await
                .map_err(json_err)?
            {
                Some(_) => {
                    let _ = engine.reembed_document(project_id).await;
                    json!({"success": true, "project_id": project_id, "message": "Project updated"})
                }
                None => {
                    json!({"success": false, "error": format!("Project not found: {project_id}")})
                }
            }
        }
        "delete_project" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let ok = engine
                .project_delete(seat_id, project_id)
                .await
                .map_err(json_err)?;
            json!({"success": ok, "project_id": project_id, "message": if ok { "Project deleted" } else { "Project not found" }})
        }
        "get_project" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            match engine
                .project_get(seat_id, project_id)
                .await
                .map_err(json_err)?
            {
                Some(p) => {
                    json!({"success": true, "project_id": p.project_id, "name": p.name, "description": p.description, "status": p.status, "auto_load": p.auto_load})
                }
                None => {
                    json!({"success": false, "error": format!("Project not found: {project_id}")})
                }
            }
        }
        "list_projects" => {
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            engine
                .require_seat_manage(seat_id, target)
                .await
                .map_err(json_err)?;
            let status = args.get("status").and_then(|v| v.as_str());
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(50) as usize;
            let projects = engine
                .project_list(target, status, limit)
                .await
                .map_err(json_err)?;
            json!({"success": true, "projects": projects.iter().map(|p| json!({
                "project_id": p.project_id, "name": p.name, "status": p.status,
                "auto_load_count": p.auto_load.len(),
            })).collect::<Vec<_>>(), "count": projects.len(), "target_seat": target})
        }
        // profiles
        "get_user_profile" => match engine.get_user_profile(seat_id).await.map_err(json_err)? {
            Some(content) => json!({"exists": true, "content": content}),
            None => json!({"exists": false, "hint": "Create with update_user_profile(content)"}),
        },
        "update_user_profile" => {
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let existed = engine
                .upsert_user_profile(seat_id, content)
                .await
                .map_err(json_err)?;
            json!({"success": true, "action": if existed { "updated" } else { "created" }})
        }
        "get_seat_profile" => match engine.get_seat_profile(seat_id).await.map_err(json_err)? {
            Some((content, tz)) => {
                json!({"exists": true, "seat_id": seat_id, "timezone": tz, "content": content})
            }
            None => json!({"exists": false, "hint": "Create with update_seat_profile(content)"}),
        },
        "update_seat_profile" => {
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let timezone = args.get("timezone").and_then(|v| v.as_str());
            let existed = engine
                .upsert_seat_profile(seat_id, content, timezone)
                .await
                .map_err(json_err)?;
            json!({"success": true, "action": if existed { "updated" } else { "created" }, "seat_id": seat_id})
        }
        // pagination
        "get_page" => {
            let response_id = args
                .get("response_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let page = args.get("page").and_then(|v| v.as_u64()).unwrap_or(1) as usize;
            engine
                .get_page(seat_id, response_id, page)
                .await
                .map_err(json_err)?
        }
        "delete_response" => {
            let response_id = args
                .get("response_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            engine
                .delete_response(response_id)
                .await
                .map_err(json_err)?
        }
        "set_page_limit" => {
            let Some(tokens) = args
                .get("page_token_limit")
                .and_then(|v| v.as_u64())
                .map(|value| value as usize)
            else {
                return Err(json!({"code": -32602, "message": "page_token_limit is required"}));
            };
            engine.set_page_limit(tokens).await.map_err(json_err)?
        }
        "get_page_settings" => {
            let mut settings = engine.page_settings().await.map_err(json_err)?;
            let effective_limit = match pagination.page_token_limit {
                Some(limit) => limit,
                None => engine.page_token_limit().await.map_err(json_err)?,
            };
            settings["effective_enabled"] = json!(pagination.enabled);
            settings["effective_page_token_limit"] = json!(effective_limit);
            settings["connection_override"] = json!({
                "enabled": pagination.enabled
                    != slc_core::pagination::pagination_enabled_from_env(),
                "page_token_limit": pagination.page_token_limit.is_some(),
                "context_token_limit": pagination.context_token_limit,
            });
            settings
        }
        "update_context" => {
            let summary = args.get("summary").and_then(|v| v.as_str()).unwrap_or("");
            let include_base = args
                .get("include_base_docs")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let changes = str_array(args, "changes");
            let decisions = str_array(args, "decisions");
            let next_steps = str_array(args, "next_steps");
            build_context(
                engine,
                seat_id,
                summary,
                &changes,
                &decisions,
                &next_steps,
                include_base,
                pagination.context_token_limit,
                events,
            )
            .await?
        }
        "save_context" => {
            let summary = args.get("summary").and_then(|v| v.as_str()).unwrap_or("");
            if summary.trim().is_empty() {
                return Err(json!({"code": -32602, "message": "summary is required"}));
            }
            let include_base = args
                .get("include_base_docs")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let changes = str_array(args, "changes");
            let decisions = str_array(args, "decisions");
            let next_steps = str_array(args, "next_steps");
            build_context(
                engine,
                seat_id,
                summary,
                &changes,
                &decisions,
                &next_steps,
                include_base,
                pagination.context_token_limit,
                events,
            )
            .await?
        }
        "load_module" => {
            // Requires knowledge:public:write; in embedded/legacy modes every
            // principal is a superuser, so accept. Module seeding is out of
            // scope for the standalone engine — report the known modules.
            let module = args
                .get("module_name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let available = ["languages", "methodologies", "security"];
            if !available.contains(&module) {
                json!({"success": false, "error": format!("Unknown module: {module}"), "available_modules": available})
            } else {
                json!({"success": true, "module": module, "loaded_count": 0, "skipped_count": 0, "loaded_documents": []})
            }
        }
        "project_set_status" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let status = args.get("status").and_then(|v| v.as_str()).unwrap_or("");
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            match engine
                .project_set_status_for(seat_id, target, project_id, status)
                .await
                .map_err(json_err)?
            {
                Some(p) => {
                    json!({"success": true, "project_id": p.project_id, "status": p.status, "target_seat": target, "message": format!("Project status set to {}", p.status)})
                }
                None => {
                    json!({"success": false, "error": format!("project not found: {project_id}")})
                }
            }
        }
        "focus_set_archived" => {
            let focus_id = args.get("focus_id").and_then(|v| v.as_str()).unwrap_or("");
            let archived = args
                .get("archived")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let target = args
                .get("target_seat")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            let ok = engine
                .focus_set_archived_for(seat_id, target, focus_id, archived)
                .await
                .map_err(json_err)?;
            json!({"success": ok, "focus_id": focus_id, "archived": archived, "target_seat": target, "message": if ok { "Focus updated" } else { "Focus not found" }})
        }
        "seat_roles" => {
            let q = args
                .get("seat_id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(seat_id);
            let roles: Vec<&str> = engine.seat_roles(q).iter().map(|r| r.as_str()).collect();
            json!({
                "success": true,
                "seat_id": q,
                "roles": roles,
                "can_manage_seats": engine.can_manage_seats(q),
                "allowed_targets": engine.allowed_manage_targets(q),
            })
        }
        "rename_document" => {
            let document_id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let new_id = args
                .get("new_document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let report = engine
                .rename_document(seat_id, document_id, new_id, None)
                .await
                .map_err(json_err)?;
            json!({"success": true, "old_id": report.old_id, "new_id": report.new_id,
                   "links_fixed": report.links_fixed, "content_links_fixed": report.content_links_fixed,
                   "seats_updated": report.seats_updated,
                   "message": format!("Renamed {} → {}", report.old_id, report.new_id)})
        }
        "rename_task" => {
            let task_id = args.get("task_id").and_then(|v| v.as_str()).unwrap_or("");
            let new_name = args.get("new_name").and_then(|v| v.as_str()).unwrap_or("");
            let report = engine
                .rename_task(seat_id, task_id, new_name)
                .await
                .map_err(json_err)?;
            json!({"success": true, "old_id": report.old_id, "new_id": report.new_id,
                   "name": new_name, "links_fixed": report.links_fixed,
                   "seats_updated": report.seats_updated,
                   "message": format!("Task renamed: {} → {}", report.old_id, report.new_id)})
        }
        "rename_project" => {
            let project_id = args
                .get("project_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let new_name = args.get("new_name").and_then(|v| v.as_str()).unwrap_or("");
            let report = engine
                .rename_project(seat_id, project_id, new_name)
                .await
                .map_err(json_err)?;
            json!({"success": true, "old_id": report.old_id, "new_id": report.new_id,
                   "name": new_name, "links_fixed": report.links_fixed,
                   "seats_updated": report.seats_updated,
                   "message": format!("Project renamed: {} → {}", report.old_id, report.new_id)})
        }
        "list_documents" => {
            let category = args
                .get("category")
                .and_then(|v| v.as_str())
                .and_then(DocumentCategory::parse);
            let folder = args
                .get("folder")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let query = args
                .get("query")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let limit = args
                .get("limit")
                .and_then(|v| v.as_u64())
                .unwrap_or(100)
                .min(500) as usize;
            let filter = DocFilter {
                category,
                visible_to: Some(seat_id.into()),
                ..Default::default()
            };
            let docs = engine
                .store()
                .kb_find(&filter, &DocSort::by_updated(SortDir::Desc), limit)
                .await
                .map_err(json_err)?;
            let out: Vec<Value> = docs
                .iter()
                .filter(|d| folder.map_or(true, |f| d.folder.as_deref() == Some(f)))
                .filter(|d| {
                    query.map_or(true, |q| {
                        let q = q.to_lowercase();
                        d.document_id.to_lowercase().contains(&q)
                            || d.content.to_lowercase().contains(&q)
                    })
                })
                .map(|d| {
                    json!({
                        "document_id": d.document_id,
                        "category": d.category.as_str(),
                        "folder": d.folder,
                        "tags": d.tags,
                        "seat_id": d.seat_id,
                        "created_at": d.created_at.to_rfc3339(),
                        "updated_at": d.updated_at.to_rfc3339(),
                        "content_preview": d.content.chars().take(200).collect::<String>(),
                    })
                })
                .collect();
            json!({"success": true, "documents": out, "count": out.len()})
        }
        "update_document" => {
            let id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let Some(mut doc) = engine.get_document(id).await.map_err(json_err)? else {
                return Err(json!({
                    "code": -32004,
                    "kind": "not_found",
                    "message": format!("document not found: {id}")
                }));
            };
            if !engine.can_write_document(seat_id, &doc) {
                return Err(json_err(slc_core::SlcError::PermissionDenied(format!(
                    "document {id} belongs to another seat; only its owner or a manager (operator role with an SLC_SEAT_MANAGE_ACL target for that seat) may update it"
                ))));
            }
            if slc_core::tasks::is_workflow_task(&doc) {
                return Err(json!({
                    "code": -32002,
                    "kind": "invalid_input",
                    "message": "workflow tasks are append-only; use task_message, report_task, or cancel_task"
                }));
            }
            // Body: content (legacy, full replacement) and/or diff — both
            // are accepted (older agent instructions).
            if let Some(c) = args.get("content").and_then(|v| v.as_str()) {
                doc.content = c.to_string();
                doc.content_hash = slc_core::content_hash(c);
            }
            if let Some(patch) = args.get("diff").cloned() {
                doc.content = slc_core::tasks::apply_description_patch(&doc.content, &patch)
                    .map_err(|e| json!({"code": -32602, "message": e}))?;
                doc.content_hash = slc_core::content_hash(&doc.content);
            }
            if let Some(t) = args.get("tags").and_then(|v| v.as_array()) {
                doc.tags = t
                    .iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect();
            }
            if let Some(al) = args.get("auto_load").and_then(|v| v.as_array()) {
                doc.auto_load = al
                    .iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect();
            }
            if let Some(r) = args.get("references").and_then(|v| v.as_array()) {
                doc.references = r
                    .iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect();
            }
            if let Some(m) = args.get("metadata").and_then(|v| v.as_object()) {
                for (k, v) in m {
                    doc.metadata.extra.insert(k.clone(), v.clone());
                }
            }
            if let Some(s) = args.get("seat_id").and_then(|v| v.as_str()) {
                if !s.is_empty() && !engine.can_manage_target(seat_id, s) {
                    return Err(json_err(slc_core::SlcError::PermissionDenied(format!(
                        "seat {seat_id} has no right to assign document {id} to seat {s}"
                    ))));
                }
                doc.seat_id = if s.is_empty() { None } else { Some(s.into()) };
            }
            doc.updated_at = chrono::Utc::now();
            doc.version += 1;
            engine.store().kb_replace(&doc).await.map_err(json_err)?;
            let _ = engine.reembed_document(id).await;
            json!({"success": true, "document_id": id})
        }
        "delete_document" => {
            let id = args
                .get("document_id")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let purge = args.get("purge").and_then(|v| v.as_bool()).unwrap_or(false);
            if let Some(doc) = engine.store().kb_get(id).await.map_err(json_err)? {
                if !engine.can_write_document(seat_id, &doc) {
                    return Err(json_err(slc_core::SlcError::PermissionDenied(format!(
                        "document {id} belongs to another seat; only its owner or a manager (operator role with an SLC_SEAT_MANAGE_ACL target for that seat) may delete it"
                    ))));
                }
                if slc_core::tasks::is_workflow_task(&doc) {
                    return Err(json!({
                        "code": -32002,
                        "kind": "invalid_input",
                        "message": "workflow tasks cannot be deleted; preserve their event history"
                    }));
                }
            }
            let ok = if purge {
                engine.store().kb_purge(id).await.map_err(json_err)?
            } else {
                engine.store().kb_soft_delete(id).await.map_err(json_err)?
            };
            json!({"success": ok, "document_id": id, "purged": purge})
        }
        "state_get" => {
            let namespace = state_namespace(args)?;
            let key = state_key(args)?;
            let id = state_document_id(seat_id, namespace, key);
            match engine.store().kb_get(&id).await.map_err(json_err)? {
                Some(doc) if state_document_matches(&doc, seat_id, namespace, key) => json!({
                    "found": true,
                    "namespace": namespace,
                    "key": key,
                    "content": doc.content,
                    "content_type": doc.metadata.extra.get("external_state_content_type")
                        .and_then(Value::as_str)
                        .unwrap_or("text/plain; charset=utf-8"),
                    "etag": state_etag(&doc.content),
                    "version": doc.version,
                    "updated_at": doc.updated_at.to_rfc3339(),
                }),
                _ => json!({"found": false, "namespace": namespace, "key": key}),
            }
        }
        "state_put" => {
            let namespace = state_namespace(args)?;
            let key = state_key(args)?;
            let content = args.get("content").and_then(Value::as_str).unwrap_or("");
            if content.chars().count() > STATE_MAX_CONTENT_CHARS {
                return Err(json!({
                    "code": -32602,
                    "message": format!("content exceeds {STATE_MAX_CONTENT_CHARS} characters")
                }));
            }
            let content_type = args
                .get("content_type")
                .and_then(Value::as_str)
                .unwrap_or("text/plain; charset=utf-8");
            let expected = args.get("expected_etag").and_then(Value::as_str);
            let id = state_document_id(seat_id, namespace, key);
            let existing = engine.store().kb_get(&id).await.map_err(json_err)?;
            if let Some(ref doc) = existing {
                if !state_document_matches(doc, seat_id, namespace, key) {
                    return Err(
                        json!({"code": -32009, "message": "external-state identity collision"}),
                    );
                }
            }
            let actual = existing.as_ref().map(|doc| state_etag(&doc.content));
            if let Some(expected) = expected {
                let matches = if expected.is_empty() {
                    actual.is_none()
                } else {
                    actual.as_deref() == Some(expected)
                };
                if !matches {
                    return Err(json!({
                        "code": -32009,
                        "message": "external-state etag conflict",
                        "expected_etag": expected,
                        "actual_etag": actual,
                    }));
                }
            }

            let mut metadata = DocMeta::default();
            metadata
                .extra
                .insert("external_state_namespace".into(), json!(namespace));
            metadata
                .extra
                .insert("external_state_key".into(), json!(key));
            metadata
                .extra
                .insert("external_state_content_type".into(), json!(content_type));
            let seat_hash = slc_core::content_hash(seat_id);
            let mut doc = Document::with_folder(
                &id,
                if namespace.contains("skill") {
                    DocumentCategory::Skill
                } else {
                    DocumentCategory::Custom
                },
                Some(format!("external-state/{}/{}", &seat_hash[..16], namespace)),
                content,
                metadata,
                vec!["external-state".into(), state_namespace_tag(namespace)],
                Some(seat_id.into()),
            );
            if let Some(previous) = existing {
                doc.created_at = previous.created_at;
                doc.version = previous.version + 1;
            }
            engine.store().kb_replace(&doc).await.map_err(json_err)?;
            json!({
                "success": true,
                "created": actual.is_none(),
                "namespace": namespace,
                "key": key,
                "etag": state_etag(content),
                "version": doc.version,
            })
        }
        "state_list" => {
            let namespace = state_namespace(args)?;
            let prefix = args.get("prefix").and_then(Value::as_str).unwrap_or("");
            if prefix.chars().count() > 512 || prefix.contains('\0') {
                return Err(
                    json!({"code": -32602, "message": "prefix exceeds 512 characters or contains NUL"}),
                );
            }
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .unwrap_or(1000)
                .clamp(1, 1000) as usize;
            let docs = engine
                .store()
                .kb_find(
                    &DocFilter {
                        seat_id: Some(seat_id.into()),
                        tags_all: vec!["external-state".into(), state_namespace_tag(namespace)],
                        ..Default::default()
                    },
                    &DocSort::by_updated(SortDir::Desc),
                    1000,
                )
                .await
                .map_err(json_err)?;
            let objects = docs
                .iter()
                .filter_map(|doc| {
                    let key = doc
                        .metadata
                        .extra
                        .get("external_state_key")
                        .and_then(Value::as_str)?;
                    if !key.starts_with(prefix) {
                        return None;
                    }
                    Some(json!({
                        "key": key,
                        "content_type": doc.metadata.extra.get("external_state_content_type")
                            .and_then(Value::as_str)
                            .unwrap_or("text/plain; charset=utf-8"),
                        "etag": state_etag(&doc.content),
                        "version": doc.version,
                        "size_chars": doc.content.chars().count(),
                        "updated_at": doc.updated_at.to_rfc3339(),
                    }))
                })
                .take(limit)
                .collect::<Vec<_>>();
            json!({
                "success": true,
                "namespace": namespace,
                "prefix": prefix,
                "count": objects.len(),
                "objects": objects,
            })
        }
        "state_delete" => {
            let namespace = state_namespace(args)?;
            let key = state_key(args)?;
            let id = state_document_id(seat_id, namespace, key);
            let existing = engine.store().kb_get(&id).await.map_err(json_err)?;
            if let Some(doc) = existing {
                if !state_document_matches(&doc, seat_id, namespace, key) {
                    return Err(
                        json!({"code": -32009, "message": "external-state identity collision"}),
                    );
                }
                if let Some(expected) = args.get("expected_etag").and_then(Value::as_str) {
                    let actual = state_etag(&doc.content);
                    if expected != actual {
                        return Err(json!({
                            "code": -32009,
                            "message": "external-state etag conflict",
                            "expected_etag": expected,
                            "actual_etag": actual,
                        }));
                    }
                }
                let deleted = engine.store().kb_purge(&id).await.map_err(json_err)?;
                let _ = engine.store().delete_embeddings(&id).await;
                json!({
                    "success": true,
                    "deleted": deleted,
                    "namespace": namespace,
                    "key": key,
                })
            } else {
                json!({
                    "success": true,
                    "deleted": false,
                    "namespace": namespace,
                    "key": key,
                })
            }
        }
        "document_stats" => {
            let mut by_cat = serde_json::Map::new();
            for cat in [
                DocumentCategory::Core,
                DocumentCategory::Module,
                DocumentCategory::Task,
                DocumentCategory::Project,
                DocumentCategory::CodeSnippet,
                DocumentCategory::Documentation,
                DocumentCategory::Skill,
                DocumentCategory::Custom,
                DocumentCategory::System,
            ] {
                let n = engine
                    .store()
                    .kb_count(&DocFilter {
                        category: Some(cat),
                        visible_to: Some(seat_id.into()),
                        ..Default::default()
                    })
                    .await
                    .map_err(json_err)?;
                by_cat.insert(cat.as_str().into(), json!(n));
            }
            let total = engine
                .store()
                .kb_count(&DocFilter {
                    visible_to: Some(seat_id.into()),
                    ..Default::default()
                })
                .await
                .map_err(json_err)?;
            let episodic = engine
                .store()
                .episodic_count(&DocFilter::default())
                .await
                .map_err(json_err)?;
            let seats = engine
                .seats
                .list_active(1000)
                .await
                .map_err(json_err)?
                .len();
            json!({
                "total": total,
                "by_category": by_cat,
                "episodic": episodic,
                "seats": seats,
                "tasks": by_cat.get("task").cloned().unwrap_or(json!(0)),
                "projects": by_cat.get("project").cloned().unwrap_or(json!(0)),
            })
        }
        "list_seats" => {
            let limit = args.get("limit").and_then(|v| v.as_u64()).unwrap_or(100) as usize;
            let seats = engine
                .seats
                .list_active(limit)
                .await
                .map_err(json_err)?
                .into_iter()
                .filter(|seat| engine.can_manage_target(seat_id, &seat.seat_id))
                .collect::<Vec<_>>();
            json!({
                "seats": seats.iter().map(|s| json!({
                    "seat_id": s.seat_id,
                    "name": s.name,
                    "status": s.status.as_str(),
                    "created_at": s.created_at.to_rfc3339(),
                    "last_accessed": s.last_accessed.to_rfc3339(),
                    "usage_stats": s.usage_stats,
                    "active_document_id": s.active_document_id,
                })).collect::<Vec<_>>(),
                "count": seats.len(),
            })
        }
        "notification_list" => {
            let status = args.get("status").and_then(|v| v.as_str());
            let notes = engine
                .list_notifications(seat_id, status)
                .await
                .map_err(json_err)?;
            json!({
                "notifications": notes.iter().map(|n| json!({
                    "notification_id": n.notification_id,
                    "source": n.source,
                    "title": n.title,
                    "body": n.body,
                    "status": n.status,
                    "created_at": n.created_at.to_rfc3339(),
                })).collect::<Vec<_>>(),
            })
        }
        _ => return Err(json!({"code": -32601, "message": format!("unknown tool: {name}")})),
    };
    let _ = engine.seats.record_tool_use(seat_id, name, 0).await;
    // Every executable envelope, including report/message retries, must belong
    // to the current operator generation. Do not turn a valid report into an error.
    for (delivery_key, wake_key) in [
        ("delivery", "wake_recommended"),
        ("next_delivery", "next_wake_recommended"),
    ] {
        if let Some(task_id) = text
            .get(delivery_key)
            .and_then(|delivery| delivery.get("correlation_id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            && !engine.workflow_task_generation_current(&task_id).await
        {
            text[delivery_key] = Value::Null;
            text[wake_key] = json!(false);
        }
    }
    let mut text = text.to_string();
    // Inject pending notifications into the tool response (UX channel).
    // Machine-oriented external-state operations must remain parseable JSON.
    // Human notification prose is useful on interactive knowledge tools, but
    // appending it would corrupt the generic state backend contract for every
    // MCP client, not just Hermes.
    let tool_text = text.clone();
    // `get_page` is deliberately excluded from re-pagination, but its own
    // `_pagination` envelope still has to drive the next call. Capture that
    // metadata before optional notification prose makes the text non-JSON.
    let mut response_pagination = serde_json::from_str::<Value>(&tool_text)
        .ok()
        .and_then(|value| value.get("_pagination").cloned());
    if name != "pop_notifications" && !name.starts_with("state_") {
        if let Ok(notes) = engine.pop_notifications(seat_id, 3).await {
            if !notes.is_empty() {
                let mut block = String::from("\n\n📬 Notifications:");
                for n in notes {
                    block.push_str(&format!("\n- [{}] {}", n.source, n.body));
                }
                text.push_str(&block);
            }
        }
    }
    let mut result = json!({"content": [{"type": "text", "text": text}], "isError": false});
    // structuredContent: some clients require it when the tool has an
    // outputSchema. Our tools have no schemas, so for LARGE responses we
    // omit the duplicate — it doubled the output (text + structuredContent)
    // and pushed it past the harness resultBudget (truncation
    // strategy=truncate).
    if tool_text.chars().count() <= 2000 {
        if let Ok(parsed) = serde_json::from_str::<Value>(&tool_text) {
            result["structuredContent"] = parsed;
        } else {
            result["structuredContent"] = json!({"text": tool_text});
        }
    }
    // Pagination envelope: cache oversized list responses and tag them.
    // Paginate the inner JSON value rather than the MCP ContentBlock array;
    // otherwise `content` itself looks like the list and no useful split is
    // possible. This is an application-level SLC tool contract layered on
    // ordinary MCP TextContent, so it remains consumable by any MCP client.
    // The generic external-state backend is consumed by machine clients that
    // parse TextContent as JSON when structuredContent is omitted.  Neither a
    // pagination instruction nor the large-response warning may be appended
    // to state_* results: either suffix would corrupt that JSON contract.
    let pagination_candidate = !name.starts_with("state_")
        && !matches!(
            name,
            "get_page" | "delete_response" | "set_page_limit" | "get_page_settings"
        );
    let effective_page_token_limit = match pagination.page_token_limit {
        Some(limit) => limit,
        None => engine.page_token_limit().await.map_err(json_err)?,
    };
    if pagination.enabled && pagination_candidate {
        let pagination_threshold =
            effective_page_token_limit.saturating_mul(slc_core::pagination::CHARS_PER_TOKEN);
        if tool_text.chars().count() > pagination_threshold {
            if let Ok(parsed) = serde_json::from_str::<Value>(&tool_text) {
                let response_id = uid("resp");
                let paginated = engine
                    .paginate_with_limit(seat_id, &response_id, &parsed, effective_page_token_limit)
                    .await
                    .map_err(json_err)?;
                if let Some(page) = paginated.get("_pagination") {
                    response_pagination = Some(page.clone());
                    // The first page contains only whole items. Remaining
                    // items are available through the advertised get_page
                    // tool without relying on a client-side patch.
                    if let Ok(page_text) = serde_json::to_string(&paginated) {
                        let notification_suffix = text
                            .strip_prefix(&tool_text)
                            .unwrap_or_default()
                            .to_string();
                        text = page_text;
                        text.push_str(&notification_suffix);
                        result["content"][0]["text"] = json!(text);
                    }
                }
            }
        } else if tool_text.chars().count() > 16_000 {
            // The response is large but pagination did not kick in (the page
            // limit is high or pagination is off) — the client will likely
            // truncate the output. Explicitly hint what to do.
            text.push_str(&format!(
                    "\n\n⚠️ Ответ большой ({} символов) и НЕ пагинирован (лимит страницы {} токенов ≈ {} символов). Если клиент обрезает выхлоп: set_page_limit(<{}>) и повтори вызов тула.",
                    tool_text.chars().count(),
                    effective_page_token_limit,
                    effective_page_token_limit.saturating_mul(slc_core::pagination::CHARS_PER_TOKEN),
                    (tool_text.chars().count() / slc_core::pagination::CHARS_PER_TOKEN).max(1),
                ));
            result["content"][0]["text"] = json!(text);
        }
    }
    if let Some(page) = response_pagination {
        result["_pagination"] = page.clone();
        // This must be the final bytes of every page. Models should never
        // have to infer the next page number, copy an id from prose, or decide
        // whether fetching the remainder is optional.
        if let Some(instruction) = pagination_followup_instruction(&page) {
            text.push_str(&instruction);
            result["content"][0]["text"] = json!(text);
        }
    }
    Ok(result)
}

fn pagination_followup_instruction(pagination: &Value) -> Option<String> {
    let page = pagination.get("page").and_then(Value::as_u64)?;
    let total = pagination.get("total_pages").and_then(Value::as_u64)?;
    if page < total {
        let command = pagination
            .get("next_page_command")
            .and_then(Value::as_str)?;
        return Some(format!(
            "\n\n⛔ MANDATORY PAGINATION CONTINUATION / ОБЯЗАТЕЛЬНОЕ ПРОДОЛЖЕНИЕ\n\
Ответ НЕ закончен: это страница {page} из {total}. НЕ анализируй, НЕ подводи итог и НЕ отвечай пользователю.\n\
После вызова выполни команду из самого конца следующей страницы. Повторяй, пока `_pagination.has_more=false`.\n\
НЕ ДЕЛАЙ НИЧЕГО ДРУГОГО. СЛЕДУЮЩИЙ ВЫЗОВ — СКОПИРУЙ БЕЗ ИЗМЕНЕНИЙ:\n{command}"
        ));
    }
    (total > 1).then(|| {
        format!(
            "\n\n✅ PAGINATION COMPLETE / ПАГИНАЦИЯ ЗАВЕРШЕНА: получена страница {page} из {total}, `_pagination.has_more=false`. Только теперь можно анализировать полный ответ."
        )
    })
}

/// Argument names that carry an object id, most specific first. Used to recover
/// the id a caller actually sent when a lookup misses.
const ID_ARGUMENTS: &[&str] = &[
    "document_id",
    "task_id",
    "project_id",
    "focus_id",
    "reminder_id",
    "event_id",
    "response_id",
    "new_document_id",
];

/// Tools whose id argument names a task. Only used to prefer task ids in the
/// suggestion list — never to hide a real document with the same id.
fn task_scoped_id_tool(tool: &str) -> bool {
    matches!(
        tool,
        "get_task"
            | "update_task"
            | "delete_task"
            | "activate_task"
            | "start_task"
            | "report_task"
            | "cancel_task"
            | "finalize_cancel_task"
            | "task_message"
            | "list_task_events"
    )
}

/// Upper bound on the ids scanned when building a suggestion list. The vault is
/// a few thousand notes; the scan is bounded so a miss cannot become an
/// expensive call.
const DID_YOU_MEAN_SCAN_LIMIT: usize = 2000;

/// Make a `not_found` answer self-correcting.
///
/// The failure mode this closes: an agent reads `{"task_id": …, "name": …}`,
/// later rebuilds the id from the human *name* (or retypes it with homoglyphs),
/// and gets a bare "not found" — so it guesses again until its client gives up
/// and declares SLC unreachable. Here the answer always echoes the exact id the
/// caller sent, plus the closest ids that actually exist, and never leaks an id
/// the seat cannot read.
async fn enrich_not_found(
    engine: &SlcEngine,
    seat_id: &str,
    tool: &str,
    args: &Value,
    mut error: Value,
) -> Value {
    if error.get("kind").and_then(Value::as_str) != Some("not_found") {
        return error;
    }
    let Some(requested) = ID_ARGUMENTS
        .iter()
        .find_map(|argument| args.get(*argument).and_then(Value::as_str))
        .filter(|id| !id.is_empty())
    else {
        return error;
    };
    // Only ids the seat may already see can become suggestions (public docs or
    // its own); `visible_to` is the same filter list_documents uses.
    let filter = DocFilter {
        visible_to: Some(seat_id.to_string()),
        ..Default::default()
    };
    let docs = match engine
        .store()
        .kb_find(
            &filter,
            &DocSort::by_updated(SortDir::Desc),
            DID_YOU_MEAN_SCAN_LIMIT,
        )
        .await
    {
        Ok(docs) => docs,
        // A suggestion list is a courtesy: a failed scan must not replace the
        // original, accurate error.
        Err(scan_error) => {
            tracing::debug!("did-you-mean scan failed: {scan_error}");
            return error;
        }
    };
    let mut ids: Vec<String> = docs.iter().map(|doc| doc.document_id.clone()).collect();
    if task_scoped_id_tool(tool) {
        let tasks: Vec<String> = docs
            .iter()
            .filter(|doc| doc.category == DocumentCategory::Task)
            .map(|doc| doc.document_id.clone())
            .collect();
        if !tasks.is_empty() {
            ids = tasks;
        }
    }
    let suggestions =
        slc_core::idmatch::did_you_mean(requested, &ids, slc_core::idmatch::DID_YOU_MEAN_LIMIT);

    // (b) The id the caller sent is always echoed back verbatim, even when no
    // suggestion exists, so a truncated or homoglyph id is visible as such.
    let mut message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if !message.contains(requested) {
        message = format!("{message} (переданный id: {requested})");
    }
    if !suggestions.is_empty() {
        // (b) The stored id is returned exactly as it is persisted — never a
        // re-derived or re-truncated form.
        message.push_str(&format!(
            "\nВозможно, вы имели в виду существующий id: {}",
            suggestions.join(", ")
        ));
    }
    error["requested_id"] = json!(requested);
    error["did_you_mean"] = json!(suggestions);
    error["message"] = json!(message);
    error
}

fn json_err(e: slc_core::SlcError) -> Value {
    use slc_core::SlcError;
    let (code, kind) = match &e {
        SlcError::NotFound(_) => (-32004, "not_found"),
        SlcError::PermissionDenied(_) => (-32003, "permission_denied"),
        SlcError::InvalidInput(_) => (-32002, "invalid_input"),
        SlcError::Limit(_) => (-32005, "limit_reached"),
        SlcError::Storage(_) => (-32000, "storage"),
        SlcError::Config(_) => (-32000, "config"),
        SlcError::Llm(_) => (-32000, "llm"),
        SlcError::Parse(_) => (-32000, "parse"),
        SlcError::Json(_) | SlcError::Io(_) => (-32000, "storage"),
    };
    json!({"code": code, "kind": kind, "message": e.to_string()})
}

/// Build the `CallToolResult` for an application error: the text content the
/// model can act on plus `isError: true`. Messages are actionable and Russian
/// for the ACL/workflow classes the fix targets; everything else keeps the
/// engine's original message under a neutral prefix.
fn tool_error_result(tool: &str, error: &Value) -> Value {
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("tool error");
    let kind = error.get("kind").and_then(Value::as_str).unwrap_or("");
    let text = ru_error_text(tool, kind, message);
    json!({
        "content": [{"type": "text", "text": text}],
        "isError": true,
    })
}

/// Russian, actionable error text for application failures. Keeps the
/// original engine message (technical detail) and adds what the caller can do
/// next — never a bare "not found" hiding an ACL problem.
fn ru_error_text(tool: &str, kind: &str, message: &str) -> String {
    match kind {
        "permission_denied" => format!(
            "Доступ запрещён ({tool}): {message}\n\
             Действие: чужие задачи/документы может менять только их владелец или менеджер — \
             сид с ролью operator и явной целью в SLC_SEAT_MANAGE_ACL (у менеджера роя полный \
             доступ к задачам/документам управляемых сидов). Уточнения по чужой workflow-задаче \
             передавайте через task_message (recipient = assignee или issuer); незапущенную \
             задачу можно отменить через cancel_task."
        ),
        "not_found" => format!(
            "Не найдено ({tool}): {message}\n\
             Действие: проверьте идентификатор — для задач get_task/list_tasks, для документов \
             get_document/list_documents. Если объект существует под другим id, передавайте \
             фактический id.\n\
             Правило id: id — это непрозрачный ключ. Копируйте его БАЙТ-В-БАЙТ из ответа \
             list/get и не восстанавливайте из человеческого имени: слаг мог быть усечён, \
             а имя — транслитерировано или переписано похожими буквами, поэтому \
             реконструкция по имени попадает в другой id."
        ),
        "invalid_input" if message.contains("metadata.artifact_revision") => format!(
            "{message}\n\
             Действие: повторите report_task с точной неизменяемой ревизией проверяемого \
             артефакта в metadata.artifact_revision (например commit или sha256), сохранив \
             исходные task_id, status, summary и idempotency_key."
        ),
        "invalid_input" if message.contains("metadata must be a JSON object") => format!(
            "{message}\n\
             Действие: передайте metadata как JSON-объект; если метаданных нет, удалите поле \
             metadata из вызова или передайте пустой объект {{}}."
        ),
        "invalid_input" if message.contains("workflow") || message.contains("append-only") => {
            format!(
                "{message}\n\
                 Действие: workflow-задачи изменяются только событиями. Менеджер управляемого \
                 сида может обновить имя/содержимое/auto_load/metadata через update_task — \
                 правка фиксируется аудит-событием в workflow-хранилище (не теряется). Статус \
                 workflow-задачи переводится только start_task/report_task/cancel_task; \
                 уточнения — task_message."
            )
        }
        "limit_reached" => format!("Превышен лимит ({tool}): {message}"),
        _ => format!("Ошибка {tool}: {message}"),
    }
}

fn parse_mind(s: &str) -> Option<slc_core::MindType> {
    slc_core::MindType::parse(s).ok()
}

/// Read a `["a","b"]` argument as `Vec<String>`.
fn str_array(args: &Value, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// A short unique id (no slc_core dependency for the server).
fn uid(prefix: &str) -> String {
    let u = uuid::Uuid::new_v4().simple().to_string();
    format!("{prefix}_{}", &u[..12])
}

/// SSE fan-out filter: forward `evt` only to the subscriber of `seat`.
/// Deny-by-default — an event WITHOUT a `seat_id` goes to nobody: it carries
/// no routing context, and broadcasting it to every subscriber would leak
/// (e.g. a sampling prompt with document contents).
fn seat_matches_event(evt: &serde_json::Value, seat: &str) -> bool {
    evt.get("seat_id")
        .and_then(|v| v.as_str())
        .map(|s| s == seat)
        .unwrap_or(false)
}

/// Convert an internally routed event into the SSE shape consumed by MCP
/// clients. Sampling must leave the server as a raw JSON-RPC request; wrapping
/// it in `{type, seat_id, message}` makes standard SDKs treat it as an unknown
/// notification and the reasoning call times out.
fn sse_delivery(evt: &Value) -> Option<(&'static str, Value)> {
    match evt.get("type").and_then(Value::as_str) {
        Some("rpc_response") => evt
            .get("response")
            .cloned()
            .map(|payload| ("message", payload)),
        Some("sampling_request") => evt
            .get("message")
            .cloned()
            .map(|payload| ("message", payload)),
        _ => Some(("notification", evt.clone())),
    }
}

fn ping_result() -> Value {
    json!({})
}

#[cfg(test)]
mod seat_filter_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn assign_task_advertises_structured_portfolio_metadata() {
        let assign = tools()
            .into_iter()
            .find(|tool| tool["name"] == "assign_task")
            .expect("assign_task tool");
        let metadata = &assign["inputSchema"]["properties"]["metadata"];

        assert_eq!(metadata["type"], "object");
        assert_eq!(metadata["additionalProperties"], true);
        for field in ["pipeline", "slug", "stage", "artifact_root", "attempt"] {
            assert!(metadata["properties"].get(field).is_some(), "{field}");
        }
        assert!(
            metadata["description"]
                .as_str()
                .unwrap()
                .contains("never send an empty object")
        );
    }

    #[tokio::test]
    async fn manager_portfolio_assignment_builds_canonical_metadata_from_required_fields() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let portfolio = tools()
            .into_iter()
            .find(|tool| tool["name"] == "assign_portfolio_task")
            .expect("assign_portfolio_task tool");
        let required = portfolio["inputSchema"]["required"]
            .as_array()
            .expect("required fields");
        for field in [
            "assignee",
            "name",
            "slug",
            "stage",
            "artifact_root",
            "attempt",
            "idempotency_key",
        ] {
            assert!(required.iter().any(|value| value == field), "{field}");
        }
        assert!(
            tools()
                .into_iter()
                .any(|tool| tool["name"] == "portfolio_index")
        );

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("manager".into(), "seat-manager".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("manager".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, mut event_rx) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };
        let assigned = call_tool(
            &engine,
            "seat-manager",
            "assign_portfolio_task",
            &json!({
                "assignee":"worker",
                "name":"bounded build",
                "slug":"exact-slug",
                "stage":"BUILD",
                "artifact_root":"/work/shared/leads-mass-redesign/exact-slug/layout",
                "attempt":2,
                "artifact_revision":"rev-2",
                "idempotency_key":"portfolio-assign-1"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let assigned: Value =
            serde_json::from_str(assigned["content"][0]["text"].as_str().unwrap()).unwrap();

        assert_eq!(assigned["task"]["project_id"], "leads_mass_redesign");
        assert_eq!(
            assigned["task"]["metadata"]["pipeline"],
            "leads_mass_redesign"
        );
        assert_eq!(assigned["task"]["metadata"]["slug"], "exact-slug");
        assert_eq!(assigned["task"]["metadata"]["stage"], "BUILD");
        assert_eq!(assigned["task"]["metadata"]["attempt"], 2);
        assert_eq!(assigned["task"]["metadata"]["artifact_revision"], "rev-2");
        assert_eq!(assigned["invocation_outcome"], "created");
        assert_eq!(assigned["replayed"], false);
        assert_eq!(assigned["portfolio_identity_conflict"], false);
        assert_eq!(assigned["wake_recommended"], true);
        assert!(assigned["delivery"].is_object());
        let first_notification = event_rx.try_recv().unwrap();
        assert_eq!(first_notification["type"], "task_assigned");

        let replay = call_tool(
            &engine,
            "seat-manager",
            "assign_portfolio_task",
            &json!({
                "assignee":"worker",
                "name":"bounded build",
                "slug":"exact-slug",
                "stage":"BUILD",
                "artifact_root":"/work/shared/leads-mass-redesign/exact-slug/layout",
                "attempt":2,
                "artifact_revision":"rev-2",
                "idempotency_key":"portfolio-assign-1"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let replay: Value =
            serde_json::from_str(replay["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(replay["invocation_outcome"], "replayed");
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["portfolio_identity_conflict"], false);
        assert_eq!(replay["wake_recommended"], false);
        assert!(replay["delivery"].is_null());
        assert!(replay["queue"].is_null());
        assert!(event_rx.try_recv().is_err());

        let conflict = call_tool(
            &engine,
            "seat-manager",
            "assign_portfolio_task",
            &json!({
                "assignee":"worker",
                "name":"renamed duplicate",
                "slug":"exact-slug",
                "stage":"BUILD",
                "artifact_root":"/work/shared/leads-mass-redesign/exact-slug/layout",
                "attempt":2,
                "artifact_revision":"rev-2",
                "idempotency_key":"portfolio-assign-conflict"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let conflict: Value =
            serde_json::from_str(conflict["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            conflict["invocation_outcome"],
            "portfolio_identity_conflict"
        );
        assert_eq!(conflict["replayed"], false);
        assert_eq!(conflict["portfolio_identity_conflict"], true);
        assert_eq!(conflict["existing_task_id"], assigned["task"]["task_id"]);
        assert_eq!(conflict["next_attempt"], 3);
        assert_eq!(conflict["wake_recommended"], false);
        assert!(conflict["delivery"].is_null());
        assert!(conflict["queue"].is_null());
        assert!(event_rx.try_recv().is_err());
    }

    #[test]
    fn report_task_advertises_portfolio_artifact_revision_boundary() {
        let report = tools()
            .into_iter()
            .find(|tool| tool["name"] == "report_task")
            .expect("report_task tool");
        let description = report["description"].as_str().unwrap();
        let metadata_description = report["inputSchema"]["properties"]["metadata"]["description"]
            .as_str()
            .unwrap();

        for expected in [
            "BUILD completed",
            "TEST completed/failed",
            "DEPLOY failed",
            "metadata.artifact_revision",
        ] {
            assert!(description.contains(expected), "{description}");
        }
        assert!(
            metadata_description.contains("metadata.artifact_revision"),
            "{metadata_description}"
        );
        assert!(
            metadata_description.contains("omit it"),
            "{metadata_description}"
        );
        assert!(
            metadata_description.contains("Explicit null, scalar, or array values are invalid"),
            "{metadata_description}"
        );
    }

    #[tokio::test]
    async fn report_task_returns_typed_application_error_before_portfolio_event_append() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("manager".into(), "seat-manager".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("manager".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };
        let assigned = call_tool(
            &engine,
            "seat-manager",
            "assign_portfolio_task",
            &json!({
                "assignee":"worker",
                "name":"portfolio build",
                "slug":"report-boundary",
                "stage":"BUILD",
                "artifact_root":"/work/shared/leads-mass-redesign/report-boundary/layout",
                "attempt":1,
                "idempotency_key":"report-boundary-assign"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let assigned: Value =
            serde_json::from_str(assigned["content"][0]["text"].as_str().unwrap()).unwrap();
        let task_id = assigned["task"]["task_id"].as_str().unwrap();
        call_tool(
            &engine,
            "seat-worker",
            "start_task",
            &json!({"task_id":task_id,"idempotency_key":"report-boundary-start"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        let before = engine
            .workflow_task_events("seat-worker", task_id, 20)
            .await
            .unwrap()
            .len();

        let error = call_tool(
            &engine,
            "seat-worker",
            "report_task",
            &json!({
                "task_id":task_id,
                "status":"completed",
                "summary":"Build complete",
                "metadata":{},
                "idempotency_key":"report-boundary-terminal"
            }),
            &events,
            policy,
        )
        .await
        .unwrap_err();
        assert_eq!(error["kind"], "invalid_input", "{error}");

        let result = tool_error_result("report_task", &error);
        assert_eq!(result["isError"], true, "{result}");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("invalid input"), "{text}");
        assert!(text.contains("metadata.artifact_revision"), "{text}");
        assert!(text.contains("BUILD COMPLETED"), "{text}");
        assert!(text.contains("Действие:"), "{text}");
        assert!(text.contains("commit или sha256"), "{text}");
        assert_eq!(
            engine
                .workflow_task_events("seat-worker", task_id, 20)
                .await
                .unwrap()
                .len(),
            before
        );
    }

    #[tokio::test]
    async fn report_task_omitted_metadata_is_empty_object_but_explicit_non_object_is_error() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("issuer".into(), "seat-issuer".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("issuer".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };
        let assign_and_start = async |suffix: &str| {
            let assigned = call_tool(
                &engine,
                "seat-issuer",
                "assign_task",
                &json!({
                    "assignee":"worker",
                    "name":format!("metadata shape {suffix}"),
                    "idempotency_key":format!("metadata-shape-assign-{suffix}")
                }),
                &events,
                policy,
            )
            .await
            .unwrap();
            let assigned: Value =
                serde_json::from_str(assigned["content"][0]["text"].as_str().unwrap()).unwrap();
            let task_id = assigned["task"]["task_id"].as_str().unwrap().to_string();
            call_tool(
                &engine,
                "seat-worker",
                "start_task",
                &json!({
                    "task_id":task_id,
                    "idempotency_key":format!("metadata-shape-start-{suffix}")
                }),
                &events,
                policy,
            )
            .await
            .unwrap();
            task_id
        };

        let omitted_task = assign_and_start("omitted").await;
        let omitted = call_tool(
            &engine,
            "seat-worker",
            "report_task",
            &json!({
                "task_id":omitted_task,
                "status":"completed",
                "summary":"No metadata needed",
                "idempotency_key":"metadata-shape-report-omitted"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let omitted: Value =
            serde_json::from_str(omitted["content"][0]["text"].as_str().unwrap()).unwrap();
        assert!(omitted["event"]["metadata"].as_object().unwrap().is_empty());

        let invalid_task = assign_and_start("invalid").await;
        for (suffix, metadata) in [
            ("null", Value::Null),
            ("scalar", json!("value")),
            ("array", json!(["value"])),
        ] {
            let error = call_tool(
                &engine,
                "seat-worker",
                "report_task",
                &json!({
                    "task_id":invalid_task,
                    "status":"in_progress",
                    "summary":format!("Invalid metadata shape {suffix}"),
                    "metadata":metadata,
                    "idempotency_key":format!("metadata-shape-report-{suffix}")
                }),
                &events,
                policy,
            )
            .await
            .unwrap_err();
            assert_eq!(error["kind"], "invalid_input", "{error}");
            let result = tool_error_result("report_task", &error);
            assert_eq!(result["isError"], true, "{result}");
            let text = result["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("metadata must be a JSON object"), "{text}");
            assert!(text.contains("удалите поле metadata"), "{text}");
            assert!(text.contains("пустой объект {}"), "{text}");
        }
    }

    #[tokio::test]
    async fn task_message_replay_has_marker_without_wake_or_sse() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("issuer".into(), "seat-issuer".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("issuer".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, mut event_rx) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };
        let assigned = call_tool(
            &engine,
            "seat-issuer",
            "assign_task",
            &json!({
                "assignee":"worker",
                "name":"Message replay",
                "idempotency_key":"assign-message-replay"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let assigned: Value =
            serde_json::from_str(assigned["content"][0]["text"].as_str().unwrap()).unwrap();
        let task_id = assigned["task"]["task_id"].as_str().unwrap();
        let _ = event_rx.try_recv().unwrap();
        // Simulate the portable-backend crash window: assignment/task/index are
        // durable, but reconciliation has not persisted the ready reservation.
        let mut stale_assignment = engine.store().kb_get(task_id).await.unwrap().unwrap();
        stale_assignment
            .metadata
            .extra
            .insert("queue_state".into(), json!("queued"));
        stale_assignment
            .metadata
            .extra
            .remove("queue_ready_event_id");
        engine.store().kb_replace(&stale_assignment).await.unwrap();
        let assignment_replay = call_tool(
            &engine,
            "seat-issuer",
            "assign_task",
            &json!({
                "assignee":"worker",
                "name":"Message replay",
                "idempotency_key":"assign-message-replay"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let assignment_replay: Value =
            serde_json::from_str(assignment_replay["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(assignment_replay["invocation_outcome"], "replayed");
        assert_eq!(assignment_replay["replayed"], true);
        assert_eq!(assignment_replay["fresh_transition"], true);
        assert_eq!(assignment_replay["delivery_needed"], true);
        assert_eq!(assignment_replay["wake_recommended"], true);
        assert!(assignment_replay["delivery"].is_object());
        assert!(assignment_replay["queue"].is_object());
        assert_eq!(event_rx.try_recv().unwrap()["type"], "task_assigned");
        let pure_replay = call_tool(
            &engine,
            "seat-issuer",
            "assign_task",
            &json!({
                "assignee":"worker",
                "name":"Message replay",
                "idempotency_key":"assign-message-replay"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let pure_replay: Value =
            serde_json::from_str(pure_replay["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(pure_replay["fresh_transition"], false);
        assert_eq!(pure_replay["delivery_needed"], false);
        assert_eq!(pure_replay["wake_recommended"], false);
        assert!(pure_replay["delivery"].is_null());
        assert!(pure_replay["queue"].is_null());
        assert!(event_rx.try_recv().is_err());

        let args = json!({
            "task_id":task_id,
            "recipient":"worker",
            "message":"Read the durable detail",
            "idempotency_key":"message-replay"
        });
        let first = call_tool(
            &engine,
            "seat-issuer",
            "task_message",
            &args,
            &events,
            policy,
        )
        .await
        .unwrap();
        let first: Value =
            serde_json::from_str(first["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(first["replayed"], false);
        assert_eq!(first["wake_recommended"], true);
        assert!(first["delivery"].is_object());
        assert_eq!(event_rx.try_recv().unwrap()["type"], "task_message");

        let replay = call_tool(
            &engine,
            "seat-issuer",
            "task_message",
            &args,
            &events,
            policy,
        )
        .await
        .unwrap();
        let replay: Value =
            serde_json::from_str(replay["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(replay["event"]["event_id"], first["event"]["event_id"]);
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["wake_recommended"], false);
        assert!(replay["delivery"].is_null());
        assert!(event_rx.try_recv().is_err());
    }

    #[test]
    fn seat_filter_is_deny_by_default() {
        // Same seat → delivered.
        assert!(seat_matches_event(
            &json!({"type": "x", "seat_id": "cursor-1"}),
            "cursor-1"
        ));
        // Other seat → withheld.
        assert!(!seat_matches_event(
            &json!({"type": "x", "seat_id": "cursor-1"}),
            "cursor-2"
        ));
        // NO seat_id at all → withheld (regression: it used to be broadcast
        // to every subscriber — sampling prompts leaked across seats).
        assert!(!seat_matches_event(
            &json!({"type": "sampling_request"}),
            "cursor-1"
        ));
        // Malformed seat → withheld.
        assert!(!seat_matches_event(
            &json!({"type": "x", "seat_id": 42}),
            "cursor-1"
        ));
    }

    #[test]
    fn sampling_is_delivered_as_raw_jsonrpc_message() {
        let request = json!({
            "jsonrpc": "2.0",
            "id": "smp-1",
            "method": "sampling/createMessage",
            "params": {"messages": [], "maxTokens": 2000}
        });
        let routed = json!({
            "type": "sampling_request",
            "seat_id": "junior-1",
            "message": request,
        });
        let (event_name, payload) = sse_delivery(&routed).unwrap();
        assert_eq!(event_name, "message");
        assert_eq!(payload, request);
        assert!(payload.get("seat_id").is_none());
    }

    #[test]
    fn sampling_response_accepts_current_and_legacy_content_shapes() {
        let current = json!({
            "jsonrpc": "2.0",
            "id": "smp-1",
            "result": {
                "role": "assistant",
                "content": {"type": "text", "text": "project-a"},
                "model": "test"
            }
        });
        assert_eq!(
            sampling_response_text(&current).as_deref(),
            Some("project-a")
        );

        let legacy = json!({
            "jsonrpc": "2.0",
            "id": "smp-2",
            "result": {"content": [{"type": "text", "text": "project-b"}]}
        });
        assert_eq!(
            sampling_response_text(&legacy).as_deref(),
            Some("project-b")
        );
    }

    #[test]
    fn ping_result_is_an_mcp_response_object() {
        assert_eq!(ping_result(), json!({}));
        assert!(ping_result().is_object());
    }

    #[test]
    fn only_initialize_requests_create_streamable_http_sessions() {
        assert!(is_initialize_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        })));
        assert!(!is_initialize_request(&json!({
            "jsonrpc": "2.0",
            "method": "initialize",
            "params": {}
        })));
        assert!(!is_initialize_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        })));
    }

    #[test]
    fn pagination_transport_overrides_are_connection_scoped() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("x-slc-pagination", "disabled".parse().unwrap());
        headers.insert("x-slc-page-token-limit", "25000".parse().unwrap());
        headers.insert("x-slc-context-token-limit", "100000".parse().unwrap());
        let policy = pagination_policy_from_request(&headers);
        assert!(!policy.enabled);
        assert_eq!(policy.page_token_limit, Some(25_000));
        assert_eq!(policy.context_token_limit, Some(100_000));

        assert_eq!(
            effective_context_token_limit(Some(300_000), 100_000),
            300_000
        );
        assert_eq!(effective_context_token_limit(None, 100_000), 100_000);

        headers.insert("x-slc-pagination", "enabled".parse().unwrap());
        headers.insert("x-slc-page-token-limit", "350000".parse().unwrap());
        let policy = pagination_policy_from_request(&headers);
        assert!(policy.enabled);
        assert_eq!(policy.page_token_limit, Some(350_000));
    }

    async fn context_test_engine() -> SlcEngine {
        let store = Arc::new(slc_core::storage::sqlite::SqliteStore::in_memory().unwrap());
        let engine = SlcEngine::with(
            store,
            Arc::new(slc_core::MockLlm::new(vec![])),
            slc_core::SlcConfig::default(),
        );
        engine.ensure_seat("reader").await.unwrap();
        engine
    }

    async fn context_test_doc(
        engine: &SlcEngine,
        id: &str,
        content: &str,
        owner: Option<&str>,
        links: &[&str],
    ) -> Document {
        let mut doc = Document::new(
            id,
            DocumentCategory::Custom,
            content,
            DocMeta::default(),
            vec!["test".into()],
            owner.map(str::to_string),
        );
        doc.auto_load = links.iter().map(|s| s.to_string()).collect();
        engine.add_document(&mut doc).await.unwrap();
        doc
    }

    async fn test_context(engine: &SlcEngine, limit: usize, summary: &str, base: bool) -> Value {
        let (events, _) = tokio::sync::broadcast::channel(8);
        build_context(
            engine,
            "reader",
            summary,
            &[],
            &[],
            &[],
            base,
            Some(limit),
            &events,
        )
        .await
        .unwrap()
    }

    fn context_ids(context: &Value) -> Vec<&str> {
        context["docs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["id"].as_str().unwrap())
            .collect()
    }

    #[tokio::test]
    async fn context_auto_load_chains_cycles_duplicates_and_base_overlap() {
        let engine = context_test_engine().await;
        context_test_doc(
            &engine,
            "anchor",
            "active",
            None,
            &["b", "c", "b", "core_slc_manifest"],
        )
        .await;
        context_test_doc(&engine, "b", "second", None, &["d", "anchor"]).await;
        context_test_doc(&engine, "c", "third", Some("reader"), &["d"]).await;
        context_test_doc(&engine, "d", "fourth", None, &["b"]).await;
        context_test_doc(&engine, "core_slc_manifest", "manifest", None, &[]).await;
        engine.document_activate("reader", "anchor").await.unwrap();
        let updated = test_context(&engine, 10000, "", true).await;
        assert_eq!(
            context_ids(&updated),
            ["anchor", "b", "c", "core_slc_manifest", "d"]
        );
        let saved = test_context(&engine, 10000, "checkpoint", true).await;
        assert_eq!(updated["docs"], saved["docs"]);
        assert!(updated["save_info"].is_null());
        assert_eq!(saved["save_info"]["success"], true);
    }

    #[tokio::test]
    async fn context_auto_load_missing_private_and_stale_anchor_do_not_leak() {
        let engine = context_test_engine().await;
        context_test_doc(
            &engine,
            "anchor",
            "active",
            None,
            &["missing", "private", "own"],
        )
        .await;
        context_test_doc(
            &engine,
            "private",
            "SECRET_CONTENT",
            Some("other"),
            &["hidden_child"],
        )
        .await;
        context_test_doc(&engine, "hidden_child", "SECRET_DESCENDANT", None, &[]).await;
        context_test_doc(&engine, "own", "readable", Some("reader"), &[]).await;
        context_test_doc(
            &engine,
            "core_slc_manifest",
            "SECRET_BASE",
            Some("other"),
            &[],
        )
        .await;
        engine.document_activate("reader", "anchor").await.unwrap();
        let context = test_context(&engine, 10000, "", true).await;
        assert_eq!(context_ids(&context), ["anchor", "own"]);
        let text = context.to_string();
        for secret in ["SECRET", "private", "missing", "hidden_child"] {
            assert!(!text.contains(secret));
        }
        // Simulate a pointer whose target became private after activation.
        engine
            .store()
            .set_seat_active_document("reader", Some("private"))
            .await
            .unwrap();
        let stale = test_context(&engine, 10000, "", true).await;
        assert!(context_ids(&stale).is_empty());
        assert!(!stale.to_string().contains("SECRET"));
    }

    #[tokio::test]
    async fn context_auto_load_compresses_large_docs_but_keeps_small_children() {
        let engine = context_test_engine().await;
        let active = context_test_doc(&engine, "anchor", "active", None, &["large"]).await;
        context_test_doc(&engine, "large", &"large".repeat(500), None, &["small"]).await;
        let small = context_test_doc(&engine, "small", "useful", None, &[]).await;
        engine.document_activate("reader", "anchor").await.unwrap();
        // Far under the collected size: the large dependency must be compressed,
        // not omitted — nothing is ever dropped.
        let limit = context_document_tokens(&active) + context_document_tokens(&small) + 1;
        let context = test_context(&engine, limit, "", false).await;
        assert_eq!(context_ids(&context), ["anchor", "large", "small"]);
        let large = &context["docs"][1];
        assert_eq!(large["llm_compressed"], true);
        assert!(large["content"].as_str().unwrap().contains("Сожми следующий текст"));
        assert_eq!(context["docs"][2]["content"], small.content);
        assert_eq!(context["compressed"], true);
        let warning = context["warning"].as_str().unwrap();
        assert!(warning.contains("documents summarized by the LLM: large"), "{warning}");
        assert!(warning.contains("still exceeded"), "{warning}");
    }

    #[tokio::test]
    async fn context_auto_load_bounds_inspected_links_even_duplicates_and_missing() {
        let engine = context_test_engine().await;
        let mut active = context_test_doc(&engine, "anchor", "active", None, &[]).await;
        context_test_doc(&engine, "beyond_limit", "not loaded", None, &[]).await;
        for duplicate in [true, false] {
            active.auto_load = (0..CONTEXT_AUTO_LOAD_LINK_LIMIT)
                .map(|i| {
                    if duplicate {
                        "missing".into()
                    } else {
                        format!("missing_{i}")
                    }
                })
                .collect();
            active.auto_load.push("beyond_limit".into());
            let deps = context_dependencies(&engine, "reader", &active).await;
            assert!(deps.traversal_limited);
            assert!(deps.docs.is_empty());
        }
    }

    /// A seat with every kind of block: the four core documents, an anchor with
    /// one dependency, a focus item, and both profiles. The block bodies are
    /// large enough that a tight budget must actually compress them.
    async fn context_layout_engine() -> (SlcEngine, Document, Document) {
        let engine = context_test_engine().await;
        for (id, body) in [
            ("core_slc_manifest", &"system in general ".repeat(28)),
            ("core_ai_behavior", &"behavior rules ".repeat(40)),
            ("core_methodology", &"methodology ".repeat(50)),
            ("core_slc_best_practice", &"best practices ".repeat(50)),
        ] {
            context_test_doc(&engine, id, body, None, &[]).await;
        }
        let anchor = context_test_doc(&engine, "anchor", "active", None, &["dep"]).await;
        let dep = context_test_doc(&engine, "dep", &"detail ".repeat(30), None, &[]).await;
        engine
            .document_activate("reader", "anchor")
            .await
            .unwrap();
        engine
            .focus_add("reader", "current priority", "", 5, &[], Some("shared"))
            .await
            .unwrap();
        engine
            .upsert_user_profile("reader", &"about the user ".repeat(40))
            .await
            .unwrap();
        engine
            .upsert_seat_profile("reader", &"about the seat ".repeat(45), None)
            .await
            .unwrap();
        (engine, anchor, dep)
    }

    #[tokio::test]
    async fn context_opens_general_then_details_then_general_and_ends_with_the_seat_profile() {
        let (engine, _, _) = context_layout_engine().await;
        let context = test_context(&engine, 1_000_000, "", true).await;
        assert_eq!(
            context_ids(&context),
            [
                "core_slc_manifest",
                "core_ai_behavior",
                "anchor",
                "active_focuses",
                "dep",
                "core_methodology",
                "core_slc_best_practice",
                "user_profile",
                "seat_profile:reader",
            ]
        );
        assert_eq!(context["compressed"], false);
        let without_base = test_context(&engine, 1_000_000, "", false).await;
        assert_eq!(
            context_ids(&without_base),
            ["anchor", "active_focuses", "dep", "user_profile", "seat_profile:reader"]
        );
    }

    #[tokio::test]
    async fn context_overflow_compresses_instead_of_dropping() {
        let (engine, _anchor, _dep) = context_layout_engine().await;
        // Fits the opening documents and the task; the closing documents and
        // the profiles overflow the budget.
        let context = test_context(&engine, 700, "", true).await;

        // Nothing is dropped: the block list equals the uncompressed layout.
        assert_eq!(
            context_ids(&context),
            [
                "core_slc_manifest",
                "core_ai_behavior",
                "anchor",
                "active_focuses",
                "dep",
                "core_methodology",
                "core_slc_best_practice",
                "user_profile",
                "seat_profile:reader",
            ]
        );
        // Least important first: profiles and the closing documents are
        // summarized; the budget fits before the walk reaches the behavior
        // rules, so the manifest, the behavior rules and the active document
        // stay whole.
        assert_eq!(context["docs"][0]["content"].as_str().unwrap().starts_with("system in general"), true);
        assert_eq!(context["docs"][2]["content"], "active");
        assert!(context["docs"][1]["llm_compressed"].is_null());
        let compressed_ids: Vec<&str> = context["docs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|d| d["llm_compressed"] == true)
            .map(|d| d["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            compressed_ids,
            ["core_methodology", "core_slc_best_practice", "user_profile", "seat_profile:reader"]
        );
        assert_eq!(context["compressed"], true);
        let warning = context["warning"].as_str().unwrap();
        assert!(warning.contains("documents summarized by the LLM"), "{warning}");
        assert!(!warning.contains("still exceeded"), "{warning}");
        assert!(context["used_tokens"].as_u64().unwrap() <= 700);
    }

    #[tokio::test]
    async fn context_still_over_budget_goes_out_whole_with_warning() {
        let (engine, _anchor, _dep) = context_layout_engine().await;
        // A one-token budget: compression shrinks the blocks to their key
        // facts, but the total still exceeds the limit — the context goes out
        // whole (every block present) with an explicit warning, nothing dropped.
        let context = test_context(&engine, 1, "", true).await;
        assert_eq!(context_ids(&context).len(), 9);
        assert_eq!(context["compressed"], true);
        let warning = context["warning"].as_str().unwrap();
        assert!(warning.contains("documents summarized by the LLM"), "{warning}");
        assert!(warning.contains("still exceeded"), "{warning}");
    }

    #[tokio::test]
    async fn update_context_recursively_loads_active_document_dependencies() {
        let store: Arc<dyn slc_core::StorageBackend> =
            Arc::new(slc_core::storage::sqlite::SqliteStore::in_memory().unwrap());
        let mut config = slc_core::SlcConfig::default();
        config
            .principal_policy_documents
            .insert("worker".into(), "role_policy".into());
        let engine = SlcEngine::with(store, Arc::new(slc_core::MockLlm::new(vec![])), config);
        let mut global = Document::new(
            "global_policy",
            DocumentCategory::System,
            "GLOBAL_POLICY_MARKER",
            DocMeta::default(),
            vec![],
            Some("manager".into()),
        );
        engine.add_document(&mut global).await.unwrap();
        let mut role = Document::new(
            "role_policy",
            DocumentCategory::System,
            "ROLE_POLICY_MARKER",
            DocMeta::default(),
            vec![],
            Some("manager".into()),
        );
        role.auto_load = vec!["global_policy".into()];
        engine.add_document(&mut role).await.unwrap();
        let mut private = Document::new(
            "private_secret",
            DocumentCategory::Custom,
            "PRIVATE_SECRET_MARKER",
            DocMeta::default(),
            vec![],
            Some("other-seat".into()),
        );
        engine.add_document(&mut private).await.unwrap();
        let mut task = Document::new(
            "active_task",
            DocumentCategory::Task,
            "ACTIVE_TASK_MARKER",
            DocMeta::default(),
            vec![],
            Some("worker".into()),
        );
        task.auto_load = vec!["private_secret".into(), "role_policy".into()];
        engine.add_document(&mut task).await.unwrap();
        engine.ensure_seat("worker").await.unwrap();
        engine
            .document_activate("worker", "active_task")
            .await
            .unwrap();
        let (events, _) = tokio::sync::broadcast::channel(8);
        let context = call_tool(
            &engine,
            "worker",
            "update_context",
            &json!({"include_base_docs": false}),
            &events,
            PaginationPolicy {
                enabled: false,
                page_token_limit: None,
                context_token_limit: Some(100_000),
            },
        )
        .await
        .unwrap()
        .to_string();
        assert!(context.contains("ACTIVE_TASK_MARKER"), "{context}");
        assert!(context.contains("ROLE_POLICY_MARKER"), "{context}");
        assert!(context.contains("GLOBAL_POLICY_MARKER"), "{context}");
        assert!(!context.contains("PRIVATE_SECRET_MARKER"), "{context}");
    }

    #[tokio::test]
    async fn large_external_state_lists_remain_machine_parseable() {
        let store: Arc<dyn slc_core::StorageBackend> =
            Arc::new(slc_core::storage::sqlite::SqliteStore::in_memory().unwrap());
        let engine = SlcEngine::with(
            store,
            Arc::new(slc_core::MockLlm::new(vec![])),
            slc_core::SlcConfig::default(),
        );
        let (events, _) = tokio::sync::broadcast::channel(8);
        let seat = "external-state-client";
        for index in 0..8 {
            let key = format!("skill-{index}-{}", "x".repeat(400));
            call_tool(
                &engine,
                seat,
                "state_put",
                &json!({
                    "namespace": "hermes-skills",
                    "key": key,
                    "content": "content",
                }),
                &events,
                PaginationPolicy {
                    enabled: false,
                    page_token_limit: Some(1),
                    context_token_limit: None,
                },
            )
            .await
            .unwrap();
        }

        let listed = call_tool(
            &engine,
            seat,
            "state_list",
            &json!({"namespace": "hermes-skills", "limit": 1000}),
            &events,
            PaginationPolicy {
                enabled: true,
                page_token_limit: Some(1),
                context_token_limit: None,
            },
        )
        .await
        .unwrap();

        assert!(listed.get("_pagination").is_none());
        assert!(listed.get("structuredContent").is_none());
        let text = listed["content"][0]["text"].as_str().unwrap();
        assert!(text.chars().count() > 2_000);
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["count"], 8);
        assert_eq!(parsed["objects"].as_array().unwrap().len(), 8);
    }

    #[tokio::test]
    async fn terminal_report_does_not_invite_assignee_to_start_successor() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("manager".into(), "seat-manager".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("manager".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };

        let first = call_tool(
            &engine,
            "seat-manager",
            "assign_task",
            &json!({"assignee":"worker","name":"first","idempotency_key":"assign-1"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        let first: Value =
            serde_json::from_str(first["content"][0]["text"].as_str().unwrap()).unwrap();
        let first_id = first["task"]["task_id"].as_str().unwrap();
        call_tool(
            &engine,
            "seat-manager",
            "assign_task",
            &json!({"assignee":"worker","name":"second","idempotency_key":"assign-2"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        call_tool(
            &engine,
            "seat-worker",
            "start_task",
            &json!({"task_id":first_id,"idempotency_key":"start-1"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        let reported = call_tool(
            &engine,
            "seat-worker",
            "report_task",
            &json!({
                "task_id":first_id,
                "status":"completed",
                "summary":"done",
                "idempotency_key":"report-1"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let reported: Value =
            serde_json::from_str(reported["content"][0]["text"].as_str().unwrap()).unwrap();

        assert_eq!(reported["success"], true);
        assert_eq!(reported["wake_recommended"], true);
        assert!(reported.get("next_ready_task").is_none());
        assert!(reported.get("next_delivery").is_none());
        assert_eq!(reported["delivery"]["recipient"], "manager");
    }

    #[tokio::test]
    async fn manager_portfolio_terminal_report_is_polled_without_transport_wake() {
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let config = SlcConfig {
            principal_seats: HashMap::from([
                ("manager".into(), "seat-manager".into()),
                ("worker".into(), "seat-worker".into()),
            ]),
            task_assign_acl: HashMap::from([("manager".into(), HashSet::from(["worker".into()]))]),
            ..Default::default()
        };
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        let (events, _) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        };

        let assigned = call_tool(
            &engine,
            "seat-manager",
            "assign_task",
            &json!({
                "assignee":"worker",
                "name":"portfolio build",
                "project_id":"leads_mass_redesign",
                "metadata":{
                    "pipeline":"leads_mass_redesign",
                    "slug":"portfolio-build",
                    "stage":"BUILD",
                    "artifact_root":"/work/shared/leads-mass-redesign/portfolio-build/layout",
                    "attempt":1
                },
                "idempotency_key":"assign-portfolio"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let assigned: Value =
            serde_json::from_str(assigned["content"][0]["text"].as_str().unwrap()).unwrap();
        let task_id = assigned["task"]["task_id"].as_str().unwrap();
        call_tool(
            &engine,
            "seat-worker",
            "start_task",
            &json!({"task_id":task_id,"idempotency_key":"start-portfolio"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        let reported = call_tool(
            &engine,
            "seat-worker",
            "report_task",
            &json!({
                "task_id":task_id,
                "status":"completed",
                "summary":"done",
                "metadata":{"artifact_revision":"sha256:portfolio-build"},
                "idempotency_key":"report-portfolio"
            }),
            &events,
            policy,
        )
        .await
        .unwrap();
        let reported: Value =
            serde_json::from_str(reported["content"][0]["text"].as_str().unwrap()).unwrap();

        assert_eq!(reported["success"], true);
        assert_eq!(reported["wake_recommended"], false);
        assert!(reported["delivery"].is_null());
        assert!(reported.get("next_ready_task").is_none());
        assert!(reported.get("next_delivery").is_none());
    }

    #[tokio::test]
    async fn get_document_pages_end_with_the_exact_next_tool_call() {
        let store: Arc<dyn slc_core::StorageBackend> =
            Arc::new(slc_core::storage::sqlite::SqliteStore::in_memory().unwrap());
        let engine = SlcEngine::with(
            store,
            Arc::new(slc_core::MockLlm::new(vec![])),
            slc_core::SlcConfig::default(),
        );
        engine.ensure_seat("small-model").await.unwrap();
        let content = format!(
            "DOCUMENT_START_MARKER\n{}\nDOCUMENT_END_MARKER",
            "абвгд ".repeat(6000)
        );
        let mut document = Document::new(
            "large_document",
            DocumentCategory::Custom,
            content,
            DocMeta::default(),
            vec!["non-empty-tag".to_string()],
            None,
        );
        document.auto_load = vec!["required_context".to_string()];
        document.references = vec!["source_document".to_string()];
        engine.add_document(&mut document).await.unwrap();
        let (events, _) = tokio::sync::broadcast::channel(8);
        let policy = PaginationPolicy {
            enabled: true,
            page_token_limit: Some(1_000),
            context_token_limit: None,
        };

        let first = call_tool(
            &engine,
            "small-model",
            "get_document",
            &json!({"document_id": "large_document"}),
            &events,
            policy,
        )
        .await
        .unwrap();
        let pagination = &first["_pagination"];
        let response_id = pagination["response_id"].as_str().unwrap();
        let total = pagination["total_pages"].as_u64().unwrap();
        assert!(total > 2);
        assert_eq!(pagination["has_more"], true);
        assert_eq!(pagination["next_page"], 2);
        let first_text = first["content"][0]["text"].as_str().unwrap();
        assert!(first_text.contains("DOCUMENT_START_MARKER"));
        assert!(!first_text.contains("DOCUMENT_END_MARKER"));
        assert!(first_text.contains(&format!(
            "mcp__slc__get_page({{\"response_id\":\"{response_id}\",\"page\":2}})"
        )));
        assert!(first_text.ends_with(&format!(
            "mcp__slc__get_page({{\"response_id\":\"{response_id}\",\"page\":2}})"
        )));

        let second = call_tool(
            &engine,
            "small-model",
            "get_page",
            &json!({"response_id": response_id, "page": 2}),
            &events,
            policy,
        )
        .await
        .unwrap();
        assert_eq!(second["_pagination"]["next_page"], 3);
        let second_text = second["content"][0]["text"].as_str().unwrap();
        assert!(second_text.contains(&format!(
            "mcp__slc__get_page({{\"response_id\":\"{response_id}\",\"page\":3}})"
        )));
        assert!(second_text.ends_with(&format!(
            "mcp__slc__get_page({{\"response_id\":\"{response_id}\",\"page\":3}})"
        )));

        let last = call_tool(
            &engine,
            "small-model",
            "get_page",
            &json!({"response_id": response_id, "page": total}),
            &events,
            policy,
        )
        .await
        .unwrap();
        assert_eq!(last["_pagination"]["has_more"], false);
        assert!(last["_pagination"]["next_page"].is_null());
        let last_text = last["content"][0]["text"].as_str().unwrap();
        assert!(last_text.ends_with(
            "`_pagination.has_more=false`. Только теперь можно анализировать полный ответ."
        ));
    }

    #[test]
    fn jsonrpc_notifications_are_distinguished_from_requests_and_responses() {
        assert!(is_jsonrpc_notification(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })));
        assert!(is_jsonrpc_notification(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": 7}
        })));
        assert!(is_jsonrpc_notification(&json!({
            "jsonrpc": "2.0",
            "method": "vendor/custom-notification"
        })));
        assert!(!is_jsonrpc_notification(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ping"
        })));
        assert!(!is_jsonrpc_notification(&json!({
            "jsonrpc": "2.0",
            "id": "sampling-1",
            "result": {"content": []}
        })));
    }

    #[test]
    fn external_state_identity_is_seat_and_namespace_scoped() {
        let first = state_document_id("seat-a", "hermes-memory", "MEMORY.md");
        assert_eq!(
            first,
            state_document_id("seat-a", "hermes-memory", "MEMORY.md")
        );
        assert_ne!(
            first,
            state_document_id("seat-b", "hermes-memory", "MEMORY.md")
        );
        assert_ne!(
            first,
            state_document_id("seat-a", "hermes-skills", "MEMORY.md")
        );
    }

    #[test]
    fn external_state_namespace_validation_is_strict() {
        assert_eq!(
            state_namespace(&json!({"namespace": "hermes-skills.v1"})).unwrap(),
            "hermes-skills.v1"
        );
        assert!(state_namespace(&json!({"namespace": "../escape"})).is_err());
        assert!(state_namespace(&json!({"namespace": ""})).is_err());
    }

    #[test]
    fn workflow_delivery_is_content_free_and_transport_neutral() {
        let delivery = workflow_delivery(
            Some("dev-junior-0"),
            "task_example",
            Some("event_example"),
            "message",
        );

        assert_eq!(delivery["recipient"], "dev-junior-0");
        assert_eq!(delivery["correlation_id"], "task_example");
        assert_eq!(delivery["idempotency_key"], "event_example");
        assert_eq!(delivery.as_object().unwrap().len(), 4);
        let serialized = delivery.to_string();
        assert!(!serialized.contains("canonical task body"));
        assert!(!serialized.contains("private report"));
        assert!(serialized.contains("list_task_events"));
    }

    fn catalog() -> std::collections::HashMap<String, Value> {
        tools()
            .into_iter()
            .map(|tool| {
                let name = tool["name"].as_str().unwrap_or("").to_string();
                (name, tool)
            })
            .collect()
    }

    #[test]
    fn tool_catalog_describes_manager_full_access_truthfully() {
        let catalog = catalog();
        // update_task must advertise full manager access and the workflow route.
        let update = catalog["update_task"]["description"].as_str().unwrap();
        assert!(update.contains("MANAGER FULL ACCESS"), "{update}");
        assert!(update.contains("SLC_SEAT_MANAGE_ACL"), "{update}");
        assert!(update.contains("workflow event store"), "{update}");
        assert!(update.contains("IN_WORK"), "{update}");
        // Task get/delete/list advertise only what is implemented.
        assert!(
            catalog["get_task"]["description"]
                .as_str()
                .unwrap()
                .contains("SLC_SEAT_MANAGE_ACL")
        );
        assert!(
            catalog["get_task"]["description"]
                .as_str()
                .unwrap()
                .contains("IN_WORK")
        );
        assert!(
            catalog["delete_task"]["description"]
                .as_str()
                .unwrap()
                .contains("SLC_SEAT_MANAGE_ACL")
        );
        let list = catalog["list_tasks"]["description"].as_str().unwrap();
        assert!(list.contains("target_seat"), "{list}");
        assert!(list.contains("SLC_SEAT_MANAGE_ACL"), "{list}");
        // update_task still requires task_id.
        assert!(
            catalog["update_task"]["inputSchema"]["required"]
                .as_array()
                .unwrap()
                .contains(&json!("task_id"))
        );
    }

    #[tokio::test]
    async fn ru_application_errors_are_iserror_results_with_actionable_text() {
        use slc_core::SlcError;
        let denied = tool_error_result(
            "update_task",
            &json_err(SlcError::PermissionDenied(
                "task x belongs to another seat".into(),
            )),
        );
        assert_eq!(denied["isError"], true);
        let text = denied["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("Доступ запрещён"), "{text}");
        assert!(text.contains("task_message"), "{text}");
        assert!(text.contains("SLC_SEAT_MANAGE_ACL"), "{text}");

        let missing = tool_error_result(
            "update_task",
            &json_err(SlcError::NotFound("task not found: nope".into())),
        );
        assert_eq!(missing["isError"], true);
        assert!(
            missing["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Не найдено")
        );

        let append_only = tool_error_result(
            "update_task",
            &json_err(SlcError::InvalidInput(
                "workflow tasks are append-only; use task_message, report_task, or cancel_task"
                    .into(),
            )),
        );
        let text = append_only["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("append-only"), "{text}");
        assert!(text.contains("workflow"), "{text}");
        // Russian and actionable: the canonical tools are named.
        assert!(text.contains("report_task"), "{text}");
        assert!(text.contains("task_message"), "{text}");

        // A generic error without a kind stays JSON-RPC (not converted).
        let generic = json!({"code": -32602, "message": "bad arguments"});
        assert!(generic.get("kind").is_none());
    }

    /// The 2026-09-15 incident: an executor rebuilt a task id from the human
    /// name, the lookup missed, and the client's breaker read the retries as
    /// "SLC unreachable" and blocked every write. Long ids must survive the
    /// round trip, and a rebuilt id must answer with the exact stored bytes.
    #[tokio::test]
    async fn long_ids_round_trip_and_a_rebuilt_id_answers_with_the_exact_stored_id() {
        let engine = swarm_engine().await;
        // 52 characters: longer than the old 48-char slug cap that started it.
        let name = "diag_disposable_contactor_roy1_probe_20260915t042530";
        let created = tool_json(
            &engine,
            "seat-contactor",
            "create_task",
            json!({"name": name}),
        )
        .await;
        let stored = created["task_id"].as_str().expect("task_id").to_string();
        assert_eq!(
            stored, name,
            "the id must be the whole slug, not a truncated prefix"
        );

        // get_task returns the exact stored id, byte-for-byte.
        let fetched = tool_json(
            &engine,
            "seat-contactor",
            "get_task",
            json!({"task_id": stored.clone()}),
        )
        .await;
        assert_eq!(fetched["task"]["task_id"], stored.as_str());

        // list_tasks returns the same exact id (never a shortened form).
        let listed = tool_json(
            &engine,
            "seat-manager",
            "list_tasks",
            json!({"target_seat": "seat-contactor"}),
        )
        .await;
        let listed_ids: Vec<&str> = listed["tasks"]
            .as_array()
            .expect("tasks")
            .iter()
            .filter_map(|task| task["task_id"].as_str())
            .collect();
        assert!(listed_ids.contains(&stored.as_str()), "{listed_ids:?}");

        // The caller's rebuilt id: homoglyphs plus the old truncation.
        let rebuilt = "diag_disposаble_cоntactоr_roy1_probe_20260915t04";
        assert_ne!(rebuilt, stored);
        let args = json!({"task_id": rebuilt});
        let (events, _) = tokio::sync::broadcast::channel(8);
        let error = call_tool(
            &engine,
            "seat-contactor",
            "update_task",
            &args,
            &events,
            tool_policy(),
        )
        .await
        .expect_err("a rebuilt id must not resolve");
        assert_eq!(error["kind"], "not_found");

        let error = enrich_not_found(&engine, "seat-contactor", "update_task", &args, error).await;
        // The exact bytes the caller sent are echoed, and the exact stored id
        // is offered as the way out.
        assert_eq!(error["requested_id"], rebuilt);
        assert_eq!(error["did_you_mean"], json!([stored.as_str()]));

        let rendered = tool_error_result("update_task", &error);
        assert_eq!(rendered["isError"], true);
        let text = rendered["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(rebuilt), "{text}");
        assert!(text.contains(&stored), "{text}");
        assert!(text.contains("БАЙТ-В-БАЙТ"), "{text}");

        // A genuinely unknown id gets the rule but no invented suggestion —
        // the list is a hint, never a guess.
        let args = json!({"task_id": "no_such_id_at_all_zzz"});
        let (events, _) = tokio::sync::broadcast::channel(8);
        let error = call_tool(
            &engine,
            "seat-contactor",
            "update_task",
            &args,
            &events,
            tool_policy(),
        )
        .await
        .expect_err("unknown ids must not resolve");
        let error = enrich_not_found(&engine, "seat-contactor", "update_task", &args, error).await;
        assert_eq!(error["requested_id"], "no_such_id_at_all_zzz");
        assert_eq!(error["did_you_mean"], json!([]));
    }

    /// A not-found for a document id answers the same way as a task id.
    #[tokio::test]
    async fn missing_document_id_is_a_typed_not_found_with_the_exact_stored_id() {
        let engine = swarm_engine().await;
        let long_id = "docs_custom_marker_for_the_id_losslessness_regression_20260915t042530";
        tool_json(
            &engine,
            "seat-contactor",
            "add_document",
            json!({"document_id": long_id, "category": "custom", "content": "marker"}),
        )
        .await;

        let fetched = tool_json(
            &engine,
            "seat-contactor",
            "get_document",
            json!({"document_id": long_id}),
        )
        .await;
        assert_eq!(fetched["document_id"], long_id);

        // A truncated request echoes back as a typed not_found and lists the
        // exact stored id.
        let truncated: String = long_id.chars().take(48).collect();
        let truncated = truncated.as_str();
        let args = json!({"document_id": truncated});
        let (events, _) = tokio::sync::broadcast::channel(8);
        let error = call_tool(
            &engine,
            "seat-contactor",
            "get_document",
            &args,
            &events,
            tool_policy(),
        )
        .await
        .expect_err("a truncated id must not resolve");
        assert_eq!(error["kind"], "not_found");
        assert_eq!(error["message"], format!("document not found: {truncated}"));

        let error = enrich_not_found(&engine, "seat-contactor", "get_document", &args, error).await;
        assert_eq!(error["did_you_mean"], json!([long_id]));
        let text = tool_error_result("get_document", &error)["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(text.contains(long_id), "{text}");
    }

    #[test]
    fn operator_stop_credential_is_required_and_disabled_when_unset() {
        let token = "operator-stop-token-0123456789abcdef";
        let mut headers = axum::http::HeaderMap::new();
        // Unset or short token: endpoints are disabled, not open.
        let disabled = operator_stop_authorized_with(&headers, "").unwrap_err();
        assert_eq!(disabled.status(), StatusCode::SERVICE_UNAVAILABLE);
        let short = operator_stop_authorized_with(&headers, "short").unwrap_err();
        assert_eq!(short.status(), StatusCode::SERVICE_UNAVAILABLE);
        // A seat header is never a credential here.
        headers.insert("x-seat-id", HeaderValue::from_static("manager"));
        let missing = operator_stop_authorized_with(&headers, token).unwrap_err();
        assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong-token-0123456789abcdefghij"),
        );
        let wrong = operator_stop_authorized_with(&headers, token).unwrap_err();
        assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        assert!(operator_stop_authorized_with(&headers, token).is_ok());
    }

    /// MCP surface: cancelling a running task answers stop_requested and never
    /// hands out a wake; the operator finalize then releases the lane.
    #[tokio::test]
    async fn cancel_running_task_over_mcp_is_a_stop_request() {
        let engine = swarm_engine().await;
        let first = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Stuck","idempotency_key":"mcp-stop-a"}),
        )
        .await;
        let first_id = first["task"]["task_id"].as_str().unwrap().to_string();
        let second = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Next","idempotency_key":"mcp-stop-b"}),
        )
        .await;
        let second_id = second["task"]["task_id"].as_str().unwrap().to_string();
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id":first_id,"idempotency_key":"mcp-stop-start"}),
        )
        .await;

        let cancelled = tool_json(
            &engine,
            "seat-manager",
            "cancel_task",
            json!({"task_id":first_id,"reason":"stuck","idempotency_key":"mcp-stop-cancel"}),
        )
        .await;
        assert_eq!(cancelled["stop_requested"], true);
        assert_eq!(cancelled["wake_recommended"], false);
        assert!(cancelled["next_delivery"].is_null());
        assert_eq!(cancelled["task"]["status"], "IN_WORK");

        engine
            .workflow_claim_task_stop(&first_id, "mcp-claim")
            .await
            .unwrap();
        let done = engine
            .workflow_finalize_task_stop(&first_id, "mcp-claim", json!({"stopped": true}))
            .await
            .unwrap();
        assert_eq!(done.task.status, "CANCELLED");
        assert_eq!(done.next_ready_task.unwrap().task_id, second_id);
    }

    /// Engine helper — the manager swarm over the contactor/analyst.
    async fn swarm_engine() -> SlcEngine {
        use slc_core::roles::SeatRole;
        use slc_core::storage::sqlite::SqliteStore;
        use slc_core::{MockLlm, SlcConfig, StorageBackend};
        use std::collections::{HashMap, HashSet};

        let store: Arc<dyn StorageBackend> = Arc::new(SqliteStore::in_memory().unwrap());
        let mut config = SlcConfig::default()
            .with_seat_role("seat-manager", SeatRole::Operator)
            .with_seat_manage_target("seat-manager", "seat-contactor")
            .with_seat_manage_target("seat-manager", "seat-analyst");
        config.principal_seats = HashMap::from([
            ("manager".into(), "seat-manager".into()),
            ("contactor".into(), "seat-contactor".into()),
            ("analyst".into(), "seat-analyst".into()),
        ]);
        config.task_assign_acl = HashMap::from([("manager".into(), HashSet::from(["*".into()]))]);
        config.stoppable_principals = HashSet::from(["contactor".into()]);
        let engine = SlcEngine::with(store, Arc::new(MockLlm::new(vec![])), config);
        engine.ensure_seat("seat-outsider").await.unwrap();
        engine
    }

    fn tool_policy() -> PaginationPolicy {
        PaginationPolicy {
            enabled: false,
            page_token_limit: None,
            context_token_limit: None,
        }
    }

    /// call_tool text parsed as JSON (successful calls return JSON text).
    async fn tool_json(engine: &SlcEngine, seat: &str, name: &str, args: Value) -> Value {
        let (events, _) = tokio::sync::broadcast::channel(8);
        let result = call_tool(engine, seat, name, &args, &events, tool_policy())
            .await
            .unwrap();
        let text = result["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text)
            .unwrap_or_else(|_| panic!("tool {name} returned non-JSON: {text}"))
    }

    #[tokio::test]
    async fn active_task_message_uses_canonical_identity_for_delivery_and_generation() {
        let mut engine = swarm_engine().await;
        engine.config.workflow_generation = Some("active-message-generation".into());
        let assigned = tool_json(&engine, "seat-manager", "assign_task",
            json!({"assignee":"contactor","name":"Active message","idempotency_key":"active-message-assign"})).await;
        let id = assigned["task"]["task_id"].as_str().unwrap();
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id":id,"idempotency_key":"active-message-start"}),
        )
        .await;
        for (supplied_id, replayed) in [(None, false), (Some(""), true)] {
            let mut args = json!({"recipient":"manager","message":"Evidence",
                "idempotency_key":"active-message-send"});
            if let Some(value) = supplied_id {
                args["task_id"] = json!(value);
            }
            let (events, mut receiver) = tokio::sync::broadcast::channel(8);
            let result = call_tool(
                &engine,
                "seat-contactor",
                "task_message",
                &args,
                &events,
                tool_policy(),
            )
            .await
            .unwrap();
            let result: Value =
                serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(result["event"]["task_id"], id);
            assert_eq!(result["replayed"], replayed);
            if replayed {
                assert!(result["delivery"].is_null());
                assert_eq!(result["wake_recommended"], false);
                assert!(receiver.try_recv().is_err());
            } else {
                assert_eq!(result["delivery"]["correlation_id"], id);
                assert_eq!(result["wake_recommended"], true);
                assert_eq!(receiver.try_recv().unwrap()["task_id"], id);
            }
        }
        engine.config.workflow_generation = Some("next-message-generation".into());
        let stale = tool_json(&engine, "seat-contactor", "task_message",
            json!({"recipient":"manager","message":"Evidence","idempotency_key":"active-message-send"})).await;
        assert_eq!(stale["event"]["task_id"], id);
        assert!(stale["delivery"].is_null());
        assert_eq!(stale["wake_recommended"], false);
    }

    #[tokio::test]
    async fn update_task_rejects_nonstring_status_before_any_edit() {
        let engine = swarm_engine().await;
        let assigned = tool_json(&engine, "seat-manager", "assign_task",
            json!({"assignee":"contactor","name":"Unchanged","idempotency_key":"invalid-status-assign"})).await;
        let id = assigned["task"]["task_id"].as_str().unwrap();
        let before = tool_json(&engine, "seat-manager", "get_task", json!({"task_id":id})).await;
        let history = tool_json(
            &engine,
            "seat-manager",
            "list_task_events",
            json!({"task_id":id}),
        )
        .await;
        for status in [json!(true), json!(7), json!({}), json!([]), Value::Null] {
            let (events, _) = tokio::sync::broadcast::channel(8);
            let error = call_tool(
                &engine,
                "seat-manager",
                "update_task",
                &json!({"task_id":id,"status":status,"name":"Must not change",
                    "diff":[{"op":"append","content":"Must not append"}]}),
                &events,
                tool_policy(),
            )
            .await
            .unwrap_err();
            assert!(
                error["message"]
                    .as_str()
                    .unwrap()
                    .contains("status must be a string")
            );
            assert_eq!(
                tool_json(&engine, "seat-manager", "get_task", json!({"task_id":id})).await,
                before
            );
            assert_eq!(
                tool_json(
                    &engine,
                    "seat-manager",
                    "list_task_events",
                    json!({"task_id":id})
                )
                .await,
                history
            );
        }
    }

    #[tokio::test]
    async fn enabling_generation_does_not_adopt_unstamped_legacy_tasks() {
        let mut engine = swarm_engine().await;
        engine.config.workflow_generation = None;
        let old = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Legacy","idempotency_key":"legacy-generation"}),
        )
        .await;
        let id = old["task"]["task_id"].as_str().unwrap();
        assert!(old["task"]["workflow_generation"].is_null());
        engine.config.workflow_generation = Some("incident-one".into());
        assert!(
            engine
                .workflow_start_task("seat-contactor", id, "", Some("legacy-start"))
                .await
                .is_err()
        );
        assert!(
            engine
                .workflow_assign_task(
                    "seat-manager",
                    "analyst",
                    "Forged",
                    "",
                    None,
                    None,
                    &[],
                    &json!({"workflow_generation":"incident-one"}),
                    Some("legacy-forge")
                )
                .await
                .is_err()
        );
        let visible = tool_json(&engine, "seat-manager", "get_task", json!({"task_id":id})).await;
        assert!(visible["task"]["workflow_generation"].is_null());
        assert_eq!(visible["task"]["queue_state"], "ready");
    }

    #[tokio::test]
    async fn generation_rotation_parks_old_tasks_and_suppresses_report_replays() {
        let mut engine = swarm_engine().await;
        engine.config.workflow_generation = Some("incident-one".into());
        let assigned = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Old","idempotency_key":"generation-old"}),
        )
        .await;
        let id = assigned["task"]["task_id"].as_str().unwrap().to_string();
        assert_eq!(assigned["task"]["workflow_generation"], "incident-one");
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id":id,"idempotency_key":"generation-start"}),
        )
        .await;
        let queued = tool_json(&engine, "seat-manager", "assign_task",
            json!({"assignee":"contactor","name":"Old queued","idempotency_key":"generation-queued"})).await;
        let queued_id = queued["task"]["task_id"].as_str().unwrap().to_string();
        engine.config.workflow_generation = Some("incident-two".into());
        assert!(!engine.workflow_task_generation_current(&id).await);
        assert!(
            engine
                .workflow_start_task("seat-contactor", &id, "", Some("generation-start"))
                .await
                .is_err()
        );
        assert!(
            engine
                .workflow_assign_task(
                    "seat-manager",
                    "contactor",
                    "Child",
                    "",
                    Some(&id),
                    None,
                    &[],
                    &json!({}),
                    Some("generation-child")
                )
                .await
                .is_err()
        );
        assert!(
            engine
                .workflow_assign_task(
                    "seat-manager",
                    "contactor",
                    "Old",
                    "",
                    None,
                    None,
                    &[],
                    &json!({}),
                    Some("generation-old")
                )
                .await
                .is_err()
        );
        for _ in 0..2 {
            let report = tool_json(&engine, "seat-contactor", "report_task",
                json!({"task_id":id,"status":"completed","summary":"Stopped","idempotency_key":"generation-report"})).await;
            assert_eq!(report["success"], true);
            assert!(report["delivery"].is_null());
            assert_eq!(report["wake_recommended"], false);
            let message = tool_json(&engine, "seat-contactor", "task_message",
                json!({"task_id":id,"recipient":"manager","message":"Evidence","idempotency_key":"generation-message"})).await;
            assert!(message["delivery"].is_null());
            assert_eq!(message["wake_recommended"], false);
        }
        let queue = engine
            .workflow_reconcile_task_queue("seat-manager", "contactor")
            .await
            .unwrap();
        assert!(queue.ready_task_id.is_none());
        assert_eq!(queue.entries[0].task.task_id, queued_id);
        assert_eq!(queue.entries[0].task.queue_state.as_deref(), Some("queued"));
        assert!(
            engine
                .workflow_start_task(
                    "seat-contactor",
                    &queued_id,
                    "",
                    Some("generation-forbidden")
                )
                .await
                .is_err()
        );
        let forged = json!({"task_id":queued_id,"metadata":{"workflow_generation":"incident-two"}});
        let (events, _) = tokio::sync::broadcast::channel(8);
        assert!(
            call_tool(
                &engine,
                "seat-manager",
                "update_task",
                &forged,
                &events,
                tool_policy()
            )
            .await
            .is_err()
        );
        assert!(!engine.workflow_task_generation_current(&queued_id).await);
        let fresh = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"analyst","name":"Fresh","idempotency_key":"generation-fresh"}),
        )
        .await;
        let fresh_id = fresh["task"]["task_id"].as_str().unwrap();
        assert!(engine.workflow_task_generation_current(fresh_id).await);
        assert_eq!(fresh["wake_recommended"], true);
        engine.config.workflow_generation = Some("incident-three".into());
        assert!(
            engine
                .workflow_start_task("seat-analyst", fresh_id, "", Some("generation-third"))
                .await
                .is_err()
        );
        let queue = engine
            .workflow_reconcile_task_queue("seat-manager", "analyst")
            .await
            .unwrap();
        assert!(queue.ready_task_id.is_none()); // ready-before-rotation remains parked
        assert_eq!(queue.entries[0].task.queue_state.as_deref(), Some("ready"));
    }

    #[tokio::test]
    async fn mapped_hold_cancels_existing_ready_head_without_promoting_successor() {
        let mut engine = swarm_engine().await;
        let first = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Ready","idempotency_key":"ready-before-hold"}),
        )
        .await;
        let first_id = first["task"]["task_id"].as_str().unwrap().to_string();
        let second = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Queued","idempotency_key":"queued-before-hold"}),
        )
        .await;
        let second_id = second["task"]["task_id"].as_str().unwrap().to_string();
        assert_eq!(first["task"]["queue_state"], "ready");
        engine
            .config
            .workflow_hold_seats
            .insert("seat-contactor".into());
        for _ in 0..2 {
            let cancelled = tool_json(&engine, "seat-manager", "cancel_task",
                json!({"task_id":first_id,"reason":"Operator stop","idempotency_key":"ready-hold-cancel"})).await;
            assert_eq!(cancelled["success"], true);
            assert!(cancelled["delivery"].is_null());
            assert!(cancelled["next_delivery"].is_null());
            assert_eq!(cancelled["next_wake_recommended"], false);
            let pending = tool_json(
                &engine,
                "seat-manager",
                "get_task",
                json!({"task_id":second_id}),
            )
            .await;
            assert_eq!(pending["task"]["queue_state"], "queued");
        }
    }

    #[tokio::test]
    async fn running_cancel_tool_requests_without_waking_or_releasing_fifo() {
        let engine = swarm_engine().await;
        let assigned = tool_json(&engine, "seat-manager", "assign_task",
            json!({"assignee":"contactor","name":"Running cancellation","idempotency_key":"running-tool-assign"})).await;
        let task_id = assigned["task"]["task_id"].as_str().unwrap();
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id":task_id,"idempotency_key":"running-tool-start"}),
        )
        .await;
        let queued = tool_json(&engine, "seat-manager", "assign_task",
            json!({"assignee":"contactor","name":"Queued next","idempotency_key":"running-tool-queued"})).await;
        let request = tool_json(&engine, "seat-manager", "cancel_task",
            json!({"task_id":task_id,"reason":"Stop current run","idempotency_key":"running-tool-request"})).await;
        assert_eq!(request["stop_requested"], true);
        assert_eq!(request["stop_completed"], false);
        assert_eq!(request["task"]["status"], "IN_WORK");
        assert!(request["delivery"].is_null());
        assert!(request["next_delivery"].is_null());
        let repeat = tool_json(&engine, "seat-manager", "cancel_task",
            json!({"task_id":task_id,"reason":"Stop current run","idempotency_key":"running-tool-request"})).await;
        assert_eq!(repeat["replayed"], true);
        assert_eq!(
            repeat["stop_request"]["state"],
            request["stop_request"]["state"]
        );
        let pending = tool_json(
            &engine,
            "seat-manager",
            "get_task",
            json!({"task_id":queued["task"]["task_id"]}),
        )
        .await;
        assert_eq!(pending["task"]["queue_state"], "queued");
        // An unclaimed stop request does not fence the assignee's own report: a
        // run that finished in time keeps its outcome and promotes the queue.
        let report = tool_json(&engine, "seat-contactor", "report_task",
            json!({"task_id":task_id,"status":"blocked","summary":"Stopped externally; recovery run", "idempotency_key":"running-tool-recovery"})).await;
        assert_eq!(report["task"]["status"], "BLOCKED");
        let ready = tool_json(
            &engine,
            "seat-manager",
            "get_task",
            json!({"task_id":queued["task"]["task_id"]}),
        )
        .await;
        assert_eq!(ready["task"]["queue_state"], "ready");
    }

    #[tokio::test]
    async fn mapped_hold_preserves_reports_without_execution_deliveries() {
        let mut engine = swarm_engine().await;
        let first = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"First","idempotency_key":"hold-first"}),
        )
        .await;
        let first_id = first["task"]["task_id"].as_str().unwrap().to_string();
        assert_eq!(first["wake_recommended"], true);
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id":first_id,"idempotency_key":"hold-start"}),
        )
        .await;
        let second = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Second","idempotency_key":"hold-second"}),
        )
        .await;
        let second_id = second["task"]["task_id"].as_str().unwrap().to_string();
        engine
            .config
            .workflow_hold_seats
            .insert("seat-contactor".into());
        engine
            .config
            .workflow_hold_seats
            .insert("seat-manager".into());
        assert!(engine.workflow_principal_held("contactor"));
        assert!(!engine.workflow_principal_held("analyst"));
        assert!(
            engine
                .workflow_assign_task(
                    "seat-manager",
                    "contactor",
                    "Forbidden",
                    "",
                    None,
                    None,
                    &[],
                    &json!({}),
                    Some("hold-forbidden")
                )
                .await
                .is_err()
        );
        assert!(
            engine
                .workflow_reconcile_task_queue("seat-manager", "contactor")
                .await
                .is_err()
        );
        assert!(
            engine
                .workflow_start_task("seat-contactor", &first_id, "", Some("hold-start"))
                .await
                .is_err()
        );
        for _ in 0..2 {
            let message = tool_json(
                &engine,
                "seat-manager",
                "task_message",
                json!({"task_id":first_id,"recipient":"contactor","message":"Inspection only",
                    "idempotency_key":"hold-message"}),
            )
            .await;
            assert_eq!(message["success"], true);
            assert!(message["delivery"].is_null());
            assert_eq!(message["wake_recommended"], false);
            let report = tool_json(
                &engine,
                "seat-contactor",
                "report_task",
                json!({"task_id":first_id,"status":"completed","summary":"Stopped safely",
                    "idempotency_key":"hold-report"}),
            )
            .await;
            assert_eq!(report["task"]["status"], "COMPLETED");
            assert!(report["delivery"].is_null());
            assert_eq!(report["wake_recommended"], false);
        }
        let pending = tool_json(
            &engine,
            "seat-manager",
            "get_task",
            json!({"task_id":second_id}),
        )
        .await;
        assert_eq!(pending["task"]["queue_state"], "queued");
        for _ in 0..2 {
            let cancelled = tool_json(&engine, "seat-manager", "cancel_task",
                json!({"task_id":second_id,"reason":"Operator stop","idempotency_key":"hold-cancel"})).await;
            assert_eq!(cancelled["task"]["status"], "CANCELLED");
            assert!(cancelled["delivery"].is_null());
            assert!(cancelled["next_delivery"].is_null());
            assert_eq!(cancelled["next_wake_recommended"], false);
        }
        // Other mapped seats retain normal authority under a selective hold.
        let control = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"analyst","name":"Control","idempotency_key":"hold-control"}),
        )
        .await;
        assert_eq!(control["wake_recommended"], true);
        assert!(control["delivery"].is_object());
    }

    #[tokio::test]
    async fn manager_update_task_routes_workflow_task_and_persists_for_reload() {
        let engine = swarm_engine().await;
        let assigned = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"Prepare pitch","idempotency_key":"tool-assign-1"}),
        )
        .await;
        let task_id = assigned["task"]["task_id"].as_str().unwrap().to_string();
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id": task_id, "idempotency_key": "tool-start-1"}),
        )
        .await;

        // The manager edits the contactor's workflow task (IN_WORK) via update_task.
        let updated = tool_json(
            &engine,
            "seat-manager",
            "update_task",
            json!({
                "task_id": task_id,
                "name": "Prepare pitch v2",
                "diff": [{"op":"append","content":"## Правки менеджера\nучтено"}],
                "metadata": {"priority":"high"},
            }),
        )
        .await;
        assert_eq!(updated["success"], true, "{updated}");

        // Survives a reload: the contactor and the manager both see the edit.
        for seat in ["seat-contactor", "seat-manager"] {
            let fetched = tool_json(&engine, seat, "get_task", json!({"task_id": task_id})).await;
            assert_eq!(fetched["task"]["name"], "Prepare pitch v2", "{seat}");
            assert!(
                fetched["task"]["description"]
                    .as_str()
                    .unwrap()
                    .contains("учтено")
            );
            assert_eq!(fetched["task"]["status"], "IN_WORK");
        }
        // The durable update event lives in the workflow store.
        let events = tool_json(
            &engine,
            "seat-contactor",
            "list_task_events",
            json!({"task_id": task_id}),
        )
        .await;
        assert!(
            events["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["kind"] == "update" && e["actor"] == "manager"),
            "{events}"
        );

        // The owner is append-only: update_task is rejected with kind invalid_input.
        let owner_blocked = call_tool(
            &engine,
            "seat-contactor",
            "update_task",
            &json!({"task_id": task_id, "name": "hijacked"}),
            &tokio::sync::broadcast::channel::<Value>(8).0,
            tool_policy(),
        )
        .await
        .unwrap_err();
        assert_eq!(owner_blocked["kind"], "invalid_input");
        assert!(
            owner_blocked["message"]
                .as_str()
                .unwrap()
                .contains("append-only")
        );
    }

    #[tokio::test]
    async fn update_task_denials_and_notfound_are_distinct_typed_errors() {
        let engine = swarm_engine().await;
        let created = tool_json(
            &engine,
            "seat-contactor",
            "create_task",
            json!({"name": "private note"}),
        )
        .await;
        let task_id = created["task_id"].as_str().unwrap().to_string();

        // An outsider and the analyst cannot edit the contactor's task.
        for outsider in ["seat-outsider", "seat-analyst"] {
            let err = call_tool(
                &engine,
                outsider,
                "update_task",
                &json!({"task_id": task_id, "name": "rewritten"}),
                &tokio::sync::broadcast::channel::<Value>(8).0,
                tool_policy(),
            )
            .await
            .unwrap_err();
            assert_eq!(err["kind"], "permission_denied", "{outsider}: {err}");
        }
        // A nonexistent task is a separate explicit not_found.
        let err = call_tool(
            &engine,
            "seat-manager",
            "update_task",
            &json!({"task_id": "task_no_such_id"}),
            &tokio::sync::broadcast::channel::<Value>(8).0,
            tool_policy(),
        )
        .await
        .unwrap_err();
        assert_eq!(err["kind"], "not_found");
        assert!(err["message"].as_str().unwrap().contains("task not found"));
    }

    #[tokio::test]
    async fn manager_get_list_delete_semantics_across_managed_seats() {
        let engine = swarm_engine().await;
        let contactor_task = tool_json(
            &engine,
            "seat-contactor",
            "create_task",
            json!({"name": "c1"}),
        )
        .await;
        let analyst_task = tool_json(
            &engine,
            "seat-analyst",
            "create_task",
            json!({"name": "a1"}),
        )
        .await;
        let workflow = tool_json(
            &engine,
            "seat-manager",
            "assign_task",
            json!({"assignee":"contactor","name":"wf1","idempotency_key":"tool-list-assign"}),
        )
        .await;
        let wf_id = workflow["task"]["task_id"].as_str().unwrap().to_string();
        tool_json(
            &engine,
            "seat-contactor",
            "start_task",
            json!({"task_id": wf_id, "idempotency_key": "tool-list-start"}),
        )
        .await;

        // The manager reads and lists tasks of managed seats (incl. IN_WORK):
        // the Visible scope covers workflow tasks, target_seat — plain ones.
        let listed = tool_json(
            &engine,
            "seat-manager",
            "list_tasks",
            json!({"scope": "visible"}),
        )
        .await;
        assert!(
            listed["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["task_id"] == wf_id),
            "{listed}"
        );
        let per_seat_contactor = tool_json(
            &engine,
            "seat-manager",
            "list_tasks",
            json!({"target_seat": "seat-contactor"}),
        )
        .await;
        let per_seat_ids: Vec<&str> = per_seat_contactor["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["task_id"].as_str())
            .collect();
        assert!(
            per_seat_ids.contains(&contactor_task["task_id"].as_str().unwrap()),
            "{per_seat_ids:?}"
        );
        assert!(per_seat_ids.contains(&wf_id.as_str()), "{per_seat_ids:?}");
        let per_seat_analyst = tool_json(
            &engine,
            "seat-manager",
            "list_tasks",
            json!({"target_seat": "seat-analyst"}),
        )
        .await;
        assert_eq!(per_seat_analyst["count"], 1);

        // The manager deletes a managed seat's plain task; workflow — no
        // (event history), the owner deletes its own — yes.
        let deleted = tool_json(
            &engine,
            "seat-manager",
            "delete_task",
            json!({"task_id": analyst_task["task_id"]}),
        )
        .await;
        assert_eq!(deleted["success"], true);
        let workflow_delete = call_tool(
            &engine,
            "seat-manager",
            "delete_task",
            &json!({"task_id": wf_id}),
            &tokio::sync::broadcast::channel::<Value>(8).0,
            tool_policy(),
        )
        .await
        .unwrap_err();
        assert_eq!(workflow_delete["kind"], "invalid_input");
        let still_there = tool_json(
            &engine,
            "seat-contactor",
            "get_task",
            json!({"task_id": wf_id}),
        )
        .await;
        assert_eq!(still_there["success"], true);
        let owner_deleted = tool_json(
            &engine,
            "seat-contactor",
            "delete_task",
            json!({"task_id": contactor_task["task_id"]}),
        )
        .await;
        assert_eq!(owner_deleted["success"], true);
    }
}

#[cfg(test)]
mod attempt_admission_tests {
    use super::*;
    use base64::Engine;
    use hmac::Mac;

    #[test]
    fn ticket_has_fixed_scope_and_signed_original_segment() {
        // SAFETY: no other test accesses this distinct variable.
        unsafe {
            std::env::set_var(
                "SLC_ATTEMPT_SIGNING_SECRET",
                "test-signing-secret-at-least-thirty-two-chars",
            )
        };
        let record = json!({"attempt_id":"a", "task_id":"t", "assignee":"worker",
            "profile":"https://hermes/worker", "queue_ready_event_id":"ready",
            "payload_sha256":"f".repeat(64), "transport_key":"wake", "attempt_no":1,
            "issued_at":10, "expires_at":310});
        let ticket = attempt_ticket(&record).unwrap();
        let (segment, signature) = ticket.split_once('.').unwrap();
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(segment)
            .unwrap();
        let raw = String::from_utf8(bytes).unwrap();
        assert!(raw.starts_with("{\"v\":1,\"aud\":\"Hermes workflow\",\"attempt_id\":\"a\""));
        let payload: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(payload["payload_sha256"], "f".repeat(64));
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(
            b"test-signing-secret-at-least-thirty-two-chars",
        )
        .unwrap();
        mac.update(b"slc-attempt-v1.");
        mac.update(segment.as_bytes());
        mac.verify_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(signature)
                .unwrap(),
        )
        .unwrap();
        unsafe { std::env::remove_var("SLC_ATTEMPT_SIGNING_SECRET") };
    }

    #[test]
    fn registry_tuple_rejects_unknown_pending_and_wrong_status() {
        let reservation = json!({"attempt_id":"attempt-1","task_id":"task-1","assignee":"worker",
            "profile":"worker","queue_ready_event_id":"ready-1","payload_sha256":"f".repeat(64),
            "transport_key":"wake-1","attempt_no":1});
        let mut observed = reservation.clone();
        observed["run_id"] = json!("run-1");
        observed["status"] = json!("held");
        observed["active"] = json!(true);
        assert!(hermes_exact_tuple(
            &reservation,
            &observed,
            "run-1",
            "held",
            true
        ));
        observed["status"] = json!("pending");
        assert!(!hermes_exact_tuple(
            &reservation,
            &observed,
            "run-1",
            "held",
            true
        ));
        observed["status"] = json!("unknown");
        assert!(!hermes_exact_tuple(
            &reservation,
            &observed,
            "run-1",
            "held",
            true
        ));
        observed["status"] = json!("held");
        observed["active"] = json!(false);
        assert!(!hermes_exact_tuple(
            &reservation,
            &observed,
            "run-1",
            "held",
            true
        ));
        observed["active"] = json!(true);
        observed["payload_sha256"] = json!("0".repeat(64));
        assert!(!hermes_exact_tuple(
            &reservation,
            &observed,
            "run-1",
            "held",
            true
        ));
        assert!(
            !ADMISSION_READY,
            "Hermes abort/fence and ingress contracts are not ready"
        );
    }

    #[test]
    fn aborted_receipt_requires_exact_tuple_and_durable_no_run_proof() {
        let reservation = json!({"attempt_id":"a1","task_id":"task-1","assignee":"worker",
            "profile":"worker","queue_ready_event_id":"ready-1","payload_sha256":"f".repeat(64),
            "transport_key":"wake-1","attempt_no":1,"expires_at":1});
        let mut observed = reservation.clone();
        observed["status"] = json!("aborted");
        observed["active"] = json!(false);
        observed["run_id"] = Value::Null;
        observed["aborted"] = json!(true);
        observed["abort_receipt"] = json!("persisted-proof");
        assert_eq!(
            hermes_abort_receipt(&reservation, &observed),
            Some("persisted-proof")
        );
        for (field, replacement) in [
            ("attempt_no", json!(2)),
            ("profile", json!("other")),
            ("run_id", json!("run-1")),
            ("active", json!(true)),
            ("status", json!("unknown")),
            ("aborted", json!(false)),
            ("abort_receipt", json!("")),
        ] {
            let mut altered = observed.clone();
            altered[field] = replacement;
            assert!(
                hermes_abort_receipt(&reservation, &altered).is_none(),
                "{field}"
            );
        }
        let mut absent = observed;
        absent.as_object_mut().unwrap().remove("run_id");
        assert!(hermes_abort_receipt(&reservation, &absent).is_none());
    }

    #[test]
    fn protected_finalize_requires_every_exact_terminal_attempt() {
        let mut reservation = json!({"attempt_id":"a1","task_id":"task-1","assignee":"worker",
            "profile":"worker","queue_ready_event_id":"ready-1","payload_sha256":"f".repeat(64),
            "transport_key":"wake-1","attempt_no":1,"bound_run_id":"run-1",
            "start_event_id":"attempt_started_a1"});
        let mut observed = reservation.clone();
        observed["run_id"] = json!("run-1");
        observed["status"] = json!("cancelled");
        observed["active"] = json!(false);
        assert!(attempt_terminal_proof(&reservation, &observed));
        for (field, value) in [
            ("status", json!("completed")),
            ("status", json!("failed")),
            ("status", json!("held")),
            ("active", json!(true)),
            ("run_id", json!("run-2")),
            ("profile", json!("other")),
        ] {
            let mut changed = observed.clone();
            changed[field] = value;
            assert!(!attempt_terminal_proof(&reservation, &changed), "{field}");
        }
        reservation
            .as_object_mut()
            .unwrap()
            .remove("start_event_id");
        assert!(!attempt_terminal_proof(&reservation, &observed));
        reservation.as_object_mut().unwrap().remove("bound_run_id");
        reservation["abort_receipt"] = json!({"attempt_id":"a1","task_id":"task-1",
            "assignee":"worker","profile":"worker","queue_ready_event_id":"ready-1",
            "payload_sha256":"f".repeat(64),"transport_key":"wake-1","attempt_no":1,
            "run_id":null,"status":"aborted","active":false,"aborted":true,
            "abort_receipt":"durable-receipt"});
        observed["run_id"] = Value::Null;
        observed["status"] = json!("aborted");
        observed["active"] = json!(false);
        observed["aborted"] = json!(true);
        observed["abort_receipt"] = json!("durable-receipt");
        assert!(attempt_terminal_proof(&reservation, &observed));
        observed["abort_receipt"] = json!("different");
        assert!(!attempt_terminal_proof(&reservation, &observed));
        observed["abort_receipt"] = json!("durable-receipt");
        observed["run_id"] = json!("run-1");
        assert!(!attempt_terminal_proof(&reservation, &observed));
    }

    #[tokio::test]
    async fn hermes_abort_requires_independent_matching_get_and_rejects_conflict() {
        use axum::{
            extract::Path,
            routing::{get, post},
        };
        let reservation = json!({"attempt_id":"attempt-1","task_id":"task-1","assignee":"worker",
            "profile":"worker","queue_ready_event_id":"ready-1","payload_sha256":"f".repeat(64),
            "transport_key":"wake-1","attempt_no":1,"issued_at":1,"expires_at":2});
        let mut receipt = reservation.clone();
        receipt["run_id"] = Value::Null;
        receipt["status"] = json!("aborted");
        receipt["active"] = json!(false);
        receipt["aborted"] = json!(true);
        receipt["abort_receipt"] = json!("durable-proof");
        for (post_status, get_status, change_get, succeeds) in [
            (StatusCode::OK, StatusCode::OK, false, true),
            (StatusCode::CONFLICT, StatusCode::OK, false, false),
            (StatusCode::OK, StatusCode::NOT_FOUND, false, false),
            (StatusCode::OK, StatusCode::OK, true, false),
        ] {
            let mut post_body = receipt.clone();
            post_body["diagnostic"] = json!("abort response");
            let mut get_body = receipt.clone();
            get_body["diagnostic"] = json!("registry response");
            if change_get {
                get_body["abort_receipt"] = json!("other-proof");
            }
            let app = Router::new()
                .route(
                    "/v1/workflow-attempts/{attempt_id}/abort",
                    post(
                        move |Path(id): Path<String>,
                              headers: axum::http::HeaderMap,
                              Json(body): Json<Value>| {
                            let body_response = post_body.clone();
                            async move {
                                assert_eq!(id, "attempt-1");
                                assert_eq!(
                                    headers[axum::http::header::AUTHORIZATION],
                                    "Bearer test-service-key"
                                );
                                assert_eq!(body["ticket"], "signed-ticket");
                                (post_status, Json(body_response))
                            }
                        },
                    ),
                )
                .route(
                    "/v1/workflow-attempts/{attempt_id}",
                    get(move |Path(id): Path<String>| {
                        let body_response = get_body.clone();
                        async move {
                            assert_eq!(id, "attempt-1");
                            (get_status, Json(body_response))
                        }
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let endpoint =
                reqwest::Url::parse(&format!("http://{address}/v1/workflow-attempts/attempt-1"))
                    .unwrap();
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(2))
                .build()
                .unwrap();
            let result = hermes_abort_with_client(
                &reservation,
                "signed-ticket",
                &client,
                endpoint,
                "test-service-key",
            )
            .await;
            assert_eq!(result.is_ok(), succeeds);
            server.abort();
        }
    }

    #[test]
    fn readiness_fields_and_urls_fail_closed() {
        let mut hermes = json!({"profile":"junior", "protected":true,
            "workflow_admission_enabled":true, "generic_runs_denied":true});
        let fields = [
            "protected",
            "workflow_admission_enabled",
            "generic_runs_denied",
        ];
        assert!(readiness_fields(&hermes, "junior", &fields));
        // This is only *current* readiness, not an all-attempt finalization
        // certificate. A historical task without protected_generation can
        // have ticketless runs, and two registries can return the same fields.
        let historical_task = json!({"workflow_generation":"existing-generation"});
        assert!(historical_task.get("protected_generation").is_none());
        for missing_proof in [
            "installation_id",
            "protected_epoch",
            "accepted_signing_keyset",
            "durable_registry_id",
        ] {
            assert!(hermes.get(missing_proof).is_none(), "{missing_proof}");
        }
        hermes["profile"] = json!("senior");
        assert!(!readiness_fields(&hermes, "junior", &fields));
        hermes["profile"] = json!("junior");
        hermes["generic_runs_denied"] = json!(false);
        assert!(!readiness_fields(&hermes, "junior", &fields));
        assert!(
            service_url(
                "http://example.org",
                "p/junior/v1/workflow-profile/readiness"
            )
            .is_none()
        );
        assert!(service_url("https://username:password@example.org", "v1/readiness").is_none());
        assert!(
            service_url("http://localhost:1234/p/junior/", "v1/readiness")
                .unwrap()
                .path()
                .ends_with("/p/junior/v1/readiness")
        );
    }

    #[test]
    fn missing_server_credentials_do_not_fall_back_to_seat_headers() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("x-seat-id", "seat-manager".parse().unwrap());
        assert!(!attempt_auth(
            &headers,
            "SLC_ATTEMPT_TEST_MISSING_SERVICE_TOKEN"
        ));
        assert!(!attempt_auth(&headers, "SLC_ATTEMPT_FINALIZE_TOKEN"));
    }
}

/// Shutdown-path regression tests: the roy1 deploy on 2026-09-15 showed systemd
/// escalating from SIGTERM to SIGKILL (`stop-sigterm timed out. Killing.`) after
/// `TimeoutStopSec=1m30s`, with the SIGKILL landing while the vault snapshot was
/// still running. These tests pin the bounded drain that replaced the unbounded
/// `with_graceful_shutdown(...).await`.
#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use futures::StreamExt as _;
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};

    type ServeTask = tokio::task::JoinHandle<std::io::Result<()>>;

    /// A route shaped like `/sse`: one event up front (the real endpoint also
    /// sends `endpoint` first — hyper only flushes the response head once the
    /// body has produced something), then a body that never ends on its own.
    /// The client therefore holds an established, live connection open.
    async fn endless_stream() -> axum::response::Response {
        let opening = futures::stream::once(async {
            Ok::<Event, std::convert::Infallible>(
                Event::default().event("endpoint").data("/messages"),
            )
        });
        Sse::new(opening.chain(futures::stream::pending())).into_response()
    }

    /// A real axum server on an ephemeral port, plus the trigger that arms its
    /// graceful shutdown — the same wiring `run` uses (including the spawn).
    async fn spawn_test_server() -> (SocketAddr, tokio::sync::oneshot::Sender<()>, ServeTask) {
        let app = Router::new().route("/sse", get(endless_stream));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (arm, armed) = tokio::sync::oneshot::channel::<()>();
        let serve = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = armed.await;
            })
            .into_future();
        (addr, arm, tokio::spawn(serve))
    }

    /// The shutdown defect in one test: with an established SSE stream open, the
    /// drain must still finish inside its bound (it used to wait forever, so
    /// systemd SIGKILLed the process mid-snapshot). Bounds on the client calls
    /// turn a regression into a failure message instead of a hanging suite.
    #[tokio::test]
    async fn shutdown_with_an_open_sse_stream_is_bounded() {
        let (addr, arm, server) = spawn_test_server().await;
        // The client opens the stream and keeps it open.
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            reqwest::Client::new()
                .get(format!("http://{addr}/sse"))
                .send(),
        )
        .await
        .expect("the SSE response head must arrive")
        .expect("SSE connect");
        assert_eq!(response.status(), 200, "the stream must be established");
        let mut body = response.bytes_stream();
        let first = tokio::time::timeout(Duration::from_secs(10), body.next())
            .await
            .expect("the opening SSE event must arrive")
            .expect("the stream must yield an event")
            .expect("the stream must not fail");
        assert!(
            String::from_utf8_lossy(&first).contains("endpoint"),
            "the live stream must be the one under test"
        );

        let grace = Duration::from_millis(300);
        let started = Instant::now();
        let drained = tokio::time::timeout(
            Duration::from_secs(30),
            await_bounded_shutdown(server, std::future::ready(()), grace, arm),
        )
        .await
        .expect("the bounded drain must return on its own")
        .expect("the drain must not fail");
        let elapsed = started.elapsed();

        assert!(
            !drained,
            "a held-open SSE stream cannot drain, so the bound must be reported as exceeded"
        );
        assert!(
            elapsed >= grace,
            "the drain must get its full grace window: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "the drain must be bounded instead of waiting for the stream: {elapsed:?}"
        );

        // The accept loop is gone (the process exits right after in `run`), so
        // no new connection is served: the abandoned stream cannot be revived.
        let refused = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match tokio::net::TcpStream::connect(addr).await {
                    Err(_) => break,
                    Ok(_) => tokio::task::yield_now().await,
                }
            }
        })
        .await;
        assert!(
            refused.is_ok(),
            "the listener must stop accepting once the bound elapses"
        );
    }

    #[tokio::test]
    async fn shutdown_without_open_connections_stays_graceful() {
        let (_addr, arm, server) = spawn_test_server().await;
        let started = Instant::now();
        let drained =
            await_bounded_shutdown(server, std::future::ready(()), Duration::from_secs(10), arm)
                .await
                .expect("bounded shutdown");
        assert!(
            drained,
            "an idle server must drain gracefully — the bound is not the normal path"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "an idle drain must not wait for the bound: {:?}",
            started.elapsed()
        );
    }

    /// A zero/invalid override must not be able to disable the bound.
    #[test]
    fn shutdown_durations_reject_zero_and_garbage() {
        let fallback = Duration::from_secs(7);
        // SAFETY: single-threaded test process for this variable (no other test
        // reads it), and the previous value is restored below.
        unsafe { std::env::set_var("SLC_TEST_SHUTDOWN_SECS", "0") };
        assert_eq!(env_duration("SLC_TEST_SHUTDOWN_SECS", fallback), fallback);
        unsafe { std::env::set_var("SLC_TEST_SHUTDOWN_SECS", "soon") };
        assert_eq!(env_duration("SLC_TEST_SHUTDOWN_SECS", fallback), fallback);
        unsafe { std::env::set_var("SLC_TEST_SHUTDOWN_SECS", " 42 ") };
        assert_eq!(
            env_duration("SLC_TEST_SHUTDOWN_SECS", fallback),
            Duration::from_secs(42)
        );
        unsafe { std::env::remove_var("SLC_TEST_SHUTDOWN_SECS") };
    }
}
