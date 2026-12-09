//! Admin dashboard at `/admin` (password `ADMIN_PASSWORD`).
//!
//!   GET  /admin                 the page (dashboard/index.html, embedded)
//!   POST /admin/login           {password} → session cookie (12 h)
//!   POST /admin/logout
//!   GET  /admin/api/overview    server, storage and backup status
//!   GET  /admin/api/rooms       workspaces (same data as GET /rooms)
//!   GET  /admin/api/backups     backups in R2 and Google Drive
//!   POST /admin/api/backups     {kind: "state" | "scheduled" | "workspace", room?}
//!   GET  /admin/api/drive       Google Drive login status + redirect URI to register
//!   POST /admin/api/drive/client      {client_id, client_secret}
//!   POST /admin/api/drive/connect     → {url} (Google consent page)
//!   POST /admin/api/drive/disconnect
//!   GET  /admin/drive/callback  Google's redirect (guarded by `state`, see drive_auth.rs)
//!
//! Sessions live in memory (a restart logs you out). POSTs need the
//! `X-Ilmeee-Admin: 1` header on top of the SameSite=Strict cookie.

use axum::Router;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Json, Response};
use axum::routing::{get, post};
use ilmeee_realtime::AppState;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::backup::{Backups, Job};
use crate::drive_auth::DriveAuth;
use crate::r2::R2;

const PAGE: &str = include_str!("../dashboard/index.html");
const COOKIE: &str = "ilmeee_admin";
const SESSION_TTL: Duration = Duration::from_secs(12 * 3600);

pub struct Dashboard {
    pub app: Arc<AppState>,
    pub r2: Option<Arc<R2>>,
    pub backups: Arc<Backups>,
    pub drive_auth: Arc<DriveAuth>,
    pub password: String,
    pub backup_interval_hours: u64,
    pub backup_keep: usize,
    sessions: Mutex<HashMap<String, Instant>>,
}

impl Dashboard {
    pub fn new(
        app: Arc<AppState>,
        r2: Option<Arc<R2>>,
        backups: Arc<Backups>,
        drive_auth: Arc<DriveAuth>,
        password: String,
        backup_interval_hours: u64,
        backup_keep: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            app,
            r2,
            backups,
            drive_auth,
            password,
            backup_interval_hours,
            backup_keep,
            sessions: Mutex::new(HashMap::new()),
        })
    }

    fn sessions(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instant>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn authed(&self, headers: &HeaderMap) -> bool {
        let Some(sid) = cookie(headers, COOKIE) else {
            return false;
        };
        let mut s = self.sessions();
        let now = Instant::now();
        s.retain(|_, exp| *exp > now);
        s.contains_key(&sid)
    }
}

pub fn routes(d: Arc<Dashboard>) -> Router {
    Router::new()
        .route("/admin", get(page))
        .route("/admin/", get(page))
        .route("/admin/login", post(login))
        .route("/admin/logout", post(logout))
        .route("/admin/api/overview", get(overview))
        .route("/admin/api/rooms", get(rooms))
        .route("/admin/api/backups", get(list_backups).post(start_backup))
        .route("/admin/api/drive", get(drive_status))
        .route("/admin/api/drive/client", post(drive_client))
        .route("/admin/api/drive/connect", post(drive_connect))
        .route("/admin/api/drive/disconnect", post(drive_disconnect))
        .route("/admin/drive/callback", get(drive_callback))
        .with_state(d)
}

fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|kv| kv.trim().split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.to_string())
}

fn err(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({"error": msg}))).into_response()
}

#[allow(clippy::result_large_err)]
fn guard(d: &Dashboard, headers: &HeaderMap, write: bool) -> Result<(), Response> {
    if !d.authed(headers) {
        return Err(err(StatusCode::UNAUTHORIZED, "login required"));
    }
    if write && headers.get("x-ilmeee-admin").and_then(|v| v.to_str().ok()) != Some("1") {
        return Err(err(StatusCode::FORBIDDEN, "missing X-Ilmeee-Admin header"));
    }
    Ok(())
}

async fn page() -> Response {
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_FRAME_OPTIONS, "DENY"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' data:",
            ),
        ],
        Html(PAGE),
    )
        .into_response()
}

/// Compares through SHA-256 digests so the time does not depend on where the
/// strings first differ (or on their lengths).
fn password_ok(given: &str, expected: &str) -> bool {
    let a = Sha256::digest(given.as_bytes());
    let b = Sha256::digest(expected.as_bytes());
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

#[derive(Deserialize)]
struct Login {
    password: String,
}

async fn login(State(d): State<Arc<Dashboard>>, Json(l): Json<Login>) -> Response {
    if !password_ok(&l.password, &d.password) {
        tokio::time::sleep(Duration::from_millis(800)).await; // slows down guessing
        tracing::warn!("dashboard: wrong password");
        return err(StatusCode::UNAUTHORIZED, "wrong password");
    }
    let sid = hex::encode(rand::random::<[u8; 32]>());
    d.sessions()
        .insert(sid.clone(), Instant::now() + SESSION_TTL);
    let c = format!(
        "{COOKIE}={sid}; Path=/admin; HttpOnly; Secure; SameSite=Strict; Max-Age={}",
        SESSION_TTL.as_secs()
    );
    let mut resp = Json(json!({"ok": true})).into_response();
    if let Ok(v) = HeaderValue::from_str(&c) {
        resp.headers_mut().insert(header::SET_COOKIE, v);
    }
    resp
}

async fn logout(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Some(sid) = cookie(&headers, COOKIE) {
        d.sessions().remove(&sid);
    }
    let mut resp = Json(json!({"ok": true})).into_response();
    resp.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_static(
            "ilmeee_admin=; Path=/admin; HttpOnly; Secure; SameSite=Strict; Max-Age=0",
        ),
    );
    resp
}

async fn overview(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, false) {
        return r;
    }
    let app = &d.app;
    let cfg = &app.cfg;
    let storage = match (&d.r2, app.files()) {
        (Some(r2), Some(store)) => json!({
            "backend": "r2",
            "bucket": r2.bucket(),
            "blobs": r2.blob_count(),
            "bytes": store.used_bytes(),
            "budget_bytes": cfg.max_storage_bytes,
        }),
        (None, Some(store)) => json!({
            "backend": "disk",
            "bytes": store.used_bytes(),
            "budget_bytes": cfg.max_storage_bytes,
        }),
        _ => json!({"backend": "off"}),
    };
    let st = d.backups.status();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "realtime_version": ilmeee_realtime::server::VERSION,
        "uptime_secs": app.uptime_secs(),
        "rooms": app.room_count(),
        "peers": app.peer_count(),
        "voice": app.voice_count(),
        "token_set": !cfg.token.is_empty(),
        "file_uploads": cfg.store_blobs,
        "limits": {
            "max_rooms": cfg.max_rooms,
            "max_peers_per_room": cfg.max_peers_per_room,
            "max_voice_per_room": cfg.max_voice_per_room,
            "chat_history": cfg.chat_history,
            "max_file_bytes": cfg.max_blob_bytes,
            "max_project_bytes": cfg.max_project_bytes,
            "room_ttl_secs": cfg.room_ttl.as_secs(),
        },
        "storage": storage,
        "backup": {
            "r2": d.r2.is_some(),
            "drive": d.backups.drive_configured(),
            "interval_hours": d.backup_interval_hours,
            "keep": d.backup_keep,
            "running": st.running,
            "last_run_unix": st.last_run_unix,
            "next_run_unix": d.backups.next_run_unix(),
            "history": st.history.iter().take(20).collect::<Vec<_>>(),
        },
    }))
    .into_response()
}

async fn rooms(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, false) {
        return r;
    }
    let exported = d.backups.status().exported_at;
    let list: Vec<Value> = d
        .app
        .rooms_overview()
        .into_iter()
        .map(|mut r| {
            let name = r
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if let Some(o) = r.as_object_mut() {
                o.insert("last_export_unix".into(), json!(exported.get(&name)));
            }
            r
        })
        .collect();
    Json(json!({"rooms": list})).into_response()
}

async fn list_backups(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, false) {
        return r;
    }
    Json(d.backups.listing().await).into_response()
}

#[derive(Deserialize)]
struct StartBackup {
    kind: String,
    #[serde(default)]
    room: Option<String>,
}

async fn start_backup(
    State(d): State<Arc<Dashboard>>,
    headers: HeaderMap,
    Json(b): Json<StartBackup>,
) -> Response {
    if let Err(r) = guard(&d, &headers, true) {
        return r;
    }
    let job = match (b.kind.as_str(), b.room) {
        ("state", _) => Job::State,
        ("scheduled", _) => Job::Scheduled,
        ("workspace", Some(room)) if ilmeee_realtime::protocol::valid_room(&room) => {
            if !d.backups.drive_configured() {
                return err(StatusCode::CONFLICT, "Google Drive is not configured");
            }
            Job::Workspace(room)
        }
        _ => {
            return err(
                StatusCode::BAD_REQUEST,
                "kind must be state, scheduled or workspace (+room)",
            );
        }
    };
    match d.backups.start(job) {
        Ok(()) => (StatusCode::ACCEPTED, Json(json!({"ok": true}))).into_response(),
        Err(e) => err(StatusCode::CONFLICT, &e),
    }
}

// ---- Google Drive login -----------------------------------------------------

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.split(',').next().unwrap_or(v).trim())
}

fn redirect_uri(d: &Dashboard, headers: &HeaderMap) -> Option<String> {
    let host = header_str(headers, "x-forwarded-host").or_else(|| header_str(headers, "host"));
    d.drive_auth
        .redirect_uri(header_str(headers, "x-forwarded-proto"), host)
}

async fn drive_status(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, false) {
        return r;
    }
    let mut v = serde_json::to_value(d.drive_auth.status()).unwrap_or_default();
    if let Some(o) = v.as_object_mut() {
        o.insert("redirect_uri".into(), json!(redirect_uri(&d, &headers)));
    }
    Json(v).into_response()
}

#[derive(Deserialize)]
struct DriveClient {
    client_id: String,
    client_secret: String,
}

async fn drive_client(
    State(d): State<Arc<Dashboard>>,
    headers: HeaderMap,
    Json(c): Json<DriveClient>,
) -> Response {
    if let Err(r) = guard(&d, &headers, true) {
        return r;
    }
    match d.drive_auth.set_client(&c.client_id, &c.client_secret) {
        Ok(()) => Json(json!({"ok": true})).into_response(),
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

async fn drive_connect(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, true) {
        return r;
    }
    let Some(redirect) = redirect_uri(&d, &headers) else {
        return err(
            StatusCode::BAD_REQUEST,
            "cannot tell this server's public URL; set PUBLIC_URL",
        );
    };
    match d.drive_auth.begin(&redirect) {
        Ok(url) => Json(json!({"url": url, "redirect_uri": redirect})).into_response(),
        Err(e) => err(StatusCode::CONFLICT, &e),
    }
}

async fn drive_disconnect(State(d): State<Arc<Dashboard>>, headers: HeaderMap) -> Response {
    if let Err(r) = guard(&d, &headers, true) {
        return r;
    }
    match d.drive_auth.disconnect().await {
        Ok(()) => Json(json!({"ok": true})).into_response(),
        Err(e) => err(StatusCode::CONFLICT, &e),
    }
}

#[derive(Deserialize)]
struct Callback {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

/// Back to the dashboard with the outcome in the URL (shown as a toast).
fn back_to_dashboard(result: Result<(), String>) -> Response {
    let msg: String = match &result {
        Ok(()) => String::new(),
        Err(e) => e.chars().take(200).collect(),
    };
    let params: Vec<(&str, &str)> = match result {
        Ok(()) => vec![("drive", "ok")],
        Err(_) => vec![("drive", "error"), ("msg", msg.as_str())],
    };
    let q = reqwest::Url::parse_with_params("http://x/admin", &params)
        .ok()
        .and_then(|u| u.query().map(str::to_string))
        .unwrap_or_else(|| "drive=error".into());
    let mut resp = StatusCode::SEE_OTHER.into_response();
    if let Ok(v) = HeaderValue::from_str(&format!("/admin?{q}")) {
        resp.headers_mut().insert(header::LOCATION, v);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// Google redirects here after consent. No session check (the cookie is
/// SameSite=Strict and this navigation comes from Google): `state` is the
/// proof that a logged-in admin started it.
async fn drive_callback(State(d): State<Arc<Dashboard>>, Query(c): Query<Callback>) -> Response {
    let Some(redirect) = c.state.as_deref().and_then(|s| d.drive_auth.take_state(s)) else {
        return back_to_dashboard(Err(
            "login expired or not started here; try Connect again".into()
        ));
    };
    if let Some(e) = c.error {
        return back_to_dashboard(Err(format!("Google: {e}")));
    }
    let Some(code) = c.code.filter(|c| !c.is_empty() && c.len() < 2048) else {
        return back_to_dashboard(Err("Google sent no code".into()));
    };
    back_to_dashboard(d.drive_auth.finish(&code, &redirect).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookies_and_passwords() {
        let mut h = HeaderMap::new();
        h.insert(
            header::COOKIE,
            HeaderValue::from_static("a=1; ilmeee_admin=abc; b=2"),
        );
        assert_eq!(cookie(&h, COOKIE).as_deref(), Some("abc"));
        assert_eq!(cookie(&h, "zzz"), None);
        assert!(password_ok("rahasia", "rahasia"));
        assert!(!password_ok("rahasia", "rahasiA"));
        assert!(!password_ok("", "x"));
    }
}
