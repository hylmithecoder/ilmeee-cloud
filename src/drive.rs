//! Google Drive, for backups only (never live storage: Drive has rate limits).
//!
//! Auth: an OAuth client of the owner's Google Cloud project and a refresh
//! token for the `drive.file` scope (the server only ever sees files it
//! created). Two ways to get the token:
//!   - dashboard: Google Drive → Connect (client type "Web application", see
//!     drive_auth.rs); the token is kept in `RT_DATA_DIR/.drive-auth.json`;
//!   - `ilmeee-cloud drive-auth` on a computer with a browser (client type
//!     "Desktop app"), then `GDRIVE_REFRESH_TOKEN` on the server.

use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::settings::DriveSettings;

pub const SCOPE: &str = "https://www.googleapis.com/auth/drive.file";
pub const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const REVOKE_URL: &str = "https://oauth2.googleapis.com/revoke";
const GOOGLE_APIS: &str = "https://www.googleapis.com";
const FOLDER_MIME: &str = "application/vnd.google-apps.folder";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriveFile {
    pub id: String,
    pub name: String,
    #[serde(default, deserialize_with = "size_from_string")]
    pub size: u64,
    #[serde(default, rename = "createdTime")]
    pub created_time: String,
}

fn size_from_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    // Drive sends int64 fields as strings.
    let v = serde_json::Value::deserialize(d)?;
    Ok(match v {
        serde_json::Value::String(s) => s.parse().unwrap_or(0),
        serde_json::Value::Number(n) => n.as_u64().unwrap_or(0),
        _ => 0,
    })
}

struct Token {
    access: String,
    expires: Instant,
}

pub struct Drive {
    http: Client,
    token_url: String,
    api: String,
    upload_url: String,
    s: DriveSettings,
    token: Mutex<Option<Token>>,
    folder: Mutex<Option<String>>,
}

impl Drive {
    pub fn new(s: DriveSettings) -> Self {
        let folder = (!s.folder_id.is_empty()).then(|| s.folder_id.clone());
        // GDRIVE_ENDPOINT (development only) points everything at a fake server.
        let base = s.endpoint.trim_end_matches('/').to_string();
        let (token_url, root) = if base.is_empty() {
            (TOKEN_URL.to_string(), GOOGLE_APIS.to_string())
        } else {
            (format!("{base}/token"), base)
        };
        Self {
            token_url,
            api: format!("{root}/drive/v3"),
            upload_url: format!("{root}/upload/drive/v3/files"),
            http: Client::builder()
                .connect_timeout(Duration::from_secs(20))
                .build()
                .expect("http client"),
            s,
            token: Mutex::new(None),
            folder: Mutex::new(folder),
        }
    }

    async fn access_token(&self) -> Result<String, String> {
        let mut t = self.token.lock().await;
        if let Some(tok) = t.as_ref()
            && tok.expires > Instant::now() + Duration::from_secs(60)
        {
            return Ok(tok.access.clone());
        }
        #[derive(Deserialize)]
        struct Resp {
            access_token: String,
            expires_in: u64,
        }
        let resp = self
            .http
            .post(&self.token_url)
            .form(&[
                ("client_id", self.s.client_id.as_str()),
                ("client_secret", self.s.client_secret.as_str()),
                ("refresh_token", self.s.refresh_token.as_str()),
                ("grant_type", "refresh_token"),
            ])
            .send()
            .await
            .map_err(|e| format!("token request: {e}"))?;
        let r: Resp = ok_json(resp, "token refresh").await?;
        *t = Some(Token {
            access: r.access_token.clone(),
            expires: Instant::now() + Duration::from_secs(r.expires_in),
        });
        Ok(r.access_token)
    }

    /// The backup folder's id, creating the folder on first use.
    pub async fn folder_id(&self) -> Result<String, String> {
        let mut f = self.folder.lock().await;
        if let Some(id) = f.as_ref() {
            return Ok(id.clone());
        }
        let name = self.s.folder_name.replace('\'', "\\'");
        let q = format!("name = '{name}' and mimeType = '{FOLDER_MIME}' and trashed = false");
        let found = self.query(&q).await?;
        let id = match found.into_iter().next() {
            Some(folder) => folder.id,
            None => {
                let token = self.access_token().await?;
                let resp = self
                    .http
                    .post(format!("{}/files", self.api))
                    .bearer_auth(token)
                    .query(&[("fields", "id,name")])
                    .json(&json!({"name": self.s.folder_name, "mimeType": FOLDER_MIME}))
                    .send()
                    .await
                    .map_err(|e| format!("create folder: {e}"))?;
                let created: DriveFile = ok_json(resp, "create folder").await?;
                tracing::info!(id = %created.id, name = %self.s.folder_name, "created Drive backup folder");
                created.id
            }
        };
        *f = Some(id.clone());
        Ok(id)
    }

    async fn query(&self, q: &str) -> Result<Vec<DriveFile>, String> {
        #[derive(Deserialize)]
        struct Page {
            #[serde(default)]
            files: Vec<DriveFile>,
            #[serde(default, rename = "nextPageToken")]
            next: Option<String>,
        }
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let token = self.access_token().await?;
            let mut req = self
                .http
                .get(format!("{}/files", self.api))
                .bearer_auth(token)
                .query(&[
                    ("q", q),
                    ("fields", "nextPageToken,files(id,name,size,createdTime)"),
                    ("orderBy", "createdTime desc"),
                    ("pageSize", "1000"),
                    ("spaces", "drive"),
                ]);
            if let Some(p) = &page_token {
                req = req.query(&[("pageToken", p.as_str())]);
            }
            let resp = req.send().await.map_err(|e| format!("list: {e}"))?;
            let page: Page = ok_json(resp, "list files").await?;
            out.extend(page.files);
            match page.next {
                Some(n) => page_token = Some(n),
                None => break,
            }
        }
        Ok(out)
    }

    /// Backups in the folder, newest first.
    pub async fn list(&self) -> Result<Vec<DriveFile>, String> {
        let folder = self.folder_id().await?;
        self.query(&format!("'{folder}' in parents and trashed = false"))
            .await
    }

    /// Uploads a file into the backup folder (resumable session, one PUT, so
    /// multi-GB exports work without holding them in memory).
    pub async fn upload(&self, file: &Path, name: &str, mime: &str) -> Result<DriveFile, String> {
        let folder = self.folder_id().await?;
        let len = tokio::fs::metadata(file)
            .await
            .map_err(|e| format!("{}: {e}", file.display()))?
            .len();
        let token = self.access_token().await?;
        let start = self
            .http
            .post(&self.upload_url)
            .bearer_auth(&token)
            .query(&[
                ("uploadType", "resumable"),
                ("fields", "id,name,size,createdTime"),
            ])
            .header("X-Upload-Content-Type", mime)
            .header("X-Upload-Content-Length", len.to_string())
            .json(&json!({"name": name, "parents": [folder]}))
            .send()
            .await
            .map_err(|e| format!("start upload: {e}"))?;
        if !start.status().is_success() {
            return Err(http_err("start upload", start).await);
        }
        let session = start
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or("Drive gave no upload session")?
            .to_string();
        let f = tokio::fs::File::open(file)
            .await
            .map_err(|e| e.to_string())?;
        let body = reqwest::Body::wrap_stream(tokio_util::io::ReaderStream::new(f));
        let resp = self
            .http
            .put(&session)
            .header(reqwest::header::CONTENT_LENGTH, len.to_string())
            .header(reqwest::header::CONTENT_TYPE, mime)
            .body(body)
            .timeout(Duration::from_secs(6 * 3600))
            .send()
            .await
            .map_err(|e| format!("upload: {e}"))?;
        ok_json(resp, "upload").await
    }

    pub async fn delete(&self, id: &str) -> Result<(), String> {
        let token = self.access_token().await?;
        let resp = self
            .http
            .delete(format!("{}/files/{id}", self.api))
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| format!("delete: {e}"))?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(http_err("delete", resp).await)
        }
    }
}

async fn http_err(what: &str, resp: reqwest::Response) -> String {
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let mut body: String = body.chars().take(400).collect();
    if body.is_empty() {
        body = "(no body)".into();
    }
    format!("{what}: HTTP {status}: {body}")
}

async fn ok_json<T: for<'de> Deserialize<'de>>(
    resp: reqwest::Response,
    what: &str,
) -> Result<T, String> {
    if !resp.status().is_success() {
        return Err(http_err(what, resp).await);
    }
    resp.json::<T>().await.map_err(|e| format!("{what}: {e}"))
}

/// Google's consent page for `drive.file`, asking for a refresh token
/// (`access_type=offline`, `prompt=consent` so it is sent every time).
pub fn consent_url(client_id: &str, redirect: &str, state: &str) -> Result<String, String> {
    reqwest::Url::parse_with_params(
        AUTH_URL,
        &[
            ("client_id", client_id),
            ("redirect_uri", redirect),
            ("response_type", "code"),
            ("scope", SCOPE),
            ("access_type", "offline"),
            ("prompt", "consent"),
            ("state", state),
        ],
    )
    .map(|u| u.to_string())
    .map_err(|e| e.to_string())
}

/// Authorization code -> refresh token.
pub async fn exchange_code(
    token_url: &str,
    client_id: &str,
    client_secret: &str,
    code: &str,
    redirect: &str,
) -> Result<String, String> {
    #[derive(Deserialize)]
    struct Resp {
        refresh_token: Option<String>,
    }
    let resp = Client::new()
        .post(token_url)
        .form(&[
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("code", code),
            ("redirect_uri", redirect),
            ("grant_type", "authorization_code"),
        ])
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let r: Resp = ok_json(resp, "code exchange").await?;
    r.refresh_token.ok_or_else(|| {
        "Google tidak mengirim refresh token (hapus akses app di akun Google lalu ulangi)".into()
    })
}

/// Best effort: tells Google to forget the token (Disconnect).
pub async fn revoke(token: &str) {
    let _ = Client::new()
        .post(REVOKE_URL)
        .form(&[("token", token)])
        .timeout(Duration::from_secs(10))
        .send()
        .await;
}

/// `ilmeee-cloud drive-auth`: loopback OAuth flow that prints a refresh token.
/// Run it on a computer with a browser (not on the VPS).
pub async fn interactive_auth(client_id: &str, client_secret: &str) -> Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| e.to_string())?;
    let port = listener.local_addr().map_err(|e| e.to_string())?.port();
    let redirect = format!("http://127.0.0.1:{port}");
    let state = hex::encode(rand::random::<[u8; 16]>());
    let url = consent_url(client_id, &redirect, &state)?;
    println!("Buka URL ini di browser, login dengan akun Google tujuan backup:\n\n{url}\n");
    println!("Menunggu redirect di {redirect} ...");

    let code = loop {
        let (mut sock, _) = listener.accept().await.map_err(|e| e.to_string())?;
        let mut buf = vec![0u8; 8192];
        let n = sock.read(&mut buf).await.map_err(|e| e.to_string())?;
        let req = String::from_utf8_lossy(&buf[..n]);
        let path = req.split_whitespace().nth(1).unwrap_or("/");
        let parsed = reqwest::Url::parse(&format!("http://x{path}")).map_err(|e| e.to_string())?;
        let get = |k: &str| {
            parsed
                .query_pairs()
                .find(|(key, _)| key == k)
                .map(|(_, v)| v.into_owned())
        };
        let (msg, code) = match (get("code"), get("state"), get("error")) {
            (_, _, Some(err)) => (format!("Login gagal: {err}"), Err(err)),
            (Some(c), Some(s), _) if s == state => (
                "Berhasil. Tutup tab ini dan kembali ke terminal.".to_string(),
                Ok(c),
            ),
            _ => ("Menunggu...".to_string(), Err(String::new())),
        };
        let body = format!("<html><body><h3>{msg}</h3></body></html>");
        let _ = sock
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await;
        match code {
            Ok(c) => break c,
            Err(e) if !e.is_empty() => return Err(e),
            Err(_) => continue, // favicon etc.
        }
    };

    exchange_code(TOKEN_URL, client_id, client_secret, &code, &redirect).await
}
