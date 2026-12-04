//! Google Drive login from the dashboard (Google Drive → Connect).
//!
//! Drive is the optional second backup target; project files live in R2.
//! Instead of running `ilmeee-cloud drive-auth` on another computer and
//! pasting a refresh token into the environment, the admin clicks Connect:
//!
//!   POST /admin/api/drive/connect      (session + X-Ilmeee-Admin) → {url}
//!        browser → Google consent → GET /admin/drive/callback?code&state
//!        code → refresh token → RT_DATA_DIR/.drive-auth.json, Drive on
//!        (no restart)
//!   POST /admin/api/drive/disconnect   forget (and revoke) the token
//!   POST /admin/api/drive/client       {client_id, client_secret} when the
//!                                      environment does not set them
//!
//! The OAuth client must be type "Web application" with the redirect URI the
//! dashboard shows (`<public url>/admin/drive/callback`) — a "Desktop app"
//! client only accepts loopback redirects.
//!
//! The callback cannot use the session: the admin cookie is SameSite=Strict
//! and the request comes from accounts.google.com. It is guarded by `state`
//! instead: 32 random bytes, made by a logged-in session, single use, 10 min.
//!
//! Environment values win field by field (GDRIVE_CLIENT_ID / _SECRET /
//! _REFRESH_TOKEN); the file only fills what the environment leaves empty.
//! The file name starts with a dot so state backups (every `*.json` in the
//! data dir not starting with '.') never carry the token.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::backup::Backups;
use crate::drive::{self, Drive};
use crate::settings::DriveSettings;

pub const FILE_NAME: &str = ".drive-auth.json";
const STATE_TTL: Duration = Duration::from_secs(600);
const MAX_PENDING: usize = 16;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Stored {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub client_secret: String,
    #[serde(default)]
    pub refresh_token: String,
    #[serde(default)]
    pub connected_unix: u64,
}

pub struct DriveAuth {
    file: PathBuf,
    env: DriveSettings,
    stored: Mutex<Stored>,
    /// state -> (expires, redirect uri used for it)
    pending: Mutex<HashMap<String, (Instant, String)>>,
    backups: Arc<Backups>,
    /// Fixed public URL (`PUBLIC_URL`), else taken from the request.
    public_url: String,
}

#[derive(Debug, Serialize)]
pub struct DriveStatus {
    pub connected: bool,
    pub client_set: bool,
    /// "env", "dashboard" or "" — where the client id / secret come from.
    pub client_source: &'static str,
    /// "env", "dashboard" or "".
    pub token_source: &'static str,
    pub connected_unix: u64,
    pub folder_name: String,
}

/// `env` wins over `file` per field.
pub fn effective(env: &DriveSettings, file: &Stored) -> DriveSettings {
    let pick = |e: &str, f: &str| {
        if e.is_empty() {
            f.to_string()
        } else {
            e.to_string()
        }
    };
    DriveSettings {
        client_id: pick(&env.client_id, &file.client_id),
        client_secret: pick(&env.client_secret, &file.client_secret),
        refresh_token: pick(&env.refresh_token, &file.refresh_token),
        ..env.clone()
    }
}

impl DriveAuth {
    pub fn new(data_dir: PathBuf, env: DriveSettings, backups: Arc<Backups>) -> Arc<Self> {
        let file = data_dir.join(FILE_NAME);
        let stored = std::fs::read(&file)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        Arc::new(Self {
            file,
            env,
            stored: Mutex::new(stored),
            pending: Mutex::new(HashMap::new()),
            backups,
            public_url: std::env::var("PUBLIC_URL")
                .unwrap_or_default()
                .trim()
                .trim_end_matches('/')
                .to_string(),
        })
    }

    fn stored(&self) -> std::sync::MutexGuard<'_, Stored> {
        self.stored.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Complete settings (env + file), if Drive can be used.
    pub fn settings(&self) -> Option<DriveSettings> {
        let s = effective(&self.env, &self.stored());
        s.complete().then_some(s)
    }

    /// (Re)builds the Drive client for the backups from the current settings.
    pub fn apply(&self) {
        self.backups
            .set_drive(self.settings().map(|s| Arc::new(Drive::new(s))));
    }

    pub fn status(&self) -> DriveStatus {
        let st = self.stored();
        let src = |env: &str, file: &str| {
            if !env.is_empty() {
                "env"
            } else if !file.is_empty() {
                "dashboard"
            } else {
                ""
            }
        };
        let eff = effective(&self.env, &st);
        DriveStatus {
            connected: eff.complete(),
            client_set: !eff.client_id.is_empty() && !eff.client_secret.is_empty(),
            client_source: src(&self.env.client_id, &st.client_id),
            token_source: src(&self.env.refresh_token, &st.refresh_token),
            connected_unix: st.connected_unix,
            folder_name: self.env.folder_name.clone(),
        }
    }

    /// Writes the file privately (0600) via temp + rename.
    fn save(&self, s: &Stored) -> Result<(), String> {
        let tmp = self.file.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(s).map_err(|e| e.to_string())?;
        {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp).map_err(|e| e.to_string())?;
            f.write_all(&bytes).map_err(|e| e.to_string())?;
            f.sync_all().map_err(|e| e.to_string())?;
        }
        std::fs::rename(&tmp, &self.file).map_err(|e| e.to_string())
    }

    pub fn set_client(&self, id: &str, secret: &str) -> Result<(), String> {
        if !self.env.client_id.is_empty() || !self.env.client_secret.is_empty() {
            return Err("client id / secret come from the environment (GDRIVE_CLIENT_*)".into());
        }
        let (id, secret) = (id.trim(), secret.trim());
        if id.is_empty() || secret.is_empty() || id.len() > 256 || secret.len() > 256 {
            return Err("client id and secret are required".into());
        }
        let mut st = self.stored();
        let mut next = st.clone();
        if next.client_id != id {
            // A token belongs to the client that asked for it.
            next.refresh_token.clear();
            next.connected_unix = 0;
        }
        next.client_id = id.to_string();
        next.client_secret = secret.to_string();
        self.save(&next)?;
        *st = next;
        drop(st);
        self.apply();
        Ok(())
    }

    /// `<public url>/admin/drive/callback`; the public URL is `PUBLIC_URL` or
    /// what the request says (the tunnel sets X-Forwarded-Proto / Host).
    pub fn redirect_uri(&self, proto: Option<&str>, host: Option<&str>) -> Option<String> {
        let base = if !self.public_url.is_empty() {
            self.public_url.clone()
        } else {
            let host = host?.trim();
            if host.is_empty() || host.contains(['/', ' ', '@']) {
                return None;
            }
            let proto = match proto.map(str::trim) {
                Some("http") => "http",
                _ => "https",
            };
            format!("{proto}://{host}")
        };
        Some(format!("{base}/admin/drive/callback"))
    }

    /// Consent URL for a logged-in admin; remembers its state.
    pub fn begin(&self, redirect: &str) -> Result<String, String> {
        let s = effective(&self.env, &self.stored());
        if s.client_id.is_empty() || s.client_secret.is_empty() {
            return Err("set the OAuth client id and secret first".into());
        }
        let state = hex::encode(rand::random::<[u8; 32]>());
        {
            let mut p = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            p.retain(|_, (exp, _)| *exp > now);
            if p.len() >= MAX_PENDING {
                return Err("too many logins in progress; try again in a few minutes".into());
            }
            p.insert(state.clone(), (now + STATE_TTL, redirect.to_string()));
        }
        drive::consent_url(&s.client_id, redirect, &state)
    }

    /// Takes (single use) the redirect uri a valid `state` was made for.
    pub fn take_state(&self, state: &str) -> Option<String> {
        let mut p = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let (exp, redirect) = p.remove(state)?;
        (exp > Instant::now()).then_some(redirect)
    }

    /// The callback's code -> refresh token -> saved, Drive on.
    pub async fn finish(&self, code: &str, redirect: &str) -> Result<(), String> {
        let s = effective(&self.env, &self.stored());
        let token_url = if s.endpoint.is_empty() {
            drive::TOKEN_URL.to_string()
        } else {
            format!("{}/token", s.endpoint.trim_end_matches('/'))
        };
        let token =
            drive::exchange_code(&token_url, &s.client_id, &s.client_secret, code, redirect)
                .await?;
        {
            let mut st = self.stored();
            let mut next = st.clone();
            next.refresh_token = token;
            next.connected_unix = crate::backup::now_unix();
            self.save(&next)?;
            *st = next;
        }
        if !self.env.refresh_token.is_empty() {
            tracing::warn!(
                "Google Drive connected from the dashboard, but GDRIVE_REFRESH_TOKEN is set and wins"
            );
        }
        self.apply();
        tracing::info!("Google Drive connected from the dashboard");
        Ok(())
    }

    pub async fn disconnect(&self) -> Result<(), String> {
        if !self.env.refresh_token.is_empty() {
            return Err("the token comes from GDRIVE_REFRESH_TOKEN; remove it there".into());
        }
        let old = {
            let mut st = self.stored();
            let mut next = st.clone();
            let old = std::mem::take(&mut next.refresh_token);
            next.connected_unix = 0;
            self.save(&next)?;
            *st = next;
            old
        };
        self.apply();
        if !old.is_empty() {
            drive::revoke(&old).await;
        }
        tracing::info!("Google Drive disconnected from the dashboard");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env() -> DriveSettings {
        DriveSettings {
            client_id: String::new(),
            client_secret: String::new(),
            refresh_token: String::new(),
            folder_id: String::new(),
            folder_name: "Ilmeee Cloud Backups".into(),
            endpoint: String::new(),
        }
    }

    #[test]
    fn env_wins_per_field() {
        let file = Stored {
            client_id: "file-id".into(),
            client_secret: "file-secret".into(),
            refresh_token: "file-token".into(),
            connected_unix: 1,
        };
        let e = effective(&env(), &file);
        assert_eq!(e.client_id, "file-id");
        assert!(e.complete());
        let mut en = env();
        en.client_id = "env-id".into();
        let e = effective(&en, &file);
        assert_eq!(e.client_id, "env-id");
        assert_eq!(e.refresh_token, "file-token");
        assert!(!effective(&env(), &Stored::default()).complete());
    }

    #[test]
    fn token_file_never_in_state_backups() {
        // backup.rs packs `*.json` of the data dir that do not start with '.'.
        assert!(FILE_NAME.starts_with('.') && FILE_NAME.ends_with(".json"));
    }
}
