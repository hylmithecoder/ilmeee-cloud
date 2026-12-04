//! Cloud-only settings, read from the environment. The realtime server's own
//! settings (`ILMEEE_RT_TOKEN`, `RT_*`, `HOST`, `PORT`) are read by
//! `ilmeee_realtime::Config::from_env` and documented in the engine repo.

use std::time::Duration;

#[derive(Clone, Debug)]
pub struct R2Settings {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub bucket: String,
    /// Full endpoint URL; default `https://<account>.r2.cloudflarestorage.com`.
    /// Set for an EU-jurisdiction bucket (`…eu.r2.cloudflarestorage.com`) or a
    /// local S3-compatible store in development.
    pub endpoint: String,
    /// Key prefix inside the bucket, e.g. `ilmeee/` (empty = bucket root).
    pub prefix: String,
}

#[derive(Clone, Debug)]
pub struct DriveSettings {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    /// Folder to put backups in. Empty = a folder named `folder_name` that the
    /// server creates itself (the `drive.file` scope only sees its own files).
    pub folder_id: String,
    pub folder_name: String,
    /// Development only: base URL of a fake Drive/OAuth server.
    pub endpoint: String,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub r2: Option<R2Settings>,
    /// Drive values from the environment, possibly incomplete: the dashboard
    /// can supply the rest (drive_auth.rs). Complete = `drive_from_env()`.
    pub drive_env: DriveSettings,
    /// Dashboard password; empty = dashboard off.
    pub admin_password: String,
    /// Scheduled backups; zero = only on demand from the dashboard.
    pub backup_interval: Duration,
    /// Backups kept per kind (state) / per workspace (full exports).
    pub backup_keep: usize,
    /// Export changed workspaces (scene + project files) to Google Drive.
    pub drive_full_exports: bool,
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_default().trim().to_string()
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

impl Settings {
    pub fn from_env() -> Self {
        let r2 = {
            let account_id = var("R2_ACCOUNT_ID");
            let endpoint = match var("R2_ENDPOINT") {
                e if !e.is_empty() => e,
                _ if !account_id.is_empty() => {
                    format!("https://{account_id}.r2.cloudflarestorage.com")
                }
                _ => String::new(),
            };
            let s = R2Settings {
                access_key_id: var("R2_ACCESS_KEY_ID"),
                secret_access_key: var("R2_SECRET_ACCESS_KEY"),
                bucket: var("R2_BUCKET"),
                endpoint,
                prefix: normalize_prefix(&var("R2_PREFIX")),
            };
            (!s.endpoint.is_empty()
                && !s.access_key_id.is_empty()
                && !s.secret_access_key.is_empty()
                && !s.bucket.is_empty())
            .then_some(s)
        };
        let drive = DriveSettings {
            client_id: var("GDRIVE_CLIENT_ID"),
            client_secret: var("GDRIVE_CLIENT_SECRET"),
            refresh_token: var("GDRIVE_REFRESH_TOKEN"),
            folder_id: var("GDRIVE_FOLDER_ID"),
            folder_name: match var("GDRIVE_FOLDER_NAME") {
                n if n.is_empty() => "Ilmeee Cloud Backups".into(),
                n => n,
            },
            endpoint: var("GDRIVE_ENDPOINT"),
        };
        Self {
            r2,
            drive_env: drive,
            admin_password: var("ADMIN_PASSWORD"),
            backup_interval: Duration::from_secs(num::<u64>("BACKUP_INTERVAL_HOURS", 24) * 3600),
            backup_keep: num("BACKUP_KEEP", 7usize).max(1),
            drive_full_exports: num("BACKUP_DRIVE_FULL", 1u8) != 0,
        }
    }
}

impl DriveSettings {
    pub fn complete(&self) -> bool {
        !self.client_id.is_empty()
            && !self.client_secret.is_empty()
            && !self.refresh_token.is_empty()
    }
}

/// `""` stays empty; anything else ends with exactly one `/`.
pub fn normalize_prefix(p: &str) -> String {
    let p = p.trim().trim_matches('/');
    if p.is_empty() {
        String::new()
    } else {
        format!("{p}/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes() {
        assert_eq!(normalize_prefix(""), "");
        assert_eq!(normalize_prefix("/"), "");
        assert_eq!(normalize_prefix("ilmeee"), "ilmeee/");
        assert_eq!(normalize_prefix("/a/b/"), "a/b/");
    }
}
