//! Backups of the online workspaces.
//!
//! Two kinds:
//! - **state** (`state-<time>.tar.gz`): every room (`rooms/<room>.json`, the
//!   live scene) and every manifest (`manifests/<room>.json`). Small. Goes to
//!   R2 (`backups/state/`) and, when configured, Google Drive. Together with
//!   the blobs already in R2 this is enough to rebuild the server.
//! - **workspace** (`workspace-<room>-<time>.tar.gz`): one workspace as a
//!   usable project — `scene.json`, `manifest.json` and `project/<path>` for
//!   every published file. Goes to Google Drive only (R2 has the blobs).
//!
//! Scheduled runs (`BACKUP_INTERVAL_HOURS`) make a state backup and export the
//! workspaces that changed since their last export; the dashboard can start
//! either by hand. Only one backup runs at a time. `BACKUP_KEEP` newest are
//! kept (state: per target; workspace: per workspace).
//!
//! Bookkeeping lives in `<data dir>/.backup/` (a folder, so the realtime
//! server's room loader skips it).

use chrono::{TimeZone, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use ilmeee_realtime::AppState;
use ilmeee_realtime::files::Manifest;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::drive::Drive;
use crate::r2::R2;
use crate::settings::Settings;

const HISTORY: usize = 50;
const GZ: &str = "application/gzip";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub at_unix: u64,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room: Option<String>,
    pub name: String,
    pub bytes: u64,
    pub targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Status {
    pub last_run_unix: u64,
    pub running: bool,
    #[serde(default)]
    pub history: VecDeque<Entry>,
    /// room -> its `updated_unix` at the last successful export.
    #[serde(default)]
    pub exported: HashMap<String, u64>,
    /// room -> when that export finished.
    #[serde(default)]
    pub exported_at: HashMap<String, u64>,
}

#[derive(Debug, Clone)]
pub enum Job {
    /// State backup + export of changed workspaces (the schedule).
    Scheduled,
    /// State backup only.
    State,
    /// Export one workspace now, changed or not.
    Workspace(String),
}

pub struct Backups {
    app: Arc<AppState>,
    r2: Option<Arc<R2>>,
    /// Swapped by the dashboard's Connect / Disconnect (drive_auth.rs).
    drive: std::sync::RwLock<Option<Arc<Drive>>>,
    keep: usize,
    interval: Duration,
    full_exports: bool,
    dir: PathBuf,
    status: Mutex<Status>,
    gate: Arc<tokio::sync::Mutex<()>>,
}

pub fn now_unix() -> u64 {
    Utc::now().timestamp().max(0) as u64
}

fn stamp(unix: u64) -> String {
    Utc.timestamp_opt(unix as i64, 0)
        .single()
        .unwrap_or_default()
        .format("%Y%m%d-%H%M%S")
        .to_string()
}

impl Backups {
    pub fn new(
        app: Arc<AppState>,
        r2: Option<Arc<R2>>,
        drive: Option<Arc<Drive>>,
        settings: &Settings,
    ) -> Arc<Self> {
        let dir = app
            .cfg
            .data_dir
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("ilmeee-cloud"))
            .join(".backup");
        let _ = std::fs::create_dir_all(&dir);
        let mut status: Status = std::fs::read(dir.join("status.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        status.running = false;
        Arc::new(Self {
            app,
            r2,
            drive: std::sync::RwLock::new(drive),
            keep: settings.backup_keep,
            interval: settings.backup_interval,
            full_exports: settings.drive_full_exports,
            dir,
            status: Mutex::new(status),
            gate: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    pub fn drive(&self) -> Option<Arc<Drive>> {
        self.drive.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_drive(&self, drive: Option<Arc<Drive>>) {
        *self.drive.write().unwrap_or_else(|e| e.into_inner()) = drive;
    }

    pub fn drive_configured(&self) -> bool {
        self.drive().is_some()
    }

    pub fn status(&self) -> Status {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// When the scheduler runs next (0 = no schedule).
    pub fn next_run_unix(&self) -> u64 {
        if self.interval.is_zero() {
            return 0;
        }
        let last = self.status().last_run_unix;
        if last == 0 {
            now_unix()
        } else {
            last + self.interval.as_secs()
        }
    }

    fn save_status(&self) {
        let st = self.status();
        if let Ok(bytes) = serde_json::to_vec_pretty(&st) {
            let tmp = self.dir.join("status.json.tmp");
            if std::fs::write(&tmp, bytes).is_ok() {
                let _ = std::fs::rename(tmp, self.dir.join("status.json"));
            }
        }
    }

    fn record(&self, e: Entry) {
        match &e.error {
            Some(err) => {
                tracing::warn!(kind = %e.kind, room = ?e.room, error = %err, "backup failed")
            }
            None => {
                tracing::info!(kind = %e.kind, room = ?e.room, name = %e.name, bytes = e.bytes, targets = ?e.targets, "backup done")
            }
        }
        let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
        st.history.push_front(e);
        st.history.truncate(HISTORY);
    }

    /// Starts `job` in the background. Err if a backup is already running.
    pub fn start(self: &Arc<Self>, job: Job) -> Result<(), String> {
        let guard = self
            .gate
            .clone()
            .try_lock_owned()
            .map_err(|_| "a backup is already running".to_string())?;
        let me = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            me.run(job).await;
        });
        Ok(())
    }

    /// Runs `job` to the end. Callers hold `gate`.
    pub async fn run(self: &Arc<Self>, job: Job) {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .running = true;
        match &job {
            Job::Scheduled => {
                self.state_backup().await;
                if self.full_exports && self.drive_configured() {
                    for room in self.changed_rooms() {
                        self.export_workspace(&room).await;
                    }
                }
            }
            Job::State => self.state_backup().await,
            Job::Workspace(room) => self.export_workspace(room).await,
        }
        {
            let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
            st.running = false;
            if matches!(job, Job::Scheduled) {
                st.last_run_unix = now_unix();
            }
        }
        self.save_status();
    }

    /// Workspaces with project files or a scene that changed since their last export.
    fn changed_rooms(&self) -> Vec<String> {
        let exported = self.status().exported;
        self.app
            .rooms_overview()
            .into_iter()
            .filter_map(|r| {
                let name = r.get("name")?.as_str()?.to_string();
                let updated = r.get("updated_unix")?.as_u64()?;
                (exported.get(&name).copied().unwrap_or(0) < updated).then_some(name)
            })
            .collect()
    }

    /// Scheduler: runs `Job::Scheduled` every interval until the process ends.
    pub async fn schedule(self: Arc<Self>) {
        if self.interval.is_zero() {
            tracing::info!("scheduled backups off (BACKUP_INTERVAL_HOURS=0)");
            return;
        }
        // First run a few minutes after start, so a crash loop does not spam backups.
        let mut wait = self.next_run_unix().saturating_sub(now_unix()).max(300);
        loop {
            tokio::time::sleep(Duration::from_secs(wait)).await;
            let guard = self.gate.lock().await;
            self.run(Job::Scheduled).await;
            drop(guard);
            wait = self.interval.as_secs();
        }
    }

    async fn state_backup(&self) {
        let at = now_unix();
        let name = format!("state-{}.tar.gz", stamp(at));
        let path = self.dir.join(&name);
        let app = self.app.clone();
        let p = path.clone();
        let built = tokio::task::spawn_blocking(move || {
            app.persist_dirty(); // the scene on disk = the scene in memory
            build_state_archive(&app, &p)
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r);
        let mut entry = Entry {
            at_unix: at,
            kind: "state".into(),
            room: None,
            name: name.clone(),
            bytes: 0,
            targets: vec![],
            error: None,
        };
        match built {
            Ok(bytes) => entry.bytes = bytes,
            Err(e) => {
                entry.error = Some(format!("build: {e}"));
                self.record(entry);
                return;
            }
        }
        let mut errors = Vec::new();
        if let Some(r2) = &self.r2 {
            let key = r2.key(&format!("backups/state/{name}"));
            match r2.put_file(&key, &path, GZ).await {
                Ok(()) => {
                    entry.targets.push("r2".into());
                    if let Err(e) = self.prune_r2(r2, "backups/state/").await {
                        errors.push(format!("r2 prune: {e}"));
                    }
                }
                Err(e) => errors.push(format!("r2: {e}")),
            }
        }
        if let Some(drive) = &self.drive() {
            match drive.upload(&path, &name, GZ).await {
                Ok(_) => {
                    entry.targets.push("drive".into());
                    if let Err(e) = self.prune_drive(drive, "state-").await {
                        errors.push(format!("drive prune: {e}"));
                    }
                }
                Err(e) => errors.push(format!("drive: {e}")),
            }
        }
        if self.r2.is_none() && !self.drive_configured() {
            // Nowhere to send it: keep the newest ones next to the data.
            entry.targets.push("local".into());
            prune_local(&self.dir, "state-", self.keep);
        } else {
            let _ = tokio::fs::remove_file(&path).await;
        }
        if !errors.is_empty() {
            entry.error = Some(errors.join("; "));
        }
        self.record(entry);
    }

    async fn export_workspace(&self, room: &str) {
        let at = now_unix();
        let name = format!("workspace-{room}-{}.tar.gz", stamp(at));
        let mut entry = Entry {
            at_unix: at,
            kind: "workspace".into(),
            room: Some(room.to_string()),
            name: name.clone(),
            bytes: 0,
            targets: vec![],
            error: None,
        };
        let Some(drive) = self.drive() else {
            entry.error = Some("Google Drive is not configured".into());
            self.record(entry);
            return;
        };
        let updated = self
            .app
            .rooms_overview()
            .into_iter()
            .find(|r| r.get("name").and_then(|n| n.as_str()) == Some(room))
            .and_then(|r| r.get("updated_unix").and_then(|u| u.as_u64()));
        let Some(updated) = updated else {
            entry.error = Some("no such workspace".into());
            self.record(entry);
            return;
        };
        let path = self.dir.join(&name);
        let app = self.app.clone();
        let r2 = self.r2.clone();
        let work = self.dir.join(format!(".work-{room}"));
        let (p, rm) = (path.clone(), room.to_string());
        let rt = tokio::runtime::Handle::current();
        let built = tokio::task::spawn_blocking(move || {
            app.persist_dirty();
            let r = build_workspace_archive(&app, r2.as_deref(), &rt, &rm, &work, &p);
            let _ = std::fs::remove_dir_all(&work);
            r
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r);
        match built {
            Ok(bytes) => entry.bytes = bytes,
            Err(e) => {
                let _ = tokio::fs::remove_file(&path).await;
                entry.error = Some(format!("build: {e}"));
                self.record(entry);
                return;
            }
        }
        let uploaded = drive.upload(&path, &name, GZ).await;
        let _ = tokio::fs::remove_file(&path).await;
        match uploaded {
            Ok(_) => {
                entry.targets.push("drive".into());
                {
                    let mut st = self.status.lock().unwrap_or_else(|e| e.into_inner());
                    st.exported.insert(room.to_string(), updated);
                    st.exported_at.insert(room.to_string(), now_unix());
                }
                if let Err(e) = self
                    .prune_drive(&drive, &format!("workspace-{room}-"))
                    .await
                {
                    entry.error = Some(format!("drive prune: {e}"));
                }
            }
            Err(e) => entry.error = Some(format!("drive: {e}")),
        }
        self.record(entry);
    }

    async fn prune_r2(&self, r2: &R2, rel_prefix: &str) -> Result<(), String> {
        let mut objs = r2.list(&r2.key(rel_prefix)).await?;
        objs.sort_by(|a, b| b.key.cmp(&a.key)); // names carry the time: newest first
        let old: Vec<String> = objs.into_iter().skip(self.keep).map(|o| o.key).collect();
        if !old.is_empty() {
            r2.delete_keys(&old).await?;
        }
        Ok(())
    }

    async fn prune_drive(&self, drive: &Drive, name_prefix: &str) -> Result<(), String> {
        let mut files: Vec<_> = drive
            .list()
            .await?
            .into_iter()
            .filter(|f| f.name.starts_with(name_prefix) && is_ours(&f.name, name_prefix))
            .collect();
        files.sort_by(|a, b| b.name.cmp(&a.name));
        for f in files.into_iter().skip(self.keep) {
            drive.delete(&f.id).await?;
        }
        Ok(())
    }

    /// Backups listed for the dashboard: (R2 state backups, Drive files).
    pub async fn listing(&self) -> serde_json::Value {
        let r2 = match &self.r2 {
            Some(r2) => match r2.list(&r2.key("backups/")).await {
                Ok(mut v) => {
                    v.sort_by(|a, b| b.key.cmp(&a.key));
                    serde_json::to_value(v).unwrap_or_default()
                }
                Err(e) => serde_json::json!({"error": e}),
            },
            None => serde_json::Value::Null,
        };
        let drive = match &self.drive() {
            Some(d) => match d.list().await {
                Ok(v) => serde_json::to_value(v).unwrap_or_default(),
                Err(e) => serde_json::json!({"error": e}),
            },
            None => serde_json::Value::Null,
        };
        serde_json::json!({"r2": r2, "drive": drive})
    }
}

/// `workspace-<room>-` must not also match `workspace-<room>-x-…` of another
/// room called `<room>-x`: what follows the prefix is only the timestamp.
fn is_ours(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(".tar.gz"))
        .is_some_and(|ts| ts.len() == 15 && ts.bytes().all(|b| b.is_ascii_digit() || b == b'-'))
}

fn prune_local(dir: &Path, prefix: &str, keep: usize) {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| n.starts_with(prefix) && n.ends_with(".tar.gz"))
                .collect()
        })
        .unwrap_or_default();
    names.sort_by(|a, b| b.cmp(a));
    for n in names.into_iter().skip(keep) {
        let _ = std::fs::remove_file(dir.join(n));
    }
}

fn gz_builder(out: &Path) -> Result<tar::Builder<GzEncoder<std::fs::File>>, String> {
    let f = std::fs::File::create(out).map_err(|e| format!("{}: {e}", out.display()))?;
    Ok(tar::Builder::new(GzEncoder::new(f, Compression::fast())))
}

fn append_bytes<W: std::io::Write>(
    tar: &mut tar::Builder<W>,
    path: &str,
    data: &[u8],
) -> Result<(), String> {
    let mut h = tar::Header::new_gnu();
    h.set_size(data.len() as u64);
    h.set_mode(0o644);
    h.set_mtime(now_unix());
    h.set_cksum();
    tar.append_data(&mut h, path, data)
        .map_err(|e| e.to_string())
}

fn finish(tar: tar::Builder<GzEncoder<std::fs::File>>, out: &Path) -> Result<u64, String> {
    let gz = tar.into_inner().map_err(|e| e.to_string())?;
    gz.finish().map_err(|e| e.to_string())?;
    Ok(std::fs::metadata(out).map(|m| m.len()).unwrap_or(0))
}

fn meta_json(app: &AppState, extra: serde_json::Value) -> Vec<u8> {
    let mut m = serde_json::json!({
        "format": 1,
        "server": format!("ilmeee-cloud/{}", env!("CARGO_PKG_VERSION")),
        "realtime": ilmeee_realtime::server::VERSION,
        "created_unix": now_unix(),
        "rooms": app.room_count(),
    });
    if let (Some(a), Some(b)) = (m.as_object_mut(), extra.as_object()) {
        a.extend(b.clone());
    }
    serde_json::to_vec_pretty(&m).unwrap_or_default()
}

fn build_state_archive(app: &AppState, out: &Path) -> Result<u64, String> {
    let mut tar = gz_builder(out)?;
    append_bytes(
        &mut tar,
        "meta.json",
        &meta_json(app, serde_json::json!({"kind": "state"})),
    )?;
    if let Some(dir) = &app.cfg.data_dir
        && let Ok(rd) = std::fs::read_dir(dir)
    {
        for e in rd.flatten() {
            let p = e.path();
            let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if p.is_file() && name.ends_with(".json") && !name.starts_with('.') {
                tar.append_path_with_name(&p, format!("rooms/{name}"))
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    if let Some(store) = app.files() {
        for (room, m) in store.all_manifests() {
            if m.linked_dir.is_some() {
                continue; // LAN-only concept; never on the cloud
            }
            let bytes = serde_json::to_vec(&m).map_err(|e| e.to_string())?;
            append_bytes(&mut tar, &format!("manifests/{room}.json"), &bytes)?;
        }
    }
    finish(tar, out)
}

fn build_workspace_archive(
    app: &AppState,
    r2: Option<&R2>,
    rt: &tokio::runtime::Handle,
    room: &str,
    work: &Path,
    out: &Path,
) -> Result<u64, String> {
    std::fs::create_dir_all(work).map_err(|e| e.to_string())?;
    let mut tar = gz_builder(out)?;
    let manifest: Option<Manifest> = app.files().and_then(|s| s.manifest(room));
    append_bytes(
        &mut tar,
        "meta.json",
        &meta_json(
            app,
            serde_json::json!({
                "kind": "workspace",
                "workspace": room,
                "files": manifest.as_ref().map(|m| m.files.len()).unwrap_or(0),
            }),
        ),
    )?;
    if let Some(dir) = &app.cfg.data_dir {
        let scene = dir.join(format!("{room}.json"));
        if scene.is_file() {
            tar.append_path_with_name(&scene, "scene.json")
                .map_err(|e| e.to_string())?;
        }
    }
    let Some(m) = manifest else {
        return finish(tar, out); // scene only: nothing published yet
    };
    append_bytes(
        &mut tar,
        "manifest.json",
        &serde_json::to_vec_pretty(&m).map_err(|e| e.to_string())?,
    )?;
    let store = app.files().ok_or("project files are disabled")?;
    let mut missing = Vec::new();
    for f in &m.files {
        let src: PathBuf = match store.blob_file(&f.hash) {
            Some(p) => p,
            None => match r2 {
                Some(r2) => {
                    let tmp = work.join(&f.hash);
                    if let Err(e) = rt.block_on(r2.download_blob(&f.hash, &tmp)) {
                        tracing::warn!(path = %f.path, error = %e, "export: blob not downloadable");
                        missing.push(f.path.clone());
                        continue;
                    }
                    tmp
                }
                None => {
                    missing.push(f.path.clone());
                    continue;
                }
            },
        };
        tar.append_path_with_name(&src, format!("project/{}", f.path))
            .map_err(|e| format!("{}: {e}", f.path))?;
        if src.starts_with(work) {
            let _ = std::fs::remove_file(&src);
        }
    }
    if !missing.is_empty() {
        append_bytes(&mut tar, "MISSING.txt", missing.join("\n").as_bytes())?;
    }
    finish(tar, out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_backups_only() {
        assert!(is_ours(
            "workspace-alpha-20261204-120000.tar.gz",
            "workspace-alpha-"
        ));
        assert!(!is_ours(
            "workspace-alpha-x-20261204-120000.tar.gz",
            "workspace-alpha-"
        ));
        assert!(is_ours("state-20261204-120000.tar.gz", "state-"));
        assert!(!is_ours("state-notes.tar.gz", "state-"));
        assert_eq!(stamp(0), "19700101-000000");
    }
}
