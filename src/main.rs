//! ilmeee-cloud — the online workspace server of the Ilmeee Engine.
//!
//! The realtime collab server from the engine repo (`server/realtime`, crate
//! `ilmeee-realtime`) with: project files in Cloudflare R2, an admin dashboard
//! at `/admin`, and backups to R2 + Google Drive. The local/LAN server in the
//! engine repo is unchanged and speaks the same protocol.
//!
//!   ilmeee-cloud              serve (settings from the environment, see README)
//!   ilmeee-cloud drive-auth   get a Google Drive refresh token (run locally)

mod backup;
mod dashboard;
mod drive;
mod drive_auth;
mod r2;
mod settings;

use ilmeee_realtime::{Config, Extras, RemoteBlobs, run_with};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(false)
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = match args.first().map(String::as_str) {
        None | Some("serve") => match serve().await {
            Ok(()) => 0,
            Err(e) => {
                tracing::error!("{e}");
                1
            }
        },
        Some("drive-auth") => drive_auth().await,
        Some("-V" | "--version" | "version") => {
            println!(
                "ilmeee-cloud {} (realtime {})",
                env!("CARGO_PKG_VERSION"),
                ilmeee_realtime::server::VERSION
            );
            0
        }
        Some(other) => {
            eprintln!(
                "unknown command '{other}'\nusage: ilmeee-cloud [serve | drive-auth | --version]"
            );
            2
        }
    };
    std::process::exit(code);
}

async fn serve() -> Result<(), String> {
    let s = settings::Settings::from_env();
    let mut cfg = Config::from_env();
    // The online server keeps project files (the whole point of the cloud):
    // in R2 when configured, else on this server's disk.
    cfg.store_blobs = true;
    cfg.allow_linked = false; // linked folders are a LAN-only feature
    cfg.discovery_port = 0;
    if cfg.data_dir.is_none() {
        return Err(
            "RT_DATA_DIR must not be empty on the cloud server (rooms and backups live there)"
                .into(),
        );
    }
    if cfg.token.is_empty() {
        tracing::warn!(
            "ILMEEE_RT_TOKEN is not set: anyone can join any workspace and upload files"
        );
    }

    let r2 = match &s.r2 {
        Some(r2s) => {
            let r2 = r2::R2::connect(r2s)
                .await
                .map_err(|e| format!("Cloudflare R2: {e}"))?;
            Some(Arc::new(r2))
        }
        None => {
            tracing::warn!("R2_* not set: project files are stored on this server's disk");
            None
        }
    };

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = TcpListener::bind(&addr)
        .await
        .map_err(|e| format!("bind {addr}: {e}"))?;
    tracing::info!(
        %addr,
        version = env!("CARGO_PKG_VERSION"),
        realtime = ilmeee_realtime::server::VERSION,
        r2 = r2.is_some(),
        dashboard = !s.admin_password.is_empty(),
        "ilmeee-cloud listening"
    );

    // The dashboard and backups need the server state, which run_with creates;
    // both hooks get it (on_start runs before routes are built).
    type Slot = (Arc<backup::Backups>, Arc<drive_auth::DriveAuth>);
    let backups_slot: Arc<std::sync::OnceLock<Slot>> = Arc::default();
    let on_start = {
        let (r2, s, slot) = (r2.clone(), s.clone(), backups_slot.clone());
        Box::new(move |app: Arc<ilmeee_realtime::AppState>| {
            let data_dir = app.cfg.data_dir.clone().unwrap_or_default();
            let b = backup::Backups::new(app, r2.clone(), None, &s);
            // Google Drive (optional backup target): environment and/or the
            // dashboard's Connect (RT_DATA_DIR/.drive-auth.json).
            let auth = drive_auth::DriveAuth::new(data_dir, s.drive_env.clone(), b.clone());
            auth.apply();
            if b.drive_configured() {
                tracing::info!("Google Drive backups on");
            } else {
                tracing::info!(
                    "Google Drive not connected: backups go to R2 only (connect it in /admin)"
                );
            }
            let _ = slot.set((b.clone(), auth));
            tokio::spawn(b.schedule());
            if let Some(r2) = r2 {
                // Keep the blob index honest if objects are changed by hand.
                tokio::spawn(async move {
                    let mut t = tokio::time::interval(Duration::from_secs(3600));
                    t.tick().await;
                    loop {
                        t.tick().await;
                        if let Err(e) = r2.reindex().await {
                            tracing::warn!(error = %e, "R2 reindex failed");
                        }
                    }
                });
            }
        }) as Box<dyn FnOnce(Arc<ilmeee_realtime::AppState>) + Send>
    };
    let routes = (!s.admin_password.is_empty()).then(|| {
        let (r2, slot, s) = (r2.clone(), backups_slot.clone(), s.clone());
        Box::new(move |app: Arc<ilmeee_realtime::AppState>| {
            let (backups, drive_auth) = slot.get().cloned().expect("on_start runs first");
            dashboard::routes(dashboard::Dashboard::new(
                app,
                r2,
                backups,
                drive_auth,
                s.admin_password.clone(),
                s.backup_interval.as_secs() / 3600,
                s.backup_keep,
            ))
        }) as ilmeee_realtime::ExtraRoutes
    });
    if routes.is_none() {
        tracing::warn!("ADMIN_PASSWORD not set: dashboard disabled");
    }

    let extras = Extras {
        remote_blobs: r2.clone().map(|r| r as Arc<dyn RemoteBlobs>),
        routes,
        on_start: Some(on_start),
    };
    run_with(listener, cfg, extras, shutdown_signal())
        .await
        .map_err(|e| e.to_string())
}

async fn drive_auth() -> i32 {
    let id = std::env::var("GDRIVE_CLIENT_ID").unwrap_or_default();
    let secret = std::env::var("GDRIVE_CLIENT_SECRET").unwrap_or_default();
    if id.is_empty() || secret.is_empty() {
        eprintln!(
            "Set GDRIVE_CLIENT_ID and GDRIVE_CLIENT_SECRET (OAuth client type \"Desktop app\" \
             di Google Cloud Console) lalu jalankan lagi."
        );
        return 2;
    }
    match drive::interactive_auth(&id, &secret).await {
        Ok(token) => {
            println!("\nRefresh token (isi ke GDRIVE_REFRESH_TOKEN di server):\n\n{token}\n");
            0
        }
        Err(e) => {
            eprintln!("gagal: {e}");
            1
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    tracing::info!("shutting down");
}
