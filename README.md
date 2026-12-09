# ilmeee-cloud

Server **workspace online** untuk Ilmeee Engine. Isinya server realtime collab yang sama
dengan versi lokal, ditambah:

- **File project di Cloudflare R2.** Device baru bisa join workspace online tanpa
  punya folder project.
- **Dashboard admin** di `/admin`: workspace, siapa yang online, storage, dan backup.
- **Backup** ke R2 dan Google Drive. Drive menerima export workspace lengkap
  yang bisa langsung dibuka sebagai project.

```
 Editor / Hub ──wss──►  ilmeee-cloud (VPS)  ──S3 API──► Cloudflare R2 (blobs/, backups/)
                        ├─ /ws, /rooms, /files/*   (crate ilmeee-realtime)
                        ├─ /admin                  (dashboard)
                        └─ backup terjadwal ───────► Google Drive
```

**Workspace lokal/LAN tidak berubah.** Server LAN tetap memakai `server/realtime` di repo
[GameEngine](https://github.com/hylmithecoder/GameEngine). Repo ini memakai crate yang
sama lewat cargo git dependency (`ilmeee-realtime`), jadi protokolnya satu sumber dan
editor/Hub **tidak perlu diubah**. Endpoint `/files/*` sama persis, cuma di server
online file-nya disimpan di R2, bukan ditolak dengan 403.

## Jalankan lokal

```bash
cp .env.example .env    # isi nilainya
make run                # http://127.0.0.1:9240/admin , ws://127.0.0.1:9240/ws
make lint test
```

Tanpa `R2_*`, file disimpan di disk server. Tanpa Google Drive (env atau Connect di
dashboard), backup hanya ke R2.
Tanpa `ADMIN_PASSWORD`, dashboard mati.

Kalau mengembangkan crate realtime-nya sekaligus, buat `.cargo/config.toml` (sudah di-ignore):

```toml
[patch."https://github.com/hylmithecoder/gameengine"]
ilmeee-realtime = { path = "../GameEngine/server/realtime" }
```

## Environment

| Variabel | Wajib | Isi |
|---|---|---|
| `ILMEEE_RT_TOKEN` | ya | Token yang dimasukkan di editor/Hub. `openssl rand -hex 24` |
| `RT_DATA_DIR` | ya | Folder data (room, manifest, status backup). Default deployer: `$HOME/rooms` |
| `HOST`, `PORT` | — | Diisi deployer |
| `R2_ACCOUNT_ID` | untuk R2 | Account ID Cloudflare |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | untuk R2 | Dari R2 API token (Object Read & Write, bucket ini saja) |
| `R2_BUCKET` | untuk R2 | Nama bucket |
| `R2_PREFIX` | — | Prefix key, mis. `ilmeee` (kosong = root bucket) |
| `R2_ENDPOINT` | — | Override endpoint (bucket EU: `https://<account>.eu.r2.cloudflarestorage.com`) |
| `ADMIN_PASSWORD` | untuk dashboard | Password `/admin` |
| `GDRIVE_CLIENT_ID`, `GDRIVE_CLIENT_SECRET` | — | OAuth client (atau isi di dashboard, lihat di bawah) |
| `GDRIVE_REFRESH_TOKEN` | — | Biasanya tidak perlu: pakai **Connect** di dashboard |
| `PUBLIC_URL` | — | URL publik server untuk redirect login Google (default: dari header tunnel) |
| `GDRIVE_FOLDER_NAME` | — | Default `Ilmeee Cloud Backups` (dibuat otomatis) |
| `BACKUP_INTERVAL_HOURS` | — | Default `24`; `0` = manual saja |
| `BACKUP_KEEP` | — | Default `7` backup terbaru per jenis / per workspace |
| `BACKUP_DRIVE_FULL` | — | Default `1`: export workspace yang berubah ke Drive tiap jadwal |
| `RT_MAX_*`, `RT_ROOM_TTL_SECS`, `RUST_LOG` | — | Sama seperti server realtime ([docs](https://github.com/hylmithecoder/GameEngine/blob/main/docs/RealtimeCollab.md)) |
| `RT_MAX_VOICE` | `16` | Maks orang di voice chat per workspace (audio di-relay, upload server ≈ pembicara × pendengar × 24–64 kbit/s) |
| `RT_CHAT_HISTORY`, `RT_MAX_CHAT_CHARS` | `500`, `2000` | Riwayat chat yang disimpan per workspace (ikut state room, ikut backup) dan panjang maks 1 pesan |

`RT_MAX_STORAGE_BYTES` (default 16 GiB) dihitung dari total isi R2.

## Setup Cloudflare R2

1. Cloudflare dashboard → **R2** → *Create bucket* (mis. `ilmeee-cloud`).
2. R2 → *Manage R2 API Tokens* → *Create API token* → permission **Object Read & Write**,
   batasi ke bucket itu. Salin *Access Key ID*, *Secret Access Key*, dan *Account ID*.
3. Isi `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`.

Isi bucket:

```
<prefix>/blobs/<aa>/<sha256>                    file project (content-addressed, dedup)
<prefix>/backups/state/state-<waktu>.tar.gz     backup state
```

## Setup Google Drive (opsional)

**File asset project selalu disimpan di R2** (`blobs/`): setiap save/import di editor
langsung di-upload ke sana. Google Drive hanya **tujuan backup kedua** (state + export
workspace) dan boleh tidak diatur.

Backup memakai akun Google kamu sendiri dengan scope `drive.file`, jadi server hanya
bisa melihat file yang dibuatnya sendiri.

1. [Google Cloud Console](https://console.cloud.google.com/) → buat project → aktifkan **Google Drive API**.
2. *OAuth consent screen*: tipe External, tambahkan email kamu sebagai test user, lalu
   **Publish app** (status *In production*). Kalau tetap *Testing*, refresh token
   kedaluwarsa setelah 7 hari. `drive.file` bukan scope sensitif, jadi tidak perlu verifikasi.
3. *Credentials* → *Create OAuth client ID* → tipe **Web application**. Di
   *Authorized redirect URIs* isi `https://<domain>/admin/drive/callback`
   (dashboard menampilkan URI persisnya di kartu **Google Drive**).
4. Buka `/admin` → kartu **Google Drive** → isi *client ID* + *secret* → **Simpan client** →
   **Connect Google Drive** → login dan izinkan. Selesai: tanpa restart, tanpa menyalin token.
   Token disimpan di `RT_DATA_DIR/.drive-auth.json` (izin 600; nama diawali titik supaya
   tidak ikut ke tarball backup). **Disconnect** menghapus dan me-revoke token.

Catatan:
- Client ID/secret/refresh token juga bisa lewat environment (`GDRIVE_CLIENT_ID`,
  `GDRIVE_CLIENT_SECRET`, `GDRIVE_REFRESH_TOKEN`); nilai env selalu menang per field.
- URL publik diambil dari header tunnel (`X-Forwarded-Proto` / `X-Forwarded-Host` / `Host`).
  Kalau salah (mis. di balik proxy lain), set `PUBLIC_URL=https://<domain>`.
- Cara lama tetap ada: client tipe **Desktop app** +
  `GDRIVE_CLIENT_ID=... GDRIVE_CLIENT_SECRET=... cargo run -- drive-auth` di komputer
  yang ada browser-nya, lalu salin token ke `GDRIVE_REFRESH_TOKEN`.

## Backup

| Jenis | Isi | Tujuan |
|---|---|---|
| **state** `state-<waktu>.tar.gz` | `rooms/*.json` (scene live tiap workspace), `manifests/*.json`, `meta.json` | R2 + Drive |
| **workspace** `workspace-<nama>-<waktu>.tar.gz` | `scene.json`, `manifest.json`, `project/<path>` (semua file project) | Drive |

- Jadwal (`BACKUP_INTERVAL_HOURS`): 1 backup state + export setiap workspace yang berubah
  sejak export terakhirnya.
- Dashboard: tombol *Backup state sekarang*, *Jalankan backup lengkap*, dan
  *Backup ke Drive* per workspace.
- Hanya satu backup jalan dalam satu waktu. `BACKUP_KEEP` terbaru disimpan, sisanya dihapus.
- Restore (manual untuk saat ini): ekstrak `rooms/*.json` ke `RT_DATA_DIR` dan
  `manifests/*.json` ke `RT_DATA_DIR/files/manifests/`, lalu restart. Blob-nya sudah ada di R2.
  Export workspace bisa langsung dipakai sebagai folder project (`project/`).

## Dashboard

`https://<domain>/admin`, login dengan `ADMIN_PASSWORD`. Sesi berlaku 12 jam dan disimpan
di memori, jadi restart server = login ulang. Isinya ringkasan server, daftar workspace
(peer online dengan warnanya, jumlah objek, file project, export terakhir), status dan
riwayat backup, serta daftar file backup di R2 dan Drive.

## Deploy (servertunnel)

`.github/workflows/deploy.yaml`: clippy + test → binary static musl → smoke test `/health`
→ upload ke servertunnel, sama seperti server realtime di repo engine.

GitHub → Settings → Environments → `production`:
- secret `DEPLOY_TOKEN`, variable `DEPLOY_URL` (`https://<dashboard>/deploy/v1/apps/<slug>/releases`)

Selama `DEPLOY_URL` belum diisi, job deploy dilewati (test dan build tetap jalan).
Semua environment di atas diisi di kotak *Environment* aplikasi di dashboard tunnel.

Pindah dari server online lama: arahkan domain (mis. `realtimeprotokol.ilmeee.com`) ke
aplikasi ini, pakai `ILMEEE_RT_TOKEN` yang sama, lalu salin isi `RT_DATA_DIR` lama
(room `*.json`) supaya scene yang ada ikut pindah.
