//! Cloudflare R2 (S3 API) as the blob store of the online server.
//!
//! Layout in the bucket (under `R2_PREFIX`):
//!   blobs/<aa>/<sha256>          project files, content-addressed
//!   backups/state/<name>.tar.gz  room + manifest snapshots (backup.rs)
//!
//! Editors upload blobs straight into the bucket with presigned PUT URLs
//! (`presign_put`), each signed for one exact size and SHA-256 checksum, so
//! R2 itself rejects other content; `confirm_put` then checks the object
//! (HEAD with the stored checksum, else a full read) before it is indexed.
//!
//! Which blobs exist is kept in memory (listed once at start, then updated on
//! every put/delete, and re-listed hourly), because the realtime server asks
//! for thousands of hashes at once on a publish.

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{Credentials, Region, RequestChecksumCalculation};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumMode, Delete, ObjectIdentifier};
use axum::body::Body;
use base64::Engine as _;
use futures_util::future::BoxFuture;
use ilmeee_realtime::files::valid_hash;
use ilmeee_realtime::{DirectUpload, RemoteBlobs};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::RwLock;
use std::time::{Duration, SystemTime};

use crate::settings::R2Settings;

/// How long a presigned upload URL works. Editors ask for URLs in small
/// batches right before uploading them.
const PRESIGN_TTL: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Debug)]
struct Meta {
    size: u64,
    modified: SystemTime,
}

/// One object of a listing.
#[derive(Clone, Debug, serde::Serialize)]
pub struct Object {
    pub key: String,
    pub size: u64,
    pub modified_unix: u64,
}

pub struct R2 {
    client: Client,
    /// Same account, but the SDK adds no checksums of its own: a presigned
    /// URL then carries exactly the SHA-256 we sign (an SDK-made CRC of the
    /// empty presign body would make every upload fail).
    presigner: Client,
    bucket: String,
    prefix: String,
    index: RwLock<HashMap<String, Meta>>,
    /// For `gc`, which runs on a blocking thread.
    rt: tokio::runtime::Handle,
}

impl R2 {
    pub async fn connect(s: &R2Settings) -> Result<Self, String> {
        let conf = aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .endpoint_url(&s.endpoint)
            .region(Region::new("auto"))
            .credentials_provider(Credentials::new(
                &s.access_key_id,
                &s.secret_access_key,
                None,
                None,
                "r2-env",
            ))
            .force_path_style(true)
            .build();
        let presign_conf = conf
            .to_builder()
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .build();
        let r2 = Self {
            client: Client::from_conf(conf),
            presigner: Client::from_conf(presign_conf),
            bucket: s.bucket.clone(),
            prefix: s.prefix.clone(),
            index: RwLock::new(HashMap::new()),
            rt: tokio::runtime::Handle::current(),
        };
        r2.reindex().await?;
        Ok(r2)
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    fn blob_key(&self, hash: &str) -> String {
        format!("{}blobs/{}/{hash}", self.prefix, &hash[..2])
    }

    /// Full key for a path relative to the prefix (e.g. `backups/state/x`).
    pub fn key(&self, rel: &str) -> String {
        format!("{}{rel}", self.prefix)
    }

    pub fn blob_count(&self) -> usize {
        self.index.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Re-lists `blobs/` (objects added or removed by hand stay in sync).
    pub async fn reindex(&self) -> Result<(), String> {
        let mut fresh = HashMap::new();
        for o in self.list(&format!("{}blobs/", self.prefix)).await? {
            let Some(hash) = o.key.rsplit('/').next() else {
                continue;
            };
            if valid_hash(hash) {
                fresh.insert(
                    hash.to_string(),
                    Meta {
                        size: o.size,
                        modified: SystemTime::UNIX_EPOCH + Duration::from_secs(o.modified_unix),
                    },
                );
            }
        }
        tracing::info!(bucket = %self.bucket, blobs = fresh.len(), "R2 blob index loaded");
        *self.index.write().unwrap_or_else(|e| e.into_inner()) = fresh;
        Ok(())
    }

    /// Every object under a full key prefix.
    pub async fn list(&self, full_prefix: &str) -> Result<Vec<Object>, String> {
        let mut out = Vec::new();
        let mut pages = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(full_prefix)
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            let page = page.map_err(|e| format!("list {full_prefix}: {}", err_text(&e)))?;
            for o in page.contents() {
                let Some(key) = o.key() else { continue };
                out.push(Object {
                    key: key.to_string(),
                    size: o.size().unwrap_or(0).max(0) as u64,
                    modified_unix: o
                        .last_modified()
                        .map(|t| t.secs().max(0) as u64)
                        .unwrap_or(0),
                });
            }
        }
        Ok(out)
    }

    /// Uploads a local file under a full key.
    pub async fn put_file(&self, key: &str, file: &Path, content_type: &str) -> Result<(), String> {
        let body = ByteStream::from_path(file)
            .await
            .map_err(|e| format!("read {}: {e}", file.display()))?;
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type)
            .body(body)
            .send()
            .await
            .map_err(|e| format!("put {key}: {}", err_text(&e)))?;
        Ok(())
    }

    /// Downloads a full key into a local file; returns its size.
    pub async fn download(&self, key: &str, dest: &Path) -> Result<u64, String> {
        use tokio::io::AsyncWriteExt;
        let obj = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| format!("get {key}: {}", err_text(&e)))?;
        let mut reader = obj.body.into_async_read();
        let mut f = tokio::fs::File::create(dest)
            .await
            .map_err(|e| e.to_string())?;
        let n = tokio::io::copy(&mut reader, &mut f)
            .await
            .map_err(|e| e.to_string())?;
        f.flush().await.map_err(|e| e.to_string())?;
        Ok(n)
    }

    /// Downloads a blob by hash.
    pub async fn download_blob(&self, hash: &str, dest: &Path) -> Result<u64, String> {
        self.download(&self.blob_key(hash), dest).await
    }

    /// Deletes full keys, 1000 per request. Returns how many went.
    pub async fn delete_keys(&self, keys: &[String]) -> Result<usize, String> {
        let mut n = 0;
        for chunk in keys.chunks(1000) {
            let ids: Vec<ObjectIdentifier> = chunk
                .iter()
                .filter_map(|k| ObjectIdentifier::builder().key(k).build().ok())
                .collect();
            let delete = Delete::builder()
                .set_objects(Some(ids))
                .quiet(true)
                .build()
                .map_err(|e| e.to_string())?;
            let out = self
                .client
                .delete_objects()
                .bucket(&self.bucket)
                .delete(delete)
                .send()
                .await
                .map_err(|e| format!("delete: {}", err_text(&e)))?;
            n += chunk.len() - out.errors().len();
            for e in out.errors() {
                tracing::warn!(key = ?e.key(), code = ?e.code(), "R2 delete failed");
            }
        }
        Ok(n)
    }
}

impl R2 {
    /// Hashes an object by reading it (when R2 has no stored checksum).
    async fn sha256_of(&self, key: &str) -> Result<String, String> {
        use sha2::{Digest, Sha256};
        let obj = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| format!("get {key}: {}", err_text(&e)))?;
        let mut body = obj.body;
        let mut h = Sha256::new();
        while let Some(chunk) = body.try_next().await.map_err(|e| e.to_string())? {
            h.update(&chunk);
        }
        Ok(hex::encode(h.finalize()))
    }

    async fn delete_blob(&self, hash: &str) {
        let key = self.blob_key(hash);
        if let Err(e) = self
            .client
            .delete_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
        {
            tracing::warn!(%key, error = %err_text(&e), "R2 delete failed");
        }
    }
}

/// SHA-256 hex → the base64 form S3 checksums use.
fn checksum_b64(hash: &str) -> Option<String> {
    let raw = hex::decode(hash).ok()?;
    Some(base64::engine::general_purpose::STANDARD.encode(raw))
}

fn err_text<E: std::error::Error>(e: &E) -> String {
    // The SDK's Display is just "service error"; the source chain has the reason.
    let mut s = e.to_string();
    let mut src = e.source();
    while let Some(inner) = src {
        s.push_str(": ");
        s.push_str(&inner.to_string());
        src = inner.source();
    }
    s
}

impl RemoteBlobs for R2 {
    fn contains(&self, hash: &str) -> bool {
        self.index
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(hash)
    }

    fn used_bytes(&self) -> u64 {
        self.index
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|m| m.size)
            .sum()
    }

    fn put<'a>(
        &'a self,
        hash: &'a str,
        file: &'a Path,
        len: u64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            if !valid_hash(hash) {
                return Err("bad hash".into());
            }
            self.put_file(&self.blob_key(hash), file, "application/octet-stream")
                .await?;
            self.index
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    hash.to_string(),
                    Meta {
                        size: len,
                        modified: SystemTime::now(),
                    },
                );
            Ok(())
        })
    }

    fn get<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, Option<(u64, Body)>> {
        Box::pin(async move {
            if !valid_hash(hash) {
                return None;
            }
            let obj = match self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(self.blob_key(hash))
                .send()
                .await
            {
                Ok(o) => o,
                Err(e) => {
                    tracing::warn!(%hash, error = %err_text(&e), "R2 get failed");
                    return None;
                }
            };
            let len = obj.content_length().unwrap_or(0).max(0) as u64;
            let reader = obj.body.into_async_read();
            Some((
                len,
                Body::from_stream(tokio_util::io::ReaderStream::new(reader)),
            ))
        })
    }

    fn gc(&self, keep: &HashSet<String>, grace: Duration) -> usize {
        let now = SystemTime::now();
        let doomed: Vec<String> = {
            let index = self.index.read().unwrap_or_else(|e| e.into_inner());
            index
                .iter()
                .filter(|(h, m)| {
                    !keep.contains(*h)
                        && now.duration_since(m.modified).is_ok_and(|age| age > grace)
                })
                .map(|(h, _)| h.clone())
                .collect()
        };
        if doomed.is_empty() {
            return 0;
        }
        let keys: Vec<String> = doomed.iter().map(|h| self.blob_key(h)).collect();
        match self.rt.block_on(self.delete_keys(&keys)) {
            Ok(n) => {
                let mut index = self.index.write().unwrap_or_else(|e| e.into_inner());
                for h in &doomed {
                    index.remove(h);
                }
                n
            }
            Err(e) => {
                tracing::warn!(error = %e, "R2 gc failed");
                0
            }
        }
    }

    fn presign_put<'a>(
        &'a self,
        hash: &'a str,
        len: u64,
    ) -> BoxFuture<'a, Result<Option<DirectUpload>, String>> {
        Box::pin(async move {
            let checksum = checksum_b64(hash)
                .filter(|_| valid_hash(hash))
                .ok_or("bad hash")?;
            let cfg = PresigningConfig::expires_in(PRESIGN_TTL).map_err(|e| e.to_string())?;
            let req = self
                .presigner
                .put_object()
                .bucket(&self.bucket)
                .key(self.blob_key(hash))
                .content_length(len as i64)
                .content_type("application/octet-stream")
                .checksum_sha256(checksum)
                .presigned(cfg)
                .await
                .map_err(|e| format!("presign: {}", err_text(&e)))?;
            let headers = req
                .headers()
                .filter(|(k, _)| {
                    !k.eq_ignore_ascii_case("host") && !k.eq_ignore_ascii_case("content-length")
                })
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            Ok(Some(DirectUpload {
                url: req.uri().to_string(),
                headers,
            }))
        })
    }

    fn confirm_put<'a>(&'a self, hash: &'a str, len: u64) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let Some(checksum) = checksum_b64(hash).filter(|_| valid_hash(hash)) else {
                return Ok(false);
            };
            let key = self.blob_key(hash);
            let head = match self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(&key)
                .checksum_mode(ChecksumMode::Enabled)
                .send()
                .await
            {
                Ok(h) => h,
                Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) => {
                    return Ok(false);
                }
                Err(e) => return Err(format!("head {key}: {}", err_text(&e))),
            };
            let size = head.content_length().unwrap_or(-1);
            let verified = size == len as i64
                && match head.checksum_sha256() {
                    Some(c) => c == checksum,
                    // Uploaded without a checksum R2 kept: read it back.
                    None => self.sha256_of(&key).await? == hash,
                };
            if !verified {
                tracing::warn!(%hash, size, "direct upload does not match; deleted");
                self.delete_blob(hash).await;
                return Ok(false);
            }
            self.index
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    hash.to_string(),
                    Meta {
                        size: len,
                        modified: SystemTime::now(),
                    },
                );
            Ok(true)
        })
    }
}
