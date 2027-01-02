//! RFC-0052 S1: mirror sealed, non-provisional segments to a prefix.
//!
//! The publisher is a level-triggered reconciler: local catalogue versus remote catalogue.
//! Parquet goes first, then schema, then the catalogue (conditional), then `publish.json`.
//! `BundleStore` is not reused; this talks filesystem paths or `object_store` directly.

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use crate::seal::{self, Manifest, Segment, MANIFEST_FILE};

/// What one `sync` actually wrote, so a second run can assert it only touched `publish.json`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SyncReport {
    pub dataset: String,
    pub sealed_through: Option<u64>,
    pub uploaded: Vec<String>,
    pub uploaded_bytes: u64,
    pub skipped: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct PublishEnvelope {
    layout_version: u32,
    nuthatch_version: String,
    chain_id: u64,
    data_identity: String,
    nid: String,
    bundle_hash: String,
    sealed_through: Option<u64>,
    published_at: String,
    catalogue_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema_sha256: Option<String>,
    tables: Vec<String>,
}

/// What a HEAD says about one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) size: u64,
    /// Unquoted. Not necessarily content-derived: an in-memory store counts writes.
    pub(crate) e_tag: Option<String>,
}

/// The bytes an upload read did not hash to the address they were to be stored under.
#[derive(Debug)]
pub(crate) struct NotItsAddress {
    pub(crate) src: PathBuf,
    pub(crate) expected: String,
    pub(crate) got: String,
}

impl std::fmt::Display for NotItsAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} does not hash to its address {} (it hashes to {})",
            self.src.display(),
            self.expected,
            self.got
        )
    }
}

impl std::error::Error for NotItsAddress {}

fn check_address(src: &Path, expect: Option<&str>, hasher: Sha256) -> Result<()> {
    let Some(expected) = expect else {
        return Ok(());
    };
    let got = hex::encode(hasher.finalize());
    if got == expected {
        return Ok(());
    }
    Err(NotItsAddress {
        src: src.to_path_buf(),
        expected: expected.to_string(),
        got,
    }
    .into())
}

#[async_trait]
pub(crate) trait Mirror: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<()>;
    /// Store `src` under `key`, read once. With `expect`, the bytes as read must hash to it, or the
    /// write fails with [`NotItsAddress`] and nothing is stored under `key`.
    async fn put_file(&self, key: &str, src: &Path, expect: Option<&str>) -> Result<()>;
    /// Create if `expected` is `None`; otherwise replace only when the current bytes match.
    async fn put_if(&self, key: &str, bytes: &[u8], expected: Option<&[u8]>) -> Result<()>;
    async fn head(&self, key: &str) -> Result<Option<Head>>;
    /// [`Mirror::head`] for a content check, which a filesystem answers by hashing the object.
    async fn head_content(&self, key: &str) -> Result<Option<Head>> {
        self.head(key).await
    }
    /// Whether [`Mirror::head_content`]'s ETag is computed from the bytes, rather than whatever a
    /// store chose to send, which only the operator can vouch for.
    fn content_etags(&self) -> bool {
        false
    }
    /// Remove `key`; one already gone is not an error.
    async fn delete(&self, key: &str) -> Result<()> {
        bail!("this mirror cannot delete {key}")
    }
    /// Every key under `prefix`, relative to the mirror.
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        bail!("this mirror cannot list {prefix}")
    }
    /// Write `key` to `dest`, refusing more than `cap` bytes, and return the sha256 of what was written.
    async fn get_file(&self, key: &str, dest: &Path, cap: u64) -> Result<Option<String>> {
        let Some(bytes) = self.get(key).await? else {
            return Ok(None);
        };
        if bytes.len() as u64 > cap {
            bail!("{key} is larger than {cap} bytes");
        }
        std::fs::write(dest, &bytes).with_context(|| format!("writing {}", dest.display()))?;
        Ok(Some(sha256_hex(&bytes)))
    }
}

/// The most an HTTP mirror may send for a document read into memory (a catalogue, a seed snapshot).
const MAX_HTTP_DOCUMENT: u64 = 256 << 20;

/// Read a response a chunk at a time into `sink`, refusing more than `cap` bytes: a mirror or bundle
/// URL is not trusted to end (#2202).
pub(crate) async fn read_capped(
    mut resp: reqwest::Response,
    what: &str,
    cap: u64,
    mut sink: impl FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let mut n = 0u64;
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("reading {what}"))?
    {
        n += chunk.len() as u64;
        if n > cap {
            bail!("{what} is larger than {cap} bytes");
        }
        sink(&chunk)?;
    }
    Ok(n)
}

struct FsMirror {
    root: PathBuf,
}

impl FsMirror {
    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    /// Writes beside the key and renames over it, so a reader, or a writer killed mid-write, never
    /// leaves a truncated object where a whole one was.
    fn write_whole(
        &self,
        key: &str,
        fill: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
    ) -> Result<()> {
        let path = self.path(key);
        let parent = path.parent().unwrap_or(&self.root);
        crate::seal::create_dir_durable(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        sweep_stale_partials(parent, &name);
        let mut tag = [0u8; 6];
        let _ = getrandom::fill(&mut tag);
        let partial = parent.join(format!(".{name}.{}{PARTIAL_SUFFIX}", hex::encode(tag)));
        let written = std::fs::File::create(&partial).and_then(|mut f| fill(&mut f));
        if let Err(e) = written.and_then(|()| crate::seal::install_durable(&partial, &path)) {
            let _ = std::fs::remove_file(&partial);
            return Err(e).with_context(|| format!("writing {key}"));
        }
        Ok(())
    }
}

const PARTIAL_SUFFIX: &str = ".partial";

/// A writer killed between create and rename leaves its partial behind. One this old is not a live
/// write, so the next write of the same key removes it.
const STALE_PARTIAL: std::time::Duration = std::time::Duration::from_secs(600);

fn sweep_stale_partials(dir: &Path, name: &str) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let prefix = format!(".{name}.");
    for entry in entries.flatten() {
        let file = entry.file_name();
        let file = file.to_string_lossy();
        if !(file.starts_with(&prefix) && file.ends_with(PARTIAL_SUFFIX)) {
            continue;
        }
        let age = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok());
        if age.is_some_and(|a| a > STALE_PARTIAL) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[async_trait]
impl Mirror for FsMirror {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match std::fs::read(self.path(key)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", key)),
        }
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        use std::io::Write as _;
        self.write_whole(key, |f| f.write_all(bytes))
    }

    async fn put_file(&self, key: &str, src: &Path, expect: Option<&str>) -> Result<()> {
        use std::io::{Read as _, Write as _};
        let mut from =
            std::fs::File::open(src).with_context(|| format!("opening {}", src.display()))?;
        let mut checked = Ok(());
        let written = self.write_whole(key, |f| {
            let mut hasher = Sha256::new();
            let mut buf = vec![0u8; 1 << 20];
            loop {
                let n = from.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                f.write_all(&buf[..n])?;
            }
            // Before the rename that would install it.
            checked = check_address(src, expect, hasher);
            match &checked {
                Ok(()) => Ok(()),
                Err(_) => Err(std::io::ErrorKind::InvalidData.into()),
            }
        });
        checked?;
        written.with_context(|| format!("copying {} to {}", src.display(), key))
    }

    async fn put_if(&self, key: &str, bytes: &[u8], expected: Option<&[u8]>) -> Result<()> {
        let path = self.path(key);
        let lock = publication_lock(&format!("fs:{}", path.display()));
        let _g = lock.lock().await;
        let _cross = fs_exclusive_lock(&path)?;
        cas_bytes(self.get(key).await?, expected, key)?;
        self.put(key, bytes).await
    }

    async fn head(&self, key: &str) -> Result<Option<Head>> {
        match std::fs::metadata(self.path(key)) {
            Ok(m) => Ok(Some(Head {
                size: m.len(),
                e_tag: None,
            })),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("stat {}", key)),
        }
    }

    async fn head_content(&self, key: &str) -> Result<Option<Head>> {
        let Some(head) = self.head(key).await? else {
            return Ok(None);
        };
        Ok(Some(Head {
            e_tag: Some(s3_etag(&self.path(key))?),
            ..head
        }))
    }

    fn content_etags(&self) -> bool {
        true
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match std::fs::remove_file(self.path(key)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e).with_context(|| format!("deleting {key}")),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let dir = self.path(prefix);
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e).with_context(|| format!("listing {prefix}")),
        };
        let mut out = Vec::new();
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let partial = name.starts_with('.') && name.ends_with(PARTIAL_SUFFIX);
            if entry.file_type()?.is_file() && !partial {
                out.push(format!("{}/{name}", prefix.trim_end_matches('/')));
            }
        }
        out.sort();
        Ok(out)
    }
}

/// How often a 429 or 503 is asked again, and the longest wait between: about two
/// minutes in all.
const BUSY_RETRIES: u32 = 8;
const BUSY_WAIT_MAX_SECS: u64 = 30;

/// A mirror read over plain HTTP(S), which is what a public bucket serves. Read-only: `nuthatch seed`
/// is its one caller, and nothing publishes through it.
struct HttpMirror {
    base: String,
    client: reqwest::Client,
}

impl HttpMirror {
    fn new(base: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent(concat!("nuthatch/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("building the HTTP client")?;
        Ok(Self {
            base: base.trim_end_matches('/').to_string(),
            client,
        })
    }

    async fn request(
        &self,
        method: reqwest::Method,
        key: &str,
    ) -> Result<Option<reqwest::Response>> {
        // A public bucket's URL is rate-limited (R2's r2.dev answers 429 within one seed), and a
        // seed is thousands of requests, so a 429 or 503 waits and asks again.
        let mut attempt = 0u32;
        let resp = loop {
            // `without_url`: a presigned or keyed mirror URL must not reach a log through an error.
            let resp = self
                .client
                .request(method.clone(), format!("{}/{key}", self.base))
                .send()
                .await
                .map_err(|e| e.without_url())
                .with_context(|| format!("fetching {key}"))?;
            let busy = matches!(
                resp.status(),
                reqwest::StatusCode::TOO_MANY_REQUESTS | reqwest::StatusCode::SERVICE_UNAVAILABLE
            );
            if !busy || attempt >= BUSY_RETRIES {
                break resp;
            }
            let wait = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()?.trim().parse::<u64>().ok())
                .unwrap_or(1 << attempt)
                .min(BUSY_WAIT_MAX_SECS);
            tracing::info!(
                "the mirror answered {} for {key}; retrying in {wait}s",
                resp.status()
            );
            tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
            attempt += 1;
        };
        match resp.status() {
            s if s.is_success() => Ok(Some(resp)),
            reqwest::StatusCode::NOT_FOUND => Ok(None),
            // A bucket that forbids listing answers 403 for an absent key, so 403 cannot be read
            // as "not there".
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => Err(
                crate::distribution::access_denied_err(&format!("the mirror's {key}")),
            ),
            s => bail!("fetching {key}: the mirror answered {s}"),
        }
    }
}

#[async_trait]
impl Mirror for HttpMirror {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some(resp) = self.request(reqwest::Method::GET, key).await? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        read_capped(resp, key, MAX_HTTP_DOCUMENT, |c| {
            bytes.extend_from_slice(c);
            Ok(())
        })
        .await?;
        Ok(Some(bytes))
    }

    async fn get_file(&self, key: &str, dest: &Path, cap: u64) -> Result<Option<String>> {
        use std::io::Write;
        let Some(resp) = self.request(reqwest::Method::GET, key).await? else {
            return Ok(None);
        };
        let mut file =
            std::fs::File::create(dest).with_context(|| format!("creating {}", dest.display()))?;
        let mut hasher = Sha256::new();
        read_capped(resp, key, cap, |c| {
            hasher.update(c);
            file.write_all(c)
                .with_context(|| format!("writing {}", dest.display()))
        })
        .await?;
        Ok(Some(hex::encode(hasher.finalize())))
    }

    async fn put(&self, key: &str, _bytes: &[u8]) -> Result<()> {
        bail!("an http mirror is read-only; cannot write {key}")
    }

    async fn put_file(&self, key: &str, _src: &Path, _: Option<&str>) -> Result<()> {
        bail!("an http mirror is read-only; cannot write {key}")
    }

    async fn put_if(&self, key: &str, _bytes: &[u8], _expected: Option<&[u8]>) -> Result<()> {
        bail!("an http mirror is read-only; cannot write {key}")
    }

    async fn head(&self, key: &str) -> Result<Option<Head>> {
        Ok(self
            .request(reqwest::Method::HEAD, key)
            .await?
            .map(|resp| Head {
                size: resp.content_length().unwrap_or(0),
                e_tag: None,
            }))
    }
}

#[cfg(feature = "object-store")]
struct ObjMirror {
    inner: std::sync::Arc<dyn object_store::ObjectStore>,
    prefix: object_store::path::Path,
}

#[cfg(feature = "object-store")]
impl ObjMirror {
    fn from_locator(locator: &str) -> Result<Self> {
        use object_store::path::Path as ObjPath;
        if let Some(rest) = locator.strip_prefix("memory://") {
            return Ok(Self {
                inner: memory_store(locator),
                prefix: ObjPath::from(rest.trim_start_matches('/')),
            });
        }
        let url = url::Url::parse(locator)
            .with_context(|| format!("parsing publish target {locator:?}"))?;
        let opts = crate::distribution::object_store_options(std::env::vars());
        let (store, path) = object_store::parse_url_opts(&url, opts)
            .with_context(|| format!("opening publish target {locator:?}"))?;
        Ok(Self {
            inner: std::sync::Arc::from(store),
            prefix: path,
        })
    }

    fn key(&self, key: &str) -> object_store::path::Path {
        let mut p = self.prefix.clone();
        for part in key.split('/') {
            if !part.is_empty() {
                p = p.child(part);
            }
        }
        p
    }
}

#[cfg(feature = "object-store")]
#[async_trait]
impl Mirror for ObjMirror {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        use object_store::ObjectStore as _;
        match self.inner.get(&self.key(key)).await {
            Ok(g) => Ok(Some(g.bytes().await.context("reading object")?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(obj_read_err(e, key)),
        }
    }

    async fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        use object_store::ObjectStore as _;
        self.inner
            .put(
                &self.key(key),
                object_store::PutPayload::from(bytes.to_vec()),
            )
            .await
            .with_context(|| format!("putting {key}"))?;
        Ok(())
    }

    /// Streams `src` in [`PART_BUFFER`] parts, one in flight, so an upload holds one part and never
    /// the segment (RFC-0052 §3.4's `publish_headroom`).
    async fn put_file(&self, key: &str, src: &Path, expect: Option<&str>) -> Result<()> {
        use object_store::ObjectStore as _;
        use std::io::Read as _;
        let mut hasher = Sha256::new();
        let mut read = |file: &mut std::fs::File| -> Result<Vec<u8>> {
            let mut part = Vec::with_capacity(PART_BUFFER);
            file.take(PART_BUFFER as u64)
                .read_to_end(&mut part)
                .with_context(|| format!("reading {}", src.display()))?;
            hasher.update(&part);
            Ok(part)
        };
        let mut file =
            std::fs::File::open(src).with_context(|| format!("opening {}", src.display()))?;
        let first = read(&mut file)?;
        if first.len() < PART_BUFFER {
            check_address(src, expect, hasher)?;
            return self.put(key, &first).await;
        }
        let loc = self.key(key);
        let mut upload = self
            .inner
            .put_multipart(&loc)
            .await
            .with_context(|| format!("starting upload of {key}"))?;
        let mut part = first;
        while !part.is_empty() {
            let sent = upload.put_part(part.into()).await;
            let next = sent
                .map_err(anyhow::Error::from)
                .and_then(|()| read(&mut file));
            match next {
                Ok(p) => part = p,
                Err(e) => {
                    let _ = upload.abort().await;
                    return Err(e.context(format!("uploading {key}")));
                }
            }
        }
        // The parts stay invisible until the upload completes, so a mismatch stores nothing.
        if let Err(e) = check_address(src, expect, hasher) {
            let _ = upload.abort().await;
            return Err(e);
        }
        upload
            .complete()
            .await
            .with_context(|| format!("completing upload of {key}"))?;
        Ok(())
    }

    async fn put_if(&self, key: &str, bytes: &[u8], expected: Option<&[u8]>) -> Result<()> {
        use object_store::{ObjectStore as _, PutMode, PutOptions, UpdateVersion};
        let lock = publication_lock(&format!("obj:{}:{key}", self.prefix));
        let _g = lock.lock().await;
        let loc = self.key(key);
        match expected {
            None => self
                .inner
                .put_opts(
                    &loc,
                    object_store::PutPayload::from(bytes.to_vec()),
                    PutOptions {
                        mode: PutMode::Create,
                        ..PutOptions::default()
                    },
                )
                .await
                .map_err(|e| match e {
                    object_store::Error::AlreadyExists { .. } => cas_conflict(format!("refusing to publish {key}: it already exists (another publisher holds this dataset)")),
                    other => anyhow::Error::new(other).context(key.to_string()),
                })
                .map(|_| ()),
            Some(exp) => {
                let got = self.inner.get(&loc).await.map_err(|e| match e {
                    object_store::Error::NotFound { .. } => cas_conflict(format!("refusing to publish {key}: expected an existing catalogue and found none")),
                    other => anyhow::Error::new(other).context(key.to_string()),
                })?;
                let etag = got.meta.e_tag.clone();
                let version = got.meta.version.clone();
                let body = got.bytes().await.context("reading catalogue for CAS")?;
                if body.as_ref() != exp {
                    return Err(cas_conflict(format!("refusing to publish {key}: the remote catalogue changed since this run started")));
                }
                self.inner
                    .put_opts(
                        &loc,
                        object_store::PutPayload::from(bytes.to_vec()),
                        PutOptions {
                            mode: PutMode::Update(UpdateVersion {
                                e_tag: etag,
                                version,
                            }),
                            ..PutOptions::default()
                        },
                    )
                    .await
                    .map_err(|e| match e {
                        object_store::Error::Precondition { .. } => cas_conflict(format!("refusing to publish {key}: the remote catalogue changed since this run started")),
                        other => anyhow::Error::new(other).context(key.to_string()),
                    })
                    .map(|_| ())
            }
        }
    }

    async fn head(&self, key: &str) -> Result<Option<Head>> {
        use object_store::ObjectStore as _;
        match self.inner.head(&self.key(key)).await {
            Ok(m) => Ok(Some(Head {
                size: m.size,
                e_tag: m
                    .e_tag
                    .map(|t| t.trim_start_matches("W/").trim_matches('"').to_string()),
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(obj_read_err(e, key)),
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        use object_store::ObjectStore as _;
        match self.inner.delete(&self.key(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(anyhow::Error::new(e).context(format!("deleting {key}"))),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        use object_store::ObjectStore as _;
        let base = self.key(prefix);
        let mut listed = self.inner.list(Some(&base));
        let mut out = Vec::new();
        let skip = self.prefix.as_ref().len();
        while let Some(meta) = listed.next().await {
            let meta = meta.with_context(|| format!("listing {prefix}"))?;
            let full = meta.location.as_ref();
            out.push(full[skip..].trim_start_matches('/').to_string());
        }
        out.sort();
        Ok(out)
    }

    /// A chunk at a time, so fetching a segment never holds it whole.
    async fn get_file(&self, key: &str, dest: &Path, cap: u64) -> Result<Option<String>> {
        use object_store::ObjectStore as _;
        use std::io::Write as _;
        let got = match self.inner.get(&self.key(key)).await {
            Ok(g) => g,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(obj_read_err(e, key)),
        };
        if got.meta.size > cap {
            bail!("{key} is larger than {cap} bytes");
        }
        let mut file =
            std::fs::File::create(dest).with_context(|| format!("creating {}", dest.display()))?;
        let mut hasher = Sha256::new();
        let mut stream = got.into_stream();
        let mut n = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.with_context(|| format!("reading {key}"))?;
            n += chunk.len() as u64;
            if n > cap {
                bail!("{key} is larger than {cap} bytes");
            }
            hasher.update(&chunk);
            file.write_all(&chunk)
                .with_context(|| format!("writing {}", dest.display()))?;
        }
        Ok(Some(hex::encode(hasher.finalize())))
    }
}

/// A refused read carries `access_denied`, so a seeding mount's job says why it failed (RFC-0073 FR16).
#[cfg(feature = "object-store")]
fn obj_read_err(e: object_store::Error, key: &str) -> anyhow::Error {
    match e {
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => {
            crate::distribution::access_denied_err(&format!("the mirror's {key}"))
        }
        other => anyhow::Error::new(other).context(key.to_string()),
    }
}

fn publication_lock(id: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let mut map = LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .expect("publish locks");
    map.entry(id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Exclusive `flock` on `path.lock`, so two `nuthatch publish sync` processes cannot
/// both pass the catalogue CAS. Dropping the file releases the lock.
struct FsExclusiveLock {
    _file: std::fs::File,
}

fn fs_exclusive_lock(path: &Path) -> Result<FsExclusiveLock> {
    let mut lock_path = path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let lock_path = PathBuf::from(lock_path);
    if let Some(parent) = lock_path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating {}", parent.display()))?;
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("opening {}", lock_path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if rc != 0 {
            bail!("flock {} failed", lock_path.display());
        }
    }
    Ok(FsExclusiveLock { _file: file })
}

/// The first table `local` has sealed through fewer blocks than `remote`, as a sentence. Coverage, not
/// hashes: two writers cut their seals at different blocks, so the same rows make different segments.
fn behind_the_mirror(remote: Option<&[u8]>, local: &[u8]) -> Result<Option<String>> {
    let Some(remote) = remote else {
        return Ok(None);
    };
    let through = |m: &Manifest| -> BTreeMap<String, u64> {
        m.tables
            .iter()
            .filter_map(|(t, segs)| {
                let max = segs
                    .iter()
                    .filter(|s| !s.provisional)
                    .map(|s| s.to_block)
                    .max()?;
                Some((t.clone(), max))
            })
            .collect()
    };
    let remote: Manifest = serde_json::from_slice(remote).context("corrupt remote catalogue")?;
    let local: Manifest = serde_json::from_slice(local).context("corrupt local catalogue")?;
    let mine = through(&local);
    Ok(through(&remote).into_iter().find_map(|(table, theirs)| {
        let have = mine.get(&table).copied();
        (have < Some(theirs)).then(|| match have {
            Some(have) => format!(
                "this writer has sealed {table} through block {have} and the mirror through {theirs}"
            ),
            None => format!("this writer has sealed none of {table} and the mirror through {theirs}"),
        })
    }))
}

/// Refuse to move the catalogue unless the mirror's lease is still at `fence`. A writer that lost
/// the lease has stopped committing, so what it would publish is rows the new writer also has; what
/// must not happen is its catalogue replacing one the new writer published.
async fn current_writer(mirror: &dyn Mirror, key: &str, fence: u64) -> Result<()> {
    let seen = crate::lease::observe(mirror, key).await?;
    let why = match seen.doc() {
        Some(d) if d.fence == fence && d.owner.is_some() => return Ok(()),
        Some(d) => format!("{key} is at fence {}", d.fence),
        None => format!("{key} is missing"),
    };
    Err(anyhow::Error::new(crate::lease::LostLease { fence })
        .context(format!("refusing to publish: {why}")))
}

/// A conditional put refused because the object is not what the caller expected: another writer
/// has it. Typed, so a caller can tell a lost race from a failed request (RFC-0078 §5.1).
#[derive(Debug)]
pub(crate) struct CasConflict(pub(crate) String);

impl std::fmt::Display for CasConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CasConflict {}

fn cas_conflict(message: String) -> anyhow::Error {
    anyhow::Error::new(CasConflict(message))
}

fn cas_bytes(current: Option<Vec<u8>>, expected: Option<&[u8]>, key: &str) -> Result<()> {
    let why = match (expected, current.as_deref()) {
        (None, Some(_)) => "it already exists (another publisher holds this dataset)",
        (Some(exp), Some(got)) if exp != got => {
            "the remote catalogue changed since this run started"
        }
        (Some(_), None) => "expected an existing catalogue and found none",
        _ => return Ok(()),
    };
    Err(cas_conflict(format!("refusing to publish {key}: {why}")))
}

#[cfg(feature = "object-store")]
type MemoryStores =
    std::sync::Mutex<HashMap<String, std::sync::Arc<dyn object_store::ObjectStore>>>;

#[cfg(feature = "object-store")]
fn memory_stores() -> &'static MemoryStores {
    static STORES: std::sync::OnceLock<MemoryStores> = std::sync::OnceLock::new();
    STORES.get_or_init(Default::default)
}

#[cfg(feature = "object-store")]
fn memory_store(locator: &str) -> std::sync::Arc<dyn object_store::ObjectStore> {
    memory_stores()
        .lock()
        .expect("memory publish store")
        .entry(locator.to_string())
        .or_insert_with(|| std::sync::Arc::new(object_store::memory::InMemory::new()))
        .clone()
}

/// The ETag S3 gives `src` uploaded as [`ObjMirror::put_file`] uploads it: the MD5 of a file shorter
/// than one part, else the MD5 of the parts' MD5s and the part count.
fn s3_etag(src: &Path) -> Result<String> {
    use md5::{Digest, Md5};
    use std::io::Read as _;
    let mut file =
        std::fs::File::open(src).with_context(|| format!("opening {}", src.display()))?;
    let mut parts = Vec::new();
    let mut total = 0u64;
    loop {
        let mut part = Md5::new();
        let n = std::io::copy(&mut (&mut file).take(PART_BUFFER as u64), &mut part)
            .with_context(|| format!("reading {}", src.display()))?;
        if n == 0 && !parts.is_empty() {
            break;
        }
        total += n;
        parts.push(part.finalize());
        if n < PART_BUFFER as u64 {
            break;
        }
    }
    if total < PART_BUFFER as u64 {
        return Ok(hex::encode(parts[0]));
    }
    let mut whole = Md5::new();
    for part in &parts {
        whole.update(part);
    }
    Ok(format!("{}-{}", hex::encode(whole.finalize()), parts.len()))
}

/// Whether `e_tag` is an MD5-derived ETag at all. An encrypted S3 object's is not, though it looks it.
fn is_md5_etag(e_tag: &str) -> bool {
    let (digest, parts) = match e_tag.split_once('-') {
        Some((d, n)) => (d, Some(n)),
        None => (e_tag, None),
    };
    digest.len() == 32
        && digest.bytes().all(|b| b.is_ascii_hexdigit())
        && parts.is_none_or(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

pub(crate) fn open_mirror(target: &str) -> Result<Box<dyn Mirror>> {
    let t = target.trim();
    if t.starts_with("s3://") || t.starts_with("memory://") {
        #[cfg(feature = "object-store")]
        {
            return Ok(Box::new(ObjMirror::from_locator(t)?));
        }
        #[cfg(not(feature = "object-store"))]
        {
            bail!(
                "object-store publish targets need a build with `--features object-store` \
                 (the default binary has this)"
            );
        }
    }
    #[cfg(test)]
    if let Some(name) = t.strip_prefix("test://") {
        return tests::test_mirror(name);
    }
    if t.starts_with("https://") || t.starts_with("http://") {
        return Ok(Box::new(HttpMirror::new(t)?));
    }
    Ok(Box::new(FsMirror {
        root: PathBuf::from(t),
    }))
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub(crate) use nuthatch_core::mirror::parquet_key;

fn want_entries(manifest: &Manifest) -> Vec<(String, &Segment)> {
    let mut out = Vec::new();
    for (table, segs) in &manifest.tables {
        for s in segs {
            if !s.provisional {
                out.push((table.clone(), s));
            }
        }
    }
    out.sort_by(|a, b| {
        (a.1.from_block, a.1.to_block, &a.1.hash).cmp(&(b.1.from_block, b.1.to_block, &b.1.hash))
    });
    out
}

/// The segments a running publisher has seen on the mirror, for the dataset it saw them under. A
/// segment is content-addressed and never rewritten, so one sighting holds for the life of the
/// process: without this, every pass HEADed every segment ever published (#2401).
#[derive(Debug, Default)]
pub(crate) struct Present {
    dataset: String,
    held: BTreeSet<(String, String)>,
    /// Provisional segments on the mirror for followers, with when this process first saw the
    /// catalogue stop naming each.
    provisional: HashMap<String, Option<std::time::Instant>>,
    /// Whether the mirror's provisional segments have been listed, so ones a previous process left
    /// are let go of too.
    listed: bool,
    /// Whether the followers marker is known to be on the mirror.
    marked: bool,
    /// `followers = true`: publish what a follower on another host reads. Never cleared by [`Present::of`].
    followers: bool,
    /// [`Settings::writer_fence`]. Never cleared by [`Present::of`].
    fence: Option<u64>,
}

impl Present {
    fn of(&mut self, dataset: &str) -> &mut BTreeSet<(String, String)> {
        if self.dataset != dataset {
            self.dataset = dataset.to_string();
            self.held.clear();
            self.provisional.clear();
            self.listed = false;
            self.marked = false;
        }
        &mut self.held
    }
}

/// What a follower on another host reads beside the published segments (RFC-0076 FR17): each
/// table's provisional segment, which the published catalogue leaves out, and the offchain
/// snapshots with their catalogue. A provisional segment the catalogue has stopped naming is
/// deleted from the mirror by the rule that keeps it on disk for followers: once every follower of
/// the dataset has applied the commit that stopped naming it and the grace has passed, or at most.
async fn put_follower_files(
    mirror: &dyn Mirror,
    dir: &Path,
    data_identity: &str,
    local: &Manifest,
    present: &mut Present,
) -> Result<Vec<String>> {
    use crate::remote_follow::{offchain_key, provisional_key, OFFCHAIN_CATALOGUE};
    let prefix = |k: &str| format!("{data_identity}/{k}");
    let mut put = Vec::new();
    present.of(data_identity);
    if !present.marked {
        let key = prefix(crate::remote_follow::FOLLOWERS_MARKER);
        if mirror.head(&key).await?.is_none() {
            mirror.put(&key, b"{\"followers\":true}").await?;
            put.push(crate::remote_follow::FOLLOWERS_MARKER.to_string());
        }
        present.marked = true;
    }
    let named: BTreeSet<&str> = local
        .tables
        .values()
        .flatten()
        .filter(|s| s.provisional)
        .map(|s| s.hash.as_str())
        .collect();
    for s in local.tables.values().flatten().filter(|s| s.provisional) {
        if present.provisional.contains_key(&s.hash) {
            continue;
        }
        let key = prefix(&provisional_key(&s.hash));
        if mirror.head(&key).await?.is_none() {
            let src = seal::segment_path(dir, &s.file, &s.hash);
            if !src.exists() {
                // Folded after the catalogue was read; the seal wakes the next pass.
                continue;
            }
            put_segment(mirror, &key, dir, "provisional", s, &src).await?;
            put.push(provisional_key(&s.hash));
        }
        present.provisional.insert(s.hash.clone(), None);
    }
    if !present.listed {
        match mirror
            .list(&prefix(crate::remote_follow::PROVISIONAL_DIR))
            .await
        {
            Ok(keys) => {
                for k in keys {
                    if let Some(hash) = k.rsplit('/').next().and_then(|f| f.strip_suffix(".seg")) {
                        present.provisional.entry(hash.to_string()).or_default();
                    }
                }
                present.listed = true;
            }
            Err(e) => tracing::debug!("listing provisional segments on the mirror: {e:#}"),
        }
    }
    let grace = seal::follower_grace(dir);
    let mut gone = Vec::new();
    for (hash, unnamed) in present.provisional.iter_mut() {
        if named.contains(hash.as_str()) {
            *unnamed = None;
            continue;
        }
        let since = *unnamed.get_or_insert_with(std::time::Instant::now);
        if since.elapsed() >= grace && !seal::follower_may_name(dir, hash) {
            gone.push(hash.clone());
        }
    }
    for hash in gone {
        mirror.delete(&prefix(&provisional_key(&hash))).await?;
        present.provisional.remove(&hash);
        put.push(format!("-{}", provisional_key(&hash)));
    }

    let offchain = crate::offchain::load(dir)?;
    for s in offchain.tables.values().flatten() {
        let id = ("_offchain".to_string(), s.hash.clone());
        if present.held.contains(&id) {
            continue;
        }
        let key = prefix(&offchain_key(&s.file));
        if mirror.head(&key).await?.is_none() {
            let path = crate::offchain::segment_path(dir, s);
            mirror.put_file(&key, &path, Some(&s.hash)).await?;
            put.push(offchain_key(&s.file));
        }
        present.held.insert(id);
    }
    if let Ok(bytes) = std::fs::read(crate::offchain::catalogue_path(dir)) {
        let key = prefix(OFFCHAIN_CATALOGUE);
        if mirror.get(&key).await?.as_deref() != Some(bytes.as_slice()) {
            mirror.put(&key, &bytes).await?;
            put.push(OFFCHAIN_CATALOGUE.to_string());
        }
    }
    Ok(put)
}

async fn remote_present(
    mirror: &dyn Mirror,
    prefix: &str,
    remote: &Manifest,
    known: &mut BTreeSet<(String, String)>,
) -> Result<BTreeSet<(String, String)>> {
    let mut have = BTreeSet::new();
    for (table, segs) in &remote.tables {
        for s in segs.iter().filter(|s| !s.provisional) {
            let id = (table.clone(), s.hash.clone());
            let key = format!("{prefix}/{}", parquet_key(table, &s.hash));
            if known.contains(&id) || mirror.head(&key).await?.is_some() {
                known.insert(id.clone());
                have.insert(id);
            }
        }
    }
    Ok(have)
}

fn read_local(dir: &Path) -> Result<(Vec<u8>, Manifest)> {
    let local_path = dir.join(seal::SEGMENTS_DIR).join(MANIFEST_FILE);
    let local_bytes = match std::fs::read(&local_path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            serde_json::to_vec(&Manifest::default())?
        }
        Err(e) => return Err(e).context("reading local catalogue"),
    };
    let local = serde_json::from_slice(&local_bytes).context("corrupt local catalogue")?;
    Ok((local_bytes, local))
}

/// The catalogue the mirror publishes: the local one less its provisional entries, which are never
/// uploaded (#1851). The local bytes verbatim when there are none.
fn published_catalogue(local_bytes: &[u8], local: &Manifest) -> Result<Vec<u8>> {
    if !local.tables.values().flatten().any(|s| s.provisional) {
        return Ok(local_bytes.to_vec());
    }
    let mut published = local.clone();
    for segs in published.tables.values_mut() {
        segs.retain(|s| !s.provisional);
    }
    Ok(serde_json::to_string_pretty(&published)?.into_bytes())
}

pub(crate) use nuthatch_core::mirror::{seed_tail_key, tails_digest, SeedEnvelope, SEED_FILE};

/// The envelope a publisher writes, `None` when nothing is sealed yet.
fn seed_envelope(
    local: &Manifest,
    catalogue: &[u8],
    data_identity: &str,
    chain_id: u64,
    indexed_from: u64,
    watermark: u64,
) -> Option<SeedEnvelope> {
    // Every row at or below the publisher's seal watermark is in the catalogue, so a quiet nest
    // is complete far past its last row, and a seeder need not scan the gap again.
    let last_row = local.tables.values().flatten().map(|s| s.to_block).max()?;
    let complete_through = last_row.max(watermark);
    let tails: std::collections::BTreeMap<_, _> = local
        .tables
        .iter()
        .filter_map(|(t, segs)| Some((t.clone(), segs.iter().find(|s| s.provisional)?.clone())))
        .collect();
    Some(SeedEnvelope {
        layout_version: 1,
        chain_id,
        data_identity: data_identity.to_string(),
        indexed_from,
        complete_through,
        catalogue_sha256: sha256_hex(catalogue),
        tails_sha256: tails_digest(&tails),
        tails,
    })
}

/// The publisher's start block and seal watermark, read from its store. Only a stopped nest's can be
/// opened; a running one reports both through its metrics instead.
fn stopped_publisher(dir: &Path) -> (Option<u64>, u64) {
    let Ok(store) = crate::store::Store::open_existing(&dir.join(crate::config::DB_FILE)) else {
        return (None, 0);
    };
    let start = store
        .get_meta(crate::indexer::START_BLOCK_KEY)
        .ok()
        .flatten()
        .and_then(|v| v.parse().ok());
    (start, store.sealed_through())
}

/// Upload a catalogued segment, hashed as it is read: bytes that are not the address they would be
/// stored under are refused, and quarantined.
async fn put_segment(
    mirror: &dyn Mirror,
    key: &str,
    dir: &Path,
    table: &str,
    seg: &seal::Segment,
    src: &Path,
) -> Result<()> {
    let put = mirror.put_file(key, src, Some(&seg.hash)).await;
    if put
        .as_ref()
        .is_err_and(|e| e.downcast_ref::<NotItsAddress>().is_some())
    {
        let (dir, table, seg, src) = (
            dir.to_path_buf(),
            table.to_string(),
            seg.clone(),
            src.to_path_buf(),
        );
        tokio::task::spawn_blocking(move || {
            // A shared file, or a nest a running writer holds, is the writer's to quarantine: moving it
            // from here would pull it from under that writer, and its own passes find it in their cycle.
            // Unheld is asked first: a stopped nest's verifier stays registered until its thread
            // notices, and would answer only after this publish has returned.
            let own = src.starts_with(dir.join(seal::SEGMENTS_DIR));
            if own && !crate::prune::store_is_held(&dir) {
                seal::quarantine_mismatched(&dir, &table, &seg);
            } else if seal::request_verify(&dir, &table, &seg) {
                tracing::error!(
                    "{} does not hash to its address; this process's writer verifies it now",
                    src.display()
                );
            } else {
                tracing::error!(
                    "{} does not hash to its address; left for the writer's own integrity pass",
                    src.display()
                );
            }
        })
        .await?;
    }
    put.with_context(|| format!("refusing to publish {table}'s segment {}", seg.file))
}

/// Write the seed snapshot: changed tails first, then the envelope naming them. Returns what it put.
async fn put_seed(mirror: &dyn Mirror, dir: &Path, seed: &SeedEnvelope) -> Result<Vec<String>> {
    let prefix = |k: &str| format!("{}/{k}", seed.data_identity);
    let remote_bytes = mirror.get(&prefix(SEED_FILE)).await?;
    let remote: Option<SeedEnvelope> = remote_bytes
        .as_deref()
        .and_then(|b| serde_json::from_slice(b).ok());
    let mut put = Vec::new();
    for (table, seg) in &seed.tails {
        let held = remote.as_ref().and_then(|r| r.tails.get(table));
        if held.is_some_and(|h| h.hash == seg.hash) {
            continue;
        }
        let src = seal::segment_path(dir, &seg.file, &seg.hash);
        if !src.exists() {
            // A seal folded this tail after the catalogue was read. The seal wakes the next pass.
            tracing::debug!("seed snapshot skipped: {table}'s tail was folded mid-pass");
            return Ok(put);
        }
        let key = seed_tail_key(table);
        put_segment(mirror, &prefix(&key), dir, table, seg, &src).await?;
        put.push(key);
    }
    let bytes = serde_json::to_vec_pretty(seed)?;
    if remote_bytes.as_deref() != Some(bytes.as_slice()) {
        mirror.put(&prefix(SEED_FILE), &bytes).await?;
        put.push(SEED_FILE.into());
    }
    Ok(put)
}

/// The entries of `want` a pass would upload, and how many it would skip.
async fn missing_entries<'a>(
    mirror: &dyn Mirror,
    dataset: &str,
    want: &[(String, &'a Segment)],
    remote_catalogue: Option<&[u8]>,
    present: &mut Present,
) -> Result<(Vec<(String, &'a Segment)>, usize)> {
    let remote: Manifest = match remote_catalogue {
        Some(b) => serde_json::from_slice(b).context("corrupt remote catalogue")?,
        None => Manifest::default(),
    };
    let have = remote_present(mirror, dataset, &remote, present.of(dataset)).await?;
    let (held, missing): (Vec<_>, Vec<_>) = want
        .iter()
        .cloned()
        .partition(|(t, s)| have.contains(&(t.clone(), s.hash.clone())));
    Ok((missing, held.len()))
}

pub(crate) fn identity_of(dir: &Path) -> Result<(String, String, String, u64)> {
    let m = crate::blob::build_manifest(dir, None)?;
    let cfg = crate::config::Config::load(dir)?;
    Ok((m.data_identity(), m.nid(), m.blob_hash(), cfg.nest.chain_id))
}

fn rfc3339_utc(secs: u64) -> String {
    let z = secs as i64;
    let days = z.div_euclid(86400);
    let rem = z.rem_euclid(86400) as u64;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

pub(crate) use nuthatch_core::answer::civil_from_days;

/// Reconcile `dir`'s sealed catalogue onto `target/<data_identity>/`.
pub async fn sync(dir: &Path, target: &str, dry_run: bool) -> Result<SyncReport> {
    sync_with(dir, target, dry_run, DEFAULT_PARALLELISM, None).await
}

/// [`sync`] with `parallelism` uploads in flight, reporting progress to `metrics` when given.
pub async fn sync_with(
    dir: &Path,
    target: &str,
    dry_run: bool,
    parallelism: usize,
    metrics: Option<&crate::metrics::NestMetrics>,
) -> Result<SyncReport> {
    sync_pass(
        dir,
        target,
        dry_run,
        parallelism,
        metrics,
        &mut Present::default(),
    )
    .await
}

/// [`sync`] with `followers = true`: also what a follower on another host reads (RFC-0076 FR17).
pub async fn sync_for_followers(dir: &Path, target: &str) -> Result<SyncReport> {
    let mut present = Present {
        followers: true,
        ..Present::default()
    };
    sync_pass(dir, target, false, DEFAULT_PARALLELISM, None, &mut present).await
}

/// One reconcile pass, skipping the HEAD for every segment `present` already holds.
async fn sync_pass(
    dir: &Path,
    target: &str,
    dry_run: bool,
    parallelism: usize,
    metrics: Option<&crate::metrics::NestMetrics>,
    present: &mut Present,
) -> Result<SyncReport> {
    // Keep the stopped store locked until publishing ends, so dev cannot begin a replay.
    let db = dir.join(crate::config::DB_FILE);
    let _reader = if metrics.is_none() && db.exists() {
        let store = crate::store::Store::open_existing(&db)?;
        crate::indexer::ensure_event_replay_complete(&store)?;
        Some(store)
    } else {
        None
    };
    // Before the catalogue: a seal writes its catalogue entry before its watermark, so a watermark
    // read first can only understate what the catalogue read after it holds.
    let (indexed_from, watermark) = match metrics {
        Some(m) => (m.indexed_from(), m.sealed_through()),
        None => _reader.as_ref().map_or_else(
            || stopped_publisher(dir),
            |store| {
                (
                    store
                        .get_meta(crate::indexer::START_BLOCK_KEY)
                        .ok()
                        .flatten()
                        .and_then(|v| v.parse().ok()),
                    store.sealed_through(),
                )
            },
        ),
    };
    let (local_bytes, local) = read_local(dir)?;
    let (data_identity, nid, bundle_hash, chain_id) = identity_of(dir)?;
    let mirror = open_mirror(target)?;
    let prefix = |k: &str| format!("{data_identity}/{k}");

    let remote_bytes = mirror.get(&prefix(MANIFEST_FILE)).await?;
    let catalogue = published_catalogue(&local_bytes, &local)?;
    let want = want_entries(&local);
    let (mut missing, skipped) = missing_entries(
        mirror.as_ref(),
        &data_identity,
        &want,
        remote_bytes.as_deref(),
        present,
    )
    .await?;
    // A segment quarantined before the mirror held it cannot be sent, and would hold the catalogue
    // still for good. It stays catalogued with no file, so a follower refuses rather than answers
    // short and a seed refuses naming it: dropping the entry made a seeded nest silently short.
    let lost: Vec<(String, &Segment)> = missing
        .iter()
        .filter(|(_, s)| seal::is_quarantined(dir, s))
        .cloned()
        .collect();
    if !lost.is_empty() {
        tracing::warn!(
            "publishing {data_identity} with {} quarantined segment(s) catalogued and not on the \
             mirror: {}",
            lost.len(),
            lost.iter()
                .map(|(t, s)| format!("{t} {} (blocks {}..={})", s.file, s.from_block, s.to_block))
                .collect::<Vec<_>>()
                .join(", ")
        );
        missing.retain(|(t, s)| !lost.iter().any(|(lt, l)| lt == t && l.hash == s.hash));
    }

    if dry_run {
        return Ok(SyncReport {
            dataset: data_identity,
            sealed_through: want.iter().map(|(_, s)| s.to_block).max(),
            uploaded: missing
                .iter()
                .map(|(t, s)| parquet_key(t, &s.hash))
                .collect(),
            uploaded_bytes: 0,
            skipped,
        });
    }

    if let Some(m) = metrics {
        // A quarantined segment the mirror lacks is still behind, though it is not sent.
        let behind = || missing.iter().chain(&lost);
        m.set_publish_lag_blocks(behind().map(|(_, s)| s.to_block - s.from_block + 1).sum());
        m.set_publish_pending(behind().count() as u64);
    }
    let mirror_ref = mirror.as_ref();
    let attempts: Vec<((String, String), String, Result<u64>)> =
        futures::stream::iter(missing.iter().map(|(table, seg)| {
            let src = seal::segment_path(dir, &seg.file, &seg.hash);
            let name = parquet_key(table, &seg.hash);
            let key = prefix(&name);
            async move {
                let upload = async {
                    let len = match std::fs::metadata(&src) {
                        Ok(meta) => meta.len(),
                        Err(_) => bail!(
                            "catalogue names {} but the file is missing at {}",
                            seg.file,
                            src.display()
                        ),
                    };
                    put_segment(mirror_ref, &key, dir, table, seg, &src).await?;
                    if let Some(m) = metrics {
                        m.publish_uploaded(len);
                    }
                    Ok(len)
                };
                ((table.clone(), seg.hash.clone()), name, upload.await)
            }
        }))
        .buffer_unordered(parallelism.max(1))
        .collect()
        .await;
    let mut parquet = Vec::with_capacity(attempts.len());
    let mut failed = Vec::new();
    for (id, name, attempt) in attempts {
        match attempt {
            Ok(len) => {
                present.of(&data_identity).insert(id);
                parquet.push((name, len))
            }
            Err(e) => failed.push((name, e)),
        }
    }
    if !failed.is_empty() {
        failed.sort_by(|a, b| a.0.cmp(&b.0));
        return Err(UploadFailures(failed).into());
    }
    parquet.sort();
    let uploaded_bytes = parquet.iter().map(|(_, len)| len).sum();
    let mut uploaded: Vec<String> = parquet.into_iter().map(|(name, _)| name).collect();

    let schema_path = dir.join("schema.json");
    let schema_bytes = std::fs::read(&schema_path).ok();
    let schema_sha = schema_bytes.as_ref().map(|b| sha256_hex(b));
    if let Some(bytes) = &schema_bytes {
        let remote_schema = mirror.get(&prefix("schema.json")).await?;
        if remote_schema.as_deref() != Some(bytes.as_slice()) {
            mirror.put(&prefix("schema.json"), bytes).await?;
            uploaded.push("schema.json".into());
        }
    }

    let cat_key = prefix(MANIFEST_FILE);
    if let Some(fence) = present.fence {
        current_writer(
            mirror.as_ref(),
            &crate::lease::lease_key(&data_identity),
            fence,
        )
        .await?;
        // A writer that took over from behind must not shrink what the mirror has sealed.
        if let Some(why) = behind_the_mirror(remote_bytes.as_deref(), &catalogue)? {
            tracing::info!(
                "publishing {data_identity}: {why}, so the catalogue waits until it catches up"
            );
            return Ok(SyncReport {
                dataset: data_identity,
                sealed_through: None,
                uploaded,
                uploaded_bytes,
                skipped,
            });
        }
    }
    if remote_bytes.as_deref() != Some(catalogue.as_slice()) {
        mirror
            .put_if(&cat_key, &catalogue, remote_bytes.as_deref())
            .await?;
        uploaded.push(MANIFEST_FILE.into());
    }

    let sealed_through = want.iter().map(|(_, s)| s.to_block).max();
    let tables: Vec<String> = local.tables.keys().cloned().collect();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let envelope = PublishEnvelope {
        layout_version: 1,
        nuthatch_version: env!("CARGO_PKG_VERSION").to_string(),
        chain_id,
        data_identity: data_identity.clone(),
        nid,
        bundle_hash,
        sealed_through,
        published_at: rfc3339_utc(now),
        catalogue_sha256: sha256_hex(&catalogue),
        schema_sha256: schema_sha,
        tables,
    };
    let env_bytes = serde_json::to_vec_pretty(&envelope)?;
    mirror.put(&prefix("publish.json"), &env_bytes).await?;
    uploaded.push("publish.json".into());

    // Last, so a seed snapshot never names a catalogue the mirror does not hold yet.
    if let Some(indexed_from) = indexed_from {
        let seed = seed_envelope(
            &local,
            &catalogue,
            &data_identity,
            chain_id,
            indexed_from,
            watermark,
        );
        if let Some(seed) = seed {
            uploaded.extend(put_seed(mirror.as_ref(), dir, &seed).await?);
        }
    }
    if present.followers {
        uploaded.extend(
            put_follower_files(mirror.as_ref(), dir, &data_identity, &local, present).await?,
        );
    }

    Ok(SyncReport {
        dataset: data_identity,
        sealed_through,
        uploaded,
        uploaded_bytes,
        skipped,
    })
}

/// HEAD every published file, comparing its size and, on a filesystem or when `etag_md5` declares the
/// store's ETags content MD5s, its ETag with the local segment. Returns how many were checked. `deep`
/// downloads and re-hashes instead, ignoring `etag_md5`.
pub async fn verify(dir: &Path, target: &str, deep: bool, etag_md5: bool) -> Result<usize> {
    let (data_identity, nid, bundle_hash, chain_id) = identity_of(dir)?;
    let mirror = open_mirror(target)?;
    let prefix = |k: &str| format!("{data_identity}/{k}");
    let remote_bytes = mirror
        .get(&prefix(MANIFEST_FILE))
        .await?
        .context("remote catalogue missing")?;
    let local_bytes = std::fs::read(dir.join(seal::SEGMENTS_DIR).join(MANIFEST_FILE))
        .context("reading local catalogue")?;
    let local: Manifest =
        serde_json::from_slice(&local_bytes).context("corrupt local catalogue")?;
    let catalogue = published_catalogue(&local_bytes, &local)?;
    if remote_bytes != catalogue {
        bail!("remote catalogue is not the local one less its provisional entries");
    }
    let env_bytes = mirror
        .get(&prefix("publish.json"))
        .await?
        .context("remote publish.json missing")?;
    let env: PublishEnvelope =
        serde_json::from_slice(&env_bytes).context("corrupt remote publish.json")?;
    let want = want_entries(&local);
    let sealed_through = want.iter().map(|(_, s)| s.to_block).max();
    let tables: Vec<String> = local.tables.keys().cloned().collect();
    if env.layout_version != 1 {
        bail!(
            "publish.json layout_version is {}, expected 1",
            env.layout_version
        );
    }
    if env.data_identity != data_identity {
        bail!("publish.json data_identity does not match this nest");
    }
    if env.nid != nid {
        bail!("publish.json nid does not match this nest");
    }
    if env.bundle_hash != bundle_hash {
        bail!("publish.json bundle_hash does not match this nest");
    }
    if env.chain_id != chain_id {
        bail!("publish.json chain_id does not match this nest");
    }
    if env.sealed_through != sealed_through {
        bail!("publish.json sealed_through does not match the local catalogue");
    }
    if env.tables != tables {
        bail!("publish.json tables do not match the local catalogue");
    }
    let cat_sha = sha256_hex(&catalogue);
    if env.catalogue_sha256 != cat_sha {
        bail!("publish.json catalogue_sha256 does not match the catalogue");
    }
    if let Ok(local_schema) = std::fs::read(dir.join("schema.json")) {
        let remote_schema = mirror
            .get(&prefix("schema.json"))
            .await?
            .context("remote schema.json missing")?;
        if remote_schema != local_schema {
            bail!("schema.json does not match local");
        }
        let schema_sha = sha256_hex(&local_schema);
        if env.schema_sha256.as_deref() != Some(schema_sha.as_str()) {
            bail!("publish.json schema_sha256 does not match schema.json");
        }
    }
    let mut unverified = Vec::new();
    // A store's ETag semantics are not visible over HEAD, so only the operator can say they are MD5s.
    let compare = etag_md5 || mirror.content_etags();
    for (table, seg) in &want {
        let key = prefix(&parquet_key(table, &seg.hash));
        let head = if deep {
            mirror.head(&key).await?
        } else {
            mirror.head_content(&key).await?
        }
        .with_context(|| {
            let why = if seal::is_quarantined(dir, seg) {
                ", quarantined here before it was published"
            } else {
                ""
            };
            format!(
                "missing {key}: {table} {} (blocks {}..={}){why}",
                seg.file, seg.from_block, seg.to_block
            )
        })?;
        let src = seal::segment_path(dir, &seg.file, &seg.hash);
        let local_size = std::fs::metadata(&src)
            .with_context(|| format!("stat {}", src.display()))?
            .len();
        if head.size != local_size {
            bail!(
                "{key} is {} bytes remotely, {local_size} locally",
                head.size
            );
        }
        if deep {
            let remote = mirror
                .get(&key)
                .await?
                .with_context(|| format!("downloading {key}"))?;
            let local_file = std::fs::read(&src)?;
            if sha256_hex(&remote) != sha256_hex(&local_file) {
                bail!("{key} hash does not match the local segment");
            }
            continue;
        }
        match head.e_tag.filter(|t| compare && is_md5_etag(t)) {
            Some(remote) => {
                let expected = s3_etag(&src)?;
                if !remote.eq_ignore_ascii_case(&expected) {
                    bail!(
                        "{key} has ETag {remote} but the local segment gives {expected}: either its \
                         bytes differ from the local segment or the store's ETag is not \
                         content-derived (SSE-KMS and some S3-compatible stores), and \
                         `nuthatch publish verify --deep` tells them apart"
                    );
                }
            }
            None => unverified.push(key),
        }
    }
    if let Some(first) = unverified.first() {
        if etag_md5 {
            bail!(
                "{} object(s) match by size but the store gave them no MD5 ETag to compare \
                 (first: {first}); run --deep to compare the bytes",
                unverified.len()
            );
        }
        bail!(
            "{} object(s) match by size but were not content-checked (first: {first}): pass \
             --etag-md5 if this store's ETags are the MD5 of each object, or run --deep to compare \
             the bytes",
            unverified.len()
        );
    }
    Ok(want.len())
}

/// What `nuthatch publish status` reports. Reading it puts nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub target: String,
    pub dataset: String,
    pub local_sealed_through: Option<u64>,
    pub remote_sealed_through: Option<u64>,
    pub pending_segments: usize,
    pub pending_bytes: u64,
    /// A fault the next pass would meet, as far as this read can see one.
    pub last_error: Option<String>,
}

/// Compare `dir`'s catalogue with the mirror at `target` without writing to either.
pub async fn status(dir: &Path, target: &str) -> Result<Status> {
    let (_, local) = read_local(dir)?;
    let (dataset, ..) = identity_of(dir)?;
    let mirror = open_mirror(target)?;
    let remote_catalogue = mirror.get(&format!("{dataset}/{MANIFEST_FILE}")).await?;
    let want = want_entries(&local);
    let (missing, _) = missing_entries(
        mirror.as_ref(),
        &dataset,
        &want,
        remote_catalogue.as_deref(),
        &mut Present::default(),
    )
    .await?;
    let mut last_error = None;
    let remote_sealed_through = match mirror.get(&format!("{dataset}/publish.json")).await? {
        None => None,
        Some(b) => match serde_json::from_slice::<PublishEnvelope>(&b) {
            Ok(env) => env.sealed_through,
            Err(e) => {
                last_error = Some(format!("corrupt remote publish.json: {e}"));
                None
            }
        },
    };
    let mut pending_bytes = 0;
    for (_, seg) in &missing {
        let src = seal::segment_path(dir, &seg.file, &seg.hash);
        match std::fs::metadata(&src) {
            Ok(m) => pending_bytes += m.len(),
            Err(_) => {
                last_error = Some(format!(
                    "catalogue names {} but the file is missing at {}",
                    seg.file,
                    src.display()
                ))
            }
        }
    }
    Ok(Status {
        target: target.to_string(),
        dataset,
        local_sealed_through: want.iter().map(|(_, s)| s.to_block).max(),
        remote_sealed_through,
        pending_segments: missing.len(),
        pending_bytes,
        last_error,
    })
}

/// `nuthatch publish status`.
pub async fn run_status(dir: &Path, target: &str) -> Result<()> {
    // First, so an operator sees where this nest is going even if the store cannot be reached.
    println!("target          {target}");
    let s = status(dir, target).await?;
    let block = |b: Option<u64>| b.map_or("-".to_string(), |b| b.to_string());
    println!("dataset         {}", s.dataset);
    println!("sealed_through  local {}", block(s.local_sealed_through));
    println!("                remote {}", block(s.remote_sealed_through));
    println!(
        "pending         {} segment(s), {} bytes",
        s.pending_segments, s.pending_bytes
    );
    println!(
        "last error      {}",
        s.last_error.as_deref().unwrap_or("none")
    );
    Ok(())
}

/// `nuthatch publish sync`.
pub async fn run_sync(dir: &Path, target: &str, dry_run: bool) -> Result<()> {
    let report = sync(dir, target, dry_run).await?;
    let verb = if dry_run { "would upload" } else { "uploaded" };
    println!(
        "dataset {} sealed_through {} {verb} {} skipped {}",
        report.dataset,
        report
            .sealed_through
            .map_or("none".to_string(), |b| b.to_string()),
        report.uploaded.len(),
        report.skipped
    );
    Ok(())
}

/// `dir`'s provisional tails, marked final when `apply` (#1851). The mirror withholds a provisional
/// segment until its table's next seal folds it, which on a finished chain never comes; this is the
/// operator saying it will not.
pub fn finalise(dir: &Path, apply: bool) -> Result<Vec<(String, Segment)>> {
    if !apply {
        let local = seal::load_manifest(dir)?;
        return Ok(local
            .tables
            .into_iter()
            .flat_map(|(t, segs)| segs.into_iter().map(move |s| (t.clone(), s)))
            .filter(|(_, s)| s.provisional)
            .collect());
    }
    // Held across the rewrite: a seal racing it would install a catalogue from before the flip.
    let db = dir.join(crate::config::DB_FILE);
    let _writer = if db.exists() {
        Some(crate::store::Store::open_existing(&db).with_context(|| {
            format!(
                "cannot hold {}: stop the nest before finalising its tails",
                db.display()
            )
        })?)
    } else {
        None
    };
    seal::finalise_provisional(dir)
}

/// `nuthatch publish finalise`.
pub fn run_finalise(dir: &Path, yes: bool) -> Result<()> {
    let tails = finalise(dir, yes)?;
    for (table, s) in &tails {
        println!(
            "{table}  blocks {}..{}  {} row(s)  {}",
            s.from_block, s.to_block, s.rows, s.hash
        );
    }
    match (tails.is_empty(), yes) {
        (true, _) => println!("no provisional segments"),
        (false, true) => println!(
            "finalised {} segment(s); the next `publish sync` uploads them",
            tails.len()
        ),
        (false, false) => println!(
            "{} provisional segment(s); run again with --yes to mark them final",
            tails.len()
        ),
    }
    Ok(())
}

/// `nuthatch publish verify`.
pub async fn run_verify(dir: &Path, target: &str, deep: bool, etag_md5: bool) -> Result<()> {
    let objects = verify(dir, target, deep, etag_md5).await?;
    println!("ok, {objects} object(s)");
    Ok(())
}

/// Objects uploaded at once when nobody said otherwise (RFC-0052 §3.4).
pub const DEFAULT_PARALLELISM: usize = 2;
/// The most of one segment an object-store upload holds at once.
pub const PART_BUFFER: usize = 8 * 1024 * 1024;
/// Consecutive failures on one object before the mirror reports itself dead-lettered.
const DEAD_LETTER_AFTER: u32 = 5;
/// Where a failure outside any one object's upload is counted.
const CATALOGUE: &str = "catalogue";

/// The objects a pass could not upload, by key. The pass wrote no catalogue.
#[derive(Debug)]
pub struct UploadFailures(pub Vec<(String, anyhow::Error)>);

impl std::fmt::Display for UploadFailures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys: Vec<&str> = self.0.iter().map(|(k, _)| k.as_str()).collect();
        write!(
            f,
            "{} object(s) failed to upload: {}",
            keys.len(),
            keys.join(", ")
        )?;
        if let Some((key, e)) = self.0.first() {
            write!(f, " ({key}: {e:#})")?;
        }
        Ok(())
    }
}

impl std::error::Error for UploadFailures {}

/// Consecutive failures per object. Every missing object is attempted on every pass that reaches
/// the uploads, so an object absent from a pass's failures has been published.
#[derive(Debug, Default)]
struct Failures(HashMap<String, u32>);

impl Failures {
    fn succeeded(&mut self) {
        self.0.clear();
    }

    /// Counts a failed pass and returns the objects it has just dead-lettered.
    fn failed(&mut self, e: &anyhow::Error) -> Vec<String> {
        let failed: Vec<String> = match e.downcast_ref::<UploadFailures>() {
            Some(UploadFailures(objects)) => objects.iter().map(|(k, _)| k.clone()).collect(),
            None => vec![CATALOGUE.to_string()],
        };
        // A pass that failed before uploading anything says nothing about the objects.
        if failed != [CATALOGUE] {
            self.0.retain(|key, _| failed.contains(key));
        }
        let mut dead = Vec::new();
        for key in failed {
            let count = self.0.entry(key.clone()).or_default();
            *count += 1;
            if *count == DEAD_LETTER_AFTER {
                dead.push(key);
            }
        }
        dead
    }

    fn dead(&self) -> bool {
        self.0.values().any(|n| *n >= DEAD_LETTER_AFTER)
    }
}

/// How a running nest mirrors itself (RFC-0052 S2). Operator config, never the nest's identity.
#[derive(Debug, Clone)]
pub struct Settings {
    pub target: String,
    pub interval: std::time::Duration,
    pub parallelism: usize,
    /// Also publish what a follower on another host reads (RFC-0076 FR17). Off, a pass uploads and
    /// deletes exactly what it did before followers existed.
    pub followers: bool,
    /// The writer lease's fence this process holds (RFC-0078 §5.3): the catalogue is not moved while
    /// the mirror's lease names another. `None` when failover is off.
    pub writer_fence: Option<u64>,
}

/// A running mirror. Dropping it stops the reconciler and cancels any upload in flight.
pub struct Publisher {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Publisher {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// Start mirroring `dir`, reporting under `nest`. The reconciler owns a thread and a runtime, so a
/// slow or blocking store never holds a worker the ingestion loop needs; a seal only signals it.
pub fn spawn(dir: PathBuf, nest: String, settings: Settings) -> Result<Publisher> {
    // A zero interval makes `reconcile` sync in a loop. The CLI and `[mounts.publish]` refuse it
    // already; this holds for every caller that builds `Settings` itself.
    if settings.interval.is_zero() {
        bail!("publish interval must be longer than zero");
    }
    open_mirror(&settings.target)?;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name(format!("publish-{nest}"))
        .spawn(move || {
            match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime.block_on(reconcile(dir, nest, settings, stopped)),
                Err(e) => tracing::error!("publishing {nest} did not start: {e}"),
            }
        })
        .context("starting the publisher thread")?;
    Ok(Publisher { stop: Some(stop) })
}

async fn reconcile(
    dir: PathBuf,
    nest: String,
    settings: Settings,
    mut stopped: tokio::sync::oneshot::Receiver<()>,
) {
    let metrics = crate::metrics::METRICS.nest(&nest);
    metrics.set_publish_enabled(&settings.target);
    let mut changes = seal::manifest_changes(&dir);
    let mut failures = Failures::default();
    let mut present = Present {
        followers: settings.followers,
        fence: settings.writer_fence,
        ..Present::default()
    };
    loop {
        let pass = sync_pass(
            &dir,
            &settings.target,
            false,
            settings.parallelism,
            Some(metrics.as_ref()),
            &mut present,
        );
        tokio::select! {
            _ = &mut stopped => return,
            result = pass => match result {
                Ok(report) => {
                    metrics.publish_succeeded(report.sealed_through);
                    failures.succeeded();
                }
                // Permanent: the writer has fenced itself off, and another publishes this dataset now.
                Err(e) if e.downcast_ref::<crate::lease::LostLease>().is_some() => {
                    tracing::warn!("publishing {nest} stopped: {e:#}");
                    return;
                }
                Err(e) => {
                    let dead = failures.failed(&e);
                    metrics.publish_failed(failures.dead());
                    for object in &dead {
                        tracing::error!(
                            "publishing {nest}: {object} has failed {DEAD_LETTER_AFTER} times in a \
                             row; dead-lettered, retrying at a tenth of the rate until it succeeds: {e:#}"
                        );
                    }
                    if dead.is_empty() && !failures.dead() {
                        tracing::warn!("publishing {nest} failed, will retry: {e:#}");
                    }
                }
            },
        }
        let wait = if failures.dead() {
            settings.interval.saturating_mul(10)
        } else {
            settings.interval
        };
        // Level-triggered: a missed wake-up costs one interval, never an object.
        tokio::select! {
            _ = &mut stopped => return,
            _ = tokio::time::sleep(wait) => {}
            changed = changes.changed() => {
                if changed.is_err() {
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::registry::{DecodedRow, Value as DecodedValue};
    use crate::seal::{seal_range, test_set_table_floor};
    use serde_json::json;

    #[cfg(feature = "object-store")]
    mod largest {
        use futures::stream::BoxStream;
        use object_store::path::Path;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
            PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
        };
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use std::sync::Arc;

        /// An in-memory store that remembers the largest payload any single request carried.
        #[derive(Debug, Default)]
        pub struct Largest {
            pub inner: object_store::memory::InMemory,
            pub most: Arc<AtomicUsize>,
        }

        impl std::fmt::Display for Largest {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "Largest")
            }
        }

        #[derive(Debug)]
        struct Parts(Box<dyn MultipartUpload>, Arc<AtomicUsize>);

        #[async_trait::async_trait]
        impl MultipartUpload for Parts {
            fn put_part(&mut self, data: PutPayload) -> UploadPart {
                self.1.fetch_max(data.content_length(), SeqCst);
                self.0.put_part(data)
            }
            async fn complete(&mut self) -> Result<PutResult> {
                self.0.complete().await
            }
            async fn abort(&mut self) -> Result<()> {
                self.0.abort().await
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for Largest {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> Result<PutResult> {
                self.most.fetch_max(payload.content_length(), SeqCst);
                self.inner.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> Result<Box<dyn MultipartUpload>> {
                let upload = self.inner.put_multipart_opts(location, opts).await?;
                Ok(Box::new(Parts(upload, self.most.clone())))
            }
            async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
                self.inner.get_opts(location, options).await
            }
            async fn delete(&self, location: &Path) -> Result<()> {
                self.inner.delete(location).await
            }
            fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
                self.inner.copy(from, to).await
            }
            async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
                self.inner.copy_if_not_exists(from, to).await
            }
        }
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn an_object_store_upload_never_holds_more_than_one_part() {
        use object_store::ObjectStore as _;
        let store = std::sync::Arc::new(largest::Largest::default());
        let mirror = ObjMirror {
            inner: store.clone(),
            prefix: object_store::path::Path::from("mirror"),
        };
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("segment.parquet");
        let bytes: Vec<u8> = (0..(PART_BUFFER * 5 / 2))
            .map(|i| (i % 251) as u8)
            .collect();
        std::fs::write(&src, &bytes).unwrap();

        mirror
            .put_file("t/segment.parquet", &src, None)
            .await
            .unwrap();

        let got = store
            .inner
            .get(&object_store::path::Path::from("mirror/t/segment.parquet"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert!(
            got.as_ref() == bytes.as_slice(),
            "the object differs from the file"
        );
        let most = store.most.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            most <= PART_BUFFER,
            "one request carried {most} bytes of a {} byte file",
            bytes.len()
        );
    }
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::time::Duration;

    type Shared = std::sync::Arc<dyn Mirror>;

    fn test_mirrors() -> &'static std::sync::Mutex<std::collections::HashMap<String, Shared>> {
        static MIRRORS: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, Shared>>,
        > = std::sync::OnceLock::new();
        MIRRORS.get_or_init(Default::default)
    }

    pub(super) fn test_mirror(name: &str) -> Result<Box<dyn Mirror>> {
        let mirror = test_mirrors()
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .with_context(|| format!("no test mirror {name}"))?;
        Ok(Box::new(Delegate(mirror)))
    }

    pub(crate) fn install(name: &str, mirror: Shared) -> String {
        test_mirrors()
            .lock()
            .unwrap()
            .insert(name.to_string(), mirror);
        format!("test://{name}")
    }

    struct Delegate(Shared);

    #[async_trait]
    impl Mirror for Delegate {
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
            self.0.get(key).await
        }
        async fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
            self.0.put(key, bytes).await
        }
        async fn put_file(&self, key: &str, src: &Path, x: Option<&str>) -> Result<()> {
            self.0.put_file(key, src, x).await
        }
        async fn put_if(&self, key: &str, bytes: &[u8], expected: Option<&[u8]>) -> Result<()> {
            self.0.put_if(key, bytes, expected).await
        }
        async fn head(&self, key: &str) -> Result<Option<Head>> {
            self.0.head(key).await
        }
        async fn head_content(&self, key: &str) -> Result<Option<Head>> {
            self.0.head_content(key).await
        }
        fn content_etags(&self) -> bool {
            self.0.content_etags()
        }
    }

    /// Blocks its thread outright in `put_file`, as a synchronous call on a slow disk does, until the
    /// test lets it go.
    #[derive(Default)]
    struct Blocking {
        /// Whether a put is inside the store, and whether it may leave.
        state: std::sync::Mutex<(bool, bool)>,
        changed: std::sync::Condvar,
    }

    impl Blocking {
        fn wait_until(&self, what: impl Fn(&(bool, bool)) -> bool) -> bool {
            let held = self.state.lock().unwrap();
            let (held, timed_out) = self
                .changed
                .wait_timeout_while(held, Duration::from_secs(120), |s| !what(s))
                .unwrap();
            drop(held);
            !timed_out.timed_out()
        }

        fn set(&self, f: impl FnOnce(&mut (bool, bool))) {
            f(&mut self.state.lock().unwrap());
            self.changed.notify_all();
        }
    }

    #[async_trait]
    impl Mirror for Blocking {
        async fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn put_file(&self, _: &str, _: &Path, _: Option<&str>) -> Result<()> {
            self.set(|s| s.0 = true);
            self.wait_until(|s| s.1);
            Ok(())
        }
        async fn put_if(&self, _: &str, _: &[u8], _: Option<&[u8]>) -> Result<()> {
            Ok(())
        }
        async fn head(&self, _: &str) -> Result<Option<Head>> {
            Ok(None)
        }
    }

    struct Failing;

    #[async_trait]
    impl Mirror for Failing {
        async fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn put_file(&self, key: &str, _: &Path, _: Option<&str>) -> Result<()> {
            bail!("refusing {key}")
        }
        async fn put_if(&self, _: &str, _: &[u8], _: Option<&[u8]>) -> Result<()> {
            Ok(())
        }
        async fn head(&self, _: &str) -> Result<Option<Head>> {
            Ok(None)
        }
    }

    #[derive(Default)]
    struct Counting {
        in_flight: AtomicUsize,
        most: AtomicUsize,
    }

    #[async_trait]
    impl Mirror for Counting {
        async fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn put_file(&self, _: &str, _: &Path, _: Option<&str>) -> Result<()> {
            let now = self.in_flight.fetch_add(1, SeqCst) + 1;
            self.most.fetch_max(now, SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.in_flight.fetch_sub(1, SeqCst);
            Ok(())
        }
        async fn put_if(&self, _: &str, _: &[u8], _: Option<&[u8]>) -> Result<()> {
            Ok(())
        }
        async fn head(&self, _: &str) -> Result<Option<Head>> {
            Ok(None)
        }
    }

    async fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn settings(target: String, interval: Duration, parallelism: usize) -> Settings {
        Settings {
            target,
            interval,
            parallelism,
            followers: false,
            writer_fence: None,
        }
    }

    #[test]
    fn a_zero_interval_never_starts_a_publisher() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap().to_string();
        let err = spawn(
            nest.path().to_path_buf(),
            "publish-zero".into(),
            settings(target, Duration::ZERO, 2),
        )
        .err()
        .expect("a zero interval started a publisher");
        assert!(err.to_string().contains("longer than zero"), "{err}");
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            std::fs::read_dir(mirror.path()).unwrap().count(),
            0,
            "a refused publisher still wrote to its target"
        );
    }

    #[tokio::test]
    async fn a_seal_wakes_the_publisher_long_before_its_interval() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap().to_string();
        let _publisher = spawn(
            nest.path().to_path_buf(),
            "publish-wake".into(),
            settings(target, Duration::from_secs(3600), 2),
        )
        .unwrap();
        let (identity, _, _, _) = identity_of(nest.path()).unwrap();
        let remote = mirror.path().join(&identity).join(MANIFEST_FILE);
        let local = nest.path().join(seal::SEGMENTS_DIR).join(MANIFEST_FILE);
        let matches = || std::fs::read(&remote).ok() == std::fs::read(&local).ok();
        eventually("the first pass", matches).await;
        seal_range(nest.path(), &[row(12, 9)], 12, 12)
            .unwrap()
            .expect("sealed");
        eventually("a seal to wake the mirror inside its hour", matches).await;
    }

    /// The caller's runtime and a seal both finish while the publisher is held inside a blocking
    /// store. Judged by order, not by time: a seal that waited on the store would never finish here.
    #[tokio::test(flavor = "current_thread")]
    async fn a_blocking_store_never_holds_the_callers_runtime() {
        let nest = sealed_nest();
        let store = std::sync::Arc::new(Blocking::default());
        let target = install("blocking", store.clone());
        let _publisher = spawn(
            nest.path().to_path_buf(),
            "publish-blocking".into(),
            settings(target, Duration::from_secs(3600), 1),
        )
        .unwrap();
        assert!(
            store.wait_until(|s| s.0),
            "the publisher never reached the store"
        );
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let sealing = nest.path().to_path_buf();
        let (done, sealed) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(seal_range(&sealing, &[row(12, 9)], 12, 12).map(|s| s.is_some()));
        });
        let outcome = sealed.recv_timeout(Duration::from_secs(120));
        store.set(|s| s.1 = true);
        assert!(
            matches!(outcome, Ok(Ok(true))),
            "the seal did not finish while the store held the publisher: {outcome:?}"
        );
    }

    fn refused(keys: &[&str]) -> anyhow::Error {
        UploadFailures(
            keys.iter()
                .map(|k| (k.to_string(), anyhow::anyhow!("refused")))
                .collect(),
        )
        .into()
    }

    #[test]
    fn an_object_failing_beside_others_keeps_its_own_count() {
        let mut failures = Failures::default();
        for pass in 1..DEAD_LETTER_AFTER {
            let keys: &[&str] = if pass % 2 == 0 { &["a", "b"] } else { &["a"] };
            assert!(failures.failed(&refused(keys)).is_empty());
        }
        assert_eq!(
            failures.failed(&refused(&["a", "b"])),
            vec!["a".to_string()]
        );
        assert!(failures.dead());
    }

    #[test]
    fn a_catalogue_failure_neither_resets_nor_counts_an_object() {
        let mut failures = Failures::default();
        for _ in 1..DEAD_LETTER_AFTER {
            failures.failed(&refused(&["a"]));
        }
        failures.failed(&anyhow::anyhow!("bucket unreachable"));
        assert!(!failures.dead());
        assert_eq!(failures.failed(&refused(&["a"])), vec!["a".to_string()]);
    }

    #[test]
    fn an_object_absent_from_a_failed_pass_starts_counting_again() {
        let mut failures = Failures::default();
        for _ in 1..DEAD_LETTER_AFTER {
            failures.failed(&refused(&["a"]));
        }
        // Every missing object is attempted on each pass, so a pass that failed only `b` uploaded `a`.
        failures.failed(&refused(&["b"]));
        assert_eq!(
            failures.0.get("a"),
            None,
            "a kept its count through the pass that uploaded it"
        );
        failures.failed(&refused(&["a"]));
        assert_eq!(failures.0.get("a"), Some(&1));
        assert!(!failures.dead());
    }

    #[derive(Default)]
    struct RefusingFirst {
        refused: std::sync::Mutex<Option<String>>,
        stored: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Mirror for RefusingFirst {
        async fn get(&self, _: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put(&self, _: &str, _: &[u8]) -> Result<()> {
            Ok(())
        }
        async fn put_file(&self, key: &str, _: &Path, _: Option<&str>) -> Result<()> {
            let mut refused = self.refused.lock().unwrap();
            if refused.is_none() {
                *refused = Some(key.to_string());
                bail!("refusing {key}");
            }
            self.stored.lock().unwrap().push(key.to_string());
            Ok(())
        }
        async fn put_if(&self, _: &str, _: &[u8], _: Option<&[u8]>) -> Result<()> {
            Ok(())
        }
        async fn head(&self, _: &str) -> Result<Option<Head>> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn one_refused_object_does_not_stop_the_others_uploading() {
        let nest = sealed_nest();
        seal_range(nest.path(), &[row(12, 9)], 12, 12)
            .unwrap()
            .expect("sealed");
        let mirror = std::sync::Arc::new(RefusingFirst::default());
        let target = install("refusing-first", mirror.clone());
        let e = sync_with(nest.path(), &target, false, 1, None)
            .await
            .unwrap_err();
        let UploadFailures(failed) = e.downcast_ref::<UploadFailures>().expect("per object");
        let refused = mirror.refused.lock().unwrap().clone().unwrap();
        assert_eq!(failed.len(), 1);
        assert!(
            refused.ends_with(&failed[0].0),
            "{refused} vs {}",
            failed[0].0
        );
        assert!(
            !mirror.stored.lock().unwrap().is_empty(),
            "nothing uploaded after the refusal"
        );
    }

    #[tokio::test]
    async fn repeated_failures_on_one_object_dead_letter_the_mirror() {
        let nest = sealed_nest();
        let target = install("failing", std::sync::Arc::new(Failing));
        let _publisher = spawn(
            nest.path().to_path_buf(),
            "publish-failing".into(),
            settings(target, Duration::from_millis(5), 2),
        )
        .unwrap();
        let metrics = crate::metrics::METRICS.nest("publish-failing");
        eventually("the mirror to dead-letter", || {
            metrics.publish_dead_letter()
        })
        .await;
        assert!(
            metrics.publish_errors() >= u64::from(DEAD_LETTER_AFTER),
            "{} errors",
            metrics.publish_errors()
        );
        assert!(crate::metrics::METRICS
            .render()
            .contains("nuthatch_publish_dead_letter{nest=\"publish-failing\"} 1"));
    }

    #[tokio::test]
    async fn uploads_run_in_parallel_up_to_the_bound_and_no_further() {
        let nest = tempfile::tempdir().unwrap();
        write_nest(nest.path());
        test_set_table_floor(nest.path(), 0);
        for block in 10..14 {
            seal_range(nest.path(), &[row(block, block)], block, block)
                .unwrap()
                .expect("sealed");
        }
        let counting = std::sync::Arc::new(Counting::default());
        let target = install("counting", counting.clone());
        let report = sync_with(nest.path(), &target, false, 2, None)
            .await
            .unwrap();
        let parquet = report
            .uploaded
            .iter()
            .filter(|k| k.ends_with(".parquet"))
            .count();
        assert_eq!(parquet, 4);
        assert_eq!(counting.most.load(SeqCst), 2);
    }

    struct HeadCounting {
        inner: FsMirror,
        heads: AtomicUsize,
    }

    #[async_trait]
    impl Mirror for HeadCounting {
        async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
            self.inner.get(key).await
        }
        async fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
            self.inner.put(key, bytes).await
        }
        async fn put_file(&self, key: &str, src: &Path, x: Option<&str>) -> Result<()> {
            self.inner.put_file(key, src, x).await
        }
        async fn put_if(&self, key: &str, bytes: &[u8], expected: Option<&[u8]>) -> Result<()> {
            self.inner.put_if(key, bytes, expected).await
        }
        async fn head(&self, key: &str) -> Result<Option<Head>> {
            self.heads.fetch_add(1, SeqCst);
            self.inner.head(key).await
        }
    }

    #[tokio::test]
    async fn a_running_publisher_heads_each_segment_once_not_every_pass() {
        let nest = tempfile::tempdir().unwrap();
        write_nest(nest.path());
        test_set_table_floor(nest.path(), 0);
        for block in 10..13 {
            seal_range(nest.path(), &[row(block, block)], block, block)
                .unwrap()
                .expect("sealed");
        }
        let root = tempfile::tempdir().unwrap();
        let counting = std::sync::Arc::new(HeadCounting {
            inner: FsMirror {
                root: root.path().to_path_buf(),
            },
            heads: AtomicUsize::new(0),
        });
        let target = install("head-counting", counting.clone());
        let heads = || counting.heads.swap(0, SeqCst);

        let mut present = Present::default();
        let first = sync_pass(nest.path(), &target, false, 1, None, &mut present)
            .await
            .unwrap();
        assert_eq!(
            first
                .uploaded
                .iter()
                .filter(|k| k.ends_with(".parquet"))
                .count(),
            3
        );
        heads();

        sync_pass(nest.path(), &target, false, 1, None, &mut present)
            .await
            .unwrap();
        assert_eq!(heads(), 0, "a pass re-checked segments it uploaded itself");

        // A publisher that remembers nothing, as after a restart, checks each segment once.
        let mut fresh = Present::default();
        let report = sync_pass(nest.path(), &target, false, 1, None, &mut fresh)
            .await
            .unwrap();
        assert_eq!(report.skipped, 3);
        assert_eq!(heads(), 3);
        sync_pass(nest.path(), &target, false, 1, None, &mut fresh)
            .await
            .unwrap();
        assert_eq!(
            heads(),
            0,
            "a pass re-checked segments an earlier pass found"
        );
    }

    fn row(block: u64, value: u64) -> String {
        DecodedRow {
            table: "usdc__transfer".into(),
            params: vec![(
                "value".into(),
                DecodedValue::Word32(alloy_primitives::U256::from(value).to_be_bytes::<32>()),
            )],
            block_number: block,
            block_hash: "0xbh".into(),
            block_timestamp: 1_700_000_000 + block,
            timestamps: true,
            log_index: 0,
            tx_index: None,
            tx_hash: "0xtx".into(),
            address: "0xaa".into(),
        }
        .to_json()
        .to_string()
    }

    fn write_nest(dir: &Path) {
        std::fs::write(
            dir.join("nuthatch.toml"),
            r#"[nest]
name = "t"
chain = "ethereum"
chain_id = 1
rpc_urls = ["http://127.0.0.1:1"]
schema_version = 1

[[contracts]]
alias = "usdc"
address = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
abi = "abis/usdc.json"
"#,
        )
        .unwrap();
        std::fs::create_dir_all(dir.join("abis")).unwrap();
        std::fs::write(
            dir.join("abis/usdc.json"),
            r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[{"name":"from","type":"address","indexed":true},{"name":"to","type":"address","indexed":true},{"name":"value","type":"uint256","indexed":false}]}]"#,
        )
        .unwrap();
        std::fs::write(
            dir.join("schema.json"),
            serde_json::to_string(&json!({"tables":[]})).unwrap(),
        )
        .unwrap();
    }

    fn sealed_nest() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        write_nest(dir.path());
        test_set_table_floor(dir.path(), 0);
        seal_range(dir.path(), &[row(10, 5), row(11, 7)], 10, 11)
            .unwrap()
            .expect("sealed");
        dir
    }

    fn parquet_rows(dir: &Path) -> i64 {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        fn walk(p: &Path, acc: &mut i64) {
            if p.is_dir() {
                for e in std::fs::read_dir(p).unwrap() {
                    walk(&e.unwrap().path(), acc);
                }
            } else if p.extension().and_then(|s| s.to_str()) == Some("parquet") {
                let r = SerializedFileReader::new(std::fs::File::open(p).unwrap()).unwrap();
                *acc += r.metadata().file_metadata().num_rows();
            }
        }
        let mut n = 0;
        walk(dir, &mut n);
        n
    }

    #[tokio::test]
    async fn sync_makes_the_remote_catalogue_byte_identical_and_the_rows_match() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let report = sync(nest.path(), mirror.path().to_str().unwrap(), false)
            .await
            .unwrap();
        assert!(report.uploaded.iter().any(|k| k.ends_with(".parquet")));
        assert!(report.uploaded.iter().any(|k| k == MANIFEST_FILE));
        assert!(report.uploaded.iter().any(|k| k == "publish.json"));

        let local =
            std::fs::read(nest.path().join(seal::SEGMENTS_DIR).join(MANIFEST_FILE)).unwrap();
        let remote =
            std::fs::read(mirror.path().join(&report.dataset).join(MANIFEST_FILE)).unwrap();
        assert_eq!(remote, local, "remote catalogue must be the local bytes");

        assert_eq!(
            parquet_rows(&nest.path().join(seal::SEGMENTS_DIR)),
            parquet_rows(&mirror.path().join(&report.dataset)),
            "mirrored parquet must carry the same rows as the sealed directory"
        );
    }

    /// Flip a byte of `dir`'s first final segment; its catalogue entry and path.
    fn rot_first_final(dir: &Path) -> (seal::Segment, PathBuf) {
        let manifest = seal::load_manifest(dir).unwrap();
        let seg = manifest
            .tables
            .values()
            .flatten()
            .find(|s| !s.provisional)
            .expect("a final segment")
            .clone();
        let path = seal::segment_path(dir, &seg.file, &seg.hash);
        let mut bytes = std::fs::read(&path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x01;
        std::fs::write(&path, &bytes).unwrap();
        (seg, path)
    }

    /// A publisher in the writer's process asks that writer to verify the bad segment at once, so the
    /// next publish goes ahead, the entry catalogued and its file not sent, instead of waiting up to
    /// a day for the full pass.
    #[tokio::test]
    async fn an_in_process_publisher_has_its_writer_quarantine_a_bad_segment_now() {
        let nest = sealed_nest();
        let _writer = crate::store::Store::open(&nest.path().join(crate::config::DB_FILE)).unwrap();
        let alive = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let held = alive.clone();
        seal::verify_in_background(
            nest.path().to_path_buf(),
            move || held.load(std::sync::atomic::Ordering::SeqCst),
            Duration::from_secs(3600),
        );
        let (seg, _) = rot_first_final(nest.path());
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap().to_string();
        let err = sync(nest.path(), &target, false).await.unwrap_err();
        assert!(format!("{err:#}").contains(&seg.file), "{err:#}");
        let start = std::time::Instant::now();
        while !seal::is_quarantined(nest.path(), &seg) && start.elapsed() < Duration::from_secs(30)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            seal::is_quarantined(nest.path(), &seg),
            "the writer was not asked"
        );

        let report = sync(nest.path(), &target, false).await.unwrap();
        alive.store(false, std::sync::atomic::Ordering::SeqCst);
        let catalogue = std::fs::read_to_string(
            mirror
                .path()
                .join(&report.dataset)
                .join(seal::MANIFEST_FILE),
        )
        .unwrap();
        assert!(
            catalogue.contains(&seg.hash),
            "the entry left the catalogue"
        );
        assert!(report.uploaded.iter().any(|k| k == seal::MANIFEST_FILE));
        assert!(
            !report.uploaded.iter().any(|k| k.contains(&seg.hash)),
            "{:?}",
            report.uploaded
        );
    }

    /// A nest's verifier stays registered for a moment after its nest stops. A publish in that window
    /// finds nobody holding the store, so it quarantines the segment itself before it returns.
    #[tokio::test]
    async fn a_publish_after_its_nest_stopped_quarantines_before_its_verifier_goes() {
        let nest = sealed_nest();
        let (stopping_tx, stopping_rx) = std::sync::mpsc::channel::<()>();
        let stopping = std::sync::Mutex::new(stopping_rx);
        let verifier = seal::verify_in_background(
            nest.path().to_path_buf(),
            move || {
                let _ = stopping.lock().unwrap().recv();
                false
            },
            Duration::ZERO,
        );
        let (seg, path) = rot_first_final(nest.path());
        let mirror = tempfile::tempdir().unwrap();
        let err = sync(nest.path(), mirror.path().to_str().unwrap(), false)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains(&seg.file), "{err:#}");
        let quarantined = !path.exists();
        drop(stopping_tx);
        verifier.join().unwrap();
        assert!(
            quarantined,
            "the publish left it to a verifier that was going"
        );
        assert!(seal::is_quarantined(nest.path(), &seg));
    }

    /// A publish beside a running writer refuses the bad segment by name and leaves it where it is:
    /// moving it is that writer's business, for its own nest and for a runtime's shared store.
    #[tokio::test]
    async fn publish_beside_a_writer_refuses_a_bad_segment_and_leaves_it_in_place() {
        let held = sealed_nest();
        let root = tempfile::tempdir().unwrap();
        let shared = root
            .path()
            .join(crate::runtime::DATA_DIR)
            .join("d".repeat(64));
        std::fs::create_dir_all(&shared).unwrap();
        write_nest(&shared);
        test_set_table_floor(&shared, 0);
        seal_range(&shared, &[row(10, 5), row(11, 7)], 10, 11).unwrap();
        assert!(seal::shared_store(&shared).is_some());
        let _writer = crate::store::Store::open(&held.path().join(crate::config::DB_FILE)).unwrap();
        for dir in [held.path(), shared.as_path()] {
            let (seg, path) = rot_first_final(dir);
            let bytes = std::fs::read(&path).unwrap();
            let mirror = tempfile::tempdir().unwrap();
            let err = sync(dir, mirror.path().to_str().unwrap(), false)
                .await
                .expect_err("a corrupt segment was published");
            assert!(format!("{err:#}").contains(&seg.file), "{err:#}");
            assert_eq!(
                std::fs::read(&path).unwrap(),
                bytes,
                "{} was moved",
                path.display()
            );
            assert!(!dir.join(seal::QUARANTINE_DIR).exists());
            assert!(!root.path().join(seal::QUARANTINE_DIR).exists());
        }
    }

    #[tokio::test]
    async fn a_segment_that_rotted_before_its_first_publish_is_refused_not_mirrored() {
        let nest = sealed_nest();
        let manifest = seal::load_manifest(nest.path()).unwrap();
        let (table, seg) = manifest
            .tables
            .iter()
            .flat_map(|(t, s)| s.iter().map(move |s| (t, s)))
            .find(|(_, s)| !s.provisional)
            .expect("a final segment");
        let path = seal::segment_path(nest.path(), &seg.file, &seg.hash);
        let mut bytes = std::fs::read(&path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x01;
        std::fs::write(&path, &bytes).unwrap();

        let mirror = tempfile::tempdir().unwrap();
        let synced = sync(nest.path(), mirror.path().to_str().unwrap(), false).await;
        assert!(synced.is_err(), "a corrupt segment was published");
        fn held(dir: &Path, hash: &str) -> bool {
            std::fs::read_dir(dir)
                .into_iter()
                .flatten()
                .flatten()
                .any(|e| e.file_name().to_string_lossy().contains(hash) || held(&e.path(), hash))
        }
        assert!(
            !held(mirror.path(), &seg.hash),
            "the mirror holds the corrupt bytes"
        );
        assert!(
            nest.path()
                .join(seal::QUARANTINE_DIR)
                .join(&seg.file)
                .exists(),
            "{table}'s corrupt segment was not quarantined"
        );
    }

    #[tokio::test]
    async fn a_second_sync_reuploads_a_deleted_segment() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let first = sync(nest.path(), target, false).await.unwrap();
        let parquet = first
            .uploaded
            .iter()
            .find(|k| k.ends_with(".parquet"))
            .expect("first sync uploaded parquet")
            .clone();
        std::fs::remove_file(mirror.path().join(&first.dataset).join(&parquet)).unwrap();
        let second = sync(nest.path(), target, false).await.unwrap();
        assert!(
            second.uploaded.iter().any(|k| k == &parquet),
            "missing object must be put again, got {:?}",
            second.uploaded
        );
        verify(nest.path(), target, false, false).await.unwrap();
    }

    #[tokio::test]
    async fn a_second_sync_only_puts_publish_json() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        sync(nest.path(), target, false).await.unwrap();
        let second = sync(nest.path(), target, false).await.unwrap();
        assert_eq!(
            second.uploaded,
            vec!["publish.json".to_string()],
            "idempotent: only the envelope, whose published_at moves, is rewritten"
        );
    }

    #[tokio::test]
    async fn provisional_segments_are_not_uploaded() {
        let dir = tempfile::tempdir().unwrap();
        write_nest(dir.path());
        // Default floor is 1000; one row is provisional.
        seal_range(dir.path(), &[row(1, 1)], 1, 1)
            .unwrap()
            .expect("sealed");
        let manifest = seal::load_manifest(dir.path()).unwrap();
        assert!(
            manifest.tables["usdc__transfer"][0].provisional,
            "premise: the sealed row is under the floor"
        );
        let mirror = tempfile::tempdir().unwrap();
        let report = sync(dir.path(), mirror.path().to_str().unwrap(), false)
            .await
            .unwrap();
        assert!(
            !report.uploaded.iter().any(|k| k.ends_with(".parquet")),
            "a provisional segment must not be published"
        );
        verify(dir.path(), mirror.path().to_str().unwrap(), false, false)
            .await
            .unwrap();
    }

    /// One final segment of two rows, then a provisional one-row tail, at a floor of two.
    fn nest_with_a_provisional_tail() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        write_nest(dir.path());
        test_set_table_floor(dir.path(), 2);
        seal_range(dir.path(), &[row(1, 1), row(2, 2)], 1, 2)
            .unwrap()
            .expect("sealed");
        seal_range(dir.path(), &[row(3, 3)], 3, 3)
            .unwrap()
            .expect("sealed");
        let segs = &seal::load_manifest(dir.path()).unwrap().tables["usdc__transfer"];
        assert_eq!(
            segs.iter().map(|s| s.provisional).collect::<Vec<_>>(),
            [false, true],
            "premise: a final segment and a provisional tail"
        );
        dir
    }

    fn published_entries(dataset: &Path) -> Vec<(String, Segment)> {
        let m: Manifest =
            serde_json::from_slice(&std::fs::read(dataset.join(MANIFEST_FILE)).unwrap()).unwrap();
        m.tables
            .into_iter()
            .flat_map(|(t, segs)| segs.into_iter().map(move |s| (t.clone(), s)))
            .collect()
    }

    /// #1851: the mirror withheld the provisional object but its catalogue still named it.
    #[tokio::test]
    async fn every_published_catalogue_entry_is_an_object_the_mirror_holds() {
        let nest = nest_with_a_provisional_tail();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let report = sync(nest.path(), target, false).await.unwrap();
        let dataset = mirror.path().join(&report.dataset);
        let entries = published_entries(&dataset);
        assert_eq!(entries.len(), 1, "only the final segment: {entries:?}");
        for (table, seg) in &entries {
            assert!(!seg.provisional);
            assert!(
                dataset.join(parquet_key(table, &seg.hash)).is_file(),
                "the published catalogue names {table}/{} and the mirror does not hold it",
                seg.hash
            );
        }
        verify(nest.path(), target, false, false).await.unwrap();
        let second = sync(nest.path(), target, false).await.unwrap();
        assert_eq!(second.uploaded, vec!["publish.json".to_string()]);
    }

    /// #1927: a quiet nest's provisional tail never folds, so its watermark sits far past its last
    /// final segment. That gap is not work the publisher owes: the gauge counts the blocks of the final
    /// segments the mirror lacks, and reads 0 once every one is there.
    #[tokio::test]
    async fn lag_is_zero_when_every_final_segment_is_published() {
        let nest = nest_with_a_provisional_tail();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let m = crate::metrics::METRICS.nest("publish-lag-quiet");
        m.set_publish_enabled(target);
        m.set_sealed_through(1_000);
        let report = sync_with(nest.path(), target, false, 1, Some(m.as_ref()))
            .await
            .unwrap();
        assert_eq!(
            m.publish_lag_blocks(),
            2,
            "the final segment, until the mirror holds it"
        );
        m.publish_succeeded(report.sealed_through);
        assert_eq!(report.sealed_through, Some(2));
        assert_eq!(m.publish_lag_blocks(), 0, "nothing final is unpublished");
    }

    #[tokio::test]
    async fn after_finalise_every_catalogued_row_is_fetchable_from_the_mirror() {
        let nest = nest_with_a_provisional_tail();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        sync(nest.path(), target, false).await.unwrap();

        let finalised = finalise(nest.path(), true).unwrap();
        assert_eq!(finalised.len(), 1, "one provisional tail: {finalised:?}");
        let report = sync(nest.path(), target, false).await.unwrap();
        let dataset = mirror.path().join(&report.dataset);

        let local = seal::load_manifest(nest.path()).unwrap();
        let local_rows: usize = local.tables.values().flatten().map(|s| s.rows).sum();
        let entries = published_entries(&dataset);
        let published_rows: usize = entries.iter().map(|(_, s)| s.rows).sum();
        assert_eq!((local_rows, published_rows), (3, 3));
        for (table, seg) in &entries {
            assert!(dataset.join(parquet_key(table, &seg.hash)).is_file());
        }
        assert_eq!(
            parquet_rows(&dataset),
            3,
            "every catalogued row is in the mirror"
        );
        assert_eq!(report.sealed_through, Some(3));
        verify(nest.path(), target, false, false).await.unwrap();
    }

    #[test]
    fn finalise_lists_without_yes_and_refuses_while_the_nest_is_held() {
        let nest = nest_with_a_provisional_tail();
        let before =
            std::fs::read(nest.path().join(seal::SEGMENTS_DIR).join(MANIFEST_FILE)).unwrap();
        assert_eq!(finalise(nest.path(), false).unwrap().len(), 1);
        let held = crate::store::Store::open(&nest.path().join(crate::config::DB_FILE)).unwrap();
        let err = finalise(nest.path(), true).unwrap_err();
        assert!(format!("{err:#}").contains("stop the nest"), "{err:#}");
        assert_eq!(
            std::fs::read(nest.path().join(seal::SEGMENTS_DIR).join(MANIFEST_FILE)).unwrap(),
            before,
            "neither the listing nor the refused run may touch the catalogue"
        );
        drop(held);
        assert_eq!(finalise(nest.path(), true).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn verify_accepts_a_faithful_mirror() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        sync(nest.path(), target, false).await.unwrap();
        verify(nest.path(), target, true, false).await.unwrap();
    }

    #[tokio::test]
    async fn dry_run_writes_nothing() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let report = sync(nest.path(), mirror.path().to_str().unwrap(), true)
            .await
            .unwrap();
        assert!(!report.uploaded.is_empty());
        assert!(
            std::fs::read_dir(mirror.path()).unwrap().next().is_none(),
            "dry-run must not create the prefix"
        );
    }

    #[tokio::test]
    async fn verify_fails_if_publish_json_is_gone() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let report = sync(nest.path(), target, false).await.unwrap();
        std::fs::remove_file(mirror.path().join(&report.dataset).join("publish.json")).unwrap();
        let err = verify(nest.path(), target, false, false).await.unwrap_err();
        assert!(
            err.to_string().contains("publish.json"),
            "wanted a publish.json failure, got {err}"
        );
    }

    #[tokio::test]
    async fn verify_fails_if_the_envelope_nid_is_wrong() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let report = sync(nest.path(), target, false).await.unwrap();
        let path = mirror.path().join(&report.dataset).join("publish.json");
        let mut env: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        env["nid"] = serde_json::json!("0".repeat(64));
        std::fs::write(&path, serde_json::to_vec_pretty(&env).unwrap()).unwrap();
        let err = verify(nest.path(), target, false, false).await.unwrap_err();
        assert!(
            err.to_string().contains("nid"),
            "wanted an nid failure, got {err}"
        );
    }

    #[tokio::test]
    async fn verify_fails_if_schema_json_is_gone() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let report = sync(nest.path(), target, false).await.unwrap();
        std::fs::remove_file(mirror.path().join(&report.dataset).join("schema.json")).unwrap();
        let err = verify(nest.path(), target, false, false).await.unwrap_err();
        assert!(
            err.to_string().contains("schema.json"),
            "wanted a schema.json failure, got {err}"
        );
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn a_second_memory_sync_only_puts_publish_json() {
        let nest = sealed_nest();
        let target = "memory://s1-idempotent";
        sync(nest.path(), target, false).await.unwrap();
        let second = sync(nest.path(), target, false).await.unwrap();
        assert_eq!(second.uploaded, vec!["publish.json".to_string()]);
        verify(nest.path(), target, true, false).await.unwrap();
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn object_store_put_if_refuses_a_replaced_catalogue() {
        let m = ObjMirror::from_locator("memory://s1-put-if").unwrap();
        m.put("manifest.json", b"old").await.unwrap();
        let err = m
            .put_if("manifest.json", b"new", Some(b"stale"))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("changed"),
            "wanted a changed-catalogue refusal, got {err}"
        );
    }

    /// RFC-0078 §5.3: a writer that lost its lease must not move the catalogue, and the holder may.
    #[tokio::test]
    async fn a_writer_below_the_mirrors_lease_does_not_move_the_catalogue() {
        let nest = sealed_nest();
        let mirror_dir = tempfile::tempdir().unwrap();
        let target = mirror_dir.path().display().to_string();
        let (identity, ..) = identity_of(nest.path()).unwrap();
        let mirror = open_mirror(&target).unwrap();
        let lease = crate::lease::LeaseDoc {
            owner: Some("new".into()),
            fence: 2,
            term_secs: 10,
            renewal: 1,
        };
        mirror
            .put(
                &crate::lease::lease_key(&identity),
                &serde_json::to_vec(&lease).unwrap(),
            )
            .await
            .unwrap();
        let catalogue = format!("{identity}/{MANIFEST_FILE}");

        let mut stale = Present {
            fence: Some(1),
            ..Present::default()
        };
        let e = sync_pass(nest.path(), &target, false, 1, None, &mut stale)
            .await
            .unwrap_err();
        assert_eq!(
            e.downcast_ref::<crate::lease::LostLease>(),
            Some(&crate::lease::LostLease { fence: 1 }),
            "{e:#}"
        );
        assert!(format!("{e:#}").contains("fence 2"), "{e:#}");
        assert!(
            mirror.get(&catalogue).await.unwrap().is_none(),
            "no catalogue moved"
        );

        let mut holder = Present {
            fence: Some(2),
            ..Present::default()
        };
        sync_pass(nest.path(), &target, false, 1, None, &mut holder)
            .await
            .unwrap();
        assert!(mirror.get(&catalogue).await.unwrap().is_some());
    }

    /// RFC-0078: a writer that took over from behind holds its catalogue until it covers what the
    /// mirror has sealed. Without failover nothing changes: the publisher's catalogue is the mirror's.
    #[tokio::test]
    async fn a_failover_writer_behind_the_mirror_does_not_shrink_its_catalogue() {
        let nest = sealed_nest();
        let mirror_dir = tempfile::tempdir().unwrap();
        let target = mirror_dir.path().display().to_string();
        let (identity, ..) = identity_of(nest.path()).unwrap();
        let mirror = open_mirror(&target).unwrap();
        let lease = crate::lease::LeaseDoc {
            owner: Some("taker".into()),
            fence: 2,
            term_secs: 10,
            renewal: 1,
        };
        mirror
            .put(
                &crate::lease::lease_key(&identity),
                &serde_json::to_vec(&lease).unwrap(),
            )
            .await
            .unwrap();
        let (_, local) = read_local(nest.path()).unwrap();
        let mut ahead = local.clone();
        for segs in ahead.tables.values_mut() {
            for seg in segs.iter_mut() {
                seg.to_block += 1_000;
            }
        }
        let ahead = serde_json::to_vec_pretty(&ahead).unwrap();
        let catalogue = format!("{identity}/{MANIFEST_FILE}");
        mirror.put(&catalogue, &ahead).await.unwrap();

        let mut taker = Present {
            fence: Some(2),
            ..Present::default()
        };
        sync_pass(nest.path(), &target, false, 1, None, &mut taker)
            .await
            .unwrap();
        assert_eq!(
            mirror.get(&catalogue).await.unwrap().unwrap(),
            ahead,
            "the mirror's coverage is kept"
        );

        let mut plain = Present::default();
        sync_pass(nest.path(), &target, false, 1, None, &mut plain)
            .await
            .unwrap();
        assert_ne!(
            mirror.get(&catalogue).await.unwrap().unwrap(),
            ahead,
            "without failover the publisher's catalogue is the mirror's, as before"
        );
    }

    /// The failover gate's standby seeds from a mirror its killed writer was mid-way through
    /// writing; a truncated object there is a dataset that will not open.
    #[tokio::test]
    async fn a_reader_never_sees_a_part_written_object() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let m = FsMirror { root: root.clone() };
        let whole = |i: u8| vec![i; 4 << 20];
        m.put("ds/seed.json", &whole(0)).await.unwrap();
        let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = done.clone();
        let writer = std::thread::spawn(move || {
            let m = FsMirror { root };
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let mut i = 0u8;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                i = i.wrapping_add(1);
                rt.block_on(m.put("ds/seed.json", &whole(i))).unwrap();
            }
        });
        for read in 0..300 {
            let got = m
                .get("ds/seed.json")
                .await
                .unwrap()
                .expect("the key never goes missing");
            assert_eq!(got.len(), 4 << 20, "read {read} saw a part-written object");
            assert!(
                got.iter().all(|b| *b == got[0]),
                "read {read} mixed two writes"
            );
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();
        assert_eq!(
            m.list("ds").await.unwrap(),
            vec!["ds/seed.json".to_string()]
        );
    }

    /// #2710: the catalogue's rename must not outlive a power cut that loses the segment it names.
    #[test]
    fn a_mirror_write_is_durable_before_it_returns() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let m = FsMirror { root: root.clone() };
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let trace = crate::seal::capture_durable(|| {
            rt.block_on(m.put("ds/new/seg.parquet", b"bytes")).unwrap();
        });
        use crate::seal::Durable;
        let leaf = root.join("ds/new");
        let at = |want: &Durable| trace.iter().position(|e| e == want);
        let synced = trace
            .iter()
            .position(|e| matches!(e, Durable::FileSync(p) if p.starts_with(&leaf)));
        let (Some(top), Some(mid), Some(synced), Some(entry)) = (
            at(&Durable::ParentDir(root.clone())),
            at(&Durable::ParentDir(root.join("ds"))),
            synced,
            at(&Durable::EntryDir(leaf.clone())),
        ) else {
            panic!("{trace:?}");
        };
        assert!(top < entry && mid < entry && synced < entry, "{trace:?}");
    }

    #[tokio::test]
    async fn a_write_clears_its_keys_stale_partials_and_no_others() {
        let dir = tempfile::tempdir().unwrap();
        let m = FsMirror {
            root: dir.path().to_path_buf(),
        };
        let ds = dir.path().join("ds");
        std::fs::create_dir_all(&ds).unwrap();
        let old = std::time::SystemTime::now() - STALE_PARTIAL * 2;
        let leave = |n: &str, at: std::time::SystemTime| {
            let f = std::fs::File::create(ds.join(n)).unwrap();
            f.set_modified(at).unwrap();
        };
        leave(".seed.json.aaaa.partial", old);
        leave(".seed.json.bbbb.partial", std::time::SystemTime::now());
        leave(".manifest.json.cccc.partial", old);
        m.put("ds/seed.json", b"x").await.unwrap();
        let mut left: Vec<_> = std::fs::read_dir(&ds)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                ".manifest.json.cccc.partial",
                ".seed.json.bbbb.partial",
                "seed.json"
            ],
            "only this key's partial older than the stale age goes"
        );
    }

    #[tokio::test]
    async fn concurrent_put_if_does_not_regress_the_catalogue() {
        let dir = tempfile::tempdir().unwrap();
        let m = FsMirror {
            root: dir.path().to_path_buf(),
        };
        m.put("manifest.json", b"old").await.unwrap();
        let a = m.put_if("manifest.json", b"aaa", Some(b"old"));
        let b = m.put_if("manifest.json", b"bbb", Some(b"old"));
        let (ra, rb) = tokio::join!(a, b);
        assert!(
            ra.is_ok() ^ rb.is_ok(),
            "exactly one CAS should win, got {ra:?} {rb:?}"
        );
        let got = m.get("manifest.json").await.unwrap().unwrap();
        assert!(
            got == b"aaa" || got == b"bbb",
            "winner must be one of the two new catalogues, got {got:?}"
        );
    }

    #[cfg(feature = "object-store")]
    mod s3_etags {
        use futures::stream::BoxStream;
        use md5::{Digest, Md5};
        use object_store::path::Path;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
            PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
        };
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        type Tags = Arc<Mutex<HashMap<Path, String>>>;

        /// An in-memory store whose HEAD answers with the ETag S3 computes, quoted as S3 sends it.
        #[derive(Debug, Default)]
        pub struct S3Etags {
            pub inner: object_store::memory::InMemory,
            tags: Tags,
        }

        impl S3Etags {
            /// Answers HEAD for `location` with `tag`, leaving the bytes alone, as SSE-KMS does.
            pub fn set_tag(&self, location: &str, tag: &str) {
                self.tags
                    .lock()
                    .unwrap()
                    .insert(Path::from(location), tag.to_string());
            }
        }

        impl std::fmt::Display for S3Etags {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "S3Etags")
            }
        }

        fn md5_of(payload: &PutPayload) -> [u8; 16] {
            let mut h = Md5::new();
            for chunk in payload {
                h.update(chunk);
            }
            h.finalize().into()
        }

        #[derive(Debug)]
        struct Parts {
            upload: Box<dyn MultipartUpload>,
            location: Path,
            digests: Vec<[u8; 16]>,
            tags: Tags,
        }

        #[async_trait::async_trait]
        impl MultipartUpload for Parts {
            fn put_part(&mut self, data: PutPayload) -> UploadPart {
                self.digests.push(md5_of(&data));
                self.upload.put_part(data)
            }
            async fn complete(&mut self) -> Result<PutResult> {
                let done = self.upload.complete().await?;
                let whole = Md5::digest(self.digests.concat());
                let tag = format!("{}-{}", hex::encode(whole), self.digests.len());
                self.tags.lock().unwrap().insert(self.location.clone(), tag);
                Ok(done)
            }
            async fn abort(&mut self) -> Result<()> {
                self.upload.abort().await
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for S3Etags {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> Result<PutResult> {
                let tag = hex::encode(md5_of(&payload));
                let done = self.inner.put_opts(location, payload, opts).await?;
                self.tags.lock().unwrap().insert(location.clone(), tag);
                Ok(done)
            }
            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> Result<Box<dyn MultipartUpload>> {
                let upload = self.inner.put_multipart_opts(location, opts).await?;
                Ok(Box::new(Parts {
                    upload,
                    location: location.clone(),
                    digests: Vec::new(),
                    tags: self.tags.clone(),
                }))
            }
            async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
                self.inner.get_opts(location, options).await
            }
            async fn head(&self, location: &Path) -> Result<ObjectMeta> {
                let mut meta = self.inner.head(location).await?;
                meta.e_tag = self
                    .tags
                    .lock()
                    .unwrap()
                    .get(location)
                    .map(|t| format!("\"{t}\""));
                Ok(meta)
            }
            async fn delete(&self, location: &Path) -> Result<()> {
                self.inner.delete(location).await
            }
            fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
                self.inner.copy(from, to).await
            }
            async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
                self.inner.copy_if_not_exists(from, to).await
            }
        }
    }

    fn a_parquet_key(report: &SyncReport) -> String {
        report
            .uploaded
            .iter()
            .find(|k| k.ends_with(".parquet"))
            .expect("the sync uploaded parquet")
            .clone()
    }

    /// Rewrites one object in place with bytes of the same length, as an operator with a
    /// credential and `aws s3 cp` would.
    #[cfg(feature = "object-store")]
    async fn replace_in_store(store: &dyn object_store::ObjectStore, path: &str) {
        let path = object_store::path::Path::from(path);
        let mut bytes = store
            .get(&path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xff;
        store.put(&path, bytes.into()).await.unwrap();
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn shallow_verify_catches_an_object_replaced_with_same_length_bytes() {
        let nest = sealed_nest();
        let store = std::sync::Arc::new(s3_etags::S3Etags::default());
        let target = "memory://s4-replaced";
        memory_stores()
            .lock()
            .unwrap()
            .insert(target.to_string(), store.clone());
        let report = sync(nest.path(), target, false).await.unwrap();
        verify(nest.path(), target, false, true)
            .await
            .expect("premise: with --etag-md5 shallow verify passes on the faithful mirror");

        let parquet = a_parquet_key(&report);
        let key = format!("{}/{parquet}", report.dataset);
        replace_in_store(store.as_ref(), &format!("s4-replaced/{key}")).await;

        let err = verify(nest.path(), target, false, true).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&key) && msg.contains("bytes differ"),
            "wanted a content mismatch naming {key}, got {err:#}"
        );
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn shallow_verify_fails_closed_on_an_etag_that_is_not_content_derived() {
        let nest = sealed_nest();
        let store = std::sync::Arc::new(s3_etags::S3Etags::default());
        let target = "memory://s4-opaque-etag";
        memory_stores()
            .lock()
            .unwrap()
            .insert(target.to_string(), store.clone());
        let report = sync(nest.path(), target, false).await.unwrap();
        let key = format!("{}/{}", report.dataset, a_parquet_key(&report));
        // MD5-shaped and quoted like S3's, but derived from nothing in the object.
        store.set_tag(
            &format!("s4-opaque-etag/{key}"),
            "5f2b51ca2fdc5baa31ec02e002f69aec",
        );

        let err = verify(nest.path(), target, false, true).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&key) && msg.contains("--deep"),
            "wanted a failure naming {key} and pointing at --deep, got {err:#}"
        );
        verify(nest.path(), target, true, true)
            .await
            .expect("the bytes are unchanged, so the failure was the ETag");
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn shallow_verify_does_not_pass_a_store_without_content_etags() {
        let nest = sealed_nest();
        let target = "memory://s4-counter-etags";
        let report = sync(nest.path(), target, false).await.unwrap();
        let key = format!("{}/{}", report.dataset, a_parquet_key(&report));
        replace_in_store(
            memory_store(target).as_ref(),
            &format!("s4-counter-etags/{key}"),
        )
        .await;

        let err = verify(nest.path(), target, false, true).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("no MD5 ETag") && msg.contains("--deep"),
            "an InMemory ETag counts writes, so even --etag-md5 cannot compare it: {err:#}"
        );
        let deep = verify(nest.path(), target, true, false).await.unwrap_err();
        assert!(deep.to_string().contains(&key), "{deep:#}");
    }

    #[tokio::test]
    async fn shallow_verify_catches_a_replaced_file_on_a_filesystem_mirror() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let report = sync(nest.path(), target, false).await.unwrap();
        verify(nest.path(), target, false, false).await.unwrap();

        let key = format!("{}/{}", report.dataset, a_parquet_key(&report));
        let path = mirror.path().join(&key);
        let mut bytes = std::fs::read(&path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();

        let err = verify(nest.path(), target, false, false).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&key) && msg.contains("bytes differ"),
            "wanted a content mismatch naming {key}, got {err:#}"
        );
    }

    #[cfg(feature = "object-store")]
    fn s3_etag_target(name: &str) -> (std::sync::Arc<s3_etags::S3Etags>, String) {
        let store = std::sync::Arc::new(s3_etags::S3Etags::default());
        let target = format!("memory://{name}");
        memory_stores()
            .lock()
            .unwrap()
            .insert(target.clone(), store.clone());
        (store, target)
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn without_etag_md5_a_faithful_bucket_fails_closed() {
        let nest = sealed_nest();
        let (_store, target) = s3_etag_target("s4-unflagged");
        sync(nest.path(), &target, false).await.unwrap();

        let err = verify(nest.path(), &target, false, false)
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("not content-checked")
                && msg.contains("--etag-md5")
                && msg.contains("--deep"),
            "wanted a fail-closed error naming both remedies, got {err:#}"
        );
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn without_etag_md5_a_bucket_still_fails_a_size_mismatch() {
        use object_store::ObjectStore as _;
        let nest = sealed_nest();
        let (store, target) = s3_etag_target("s4-unflagged-size");
        let report = sync(nest.path(), &target, false).await.unwrap();
        let key = format!("{}/{}", report.dataset, a_parquet_key(&report));
        let path = object_store::path::Path::from(format!("s4-unflagged-size/{key}"));
        let mut bytes = store
            .get(&path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        bytes.push(0);
        store.put(&path, bytes.into()).await.unwrap();

        let err = verify(nest.path(), &target, false, false)
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(&key) && msg.contains("bytes remotely"),
            "wanted a size mismatch naming {key}, got {err:#}"
        );
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn doctor_publish_fails_on_a_replaced_object_and_passes_a_faithful_one() {
        let nest = sealed_nest();
        let (store, target) = s3_etag_target("s4-doctor");
        let report = sync(nest.path(), &target, false).await.unwrap();
        let doctor = |etag_md5: bool| {
            crate::doctor::run(crate::cli::DoctorArgs {
                rpc: Vec::new(),
                dir: nest.path().to_string_lossy().into_owned(),
                address: None,
                json: false,
                catalogue: false,
                publish: Some(target.clone()),
                publish_etag_md5: etag_md5,
            })
        };
        doctor(true)
            .await
            .expect("a faithful mirror passes with --publish-etag-md5");
        assert!(
            doctor(false).await.is_err(),
            "without --publish-etag-md5 a bucket fails closed"
        );

        let key = format!("{}/{}", report.dataset, a_parquet_key(&report));
        replace_in_store(store.as_ref(), &format!("s4-doctor/{key}")).await;
        assert!(
            doctor(true).await.is_err(),
            "a replaced object must fail doctor"
        );
    }

    /// Expected values computed outside Rust: `split -b 8388608`, `md5` each part, `md5` of the
    /// concatenated binary digests.
    #[test]
    fn the_multipart_etag_is_the_md5_of_the_part_md5s() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("f.bin");
        let bytes: Vec<u8> = (0..20_971_520u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src, &bytes).unwrap();
        assert_eq!(s3_etag(&src).unwrap(), "0e7f77975c09731444156f23125696f6-3");

        std::fs::write(&src, b"abc").unwrap();
        assert_eq!(s3_etag(&src).unwrap(), "900150983cd24fb0d6963f7d28e17f72");
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn put_file_parts_give_the_etag_verify_expects() {
        let store = std::sync::Arc::new(s3_etags::S3Etags::default());
        let mirror = ObjMirror {
            inner: store.clone(),
            prefix: object_store::path::Path::from("mirror"),
        };
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("segment.parquet");
        let bytes: Vec<u8> = (0..(PART_BUFFER * 5 / 2))
            .map(|i| (i % 251) as u8)
            .collect();
        std::fs::write(&src, &bytes).unwrap();
        mirror
            .put_file("t/segment.parquet", &src, None)
            .await
            .unwrap();
        let head = mirror.head("t/segment.parquet").await.unwrap().unwrap();
        assert_eq!(head.e_tag, Some(s3_etag(&src).unwrap()));
    }

    /// `put_file` against `expect`: stored when the bytes it read hash to it, and nothing stored
    /// under the key, with [`NotItsAddress`], when they do not.
    async fn checks_what_it_reads(mirror: &dyn Mirror, len: usize) {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("segment.parquet");
        let bytes: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src, &bytes).unwrap();
        let right = sha256_hex(&bytes);
        let err = mirror
            .put_file("t/bad.parquet", &src, Some(&"ab".repeat(32)))
            .await
            .expect_err("bytes that are not their address were stored");
        assert_eq!(
            err.downcast_ref::<NotItsAddress>().map(|e| &e.got),
            Some(&right),
            "{err:#}"
        );
        assert!(mirror.head("t/bad.parquet").await.unwrap().is_none());
        mirror
            .put_file("t/good.parquet", &src, Some(&right))
            .await
            .unwrap();
        assert_eq!(
            mirror.get("t/good.parquet").await.unwrap().as_deref(),
            Some(bytes.as_slice())
        );
    }

    #[tokio::test]
    async fn a_filesystem_mirror_refuses_bytes_that_are_not_their_address() {
        let root = tempfile::tempdir().unwrap();
        let mirror = FsMirror {
            root: root.path().to_path_buf(),
        };
        checks_what_it_reads(&mirror, 3 << 20).await;
        let leftover: Vec<_> = files_under(root.path())
            .into_iter()
            .map(|(p, _)| p)
            .filter(|p| !p.ends_with("good.parquet"))
            .collect();
        assert!(leftover.is_empty(), "{leftover:?}");
    }

    #[cfg(feature = "object-store")]
    #[tokio::test]
    async fn an_object_store_mirror_refuses_bytes_that_are_not_their_address() {
        for len in [1000, PART_BUFFER * 5 / 2] {
            let mirror = ObjMirror {
                inner: std::sync::Arc::new(object_store::memory::InMemory::new()),
                prefix: object_store::path::Path::from("mirror"),
            };
            checks_what_it_reads(&mirror, len).await;
        }
    }

    #[test]
    fn only_md5_shaped_etags_are_compared() {
        assert!(is_md5_etag("900150983cd24fb0d6963f7d28e17f72"));
        assert!(is_md5_etag("0e7f77975c09731444156f23125696f6-3"));
        assert!(!is_md5_etag("7"), "InMemory's write counter");
        assert!(!is_md5_etag("0e7f77975c09731444156f23125696f6-"));
        assert!(!is_md5_etag("1a2b-3c4d-5e6f"));
    }

    fn files_under(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                out.extend(files_under(&p));
            } else {
                out.push((p.clone(), std::fs::read(&p).unwrap()));
            }
        }
        out.sort();
        out
    }

    #[tokio::test]
    async fn status_counts_what_a_partial_mirror_still_needs_and_writes_nothing() {
        let nest = sealed_nest();
        let mirror = tempfile::tempdir().unwrap();
        let target = mirror.path().to_str().unwrap();
        let first = sync(nest.path(), target, false).await.unwrap();
        for (block, value) in [(12, 9), (13, 4)] {
            seal_range(nest.path(), &[row(block, value)], block, block)
                .unwrap()
                .expect("sealed");
        }
        let local = seal::load_manifest(nest.path()).unwrap();
        let unpublished: u64 = local.tables["usdc__transfer"]
            .iter()
            .filter(|s| s.from_block >= 12)
            .map(|s| {
                std::fs::metadata(seal::segment_path(nest.path(), &s.file, &s.hash))
                    .unwrap()
                    .len()
            })
            .sum();
        let before = files_under(mirror.path());

        let s = status(nest.path(), target).await.unwrap();

        assert_eq!(
            files_under(mirror.path()),
            before,
            "status wrote to the mirror"
        );
        assert_eq!(s.target, target);
        assert_eq!(s.dataset, first.dataset);
        assert_eq!(s.local_sealed_through, Some(13));
        assert_eq!(s.remote_sealed_through, Some(11));
        assert_eq!(s.pending_segments, 2);
        assert_eq!(s.pending_bytes, unpublished);
        assert_eq!(s.last_error, None);

        sync(nest.path(), target, false).await.unwrap();
        let caught_up = status(nest.path(), target).await.unwrap();
        assert_eq!(caught_up.remote_sealed_through, Some(13));
        assert_eq!(
            (caught_up.pending_segments, caught_up.pending_bytes),
            (0, 0)
        );
    }

    /// #2202: an HTTP mirror's object is streamed to disk and refused past its cap, never buffered whole.
    #[tokio::test]
    async fn an_http_mirror_object_past_its_cap_is_refused() {
        let app = axum::Router::new().route(
            "/d/seg.parquet",
            axum::routing::get(|| async { vec![7u8; 4096] }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mirror = HttpMirror::new(&base).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("seg.parquet.tmp");

        let err = mirror
            .get_file("d/seg.parquet", &dest, 1024)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("larger than 1024 bytes"), "{err}");
        let got = mirror.get_file("d/seg.parquet", &dest, 4096).await.unwrap();
        assert_eq!(got, Some(sha256_hex(&[7u8; 4096])));
        assert_eq!(std::fs::read(&dest).unwrap(), vec![7u8; 4096]);
        server.abort();
    }

    /// A rate-limited public mirror answers 429 partway through a seed; the fetch waits as told and
    /// asks again rather than failing the seed.
    #[tokio::test]
    async fn an_http_mirror_retries_a_rate_limit() {
        use axum::response::IntoResponse;
        let asked = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counter = asked.clone();
        let app = axum::Router::new().route(
            "/d/seg.parquet",
            axum::routing::get(move || {
                let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    if n < 2 {
                        (
                            axum::http::StatusCode::TOO_MANY_REQUESTS,
                            [(axum::http::header::RETRY_AFTER, "0")],
                        )
                            .into_response()
                    } else {
                        vec![7u8; 64].into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mirror = HttpMirror::new(&base).unwrap();

        assert_eq!(
            mirror.get("d/seg.parquet").await.unwrap(),
            Some(vec![7u8; 64])
        );
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
        server.abort();
    }

    /// RFC-0076 FR17: a provisional segment a fold replaced stays on the mirror while a follower of
    /// its dataset may still name it, by the rule that keeps it on disk, and goes once that follower
    /// has applied the commit that stopped naming it and the grace has run.
    #[tokio::test]
    async fn a_folded_provisional_segment_leaves_the_mirror_only_once_followers_move_on() {
        const GRACE: Duration = Duration::from_millis(100);
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data").join("e".repeat(64));
        std::fs::create_dir_all(&dir).unwrap();
        write_nest(&dir);
        test_set_table_floor(&dir, 100);
        seal::set_follower_retention(&dir, GRACE, Duration::from_secs(60));
        let mirror_dir = tempfile::tempdir().unwrap();
        let target = mirror_dir.path().display().to_string();
        let mut present = Present {
            followers: true,
            ..Present::default()
        };
        async fn run(dir: &Path, target: &str, present: &mut Present) -> SyncReport {
            sync_pass(dir, target, false, 1, None, present)
                .await
                .unwrap()
        }
        macro_rules! pass {
            ($p:expr) => {
                run(&dir, &target, $p)
            };
        }
        let tail = || {
            seal::load_manifest(&dir).unwrap().tables["usdc__transfer"][0]
                .hash
                .clone()
        };
        let on_mirror = |id: &str, hash: &str| {
            mirror_dir
                .path()
                .join(id)
                .join(crate::remote_follow::provisional_key(hash))
                .exists()
        };

        seal_range(&dir, &[row(1, 1)], 1, 1).unwrap().unwrap();
        let first = tail();
        let report = pass!(&mut present).await;
        let id = report.dataset.clone();
        assert!(
            on_mirror(&id, &first),
            "a provisional segment is published for followers"
        );

        seal::follower_connected(&dir, 4242);
        seal_range(&dir, &[row(2, 2)], 2, 2).unwrap().unwrap();
        seal::catalogue_moved(&dir, (9, 2));
        let second = tail();
        assert_ne!(first, second, "premise: the second seal folded the first");
        pass!(&mut present).await;
        tokio::time::sleep(GRACE * 3).await;
        pass!(&mut present).await;
        assert!(on_mirror(&id, &second));
        assert!(
            on_mirror(&id, &first),
            "kept past the grace while the follower has not applied the commit"
        );

        seal::follower_applied(&dir, 4242, (9, 2));
        pass!(&mut present).await;
        assert!(
            !on_mirror(&id, &first),
            "deleted once the follower moved on"
        );
        assert!(on_mirror(&id, &second));

        // A provisional segment nobody follows goes after the grace, and one a previous process
        // left behind is found by listing.
        seal::follower_gone(&dir, 4242);
        seal_range(&dir, &[row(3, 3)], 3, 3).unwrap().unwrap();
        seal::catalogue_moved(&dir, (9, 3));
        let mut fresh = Present {
            followers: true,
            ..Present::default()
        };
        pass!(&mut fresh).await;
        tokio::time::sleep(GRACE * 3).await;
        pass!(&mut fresh).await;
        assert!(
            !on_mirror(&id, &second),
            "an unfollowed tail goes after the grace"
        );
        assert!(on_mirror(&id, &tail()));
    }

    /// RFC-0076 FR17: offchain snapshots go to the mirror content-addressed, and a follower on
    /// another host brings its copy up to them, each file checked against its hash.
    #[tokio::test]
    async fn offchain_snapshots_reach_a_remote_follower_verified() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data").join("e".repeat(64));
        std::fs::create_dir_all(&dir).unwrap();
        write_nest(&dir);
        let csv = root.path().join("prices.csv");
        std::fs::write(&csv, "token,price\nusdc,1\nweth,3000\n").unwrap();
        crate::offchain::drop_file(&dir, &csv, "prices").unwrap();
        let mirror_dir = tempfile::tempdir().unwrap();
        let target = mirror_dir.path().display().to_string();
        let report = sync_for_followers(&dir, &target).await.unwrap();
        let id = report.dataset;
        assert!(
            report
                .uploaded
                .iter()
                .any(|k| k == crate::remote_follow::OFFCHAIN_CATALOGUE),
            "{:?}",
            report.uploaded
        );

        let remote = crate::remote_follow::Remote::open(&target, "unused", 2048).unwrap();
        let cache = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(cache.path().join("data/t")).unwrap();
        assert!(remote
            .sync_offchain(cache.path(), "data/t", &id)
            .await
            .unwrap());
        let theirs = crate::offchain::load(&dir).unwrap();
        let ours = crate::offchain::load(&cache.path().join("data/t")).unwrap();
        let snapshot = &ours.tables["prices"][0];
        assert_eq!(snapshot.hash, theirs.tables["prices"][0].hash);
        let file = crate::offchain::segment_path(&cache.path().join("data/t"), snapshot);
        assert_eq!(
            sha256_hex(&std::fs::read(&file).unwrap()),
            snapshot.hash,
            "the copy is the bytes its catalogue names"
        );
        assert!(
            !remote
                .sync_offchain(cache.path(), "data/t", &id)
                .await
                .unwrap(),
            "nothing to do the second time"
        );

        // Bytes that do not hash to the name are refused, and no catalogue names them.
        let on_mirror = mirror_dir
            .path()
            .join(&id)
            .join(crate::remote_follow::offchain_key(&snapshot.file));
        std::fs::write(&on_mirror, b"not the snapshot").unwrap();
        let other = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(other.path().join("data/t")).unwrap();
        let refused = remote.sync_offchain(other.path(), "data/t", &id).await;
        assert!(refused.is_err(), "a tampered snapshot was taken");
        assert!(!crate::offchain::catalogue_path(&other.path().join("data/t")).exists());
        assert!(!crate::offchain::segment_path(&other.path().join("data/t"), snapshot).exists());
    }

    /// With `followers` off, which every mirror published before RFC-0076 is, a pass puts on the
    /// mirror exactly what it did in v5.13.0 and deletes nothing: no provisional segment, no
    /// offchain snapshot, however many seals and folds there have been. On, it adds only those.
    #[tokio::test]
    async fn without_followers_a_mirror_gets_exactly_what_it_did_before() {
        async fn run(followers: bool, name: &str) -> (Vec<String>, Vec<String>) {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("data").join("e".repeat(64));
            std::fs::create_dir_all(&dir).unwrap();
            write_nest(&dir);
            test_set_table_floor(&dir, 2);
            seal::set_follower_retention(&dir, Duration::ZERO, Duration::from_secs(60));
            let csv = root.path().join("prices.csv");
            std::fs::write(&csv, "token,price\nusdc,1\n").unwrap();
            crate::offchain::drop_file(&dir, &csv, "prices").unwrap();
            let target = format!("memory://{name}");
            let mut present = Present {
                followers,
                ..Present::default()
            };
            let mut reported = Vec::new();
            let mut pass = async |present: &mut Present| {
                let r = sync_pass(&dir, &target, false, 1, None, present)
                    .await
                    .unwrap();
                reported.extend(r.uploaded);
                r.dataset
            };
            seal_range(&dir, &[row(1, 1), row(2, 2)], 1, 2)
                .unwrap()
                .unwrap();
            seal_range(&dir, &[row(3, 3)], 3, 3).unwrap().unwrap();
            pass(&mut present).await;
            // A fold replaces the provisional tail with a final segment.
            seal_range(&dir, &[row(4, 4)], 4, 4).unwrap().unwrap();
            pass(&mut present).await;
            let id = pass(&mut present).await;
            let keys = open_mirror(&target).unwrap().list(&id).await.unwrap();
            let keys = keys
                .into_iter()
                .map(|k| k.trim_start_matches(&format!("{id}/")).to_string())
                .collect();
            (keys, reported)
        }
        let (off, off_reported) = run(false, "followers-off").await;
        let (on, on_reported) = run(true, "followers-on").await;
        let follower_key = |k: &String| {
            k.starts_with(crate::remote_follow::PROVISIONAL_DIR)
                || k.starts_with(crate::remote_follow::OFFCHAIN_DIR)
                || k == crate::remote_follow::FOLLOWERS_MARKER
        };
        assert!(!off.iter().any(follower_key), "followers off: {off:?}");
        assert!(
            !off_reported.iter().any(|k| k.starts_with('-')),
            "followers off deleted {off_reported:?}"
        );
        assert!(
            off.iter().filter(|k| k.ends_with(".parquet")).count() >= 2,
            "premise: final segments were published: {off:?}"
        );
        let added: Vec<&String> = on.iter().filter(|k| !off.contains(k)).collect();
        assert!(
            !added.is_empty() && added.iter().all(|k| follower_key(k)),
            "{added:?}"
        );
        assert!(
            off.iter().all(|k| on.contains(k)),
            "on: {on:?}, off: {off:?}"
        );
        assert!(
            on_reported.iter().any(|k| k.starts_with('-')),
            "premise: with followers on, the folded tail was deleted: {on_reported:?}"
        );
    }
}
