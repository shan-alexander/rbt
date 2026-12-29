//! Streaming validation of JSON documents before DataFusion registers a listing.
//!
//! DataFusion converts a JSON array into rows without checking the whole document, and can drop
//! malformed input or stop at the first closing bracket. Each listed file is read once here and
//! must be exactly one JSON array.

use anyhow::{bail, Context, Result};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::context::SessionContext;
use datafusion::object_store::{GetResult, GetResultPayload, ObjectStoreExt};
use futures::{Stream, StreamExt};
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::fmt;
use std::io::{self, BufReader, Read};

const BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Array,
    Object,
    Other,
}

/// Validates a complete JSON value, including UTF-8 and Unicode escapes, without retaining it.
struct Checked(Kind);

impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(CheckedVisitor)
    }
}

struct CheckedVisitor;

impl<'de> Visitor<'de> for CheckedVisitor {
    type Value = Checked;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_i64<E>(self, _: i64) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_u64<E>(self, _: u64) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_f64<E>(self, _: f64) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_str<E>(self, _: &str) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_unit<E>(self) -> Result<Checked, E> {
        Ok(Checked(Kind::Other))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Checked, A::Error> {
        while seq.next_element::<Checked>()?.is_some() {}
        Ok(Checked(Kind::Array))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Checked, A::Error> {
        while map.next_entry::<Checked, Checked>()?.is_some() {}
        Ok(Checked(Kind::Object))
    }
}

/// Remembers I/O failures and whether the input contained anything other than JSON whitespace.
struct TrackedRead<R> {
    inner: R,
    has_content: bool,
    io_error: Option<io::Error>,
}

impl<R: Read> Read for TrackedRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match self.inner.read(buf) {
                Ok(n) => {
                    if !self.has_content {
                        self.has_content = buf[..n]
                            .iter()
                            .any(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'));
                    }
                    return Ok(n);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    let copy = io::Error::new(e.kind(), e.to_string());
                    self.io_error = Some(e);
                    return Err(copy);
                }
            }
        }
    }
}

fn validate_json(reader: impl Read, display: &str, remote: bool) -> Result<()> {
    let mut tracked = TrackedRead {
        inner: reader,
        has_content: false,
        io_error: None,
    };
    let (parsed, trailing) = {
        let mut de = serde_json::Deserializer::from_reader(&mut tracked);
        let parsed = Checked::deserialize(&mut de);
        let trailing = if parsed.is_ok() { de.end().err() } else { None };
        (parsed, trailing)
    };

    if let Some(e) = tracked.io_error.take() {
        return Err(anyhow::Error::new(e))
            .context(format!("E_RBT_BRONZE_IO: cannot read JSON file {display}"));
    }
    if !tracked.has_content {
        bail!(
            "E_RBT_BRONZE_JSON: {display} contains only whitespace; source_format: json expects \
             an array of objects. Hint: check that the file was written completely, or write [] \
             for an empty array."
        );
    }
    let Checked(kind) = parsed.map_err(|e| {
        anyhow::anyhow!(
            "E_RBT_BRONZE_JSON: {display} is not valid JSON: {e}. Hint: fix the document \
             (trailing commas are not valid JSON) and use one array of objects per file."
        )
    })?;
    if let Some(e) = trailing {
        bail!(
            "E_RBT_BRONZE_JSON: {display} has content after the JSON document: {e}. Hint: each \
             source_format: json file must contain exactly one array; for newline-delimited \
             objects use source_format: jsonl."
        );
    }
    if kind != Kind::Array {
        let found = if kind == Kind::Object {
            "a single object"
        } else {
            "a scalar value"
        };
        let hint = if remote {
            "Hint: wrap the value in an array [...]."
        } else {
            "Hint: wrap the value in an array [...], or set force_scan: true to read it as one row."
        };
        bail!(
            "E_RBT_BRONZE_JSON: {display}: source_format: json expects an array of objects, \
             found {found}. {hint}"
        );
    }
    Ok(())
}

/// Reads remote chunks as they arrive over a bounded channel, without joining them.
struct ChannelRead<B> {
    rx: tokio::sync::mpsc::Receiver<B>,
    current: Option<B>,
    offset: usize,
}

impl<B: AsRef<[u8]>> Read for ChannelRead<B> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            if let Some(chunk) = self.current.as_ref() {
                let remaining = &chunk.as_ref()[self.offset..];
                if !remaining.is_empty() {
                    let n = remaining.len().min(buf.len());
                    buf[..n].copy_from_slice(&remaining[..n]);
                    self.offset += n;
                    return Ok(n);
                }
            }
            match self.rx.blocking_recv() {
                Some(chunk) => {
                    self.current = Some(chunk);
                    self.offset = 0;
                }
                None => return Ok(0),
            }
        }
    }
}

async fn join(worker: tokio::task::JoinHandle<Result<()>>, display: &str) -> Result<()> {
    worker
        .await
        .with_context(|| format!("E_RBT_BRONZE_IO: JSON validation task failed for {display}"))?
}

async fn validate_stream<S, B>(mut stream: S, display: String, remote: bool) -> Result<()>
where
    S: Stream<Item = datafusion::object_store::Result<B>> + Unpin,
    B: AsRef<[u8]> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<B>(2);
    let worker_display = display.clone();
    let worker = tokio::task::spawn_blocking(move || {
        validate_json(
            ChannelRead {
                rx,
                current: None,
                offset: 0,
            },
            &worker_display,
            remote,
        )
    });
    let mut stream_error = None;
    loop {
        let next = tokio::select! {
            _ = tx.closed() => break,
            next = stream.next() => next,
        };
        match next {
            Some(Ok(chunk)) => {
                if tx.send(chunk).await.is_err() {
                    break;
                }
            }
            Some(Err(e)) => {
                stream_error = Some(e);
                break;
            }
            None => break,
        }
    }
    drop(tx);
    let result = join(worker, &display).await;
    if let Some(e) = stream_error {
        return Err(anyhow::Error::new(e))
            .context(format!("E_RBT_BRONZE_IO: cannot read JSON file {display}"));
    }
    result
}

fn display_name(
    path: &str,
    url: &ListingTableUrl,
    location: &datafusion::object_store::path::Path,
    remote: bool,
) -> String {
    if !url.is_collection() && url.get_glob().is_none() && url.prefix() == location {
        return path.to_string();
    }
    let mut uri = url.get_url().clone();
    if let Ok(mut segments) = uri.path_segments_mut() {
        segments.clear();
        segments.extend(location.parts());
    }
    uri.set_query(None);
    uri.set_fragment(None);
    if !remote {
        if let Ok(file) = uri.to_file_path() {
            return file.display().to_string();
        }
    }
    uri.to_string()
}

async fn validate_object(object: GetResult, display: String, remote: bool) -> Result<()> {
    match object {
        GetResult {
            payload: GetResultPayload::File(file, _),
            ..
        } => {
            let worker_display = display.clone();
            let worker = tokio::task::spawn_blocking(move || {
                validate_json(
                    BufReader::with_capacity(BUFFER_BYTES, file),
                    &worker_display,
                    remote,
                )
            });
            join(worker, &display).await
        }
        object @ GetResult {
            payload: GetResultPayload::Stream(_),
            ..
        } => validate_stream(object.into_stream(), display, remote).await,
    }
}

/// Validate every file that a JSON listing reads, before DataFusion registers it.
///
/// Zero-byte files keep their existing handling: one beside a file with data is skipped, and a
/// local listing made only of zero-byte files is rejected by the listing checks.
pub(super) async fn validate_json_listing(
    ctx: &SessionContext,
    path: &str,
    extension: Option<&str>,
) -> Result<()> {
    let remote = crate::core::paths::is_remote_uri(path);
    let url = ListingTableUrl::parse(path)
        .with_context(|| format!("E_RBT_BRONZE_PATH: invalid bronze scan_path {path}"))?;
    let store = ctx
        .runtime_env()
        .object_store(url.object_store())
        .with_context(|| {
            format!(
                "E_RBT_BRONZE_IO: cannot access bronze scan_path {path}. \
                 Hint: register an object store for this URI in the DataFusion session."
            )
        })?;
    let state = ctx.state();
    let mut files = url
        .list_all_files(&state, store.as_ref(), extension.unwrap_or(".json"))
        .await
        .with_context(|| format!("E_RBT_BRONZE_IO: list {path}"))?;
    while let Some(meta) = files.next().await {
        let meta = meta.with_context(|| format!("E_RBT_BRONZE_IO: list {path}"))?;
        if meta.size == 0 {
            continue;
        }
        let display = display_name(path, &url, &meta.location, remote);
        let object = store
            .get(&meta.location)
            .await
            .with_context(|| format!("E_RBT_BRONZE_IO: cannot read JSON file {display}"))?;
        validate_object(object, display, remote).await?;
    }
    Ok(())
}
