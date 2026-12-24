//! ClickHouse backend adapter — SQL over the HTTP interface, Arrow results.
//!
//! Queries are POSTed to the ClickHouse HTTP endpoint (default port 8123) with
//! `default_format=ArrowStream`; the response is Arrow IPC decoded with the
//! `arrow` crate. `default_format` is used instead of a `FORMAT` suffix so DDL
//! and INSERT statements (where a trailing FORMAT clause would name the *input*
//! format) pass through unchanged.
//!
//! Result bodies are decoded incrementally and delivered through a bounded
//! channel. The producer pauses decoding when the frontend is slower, limiting
//! queued batches. ClickHouse can fail a query *after* sending HTTP 200: it
//! aborts the chunked encoding and appends an exception frame to the body. The
//! decoder therefore holds back a small
//! chunk-boundary window and detects the `__exception__` marker — whose random
//! tag is pre-announced in the `X-ClickHouse-Exception-Tag` response header —
//! before those bytes reach the Arrow decoder. Batches decoded before a
//! mid-stream failure may already have reached the frontend; the failure is
//! then surfaced as the terminal stream error.
//!
//! ClickHouse has no catalog level (its hierarchy is database → table), so a
//! single synthetic `default` catalog is exposed. Requires ClickHouse 24.3+
//! (String columns arrive as Arrow `Utf8` by default from that version).

use std::sync::Arc;
use std::time::Duration;

use arrow::buffer::Buffer;
use arrow::ipc::reader::StreamDecoder;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::BytesMut;
use queryflux_core::catalog::{ColumnDef, TableSchema};
use queryflux_core::config::{ClusterAuth, ClusterConfig};
use queryflux_core::engine_registry::{
    AuthType, ConfigField, ConnectionType, EngineDescriptor, FieldType,
};
use queryflux_core::error::{QueryFluxError, Result};
use queryflux_core::query::{BackendQueryId, ClusterGroupName, ClusterName, EngineType};
use queryflux_core::session::SessionContext;
use queryflux_core::tags::QueryTags;

use crate::{AdapterKind, BackendQueryIdSlot, SyncExecution};

/// Timeout for control-plane requests (health checks, catalog listing).
/// Query execution has no overall timeout — analytics queries can be long.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Keep at most one decoded batch waiting for a frontend consumer so large
/// batches cannot multiply the configured per-batch decode-window bound.
const RESULT_STREAM_CHANNEL_CAPACITY: usize = 1;

/// Limit raw bytes staged for decoding before yielding to frontend backpressure.
const RESULT_STREAM_CHUNK_WINDOW_BYTES: usize = 64 * 1024;

/// Cap on error-body text included in error messages.
const MAX_ERROR_BODY: usize = 2000;

/// Cap on error-response bodies read off the wire — exception text is small.
const MAX_ERROR_RESPONSE_BYTES: usize = 64 * 1024;

/// The exception frame is appended at the tail of the body (≤16 KiB per the
/// ClickHouse docs) — bound both the reverse scan on control responses and the
/// exception buffer on streamed responses.
const EXCEPTION_SCAN_WINDOW: usize = 64 * 1024;

/// Default cap on bytes consumed between decoded result batches
/// (`maxResultBufferBytes` config).
/// ClickHouse has infinite virtual tables (`system.numbers`,
/// `generateRandom()`, …). Successful multi-batch results may exceed this cap;
/// it bounds the in-flight Arrow decode window rather than the full result.
pub const DEFAULT_MAX_RESULT_BUFFER_BYTES: usize = 1 << 30; // 1 GiB

/// Parsed and validated configuration for a ClickHouse cluster.
pub struct ClickHouseConfig {
    pub endpoint: String,
    pub auth: Option<ClusterAuth>,
    pub tls_skip_verify: bool,
    /// In-flight Arrow decode-window cap in bytes.
    pub max_result_buffer_bytes: usize,
}

/// Parse the optional `maxResultBufferBytes` JSON field (positive integer).
fn parse_max_result_buffer_from_json(
    json: &serde_json::Value,
    cluster_name: &str,
) -> Result<usize> {
    match json.get("maxResultBufferBytes") {
        None => Ok(DEFAULT_MAX_RESULT_BUFFER_BYTES),
        Some(v) => v
            .as_u64()
            .filter(|&n| n >= 1)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| {
                QueryFluxError::Engine(format!(
                    "cluster '{cluster_name}': maxResultBufferBytes must be a positive integer"
                ))
            }),
    }
}

impl ClickHouseConfig {
    fn reject_non_basic_auth(auth: &Option<ClusterAuth>, cluster_name: &str) -> Result<()> {
        if let Some(a) = auth {
            if !matches!(a, ClusterAuth::Basic { .. }) {
                return Err(QueryFluxError::Engine(format!(
                    "cluster '{cluster_name}': ClickHouse only supports basic auth (username + password)"
                )));
            }
        }
        Ok(())
    }
}

impl crate::EngineConfigParseable for ClickHouseConfig {
    fn from_json(json: &serde_json::Value, cluster_name: &str) -> Result<Self> {
        use queryflux_core::engine_registry::{
            json_str, json_tls_insecure_skip_verify, parse_auth_from_config_json,
        };
        let endpoint = json_str(json, "endpoint").ok_or_else(|| {
            QueryFluxError::Engine(format!("cluster '{cluster_name}': missing endpoint"))
        })?;
        let auth = parse_auth_from_config_json(json).map_err(|e| {
            QueryFluxError::Engine(format!("cluster '{cluster_name}': invalid auth ({e})"))
        })?;
        Self::reject_non_basic_auth(&auth, cluster_name)?;
        Ok(Self {
            endpoint,
            auth,
            tls_skip_verify: json_tls_insecure_skip_verify(json),
            max_result_buffer_bytes: parse_max_result_buffer_from_json(json, cluster_name)?,
        })
    }

    fn from_cluster_config(cfg: &ClusterConfig, cluster_name: &str) -> Result<Self> {
        let endpoint = cfg.endpoint.clone().ok_or_else(|| {
            QueryFluxError::Engine(format!("cluster '{cluster_name}': missing endpoint"))
        })?;
        Self::reject_non_basic_auth(&cfg.auth, cluster_name)?;
        let max_result_buffer_bytes = match cfg.max_result_buffer_bytes {
            None => DEFAULT_MAX_RESULT_BUFFER_BYTES,
            Some(0) => {
                return Err(QueryFluxError::Engine(format!(
                    "cluster '{cluster_name}': maxResultBufferBytes must be a positive integer"
                )))
            }
            Some(n) => usize::try_from(n).unwrap_or(usize::MAX),
        };
        Ok(Self {
            endpoint,
            auth: cfg.auth.clone(),
            tls_skip_verify: cfg.tls.as_ref().is_some_and(|t| t.insecure_skip_verify),
            max_result_buffer_bytes,
        })
    }
}

/// ClickHouse adapter — executes SQL over the HTTP interface (default port
/// 8123) and incrementally decodes `ArrowStream` responses. See the module docs
/// for exception-frame handling and catalog mapping.
pub struct ClickHouseAdapter {
    pub cluster_name: ClusterName,
    pub group_name: ClusterGroupName,
    endpoint: String,
    /// Basic-auth credentials (username, password) when configured.
    basic_auth: Option<(String, String)>,
    /// In-flight Arrow decode-window cap in bytes (`maxResultBufferBytes`).
    max_result_buffer_bytes: usize,
    client: reqwest::Client,
}

impl ClickHouseAdapter {
    pub fn new(
        cluster_name: ClusterName,
        group_name: ClusterGroupName,
        config: ClickHouseConfig,
    ) -> Result<Self> {
        let mut builder = reqwest::Client::builder().connect_timeout(CONNECT_TIMEOUT);
        if config.tls_skip_verify {
            builder = builder.danger_accept_invalid_certs(true);
        }
        let client = builder.build().map_err(|e| {
            QueryFluxError::Engine(format!(
                "cluster '{}': ClickHouse HTTP client build failed: {e}",
                cluster_name.0
            ))
        })?;
        let basic_auth = match config.auth {
            Some(ClusterAuth::Basic { username, password }) => Some((username, password)),
            _ => None,
        };
        Ok(Self {
            cluster_name,
            group_name,
            endpoint: config.endpoint.trim_end_matches('/').to_string(),
            basic_auth,
            max_result_buffer_bytes: config.max_result_buffer_bytes,
            client,
        })
    }

    pub fn descriptor() -> EngineDescriptor {
        EngineDescriptor {
            engine_key: "clickHouse",
            display_name: "ClickHouse",
            description: "Real-time OLAP database. Connects via the ClickHouse HTTP interface.",
            hex: "FFCC01",
            connection_type: ConnectionType::Http,
            default_port: Some(8123),
            endpoint_example: Some("http://clickhouse:8123"),
            supported_auth: vec![AuthType::Basic],
            implemented: true,
            config_fields: vec![
                ConfigField {
                    key: "endpoint",
                    label: "Endpoint",
                    description: "HTTP base URL of the ClickHouse server.",
                    field_type: FieldType::Url,
                    required: true,
                    example: Some("http://clickhouse:8123"),
                },
                ConfigField {
                    key: "auth.type",
                    label: "Auth type",
                    description: "Must be 'basic' for ClickHouse (username + password).",
                    field_type: FieldType::Text,
                    required: false,
                    example: Some("basic"),
                },
                ConfigField {
                    key: "auth.username",
                    label: "Username",
                    description: "ClickHouse username.",
                    field_type: FieldType::Text,
                    required: false,
                    example: Some("default"),
                },
                ConfigField {
                    key: "auth.password",
                    label: "Password",
                    description: "ClickHouse password.",
                    field_type: FieldType::Secret,
                    required: false,
                    example: None,
                },
                ConfigField {
                    key: "maxResultBufferBytes",
                    label: "Max result buffer (bytes)",
                    description: "Maximum bytes QueryFlux accepts between decoded Arrow result \
                                  batches; the complete Arrow result has no total-size cap. \
                                  Control-plane TSV reads still cap the entire response. \
                                  Defaults to 1 GiB when omitted.",
                    field_type: FieldType::Number,
                    required: false,
                    example: Some("1073741824"),
                },
                ConfigField {
                    key: "tls.insecureSkipVerify",
                    label: "Skip TLS verification",
                    description: "Disable TLS certificate verification. Use only in development.",
                    field_type: FieldType::Boolean,
                    required: false,
                    example: Some("false"),
                },
            ],
        }
    }

    /// Build a query request: SQL as the POST body, everything else as URL params.
    ///
    /// `query_id` is always set so queries are traceable in `system.query_log`
    /// and so [`SyncAdapter::cancel_query`] can issue `KILL QUERY WHERE query_id = …`.
    fn query_request(&self, sql: &str, format: &str) -> reqwest::RequestBuilder {
        self.query_request_with_id(sql, format, &uuid::Uuid::new_v4().to_string())
    }

    fn query_request_with_id(
        &self,
        sql: &str,
        format: &str,
        query_id: &str,
    ) -> reqwest::RequestBuilder {
        let mut req = self
            .client
            .post(format!("{}/", self.endpoint))
            .query(&[("default_format", format), ("query_id", query_id)])
            .body(sql.to_string());
        if let Some((user, pass)) = &self.basic_auth {
            req = req.basic_auth(user, Some(pass));
        }
        req
    }

    /// Run a control-plane query (catalog listing, process counts) and return
    /// the response body as non-empty TSV lines. Values are NOT unescaped —
    /// callers that surface identifiers apply [`tsv_unescape`]. Hardened like
    /// the Arrow path: capped read, exception-frame scan, aborts propagate.
    async fn run_query_lines(&self, sql: &str) -> Result<Vec<String>> {
        let mut resp = self
            .query_request(sql, "TSV")
            .timeout(CONTROL_TIMEOUT)
            .send()
            .await
            .map_err(|e| {
                QueryFluxError::backend_transport(
                    format!("ClickHouse request failed: {e}"),
                    e.is_timeout(),
                )
            })?;
        let status = resp.status();
        let exception_code = header_string(&resp, "x-clickhouse-exception-code");
        let exception_tag = header_string(&resp, "x-clickhouse-exception-tag");
        if !status.is_success() {
            let body = read_error_body(&mut resp).await;
            return Err(clickhouse_http_error(status, exception_code, &body));
        }
        let (body, transfer_error) =
            read_body_capped(&mut resp, self.max_result_buffer_bytes).await?;
        if let Some(tag) = &exception_tag {
            if let Some(msg) = find_exception_frame(&body, tag) {
                return Err(QueryFluxError::Engine(format!(
                    "ClickHouse query failed mid-stream: {}",
                    msg.trim()
                )));
            }
        }
        if let Some(e) = transfer_error {
            return Err(QueryFluxError::backend_transport(
                format!("ClickHouse response aborted mid-stream: {e}"),
                e.is_timeout(),
            ));
        }
        Ok(String::from_utf8_lossy(&body)
            .lines()
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect())
    }
}

/// Read a response body up to `cap` bytes. A mid-stream transfer error is
/// returned alongside the bytes received so far — ClickHouse aborts the
/// chunked encoding on post-200 failures, and callers must scan those bytes
/// for the exception frame before treating the abort as a transport error.
async fn read_body_capped(
    resp: &mut reqwest::Response,
    cap: usize,
) -> Result<(Vec<u8>, Option<reqwest::Error>)> {
    let mut body: Vec<u8> = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if body.len() + chunk.len() > cap {
                    return Err(QueryFluxError::Engine(format!(
                        "ClickHouse result exceeded the {cap}-byte buffered-result cap; \
                         add a LIMIT, narrow the query, or raise maxResultBufferBytes"
                    )));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => return Ok((body, None)),
            Err(e) => return Ok((body, Some(e))),
        }
    }
}

/// Read an error-response body, capped — exception text is small, and an
/// unbounded read would bypass the buffered-result protection.
async fn read_error_body(resp: &mut reqwest::Response) -> String {
    let mut body: Vec<u8> = Vec::new();
    while body.len() < MAX_ERROR_RESPONSE_BYTES {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let room = MAX_ERROR_RESPONSE_BYTES - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            _ => break,
        }
    }
    String::from_utf8_lossy(&body).into_owned()
}

/// Decode ClickHouse TSV escape sequences (`\\`, `\t`, `\n`, `\r`, `\b`,
/// `\f`, `\0`, `\'`). Unknown escapes pass the escaped character through.
fn tsv_unescape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('0') => out.push('\0'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// Format a non-200 ClickHouse response as an engine error.
fn clickhouse_http_error(
    status: reqwest::StatusCode,
    exception_code: Option<String>,
    body: &str,
) -> QueryFluxError {
    let code = exception_code
        .map(|c| format!(", exception code {c}"))
        .unwrap_or_default();
    // Truncate on char boundaries — exception bodies can contain multi-byte text.
    let body: String = body.trim().chars().take(MAX_ERROR_BODY).collect();
    QueryFluxError::backend_http_status(
        status.as_u16(),
        format!("ClickHouse query failed (HTTP {status}{code}): {body}"),
    )
}

fn header_string(resp: &reqwest::Response, name: &str) -> Option<String> {
    resp.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(String::from)
}

/// Locate a ClickHouse `__exception__` frame appended to a response body.
///
/// Since 25.11, a query that fails after HTTP 200 was sent appends
/// `\r\n__exception__\r\n<TAG>\r\n<message>\r\n<len> <TAG>\r\n__exception__\r\n`
/// to the body, where `<TAG>` is a random per-response tag pre-announced in the
/// `X-ClickHouse-Exception-Tag` header. Both `\r\n` and bare `\n` are
/// accepted around every part of the frame (real 26.x servers already mix
/// them: CRLF markers, LF message-length separator). Returns the error
/// message when the frame is present. Older servers splice plain error text
/// into the stream instead; those surface as an Arrow decode / transfer
/// error.
fn find_exception_frame(body: &[u8], tag: &str) -> Option<String> {
    // The frame only ever lives at the tail — search a bounded window.
    let body = &body[body.len().saturating_sub(EXCEPTION_SCAN_WINDOW)..];
    // Real servers put `\r\n` around the markers (verified on 26.3–26.8), yet
    // the message-length separator is already a bare `\n` where the docs say
    // `\r\n` — so accept both separators around the markers too, lest an
    // LF-only server version slip a failed query past the scan.
    let open_crlf = format!("\r\n__exception__\r\n{tag}\r\n");
    let open_lf = format!("\n__exception__\n{tag}\n");
    let (start, open_len) = [open_crlf, open_lf]
        .iter()
        .filter_map(|o| find_last(body, o.as_bytes()).map(|at| (at, o.len())))
        .max_by_key(|&(at, _)| at)?;
    let rest = &body[start + open_len..];
    // The frame closes with `<sep><message_length> <TAG><sep>__exception__<sep>`.
    let close_crlf = format!(" {tag}\r\n__exception__\r\n");
    let close_lf = format!(" {tag}\n__exception__\n");
    let close_at = [close_crlf, close_lf]
        .iter()
        .filter_map(|c| find_last(rest, c.as_bytes()))
        .max()?;
    // Walk back over the message-length digits and the newline preceding them.
    // Observed on 26.7 the separator is a bare `\n` (the docs say `\r\n`) —
    // accept either.
    let mut msg_end = close_at;
    while msg_end > 0 && rest[msg_end - 1].is_ascii_digit() {
        msg_end -= 1;
    }
    let sep_len = if msg_end >= 2 && &rest[msg_end - 2..msg_end] == b"\r\n" {
        2
    } else if msg_end >= 1 && rest[msg_end - 1] == b'\n' {
        1
    } else {
        return None;
    };
    Some(String::from_utf8_lossy(&rest[..msg_end - sep_len]).into_owned())
}

fn find_last(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    (0..=haystack.len() - needle.len())
        .rev()
        .find(|&i| &haystack[i..i + needle.len()] == needle)
}

fn find_first(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    (0..=haystack.len() - needle.len()).find(|&i| &haystack[i..i + needle.len()] == needle)
}

/// Incrementally decodes one ClickHouse ArrowStream response.
///
/// A short suffix is retained between HTTP chunks so an exception marker split
/// at an arbitrary boundary is recognized before it is passed to Arrow. The
/// configured cap applies to bytes consumed since the last decoded batch,
/// bounding the in-flight decode window while allowing the complete result to
/// be arbitrarily large.
struct ClickHouseArrowDecoder {
    decoder: StreamDecoder,
    pending: BytesMut,
    ready: Buffer,
    exception_tag: Option<String>,
    exception_open_markers: Vec<Vec<u8>>,
    exception_body: Option<Vec<u8>>,
    max_buffered_bytes: usize,
    buffered_bytes: usize,
    emitted_batch: bool,
}

impl ClickHouseArrowDecoder {
    fn new(exception_tag: Option<String>, max_buffered_bytes: usize) -> Self {
        let exception_open_markers = exception_tag
            .as_ref()
            .map(|tag| {
                vec![
                    format!("\r\n__exception__\r\n{tag}\r\n").into_bytes(),
                    format!("\n__exception__\n{tag}\n").into_bytes(),
                ]
            })
            .unwrap_or_default();
        Self {
            decoder: StreamDecoder::new(),
            pending: BytesMut::new(),
            ready: Buffer::from(Vec::<u8>::new()),
            exception_tag,
            exception_open_markers,
            exception_body: None,
            max_buffered_bytes,
            buffered_bytes: 0,
            emitted_batch: false,
        }
    }

    fn push_chunk(&mut self, chunk: &[u8]) -> Result<()> {
        if self.exception_body.is_some() {
            return self.append_exception_bytes(chunk);
        }

        self.pending.extend_from_slice(chunk);
        if let Some(at) = self.exception_open_offset() {
            let exception_bytes = self.pending.split_off(at);
            self.append_exception_bytes(&exception_bytes)?;
        }

        Ok(())
    }

    /// Decode at most one batch so the producer can await channel capacity
    /// before decoding another batch from the same HTTP chunk.
    fn next_batch(&mut self, flush_pending: bool) -> Result<Option<RecordBatch>> {
        // Retain enough bytes to recognize either opening marker when it is
        // split across transport windows. Once an exception was detected or
        // the response ended, all remaining Arrow bytes are safe to decode.
        if self.ready.is_empty() {
            let holdback = if flush_pending || self.exception_body.is_some() {
                0
            } else {
                self.exception_open_markers
                    .iter()
                    .map(Vec::len)
                    .max()
                    .unwrap_or(0)
                    .saturating_sub(1)
            };
            let ready_len = self.pending.len().saturating_sub(holdback);
            if ready_len == 0 {
                return Ok(None);
            }
            self.ready = Buffer::from(self.pending.split_to(ready_len).freeze());
        }

        while !self.ready.is_empty() {
            // Feed at most one byte beyond the remaining allowance. This lets
            // a batch complete and reset the counter without first handing an
            // arbitrarily large transport chunk to StreamDecoder's scratch
            // buffer, while still detecting a frame that exceeds the guard.
            let allowance = self
                .max_buffered_bytes
                .saturating_sub(self.buffered_bytes)
                .saturating_add(1)
                .max(1);
            let mut window = self
                .ready
                .slice_with_length(0, self.ready.len().min(allowance));
            let before = window.len();
            let batch = self.decoder.decode(&mut window).map_err(|e| {
                let stage = if self.decoder.schema().is_none() {
                    "stream schema read"
                } else {
                    "decode"
                };
                QueryFluxError::Engine(format!("ClickHouse Arrow {stage} failed: {e}"))
            })?;
            let consumed = before - window.len();
            self.ready.advance(consumed);
            self.buffered_bytes = self.buffered_bytes.saturating_add(consumed);
            if self.buffered_bytes > self.max_buffered_bytes {
                return Err(QueryFluxError::Engine(format!(
                    "ClickHouse Arrow decode window exceeded the {}-byte buffered-result cap; \
                     reduce the server block size or raise maxResultBufferBytes",
                    self.max_buffered_bytes
                )));
            }
            if let Some(batch) = batch {
                self.buffered_bytes = 0;
                self.emitted_batch = true;
                return Ok(Some(batch));
            }
            if consumed == 0 {
                return Err(QueryFluxError::Engine(
                    "ClickHouse Arrow decoder made no progress".to_string(),
                ));
            }
        }
        Ok(None)
    }

    fn finish(&mut self, transfer_error: Option<(String, bool)>) -> Result<Option<RecordBatch>> {
        if let Some(body) = &self.exception_body {
            if let Some(tag) = &self.exception_tag {
                if let Some(msg) = find_exception_frame(body, tag) {
                    return Err(QueryFluxError::Engine(format!(
                        "ClickHouse query failed mid-stream: {}",
                        msg.trim()
                    )));
                }
            }
            if let Some((error, timed_out)) = transfer_error {
                return Err(QueryFluxError::backend_transport(
                    format!("ClickHouse response aborted mid-stream: {error}"),
                    timed_out,
                ));
            }
            return Err(QueryFluxError::Engine(
                "ClickHouse response contained an incomplete exception frame".to_string(),
            ));
        }

        if let Some((error, timed_out)) = transfer_error {
            return Err(QueryFluxError::backend_transport(
                format!("ClickHouse response aborted mid-stream: {error}"),
                timed_out,
            ));
        }

        self.decoder.finish().map_err(|e| {
            QueryFluxError::backend_failure(format!(
                "ClickHouse Arrow stream ended unexpectedly: {e}"
            ))
        })?;

        // DDL and INSERT responses have no body and therefore no schema. A
        // zero-row SELECT does carry a schema but no RecordBatch; forward one
        // empty batch so dispatch frames it as a result set rather than an OK.
        if !self.emitted_batch {
            if let Some(schema) = self.decoder.schema() {
                self.emitted_batch = true;
                return Ok(Some(RecordBatch::new_empty(schema)));
            }
        }
        Ok(None)
    }

    fn exception_open_offset(&self) -> Option<usize> {
        self.exception_open_markers
            .iter()
            .filter_map(|marker| find_first(&self.pending, marker))
            .min()
    }

    fn append_exception_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        let body = self.exception_body.get_or_insert_with(Vec::new);
        if body.len().saturating_add(bytes.len()) > EXCEPTION_SCAN_WINDOW {
            return Err(QueryFluxError::Engine(format!(
                "ClickHouse exception frame exceeded the {EXCEPTION_SCAN_WINDOW}-byte guard"
            )));
        }
        body.extend_from_slice(bytes);
        Ok(())
    }
}

async fn send_decoded_batches(
    decoder: &mut ClickHouseArrowDecoder,
    batch_tx: &tokio::sync::mpsc::Sender<Result<RecordBatch>>,
    flush_pending: bool,
) -> Result<bool> {
    while let Some(batch) = decoder.next_batch(flush_pending)? {
        if batch_tx.send(Ok(batch)).await.is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn stream_arrow_response(
    mut resp: reqwest::Response,
    exception_tag: Option<String>,
    max_buffered_bytes: usize,
    batch_tx: &tokio::sync::mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    let mut decoder = ClickHouseArrowDecoder::new(exception_tag, max_buffered_bytes);
    let window_bytes = max_buffered_bytes.clamp(1, RESULT_STREAM_CHUNK_WINDOW_BYTES);
    let transfer_error = loop {
        let next_chunk = tokio::select! {
            _ = batch_tx.closed() => return Ok(()),
            chunk = resp.chunk() => chunk,
        };
        match next_chunk {
            Ok(Some(chunk)) => {
                // Do not copy or decode a whole transport chunk before yielding
                // to the consumer; a single chunk may contain many IPC batches.
                for window in chunk.chunks(window_bytes) {
                    decoder.push_chunk(window)?;
                    if !send_decoded_batches(&mut decoder, batch_tx, false).await? {
                        return Ok(());
                    }
                }
            }
            Ok(None) => break None,
            Err(error) => break Some((error.to_string(), error.is_timeout())),
        }
    };
    if transfer_error.is_none()
        && decoder.exception_body.is_none()
        && !send_decoded_batches(&mut decoder, batch_tx, true).await?
    {
        return Ok(());
    }
    if let Some(batch) = decoder.finish(transfer_error)? {
        let _ = batch_tx.send(Ok(batch)).await;
    }
    Ok(())
}

/// Split a `DESCRIBE TABLE` TSV line into a column definition.
/// Line shape: `name\ttype\tdefault_type\tdefault_expression\t…`.
fn parse_describe_line(line: &str) -> Option<ColumnDef> {
    let mut fields = line.split('\t');
    let name = tsv_unescape(fields.next()?);
    let raw_type = fields.next().unwrap_or("String");
    let (data_type, nullable) = strip_nullable(raw_type);
    Some(ColumnDef {
        name,
        data_type: data_type.to_string(),
        nullable,
    })
}

/// `Nullable(String)` → (`String`, true); anything else passes through as not null.
fn strip_nullable(raw: &str) -> (&str, bool) {
    raw.strip_prefix("Nullable(")
        .and_then(|s| s.strip_suffix(')'))
        .map_or((raw, false), |inner| (inner, true))
}

/// Backtick-escape a ClickHouse identifier. Backslashes are escaped too —
/// ClickHouse interprets backslash escapes inside back-quoted identifiers.
fn escape_ident(ident: &str) -> String {
    format!("`{}`", ident.replace('\\', "\\\\").replace('`', "``"))
}

/// Wrap `sql` in `EXECUTE AS {user} {sql}` for `queryAuth: impersonate`.
///
/// Requires ClickHouse 25.11+ with `access_control_improvements.allow_impersonate_user = 1`
/// and `GRANT IMPERSONATE ON {user} TO {service_account}` — QueryFlux cannot verify either
/// remotely, so an unsupported/ungranted server surfaces this as an ordinary ClickHouse
/// query error (caught by the normal error path in `execute_as_arrow`), not a startup
/// failure. **Self-hosted only** — not supported on ClickHouse Cloud.
///
/// Only safe for a single statement: `EXECUTE AS` applies to the one query that follows it,
/// so multi-statement `sql` would only impersonate the first statement while running the
/// rest as the service account. QueryFlux's ClickHouse HTTP path already sends one
/// statement per request, so this holds today but would need revisiting if that changes.
fn wrap_execute_as(user: &str, sql: &str) -> String {
    format!("EXECUTE AS {} {}", escape_ident(user), sql.trim())
}

/// True when `id` is safe to interpolate into `KILL QUERY WHERE query_id = '…'`.
/// QueryFlux mints UUIDs; this also rejects anything a confused caller might pass.
fn is_safe_query_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// `KILL QUERY WHERE query_id = '<id>'`, or `None` if `id` is not safe.
fn kill_query_sql(id: &str) -> Option<String> {
    is_safe_query_id(id).then(|| format!("KILL QUERY WHERE query_id = '{id}'"))
}

/// True when an error carries ClickHouse's UNKNOWN_TABLE (60) or
/// UNKNOWN_DATABASE (81) exception code — the codes `clickhouse_http_error`
/// embeds in the message it formats.
fn is_unknown_table_error(e: &QueryFluxError) -> bool {
    let msg = e.to_string();
    msg.contains("exception code 60)") || msg.contains("exception code 81)")
}

#[async_trait]
impl crate::SyncAdapter for ClickHouseAdapter {
    async fn execute_as_arrow(
        &self,
        sql: &str,
        session: &SessionContext,
        credentials: &queryflux_auth::QueryCredentials,
        tags: &QueryTags,
        // Dispatch interpolates params into the SQL before calling — this
        // adapter reports `supports_native_params() == false` (the default).
        _params: &queryflux_core::params::QueryParams,
        _hints: queryflux_sql::classify::ExecutionHints,
        id_slot: &BackendQueryIdSlot,
    ) -> Result<SyncExecution> {
        let query_id = uuid::Uuid::new_v4().to_string();
        id_slot.publish(query_id.clone());
        // `passthrough`/`tokenExchange` never reach here — startup validation
        // (`query_auth_supported`) rejects them for ClickHouse, and `serviceAccount` is a
        // no-op below. `impersonate` is the only mode ClickHouse adapts SQL for.
        let effective_sql = match credentials {
            queryflux_auth::QueryCredentials::Impersonate { user } => wrap_execute_as(user, sql),
            _ => sql.to_string(),
        };
        let mut req = self.query_request_with_id(&effective_sql, "ArrowStream", &query_id);
        if let Some(db) = session.database_hint() {
            req = req.query(&[("database", db)]);
        }
        if !tags.is_empty() {
            // `log_comment` surfaces the tags in system.query_log for audits.
            // Note: rejected by servers for users with the readonly=1 profile;
            // use readonly=2 (or a non-readonly service account) with tags.
            let tag_json = serde_json::to_string(tags).unwrap_or_default();
            req = req.query(&[("log_comment", tag_json.as_str())]);
        }

        let mut resp = req.send().await.map_err(|e| {
            QueryFluxError::backend_transport(
                format!("ClickHouse request failed: {e}"),
                e.is_timeout(),
            )
        })?;
        let status = resp.status();
        let exception_code = header_string(&resp, "x-clickhouse-exception-code");
        let exception_tag = header_string(&resp, "x-clickhouse-exception-tag");

        if !status.is_success() {
            let body = read_error_body(&mut resp).await;
            return Err(clickhouse_http_error(status, exception_code, &body));
        }

        let (batch_tx, batch_rx) =
            tokio::sync::mpsc::channel::<Result<RecordBatch>>(RESULT_STREAM_CHANNEL_CAPACITY);
        let (stats_tx, stats_rx) = tokio::sync::oneshot::channel();
        let max_buffered_bytes = self.max_result_buffer_bytes;
        tokio::spawn(async move {
            if let Err(error) =
                stream_arrow_response(resp, exception_tag, max_buffered_bytes, &batch_tx).await
            {
                let _ = batch_tx.send(Err(error)).await;
            }
            // X-ClickHouse-Summary is a snapshot taken at header-flush time and
            // undercounts in streaming mode — send None rather than wrong numbers.
            let _ = stats_tx.send(None);
        });

        Ok(SyncExecution {
            stream: Box::pin(tokio_stream::wrappers::ReceiverStream::new(batch_rx)),
            stats: stats_rx,
            affected_rows: None,
        })
    }

    fn engine_type(&self) -> EngineType {
        EngineType::ClickHouse
    }

    async fn cancel_query(&self, backend_id: &BackendQueryId) -> Result<()> {
        let Some(sql) = kill_query_sql(&backend_id.0) else {
            tracing::debug!(
                cluster = %self.cluster_name,
                query_id = %backend_id,
                "ClickHouse cancel skipped: query_id is not a safe identifier"
            );
            return Ok(());
        };
        match self.run_query_lines(&sql).await {
            Ok(_) => {
                tracing::debug!(
                    cluster = %self.cluster_name,
                    query_id = %backend_id,
                    "ClickHouse KILL QUERY issued"
                );
            }
            Err(e) => {
                // Best-effort: the query may already have finished.
                tracing::debug!(
                    cluster = %self.cluster_name,
                    query_id = %backend_id,
                    error = %e,
                    "ClickHouse KILL QUERY failed (ignored)"
                );
            }
        }
        Ok(())
    }

    async fn health_check(&self) -> bool {
        // `/ping` is ClickHouse's dedicated auth-free liveness endpoint.
        let url = format!("{}/ping", self.endpoint);
        match self.client.get(&url).timeout(CONTROL_TIMEOUT).send().await {
            Ok(resp) => resp.status().is_success(),
            Err(e) => {
                tracing::warn!(
                    cluster = %self.cluster_name,
                    error = %e,
                    "ClickHouse health check ping failed"
                );
                false
            }
        }
    }

    async fn fetch_running_query_count(&self) -> Option<u64> {
        // All actively executing queries on the server — not just those routed
        // through QueryFlux — so the reconciler sees true engine load.
        let lines = self
            .run_query_lines("SELECT count() FROM system.processes")
            .await
            .ok()?;
        lines.first()?.parse().ok()
    }

    async fn list_catalogs(&self) -> Result<Vec<String>> {
        // ClickHouse has no catalog level — expose one synthetic catalog.
        Ok(vec!["default".to_string()])
    }

    async fn list_databases(&self, _catalog: &str) -> Result<Vec<String>> {
        let lines = self.run_query_lines("SHOW DATABASES").await?;
        Ok(lines.iter().map(|l| tsv_unescape(l)).collect())
    }

    async fn list_tables(&self, _catalog: &str, database: &str) -> Result<Vec<String>> {
        let sql = format!("SHOW TABLES FROM {}", escape_ident(database));
        let lines = self.run_query_lines(&sql).await?;
        Ok(lines.iter().map(|l| tsv_unescape(l)).collect())
    }

    async fn describe_table(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
    ) -> Result<Option<TableSchema>> {
        let sql = format!(
            "DESCRIBE TABLE {}.{}",
            escape_ident(database),
            escape_ident(table)
        );
        let lines = match self.run_query_lines(&sql).await {
            Ok(l) => l,
            // Only a genuinely missing table/database maps to `None`;
            // connectivity, auth, and timeout errors propagate.
            Err(e) if is_unknown_table_error(&e) => return Ok(None),
            Err(e) => return Err(e),
        };
        let columns = lines
            .iter()
            .filter_map(|l| parse_describe_line(l))
            .collect();
        Ok(Some(TableSchema {
            catalog: catalog.to_string(),
            database: database.to_string(),
            table: table.to_string(),
            columns,
        }))
    }
}

pub struct ClickHouseFactory;

#[async_trait]
impl crate::EngineAdapterFactory for ClickHouseFactory {
    fn engine_key(&self) -> &'static str {
        "clickHouse"
    }

    fn descriptor(&self) -> EngineDescriptor {
        ClickHouseAdapter::descriptor()
    }

    async fn build_from_config_json(
        &self,
        cluster_name: ClusterName,
        group: ClusterGroupName,
        json: &serde_json::Value,
    ) -> Result<AdapterKind> {
        use crate::EngineConfigParseable;
        let name = cluster_name.0.clone();
        let config = ClickHouseConfig::from_json(json, &name)?;
        Ok(AdapterKind::Sync(Arc::new(ClickHouseAdapter::new(
            cluster_name,
            group,
            config,
        )?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EngineConfigParseable, SyncAdapter};
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::ipc::writer::StreamWriter;
    use serde_json::json;

    // --- config parsing ---

    #[test]
    fn from_json_parses_endpoint_auth_and_tls() {
        let cfg = ClickHouseConfig::from_json(
            &json!({
                "endpoint": "http://ch:8123",
                "authType": "basic",
                "authUsername": "qf",
                "authPassword": "secret",
                "tls": { "insecureSkipVerify": true }
            }),
            "ch-1",
        )
        .expect("valid config");
        assert_eq!(cfg.endpoint, "http://ch:8123");
        assert!(matches!(cfg.auth, Some(ClusterAuth::Basic { .. })));
        assert!(cfg.tls_skip_verify);
    }

    #[test]
    fn from_json_missing_endpoint_errors() {
        let err = ClickHouseConfig::from_json(&json!({}), "ch-1")
            .map(|_| ())
            .unwrap_err();
        assert!(err.to_string().contains("missing endpoint"));
    }

    #[test]
    fn result_buffer_cap_defaults_and_overrides() {
        // Omitted → 1 GiB default.
        let cfg =
            ClickHouseConfig::from_json(&json!({"endpoint": "http://ch:8123"}), "ch-1").unwrap();
        assert_eq!(cfg.max_result_buffer_bytes, DEFAULT_MAX_RESULT_BUFFER_BYTES);
        // Explicit value wins.
        let cfg = ClickHouseConfig::from_json(
            &json!({"endpoint": "http://ch:8123", "maxResultBufferBytes": 65536}),
            "ch-1",
        )
        .unwrap();
        assert_eq!(cfg.max_result_buffer_bytes, 65536);
        // Zero and non-integers are rejected.
        for bad in [json!(0), json!("big"), json!(-1)] {
            let err = ClickHouseConfig::from_json(
                &json!({"endpoint": "http://ch:8123", "maxResultBufferBytes": bad}),
                "ch-1",
            )
            .map(|_| ())
            .unwrap_err();
            assert!(err.to_string().contains("maxResultBufferBytes"));
        }
    }

    #[test]
    fn from_json_rejects_bearer_auth() {
        let err = ClickHouseConfig::from_json(
            &json!({
                "endpoint": "http://ch:8123",
                "authType": "bearer",
                "authToken": "tok"
            }),
            "ch-1",
        )
        .map(|_| ())
        .unwrap_err();
        assert!(err.to_string().contains("only supports basic auth"));
    }

    #[test]
    fn from_cluster_config_requires_endpoint_and_basic_auth() {
        let mut cfg = ClusterConfig {
            engine: Some(queryflux_core::config::EngineConfig::ClickHouse),
            enabled: true,
            max_running_queries: None,
            pool_size: None,
            endpoint: None,
            database_path: None,
            region: None,
            s3_output_location: None,
            workgroup: None,
            catalog: None,
            tls: None,
            max_wait_secs: None,
            account: None,
            warehouse: None,
            role: None,
            database: None,
            schema: None,
            max_result_buffer_bytes: None,
            enable_external_access: None,
            driver: None,
            auth: None,
            query_auth: None,
            variants: vec![],
            health_check_query: None,
            reconcile_query: None,
        };
        assert!(ClickHouseConfig::from_cluster_config(&cfg, "ch-1").is_err());

        cfg.endpoint = Some("http://ch:8123".to_string());
        cfg.auth = Some(ClusterAuth::Bearer {
            token: "tok".to_string(),
        });
        let err = ClickHouseConfig::from_cluster_config(&cfg, "ch-1")
            .map(|_| ())
            .unwrap_err();
        assert!(err.to_string().contains("only supports basic auth"));

        cfg.auth = Some(ClusterAuth::Basic {
            username: "qf".to_string(),
            password: "pw".to_string(),
        });
        assert!(ClickHouseConfig::from_cluster_config(&cfg, "ch-1").is_ok());
    }

    // --- exception frame scanning ---

    const TAG: &str = "yqftqimeegydpouu";

    /// Byte-exact real-server framing (verified against ClickHouse 26.7):
    /// bare `\n` between message and length line.
    fn framed(message: &str) -> Vec<u8> {
        let mut body = b"some arrow bytes".to_vec();
        body.extend_from_slice(
            format!(
                "\r\n__exception__\r\n{TAG}\r\n{message}\n{} {TAG}\r\n__exception__\r\n",
                message.len()
            )
            .as_bytes(),
        );
        body
    }

    /// The framing the ClickHouse docs describe (`\r\n` separator) — accepted
    /// too in case other versions emit it.
    fn framed_crlf(message: &str) -> Vec<u8> {
        let mut body = b"some arrow bytes".to_vec();
        body.extend_from_slice(
            format!(
                "\r\n__exception__\r\n{TAG}\r\n{message}\r\n{} {TAG}\r\n__exception__\r\n",
                message.len()
            )
            .as_bytes(),
        );
        body
    }

    #[test]
    fn exception_frame_is_extracted() {
        let body = framed("Code: 395. DB::Exception: Value passed to 'throwIf'.");
        assert_eq!(
            find_exception_frame(&body, TAG).as_deref(),
            Some("Code: 395. DB::Exception: Value passed to 'throwIf'.")
        );
    }

    #[test]
    fn exception_frame_with_crlf_separator_is_extracted() {
        let body = framed_crlf("Code: 395. DB::Exception: boom.");
        assert_eq!(
            find_exception_frame(&body, TAG).as_deref(),
            Some("Code: 395. DB::Exception: boom.")
        );
    }

    /// Hypothetical LF-only framing (no server observed emitting it, but the
    /// real servers already deviate from the docs on the length separator, so
    /// the markers are parsed separator-agnostically too).
    fn framed_lf(message: &str) -> Vec<u8> {
        let mut body = b"some arrow bytes".to_vec();
        body.extend_from_slice(
            format!(
                "\n__exception__\n{TAG}\n{message}\n{} {TAG}\n__exception__\n",
                message.len()
            )
            .as_bytes(),
        );
        body
    }

    #[test]
    fn exception_frame_with_lf_only_markers_is_extracted() {
        let body = framed_lf("Code: 395. DB::Exception: boom.");
        assert_eq!(
            find_exception_frame(&body, TAG).as_deref(),
            Some("Code: 395. DB::Exception: boom.")
        );
    }

    #[test]
    fn lf_only_frame_with_wrong_tag_returns_none() {
        let body = framed_lf("boom");
        assert_eq!(find_exception_frame(&body, "aaaaaaaaaaaaaaaa"), None);
    }

    #[test]
    fn multiline_exception_message_is_preserved() {
        let body = framed("line one\r\nline two");
        assert_eq!(
            find_exception_frame(&body, TAG).as_deref(),
            Some("line one\r\nline two")
        );
    }

    #[test]
    fn body_without_frame_returns_none() {
        assert_eq!(find_exception_frame(b"plain arrow bytes", TAG), None);
    }

    /// The tail-window bound must not lose a frame at the end of a large body.
    #[test]
    fn frame_is_found_behind_a_large_body() {
        let mut body = vec![b'x'; EXCEPTION_SCAN_WINDOW * 4];
        body.extend_from_slice(&framed("boom")[b"some arrow bytes".len()..]);
        assert_eq!(find_exception_frame(&body, TAG).as_deref(), Some("boom"));
    }

    #[test]
    fn unknown_table_codes_map_to_none_others_propagate() {
        let unknown_table = QueryFluxError::Engine(
            "ClickHouse query failed (HTTP 404 Not Found, exception code 60): Code: 60.".into(),
        );
        let unknown_db = QueryFluxError::Engine(
            "ClickHouse query failed (HTTP 404 Not Found, exception code 81): Code: 81.".into(),
        );
        let timeout = QueryFluxError::Engine(
            "ClickHouse query failed (HTTP 408 Request Timeout, exception code 159): ...".into(),
        );
        let transport = QueryFluxError::Engine("ClickHouse request failed: connect error".into());
        assert!(is_unknown_table_error(&unknown_table));
        assert!(is_unknown_table_error(&unknown_db));
        assert!(!is_unknown_table_error(&timeout));
        assert!(!is_unknown_table_error(&transport));
    }

    #[test]
    fn http_status_classification_ignores_sql_error_text() {
        assert!(matches!(
            clickhouse_http_error(
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
                None,
                "syntax error"
            ),
            QueryFluxError::BackendFailure(_)
        ));
        assert!(matches!(
            clickhouse_http_error(reqwest::StatusCode::BAD_REQUEST, None, "connection refused"),
            QueryFluxError::Engine(_)
        ));
    }

    #[test]
    fn frame_with_wrong_tag_returns_none() {
        let body = framed("boom");
        assert_eq!(find_exception_frame(&body, "aaaaaaaaaaaaaaaa"), None);
    }

    #[test]
    fn truncated_frame_returns_none() {
        let mut body = framed("boom");
        body.truncate(body.len() - 10);
        assert_eq!(find_exception_frame(&body, TAG), None);
    }

    // --- arrow stream decoding ---

    fn ipc_stream(batches: &[RecordBatch]) -> Vec<u8> {
        let schema = batches[0].schema();
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, &schema).unwrap();
            for b in batches {
                writer.write(b).unwrap();
            }
            writer.finish().unwrap();
        }
        buf
    }

    fn decode_in_chunks(
        body: &[u8],
        chunk_size: usize,
        exception_tag: Option<&str>,
        cap: usize,
    ) -> Result<Vec<RecordBatch>> {
        let mut decoder = ClickHouseArrowDecoder::new(exception_tag.map(String::from), cap);
        let mut decoded = Vec::new();
        for chunk in body.chunks(chunk_size) {
            decoder.push_chunk(chunk)?;
            collect_available(&mut decoder, false, &mut decoded)?;
        }
        collect_available(&mut decoder, true, &mut decoded)?;
        if let Some(batch) = decoder.finish(None)? {
            decoded.push(batch);
        }
        Ok(decoded)
    }

    fn collect_available(
        decoder: &mut ClickHouseArrowDecoder,
        flush_pending: bool,
        batches: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        while let Some(batch) = decoder.next_batch(flush_pending)? {
            batches.push(batch);
        }
        Ok(())
    }

    #[test]
    fn decode_roundtrips_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
                .unwrap();
        let body = ipc_stream(std::slice::from_ref(&batch));
        let decoded = decode_in_chunks(&body, 7, Some(TAG), body.len()).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0], batch);
    }

    #[test]
    fn decode_empty_body_is_no_batches() {
        assert!(
            decode_in_chunks(&[], 1, Some(TAG), DEFAULT_MAX_RESULT_BUFFER_BYTES)
                .unwrap()
                .is_empty()
        );
    }

    /// Regression: a `SELECT` matching zero rows sends a non-empty HTTP body (the
    /// Arrow IPC schema message) but zero data batches. Decoding that must not
    /// collapse to "no batches" — dispatch relies on at least one `on_schema` call
    /// to frame an empty result set instead of a DDL/DML-style OK response (#97).
    #[test]
    fn decode_schema_only_stream_yields_one_empty_batch_with_real_schema() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
        let body = ipc_stream(std::slice::from_ref(&empty_batch));
        assert!(
            !body.is_empty(),
            "a schema-only IPC stream must not be an empty HTTP body"
        );

        let decoded = decode_in_chunks(&body, 11, Some(TAG), body.len()).unwrap();
        assert_eq!(decoded.len(), 1, "expected exactly one (empty) batch");
        assert_eq!(decoded[0].num_rows(), 0);
        assert_eq!(decoded[0].schema(), schema);
    }

    #[test]
    fn decode_garbage_errors() {
        assert!(decode_in_chunks(
            b"definitely not arrow",
            5,
            None,
            DEFAULT_MAX_RESULT_BUFFER_BYTES
        )
        .is_err());
    }

    #[test]
    fn multi_batch_result_can_exceed_total_buffer_cap() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batches: Vec<_> = (0..4)
            .map(|block| {
                let start = block * 256;
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from_iter_values(start..start + 256))],
                )
                .unwrap()
            })
            .collect();
        let body = ipc_stream(&batches);
        let cap = body.len() / 2;
        assert!(body.len() > cap, "fixture must exceed the total-size cap");

        let decoded = decode_in_chunks(&body, body.len(), Some(TAG), cap).unwrap();
        assert_eq!(decoded, batches);
    }

    #[test]
    fn one_transport_chunk_yields_batches_one_at_a_time() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batches: Vec<_> = (0..32)
            .map(|n| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![n]))],
                )
                .unwrap()
            })
            .collect();
        let mut body = Vec::new();
        let (next_batch_start, next_batch_end) = {
            let mut writer = StreamWriter::try_new(&mut body, &schema).unwrap();
            writer.write(&batches[0]).unwrap();
            let start = writer.get_ref().len();
            writer.write(&batches[1]).unwrap();
            let end = writer.get_ref().len();
            for batch in &batches[2..] {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
            (start, end)
        };
        let mut decoder = ClickHouseArrowDecoder::new(Some(TAG.to_string()), body.len());
        decoder.push_chunk(&body).unwrap();

        let first = decoder.next_batch(false).unwrap().unwrap();
        assert_eq!(first, batches[0]);
        assert!(
            decoder
                .ready
                .as_slice()
                .starts_with(&body[next_batch_start..next_batch_end]),
            "the next batch must remain undecoded until the consumer receives the first"
        );

        let mut decoded = vec![first];
        collect_available(&mut decoder, false, &mut decoded).unwrap();
        collect_available(&mut decoder, true, &mut decoded).unwrap();
        assert!(decoder.finish(None).unwrap().is_none());
        assert_eq!(decoded, batches);
    }

    #[test]
    fn oversized_arrow_decode_window_still_hits_buffer_guard() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..1024))],
        )
        .unwrap();
        let body = ipc_stream(&[batch]);
        let err = decode_in_chunks(&body, 64, None, 128).unwrap_err();
        assert!(err.to_string().contains("buffered-result cap"));
    }

    #[test]
    fn exception_marker_is_detected_across_every_chunk_boundary() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
                .unwrap();
        let mut arrow = ipc_stream(std::slice::from_ref(&batch));
        arrow.truncate(arrow.len() - 8); // ClickHouse omits Arrow EOS on failure.
        let frame = &framed("Code: 395. DB::Exception: boom.")[b"some arrow bytes".len()..];
        let marker_at = arrow.len();
        let mut body = arrow;
        body.extend_from_slice(frame);

        let open_marker_len = format!("\r\n__exception__\r\n{TAG}\r\n").len();
        for split in marker_at..marker_at + open_marker_len {
            let mut decoder = ClickHouseArrowDecoder::new(Some(TAG.to_string()), body.len());
            let mut decoded = Vec::new();
            decoder.push_chunk(&body[..split]).unwrap();
            collect_available(&mut decoder, false, &mut decoded).unwrap();
            decoder.push_chunk(&body[split..]).unwrap();
            collect_available(&mut decoder, false, &mut decoded).unwrap();
            let err = decoder
                .finish(Some(("connection closed".to_string(), false)))
                .unwrap_err();
            assert_eq!(
                decoded.as_slice(),
                std::slice::from_ref(&batch),
                "split offset {split}"
            );
            assert!(
                err.to_string().contains("boom"),
                "split offset {split}: {err}"
            );
        }
    }

    #[test]
    fn arrow_transfer_timeout_is_recorded_as_backend_timeout() {
        let mut decoder = ClickHouseArrowDecoder::new(None, 1024);
        assert!(matches!(
            decoder.finish(Some(("request timed out".to_string(), true))),
            Err(QueryFluxError::BackendTimeout(_))
        ));
    }

    #[tokio::test]
    async fn execute_returns_stream_before_response_body_completes() {
        use futures::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
                .unwrap();
        let body = ipc_stream(std::slice::from_ref(&batch));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (release_body_tx, release_body_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = socket.read(&mut buf).await.unwrap();
                assert!(read > 0, "client closed before sending request headers");
                request.extend_from_slice(&buf[..read]);
            }
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.flush().await.unwrap();
            release_body_rx.await.unwrap();
            socket.write_all(&body).await.unwrap();
        });

        let adapter = ClickHouseAdapter::new(
            ClusterName("clickhouse-test".to_string()),
            ClusterGroupName("clickhouse".to_string()),
            ClickHouseConfig {
                endpoint: format!("http://{address}"),
                auth: None,
                tls_skip_verify: false,
                max_result_buffer_bytes: DEFAULT_MAX_RESULT_BUFFER_BYTES,
            },
        )
        .unwrap();
        let session = SessionContext::default();
        let credentials = queryflux_auth::QueryCredentials::ServiceAccount;
        let tags = QueryTags::new();
        let params = Vec::new();
        let slot = BackendQueryIdSlot::new();

        let mut execution = tokio::time::timeout(
            Duration::from_secs(2),
            adapter.execute_as_arrow(
                "SELECT 1",
                &session,
                &credentials,
                &tags,
                &params,
                queryflux_sql::classify::ExecutionHints::default(),
                &slot,
            ),
        )
        .await
        .expect("execute_as_arrow must return after response headers")
        .unwrap();

        release_body_tx.send(()).unwrap();
        let decoded = execution.stream.next().await.unwrap().unwrap();
        assert_eq!(decoded, batch);
        assert!(execution.stream.next().await.is_none());
        assert!(execution.stats.await.unwrap().is_none());
        server.await.unwrap();
    }

    // --- describe parsing / identifiers ---

    #[test]
    fn describe_line_strips_nullable() {
        let col = parse_describe_line("age\tNullable(UInt8)\t\t\t\t\t").unwrap();
        assert_eq!(col.name, "age");
        assert_eq!(col.data_type, "UInt8");
        assert!(col.nullable);
    }

    #[test]
    fn describe_line_non_nullable_passthrough() {
        let col = parse_describe_line("name\tString\tDEFAULT\t''\t\t\t").unwrap();
        assert_eq!(col.name, "name");
        assert_eq!(col.data_type, "String");
        assert!(!col.nullable);
    }

    #[test]
    fn nested_nullable_only_strips_outer_layer() {
        assert_eq!(
            strip_nullable("Array(Nullable(String))"),
            ("Array(Nullable(String))", false)
        );
        assert_eq!(
            strip_nullable("Nullable(Decimal(10, 2))"),
            ("Decimal(10, 2)", true)
        );
    }

    #[test]
    fn idents_are_backtick_escaped() {
        assert_eq!(escape_ident("db"), "`db`");
        assert_eq!(escape_ident("we`ird"), "`we``ird`");
        assert_eq!(escape_ident(r"back\slash"), r"`back\\slash`");
    }

    #[test]
    fn execute_as_wraps_sql_with_backtick_quoted_user() {
        assert_eq!(
            wrap_execute_as("alice", "SELECT 1"),
            "EXECUTE AS `alice` SELECT 1"
        );
    }

    #[test]
    fn execute_as_quotes_a_user_needing_escaping() {
        assert_eq!(
            wrap_execute_as("we`ird", "SELECT 1"),
            "EXECUTE AS `we``ird` SELECT 1"
        );
    }

    #[test]
    fn execute_as_trims_surrounding_whitespace_from_sql() {
        assert_eq!(
            wrap_execute_as("alice", "  SELECT 1  \n"),
            "EXECUTE AS `alice` SELECT 1"
        );
    }

    #[test]
    fn tsv_escapes_are_decoded() {
        assert_eq!(tsv_unescape(r"plain"), "plain");
        assert_eq!(tsv_unescape(r"tab\there"), "tab\there");
        assert_eq!(tsv_unescape(r"line\nbreak"), "line\nbreak");
        assert_eq!(tsv_unescape(r"back\\slash"), r"back\slash");
        assert_eq!(tsv_unescape(r"quote\'s"), "quote's");
        // Unknown escape passes the escaped character through; trailing
        // backslash is preserved.
        assert_eq!(tsv_unescape(r"odd\z"), "oddz");
        assert_eq!(tsv_unescape("trailing\\"), "trailing\\");
    }

    /// A TSV-escaped identifier from SHOW DATABASES round-trips through
    /// decode + re-escape into a form ClickHouse parses back to the original.
    #[test]
    fn tsv_identifier_roundtrip() {
        let listed = r"back\\slash"; // SHOW DATABASES output for `back\slash`
        let decoded = tsv_unescape(listed);
        assert_eq!(decoded, r"back\slash");
        assert_eq!(escape_ident(&decoded), r"`back\\slash`");
    }

    #[test]
    fn kill_query_sql_accepts_uuids() {
        let id = "550e8400-e29b-41d4-a716-446655440000";
        assert_eq!(
            kill_query_sql(id).as_deref(),
            Some("KILL QUERY WHERE query_id = '550e8400-e29b-41d4-a716-446655440000'")
        );
    }

    #[test]
    fn kill_query_sql_rejects_quotes_and_empty() {
        assert!(kill_query_sql("").is_none());
        assert!(kill_query_sql("abc'; DROP TABLE t; --").is_none());
        assert!(kill_query_sql("has space").is_none());
    }
}
