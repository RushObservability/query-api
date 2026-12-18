/// Durable ClickHouse write path with disk-based backpressure spool.
///
/// Normal path:  caller builds a `SpoolBatch`, calls `ChWriter::write`.
///               `write` calls `try_insert` directly → zero extra latency.
///
/// Failure path: if `try_insert` returns an error the batch is serialised (see
///               `encode_spool`: zstd-compressed MessagePack) and handed to
///               `Spool::append`.  If the spool is full a
///               `WriteError::Backpressure` is returned (→ HTTP 429).
///
/// Replay:       `spawn_replayer` consumes the oldest segment every ~5 s,
///               retrying with exponential back-off up to 60 s.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use clickhouse::Client;
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

use crate::models::ingest::{
    ExpHistogramRow, GaugeRow, HistogramRow, LogInsertRow, RumReplayChunk, SumRow, SummaryRow,
    TraceInsertRow,
};
use crate::models::profile::ProfileRow;
use crate::models::rum::RumRecord;
use crate::models::trace::WideEvent;
use crate::self_metrics::SelfMetrics;
use crate::shutdown::{ShutdownController, ShutdownPhase};
use crate::spool::{DrainBatch, IngestBuffer, SpoolFull};

// ─── Public error type ───────────────────────────────────────────────────────

#[derive(Debug)]
pub enum WriteError {
    /// The accumulator is busy or its durable spool is full. Return HTTP 429.
    Backpressure,
    /// A serialisation or other non-CH error occurred.
    Fatal(String),
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WriteError::Backpressure => write!(f, "backpressure: ingest buffer unavailable"),
            WriteError::Fatal(s) => write!(f, "fatal write error: {s}"),
        }
    }
}

// ─── SpoolBatch enum ─────────────────────────────────────────────────────────

/// A typed batch for one ClickHouse table.  Each variant serialises cleanly
/// to/from JSON so it can be stored in the spool and replayed later.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SpoolBatch {
    SpansRaw(Vec<TraceInsertRow>),
    Spans(Vec<WideEvent>),
    Logs(Vec<LogInsertRow>),
    Gauge(Vec<GaugeRow>),
    Sum(Vec<SumRow>),
    Rum(Vec<RumRecord>),
    RumReplay(Vec<RumReplayChunk>),
    Histogram(Vec<HistogramRow>),
    ExpHistogram(Vec<ExpHistogramRow>),
    Summary(Vec<SummaryRow>),
    Profiles(Vec<ProfileRow>),
}

impl SpoolBatch {
    /// Target ClickHouse table name for this batch variant.
    pub fn table(&self) -> &'static str {
        match self {
            SpoolBatch::SpansRaw(_) => "spans_raw",
            SpoolBatch::Spans(_) => "spans",
            SpoolBatch::Logs(_) => "logs",
            SpoolBatch::Gauge(_) => "metrics_gauge",
            SpoolBatch::Sum(_) => "metrics_sum",
            SpoolBatch::Rum(_) => "rum",
            SpoolBatch::RumReplay(_) => "rum_replay",
            SpoolBatch::Histogram(_) => "metrics_histogram",
            SpoolBatch::ExpHistogram(_) => "metrics_exp_histogram",
            SpoolBatch::Summary(_) => "metrics_summary",
            SpoolBatch::Profiles(_) => "profile_samples",
        }
    }

    /// Number of rows in the batch (for logging).
    pub fn len(&self) -> usize {
        match self {
            SpoolBatch::SpansRaw(v) => v.len(),
            SpoolBatch::Spans(v) => v.len(),
            SpoolBatch::Logs(v) => v.len(),
            SpoolBatch::Gauge(v) => v.len(),
            SpoolBatch::Sum(v) => v.len(),
            SpoolBatch::Rum(v) => v.len(),
            SpoolBatch::RumReplay(v) => v.len(),
            SpoolBatch::Histogram(v) => v.len(),
            SpoolBatch::ExpHistogram(v) => v.len(),
            SpoolBatch::Summary(v) => v.len(),
            SpoolBatch::Profiles(v) => v.len(),
        }
    }

    /// Whether the batch has no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Approximate in-memory size of the batch in bytes: row count × the fixed in-memory
    /// size of the row struct. This is a cheap, real, bounded figure (no serialization on
    /// the hot path) used for the `rush_ingest_bytes_total` self-metric. It reflects
    /// in-memory row footprint, not compressed wire/on-disk bytes — good enough for
    /// relative ingest-volume trends without adding hot-path cost.
    pub fn approx_bytes(&self) -> u64 {
        use std::mem::size_of;
        let per_row = match self {
            SpoolBatch::SpansRaw(_) => size_of::<TraceInsertRow>(),
            SpoolBatch::Spans(_) => size_of::<WideEvent>(),
            SpoolBatch::Logs(_) => size_of::<LogInsertRow>(),
            SpoolBatch::Gauge(_) => size_of::<GaugeRow>(),
            SpoolBatch::Sum(_) => size_of::<SumRow>(),
            SpoolBatch::Rum(_) => size_of::<RumRecord>(),
            SpoolBatch::RumReplay(_) => size_of::<RumReplayChunk>(),
            SpoolBatch::Histogram(_) => size_of::<HistogramRow>(),
            SpoolBatch::ExpHistogram(_) => size_of::<ExpHistogramRow>(),
            SpoolBatch::Summary(_) => size_of::<SummaryRow>(),
            SpoolBatch::Profiles(_) => size_of::<ProfileRow>(),
        };
        (self.len() as u64).saturating_mul(per_row as u64)
    }

    /// Canonical ingest-signal category for this batch variant. One of
    /// "logs", "apm", "metrics", "rum", "profiles" — used by the per-tenant signal gate.
    /// `apm` covers traces (spans), `metrics` covers all metric types.
    pub fn signal_category(&self) -> &'static str {
        match self {
            SpoolBatch::Logs(_) => "logs",
            SpoolBatch::Spans(_) | SpoolBatch::SpansRaw(_) => "apm",
            SpoolBatch::Gauge(_)
            | SpoolBatch::Sum(_)
            | SpoolBatch::Histogram(_)
            | SpoolBatch::ExpHistogram(_)
            | SpoolBatch::Summary(_) => "metrics",
            SpoolBatch::Rum(_) | SpoolBatch::RumReplay(_) => "rum",
            SpoolBatch::Profiles(_) => "profiles",
        }
    }

    /// Stable index for this variant's per-table buffer slot (one slot per
    /// ClickHouse table). Used by the cross-request batcher to coalesce rows of
    /// the same variant from independent requests into one larger insert.
    fn slot(&self) -> usize {
        match self {
            SpoolBatch::SpansRaw(_) => 0,
            SpoolBatch::Spans(_) => 1,
            SpoolBatch::Logs(_) => 2,
            SpoolBatch::Gauge(_) => 3,
            SpoolBatch::Sum(_) => 4,
            SpoolBatch::Rum(_) => 5,
            SpoolBatch::RumReplay(_) => 6,
            SpoolBatch::Histogram(_) => 7,
            SpoolBatch::ExpHistogram(_) => 8,
            SpoolBatch::Summary(_) => 9,
            SpoolBatch::Profiles(_) => 10,
        }
    }

    /// Number of distinct per-table buffer slots.
    const SLOTS: usize = 11;

    /// Append the rows of `other` (same variant) into `self`. Both args must be
    /// the same variant — callers guarantee this via `slot()`.
    fn extend_from(&mut self, other: SpoolBatch) {
        match (self, other) {
            (SpoolBatch::SpansRaw(a), SpoolBatch::SpansRaw(b)) => a.extend(b),
            (SpoolBatch::Spans(a), SpoolBatch::Spans(b)) => a.extend(b),
            (SpoolBatch::Logs(a), SpoolBatch::Logs(b)) => a.extend(b),
            (SpoolBatch::Gauge(a), SpoolBatch::Gauge(b)) => a.extend(b),
            (SpoolBatch::Sum(a), SpoolBatch::Sum(b)) => a.extend(b),
            (SpoolBatch::Rum(a), SpoolBatch::Rum(b)) => a.extend(b),
            (SpoolBatch::RumReplay(a), SpoolBatch::RumReplay(b)) => a.extend(b),
            (SpoolBatch::Histogram(a), SpoolBatch::Histogram(b)) => a.extend(b),
            (SpoolBatch::ExpHistogram(a), SpoolBatch::ExpHistogram(b)) => a.extend(b),
            (SpoolBatch::Summary(a), SpoolBatch::Summary(b)) => a.extend(b),
            (SpoolBatch::Profiles(a), SpoolBatch::Profiles(b)) => a.extend(b),
            // Variant mismatch is a programming error (slots keep them apart).
            _ => debug_assert!(
                false,
                "extend_from called with mismatched SpoolBatch variants"
            ),
        }
    }

    /// Split into one batch per tenant, ordered by tenant id so a replay pass
    /// that stops part way resumes at the same piece.
    fn split_by_tenant(self) -> Vec<SpoolBatch> {
        fn split<T>(
            rows: Vec<T>,
            tenant: fn(&T) -> &str,
            wrap: fn(Vec<T>) -> SpoolBatch,
        ) -> Vec<SpoolBatch> {
            let mut groups = std::collections::BTreeMap::<String, Vec<T>>::new();
            for row in rows {
                groups.entry(tenant(&row).to_owned()).or_default().push(row);
            }
            groups.into_values().map(wrap).collect()
        }
        match self {
            SpoolBatch::SpansRaw(v) => split(v, |r| &r.tenant_id, SpoolBatch::SpansRaw),
            SpoolBatch::Spans(v) => split(v, |r| &r.tenant_id, SpoolBatch::Spans),
            SpoolBatch::Logs(v) => split(v, |r| &r.tenant_id, SpoolBatch::Logs),
            SpoolBatch::Gauge(v) => split(v, |r| &r.tenant_id, SpoolBatch::Gauge),
            SpoolBatch::Sum(v) => split(v, |r| &r.tenant_id, SpoolBatch::Sum),
            SpoolBatch::Rum(v) => split(v, |r| &r.tenant_id, SpoolBatch::Rum),
            SpoolBatch::RumReplay(v) => split(v, |r| &r.tenant_id, SpoolBatch::RumReplay),
            SpoolBatch::Histogram(v) => split(v, |r| &r.tenant_id, SpoolBatch::Histogram),
            SpoolBatch::ExpHistogram(v) => split(v, |r| &r.tenant_id, SpoolBatch::ExpHistogram),
            SpoolBatch::Summary(v) => split(v, |r| &r.tenant_id, SpoolBatch::Summary),
            SpoolBatch::Profiles(v) => split(v, |r| &r.tenant_id, SpoolBatch::Profiles),
        }
    }

    /// Drop rows whose partition timestamp (ns since epoch) is after `max_ns`
    /// and return how many were dropped.
    fn drop_rows_after(&mut self, max_ns: i64) -> usize {
        fn keep<T>(rows: &mut Vec<T>, ts: fn(&T) -> i64, max: i64) -> usize {
            let before = rows.len();
            rows.retain(|r| ts(r) <= max);
            before - rows.len()
        }
        match self {
            SpoolBatch::SpansRaw(v) => keep(v, |r| r.timestamp, max_ns),
            SpoolBatch::Spans(v) => keep(v, |r| r.timestamp, max_ns),
            SpoolBatch::Logs(v) => keep(v, |r| r.timestamp, max_ns),
            SpoolBatch::Gauge(v) => keep(v, |r| r.time_unix, max_ns),
            SpoolBatch::Sum(v) => keep(v, |r| r.time_unix, max_ns),
            SpoolBatch::Rum(v) => keep(v, |r| r.timestamp, max_ns),
            // chunk_ts is DateTime64(3): milliseconds.
            SpoolBatch::RumReplay(v) => keep(v, |r| r.chunk_ts, max_ns / 1_000_000),
            SpoolBatch::Histogram(v) => keep(v, |r| r.time_unix, max_ns),
            SpoolBatch::ExpHistogram(v) => keep(v, |r| r.time_unix, max_ns),
            SpoolBatch::Summary(v) => keep(v, |r| r.time_unix, max_ns),
            SpoolBatch::Profiles(v) => keep(v, |r| r.timestamp, max_ns),
        }
    }
}

/// Rows timestamped further ahead than this are dropped before batching: they
/// would outlive the table TTL, and spread over many days they make ClickHouse
/// reject the whole shared insert (too many partitions).
const MAX_FUTURE_SKEW: Duration = Duration::from_secs(24 * 60 * 60);

// ─── Spool payload codec ───────────────────────────────────────────────────────
//
// Spooled batches are stored as `[1-byte format tag][body]`. New writes use
// zstd-compressed MessagePack — far cheaper in CPU and bytes than the JSON this
// path used previously, which matters because a CH outage can spool large
// batches while the process is already under pressure. Reads accept every
// historical format so a rolling deploy (or a restart with already-spooled
// segments) drains cleanly:
//
//   0x01  MessagePack, uncompressed
//   0x02  MessagePack, zstd-compressed   ← current write format
//   else  legacy JSON — serde_json output for the externally-tagged SpoolBatch
//         enum always begins with '{' (0x7B), so it can never collide with a tag.

const SPOOL_FMT_MSGPACK: u8 = 0x01;
const SPOOL_FMT_MSGPACK_ZSTD: u8 = 0x02;
/// zstd level for spool payloads: low (fast). The spool is a failure-path buffer,
/// so cheap CPU matters more than squeezing out the last few percent of ratio.
const SPOOL_ZSTD_LEVEL: i32 = 3;

/// Encode a batch for the spool: zstd-compressed MessagePack behind a format tag.
fn encode_spool(batch: &SpoolBatch) -> Result<Vec<u8>, WriteError> {
    // Named row fields let older replicas ignore columns introduced by a newer writer.
    let mp = rmp_serde::to_vec_named(batch)
        .map_err(|e| WriteError::Fatal(format!("spool msgpack encode: {e}")))?;
    let compressed = zstd::encode_all(mp.as_slice(), SPOOL_ZSTD_LEVEL)
        .map_err(|e| WriteError::Fatal(format!("spool zstd encode: {e}")))?;
    let mut out = Vec::with_capacity(compressed.len() + 1);
    out.push(SPOOL_FMT_MSGPACK_ZSTD);
    out.extend_from_slice(&compressed);
    Ok(out)
}

/// Decode a spool payload written by `encode_spool` OR any earlier format
/// (uncompressed MessagePack, or legacy JSON). The replayer logs and skips the
/// record on error, so any decode failure surfaces as an `Err` here.
fn decode_spool(payload: &[u8]) -> anyhow::Result<SpoolBatch> {
    match payload.first() {
        Some(&SPOOL_FMT_MSGPACK_ZSTD) => {
            let mp = zstd::decode_all(&payload[1..])?;
            Ok(rmp_serde::from_slice(&mp)?)
        }
        Some(&SPOOL_FMT_MSGPACK) => Ok(rmp_serde::from_slice(&payload[1..])?),
        // Legacy JSON (or empty/unknown) — fall back to serde_json.
        _ => Ok(serde_json::from_slice(payload)?),
    }
}

/// `encode_spool` on the blocking pool, so a large batch's msgpack + zstd work
/// never stalls a tokio worker. The batch comes back for the caller.
async fn encode_spool_blocking(batch: SpoolBatch) -> (SpoolBatch, Result<Vec<u8>, WriteError>) {
    tokio::task::spawn_blocking(move || {
        let payload = encode_spool(&batch);
        (batch, payload)
    })
    .await
    .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
}

/// `decode_spool` on the blocking pool.
async fn decode_spool_blocking(payload: Vec<u8>) -> anyhow::Result<SpoolBatch> {
    tokio::task::spawn_blocking(move || decode_spool(&payload))
        .await
        .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
}

/// Estimated size of a batch for the per-table byte budget: string lengths,
/// field names and fixed widths for numbers, summed by walking the rows through
/// serde without producing any output. It tracks the JSON size this budget was
/// first defined in closely enough, without formatting every row on each write.
fn batch_estimated_size(batch: &SpoolBatch) -> usize {
    let mut size = SizeEstimate(0);
    // Counting cannot fail; serde only needs an error type.
    let _ = batch.serialize(&mut size);
    size.0
}

struct SizeEstimate(usize);

type EstimateResult = Result<(), serde_json::Error>;

impl SizeEstimate {
    fn add(&mut self, bytes: usize) -> EstimateResult {
        self.0 = self.0.saturating_add(bytes);
        Ok(())
    }
}

macro_rules! fixed_width {
    ($($method:ident($ty:ty) = $width:expr;)*) => {
        $(fn $method(self, _: $ty) -> EstimateResult {
            self.add($width)
        })*
    };
}

impl serde::Serializer for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fixed_width! {
        serialize_bool(bool) = 1;
        serialize_i8(i8) = 1;
        serialize_i16(i16) = 2;
        serialize_i32(i32) = 4;
        serialize_i64(i64) = 8;
        serialize_u8(u8) = 1;
        serialize_u16(u16) = 2;
        serialize_u32(u32) = 4;
        serialize_u64(u64) = 8;
        serialize_f32(f32) = 4;
        serialize_f64(f64) = 8;
        serialize_char(char) = 4;
    }

    fn serialize_str(self, value: &str) -> EstimateResult {
        self.add(value.len() + 2)
    }
    fn serialize_bytes(self, value: &[u8]) -> EstimateResult {
        self.add(value.len())
    }
    fn serialize_none(self) -> EstimateResult {
        self.add(1)
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> EstimateResult {
        value.serialize(self)
    }
    fn serialize_unit(self) -> EstimateResult {
        self.add(1)
    }
    fn serialize_unit_struct(self, _: &'static str) -> EstimateResult {
        self.add(1)
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> EstimateResult {
        self.add(variant.len() + 2)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        value: &T,
    ) -> EstimateResult {
        value.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> EstimateResult {
        self.add(variant.len() + 4)?;
        value.serialize(self)
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Self, serde_json::Error> {
        self.add(2)?;
        Ok(self)
    }
    fn serialize_tuple(self, _: usize) -> Result<Self, serde_json::Error> {
        self.add(2)?;
        Ok(self)
    }
    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, serde_json::Error> {
        self.add(2)?;
        Ok(self)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Self, serde_json::Error> {
        self.add(variant.len() + 6)?;
        Ok(self)
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self, serde_json::Error> {
        self.add(2)?;
        Ok(self)
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, serde_json::Error> {
        self.add(2)?;
        Ok(self)
    }
    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> Result<Self, serde_json::Error> {
        self.add(variant.len() + 6)?;
        Ok(self)
    }
}

impl serde::ser::SerializeSeq for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> EstimateResult {
        self.add(1)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeTuple for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> EstimateResult {
        self.add(1)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeTupleStruct for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> EstimateResult {
        self.add(1)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeTupleVariant for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> EstimateResult {
        self.add(1)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeMap for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> EstimateResult {
        self.add(2)?;
        key.serialize(&mut **self)
    }
    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> EstimateResult {
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeStruct for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> EstimateResult {
        self.add(key.len() + 4)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

impl serde::ser::SerializeStructVariant for &mut SizeEstimate {
    type Ok = ();
    type Error = serde_json::Error;
    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> EstimateResult {
        self.add(key.len() + 4)?;
        value.serialize(&mut **self)
    }
    fn end(self) -> EstimateResult {
        Ok(())
    }
}

// ─── Cross-request insert batching ─────────────────────────────────────────────
//
// Each ingest HTTP request previously triggered an immediate typed insert (and a
// metrics request fired up to 5 — one per metric type). Under high request rates
// that means many tiny inserts, which ClickHouse dislikes (each insert is a part).
//
// `BatchAccumulator` coalesces requests into per-table buffers. A buffer that
// reaches its row/byte limit is inserted in the background, and requests keep
// landing in memory up to a process-wide byte budget (RUSH_INGEST_BUFFER_BYTES);
// with no budget, the request that fills a buffer inserts it first. Failed
// inserts retain their rows and reject new requests without retaining them,
// until an insert succeeds again. The slot lock only
// moves rows in and out; per-table insert permits (RUSH_INGEST_INSERT_CONCURRENCY)
// bound the deliveries in flight, so requests keep being admitted during inserts.
//
// With batching enabled, success can still mean an in-memory acknowledgment;
// a hard process crash can lose rows that have not reached the durable spool.
// Graceful shutdown retries buffered writes. Set RUSH_INGEST_BATCH_ROWS=1 or
// RUSH_INGEST_BATCH_MS=0 to use synchronous insert/spool acknowledgment instead.
// No in-memory byte accounting changes that durability tradeoff.

#[derive(Clone, Copy, Debug)]
pub struct BatchConfig {
    /// Flush a table's buffer once it holds at least this many rows.
    pub max_rows: usize,
    /// Flush a table's buffer once this long has elapsed since its first row.
    pub max_age: Duration,
    /// Maximum estimated bytes retained per table. Oversized requests bypass
    /// the accumulator and receive synchronous insert/spool backpressure.
    pub max_bytes: usize,
    /// ClickHouse inserts that may run at once for one table.
    pub insert_concurrency: usize,
    /// Process-wide budget for accepted rows not yet in ClickHouse or the
    /// spool (estimated bytes). Within it a request never waits for an insert;
    /// 0 makes a request that fills a batch wait for that batch's insert.
    pub buffer_bytes: usize,
}

impl BatchConfig {
    /// Read `RUSH_INGEST_BATCH_ROWS` (5000), `RUSH_INGEST_BATCH_MS` (500),
    /// `RUSH_INGEST_BATCH_BYTES` (8 MiB per table), and
    /// `RUSH_INGEST_INSERT_CONCURRENCY` (4 inserts per table, 1 to 64). Zero
    /// bytes, `rows <= 1`, or `ms == 0` disables batching (every `write`
    /// flushes immediately — today's behavior).
    pub fn from_env() -> Self {
        let max_rows = std::env::var("RUSH_INGEST_BATCH_ROWS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(5_000usize);
        let max_ms = std::env::var("RUSH_INGEST_BATCH_MS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(500u64);
        BatchConfig {
            max_rows,
            max_age: Duration::from_millis(max_ms),
            max_bytes: std::env::var("RUSH_INGEST_BATCH_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(8 * 1024 * 1024),
            insert_concurrency: std::env::var("RUSH_INGEST_INSERT_CONCURRENCY")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(4)
                .clamp(1, 64),
            buffer_bytes: std::env::var("RUSH_INGEST_BUFFER_BYTES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(64 * 1024 * 1024),
        }
    }

    /// Insert permits per table (at least one).
    fn permits(&self) -> usize {
        self.insert_concurrency.max(1)
    }

    /// True when batching is effectively disabled (flush every write inline).
    fn disabled(&self) -> bool {
        self.max_rows <= 1 || self.max_age.is_zero() || self.max_bytes == 0
    }
}

impl Default for BatchConfig {
    fn default() -> Self {
        BatchConfig {
            max_rows: 5_000,
            max_age: Duration::from_millis(500),
            max_bytes: 8 * 1024 * 1024,
            insert_concurrency: 4,
            buffer_bytes: 64 * 1024 * 1024,
        }
    }
}

/// One per-table buffer slot: the coalesced batch plus the instant its first
/// row was buffered (for the age-based flush trigger).
#[derive(Default)]
struct TableBuffer {
    batch: Option<SpoolBatch>,
    first_row_at: Option<Instant>,
    bytes: usize,
    /// Set before an attempted flush, including one cancelled by its caller.
    /// New writes cannot enter the slot until these acknowledged rows drain.
    needs_flush: bool,
}

const BATCH_TABLES: [&str; SpoolBatch::SLOTS] = [
    "spans_raw",
    "spans",
    "logs",
    "metrics_gauge",
    "metrics_sum",
    "rum",
    "rum_replay",
    "metrics_histogram",
    "metrics_exp_histogram",
    "metrics_summary",
    "profile_samples",
];

#[derive(Default)]
struct BatchHealth {
    rows: AtomicU64,
    bytes: AtomicU64,
    first_row_ms: AtomicU64,
    blocked: AtomicBool,
    /// The table's last finished insert failed; set and cleared under the
    /// slot lock. No new rows are admitted until an insert succeeds.
    failing: AtomicBool,
}

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Records a cancelled attempt too: cancellation must not look like delivery.
struct DeliveryObservation<'a> {
    metrics: &'a SelfMetrics,
    table: &'static str,
    rows: u64,
    started: Instant,
    outcome: &'static str,
}

impl Drop for DeliveryObservation<'_> {
    fn drop(&mut self) {
        let labels = [("table", self.table), ("outcome", self.outcome)];
        self.metrics
            .inc_counter("rush_ingest_delivery_total", &labels, 1);
        self.metrics
            .inc_counter("rush_ingest_delivery_rows_total", &labels, self.rows);
        self.metrics.observe_histogram(
            "rush_ingest_delivery_duration_ms",
            &labels,
            self.started.elapsed().as_secs_f64() * 1000.0,
        );
    }
}

/// The in-process batching layer: one buffer per ClickHouse table, each behind
/// its own async mutex so independent ingest tasks contend only with same-table
/// peers and the flusher. Each table runs up to `insert_concurrency` inserts at
/// once, so its throughput is not capped by the latency of a single insert.
pub struct BatchAccumulator {
    cfg: BatchConfig,
    /// Held only to move rows in or out, never across a ClickHouse insert.
    slots: [AsyncMutex<TableBuffer>; SpoolBatch::SLOTS],
    /// Insert permits per table; a delivery holds one for the whole insert.
    lanes: [Arc<Semaphore>; SpoolBatch::SLOTS],
    health: [BatchHealth; SpoolBatch::SLOTS],
    /// Estimated bytes accepted but not yet in ClickHouse or the spool, all
    /// tables (slots plus inserts in flight); bounded by `buffer_bytes`.
    buffered: AtomicU64,
    /// Woken when an insert frees budget.
    space: tokio::sync::Notify,
}

/// How long a request that needs a flush waits for a free insert permit on
/// its table before getting 429. Bounded so waiting request bodies cannot become
/// an unbounded second queue while ClickHouse is slow.
const SLOT_WAIT: Duration = Duration::from_secs(1);

impl BatchAccumulator {
    fn new(cfg: BatchConfig) -> Self {
        BatchAccumulator {
            cfg,
            slots: std::array::from_fn(|_| AsyncMutex::new(TableBuffer::default())),
            lanes: std::array::from_fn(|_| Arc::new(Semaphore::new(cfg.permits()))),
            health: std::array::from_fn(|_| BatchHealth::default()),
            buffered: AtomicU64::new(0),
            space: tokio::sync::Notify::new(),
        }
    }

    async fn is_empty(&self) -> bool {
        for (slot, lane) in self.slots.iter().zip(&self.lanes) {
            match slot.try_lock() {
                Ok(buffer) if buffer.batch.is_none() => {}
                _ => return false,
            }
            // A delivery in flight holds its rows outside the slot; shutdown
            // must not treat them as drained or block on their network I/O.
            if lane.available_permits() < self.cfg.permits() {
                return false;
            }
        }
        true
    }
}

// ─── ChWriter ────────────────────────────────────────────────────────────────

/// Cloneable ClickHouse writer with an integrated durable buffer (spool).
#[derive(Clone)]
pub struct ChWriter {
    ch: Client,
    metrics: Arc<SelfMetrics>,
    /// Durable failure-path buffer. Backend-agnostic: `Disk` (default, no object
    /// store) or, later, `ObjectStore`. See `crate::spool::IngestBuffer`.
    pub buffer: Arc<IngestBuffer>,
    /// Hot-swappable compiled metric firewall (applied to metric batches before
    /// insert/spool). Refreshed by a background task and on config change.
    pub firewall: Arc<std::sync::RwLock<Arc<crate::metric_firewall::MetricFirewall>>>,
    /// Cross-request insert batcher. Rows from multiple ingest requests coalesce
    /// here into fewer, larger ClickHouse inserts (see `BatchAccumulator`).
    batcher: Arc<BatchAccumulator>,
}

impl ChWriter {
    /// Construct with batching config from the environment (see `BatchConfig`).
    pub fn new(ch: Client, buffer: Arc<IngestBuffer>) -> Self {
        Self::with_batch_config(ch, buffer, BatchConfig::from_env())
    }

    pub fn with_batch_config(ch: Client, buffer: Arc<IngestBuffer>, cfg: BatchConfig) -> Self {
        ChWriter {
            ch,
            metrics: Arc::new(SelfMetrics::new()),
            buffer,
            firewall: Arc::new(std::sync::RwLock::new(Arc::new(
                crate::metric_firewall::MetricFirewall::default(),
            ))),
            batcher: Arc::new(BatchAccumulator::new(cfg)),
        }
    }

    /// Attach the process registry before cloning or starting background work.
    pub fn with_metrics(mut self, metrics: Arc<SelfMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    fn record_pending(&self, index: usize) {
        let health = &self.batcher.health[index];
        let labels = [("table", BATCH_TABLES[index])];
        let first = health.first_row_ms.load(Ordering::Relaxed);
        for (name, value) in [
            (
                "rush_ingest_batch_pending_rows",
                health.rows.load(Ordering::Relaxed) as f64,
            ),
            (
                "rush_ingest_batch_pending_bytes",
                health.bytes.load(Ordering::Relaxed) as f64,
            ),
            (
                "rush_ingest_batch_oldest_age_seconds",
                if first == 0 {
                    0.0
                } else {
                    unix_millis().saturating_sub(first) as f64 / 1000.0
                },
            ),
            (
                "rush_ingest_batch_flush_blocked",
                u8::from(health.blocked.load(Ordering::Relaxed)) as f64,
            ),
        ] {
            self.metrics.set_gauge(name, &labels, value);
        }
    }

    /// The active batching configuration.
    pub fn batch_config(&self) -> BatchConfig {
        self.batcher.cfg
    }

    /// Apply the metric firewall to a metric batch (drops blocked datapoints,
    /// strips dropped labels). Rules match per row, often by regex, so this
    /// runs on the blocking pool. No-op for non-metric batches.
    async fn apply_firewall(&self, mut batch: SpoolBatch) -> SpoolBatch {
        let fw = match self.firewall.read() {
            Ok(g) => g.clone(), // cheap Arc clone; guard released immediately
            Err(_) => return batch,
        };
        let metric = matches!(
            batch,
            SpoolBatch::Gauge(_)
                | SpoolBatch::Sum(_)
                | SpoolBatch::Histogram(_)
                | SpoolBatch::ExpHistogram(_)
                | SpoolBatch::Summary(_)
        );
        if fw.is_empty() || !metric {
            return batch;
        }
        tokio::task::spawn_blocking(move || {
            let dropped = match &mut batch {
                SpoolBatch::Gauge(rows) => fw.apply(rows),
                SpoolBatch::Sum(rows) => fw.apply(rows),
                SpoolBatch::Histogram(rows) => fw.apply(rows),
                SpoolBatch::ExpHistogram(rows) => fw.apply(rows),
                SpoolBatch::Summary(rows) => fw.apply(rows),
                _ => 0,
            };
            if dropped > 0 {
                tracing::debug!(
                    dropped = dropped,
                    table = batch.table(),
                    "metric firewall blocked datapoints"
                );
            }
            batch
        })
        .await
        .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
    }

    /// Write a batch to ClickHouse.
    ///
    /// Batching accepts rows into a bounded per-table accumulator. Reaching a
    /// limit flushes previously accepted rows before admitting this request;
    /// a failed flush rejects it without adding its rows to the queue. Requests
    /// exceeding either limit are written synchronously. A request that needs a
    /// flush has `SLOT_WAIT` in all to get an insert permit, flush, and fit;
    /// it flushes again if others refilled the slot meanwhile. The age flusher
    /// and shutdown use the same permits and preserve accepted rows across
    /// failures.
    /// Disabling batching makes every request use synchronous insert/spool.
    pub async fn write(&self, batch: SpoolBatch) -> Result<(), WriteError> {
        // Metric firewall runs once here over the request's rows so the firewall
        // semantics are unchanged whether or not batching coalesces afterward
        // (allow→block precedence + label stripping all happen pre-buffer). The
        // spooled/inserted data is therefore already filtered, exactly as before.
        let mut batch = self.apply_firewall(batch).await;
        let max_ns = (unix_millis() + MAX_FUTURE_SKEW.as_millis() as u64) as i64 * 1_000_000;
        let dropped = batch.drop_rows_after(max_ns);
        if dropped > 0 {
            self.metrics.inc_counter(
                "rush_ingest_rows_dropped_total",
                &[("table", batch.table()), ("reason", "future_timestamp")],
                dropped as u64,
            );
        }
        if batch.is_empty() {
            return Ok(());
        }

        if self.batcher.cfg.disabled() {
            // Batching off: preserve today's synchronous insert→spool→429 path.
            return self.write_now(batch).await.map_err(|(error, _)| error);
        }

        let bytes = batch_estimated_size(&batch);
        let index = batch.slot();
        let oversized =
            batch.len() >= self.batcher.cfg.max_rows || bytes >= self.batcher.cfg.max_bytes;
        let batch = if oversized {
            batch
        } else if self.batcher.cfg.buffer_bytes > 0 {
            // Within the budget a request never waits for an insert. A failing
            // table hands the batch back for the synchronous retry below.
            match self.buffer(index, batch, bytes).await? {
                None => return Ok(()),
                Some(batch) => batch,
            }
        } else {
            match self.admit(index, batch, bytes, false).await {
                Ok(_) => return Ok(()),
                Err(batch) => batch,
            }
        };
        // Requests admitted while an insert ran can refill the slot before
        // this one gets in, so flush again while the wait budget lasts.
        let deadline = tokio::time::Instant::now() + SLOT_WAIT;
        let mut batch = batch;
        loop {
            let lane = match tokio::time::timeout_at(
                deadline,
                self.batcher.lanes[index].clone().acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => permit,
                _ => return Err(self.busy(&batch)),
            };
            // Only previously accepted rows are retained on failure. The current
            // request has not entered the accumulator and is safe to retry.
            let delivered = self.flush_slot(index, lane).await?;
            if oversized {
                return self.write_now(batch).await.map_err(|(error, _)| error);
            }
            match self.admit(index, batch, bytes, false).await {
                Ok(_) => return Ok(()),
                // Rows went out, so the slot has room again unless others refilled it.
                Err(returned) if delivered => batch = returned,
                // Nothing to deliver and still no room: a failing table's retry
                // holds the rows. Waiting would only spin.
                Err(returned) => return Err(self.busy(&returned)),
            }
        }
    }

    fn busy(&self, batch: &SpoolBatch) -> WriteError {
        self.metrics.inc_counter(
            "rush_ingest_batch_rejections_total",
            &[("table", batch.table()), ("reason", "busy")],
            1,
        );
        WriteError::Backpressure
    }

    /// Add rows to the slot; otherwise hand the batch back untouched. A table
    /// retrying a failed flush admits nothing. `reserved`: the caller already
    /// took the bytes from the budget, and the slot may grow past its flush
    /// limits; otherwise the rows must fit the slot's limits. Ok(true) when
    /// the slot is now due for an insert.
    async fn admit(
        &self,
        index: usize,
        batch: SpoolBatch,
        bytes: usize,
        reserved: bool,
    ) -> Result<bool, SpoolBatch> {
        let cfg = self.batcher.cfg;
        let mut slot = self.batcher.slots[index].lock().await;
        let rows = slot.batch.as_ref().map_or(0, SpoolBatch::len);
        if slot.needs_flush || self.batcher.health[index].failing.load(Ordering::Relaxed) {
            return Err(batch);
        }
        if !reserved
            && (rows.saturating_add(batch.len()) >= cfg.max_rows
                || slot.bytes.saturating_add(bytes) >= cfg.max_bytes)
        {
            return Err(batch);
        }
        if !reserved {
            self.batcher
                .buffered
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
        let added = batch.len() as u64;
        match slot.batch.as_mut() {
            Some(existing) => existing.extend_from(batch),
            None => {
                slot.first_row_at = Some(Instant::now());
                slot.batch = Some(batch);
            }
        }
        slot.bytes = slot.bytes.saturating_add(bytes);
        // Pending counts include rows of an insert in flight until it succeeds.
        let health = &self.batcher.health[index];
        health.rows.fetch_add(added, Ordering::Relaxed);
        health.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        let _ = health.first_row_ms.compare_exchange(
            0,
            unix_millis(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        // The independent sampler publishes these atomics off the ingest hot path.
        Ok(
            slot.batch.as_ref().map_or(0, SpoolBatch::len) >= cfg.max_rows
                || slot.bytes >= cfg.max_bytes,
        )
    }

    /// Take `bytes` from the budget. An empty buffer always admits one request,
    /// so a budget smaller than a request cannot stall the table.
    fn reserve(&self, bytes: usize) -> bool {
        let budget = self.batcher.cfg.buffer_bytes as u64;
        self.batcher
            .buffered
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used == 0 || used.saturating_add(bytes as u64) <= budget)
                    .then(|| used.saturating_add(bytes as u64))
            })
            .is_ok()
    }

    fn release(&self, bytes: usize) {
        let _ = self
            .batcher
            .buffered
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                Some(used.saturating_sub(bytes as u64))
            });
        self.batcher.space.notify_waiters();
    }

    /// Accept rows within the budget, waiting up to `SLOT_WAIT` for an insert
    /// to free room, and start a background insert when the slot is due.
    /// Some(batch): the table is retrying a failed flush; take the synchronous path.
    async fn buffer(
        &self,
        index: usize,
        batch: SpoolBatch,
        bytes: usize,
    ) -> Result<Option<SpoolBatch>, WriteError> {
        let deadline = tokio::time::Instant::now() + SLOT_WAIT;
        loop {
            // Registered before the check, so a release in between still wakes us.
            let freed = self.batcher.space.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            if self.reserve(bytes) {
                break;
            }
            if tokio::time::timeout_at(deadline, freed).await.is_err() {
                return Err(self.busy(&batch));
            }
        }
        match self.admit(index, batch, bytes, true).await {
            Ok(due) => {
                if due {
                    self.insert_in_background(index);
                }
                Ok(None)
            }
            Err(batch) => {
                self.release(bytes);
                Ok(Some(batch))
            }
        }
    }

    async fn slot_due(&self, index: usize) -> bool {
        let cfg = self.batcher.cfg;
        let slot = self.batcher.slots[index].lock().await;
        slot.batch.as_ref().map_or(0, SpoolBatch::len) >= cfg.max_rows
            || slot.bytes >= cfg.max_bytes
    }

    /// Insert the table's due rows on a free permit, without a caller waiting.
    /// It keeps going while the slot refills to its limits. With no free permit,
    /// a running insert or the age flusher takes the rows.
    fn insert_in_background(&self, index: usize) {
        let Ok(mut permit) = self.batcher.lanes[index].clone().try_acquire_owned() else {
            return;
        };
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                if let Err(error) = me.deliver(index).await {
                    tracing::warn!(%error, table = BATCH_TABLES[index], "background insert failed; buffered rows retained");
                    return;
                }
                if me.slot_due(index).await {
                    continue;
                }
                drop(permit);
                // A request may have filled the slot after the check and found
                // no free permit while this task still held one.
                if !me.slot_due(index).await {
                    return;
                }
                permit = match me.batcher.lanes[index].clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => return, // another insert holds a permit
                };
            }
        });
    }

    /// Deliver the slot's rows while holding the table's lane. The rows leave
    /// the slot for the insert so other requests keep being admitted; the insert
    /// runs in its own task so a caller that goes away cannot drop them.
    async fn flush_slot(
        &self,
        index: usize,
        lane: OwnedSemaphorePermit,
    ) -> Result<bool, WriteError> {
        let me = self.clone();
        tokio::spawn(async move {
            let _lane = lane;
            me.deliver(index).await
        })
        .await
        .map_err(|error| WriteError::Fatal(format!("batch flush task: {error}")))?
    }

    /// Ok(false): the slot was empty, nothing was delivered.
    async fn deliver(&self, index: usize) -> Result<bool, WriteError> {
        let mut taken = std::mem::take(&mut *self.batcher.slots[index].lock().await);
        let Some(batch) = taken.batch.take() else {
            return Ok(false);
        };
        let rows = batch.len() as u64;
        let health = &self.batcher.health[index];
        health.blocked.store(true, Ordering::Relaxed);
        self.record_pending(index);
        let result = self.write_now(batch).await;
        let mut slot = self.batcher.slots[index].lock().await;
        match result {
            Ok(()) => {
                // Only this insert's rows leave: other inserts may still be in flight.
                let less = |n: u64| move |v: u64| Some(v.saturating_sub(n));
                let _ = health
                    .rows
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, less(rows));
                let _ = health.bytes.fetch_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    less(taken.bytes as u64),
                );
                health.failing.store(false, Ordering::Relaxed);
                self.release(taken.bytes);
                health.first_row_ms.store(
                    slot.first_row_at.map_or(0, |at| {
                        unix_millis().saturating_sub(at.elapsed().as_millis() as u64)
                    }),
                    Ordering::Relaxed,
                );
                health.blocked.store(false, Ordering::Relaxed);
                self.record_pending(index);
                Ok(true)
            }
            Err((error, batch)) => {
                // Put the acknowledged rows back ahead of any admitted since,
                // and make new writes retry this flush before entering.
                taken.batch = Some(batch);
                let newer = std::mem::replace(&mut *slot, taken);
                if let (Some(restored), Some(rows)) = (slot.batch.as_mut(), newer.batch) {
                    restored.extend_from(rows);
                }
                slot.bytes = slot.bytes.saturating_add(newer.bytes);
                slot.needs_flush = true;
                health.failing.store(true, Ordering::Relaxed);
                Err(error)
            }
        }
    }

    /// Perform the actual insert for a (firewall-already-applied) batch, spooling
    /// on CH failure. This is the single durable write path shared by the inline
    /// `write` (batching-disabled), the row-threshold inline flush, the
    /// background flusher, and graceful shutdown. A failure hands the batch
    /// back so a flush can keep its rows.
    async fn write_now(&self, batch: SpoolBatch) -> Result<(), (WriteError, SpoolBatch)> {
        if batch.is_empty() {
            return Ok(());
        }
        let row_count = batch.len();
        let table = batch.table();

        let mut observation = DeliveryObservation {
            metrics: &self.metrics,
            table,
            rows: row_count as u64,
            started: Instant::now(),
            outcome: "cancelled",
        };
        match try_insert(&self.ch, &batch).await {
            Ok(()) => {
                observation.outcome = "inserted";
                Ok(())
            }
            Err(e) => {
                self.metrics.inc_counter(
                    "rush_ingest_insert_failures_total",
                    &[("table", table)],
                    1,
                );
                tracing::warn!(
                    error = %e,
                    table = table,
                    rows = row_count,
                    "ch insert failed — spooling batch"
                );

                // Serialise for the spool (zstd-compressed MessagePack).
                let (batch, payload) = encode_spool_blocking(batch).await;
                let payload = match payload {
                    Ok(payload) => payload,
                    Err(error) => {
                        observation.outcome = "encode_error";
                        return Err((error, batch));
                    }
                };

                match self.buffer.append(table, payload).await {
                    Ok(()) => {
                        observation.outcome = "spooled";
                        Ok(())
                    }
                    Err(SpoolFull) => {
                        observation.outcome = "backpressure";
                        Err((WriteError::Backpressure, batch))
                    }
                }
            }
        }
    }

    /// Flush every buffered table batch to ClickHouse (spooling on failure).
    /// Called on graceful shutdown so no buffered rows are silently dropped.
    pub async fn flush_all(&self) {
        stream::iter(0..SpoolBatch::SLOTS)
            .for_each_concurrent(4, |index| async move {
                // Every permit: the table's in-flight inserts finish first.
                let permits = self.batcher.cfg.permits() as u32;
                let Ok(lane) = self.batcher.lanes[index]
                    .clone()
                    .acquire_many_owned(permits)
                    .await
                else {
                    return;
                };
                if let Err(error) = self.flush_slot(index, lane).await {
                    tracing::warn!(%error, index, "flush_all: buffered rows retained");
                }
            })
            .await;
    }

    /// Whether the cross-request batcher still contains rows that have not
    /// reached ClickHouse or the durable spool.
    pub async fn has_pending_batches(&self) -> bool {
        !self.batcher.is_empty().await
    }

    /// Spawn the background flush task. It wakes on a fixed cadence (a fraction of
    /// `max_age`, clamped to a sane range) and flushes any table buffer whose
    /// oldest row has aged past `max_age`. The row-count trigger is handled inline
    /// in `write`, so this task only enforces the time bound. No-op when batching
    /// is disabled.
    pub fn spawn_flusher(&self) {
        if self.batcher.cfg.disabled() {
            return;
        }
        // A separate sampler uses atomics, so a network-stalled flush cannot
        // freeze the age or hide the accepted rows behind the slot mutex.
        let sampler = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                for index in 0..SpoolBatch::SLOTS {
                    sampler.record_pending(index);
                }
            }
        });
        let me = self.clone();
        let tick = me
            .batcher
            .cfg
            .max_age
            .min(Duration::from_millis(100))
            .max(Duration::from_millis(10));
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let now = Instant::now();
                stream::iter(0..SpoolBatch::SLOTS)
                    .for_each_concurrent(4, |index| {
                        let me = &me;
                        async move {
                            // Every insert permit is in use; look again next tick.
                            let Ok(lane) = me.batcher.lanes[index].clone().try_acquire_owned() else {
                                return;
                            };
                            let aged = me.batcher.slots[index].lock().await.first_row_at.is_some_and(|at| now.saturating_duration_since(at) >= me.batcher.cfg.max_age);
                            if aged {
                                if let Err(error) = me.flush_slot(index, lane).await {
                                    tracing::warn!(%error, index, "batch flush failed; buffered rows retained");
                                }
                            }
                        }
                    })
                    .await;
            }
        });
    }

    /// Total bytes currently occupying the buffer.
    pub fn spool_bytes(&self) -> u64 {
        self.buffer.total_bytes()
    }

    /// Number of pending segments/objects in the buffer.
    pub fn spool_segments(&self) -> usize {
        self.buffer.segment_count()
    }

    /// Spawn a background tokio task that replays spooled segments to CH.
    pub fn spawn_replayer(self, shutdown: ShutdownController) -> tokio::task::JoinHandle<()> {
        self.buffer.attach_metrics(self.metrics.clone());
        let sampler = self.clone();
        let sampler_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = sampler_shutdown.wait_for_finish() => break,
                    _ = interval.tick() => {}
                }
                let backend = sampler.buffer.backend_name();
                if sampler.buffer.refresh_counts().await.is_err() {
                    crate::spool::record_spool_error(&sampler.metrics, backend, "refresh");
                }
                let labels = [("backend", backend)];
                for (name, value) in [
                    (
                        "rush_ingest_replay_pending_bytes",
                        sampler.buffer.total_bytes() as f64,
                    ),
                    (
                        "rush_ingest_replay_pending_batches",
                        sampler.buffer.segment_count() as f64,
                    ),
                    (
                        "rush_ingest_replay_oldest_age_seconds",
                        sampler.buffer.oldest_age_secs().await.unwrap_or(0) as f64,
                    ),
                    (
                        "rush_ingest_replay_max_bytes",
                        sampler.buffer.max_bytes() as f64,
                    ),
                ] {
                    sampler.metrics.set_gauge(name, &labels, value);
                }
            }
        });
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(5);
            const MAX_BACKOFF: Duration = Duration::from_secs(60);
            const POLL_INTERVAL: Duration = Duration::from_secs(5);
            let mut progress = ReplayProgress::default();

            loop {
                match shutdown.phase() {
                    ShutdownPhase::Running => {
                        tokio::select! {
                            _ = tokio::time::sleep(POLL_INTERVAL) => {}
                            _ = shutdown.wait_for_request() => {}
                        }
                        if shutdown.phase() != ShutdownPhase::Running {
                            continue;
                        }
                    }
                    ShutdownPhase::Stopping => {
                        // The HTTP server has stopped admitting work, but the
                        // main task must flush in-memory batches first.
                        shutdown.wait_for_drain().await;
                        continue;
                    }
                    ShutdownPhase::Finished => return,
                    ShutdownPhase::Draining => {}
                }

                let drain = match self.buffer.next_batch().await {
                    Some(d) => d,
                    None => {
                        // Stay alive during draining: the main task may need
                        // to retry flushing a batch after the spool frees space.
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };

                let started = Instant::now();
                let backend = self.buffer.backend_name();
                let all_ok = self.replay_records(&drain, &mut progress).await;
                let partial = drain.discarded_bytes > 0
                    || progress.discarded_records > 0
                    || progress.rejected_records > 0;
                let (discarded_records, discarded_bytes) =
                    (progress.discarded_records, progress.discarded_bytes);
                let (rejected_records, rejected_bytes) =
                    (progress.rejected_records, progress.rejected_bytes);

                self.metrics.observe_histogram(
                    "rush_ingest_replay_duration_ms",
                    &[("backend", backend)],
                    started.elapsed().as_secs_f64() * 1000.0,
                );
                if all_ok {
                    let n = drain.records.len();
                    let committed = self.buffer.commit(drain).await;
                    if committed {
                        // A later segment starts from its first record.
                        progress = ReplayProgress::default();
                    }
                    for (reason, records, bytes) in [
                        ("payload_decode", discarded_records, discarded_bytes),
                        ("insert_rejected", rejected_records, rejected_bytes),
                    ] {
                        if committed && records > 0 {
                            let labels =
                                [("backend", backend), ("reason", reason), ("unit", "record")];
                            self.metrics.inc_counter(
                                "rush_ingest_spool_discarded_total",
                                &labels,
                                records,
                            );
                            self.metrics.inc_counter(
                                "rush_ingest_spool_discarded_bytes_total",
                                &labels,
                                bytes,
                            );
                        }
                    }
                    let outcome = if !committed {
                        "commit_error"
                    } else if partial {
                        "partial"
                    } else {
                        "committed"
                    };
                    self.metrics.inc_counter(
                        "rush_ingest_replay_batches_total",
                        &[("backend", backend), ("outcome", outcome)],
                        1,
                    );
                    if committed && !partial {
                        self.metrics.set_gauge(
                            "rush_ingest_replay_last_success_timestamp_seconds",
                            &[("backend", backend)],
                            time::OffsetDateTime::now_utc().unix_timestamp() as f64,
                        );
                    }
                    tracing::info!(records = n, "replayer: batch replayed and committed");
                    backoff = Duration::from_secs(5); // reset on success
                } else {
                    self.metrics.inc_counter(
                        "rush_ingest_replay_batches_total",
                        &[("backend", backend), ("outcome", "insert_error")],
                        1,
                    );
                    // CH is still down — back off and stop this replay pass.
                    // (drain not committed → retried next pass.) During graceful
                    // shutdown this intentionally waits rather than exiting;
                    // Kubernetes can enforce its termination grace period.
                    tracing::warn!(
                        backoff_secs = backoff.as_secs(),
                        "replayer: CH unavailable, backing off"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        })
    }
}

/// Replay position inside the segment at the head of the buffer. A record that
/// fails leaves the ones before it delivered, so the next pass resumes at the
/// failed record instead of inserting them again. Kept in memory: a restart
/// mid-segment still replays the segment from its start.
#[derive(Default)]
struct ReplayProgress {
    batch: String,
    next: usize,
    /// The record at `next` is being replayed one tenant at a time; `done`
    /// holds the pieces already delivered.
    split: bool,
    done: Vec<usize>,
    rejections: u32,
    discarded_records: u64,
    discarded_bytes: u64,
    rejected_records: u64,
    rejected_bytes: u64,
}

/// Passes in a row that ClickHouse may reject a record as invalid before the
/// replayer drops it, so one bad record cannot block the spool forever.
const REPLAY_MAX_REJECTIONS: u32 = 5;

/// ClickHouse error codes meaning the rows themselves can never be inserted
/// (unparseable, mistyped or out-of-range values). Everything else, including
/// overload, a missing table during migrations, and network errors, is retried.
const PERMANENT_INSERT_ERRORS: [u32; 14] =
    [6, 26, 27, 32, 33, 38, 41, 53, 69, 70, 72, 117, 131, 349];

fn is_permanent_rejection(error: &clickhouse::error::Error) -> bool {
    let clickhouse::error::Error::BadResponse(reason) = error else {
        return false;
    };
    let code = reason
        .strip_prefix("Code: ")
        .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|code| code.parse::<u32>().ok());
    // 252 also means "too many parts" (merge backlog), which is transient; only
    // the per-block partition limit is a property of the rows themselves.
    code.is_some_and(|code| PERMANENT_INSERT_ERRORS.contains(&code))
        || (code == Some(252) && reason.contains("Too many partitions for single INSERT block"))
}

impl ChWriter {
    /// Insert the drained records from where the last pass stopped. Returns
    /// whether every record was delivered or deliberately skipped, i.e. whether
    /// the batch may be committed.
    async fn replay_records(&self, drain: &DrainBatch, progress: &mut ReplayProgress) -> bool {
        let backend = self.buffer.backend_name();
        let id = drain.id();
        if progress.batch != id {
            *progress = ReplayProgress {
                batch: id,
                ..ReplayProgress::default()
            };
        }
        for (table, payload) in drain.records.iter().skip(progress.next) {
            let batch: SpoolBatch = match decode_spool_blocking(payload.clone()).await {
                Ok(b) => b,
                Err(e) => {
                    progress.discarded_records += 1;
                    progress.discarded_bytes += payload.len() as u64;
                    progress.next += 1;
                    tracing::warn!(error = %e, table = table, "replayer: deserialise failed — skipping record");
                    continue;
                }
            };
            let mut parts = if progress.split {
                batch.split_by_tenant()
            } else {
                vec![batch]
            };
            let rejected = loop {
                let mut rejected = None;
                for (i, part) in parts.iter().enumerate() {
                    if progress.done.contains(&i) {
                        continue;
                    }
                    match try_insert(&self.ch, part).await {
                        Ok(()) => progress.done.push(i),
                        Err(e) if is_permanent_rejection(&e) => rejected = Some(e),
                        Err(e) => {
                            tracing::warn!(error = %e, table = table, "replayer: CH insert failed — backing off");
                            self.metrics.inc_counter(
                                "rush_ingest_replay_records_total",
                                &[("backend", backend), ("outcome", "insert_error")],
                                1,
                            );
                            return false;
                        }
                    }
                }
                // Rows from many tenants share one insert. When ClickHouse rejects
                // the rows, retry per tenant so one sender's bad rows cannot hold
                // back everyone else's.
                if rejected.is_some() && !progress.split {
                    parts = parts.remove(0).split_by_tenant();
                    if parts.len() > 1 {
                        progress.split = true;
                        continue;
                    }
                }
                break rejected;
            };
            if let Some(e) = rejected {
                progress.rejections += 1;
                if progress.rejections < REPLAY_MAX_REJECTIONS {
                    tracing::warn!(error = %e, table = table, "replayer: CH insert failed — backing off");
                    self.metrics.inc_counter(
                        "rush_ingest_replay_records_total",
                        &[("backend", backend), ("outcome", "insert_error")],
                        1,
                    );
                    return false;
                }
                for (i, part) in parts.iter().enumerate() {
                    if progress.done.contains(&i) {
                        continue;
                    }
                    tracing::error!(
                        error = %e,
                        table = table,
                        rows = part.len(),
                        attempts = progress.rejections,
                        "replayer: ClickHouse keeps rejecting record — discarding it"
                    );
                    progress.rejected_records += 1;
                    progress.rejected_bytes += if progress.split {
                        encode_spool(part).map_or(0, |p| p.len() as u64)
                    } else {
                        payload.len() as u64
                    };
                }
            }
            if !progress.done.is_empty() {
                self.metrics.inc_counter(
                    "rush_ingest_replay_records_total",
                    &[("backend", backend), ("outcome", "inserted")],
                    1,
                );
            }
            progress.next += 1;
            progress.split = false;
            progress.done.clear();
            progress.rejections = 0;
        }
        true
    }
}

// ─── try_insert helper ───────────────────────────────────────────────────────

/// Upper bound for one INSERT, connect included. A server that accepts the
/// connection and then stops answering would otherwise hold the table slot,
/// the age flusher and shutdown for as long as the TCP connection survives.
const INSERT_TIMEOUT: Duration = Duration::from_secs(60);

/// Perform the actual typed ClickHouse INSERT for any `SpoolBatch` variant.
/// This is used both by `ChWriter::write` (normal path) and the replayer.
/// A timeout is an ordinary insert failure, so the caller spools or retries.
pub async fn try_insert(ch: &Client, batch: &SpoolBatch) -> Result<(), clickhouse::error::Error> {
    insert_within(ch, batch, INSERT_TIMEOUT).await
}

async fn insert_within(
    ch: &Client,
    batch: &SpoolBatch,
    limit: Duration,
) -> Result<(), clickhouse::error::Error> {
    tokio::time::timeout(limit, insert_rows(ch, batch))
        .await
        .unwrap_or(Err(clickhouse::error::Error::TimedOut))
}

async fn insert_rows(ch: &Client, batch: &SpoolBatch) -> Result<(), clickhouse::error::Error> {
    match batch {
        SpoolBatch::Profiles(rows) => {
            let mut ins = ch.insert::<ProfileRow>("profile_samples").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::SpansRaw(rows) => {
            let mut ins = ch.insert::<TraceInsertRow>("spans_raw").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Spans(rows) => {
            let mut ins = ch.insert::<WideEvent>("spans").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Logs(rows) => {
            let mut ins = ch.insert::<LogInsertRow>("logs").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Gauge(rows) => {
            let mut ins = ch.insert::<GaugeRow>("metrics_gauge").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Sum(rows) => {
            let mut ins = ch.insert::<SumRow>("metrics_sum").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Rum(rows) => {
            let mut ins = ch.insert::<RumRecord>("rum").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::RumReplay(rows) => {
            let mut ins = ch.insert::<RumReplayChunk>("rum_replay").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Histogram(rows) => {
            let mut ins = ch.insert::<HistogramRow>("metrics_histogram").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::ExpHistogram(rows) => {
            let mut ins = ch
                .insert::<ExpHistogramRow>("metrics_exp_histogram")
                .await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
        SpoolBatch::Summary(rows) => {
            let mut ins = ch.insert::<SummaryRow>("metrics_summary").await?;
            for r in rows {
                ins.write(r).await?;
            }
            ins.end().await
        }
    }
}

// ─── Batching trigger unit tests (no live ClickHouse) ───────────────────────────

#[cfg(test)]
mod batch_tests {
    use super::*;
    #[test]
    fn profiles_have_a_distinct_signal_slot_and_spool_round_trip() {
        let batch = SpoolBatch::Profiles(vec![]);
        assert_eq!(batch.signal_category(), "profiles");
        assert_eq!(batch.table(), "profile_samples");
        assert_ne!(batch.slot(), SpoolBatch::Logs(vec![]).slot());
        assert!(matches!(
            decode_spool(&encode_spool(&batch).unwrap()).unwrap(),
            SpoolBatch::Profiles(_)
        ));
    }
    use crate::models::ingest::GaugeRow;

    fn gauge(n: usize) -> SpoolBatch {
        let mk = || GaugeRow {
            tenant_id: "t".into(),
            resource_attributes: std::sync::Arc::new(Vec::new()),
            resource_schema_url: "".into(),
            scope_name: "".into(),
            scope_version: "".into(),
            scope_attributes: std::sync::Arc::new(Vec::new()),
            scope_dropped_attr_count: 0,
            scope_schema_url: "".into(),
            service_name: "".into(),
            metric_name: "m".into(),
            metric_description: "".into(),
            metric_unit: "".into(),
            attributes: Vec::new(),
            start_time_unix: 0,
            time_unix: 0,
            value: 0.0,
            flags: 0,
            exemplars_filtered_attributes: vec![],
            exemplars_time_unix: vec![],
            exemplars_value: vec![],
            exemplars_span_id: vec![],
            exemplars_trace_id: vec![],
        };
        SpoolBatch::Gauge((0..n).map(|_| mk()).collect())
    }

    #[test]
    fn config_disabled_detection() {
        assert!(
            BatchConfig {
                max_rows: 1,
                max_age: Duration::from_millis(500),
                ..BatchConfig::default()
            }
            .disabled()
        );
        assert!(
            BatchConfig {
                max_rows: 5000,
                max_age: Duration::ZERO,
                ..BatchConfig::default()
            }
            .disabled()
        );
        assert!(
            BatchConfig {
                max_rows: 0,
                max_age: Duration::from_millis(500),
                ..BatchConfig::default()
            }
            .disabled()
        );
        assert!(
            !BatchConfig {
                max_rows: 5000,
                max_age: Duration::from_millis(500),
                ..BatchConfig::default()
            }
            .disabled()
        );
    }

    #[tokio::test]
    async fn unresponsive_clickhouse_insert_times_out() {
        // The kernel accepts the connection into the backlog; nothing ever answers.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ch = Client::default()
            .with_url(format!("http://{}", silent.local_addr().unwrap()))
            .with_compression(clickhouse::Compression::None);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            insert_within(&ch, &gauge(1), Duration::from_millis(100)),
        )
        .await
        .expect("the insert must give up on its own");
        assert!(matches!(result, Err(clickhouse::error::Error::TimedOut)));
    }

    // ── Spool payload codec ──
    //
    // SpoolBatch's field tree doesn't derive PartialEq, so equality is checked
    // via canonical JSON (serde_json::to_value), which is enough to confirm the
    // decoded batch is structurally identical to the original.
    fn same_batch(a: &SpoolBatch, b: &SpoolBatch) -> bool {
        serde_json::to_value(a).unwrap() == serde_json::to_value(b).unwrap()
    }

    #[test]
    fn spool_roundtrips_through_zstd_msgpack() {
        let batch = gauge(3);
        let encoded = encode_spool(&batch).expect("encode");
        assert_eq!(
            encoded[0], SPOOL_FMT_MSGPACK_ZSTD,
            "new writes use the zstd-msgpack tag"
        );
        let decoded = decode_spool(&encoded).expect("decode");
        assert!(same_batch(&batch, &decoded));
        assert_eq!(decoded.len(), 3);
    }

    #[test]
    fn named_spool_rows_allow_older_readers_to_ignore_new_fields() {
        let batch = gauge(1);
        let encoded = encode_spool(&batch).unwrap();
        let mp = zstd::decode_all(&encoded[1..]).unwrap();
        let mut future: serde_json::Value = rmp_serde::from_slice(&mp).unwrap();
        let row = future["Gauge"][0]
            .as_object_mut()
            .expect("rows encode named fields, not positional arrays");
        row.insert(
            "future_column".into(),
            serde_json::json!("a value from a newer binary"),
        );
        let future_mp = rmp_serde::to_vec_named(&future).unwrap();
        let mut payload = vec![SPOOL_FMT_MSGPACK_ZSTD];
        payload
            .extend_from_slice(&zstd::encode_all(future_mp.as_slice(), SPOOL_ZSTD_LEVEL).unwrap());
        assert!(same_batch(&batch, &decode_spool(&payload).unwrap()));
    }

    #[test]
    fn spool_encode_and_decode_wait_for_the_blocking_pool() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let payload = encode_spool(&gauge(3)).unwrap();
            // The only blocking thread is busy until released, so work sent
            // there waits while work run inline on this worker would finish.
            let (release, busy) = std::sync::mpsc::channel::<()>();
            let held = tokio::task::spawn_blocking(move || busy.recv());
            let encode = tokio::spawn(encode_spool_blocking(gauge(3)));
            let decode = tokio::spawn(decode_spool_blocking(payload));
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!encode.is_finished() && !decode.is_finished());
            release.send(()).unwrap();
            held.await.unwrap().unwrap();
            let (batch, encoded) = encode.await.unwrap();
            assert!(same_batch(
                &batch,
                &decode_spool(&encoded.unwrap()).unwrap()
            ));
            assert!(same_batch(&batch, &decode.await.unwrap().unwrap()));
        });
    }

    #[test]
    fn spool_decode_accepts_legacy_json() {
        // A payload written by the pre-change binary: raw serde_json, no tag byte.
        let batch = gauge(2);
        let legacy = serde_json::to_vec(&batch).unwrap();
        assert_eq!(
            legacy[0], b'{',
            "legacy JSON starts with '{{', never a tag byte"
        );
        let decoded = decode_spool(&legacy).expect("legacy json still decodes");
        assert!(same_batch(&batch, &decoded));
    }

    #[test]
    fn spool_decode_accepts_uncompressed_msgpack() {
        // The 0x01 (uncompressed MessagePack) format is also accepted on read.
        let batch = gauge(4);
        let mut payload = vec![SPOOL_FMT_MSGPACK];
        payload.extend_from_slice(&rmp_serde::to_vec(&batch).unwrap());
        let decoded = decode_spool(&payload).expect("uncompressed msgpack decodes");
        assert!(same_batch(&batch, &decoded));
    }

    #[test]
    fn spool_encoded_payload_is_not_json() {
        // Guards the tag/JSON disambiguation: a new encoded payload must not be
        // mistakable for legacy JSON.
        let encoded = encode_spool(&gauge(1)).expect("encode");
        assert!(serde_json::from_slice::<serde_json::Value>(&encoded).is_err());
    }

    #[test]
    fn size_estimate_stays_close_to_the_json_size_it_replaces() {
        let attrs = |n: usize| -> Vec<(String, String)> {
            (0..n)
                .map(|i| {
                    (
                        format!("attribute.key.{i}"),
                        format!("value-{i}-{}", "x".repeat(i)),
                    )
                })
                .collect()
        };
        let SpoolBatch::Gauge(mut rows) = gauge(50) else {
            unreachable!()
        };
        for (i, row) in rows.iter_mut().enumerate() {
            row.resource_attributes = Arc::new(attrs(12));
            row.service_name = "checkout-service".into();
            row.metric_name = "http.server.request.duration".into();
            row.attributes = attrs(i % 8);
            row.time_unix = 1_764_000_000_000_000_000 + i as i64;
            row.value = i as f64 * 1.37;
        }
        let log = |i: usize| LogInsertRow {
            tenant_id: "tenant-a".into(),
            timestamp: 1_764_000_000_000_000_000 + i as i64,
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".into(),
            span_id: "00f067aa0ba902b7".into(),
            trace_flags: 1,
            severity_text: "INFO".into(),
            severity_number: 9,
            body: format!(
                "GET /api/cart/{i} completed in {i}ms \"ok\"\n{}",
                "y".repeat(i * 7)
            ),
            service_name: "checkout-service".into(),
            resource_schema_url: "".into(),
            resource_attributes: Arc::new(attrs(10)),
            scope_schema_url: "".into(),
            scope_name: "io.opentelemetry.http".into(),
            scope_version: "1.2.0".into(),
            scope_attributes: Arc::new(Vec::new()),
            log_attributes: attrs(i % 5),
            event_name: "".into(),
        };
        for batch in [
            gauge(1),
            SpoolBatch::Gauge(rows),
            SpoolBatch::Logs((0..50).map(log).collect()),
        ] {
            let json = serde_json::to_vec(&batch).unwrap().len() as f64;
            let ratio = batch_estimated_size(&batch) as f64 / json;
            assert!((0.5..=2.0).contains(&ratio), "estimate/json = {ratio}");
        }
    }
    struct TestWriter(ChWriter, std::path::PathBuf);
    impl TestWriter {
        fn new(url: &str, cfg: BatchConfig) -> Self {
            let dir =
                std::env::temp_dir().join(format!("rush-ingest-test-{}", uuid::Uuid::new_v4()));
            let spool = crate::spool::Spool::open(&dir, 0).unwrap();
            Self(
                ChWriter::with_batch_config(
                    Client::default()
                        .with_url(url)
                        .with_compression(clickhouse::Compression::None),
                    Arc::new(IngestBuffer::Disk(spool)),
                    cfg,
                ),
                dir,
            )
        }
    }
    impl Drop for TestWriter {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.1);
        }
    }

    #[tokio::test]
    async fn pending_and_delivery_metrics_distinguish_acceptance_failure_and_recovery() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let test = TestWriter::new(
            mock.url(),
            BatchConfig {
                max_rows: 3,
                buffer_bytes: 0, // the request that fills a batch inserts it
                ..BatchConfig::default()
            },
        );
        test.0.write(gauge(2)).await.unwrap();
        test.0.batcher.health[gauge(1).slot()]
            .first_row_ms
            .store(unix_millis() - 2_000, Ordering::Relaxed);
        test.0.record_pending(gauge(1).slot());
        let before = test.0.metrics.render_prometheus();
        assert!(before.contains("rush_ingest_batch_pending_rows{table=\"metrics_gauge\"} 2"));
        assert!(!before.contains("rush_ingest_delivery_total"));
        mock.add(handlers::failure(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ));
        assert!(matches!(
            test.0.write(gauge(1)).await,
            Err(WriteError::Backpressure)
        ));
        let failed = test.0.metrics.render_prometheus();
        assert!(failed.contains("rush_ingest_batch_flush_blocked{table=\"metrics_gauge\"} 1"));
        assert!(failed.contains(
            "rush_ingest_delivery_rows_total{outcome=\"backpressure\",table=\"metrics_gauge\"} 2"
        ));
        let received = mock.add(handlers::record::<GaugeRow>());
        test.0.flush_all().await;
        assert_eq!(received.collect::<Vec<_>>().await.len(), 2);
        let recovered = test.0.metrics.render_prometheus();
        assert!(recovered.contains("rush_ingest_batch_pending_rows{table=\"metrics_gauge\"} 0"));
        assert!(
            recovered.contains("rush_ingest_batch_oldest_age_seconds{table=\"metrics_gauge\"} 0")
        );
        assert!(recovered.contains(
            "rush_ingest_delivery_rows_total{outcome=\"inserted\",table=\"metrics_gauge\"} 2"
        ));
    }

    #[tokio::test]
    async fn invalid_replay_payload_is_partial_not_successful_delivery() {
        let test = TestWriter::new("http://127.0.0.1:9", BatchConfig::default());
        // TestWriter's spool has a zero-byte cap; use a separate bounded spool.
        let dir = test.1.join("replay");
        let buffer = Arc::new(IngestBuffer::Disk(
            crate::spool::Spool::open(&dir, 1024).unwrap(),
        ));
        buffer
            .append("untrusted-table-name", b"bad".to_vec())
            .await
            .unwrap();
        let metrics = Arc::new(SelfMetrics::new());
        let writer = ChWriter::new(
            Client::default().with_url("http://127.0.0.1:9"),
            buffer.clone(),
        )
        .with_metrics(metrics.clone());
        let shutdown = ShutdownController::new();
        shutdown.begin_drain();
        let task = writer.spawn_replayer(shutdown.clone());
        tokio::time::timeout(Duration::from_secs(2), async {
            while buffer.segment_count() > 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        shutdown.finish();
        task.await.unwrap();
        let text = metrics.render_prometheus();
        assert!(text.contains("rush_ingest_spool_discarded_total{backend=\"disk\",reason=\"payload_decode\",unit=\"record\"} 1"));
        assert!(
            text.contains(
                "rush_ingest_replay_batches_total{backend=\"disk\",outcome=\"partial\"} 1"
            )
        );
        assert!(!text.contains("last_success_timestamp"));
        assert!(!text.contains("untrusted-table-name"));
    }

    #[test]
    fn only_data_errors_count_as_permanent_rejections() {
        use clickhouse::error::Error;
        let rejected = |reason: &str| is_permanent_rejection(&Error::BadResponse(reason.into()));
        assert!(rejected("Code: 27. DB::Exception: Cannot parse input"));
        assert!(rejected("Code: 53"));
        assert!(!rejected("Code: 241. DB::Exception: Memory limit exceeded"));
        assert!(!rejected("Code: 60. DB::Exception: Unknown table"));
        assert!(!rejected("503 Service Unavailable"));
        assert!(rejected(
            "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). (TOO_MANY_PARTS)"
        ));
        // Same code, but a merge backlog: retry, never discard.
        assert!(!rejected(
            "Code: 252. DB::Exception: Too many parts (300). Merges are processing significantly slower than inserts. (TOO_MANY_PARTS)"
        ));
        assert!(!is_permanent_rejection(&Error::TimedOut));
    }

    #[tokio::test]
    async fn replay_resumes_after_a_failed_record_and_drops_one_clickhouse_keeps_rejecting() {
        use axum::{Router, body::Bytes, http::StatusCode, routing::any};
        let inserted = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = inserted.clone();
        let router = Router::new().route(
            "/",
            any(move |body: Bytes| {
                let seen = seen.clone();
                async move {
                    let has =
                        |marker: &str| body.windows(marker.len()).any(|w| w == marker.as_bytes());
                    if has("rejected-row") {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Code: 27. DB::Exception: Cannot parse input",
                        );
                    }
                    seen.lock()
                        .unwrap()
                        .push(if has("first-row") { "first" } else { "third" });
                    (StatusCode::OK, "")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let dir = std::env::temp_dir().join(format!("rush-replay-{}", uuid::Uuid::new_v4()));
        let buffer = Arc::new(IngestBuffer::Disk(
            crate::spool::Spool::open(&dir, 1 << 20).unwrap(),
        ));
        for name in ["first-row", "rejected-row", "third-row"] {
            let SpoolBatch::Gauge(mut rows) = gauge(1) else {
                unreachable!()
            };
            rows[0].metric_name = name.into();
            let payload = encode_spool(&SpoolBatch::Gauge(rows)).unwrap();
            buffer.append("metrics_gauge", payload).await.unwrap();
        }
        let writer = ChWriter::new(
            Client::default()
                .with_url(url)
                .with_validation(false)
                .with_compression(clickhouse::Compression::None),
            buffer.clone(),
        );
        let mut progress = ReplayProgress::default();
        for _ in 1..REPLAY_MAX_REJECTIONS {
            let drain = buffer.next_batch().await.unwrap();
            assert!(!writer.replay_records(&drain, &mut progress).await);
        }
        let drain = buffer.next_batch().await.unwrap();
        assert!(writer.replay_records(&drain, &mut progress).await);
        assert_eq!(progress.rejected_records, 1);
        assert!(buffer.commit(drain).await);
        // Each deliverable record reached ClickHouse exactly once.
        assert_eq!(*inserted.lock().unwrap(), ["first", "third"]);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejected_retries_do_not_enter_the_buffer() {
        let test = TestWriter::new(
            "http://127.0.0.1:9",
            // One insert permit: before the first failure is known, each permit's
            // insert leaves a fresh slot behind, so the bound below is per permit.
            // The concurrent case is no_rows_are_admitted_while_a_failed_table_retries.
            BatchConfig {
                max_rows: 2,
                insert_concurrency: 1,
                buffer_bytes: 0, // the request that fills a batch inserts it
                ..BatchConfig::default()
            },
        );
        let accepted = gauge(1);
        test.0.write(accepted.clone()).await.unwrap();
        let mut tasks = Vec::new();
        for _ in 0..20 {
            let writer = test.0.clone();
            tasks.push(tokio::spawn(async move { writer.write(gauge(1)).await }));
        }
        let mut admitted = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(()) => admitted += 1,
                Err(error) => assert!(matches!(error, WriteError::Backpressure)),
            }
        }
        // At most one write fits beside the in-flight row (max_rows 2).
        assert!(admitted <= 1);
        let slot = test.0.batcher.slots[accepted.slot()].lock().await;
        assert_eq!(slot.batch.as_ref().unwrap().len(), 1 + admitted);
        assert!(slot.needs_flush);
    }

    #[tokio::test]
    async fn failed_background_flush_blocks_even_small_new_writes() {
        let test = TestWriter::new("http://127.0.0.1:9", BatchConfig::default());
        test.0.write(gauge(1)).await.unwrap();
        test.0.flush_all().await;
        assert!(matches!(
            test.0.write(gauge(1)).await,
            Err(WriteError::Backpressure)
        ));
        let slot = test.0.batcher.slots[gauge(1).slot()].lock().await;
        assert_eq!(slot.batch.as_ref().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn byte_budget_applies_before_row_threshold() {
        let one = batch_estimated_size(&gauge(1));
        let test = TestWriter::new(
            "http://127.0.0.1:9",
            BatchConfig {
                max_rows: 1000,
                max_bytes: one + 1,
                buffer_bytes: 0, // the request that fills a batch inserts it
                ..BatchConfig::default()
            },
        );
        test.0.write(gauge(1)).await.unwrap();
        assert!(matches!(
            test.0.write(gauge(1)).await,
            Err(WriteError::Backpressure)
        ));
        let slot = test.0.batcher.slots[gauge(1).slot()].lock().await;
        assert_eq!(slot.bytes, one);
        assert_eq!(slot.batch.as_ref().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn oversized_rejected_request_is_never_retained() {
        let test = TestWriter::new(
            "http://127.0.0.1:9",
            BatchConfig {
                max_bytes: 1,
                ..BatchConfig::default()
            },
        );
        assert!(matches!(
            test.0.write(gauge(1)).await,
            Err(WriteError::Backpressure)
        ));
        assert!(!test.0.has_pending_batches().await);
    }

    #[tokio::test]
    async fn recovery_delivers_accepted_rows_once_and_allows_new_writes() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let test = TestWriter::new(
            mock.url(),
            BatchConfig {
                max_rows: 3,
                buffer_bytes: 0, // the request that fills a batch inserts it
                ..BatchConfig::default()
            },
        );
        test.0.write(gauge(2)).await.unwrap();
        mock.add(handlers::failure(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ));
        assert!(matches!(
            test.0.write(gauge(1)).await,
            Err(WriteError::Backpressure)
        ));
        let old = mock.add(handlers::record::<GaugeRow>());
        test.0.write(gauge(1)).await.unwrap();
        assert_eq!(old.collect::<Vec<_>>().await.len(), 2);
        let new = mock.add(handlers::record::<GaugeRow>());
        test.0.flush_all().await;
        assert_eq!(new.collect::<Vec<_>>().await.len(), 1);
        assert!(!test.0.has_pending_batches().await);
        assert_eq!(test.0.spool_segments(), 0);
    }

    #[tokio::test]
    async fn aged_buffer_flushes_and_shutdown_does_not_send_it_twice() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let test = TestWriter::new(
            mock.url(),
            BatchConfig {
                max_age: Duration::from_millis(10),
                ..BatchConfig::default()
            },
        );
        let received = mock.add(handlers::record::<GaugeRow>());
        test.0.write(gauge(2)).await.unwrap();
        test.0.spawn_flusher();
        let rows = tokio::time::timeout(Duration::from_secs(2), received.collect::<Vec<_>>())
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        test.0.flush_all().await;
        assert!(!test.0.has_pending_batches().await);
    }

    #[tokio::test]
    async fn slow_insert_does_not_block_admission_and_survives_its_caller() {
        use axum::{Router, http::StatusCode, routing::any};
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (signal, gate) = (reached.clone(), release.clone());
        let router = Router::new().route(
            "/",
            any(move || {
                let (signal, gate) = (signal.clone(), gate.clone());
                async move {
                    signal.notify_one();
                    gate.notified().await;
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let test = TestWriter::new(
            &url,
            // One insert permit: the table's only insert is the one held open.
            BatchConfig {
                max_rows: 2,
                insert_concurrency: 1,
                buffer_bytes: 0, // the request that fills a batch inserts it
                ..BatchConfig::default()
            },
        );
        let index = gauge(1).slot();
        test.0.write(gauge(1)).await.unwrap();
        let writer = test.0.clone();
        let flush = tokio::spawn(async move {
            writer.flush_all().await;
        });
        tokio::time::timeout(Duration::from_secs(2), reached.notified())
            .await
            .unwrap();
        // The insert is in flight without the slot lock: a new request is admitted.
        tokio::time::timeout(Duration::from_millis(50), test.0.write(gauge(1)))
            .await
            .unwrap()
            .unwrap();
        assert!(test.0.has_pending_batches().await);
        // The slot is full again; the next request waits a bounded time, then 429.
        let started = Instant::now();
        let busy = tokio::time::timeout(SLOT_WAIT * 3, test.0.write(gauge(1)))
            .await
            .unwrap();
        assert!(matches!(busy, Err(WriteError::Backpressure)));
        assert!(started.elapsed() >= SLOT_WAIT);
        // The flush's caller goes away; the delivery does not.
        flush.abort();
        assert!(flush.await.unwrap_err().is_cancelled());
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !test.0.batcher.slots[index].lock().await.needs_flush {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // The failed insert (spool full) put its row back ahead of the one
        // admitted meanwhile; neither acknowledged row is lost.
        let slot = test.0.batcher.slots[index].lock().await;
        assert_eq!(slot.batch.as_ref().unwrap().len(), 2);
        assert_eq!(slot.bytes, 2 * batch_estimated_size(&gauge(1)));
        drop(slot);
        let metrics = test.0.metrics.render_prometheus();
        assert!(metrics.contains(
            "rush_ingest_delivery_total{outcome=\"backpressure\",table=\"metrics_gauge\"} 1"
        ));
        assert!(metrics.contains(
            "rush_ingest_batch_rejections_total{reason=\"busy\",table=\"metrics_gauge\"} 1"
        ));
        server.abort();
    }

    /// With two insert permits per table, a second flush reaches ClickHouse
    /// while the first insert is still in flight, instead of waiting for it.
    #[tokio::test]
    async fn second_flush_runs_while_first_insert_is_in_flight() {
        let ch = HeldClickHouse::start(axum::http::StatusCode::OK).await;
        let test = ch.writer(BatchConfig {
            max_rows: 2,
            insert_concurrency: 2,
            buffer_bytes: 0, // the request that fills a batch inserts it
            ..BatchConfig::default()
        });
        // Fill the slot, then a request that needs a flush starts insert 1.
        test.0.write(gauge(1)).await.unwrap();
        let first = tokio::spawn({
            let writer = test.0.clone();
            async move { writer.write(gauge(1)).await }
        });
        ch.until_arrived(1, Duration::from_secs(2)).await;
        // Insert 1 is held open. The same again must start insert 2 now,
        // well inside SLOT_WAIT, rather than queue behind insert 1.
        test.0.write(gauge(1)).await.unwrap();
        let second = tokio::spawn({
            let writer = test.0.clone();
            async move { writer.write(gauge(1)).await }
        });
        ch.until_arrived(2, SLOT_WAIT / 2).await;
        // One insert finishes and its writer's row enters the slot. The other
        // insert's row is still in flight and still counts as pending.
        let index = gauge(1).slot();
        ch.gate.add_permits(1);
        tokio::time::timeout(Duration::from_secs(2), async {
            while test.0.batcher.slots[index].lock().await.batch.is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(test.0.batcher.health[index].rows.load(Ordering::SeqCst), 2);
        ch.gate.add_permits(16);
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
    }

    /// After an insert fails, no new rows enter the table's buffer until an
    /// insert succeeds, even while another permit's retry is in flight.
    #[tokio::test]
    async fn no_rows_are_admitted_while_a_failed_table_retries() {
        let ch = HeldClickHouse::start(axum::http::StatusCode::SERVICE_UNAVAILABLE).await;
        let test = ch.writer(BatchConfig {
            max_rows: 2,
            insert_concurrency: 4,
            buffer_bytes: 0, // the request that fills a batch inserts it
            ..BatchConfig::default()
        });
        let index = gauge(1).slot();
        // Insert 1 fails: its row is restored and the table is failing.
        test.0.write(gauge(1)).await.unwrap();
        let first = tokio::spawn({
            let writer = test.0.clone();
            async move { writer.write(gauge(1)).await }
        });
        ch.until_arrived(1, Duration::from_secs(2)).await;
        ch.gate.add_permits(1);
        assert!(matches!(
            first.await.unwrap(),
            Err(WriteError::Backpressure)
        ));
        // A retry (insert 2) takes the restored row and is held open.
        let retry = tokio::spawn({
            let writer = test.0.clone();
            async move { writer.write(gauge(1)).await }
        });
        ch.until_arrived(2, Duration::from_secs(2)).await;
        // Meanwhile a new row finds an empty slot, but the table is failing.
        let during = test.0.write(gauge(1)).await;
        assert!(matches!(during, Err(WriteError::Backpressure)));
        assert!(test.0.batcher.slots[index].lock().await.batch.is_none());
        ch.gate.add_permits(1);
        assert!(matches!(
            retry.await.unwrap(),
            Err(WriteError::Backpressure)
        ));
        // Only the one acknowledged row is retained.
        let slot = test.0.batcher.slots[index].lock().await;
        assert_eq!(slot.batch.as_ref().unwrap().len(), 1);
    }

    /// With the budget on, a failed background insert keeps its rows; the next
    /// request retries them first, admits nothing new while the table fails,
    /// and every accepted row is delivered exactly once after recovery.
    #[tokio::test]
    async fn failed_background_insert_is_retried_by_the_next_request() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let test = TestWriter::new(
            mock.url(),
            BatchConfig {
                max_rows: 3,
                ..BatchConfig::default()
            },
        );
        let index = gauge(1).slot();
        mock.add(handlers::failure(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ));
        test.0.write(gauge(2)).await.unwrap();
        test.0.write(gauge(1)).await.unwrap(); // the batch is due: insert in the background
        tokio::time::timeout(Duration::from_secs(5), async {
            while !test.0.batcher.health[index].failing.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the background insert fails");
        assert_eq!(
            test.0.batcher.slots[index]
                .lock()
                .await
                .batch
                .as_ref()
                .unwrap()
                .len(),
            3
        );
        let old = mock.add(handlers::record::<GaugeRow>());
        test.0.write(gauge(1)).await.unwrap();
        assert_eq!(old.collect::<Vec<_>>().await.len(), 3);
        let new = mock.add(handlers::record::<GaugeRow>());
        test.0.flush_all().await;
        assert_eq!(new.collect::<Vec<_>>().await.len(), 1);
        assert!(!test.0.has_pending_batches().await);
        assert_eq!(test.0.batcher.buffered.load(Ordering::SeqCst), 0);
    }

    /// A fake ClickHouse that holds each request until a permit is added to
    /// `gate`, then answers `status`. `arrived` counts requests received.
    struct HeldClickHouse {
        url: String,
        arrived: Arc<std::sync::atomic::AtomicUsize>,
        gate: Arc<tokio::sync::Semaphore>,
        server: tokio::task::JoinHandle<()>,
    }

    impl HeldClickHouse {
        async fn start(status: axum::http::StatusCode) -> Self {
            use axum::{Router, routing::any};
            let arrived = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let (count, wait) = (arrived.clone(), gate.clone());
            let router = Router::new().route(
                "/",
                any(move || {
                    let (count, wait) = (count.clone(), wait.clone());
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        let _ = wait.acquire().await.map(|permit| permit.forget());
                        status
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            Self {
                url,
                arrived,
                gate,
                server,
            }
        }

        /// A writer whose every request to this server is an insert (no schema
        /// validation), with a zero-byte spool so failed inserts cannot spool.
        fn writer(&self, cfg: BatchConfig) -> TestWriter {
            let dir =
                std::env::temp_dir().join(format!("rush-ingest-test-{}", uuid::Uuid::new_v4()));
            TestWriter(
                ChWriter::with_batch_config(
                    Client::default()
                        .with_url(&self.url)
                        .with_validation(false)
                        .with_compression(clickhouse::Compression::None),
                    Arc::new(IngestBuffer::Disk(
                        crate::spool::Spool::open(&dir, 0).unwrap(),
                    )),
                    cfg,
                ),
                dir,
            )
        }

        async fn until_arrived(&self, n: usize, within: Duration) {
            tokio::time::timeout(within, async {
                while self.arrived.load(Ordering::SeqCst) < n {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{n} requests did not arrive within {within:?}"));
        }
    }

    impl Drop for HeldClickHouse {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    /// With a buffer budget, the request that fills the batch returns at once;
    /// the insert runs in the background and later rows keep landing.
    #[tokio::test]
    async fn full_batch_is_inserted_in_the_background_and_the_request_returns() {
        let ch = HeldClickHouse::start(axum::http::StatusCode::OK).await;
        let test = ch.writer(BatchConfig {
            max_rows: 2,
            insert_concurrency: 1,
            buffer_bytes: 1 << 20,
            ..BatchConfig::default()
        });
        let index = gauge(1).slot();
        test.0.write(gauge(1)).await.unwrap();
        tokio::time::timeout(Duration::from_millis(200), test.0.write(gauge(1)))
            .await
            .expect("the request that fills the batch does not wait for its insert")
            .unwrap();
        ch.until_arrived(1, Duration::from_secs(2)).await;
        // The only insert permit is busy; the next row still lands in memory.
        tokio::time::timeout(Duration::from_millis(200), test.0.write(gauge(1)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            test.0.batcher.slots[index]
                .lock()
                .await
                .batch
                .as_ref()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(test.0.batcher.health[index].rows.load(Ordering::SeqCst), 3);
        ch.gate.add_permits(16);
    }

    /// While every insert permit is busy, rows land up to the budget; past it a
    /// request waits up to SLOT_WAIT for room, then gets a retryable 429.
    #[tokio::test]
    async fn rows_land_up_to_the_buffer_budget_then_429() {
        let ch = HeldClickHouse::start(axum::http::StatusCode::OK).await;
        let row = batch_estimated_size(&gauge(1));
        let test = ch.writer(BatchConfig {
            max_rows: 2,
            insert_concurrency: 1,
            buffer_bytes: 3 * row,
            ..BatchConfig::default()
        });
        test.0.write(gauge(1)).await.unwrap();
        test.0.write(gauge(1)).await.unwrap(); // starts insert 1 with 2 rows
        ch.until_arrived(1, Duration::from_secs(2)).await;
        test.0.write(gauge(1)).await.unwrap(); // the third row fits the budget
        let started = Instant::now();
        let over = test.0.write(gauge(1)).await;
        assert!(matches!(over, Err(WriteError::Backpressure)));
        assert!(started.elapsed() >= SLOT_WAIT);
        ch.gate.add_permits(16);
    }

    /// A request waiting for budget gets in as soon as an insert frees it, and
    /// the rows that piled up meanwhile are inserted next.
    #[tokio::test]
    async fn waiting_request_gets_in_when_an_insert_frees_the_budget() {
        let ch = HeldClickHouse::start(axum::http::StatusCode::OK).await;
        let row = batch_estimated_size(&gauge(1));
        let test = ch.writer(BatchConfig {
            max_rows: 2,
            insert_concurrency: 1,
            buffer_bytes: 3 * row,
            ..BatchConfig::default()
        });
        test.0.write(gauge(1)).await.unwrap();
        test.0.write(gauge(1)).await.unwrap();
        ch.until_arrived(1, Duration::from_secs(2)).await;
        test.0.write(gauge(1)).await.unwrap();
        let waiting = tokio::spawn({
            let writer = test.0.clone();
            async move { writer.write(gauge(1)).await }
        });
        tokio::time::sleep(SLOT_WAIT / 4).await;
        ch.gate.add_permits(1); // insert 1 finishes and frees two rows of budget
        waiting.await.unwrap().unwrap();
        // Rows 3 and 4 fill the next batch, which goes out as insert 2.
        ch.until_arrived(2, Duration::from_secs(2)).await;
        ch.gate.add_permits(16);
    }

    fn tenant_gauge(tenant: &str, name: &str) -> SpoolBatch {
        let SpoolBatch::Gauge(mut rows) = gauge(1) else {
            unreachable!()
        };
        rows[0].tenant_id = tenant.into();
        rows[0].metric_name = name.into();
        SpoolBatch::Gauge(rows)
    }

    /// One tenant's rows span too many partitions, so ClickHouse rejects the
    /// shared insert. The other tenant's rows in that insert, and records
    /// spooled after it, must still be delivered.
    #[tokio::test]
    async fn rejected_rows_of_one_tenant_do_not_block_other_tenants() {
        use axum::{Router, body::Bytes, http::StatusCode, routing::any};
        let inserted = Arc::new(std::sync::Mutex::new(Vec::<&str>::new()));
        let seen = inserted.clone();
        let router = Router::new().route(
            "/",
            any(move |body: Bytes| {
                let seen = seen.clone();
                async move {
                    let has = |m: &str| body.windows(m.len()).any(|w| w == m.as_bytes());
                    if has("poison") {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Code: 252. DB::Exception: Too many partitions for single INSERT block (more than 100). (TOO_MANY_PARTS)",
                        );
                    }
                    for name in ["good-b", "later-b"] {
                        if has(name) {
                            seen.lock().unwrap().push(name);
                        }
                    }
                    (StatusCode::OK, "")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let dir = std::env::temp_dir().join(format!("rush-replay-{}", uuid::Uuid::new_v4()));
        let buffer = Arc::new(IngestBuffer::Disk(
            crate::spool::Spool::open(&dir, 1 << 20).unwrap(),
        ));
        let writer = ChWriter::with_batch_config(
            Client::default()
                .with_url(url)
                .with_validation(false)
                .with_compression(clickhouse::Compression::None),
            buffer.clone(),
            BatchConfig {
                max_rows: 1000,
                max_age: Duration::from_secs(60),
                max_bytes: 1 << 20,
                ..BatchConfig::default()
            },
        );
        // Both tenants coalesce into one insert, which fails and is spooled.
        writer
            .write(tenant_gauge("tenant-a", "poison"))
            .await
            .unwrap();
        writer
            .write(tenant_gauge("tenant-b", "good-b"))
            .await
            .unwrap();
        writer.flush_all().await;
        let later = encode_spool(&tenant_gauge("tenant-b", "later-b")).unwrap();
        buffer.append("metrics_gauge", later).await.unwrap();

        let mut progress = ReplayProgress::default();
        let drain = buffer.next_batch().await.unwrap();
        assert!(!writer.replay_records(&drain, &mut progress).await);
        // Tenant B's rows from the shared insert land on the first pass.
        assert_eq!(*inserted.lock().unwrap(), ["good-b"]);
        for _ in 2..REPLAY_MAX_REJECTIONS {
            let drain = buffer.next_batch().await.unwrap();
            assert!(!writer.replay_records(&drain, &mut progress).await);
        }
        let drain = buffer.next_batch().await.unwrap();
        assert!(writer.replay_records(&drain, &mut progress).await);
        assert_eq!(progress.rejected_records, 1);
        assert!(buffer.commit(drain).await);
        assert_eq!(*inserted.lock().unwrap(), ["good-b", "later-b"]);
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rows_timestamped_far_in_the_future_are_dropped_and_counted() {
        use clickhouse::test::{Mock, handlers};
        let mock = Mock::new();
        let test = TestWriter::new(mock.url(), BatchConfig::default());
        let now_ns = unix_millis() as i64 * 1_000_000;
        let SpoolBatch::Gauge(mut rows) = gauge(3) else {
            unreachable!()
        };
        rows[0].time_unix = now_ns + 3_600_000_000_000; // an hour of clock skew is kept
        rows[1].time_unix = now_ns + 2 * MAX_FUTURE_SKEW.as_nanos() as i64;
        rows[2].time_unix = i64::MAX;
        let received = mock.add(handlers::record::<GaugeRow>());
        test.0.write(SpoolBatch::Gauge(rows)).await.unwrap();
        test.0.flush_all().await;
        let rows = received.collect::<Vec<_>>().await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].time_unix, now_ns + 3_600_000_000_000);
        assert!(test.0.metrics.render_prometheus().contains(
            "rush_ingest_rows_dropped_total{reason=\"future_timestamp\",table=\"metrics_gauge\"} 2"
        ));
    }

    #[test]
    fn metric_firewall_runs_on_the_blocking_pool() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let test = TestWriter::new("http://127.0.0.1:9", BatchConfig::default());
            let block_m = crate::metric_firewall::RawRule {
                enabled: true,
                action: "block".into(),
                metric_pattern: "m".into(),
                metric_regex: false,
                match_label_key: String::new(),
                match_label_value: String::new(),
                match_label_value_regex: false,
                drop_label_pattern: String::new(),
                drop_label_regex: false,
            };
            *test.0.firewall.write().unwrap() =
                Arc::new(crate::metric_firewall::MetricFirewall::compile(&[block_m]));
            // The only blocking thread is busy until released.
            let (release, busy) = std::sync::mpsc::channel::<()>();
            let held = tokio::task::spawn_blocking(move || busy.recv());
            let writer = test.0.clone();
            let write = tokio::spawn(async move { writer.write(gauge(2)).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!write.is_finished());
            release.send(()).unwrap();
            held.await.unwrap().unwrap();
            write.await.unwrap().unwrap();
            // Every row was blocked, so nothing reached the batcher.
            assert!(!test.0.has_pending_batches().await);
        });
    }
}
