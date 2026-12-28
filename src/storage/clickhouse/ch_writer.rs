//! ClickHouse's typed insert format and error classification.
use crate::models::ingest::{
    ExpHistogramRow, GaugeRow, HistogramRow, LogInsertRow, RumReplayChunk, SumRow, SummaryRow,
    TraceInsertRow,
};
use crate::models::profile::ProfileRow;
use crate::models::rum::RumRecord;
use crate::models::trace::WideEvent;
use clickhouse::Client;
use std::time::Duration;

pub use crate::storage::ingest::*;
pub type ChWriter = BatchWriter<Client>;

impl IngestSink for Client {
    type Error = clickhouse::error::Error;

    async fn insert_batch(&self, batch: &SpoolBatch) -> Result<(), Self::Error> {
        try_insert(self, batch).await
    }

    fn is_permanent_rejection(error: &Self::Error) -> bool {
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
}
/// ClickHouse error codes meaning the rows themselves can never be inserted
/// (unparseable, mistyped or out-of-range values). Everything else, including
/// overload, a missing table during migrations, and network errors, is retried.
const PERMANENT_INSERT_ERRORS: [u32; 14] =
    [6, 26, 27, 32, 33, 38, 41, 53, 69, 70, 72, 117, 131, 349];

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

pub(crate) async fn insert_within(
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
