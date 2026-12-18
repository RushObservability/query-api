//! Reserve capacity before polling a request body. Never queue full bodies
//! behind the decoder semaphore without charging their memory to a tenant.
use super::{IngestError, IngestLimits};
use axum::{
    body::Body,
    extract::Request,
    http::{StatusCode, header},
};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Usage {
    total: usize,
    tenants: HashMap<String, usize>,
}

#[derive(Clone)]
pub(super) struct Budget {
    cap: usize,
    timeout: Duration,
    usage: Arc<Mutex<Usage>>,
}

struct Reservation {
    usage: Arc<Mutex<Usage>>,
    tenant: String,
    charged: usize,
    body: Bytes,
}

impl AsRef<[u8]> for Reservation {
    fn as_ref(&self) -> &[u8] {
        &self.body
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut usage = self.usage.lock().unwrap();
        usage.total -= self.charged;
        let used = usage.tenants.get_mut(&self.tenant).unwrap();
        *used -= self.charged;
        if *used == 0 {
            usage.tenants.remove(&self.tenant);
        }
    }
}

impl Budget {
    pub(super) fn new(cap: usize, timeout: Duration) -> Self {
        Self {
            cap,
            timeout,
            usage: Arc::default(),
        }
    }

    fn reserve(&self, tenant: &str, size: usize) -> Option<Reservation> {
        // Also bound the number of simultaneous tiny or empty requests.
        let charged = size.max(16 * 1024);
        let mut usage = self.usage.lock().unwrap();
        if usage.total + charged > self.cap
            || usage.tenants.get(tenant).copied().unwrap_or_default() + charged > self.cap / 2
        {
            return None;
        }
        usage.total += charged;
        *usage.tenants.entry(tenant.to_owned()).or_default() += charged;
        Some(Reservation {
            usage: self.usage.clone(),
            tenant: tenant.to_owned(),
            charged,
            body: Bytes::new(),
        })
    }
}

impl IngestLimits {
    pub async fn buffer_request(
        &self,
        req: Request,
        source: &'static str,
        tenant: &str,
        route_limit: usize,
    ) -> Result<Request, IngestError> {
        let (parts, body) = req.into_parts();
        let cap = route_limit.min(self.max_compressed_bytes);
        let declared = parts
            .headers
            .get(header::CONTENT_LENGTH)
            .map(|v| {
                v.to_str()
                    .ok()
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or_else(|| self.malformed(source, "invalid ingest content length"))
            })
            .transpose()?;
        // Chunked uploads reserve a full request. Enforce even a smaller
        // declared length on the stream so it cannot understate the charge.
        let size = declared.unwrap_or(cap);
        if size > cap {
            return Err(self.reject(
                source,
                "compressed_bytes",
                StatusCode::PAYLOAD_TOO_LARGE,
                "ingest payload exceeds configured limit",
            ));
        }
        let mut reservation = self.buffer.reserve(tenant, size).ok_or_else(|| {
            self.reject(
                source,
                "buffer_capacity",
                StatusCode::TOO_MANY_REQUESTS,
                "ingest buffer is busy; retry later",
            )
        })?;
        let collect = async {
            let mut chunks = body.into_data_stream();
            let mut first = Bytes::new();
            let mut buffer = None;
            while let Some(chunk) = chunks.next().await {
                let chunk =
                    chunk.map_err(|_| self.malformed(source, "incomplete ingest request body"))?;
                if chunk.is_empty() {
                    continue;
                }
                let current = buffer.as_ref().map_or(first.len(), BytesMut::len);
                if chunk.len() > size - current {
                    return Err(self.reject(
                        source,
                        "compressed_bytes",
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "ingest payload exceeded its byte limit",
                    ));
                }
                if first.is_empty() && buffer.is_none() {
                    first = chunk;
                } else {
                    // Coalesce incrementally so a stream of tiny frames cannot
                    // build an unbounded list of separately retained chunks.
                    buffer
                        .get_or_insert_with(|| {
                            let mut bytes = BytesMut::with_capacity(size);
                            bytes.extend_from_slice(&first);
                            first = Bytes::new();
                            bytes
                        })
                        .extend_from_slice(&chunk);
                }
            }
            Ok(buffer.map_or(first, BytesMut::freeze))
        };
        reservation.body = tokio::time::timeout(self.buffer.timeout, collect)
            .await
            .map_err(|_| {
                self.reject(
                    source,
                    "body_timeout",
                    StatusCode::REQUEST_TIMEOUT,
                    "ingest body read timed out",
                )
            })??;
        if declared.is_some_and(|length| length != reservation.body.len()) {
            return Err(self.malformed(source, "incomplete ingest request body"));
        }
        // Bytes clones (including those in a blocking decoder) keep the
        // reservation alive even if the client disconnects during decoding.
        Ok(Request::from_parts(
            parts,
            Body::from(Bytes::from_owner(reservation)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::self_metrics::SelfMetrics;
    fn limits() -> IngestLimits {
        let mut limits = IngestLimits::for_test(Arc::new(SelfMetrics::new()));
        limits.buffer = Budget::new(32 * 1024, Duration::from_millis(25));
        limits
    }

    #[tokio::test]
    async fn one_tenant_cannot_fill_the_process_or_undercount_cloned_bytes() {
        let l = limits();
        let send =
            |tenant| l.buffer_request(Request::new(Body::from("test")), "otlp", tenant, 1024);
        let a = send("a").await.unwrap();
        let bytes = axum::body::to_bytes(a.into_body(), 1024).await.unwrap();
        let clone = bytes.clone();
        drop(bytes);
        assert_eq!(
            send("a").await.unwrap_err().0,
            StatusCode::TOO_MANY_REQUESTS
        );
        let b = send("b").await.unwrap();
        assert_eq!(
            send("c").await.unwrap_err().0,
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(clone);
        drop(b);
        assert!(l.buffer.usage.lock().unwrap().tenants.is_empty());
        assert!(send("a").await.is_ok());
    }

    #[tokio::test]
    async fn fragmented_uploads_are_accounted_and_preserve_the_body() {
        let l = limits();
        for size in [5, 6] {
            let chunks = ["ab", "", "cd", "ef"]
                .map(|part| Ok::<_, std::io::Error>(Bytes::from_static(part.as_bytes())));
            let body = Body::from_stream(futures_util::stream::iter(chunks));
            let result = l
                .buffer_request(Request::new(body), "otlp", "a", size)
                .await;
            if size == 5 {
                assert_eq!(result.unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
            } else {
                assert_eq!(
                    axum::body::to_bytes(result.unwrap().into_body(), size)
                        .await
                        .unwrap(),
                    "abcdef"
                );
            }
            assert_eq!(l.buffer.usage.lock().unwrap().total, 0);
        }
    }

    #[tokio::test]
    async fn byte_ceiling_and_deadline_apply_before_extraction_and_release_capacity() {
        let l = limits();
        for length in [None, Some("1"), Some("50")] {
            let mut req = Request::new(Body::from("oversize"));
            if let Some(value) = length {
                req.headers_mut()
                    .insert(header::CONTENT_LENGTH, value.parse().unwrap());
            }
            assert_eq!(
                l.buffer_request(req, "rum", "a", 4).await.unwrap_err().0,
                StatusCode::PAYLOAD_TOO_LARGE
            );
        }
        let body =
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
        assert_eq!(
            l.buffer_request(Request::new(body), "rum", "a", 4)
                .await
                .unwrap_err()
                .0,
            StatusCode::REQUEST_TIMEOUT
        );
        assert_eq!(l.buffer.usage.lock().unwrap().total, 0);
    }
}
