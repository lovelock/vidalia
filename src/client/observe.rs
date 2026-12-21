//! Terminal wrapper that implements timeouts, transfer statistics and
//! progress callbacks for each individual attempt.

#![allow(dead_code, unused_assignments)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use http_body::Body as HttpBody;
use tokio::time::Instant;

use crate::core::body::{Body, BoxStream};
use crate::core::error::{Error, Result, TimeoutError, TimeoutPhase};
use crate::core::options::{
    Direction, Options, Progress, TransferStats,
};
use crate::core::request::Request;
use crate::core::response::Response;
use crate::core::stack::Handler;

pub(crate) struct ObservedHandler {
    inner: Arc<dyn Handler>,
}

impl ObservedHandler {
    pub(crate) fn new(inner: Arc<dyn Handler>) -> Self {
        Self { inner }
    }
}

fn notify_progress(opts: &Options, direction: Direction, transferred: u64, total: Option<u64>) {
    if let Some(cb) = &opts.progress {
        cb(Progress {
            direction,
            transferred,
            total,
        });
    }
}

#[async_trait]
impl Handler for ObservedHandler {
    async fn handle(&self, mut req: Request, opts: Options) -> Result<Response> {
        let start = Instant::now();
        let deadline = opts.timeout.map(|d| start + d);
        let url = Some(req.uri().clone());
        let method = Some(req.method().clone());

        // Request body accounting / progress.
        let upload_counter = Arc::new(AtomicU64::new(0));
        let upload_total = req.body().size_hint().exact();
        match req.body() {
            Body::Empty => {}
            Body::Bytes(bytes) => {
                let len = bytes.len() as u64;
                upload_counter.store(len, Ordering::SeqCst);
                if len > 0 {
                    notify_progress(&opts, Direction::Upload, len, Some(len));
                }
            }
            Body::Stream(_) => {
                if opts.progress.is_some() || opts.on_stats.is_some() {
                    let original = std::mem::replace(req.body_mut(), Body::Empty);
                    let counter = upload_counter.clone();
                    let progress = opts.progress.clone();
                    let total = upload_total;
                    let stream = original.into_stream().map(move |item| {
                        if let Ok(chunk) = &item {
                            let transferred = counter.fetch_add(chunk.len() as u64, Ordering::SeqCst)
                                + chunk.len() as u64;
                            if let Some(cb) = &progress {
                                cb(Progress {
                                    direction: Direction::Upload,
                                    transferred,
                                    total,
                                });
                            }
                        }
                        item
                    });
                    *req.body_mut() = Body::from_stream(stream);
                }
            }
        }

        let result = {
            let fut = self.inner.handle(req, opts.clone());
            match deadline {
                Some(deadline) => match tokio::time::timeout_at(deadline, fut).await {
                    Ok(result) => result,
                    Err(_) => Err(Error::Timeout(TimeoutError::new(
                        TimeoutPhase::ResponseHead,
                        opts.timeout,
                    ))),
                },
                None => fut.await,
            }
        };

        let mut response = match result {
            Ok(response) => response,
            Err(err) => {
                if let Some(cb) = &opts.on_stats {
                    cb(TransferStats {
                        url,
                        method,
                        status: None,
                        version: None,
                        upload_bytes: upload_counter.load(Ordering::SeqCst),
                        download_bytes: 0,
                        total_time: start.elapsed(),
                        connect_time: None,
                        first_byte_time: None,
                        error: Some(err.to_string()),
                    });
                }
                return Err(err);
            }
        };

        let first_byte_time = Some(start.elapsed());
        match response.body() {
            Body::Empty => {
                if let Some(cb) = &opts.on_stats {
                    cb(TransferStats {
                        url,
                        method,
                        status: Some(response.status()),
                        version: Some(response.version()),
                        upload_bytes: upload_counter.load(Ordering::SeqCst),
                        download_bytes: 0,
                        total_time: start.elapsed(),
                        connect_time: None,
                        first_byte_time,
                        error: None,
                    });
                }
            }
            Body::Bytes(bytes) => {
                let len = bytes.len() as u64;
                if len > 0 {
                    notify_progress(&opts, Direction::Download, len, Some(len));
                }
                if let Some(cb) = &opts.on_stats {
                    cb(TransferStats {
                        url,
                        method,
                        status: Some(response.status()),
                        version: Some(response.version()),
                        upload_bytes: upload_counter.load(Ordering::SeqCst),
                        download_bytes: len,
                        total_time: start.elapsed(),
                        connect_time: None,
                        first_byte_time,
                        error: None,
                    });
                }
            }
            Body::Stream(_) => {
                let total = response.body().size_hint().exact();
                let inner = std::mem::replace(response.body_mut(), Body::Empty).into_stream();
                let state = StreamState {
                    inner,
                    upload_counter,
                    download_bytes: 0,
                    total,
                    status: Some(response.status()),
                    version: Some(response.version()),
                    url,
                    method,
                    start,
                    first_byte_time,
                    deadline,
                    timeout: opts.timeout,
                    on_stats: opts.on_stats.clone(),
                    on_progress: opts.progress.clone(),
                    finished: false,
                };
                let stream = futures_util::stream::unfold(state, |mut state| async move {
                    if state.finished {
                        return None;
                    }
                    let next = match state.deadline {
                        Some(deadline) => {
                            match tokio::time::timeout_at(deadline, state.inner.next()).await {
                                Ok(next) => next,
                                Err(_) => {
                                    let err = Error::Timeout(TimeoutError::new(
                                        TimeoutPhase::Body,
                                        state.timeout,
                                    ));
                                    state.finish(Some(err.to_string()));
                                    state.finished = true;
                                    return Some((Err(err), state));
                                }
                            }
                        }
                        None => state.inner.next().await,
                    };
                    match next {
                        Some(Ok(chunk)) => {
                            state.download_bytes += chunk.len() as u64;
                            if let Some(cb) = &state.on_progress {
                                cb(Progress {
                                    direction: Direction::Download,
                                    transferred: state.download_bytes,
                                    total: state.total,
                                });
                            }
                            Some((Ok(chunk), state))
                        }
                        Some(Err(err)) => {
                            state.finish(Some(err.to_string()));
                            state.finished = true;
                            Some((Err(err), state))
                        }
                        None => {
                            state.finish(None);
                            state.finished = true;
                            None
                        }
                    }
                });
                *response.body_mut() = Body::from_stream(stream);
            }
        }
        Ok(response)
    }
}

struct StreamState {
    inner: BoxStream<'static, Result<Bytes>>,
    upload_counter: Arc<AtomicU64>,
    download_bytes: u64,
    total: Option<u64>,
    status: Option<http::StatusCode>,
    version: Option<http::Version>,
    url: Option<http::Uri>,
    method: Option<http::Method>,
    start: Instant,
    first_byte_time: Option<Duration>,
    deadline: Option<Instant>,
    timeout: Option<Duration>,
    on_stats: Option<Arc<dyn Fn(TransferStats) + Send + Sync>>,
    on_progress: Option<Arc<dyn Fn(Progress) + Send + Sync>>,
    finished: bool,
}

impl StreamState {
    fn finish(&mut self, error: Option<String>) {
        if let Some(cb) = &self.on_stats {
            let upload = self.upload_counter.load(Ordering::SeqCst);
            cb(TransferStats {
                url: self.url.clone(),
                method: self.method.clone(),
                status: self.status,
                version: self.version,
                upload_bytes: upload,
                download_bytes: self.download_bytes,
                total_time: self.start.elapsed(),
                connect_time: None,
                first_byte_time: self.first_byte_time,
                error,
            });
        }
    }
}