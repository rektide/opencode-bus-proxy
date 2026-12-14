//! Bounded, redacted gateway telemetry for source freshness, downstream delivery,
//! and forwarded HTTP/WebSocket traffic.
//!
//! Only fixed static categories, numeric counters/gauges, and monotonic ages
//! leave this boundary: raw paths, query strings, IDs, headers, credentials,
//! and payload values are never recorded.

use crate::handover::monotonic_ms;
use http::{Method, StatusCode};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

/// Classify a forwarded request path into a fixed, bounded API category.
pub(crate) fn forward_category(path: &str) -> &'static str {
    if matches_prefix(path, "/api/rpc") {
        "rpc"
    } else if matches_prefix(path, "/api/session")
        || matches_prefix(path, "/api/experimental/session")
    {
        "session"
    } else if matches_prefix(path, "/api/provider") {
        "provider"
    } else if matches_prefix(path, "/api/model") {
        "model"
    } else if matches_prefix(path, "/api/mcp") {
        "mcp"
    } else if matches_prefix(path, "/api/config") {
        "config"
    } else if matches_prefix(path, "/api/credential") {
        "credential"
    } else if matches_prefix(path, "/api/agent") {
        "agent"
    } else if matches_prefix(path, "/api/info") || matches_prefix(path, "/api/location") {
        "info"
    } else if path.starts_with("/api/") {
        "api_other"
    } else {
        "other"
    }
}

fn matches_prefix(path: &str, prefix: &str) -> bool {
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[derive(Clone, Copy)]
struct InFlightEntry {
    started_ms: u64,
    category: &'static str,
    method: &'static str,
}

#[derive(Default, Clone)]
struct CategoryStats {
    requests: u64,
    in_flight: u64,
    status_2xx: u64,
    status_4xx: u64,
    status_5xx: u64,
    errors: u64,
    cancelled: u64,
    duration_ms_total: u64,
    duration_ms_max: u64,
    last_status: Option<u16>,
    last_activity_ms: u64,
}

pub(crate) struct Metrics {
    started_at_ms: u64,

    // Source counters (kept compatible with handover Image.metrics: [frames, bytes, failures])
    pub(crate) frames: AtomicU64,
    pub(crate) bytes: AtomicU64,
    pub(crate) failures: AtomicU64,

    // Source freshness & failure-reason telemetry
    source_epoch_started_ms: AtomicU64,
    source_last_bytes_ms: AtomicU64,
    source_last_frame_ms: AtomicU64,
    source_last_failure_ms: AtomicU64,
    source_last_failure_reason: Mutex<Option<&'static str>>,
    source_failures_by_reason: Mutex<BTreeMap<&'static str, u64>>,

    // Downstream SSE client delivery telemetry
    client_frames_written: AtomicU64,
    client_bytes_written: AtomicU64,
    client_heartbeats_sent: AtomicU64,
    client_disconnects: Mutex<BTreeMap<&'static str, u64>>,

    // Forwarded HTTP request & tunnel telemetry
    forward_next_id: AtomicU64,
    forward_requests: AtomicU64,
    forward_in_flight: AtomicU64,
    forward_status_1xx: AtomicU64,
    forward_status_2xx: AtomicU64,
    forward_status_3xx: AtomicU64,
    forward_status_4xx: AtomicU64,
    forward_status_5xx: AtomicU64,
    forward_errors_bad_gateway: AtomicU64,
    forward_errors_gateway_timeout: AtomicU64,
    forward_errors_stopping: AtomicU64,
    forward_errors_handover_paused: AtomicU64,
    forward_errors_bad_request: AtomicU64,
    forward_errors_method_not_allowed: AtomicU64,
    forward_errors_client_cancelled: AtomicU64,
    forward_headers_duration_ms_total: AtomicU64,
    forward_headers_duration_ms_max: AtomicU64,
    forward_last_request_ms: AtomicU64,
    forward_last_response_ms: AtomicU64,
    forward_last_error_ms: AtomicU64,
    forward_tunnels_active: AtomicU64,
    forward_tunnels_total: AtomicU64,
    forward_tunnels_failed: AtomicU64,
    in_flight: Mutex<BTreeMap<u64, InFlightEntry>>,
    categories: Mutex<BTreeMap<&'static str, CategoryStats>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            started_at_ms: monotonic_ms(),
            frames: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            source_epoch_started_ms: AtomicU64::new(0),
            source_last_bytes_ms: AtomicU64::new(0),
            source_last_frame_ms: AtomicU64::new(0),
            source_last_failure_ms: AtomicU64::new(0),
            source_last_failure_reason: Mutex::new(None),
            source_failures_by_reason: Mutex::new(BTreeMap::new()),
            client_frames_written: AtomicU64::new(0),
            client_bytes_written: AtomicU64::new(0),
            client_heartbeats_sent: AtomicU64::new(0),
            client_disconnects: Mutex::new(BTreeMap::new()),
            forward_next_id: AtomicU64::new(1),
            forward_requests: AtomicU64::new(0),
            forward_in_flight: AtomicU64::new(0),
            forward_status_1xx: AtomicU64::new(0),
            forward_status_2xx: AtomicU64::new(0),
            forward_status_3xx: AtomicU64::new(0),
            forward_status_4xx: AtomicU64::new(0),
            forward_status_5xx: AtomicU64::new(0),
            forward_errors_bad_gateway: AtomicU64::new(0),
            forward_errors_gateway_timeout: AtomicU64::new(0),
            forward_errors_stopping: AtomicU64::new(0),
            forward_errors_handover_paused: AtomicU64::new(0),
            forward_errors_bad_request: AtomicU64::new(0),
            forward_errors_method_not_allowed: AtomicU64::new(0),
            forward_errors_client_cancelled: AtomicU64::new(0),
            forward_headers_duration_ms_total: AtomicU64::new(0),
            forward_headers_duration_ms_max: AtomicU64::new(0),
            forward_last_request_ms: AtomicU64::new(0),
            forward_last_response_ms: AtomicU64::new(0),
            forward_last_error_ms: AtomicU64::new(0),
            forward_tunnels_active: AtomicU64::new(0),
            forward_tunnels_total: AtomicU64::new(0),
            forward_tunnels_failed: AtomicU64::new(0),
            in_flight: Mutex::new(BTreeMap::new()),
            categories: Mutex::new(BTreeMap::new()),
        }
    }
}

impl Metrics {
    pub(crate) fn import_handover(
        &self,
        counters: [u64; 3],
        last_activity_ms: u64,
        epoch_ready: bool,
    ) {
        self.frames.store(counters[0], Ordering::Relaxed);
        self.bytes.store(counters[1], Ordering::Relaxed);
        self.failures.store(counters[2], Ordering::Relaxed);
        if last_activity_ms > 0 {
            self.source_last_bytes_ms
                .store(last_activity_ms, Ordering::Relaxed);
        }
        if epoch_ready {
            self.source_epoch_started_ms
                .store(monotonic_ms().max(1), Ordering::Relaxed);
        }
    }

    pub(crate) fn record_source_ready(&self) {
        let now = monotonic_ms().max(1);
        self.source_epoch_started_ms.store(now, Ordering::Relaxed);
        self.source_last_bytes_ms.store(now, Ordering::Relaxed);
    }

    pub(crate) fn record_source_retired(&self) {
        self.source_epoch_started_ms.store(0, Ordering::Relaxed);
    }

    pub(crate) fn record_source_bytes(&self, count: u64) {
        self.bytes.fetch_add(count, Ordering::Relaxed);
        self.source_last_bytes_ms
            .store(monotonic_ms().max(1), Ordering::Relaxed);
    }

    pub(crate) fn record_source_frame(&self) {
        self.frames.fetch_add(1, Ordering::Relaxed);
        self.source_last_frame_ms
            .store(monotonic_ms().max(1), Ordering::Relaxed);
    }

    pub(crate) fn record_source_failure(&self, reason: &'static str) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        self.source_last_failure_ms
            .store(monotonic_ms().max(1), Ordering::Relaxed);
        *self.source_last_failure_reason.lock().unwrap() = Some(reason);
        *self
            .source_failures_by_reason
            .lock()
            .unwrap()
            .entry(reason)
            .or_insert(0) += 1;
    }

    pub(crate) fn record_client_bytes_written(&self, count: u64) {
        if count > 0 {
            self.client_bytes_written
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_client_frame_sent(&self) {
        self.client_frames_written.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_client_heartbeat_sent(&self) {
        self.client_heartbeats_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_client_disconnect(&self, reason: &'static str) {
        *self
            .client_disconnects
            .lock()
            .unwrap()
            .entry(reason)
            .or_insert(0) += 1;
    }

    pub(crate) fn start_forward(
        self: &Arc<Self>,
        method: &'static str,
        category: &'static str,
        pause: CancellationToken,
        shutdown: CancellationToken,
    ) -> ForwardGuard {
        let now = monotonic_ms();
        let stamp = now.max(1);
        let id = self.forward_next_id.fetch_add(1, Ordering::Relaxed);
        self.forward_requests.fetch_add(1, Ordering::Relaxed);
        self.forward_in_flight.fetch_add(1, Ordering::Relaxed);
        self.forward_last_request_ms.store(stamp, Ordering::Relaxed);
        self.in_flight.lock().unwrap().insert(
            id,
            InFlightEntry {
                started_ms: now,
                category,
                method,
            },
        );
        {
            let mut categories = self.categories.lock().unwrap();
            let entry = categories.entry(category).or_default();
            entry.requests += 1;
            entry.in_flight += 1;
            entry.last_activity_ms = stamp;
        }
        ForwardGuard {
            metrics: Arc::clone(self),
            id,
            started_ms: now,
            category,
            method,
            pause,
            shutdown,
            finished: false,
        }
    }

    pub(crate) fn start_tunnel(self: &Arc<Self>) -> TunnelGuard {
        self.forward_tunnels_total.fetch_add(1, Ordering::Relaxed);
        self.forward_tunnels_active.fetch_add(1, Ordering::Relaxed);
        TunnelGuard {
            metrics: Arc::clone(self),
        }
    }

    pub(crate) fn record_tunnel_failure(&self) {
        self.forward_tunnels_failed.fetch_add(1, Ordering::Relaxed);
    }

    fn oldest_in_flight_ms(&self, now: u64) -> u64 {
        self.in_flight
            .lock()
            .unwrap()
            .values()
            .map(|entry| now.saturating_sub(entry.started_ms))
            .max()
            .unwrap_or(0)
    }

    /// JSON summary for `/_bus/health` (preserves `ready: bool` at top level).
    pub(crate) fn health_json(&self, router_snapshot: &serde_json::Value) -> serde_json::Value {
        let now = monotonic_ms();
        let epoch = router_snapshot["epoch"].as_str();
        let ready = epoch.is_some();
        let epoch_started = self.source_epoch_started_ms.load(Ordering::Relaxed);
        let last_bytes = self.source_last_bytes_ms.load(Ordering::Relaxed);
        let last_frame = self.source_last_frame_ms.load(Ordering::Relaxed);
        let last_failure = self.source_last_failure_ms.load(Ordering::Relaxed);
        let last_failure_reason = *self.source_last_failure_reason.lock().unwrap();
        serde_json::json!({
            "ready": ready,
            "epoch": epoch,
            "uptime_ms": now.saturating_sub(self.started_at_ms),
            "source": {
                "epoch_age_ms": age_opt(now, epoch_started),
                "last_bytes_age_ms": age_opt(now, last_bytes),
                "last_frame_age_ms": age_opt(now, last_frame),
                "failures_total": self.failures.load(Ordering::Relaxed),
                "last_failure_reason": last_failure_reason,
                "last_failure_age_ms": age_opt(now, last_failure),
            },
            "forward": {
                "in_flight": self.forward_in_flight.load(Ordering::Relaxed),
                "oldest_in_flight_ms": self.oldest_in_flight_ms(now),
                "tunnels_active": self.forward_tunnels_active.load(Ordering::Relaxed),
            },
        })
    }

    /// Comprehensive bounded JSON snapshot for `/_bus/status`.
    pub(crate) fn status_json(&self, router_snapshot: &serde_json::Value) -> serde_json::Value {
        let now = monotonic_ms();
        let epoch = router_snapshot["epoch"].as_str();
        let ready = epoch.is_some();

        let failures_by_reason = self.source_failures_by_reason.lock().unwrap().clone();
        let last_failure_reason = *self.source_last_failure_reason.lock().unwrap();
        let client_disconnects = self.client_disconnects.lock().unwrap().clone();

        let (oldest_in_flight_ms, in_flight_by_category) = {
            let map = self.in_flight.lock().unwrap();
            let mut oldest = 0u64;
            let mut by_cat: BTreeMap<&'static str, (u64, u64, BTreeMap<&'static str, u64>)> =
                BTreeMap::new();
            for entry in map.values() {
                let age = now.saturating_sub(entry.started_ms);
                if age > oldest {
                    oldest = age;
                }
                let slot = by_cat
                    .entry(entry.category)
                    .or_insert_with(|| (0, 0, BTreeMap::new()));
                slot.0 += 1;
                if age > slot.1 {
                    slot.1 = age;
                }
                *slot.2.entry(entry.method).or_insert(0) += 1;
            }
            let summary: BTreeMap<&'static str, serde_json::Value> = by_cat
                .into_iter()
                .map(|(cat, (count, oldest_ms, methods))| {
                    (
                        cat,
                        serde_json::json!({
                            "count": count,
                            "oldest_ms": oldest_ms,
                            "methods": methods,
                        }),
                    )
                })
                .collect();
            (oldest, summary)
        };

        let by_category: BTreeMap<&'static str, serde_json::Value> = {
            let categories = self.categories.lock().unwrap();
            categories
                .iter()
                .map(|(&name, stats)| {
                    (
                        name,
                        serde_json::json!({
                            "requests": stats.requests,
                            "in_flight": stats.in_flight,
                            "status_2xx": stats.status_2xx,
                            "status_4xx": stats.status_4xx,
                            "status_5xx": stats.status_5xx,
                            "errors": stats.errors,
                            "cancelled": stats.cancelled,
                            "duration_ms_total": stats.duration_ms_total,
                            "duration_ms_max": stats.duration_ms_max,
                            "last_status": stats.last_status,
                            "last_activity_age_ms": age_opt(now, stats.last_activity_ms),
                        }),
                    )
                })
                .collect()
        };

        serde_json::json!({
            "ready": ready,
            "epoch": epoch,
            "uptime_ms": now.saturating_sub(self.started_at_ms),
            "source": {
                "frames_total": self.frames.load(Ordering::Relaxed),
                "bytes_total": self.bytes.load(Ordering::Relaxed),
                "failures_total": self.failures.load(Ordering::Relaxed),
                "epoch_age_ms": age_opt(now, self.source_epoch_started_ms.load(Ordering::Relaxed)),
                "last_bytes_age_ms": age_opt(now, self.source_last_bytes_ms.load(Ordering::Relaxed)),
                "last_frame_age_ms": age_opt(now, self.source_last_frame_ms.load(Ordering::Relaxed)),
                "last_failure_reason": last_failure_reason,
                "last_failure_age_ms": age_opt(now, self.source_last_failure_ms.load(Ordering::Relaxed)),
                "failures_by_reason": failures_by_reason,
            },
            "clients": {
                "frames_written_total": self.client_frames_written.load(Ordering::Relaxed),
                "bytes_written_total": self.client_bytes_written.load(Ordering::Relaxed),
                "heartbeats_total": self.client_heartbeats_sent.load(Ordering::Relaxed),
                "disconnects_by_reason": client_disconnects,
            },
            "router": {
                "queue_frame_target": router_snapshot["queue_frame_target"],
                "gauges": router_snapshot["gauges"],
                "counters": router_snapshot["counters"],
            },
            "forward": {
                "requests_total": self.forward_requests.load(Ordering::Relaxed),
                "in_flight": self.forward_in_flight.load(Ordering::Relaxed),
                "oldest_in_flight_ms": oldest_in_flight_ms,
                "in_flight_by_category": in_flight_by_category,
                "status_classes": {
                    "1xx": self.forward_status_1xx.load(Ordering::Relaxed),
                    "2xx": self.forward_status_2xx.load(Ordering::Relaxed),
                    "3xx": self.forward_status_3xx.load(Ordering::Relaxed),
                    "4xx": self.forward_status_4xx.load(Ordering::Relaxed),
                    "5xx": self.forward_status_5xx.load(Ordering::Relaxed),
                },
                "errors": {
                    "bad_gateway": self.forward_errors_bad_gateway.load(Ordering::Relaxed),
                    "gateway_timeout": self.forward_errors_gateway_timeout.load(Ordering::Relaxed),
                    "stopping": self.forward_errors_stopping.load(Ordering::Relaxed),
                    "handover_paused": self.forward_errors_handover_paused.load(Ordering::Relaxed),
                    "bad_request": self.forward_errors_bad_request.load(Ordering::Relaxed),
                    "method_not_allowed": self.forward_errors_method_not_allowed.load(Ordering::Relaxed),
                    "client_cancelled": self.forward_errors_client_cancelled.load(Ordering::Relaxed),
                },
                "headers_duration_ms_total": self.forward_headers_duration_ms_total.load(Ordering::Relaxed),
                "headers_duration_ms_max": self.forward_headers_duration_ms_max.load(Ordering::Relaxed),
                "last_request_age_ms": age_opt(now, self.forward_last_request_ms.load(Ordering::Relaxed)),
                "last_response_age_ms": age_opt(now, self.forward_last_response_ms.load(Ordering::Relaxed)),
                "last_error_age_ms": age_opt(now, self.forward_last_error_ms.load(Ordering::Relaxed)),
                "tunnels": {
                    "active": self.forward_tunnels_active.load(Ordering::Relaxed),
                    "total": self.forward_tunnels_total.load(Ordering::Relaxed),
                    "failed": self.forward_tunnels_failed.load(Ordering::Relaxed),
                },
                "by_category": by_category,
            },
        })
    }

    /// Append gateway-owned Prometheus 0.0.4 metrics (existing names preserved verbatim).
    pub(crate) fn append_prometheus(&self, ready: bool, output: &mut String) {
        use std::fmt::Write as _;
        let now = monotonic_ms();
        let _ = writeln!(output, "bus_proxy_ready {}", u8::from(ready));
        let _ = writeln!(
            output,
            "bus_proxy_uptime_ms {}",
            now.saturating_sub(self.started_at_ms)
        );
        let _ = writeln!(
            output,
            "bus_proxy_source_frames_total {}",
            self.frames.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_source_bytes_total {}",
            self.bytes.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_source_failures_total {}",
            self.failures.load(Ordering::Relaxed)
        );
        if let Some(age) = age_opt(now, self.source_epoch_started_ms.load(Ordering::Relaxed)) {
            let _ = writeln!(output, "bus_proxy_source_epoch_age_ms {age}");
        }
        if let Some(age) = age_opt(now, self.source_last_bytes_ms.load(Ordering::Relaxed)) {
            let _ = writeln!(output, "bus_proxy_source_last_bytes_age_ms {age}");
        }
        if let Some(age) = age_opt(now, self.source_last_frame_ms.load(Ordering::Relaxed)) {
            let _ = writeln!(output, "bus_proxy_source_last_frame_age_ms {age}");
        }
        if let Some(age) = age_opt(now, self.source_last_failure_ms.load(Ordering::Relaxed)) {
            let _ = writeln!(output, "bus_proxy_source_last_failure_age_ms {age}");
        }
        for (&reason, &count) in self.source_failures_by_reason.lock().unwrap().iter() {
            let _ = writeln!(
                output,
                "bus_proxy_source_failures_by_reason_total{{reason=\"{reason}\"}} {count}"
            );
        }

        let _ = writeln!(
            output,
            "bus_proxy_client_frames_written_total {}",
            self.client_frames_written.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_client_bytes_written_total {}",
            self.client_bytes_written.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_client_heartbeats_total {}",
            self.client_heartbeats_sent.load(Ordering::Relaxed)
        );
        for (&reason, &count) in self.client_disconnects.lock().unwrap().iter() {
            let _ = writeln!(
                output,
                "bus_proxy_client_disconnects_total{{reason=\"{reason}\"}} {count}"
            );
        }

        let _ = writeln!(
            output,
            "bus_proxy_forward_requests_total {}",
            self.forward_requests.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_in_flight {}",
            self.forward_in_flight.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_oldest_in_flight_ms {}",
            self.oldest_in_flight_ms(now)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_responses_total{{status_class=\"1xx\"}} {}",
            self.forward_status_1xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_responses_total{{status_class=\"2xx\"}} {}",
            self.forward_status_2xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_responses_total{{status_class=\"3xx\"}} {}",
            self.forward_status_3xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_responses_total{{status_class=\"4xx\"}} {}",
            self.forward_status_4xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_responses_total{{status_class=\"5xx\"}} {}",
            self.forward_status_5xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"bad_gateway\"}} {}",
            self.forward_errors_bad_gateway.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"gateway_timeout\"}} {}",
            self.forward_errors_gateway_timeout.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"stopping\"}} {}",
            self.forward_errors_stopping.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"handover_paused\"}} {}",
            self.forward_errors_handover_paused.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"bad_request\"}} {}",
            self.forward_errors_bad_request.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"method_not_allowed\"}} {}",
            self.forward_errors_method_not_allowed
                .load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_errors_total{{reason=\"client_cancelled\"}} {}",
            self.forward_errors_client_cancelled.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_headers_duration_ms_total {}",
            self.forward_headers_duration_ms_total
                .load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_headers_duration_ms_max {}",
            self.forward_headers_duration_ms_max.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_tunnels_active {}",
            self.forward_tunnels_active.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_tunnels_total {}",
            self.forward_tunnels_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            output,
            "bus_proxy_forward_tunnels_failed_total {}",
            self.forward_tunnels_failed.load(Ordering::Relaxed)
        );

        for (&category, stats) in self.categories.lock().unwrap().iter() {
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_requests_total{{category=\"{category}\"}} {}",
                stats.requests
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_in_flight{{category=\"{category}\"}} {}",
                stats.in_flight
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_responses_total{{category=\"{category}\",status_class=\"2xx\"}} {}",
                stats.status_2xx
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_responses_total{{category=\"{category}\",status_class=\"4xx\"}} {}",
                stats.status_4xx
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_responses_total{{category=\"{category}\",status_class=\"5xx\"}} {}",
                stats.status_5xx
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_errors_total{{category=\"{category}\"}} {}",
                stats.errors
            );
            let _ = writeln!(
                output,
                "bus_proxy_forward_category_cancelled_total{{category=\"{category}\"}} {}",
                stats.cancelled
            );
        }
    }
}

fn age_opt(now: u64, since: u64) -> Option<u64> {
    (since > 0).then(|| now.saturating_sub(since))
}

#[derive(Clone, Copy)]
pub(crate) enum ForwardErrorKind {
    BadGateway,
    GatewayTimeout,
    Stopping,
    BadRequest,
    MethodNotAllowed,
}

impl ForwardErrorKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::BadGateway => "bad_gateway",
            Self::GatewayTimeout => "gateway_timeout",
            Self::Stopping => "stopping",
            Self::BadRequest => "bad_request",
            Self::MethodNotAllowed => "method_not_allowed",
        }
    }
}

pub(crate) struct ForwardGuard {
    metrics: Arc<Metrics>,
    id: u64,
    started_ms: u64,
    category: &'static str,
    method: &'static str,
    pause: CancellationToken,
    shutdown: CancellationToken,
    finished: bool,
}

impl ForwardGuard {
    pub(crate) fn finish_response(mut self, status: StatusCode) {
        self.finished = true;
        let now = monotonic_ms();
        let stamp = now.max(1);
        let duration_ms = now.saturating_sub(self.started_ms);
        self.metrics.in_flight.lock().unwrap().remove(&self.id);
        self.metrics
            .forward_in_flight
            .fetch_sub(1, Ordering::Relaxed);
        self.metrics
            .forward_last_response_ms
            .store(stamp, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_total
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_max
            .fetch_max(duration_ms, Ordering::Relaxed);

        let code = status.as_u16();
        match code {
            100..=199 => self
                .metrics
                .forward_status_1xx
                .fetch_add(1, Ordering::Relaxed),
            200..=299 => self
                .metrics
                .forward_status_2xx
                .fetch_add(1, Ordering::Relaxed),
            300..=399 => self
                .metrics
                .forward_status_3xx
                .fetch_add(1, Ordering::Relaxed),
            400..=499 => self
                .metrics
                .forward_status_4xx
                .fetch_add(1, Ordering::Relaxed),
            500..=599 => {
                self.metrics
                    .forward_last_error_ms
                    .store(stamp, Ordering::Relaxed);
                self.metrics
                    .forward_status_5xx
                    .fetch_add(1, Ordering::Relaxed)
            }
            _ => 0,
        };

        {
            let mut categories = self.metrics.categories.lock().unwrap();
            let entry = categories.entry(self.category).or_default();
            entry.in_flight = entry.in_flight.saturating_sub(1);
            entry.duration_ms_total = entry.duration_ms_total.saturating_add(duration_ms);
            entry.duration_ms_max = entry.duration_ms_max.max(duration_ms);
            entry.last_status = Some(code);
            entry.last_activity_ms = stamp;
            match code {
                200..=299 => entry.status_2xx += 1,
                400..=499 => entry.status_4xx += 1,
                500..=599 => entry.status_5xx += 1,
                _ => {}
            }
        }

        let span = tracing::Span::current();
        span.record("status", code);
        span.record("duration_ms", duration_ms);
        span.record("outcome", "upstream_response");
        if code >= 500 {
            tracing::warn!(
                method = self.method,
                category = self.category,
                status = code,
                duration_ms,
                "upstream returned 5xx"
            );
        }
    }

    pub(crate) fn finish_error(mut self, kind: ForwardErrorKind, status: StatusCode) {
        self.finished = true;
        let now = monotonic_ms();
        let stamp = now.max(1);
        let duration_ms = now.saturating_sub(self.started_ms);
        self.metrics.in_flight.lock().unwrap().remove(&self.id);
        self.metrics
            .forward_in_flight
            .fetch_sub(1, Ordering::Relaxed);
        self.metrics
            .forward_last_error_ms
            .store(stamp, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_total
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_max
            .fetch_max(duration_ms, Ordering::Relaxed);

        match kind {
            ForwardErrorKind::BadGateway => self
                .metrics
                .forward_errors_bad_gateway
                .fetch_add(1, Ordering::Relaxed),
            ForwardErrorKind::GatewayTimeout => self
                .metrics
                .forward_errors_gateway_timeout
                .fetch_add(1, Ordering::Relaxed),
            ForwardErrorKind::Stopping => self
                .metrics
                .forward_errors_stopping
                .fetch_add(1, Ordering::Relaxed),
            ForwardErrorKind::BadRequest => self
                .metrics
                .forward_errors_bad_request
                .fetch_add(1, Ordering::Relaxed),
            ForwardErrorKind::MethodNotAllowed => self
                .metrics
                .forward_errors_method_not_allowed
                .fetch_add(1, Ordering::Relaxed),
        };

        let code = status.as_u16();
        {
            let mut categories = self.metrics.categories.lock().unwrap();
            let entry = categories.entry(self.category).or_default();
            entry.in_flight = entry.in_flight.saturating_sub(1);
            entry.errors += 1;
            entry.duration_ms_total = entry.duration_ms_total.saturating_add(duration_ms);
            entry.duration_ms_max = entry.duration_ms_max.max(duration_ms);
            entry.last_status = Some(code);
            entry.last_activity_ms = stamp;
        }

        let reason = kind.as_str();
        let span = tracing::Span::current();
        span.record("status", code);
        span.record("duration_ms", duration_ms);
        span.record("outcome", reason);
        if matches!(
            kind,
            ForwardErrorKind::BadGateway | ForwardErrorKind::GatewayTimeout
        ) {
            tracing::warn!(
                method = self.method,
                category = self.category,
                reason,
                status = code,
                duration_ms,
                "forwarded request failed"
            );
        }
    }
}

impl Drop for ForwardGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let now = monotonic_ms();
        let stamp = now.max(1);
        let duration_ms = now.saturating_sub(self.started_ms);
        self.metrics.in_flight.lock().unwrap().remove(&self.id);
        self.metrics
            .forward_in_flight
            .fetch_sub(1, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_total
            .fetch_add(duration_ms, Ordering::Relaxed);
        self.metrics
            .forward_headers_duration_ms_max
            .fetch_max(duration_ms, Ordering::Relaxed);

        let reason = if self.pause.is_cancelled() {
            self.metrics
                .forward_errors_handover_paused
                .fetch_add(1, Ordering::Relaxed);
            {
                let mut categories = self.metrics.categories.lock().unwrap();
                let entry = categories.entry(self.category).or_default();
                entry.in_flight = entry.in_flight.saturating_sub(1);
                entry.errors += 1;
                entry.duration_ms_total = entry.duration_ms_total.saturating_add(duration_ms);
                entry.duration_ms_max = entry.duration_ms_max.max(duration_ms);
                entry.last_activity_ms = stamp;
            }
            "handover_paused"
        } else if self.shutdown.is_cancelled() {
            self.metrics
                .forward_errors_stopping
                .fetch_add(1, Ordering::Relaxed);
            self.metrics
                .forward_last_error_ms
                .store(stamp, Ordering::Relaxed);
            {
                let mut categories = self.metrics.categories.lock().unwrap();
                let entry = categories.entry(self.category).or_default();
                entry.in_flight = entry.in_flight.saturating_sub(1);
                entry.errors += 1;
                entry.duration_ms_total = entry.duration_ms_total.saturating_add(duration_ms);
                entry.duration_ms_max = entry.duration_ms_max.max(duration_ms);
                entry.last_activity_ms = stamp;
            }
            "stopping"
        } else {
            self.metrics
                .forward_errors_client_cancelled
                .fetch_add(1, Ordering::Relaxed);
            self.metrics
                .forward_last_error_ms
                .store(stamp, Ordering::Relaxed);
            {
                let mut categories = self.metrics.categories.lock().unwrap();
                let entry = categories.entry(self.category).or_default();
                entry.in_flight = entry.in_flight.saturating_sub(1);
                entry.cancelled += 1;
                entry.duration_ms_total = entry.duration_ms_total.saturating_add(duration_ms);
                entry.duration_ms_max = entry.duration_ms_max.max(duration_ms);
                entry.last_activity_ms = stamp;
            }
            "client_cancelled"
        };

        let span = tracing::Span::current();
        span.record("duration_ms", duration_ms);
        span.record("outcome", reason);
        if reason == "client_cancelled" {
            tracing::warn!(
                method = self.method,
                category = self.category,
                duration_ms,
                "forwarded request cancelled before upstream response headers"
            );
        } else {
            tracing::debug!(
                method = self.method,
                category = self.category,
                reason,
                duration_ms,
                "forwarded request interrupted before upstream response headers"
            );
        }
    }
}

pub(crate) struct TunnelGuard {
    metrics: Arc<Metrics>,
}

impl Drop for TunnelGuard {
    fn drop(&mut self) {
        self.metrics
            .forward_tunnels_active
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Records the disconnect reason for opaque Hyper SSE streams even when the
/// downstream peer closes the connection and Hyper drops the response body.
pub(crate) struct ClientDisconnectGuard {
    metrics: Arc<Metrics>,
    pause: CancellationToken,
    shutdown: CancellationToken,
    recorded: bool,
}

impl ClientDisconnectGuard {
    pub(crate) fn new(
        metrics: Arc<Metrics>,
        pause: CancellationToken,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            metrics,
            pause,
            shutdown,
            recorded: false,
        }
    }

    pub(crate) fn finish(&mut self, reason: &'static str) {
        if !self.recorded {
            self.recorded = true;
            self.metrics.record_client_disconnect(reason);
        }
    }
}

impl Drop for ClientDisconnectGuard {
    fn drop(&mut self) {
        if !self.recorded {
            let reason = if self.pause.is_cancelled() {
                "handover_paused"
            } else if self.shutdown.is_cancelled() {
                "shutdown"
            } else {
                "client_closed"
            };
            self.metrics.record_client_disconnect(reason);
        }
    }
}

pub(crate) fn method_category(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::PUT => "PUT",
        Method::POST => "POST",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "OTHER",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forward_category_is_bounded_and_never_echoes_arbitrary_paths() {
        assert_eq!(forward_category("/api/rpc"), "rpc");
        assert_eq!(forward_category("/api/rpc/selfuse-tabs/release"), "rpc");
        assert_eq!(forward_category("/api/session/ses_abc/prompt"), "session");
        assert_eq!(
            forward_category("/api/experimental/session/ses_abc/terminal"),
            "session"
        );
        assert_eq!(forward_category("/api/provider"), "provider");
        assert_eq!(forward_category("/api/model"), "model");
        assert_eq!(forward_category("/api/mcp"), "mcp");
        assert_eq!(forward_category("/api/config"), "config");
        assert_eq!(forward_category("/api/credential"), "credential");
        assert_eq!(forward_category("/api/agent"), "agent");
        assert_eq!(forward_category("/api/info"), "info");
        assert_eq!(forward_category("/api/location"), "info");
        assert_eq!(forward_category("/api/something-secret"), "api_other");
        assert_eq!(forward_category("/private-operation-name"), "other");
        // Prefix boundary: /api/providers should not match /api/provider
        assert_eq!(forward_category("/api/providers"), "api_other");
        assert_eq!(forward_category("/api/rpcs"), "api_other");
    }

    #[test]
    fn forward_guard_drop_distinguishes_client_cancel_from_handover_pause_and_shutdown() {
        let metrics = Arc::new(Metrics::default());

        {
            let _guard = metrics.start_forward(
                "POST",
                "session",
                CancellationToken::new(),
                CancellationToken::new(),
            );
            assert_eq!(metrics.forward_in_flight.load(Ordering::Relaxed), 1);
        }
        {
            let pause = CancellationToken::new();
            let _guard =
                metrics.start_forward("GET", "rpc", pause.clone(), CancellationToken::new());
            pause.cancel();
        }
        {
            let shutdown = CancellationToken::new();
            let _guard =
                metrics.start_forward("GET", "info", CancellationToken::new(), shutdown.clone());
            shutdown.cancel();
        }

        assert_eq!(metrics.forward_in_flight.load(Ordering::Relaxed), 0);
        assert_eq!(
            metrics
                .forward_errors_client_cancelled
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            metrics
                .forward_errors_handover_paused
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(metrics.forward_errors_stopping.load(Ordering::Relaxed), 1);

        let categories = metrics.categories.lock().unwrap();
        assert_eq!(categories["session"].cancelled, 1);
        assert_eq!(categories["session"].errors, 0);
        assert_eq!(categories["rpc"].cancelled, 0);
        assert_eq!(categories["rpc"].errors, 1);
        assert_eq!(categories["info"].cancelled, 0);
        assert_eq!(categories["info"].errors, 1);
    }

    #[test]
    fn tunnel_guard_tracks_active_total_and_failures() {
        let metrics = Arc::new(Metrics::default());
        let guard = metrics.start_tunnel();
        assert_eq!(metrics.forward_tunnels_active.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.forward_tunnels_total.load(Ordering::Relaxed), 1);
        metrics.record_tunnel_failure();
        drop(guard);
        assert_eq!(metrics.forward_tunnels_active.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.forward_tunnels_total.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.forward_tunnels_failed.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn prometheus_preserves_existing_names_and_tracks_freshness_and_clients() {
        let metrics = Metrics::default();
        metrics.record_source_ready();
        metrics.record_source_bytes(128);
        metrics.record_source_frame();
        metrics.record_client_frame_sent();
        metrics.record_client_bytes_written(42);
        metrics.record_client_heartbeat_sent();
        metrics.record_client_disconnect("client_closed");
        metrics.record_source_retired();
        metrics.record_source_failure("eof");

        let mut text = String::new();
        metrics.append_prometheus(false, &mut text);
        assert!(text.contains("bus_proxy_ready 0\n"));
        assert!(text.contains("bus_proxy_uptime_ms "));
        assert!(text.contains("bus_proxy_source_frames_total 1\n"));
        assert!(text.contains("bus_proxy_source_bytes_total 128\n"));
        assert!(text.contains("bus_proxy_source_failures_total 1\n"));
        assert!(!text.contains("bus_proxy_source_epoch_age_ms "));
        assert!(text.contains("bus_proxy_source_last_bytes_age_ms "));
        assert!(text.contains("bus_proxy_source_last_frame_age_ms "));
        assert!(text.contains("bus_proxy_source_last_failure_age_ms "));
        assert!(text.contains("bus_proxy_source_failures_by_reason_total{reason=\"eof\"} 1\n"));
        assert!(text.contains("bus_proxy_client_frames_written_total 1\n"));
        assert!(text.contains("bus_proxy_client_bytes_written_total 42\n"));
        assert!(text.contains("bus_proxy_client_heartbeats_total 1\n"));
        assert!(text.contains("bus_proxy_client_disconnects_total{reason=\"client_closed\"} 1\n"));
    }

    #[test]
    fn import_handover_seeds_counters_and_source_freshness() {
        let metrics = Metrics::default();
        let activity = monotonic_ms().max(1);
        metrics.import_handover([7, 1024, 2], activity, true);

        let mut text = String::new();
        metrics.append_prometheus(true, &mut text);
        assert!(text.contains("bus_proxy_ready 1\n"));
        assert!(text.contains("bus_proxy_source_frames_total 7\n"));
        assert!(text.contains("bus_proxy_source_bytes_total 1024\n"));
        assert!(text.contains("bus_proxy_source_failures_total 2\n"));
        assert!(text.contains("bus_proxy_source_epoch_age_ms "));
        assert!(text.contains("bus_proxy_source_last_bytes_age_ms "));
    }

    #[test]
    fn client_disconnect_guard_distinguishes_peer_close_pause_and_shutdown() {
        let metrics = Arc::new(Metrics::default());

        {
            let _guard = ClientDisconnectGuard::new(
                Arc::clone(&metrics),
                CancellationToken::new(),
                CancellationToken::new(),
            );
        }
        {
            let pause = CancellationToken::new();
            pause.cancel();
            let _guard =
                ClientDisconnectGuard::new(Arc::clone(&metrics), pause, CancellationToken::new());
        }
        {
            let shutdown = CancellationToken::new();
            shutdown.cancel();
            let _guard = ClientDisconnectGuard::new(
                Arc::clone(&metrics),
                CancellationToken::new(),
                shutdown,
            );
        }
        {
            let mut guard = ClientDisconnectGuard::new(
                Arc::clone(&metrics),
                CancellationToken::new(),
                CancellationToken::new(),
            );
            guard.finish("retired");
        }

        let disconnects = metrics.client_disconnects.lock().unwrap();
        assert_eq!(disconnects.get("client_closed"), Some(&1));
        assert_eq!(disconnects.get("handover_paused"), Some(&1));
        assert_eq!(disconnects.get("shutdown"), Some(&1));
        assert_eq!(disconnects.get("retired"), Some(&1));
    }
}
