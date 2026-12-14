//! Bounded, redacted gateway telemetry for source freshness, failure reasons,
//! and downstream SSE client delivery.
//!
//! Only fixed static categories, numeric counters/gauges, and monotonic ages
//! leave this boundary: raw paths, query strings, IDs, headers, credentials,
//! and payload values are never recorded.

use crate::handover::monotonic_ms;
use http::Method;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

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
    source_failures_by_reason: Mutex<BTreeMap<&'static str, u64>>,

    // Downstream SSE client delivery telemetry
    client_frames_written: AtomicU64,
    client_bytes_written: AtomicU64,
    client_heartbeats_sent: AtomicU64,
    client_disconnects: Mutex<BTreeMap<&'static str, u64>>,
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
            source_failures_by_reason: Mutex::new(BTreeMap::new()),
            client_frames_written: AtomicU64::new(0),
            client_bytes_written: AtomicU64::new(0),
            client_heartbeats_sent: AtomicU64::new(0),
            client_disconnects: Mutex::new(BTreeMap::new()),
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
    }
}

fn age_opt(now: u64, since: u64) -> Option<u64> {
    (since > 0).then(|| now.saturating_sub(since))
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
