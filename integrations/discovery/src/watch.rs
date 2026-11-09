//! Native record invalidation watching. inotify (through `notify`) observes
//! the record's parent directory non-recursively; events are filtered to the
//! record's own path and coalesced, so atomic temp+rename publication and
//! missing-file recreation are seen without reading or writing record
//! contents.
use std::{
    path::{Path, PathBuf},
    sync::mpsc::{Receiver, RecvTimeoutError},
    time::{Duration, Instant},
};

use notify::{RecursiveMode, Watcher};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Matches the coalescing window of the retired Effect watcher bridge.
const COALESCE: Duration = Duration::from_millis(75);
/// Bounded wait in the forwarder thread, so shutdown and reconciliation-task
/// departure are noticed without blocking Tokio's runtime.
const STOP_POLL: Duration = Duration::from_millis(250);

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Ready,
    Change,
    Failed,
}

/// Supervise native watching for the lifetime of `shutdown`. A watcher that
/// cannot start or is lost (record parent removed or renamed, inotify queue
/// overflow) is reported once per supervision with a fixed warning and retried
/// with capped backoff; reconciliation meanwhile runs on one-second polling.
pub async fn supervise(file: PathBuf, events: mpsc::Sender<Event>, shutdown: CancellationToken) {
    let mut attempt = 0u32;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let forwarder = tokio::task::spawn_blocking({
            let file = file.clone();
            let events = events.clone();
            let shutdown = shutdown.clone();
            move || forward(file, events, shutdown)
        });
        let lost = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            result = forwarder => matches!(result, Ok(Forwarded::Lost) | Err(_)),
        };
        if !lost || shutdown.is_cancelled() {
            return;
        }
        let _ = events.try_send(Event::Failed);
        if attempt == 0 {
            tracing::warn!("native discovery watcher unavailable; polling and retrying");
        }
        let delay = Duration::from_secs((1u64 << attempt.min(4)).min(15));
        attempt = attempt.saturating_add(1);
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(delay) => {},
        }
    }
}

enum Forwarded {
    /// Shutdown or reconciliation-task departure; supervision ends quietly.
    Stopped,
    /// The watch never started or was lost; the caller decides whether to retry.
    Lost,
}

/// Blocking forwarder thread: owns the inotify watcher and drops it on exit.
/// The notify event handler is a plain std mpsc sender, so no notify-internal
/// callback outlives this thread's channel. `Forwarded::Lost` is returned for
/// a start failure, an inotify error, removal/rename of the watched directory
/// itself, or a rescan notice after queue overflow.
fn forward(file: PathBuf, events: mpsc::Sender<Event>, shutdown: CancellationToken) -> Forwarded {
    let Some(directory) = file.parent().map(Path::to_path_buf) else {
        return Forwarded::Lost;
    };
    let (sender, receiver) = std::sync::mpsc::channel();
    let watcher = notify::recommended_watcher(sender).and_then(|mut watcher| watcher.watch(&directory, RecursiveMode::NonRecursive).map(|()| watcher));
    // Held for the forwarder's lifetime; dropping it closes the inotify watch.
    let Ok(_watcher) = watcher else {
        return Forwarded::Lost;
    };
    if events.try_send(Event::Ready).is_err() {
        return Forwarded::Stopped;
    }
    loop {
        // Shutdown cancels the token and reconciliation departure closes the
        // receiver; bounded waits keep this thread from outliving either
        // without blocking Tokio's runtime.
        if shutdown.is_cancelled() || events.is_closed() {
            return Forwarded::Stopped;
        }
        let event = match receiver.recv_timeout(STOP_POLL) {
            Ok(event) => event,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return Forwarded::Lost,
        };
        let Ok(event) = event else {
            return Forwarded::Lost;
        };
        // Only inotify self-events report the watched directory's own path;
        // the watch cannot deliver record events from there again.
        if event.paths.contains(&directory) {
            return Forwarded::Lost;
        }
        if event.need_rescan() {
            return Forwarded::Lost; // Queue overflow dropped events; re-establish.
        }
        if event.paths.contains(&file) {
            let lost = coalesce(&receiver, &directory);
            if events.try_send(Event::Change).is_err() {
                return Forwarded::Stopped;
            }
            if lost {
                return Forwarded::Lost; // Retry re-creates the watch.
            }
        }
    }
}

/// Collapse one burst into a single window: events arriving within 75ms of the
/// first matching event are absorbed, mirroring the retired bridge's timer.
/// Returns whether the watch was lost inside the window — a directory-self or
/// rescan event arriving mid-burst must not be swallowed by coalescing.
/// Draining also keeps the inotify event queue from accumulating during
/// sustained churn.
fn coalesce(receiver: &Receiver<notify::Result<notify::Event>>, directory: &PathBuf) -> bool {
    let mut lost = false;
    let deadline = Instant::now() + COALESCE;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match receiver.recv_timeout(remaining) {
            Ok(Ok(event)) => {
                if event.paths.contains(directory) || event.need_rescan() {
                    lost = true;
                }
            }
            Ok(Err(_)) => lost = true,
            Err(RecvTimeoutError::Timeout) => break,
            Err(RecvTimeoutError::Disconnected) => {
                lost = true;
                break;
            }
        }
    }
    lost
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directory() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("bus-proxy-watch-")
            .tempdir_in("/home/rektide/tmp-opencode")
            .expect("tempdir")
    }

    fn supervised(file: &Path) -> (tokio::task::JoinHandle<()>, mpsc::Receiver<Event>, CancellationToken) {
        let (events, changes) = mpsc::channel(8);
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(supervise(file.to_path_buf(), events, shutdown.clone()));
        (task, changes, shutdown)
    }

    async fn expect(changes: &mut mpsc::Receiver<Event>, event: Event) {
        assert_eq!(changes.recv().await, Some(event));
    }

    async fn expect_silence(changes: &mut mpsc::Receiver<Event>, window: Duration) {
        assert!(tokio::time::timeout(window, changes.recv()).await.is_err(), "unexpected watcher event");
    }

    #[tokio::test]
    async fn bursts_coalesce_into_single_changes() {
        let directory = directory();
        let file = directory.path().join("service-local.json");
        std::fs::write(&file, b"{}").unwrap();
        let (task, mut changes, shutdown) = supervised(&file);
        expect(&mut changes, Event::Ready).await;
        for index in 0..8u32 {
            std::fs::write(&file, format!("{{\"burst\":{index}}}")).unwrap();
        }
        expect(&mut changes, Event::Change).await;
        // The whole burst collapses into that one event; nothing follows.
        expect_silence(&mut changes, COALESCE * 4).await;
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn temp_rename_publication_and_recreation_are_seen() {
        let directory = directory();
        let file = directory.path().join("service-local.json");
        std::fs::write(&file, b"{}").unwrap();
        let (task, mut changes, shutdown) = supervised(&file);
        expect(&mut changes, Event::Ready).await;
        for epoch in 0..3u32 {
            let temporary = directory.path().join(format!("publisher-{epoch}.tmp"));
            std::fs::write(&temporary, format!("{{\"epoch\":{epoch}}}")).unwrap();
            std::fs::rename(&temporary, &file).unwrap();
            expect(&mut changes, Event::Change).await;
        }
        std::fs::remove_file(&file).unwrap();
        expect(&mut changes, Event::Change).await;
        std::fs::write(&file, b"{\"recreated\":true}").unwrap();
        expect(&mut changes, Event::Change).await;
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn unrelated_directory_activity_is_ignored() {
        let directory = directory();
        let file = directory.path().join("service-local.json");
        std::fs::write(&file, b"{}").unwrap();
        let (task, mut changes, shutdown) = supervised(&file);
        expect(&mut changes, Event::Ready).await;
        for index in 0..20u32 {
            let noise = directory.path().join(format!("noise-{index}.tmp"));
            std::fs::write(&noise, b"{}").unwrap();
            std::fs::remove_file(&noise).unwrap();
        }
        expect_silence(&mut changes, COALESCE * 6).await;
        std::fs::write(&file, b"{\"touched\":true}").unwrap();
        expect(&mut changes, Event::Change).await;
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn parent_recreation_re_establishes_the_watch_after_failure() {
        let directory = directory();
        let file = directory.path().join("service-local.json");
        std::fs::write(&file, b"{}").unwrap();
        let (task, mut changes, shutdown) = supervised(&file);
        expect(&mut changes, Event::Ready).await;
        std::fs::remove_file(&file).unwrap();
        expect(&mut changes, Event::Change).await;
        // Deleting the watched directory immediately after the record leaves
        // the self-loss event to land inside or after the change window; both
        // orderings must report the failure deterministically.
        std::fs::remove_dir(directory.path()).unwrap();
        expect(&mut changes, Event::Failed).await;
        expect_silence(&mut changes, Duration::from_millis(500)).await;
        // Still inside the one-second retry backoff: recreate and wait for the
        // next attempt to succeed before touching the record again.
        std::fs::create_dir(directory.path()).unwrap();
        std::fs::write(&file, b"{}").unwrap();
        expect(&mut changes, Event::Ready).await;
        std::fs::write(&file, b"{\"again\":true}").unwrap();
        expect(&mut changes, Event::Change).await;
        shutdown.cancel();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn missing_parent_fails_start_and_backs_off() {
        let directory = directory();
        let file = directory.path().join("absent/service-local.json");
        let (task, mut changes, shutdown) = supervised(&file);
        expect(&mut changes, Event::Failed).await;
        expect_silence(&mut changes, Duration::from_millis(600)).await;
        shutdown.cancel();
        task.await.unwrap();
    }
}
