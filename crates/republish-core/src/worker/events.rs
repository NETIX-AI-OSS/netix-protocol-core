//! Worker event types and channel wrapper.

use crossbeam_channel::{unbounded, Receiver, Sender};

use crate::import::MergeImportResult;
use crate::log::LogLevel;
use crate::model::{
    DiscoverOutcome, DiscoveredPoint, PointFailure, PointIdentity, PointSample, PublishStats,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepublisherLifecycle {
    Starting,
    Running,
    Stopping,
    Stopped,
    Failed(String),
}

/// Messages emitted by worker threads, drained by the UI.
#[derive(Debug)]
pub enum WorkerEvent {
    Log(LogLevel, String),
    Devices(DiscoverOutcome),
    Points(Vec<DiscoveredPoint>),
    ScanProgress {
        device_key: String,
        current: usize,
        total: usize,
    },
    BulkTagImport(MergeImportResult),
    Samples(Vec<PointSample>),
    Failures(Vec<PointFailure>),
    PublishStatus(PublishStats),
    PointPublish {
        identity: PointIdentity,
        error: Option<String>,
    },
    Lifecycle(RepublisherLifecycle),
    Finished(String),
}

/// Sending half of the worker-event channel, as consumed by the spawn_* APIs.
pub type WorkerSender = Sender<WorkerEvent>;
/// Receiving half of the worker-event channel, drained by a UI/daemon.
pub type WorkerReceiver = Receiver<WorkerEvent>;

/// A bidirectional channel pair the UI holds.
pub struct WorkerChannel {
    pub sender: WorkerSender,
    pub receiver: WorkerReceiver,
}

impl Default for WorkerChannel {
    fn default() -> Self {
        let (sender, receiver) = unbounded();
        Self { sender, receiver }
    }
}

impl WorkerChannel {
    pub fn new() -> Self {
        Self::default()
    }
}

pub(crate) fn log(sender: &Sender<WorkerEvent>, level: LogLevel, message: impl Into<String>) {
    let _ = sender.send(WorkerEvent::Log(level, message.into()));
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn worker_channel_round_trips_events_and_log_helper() {
        let channel = WorkerChannel::new();
        assert!(channel.receiver.try_recv().is_err());

        channel
            .sender
            .send(WorkerEvent::Finished("done".into()))
            .unwrap();
        assert!(matches!(
            channel.receiver.try_recv().unwrap(),
            WorkerEvent::Finished(ref msg) if msg == "done"
        ));

        log(&channel.sender, LogLevel::Warning, "careful");
        assert!(matches!(
            channel.receiver.try_recv().unwrap(),
            WorkerEvent::Log(LogLevel::Warning, ref msg) if msg == "careful"
        ));
    }
}
