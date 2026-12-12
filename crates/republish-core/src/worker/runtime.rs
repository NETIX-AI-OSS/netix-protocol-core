//! Panic-safe async runtime wrapper for worker threads.

use crossbeam_channel::Sender;

use crate::log::LogLevel;

use super::events::{log, WorkerEvent};

/// Runs the worker future to completion, returning false if the runtime could not start or the future panicked.
pub fn run_async<F>(sender: Sender<WorkerEvent>, future: F) -> bool
where
    F: std::future::Future<Output = ()>,
{
    // build_worker_runtime coverage(off); is_some_and folds its None arm.
    build_worker_runtime(&sender).is_some_and(|runtime| {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(future))) {
            Ok(()) => true,
            Err(panic) => {
                log(
                    &sender,
                    LogLevel::Error,
                    format!("Worker thread crashed: {}", panic_message(panic.as_ref())),
                );
                let _ = sender.send(WorkerEvent::Finished(
                    "Worker stopped unexpectedly".to_string(),
                ));
                false
            }
        }
    })
}

/// Build the multi-threaded worker runtime, logging and returning None on failure.
// coverage(off): Builder::build() errors only on unforceable OS fault.
#[cfg_attr(coverage_nightly, coverage(off))]
fn build_worker_runtime(sender: &Sender<WorkerEvent>) -> Option<tokio::runtime::Runtime> {
    match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => Some(runtime),
        Err(error) => {
            log(
                sender,
                LogLevel::Error,
                format!("Failed to start async runtime: {error:#}"),
            );
            None
        }
    }
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crossbeam_channel::unbounded;

    #[test]
    fn run_async_returns_true_on_success_and_reports_panic_payloads() {
        let (sender, receiver) = unbounded();
        assert!(run_async(sender.clone(), async {}));
        assert!(receiver.try_recv().is_err());

        fn panic_str() {
            panic!("boom");
        }
        fn panic_string() {
            std::panic::panic_any(String::from("string boom"));
        }
        fn panic_unknown() {
            std::panic::panic_any(42_u64);
        }

        let cases: [(fn(), &str); 3] = [
            (panic_str, "boom"),
            (panic_string, "string boom"),
            (panic_unknown, "unknown panic"),
        ];

        for (trigger, expected) in cases {
            let completed = run_async(sender.clone(), async move { trigger() });
            assert!(!completed);
            let log_event = receiver.try_recv().unwrap();
            assert!(
                matches!(&log_event, WorkerEvent::Log(LogLevel::Error, msg) if msg.contains(expected)),
                "expected {expected:?}, got {log_event:?}"
            );
            let finished = receiver.try_recv().unwrap();
            assert!(
                matches!(&finished, WorkerEvent::Finished(msg) if msg.contains("unexpectedly")),
                "got {finished:?}"
            );
        }
    }
}
