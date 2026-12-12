use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Warning,
    Error,
}

impl fmt::Display for LogLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Info => formatter.write_str("INFO"),
            Self::Warning => formatter.write_str("WARN"),
            Self::Error => formatter.write_str("ERROR"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub sequence: u64,
    pub elapsed: Duration,
    pub level: LogLevel,
    pub message: String,
}

pub struct LogBuffer {
    entries: VecDeque<LogEntry>,
    next_sequence: u64,
    started_at: Instant,
    capacity: usize,
}

impl LogBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(capacity.min(1024)),
            next_sequence: 1,
            started_at: Instant::now(),
            capacity,
        }
    }

    pub fn push(&mut self, level: LogLevel, message: impl Into<String>) {
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(LogEntry {
            sequence: self.next_sequence,
            elapsed: self.started_at.elapsed(),
            level,
            message: message.into(),
        });
        self.next_sequence += 1;
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn entries(&self) -> &VecDeque<LogEntry> {
        &self.entries
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;

    #[test]
    fn log_level_display_labels() {
        assert_eq!(LogLevel::Info.to_string(), "INFO");
        assert_eq!(LogLevel::Warning.to_string(), "WARN");
        assert_eq!(LogLevel::Error.to_string(), "ERROR");
    }

    #[test]
    fn ring_buffer_push_evict_and_clear_preserves_monotonic_sequence() {
        let mut buf = LogBuffer::new(3);
        assert!(buf.entries().is_empty());

        buf.push(LogLevel::Info, "a");
        buf.push(LogLevel::Warning, "b");
        buf.push(LogLevel::Error, "c");
        buf.push(LogLevel::Info, "d"); // evicts "a"

        let entries: Vec<_> = buf.entries().iter().collect();
        assert_eq!(entries.len(), 3);
        assert_eq!(
            entries
                .iter()
                .map(|e| (e.sequence, e.level, e.message.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (2, LogLevel::Warning, "b"),
                (3, LogLevel::Error, "c"),
                (4, LogLevel::Info, "d"),
            ]
        );
        assert!(entries[1].elapsed >= entries[0].elapsed);
        assert!(entries[2].elapsed >= entries[1].elapsed);

        // Clear drops entries without resetting the monotonic sequence counter.
        buf.clear();
        assert!(buf.entries().is_empty());
        buf.push(LogLevel::Info, "e");
        assert_eq!(buf.entries().front().unwrap().sequence, 5);

        let mut single = LogBuffer::new(1);
        single.push(LogLevel::Info, "first");
        single.push(LogLevel::Info, "second");
        assert_eq!(single.entries().len(), 1);
        assert_eq!(single.entries().front().unwrap().message, "second");
    }
}
