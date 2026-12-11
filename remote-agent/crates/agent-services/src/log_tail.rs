//! Bounded tailing of operator-configured service log files.
//!
//! The agent never accepts a path from a request, a tool, or the control
//! plane. Sources come from one operator-owned JSON file, each entry is
//! validated against an explicit root allowlist, and every read is bounded in
//! bytes and lines. Tail content is treated as untrusted text: control
//! characters are neutralised and common secret shapes are redacted before the
//! line leaves the process.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use agent_redaction::Redactor;
use serde::{Deserialize, Serialize};

use crate::{
    MAX_TEXT_CHARS, SERVICES_SCHEMA_VERSION, ServiceError, read_bounded, sanitize, valid_service_id,
};

/// Maximum number of configured sources.
pub const MAX_LOG_SOURCES: usize = 16;
/// Maximum size of the operator-owned source file.
pub const MAX_LOG_SOURCE_BYTES: usize = 128 * 1024;
/// Maximum complete lines emitted by one monitor tick.
pub const MAX_LOG_LINES_PER_TICK: usize = 32;
/// Maximum line bytes emitted by one monitor tick, across all sources.
pub const MAX_LOG_BYTES_PER_TICK: usize = 16 * 1024;
/// Maximum bytes read from one source in one tick.
pub const MAX_LOG_READ_BYTES: u64 = 64 * 1024;
/// Maximum characters retained from one line after redaction.
pub const MAX_LOG_LINE_CHARS: usize = 400;
/// Maximum number of allowed roots in one source file.
pub const MAX_LOG_ROOTS: usize = 8;
const DEFAULT_LOG_ROOT: &str = "/var/log";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LogSourceEntry {
    service_id: String,
    path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LogSourceFile {
    schema_version: u32,
    #[serde(default)]
    allowed_roots: Vec<String>,
    #[serde(default)]
    sources: Vec<LogSourceEntry>,
}

/// One validated source. The path is an operator configuration value, not a
/// request argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogSource {
    pub service_id: String,
    pub path: PathBuf,
}

/// One bounded line emitted by the tailer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceLogLine {
    pub service_id: String,
    pub source: String,
    pub observed_at_unix_ms: u64,
    pub line: String,
}

/// Load and validate an operator-owned log-source file. A configured path that
/// is missing or invalid is an error so a typo cannot silently disable evidence
/// collection.
pub fn load_log_sources(path: &Path) -> Result<Vec<LogSource>, ServiceError> {
    if !path.exists() {
        return Err(ServiceError::Unavailable);
    }
    let text = read_bounded(path, MAX_LOG_SOURCE_BYTES)?;
    let config: LogSourceFile = serde_json::from_str(&text).map_err(|_| ServiceError::Invalid)?;
    if config.schema_version != SERVICES_SCHEMA_VERSION
        || config.sources.len() > MAX_LOG_SOURCES
        || config.allowed_roots.len() > MAX_LOG_ROOTS
    {
        return Err(ServiceError::Invalid);
    }
    let roots = if config.allowed_roots.is_empty() {
        vec![PathBuf::from(DEFAULT_LOG_ROOT)]
    } else {
        config
            .allowed_roots
            .iter()
            .map(|root| normalize_absolute(Path::new(root)))
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut seen = BTreeSet::new();
    let mut sources = Vec::new();
    for entry in &config.sources {
        if !valid_service_id(&entry.service_id) {
            return Err(ServiceError::InvalidField("service_id"));
        }
        let path = normalize_absolute(Path::new(&entry.path))?;
        if !roots.iter().any(|root| path.starts_with(root)) {
            return Err(ServiceError::InvalidField("log_path"));
        }
        if path.file_name().is_none() || !seen.insert(path.clone()) {
            return Err(ServiceError::InvalidField("log_path"));
        }
        sources.push(LogSource {
            service_id: entry.service_id.clone(),
            path,
        });
    }
    Ok(sources)
}

fn normalize_absolute(path: &Path) -> Result<PathBuf, ServiceError> {
    if !path.is_absolute() {
        return Err(ServiceError::InvalidField("log_path"));
    }
    let mut normalized = PathBuf::from("/");
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(value) => {
                if value.is_empty() || value == ".." {
                    return Err(ServiceError::InvalidField("log_path"));
                }
                normalized.push(value);
            }
            Component::ParentDir | Component::Prefix(_) => {
                return Err(ServiceError::InvalidField("log_path"));
            }
        }
    }
    Ok(normalized)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cursor {
    device: u64,
    inode: u64,
    offset: u64,
}

/// Stateful, incremental tailer. One instance is owned by the bounded monitor
/// loop; it never spawns a thread and never blocks on a pipe.
#[derive(Debug)]
pub struct ServiceLogTailer {
    sources: Vec<LogSource>,
    cursors: BTreeMap<PathBuf, Cursor>,
    redactor: Redactor,
}

impl ServiceLogTailer {
    pub fn new(sources: Vec<LogSource>) -> Result<Self, ServiceError> {
        if sources.len() > MAX_LOG_SOURCES {
            return Err(ServiceError::InvalidField("log_sources"));
        }
        Ok(Self {
            sources,
            cursors: BTreeMap::new(),
            redactor: Redactor::new(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Read the next bounded batch. Unread bytes stay for the next call. A
    /// missing, replaced, or non-regular source is skipped, never fatal.
    pub fn tail(&mut self, observed_at_unix_ms: u64) -> Vec<ServiceLogLine> {
        let mut output = Vec::new();
        let mut remaining_bytes = MAX_LOG_BYTES_PER_TICK;
        let mut remaining_lines = MAX_LOG_LINES_PER_TICK;
        // Clone the small, bounded source list so cursor updates can borrow
        // the tailer mutably.
        let sources = self.sources.clone();
        for source in &sources {
            if remaining_bytes == 0 || remaining_lines == 0 {
                break;
            }
            let Some(mut file) = open_source(&source.path) else {
                continue;
            };
            let Ok(metadata) = file.metadata() else {
                continue;
            };
            let device = metadata.dev();
            let inode = metadata.ino();
            let length = metadata.len();
            let previous = self.cursors.get(&source.path).copied();
            let initial =
                previous.is_none_or(|cursor| cursor.device != device || cursor.inode != inode);
            let mut start = previous
                .filter(|_| !initial)
                .map(|cursor| cursor.offset)
                .unwrap_or_else(|| length.saturating_sub(MAX_LOG_READ_BYTES));
            if start > length {
                // The file was truncated in place: restart from the beginning.
                start = 0;
            }
            if start == length {
                self.cursors.insert(
                    source.path.clone(),
                    Cursor {
                        device,
                        inode,
                        offset: start,
                    },
                );
                continue;
            }
            let to_read = (length - start)
                .min(MAX_LOG_READ_BYTES)
                .min(remaining_bytes as u64);
            if to_read == 0 {
                continue;
            }
            if file.seek(SeekFrom::Start(start)).is_err() {
                continue;
            }
            let mut buffer = vec![0u8; to_read as usize];
            let Ok(read) = file.read(&mut buffer) else {
                continue;
            };
            if read == 0 {
                continue;
            }
            buffer.truncate(read);
            let text = String::from_utf8_lossy(&buffer);
            let mut body = text.as_ref();
            let mut consumed_prefix = 0usize;
            if initial && start > 0 {
                // The tail begins mid-line; drop the partial first line.
                match body.find('\n') {
                    Some(index) => {
                        consumed_prefix = index + 1;
                        body = &body[consumed_prefix..];
                    }
                    None => {
                        // No newline in the initial chunk. Skip it rather than
                        // re-reading the same bytes forever.
                        self.advance(&source.path, device, inode, start + read as u64);
                        continue;
                    }
                }
            }
            let Some(last_newline) = body.rfind('\n') else {
                if length.saturating_sub(start) > MAX_LOG_READ_BYTES {
                    // An oversized or unterminated line cannot be emitted;
                    // advance past the bounded chunk instead of stalling.
                    self.advance(&source.path, device, inode, start + read as u64);
                }
                continue;
            };
            let complete = &body[..=last_newline];
            let mut lines: Vec<&str> = complete.split_terminator('\n').collect();
            if lines.len() > remaining_lines {
                lines.drain(..lines.len() - remaining_lines);
            }
            let mut emitted = Vec::new();
            for line in lines {
                let redacted = self.redactor.redact(line);
                let cleaned = sanitize(&redacted.text, MAX_LOG_LINE_CHARS);
                if cleaned.is_empty() {
                    continue;
                }
                let size = cleaned.len();
                if size > remaining_bytes {
                    break;
                }
                remaining_bytes -= size;
                remaining_lines = remaining_lines.saturating_sub(1);
                emitted.push(ServiceLogLine {
                    service_id: source.service_id.clone(),
                    source: source
                        .path
                        .file_name()
                        .map(|name| sanitize(&name.to_string_lossy(), MAX_TEXT_CHARS))
                        .unwrap_or_default(),
                    observed_at_unix_ms,
                    line: cleaned,
                });
            }
            self.cursors.insert(
                source.path.clone(),
                Cursor {
                    device,
                    inode,
                    offset: start + consumed_prefix as u64 + last_newline as u64 + 1,
                },
            );
            output.extend(emitted);
        }
        output
    }

    fn advance(&mut self, path: &Path, device: u64, inode: u64, offset: u64) {
        self.cursors.insert(
            path.to_path_buf(),
            Cursor {
                device,
                inode,
                offset,
            },
        );
    }
}

fn open_source(path: &Path) -> Option<File> {
    let file = File::open(path).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    Some(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let unique = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "agent-services-log-{}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn write(path: &Path, text: &str) {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open");
        file.write_all(text.as_bytes()).expect("write");
    }

    fn config(dir: &Path, sources: &str) -> PathBuf {
        let path = dir.join("sources.json");
        std::fs::write(
            &path,
            format!(
                r#"{{"schema_version":1,"allowed_roots":["{}"],"sources":{sources}}}"#,
                dir.display()
            ),
        )
        .expect("config");
        path
    }

    #[test]
    fn source_file_rejects_relative_outside_and_duplicate_paths() {
        let dir = TempDir::new();
        assert!(load_log_sources(&dir.0.join("missing.json")).is_err());
        let outside = dir.0.parent().unwrap().join("outside.log");
        std::fs::write(&outside, "x").expect("outside");

        let outside_config = config(
            &dir.0,
            &format!(r#"[{{"service_id":"svc","path":"{}"}}]"#, outside.display()),
        );
        assert!(load_log_sources(&outside_config).is_err());

        let relative = config(&dir.0, r#"[{"service_id":"svc","path":"relative.log"}]"#);
        assert!(load_log_sources(&relative).is_err());

        let log = dir.0.join("one.log");
        std::fs::write(&log, "x").expect("log");
        let duplicate = config(
            &dir.0,
            &format!(
                r#"[{{"service_id":"a","path":"{0}"}},{{"service_id":"b","path":"{0}"}}]"#,
                log.display()
            ),
        );
        assert!(load_log_sources(&duplicate).is_err());

        let valid = config(
            &dir.0,
            &format!(r#"[{{"service_id":"svc","path":"{}"}}]"#, log.display()),
        );
        let sources = load_log_sources(&valid).expect("valid");
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].service_id, "svc");
    }

    #[test]
    fn tailer_reads_new_lines_only_and_redacts_secrets() {
        let dir = TempDir::new();
        let log = dir.0.join("app.log");
        std::fs::write(&log, "password=hunter2\nstarted\n").expect("log");
        let sources = vec![LogSource {
            service_id: "svc".to_owned(),
            path: log.clone(),
        }];
        let mut tailer = ServiceLogTailer::new(sources).expect("tailer");

        let first = tailer.tail(1_000);
        assert_eq!(first.len(), 2);
        assert!(first[0].line.contains("[REDACTED]"));
        assert!(!first[0].line.contains("hunter2"));
        assert_eq!(first[1].line, "started");
        assert_eq!(first[1].source, "app.log");
        assert_eq!(first[1].service_id, "svc");

        assert!(tailer.tail(2_000).is_empty());

        write(&log, "third\n");
        let second = tailer.tail(3_000);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].line, "third");
    }

    #[test]
    fn tailer_keeps_only_the_newest_bounded_lines() {
        let dir = TempDir::new();
        let log = dir.0.join("bulk.log");
        let text: String = (0..200).map(|index| format!("line-{index}\n")).collect();
        std::fs::write(&log, text).expect("log");
        let mut tailer = ServiceLogTailer::new(vec![LogSource {
            service_id: "svc".to_owned(),
            path: log.clone(),
        }])
        .expect("tailer");

        let first = tailer.tail(1_000);
        assert_eq!(first.len(), MAX_LOG_LINES_PER_TICK);
        assert_eq!(first.last().unwrap().line, "line-199");
    }

    #[test]
    fn tailer_recovers_from_truncation() {
        let dir = TempDir::new();
        let log = dir.0.join("rotate.log");
        std::fs::write(&log, "old-1\nold-2\n").expect("log");
        let mut tailer = ServiceLogTailer::new(vec![LogSource {
            service_id: "svc".to_owned(),
            path: log.clone(),
        }])
        .expect("tailer");
        assert_eq!(tailer.tail(1_000).len(), 2);
        std::fs::write(&log, "fresh\n").expect("truncate");
        let after = tailer.tail(2_000);
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].line, "fresh");
    }
}
