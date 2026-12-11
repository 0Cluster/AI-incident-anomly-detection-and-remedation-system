//! Bounded service discovery, monitoring, and health checks for a Linux host.
//!
//! This crate is the read-only foundation of service observability. It:
//!
//! - discovers processes from `/proc` and groups them into logical services
//!   using cgroup unit/container identity, falling back to the executable;
//! - assigns stable service and instance identities;
//! - samples bounded per-process metrics (CPU, RSS, threads, FDs, uptime);
//! - tracks instances across snapshots to count restarts;
//! - runs bounded TCP and plain-HTTP health checks with failure/recovery
//!   thresholds.
//!
//! It never invokes a shell, never writes to a managed process, and has no
//! privileged operation. systemd units are enumerated from unit directories and
//! correlated with cgroups; container metadata is read through the Docker/Podman
//! Unix-socket HTTP API. systemd D-Bus properties and HTTPS health checks are
//! not implemented in this increment.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod log_tail;
pub use log_tail::{
    LogSource, MAX_LOG_BYTES_PER_TICK, MAX_LOG_LINE_CHARS, MAX_LOG_LINES_PER_TICK,
    MAX_LOG_READ_BYTES, MAX_LOG_ROOTS, MAX_LOG_SOURCE_BYTES, MAX_LOG_SOURCES, ServiceLogLine,
    ServiceLogTailer, load_log_sources,
};

pub const SERVICES_SCHEMA_VERSION: u32 = 1;
pub const MAX_PROCESSES: usize = 4_096;
pub const MAX_SERVICES: usize = 256;
pub const MAX_FD_SCAN: usize = 4_096;
pub const MAX_TEXT_CHARS: usize = 256;
pub const MAX_CGROUP_CHARS: usize = 512;
pub const MAX_OUTPUT_BYTES: usize = 64 * 1024;
pub const MAX_HEALTH_BODY_BYTES: usize = 8 * 1024;
pub const MAX_CONTAINERS: usize = 128;
pub const MAX_SYSTEMD_UNITS: usize = 512;
pub const MAX_LISTENING_PORTS: usize = 64;
pub const MAX_MANUAL_SERVICES: usize = 256;
pub const MAX_MANUAL_BYTES: usize = 256 * 1024;
pub const MAX_CONTAINER_BYTES: usize = 512 * 1024;
pub const MAX_PRESSURE_BYTES: usize = 4 * 1024;
pub const MAX_NET_BYTES: usize = 1024 * 1024;
pub const MIN_MONITOR_INTERVAL_MS: u64 = 1_000;
pub const MAX_MONITOR_INTERVAL_MS: u64 = 10 * 60 * 1_000;
pub const MIN_CHECK_INTERVAL_MS: u64 = 1_000;
pub const MAX_CHECK_INTERVAL_MS: u64 = 10 * 60 * 1_000;
pub const MIN_CHECK_TIMEOUT_MS: u64 = 50;
pub const MAX_CHECK_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    #[error("service source is unavailable")]
    Unavailable,
    #[error("service source exceeds the read bound")]
    TooLarge,
    #[error("service source could not be parsed")]
    Invalid,
    #[error("invalid service field: {0}")]
    InvalidField(&'static str),
    #[error("service inventory exceeds the {MAX_OUTPUT_BYTES}-byte output bound")]
    OutputTooLarge(usize),
}

impl ServiceError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Unavailable => "service_source_unavailable",
            Self::TooLarge => "service_source_too_large",
            Self::Invalid => "service_source_invalid",
            Self::InvalidField(_) => "service_invalid_field",
            Self::OutputTooLarge(_) => "service_output_too_large",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessState {
    Running,
    Sleeping,
    Waiting,
    Stopped,
    Zombie,
    Unknown,
}

impl ProcessState {
    fn parse(value: char) -> Self {
        match value {
            'R' => Self::Running,
            'S' | 'I' => Self::Sleeping,
            'D' => Self::Waiting,
            'T' | 't' => Self::Stopped,
            'Z' => Self::Zombie,
            _ => Self::Unknown,
        }
    }
}

/// One discovered process instance, bounded and serializable.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceInstance {
    pub service_id: String,
    pub instance_id: String,
    pub pid: u32,
    pub ppid: u32,
    pub name: String,
    pub executable: String,
    pub cgroup: String,
    pub uid: u32,
    pub state: ProcessState,
    pub threads: u32,
    pub rss_kib: u64,
    pub fd_count: u32,
    pub start_time_ticks: u64,
    pub cpu_ticks: u64,
    pub uptime_ms: u64,
    #[serde(default)]
    pub vsz_kib: u64,
    #[serde(default)]
    pub io_read_bytes: u64,
    #[serde(default)]
    pub io_write_bytes: u64,
    #[serde(default)]
    pub listening_ports: Vec<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cgroup_limits: Option<CgroupLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure: Option<PressureStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_id: Option<String>,
}

/// Bounded pressure-stall information, when cgroup v2 PSI is available.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PressureStats {
    pub cpu_some_avg10: Option<f64>,
    pub memory_some_avg10: Option<f64>,
    pub io_some_avg10: Option<f64>,
}

/// A systemd unit correlated with discovered instances.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemdUnit {
    pub unit: String,
    pub description: String,
    pub state: String,
    pub instances: usize,
}

/// Container metadata from the Docker/Podman HTTP API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContainerSummary {
    pub container_id: String,
    pub service_id: String,
    pub name: String,
    pub image: String,
    pub state: String,
}

/// A manually registered logical service. It is an inventory annotation, not a
/// fabricated process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredService {
    pub service_id: String,
    pub display_name: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManualServiceConfig {
    pub schema_version: u32,
    #[serde(default)]
    pub services: Vec<RegisteredService>,
}

/// cgroup v2 limits and CPU throttling counters, when readable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CgroupLimits {
    pub memory_max_bytes: Option<u64>,
    pub cpu_max_quota_us: Option<u64>,
    pub cpu_max_period_us: Option<u64>,
    pub cpu_nr_throttled: Option<u64>,
    pub cpu_throttled_us: Option<u64>,
}

/// A bounded discovery snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceInventory {
    pub schema_version: u32,
    pub generated_at_unix_ms: u64,
    pub processes_scanned: usize,
    pub services: usize,
    pub truncated: bool,
    pub instances: Vec<ServiceInstance>,
    #[serde(default)]
    pub systemd_units: Vec<SystemdUnit>,
    #[serde(default)]
    pub containers: Vec<ContainerSummary>,
    #[serde(default)]
    pub registered_services: Vec<RegisteredService>,
}

impl ServiceInventory {
    pub fn instance(&self, instance_id: &str) -> Option<&ServiceInstance> {
        self.instances
            .iter()
            .find(|instance| instance.instance_id == instance_id)
    }

    /// Service-level roll-up: instance count plus summed RSS and FDs.
    pub fn summary(&self) -> Vec<ServiceSummary> {
        let mut grouped: BTreeMap<&str, (usize, u64, u32, BTreeSet<&str>)> = BTreeMap::new();
        for instance in &self.instances {
            let entry =
                grouped
                    .entry(instance.service_id.as_str())
                    .or_insert((0, 0, 0, BTreeSet::new()));
            entry.0 += 1;
            entry.1 += instance.rss_kib;
            entry.2 += instance.fd_count;
            entry.3.insert(instance.executable.as_str());
        }
        grouped
            .into_iter()
            .map(
                |(service_id, (instances, rss, fds, executables))| ServiceSummary {
                    service_id: service_id.to_owned(),
                    instances,
                    total_rss_kib: rss,
                    total_fds: fds,
                    executables: executables.into_iter().map(str::to_owned).collect(),
                },
            )
            .collect()
    }

    /// Serialize with a hard output bound.
    pub fn to_json_bounded(&self) -> Result<Vec<u8>, ServiceError> {
        let bytes = serde_json::to_vec(self).map_err(|_| ServiceError::Invalid)?;
        if bytes.len() > MAX_OUTPUT_BYTES {
            return Err(ServiceError::OutputTooLarge(bytes.len()));
        }
        Ok(bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceSummary {
    pub service_id: String,
    pub instances: usize,
    pub total_rss_kib: u64,
    pub total_fds: u32,
    pub executables: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    pub proc_root: PathBuf,
    pub cgroup_root: PathBuf,
    pub max_processes: usize,
    pub max_services: usize,
    pub collect_fds: bool,
    pub collect_cgroup_limits: bool,
    pub collect_io: bool,
    pub collect_pressure: bool,
    pub collect_ports: bool,
    pub systemd_unit_roots: Vec<PathBuf>,
    pub max_systemd_units: usize,
    pub container_socket: Option<PathBuf>,
    pub max_containers: usize,
    pub manual_services_path: Option<PathBuf>,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            proc_root: PathBuf::from("/proc"),
            cgroup_root: PathBuf::from("/sys/fs/cgroup"),
            max_processes: MAX_PROCESSES,
            max_services: MAX_SERVICES,
            collect_fds: true,
            collect_cgroup_limits: true,
            collect_io: true,
            collect_pressure: true,
            collect_ports: true,
            systemd_unit_roots: vec![
                PathBuf::from("/run/systemd/system"),
                PathBuf::from("/etc/systemd/system"),
                PathBuf::from("/usr/lib/systemd/system"),
            ],
            max_systemd_units: MAX_SYSTEMD_UNITS,
            container_socket: default_container_socket(),
            max_containers: MAX_CONTAINERS,
            manual_services_path: None,
        }
    }
}

fn default_container_socket() -> Option<PathBuf> {
    let uid = unsafe { libc::geteuid() };
    [
        PathBuf::from(format!("/run/user/{uid}/podman/podman.sock")),
        PathBuf::from("/run/podman/podman.sock"),
        PathBuf::from("/var/run/docker.sock"),
        PathBuf::from("/run/docker.sock"),
    ]
    .into_iter()
    .find(|path| path.exists())
}

impl DiscoveryConfig {
    pub fn with_proc_root(proc_root: impl Into<PathBuf>) -> Self {
        Self {
            proc_root: proc_root.into(),
            ..Self::default()
        }
    }

    fn validate(&self) -> Result<(), ServiceError> {
        if self.max_processes == 0 || self.max_processes > MAX_PROCESSES {
            return Err(ServiceError::InvalidField("max_processes"));
        }
        if self.max_services == 0 || self.max_services > MAX_SERVICES {
            return Err(ServiceError::InvalidField("max_services"));
        }
        if self.max_systemd_units > MAX_SYSTEMD_UNITS {
            return Err(ServiceError::InvalidField("max_systemd_units"));
        }
        if self.max_containers == 0 || self.max_containers > MAX_CONTAINERS {
            return Err(ServiceError::InvalidField("max_containers"));
        }
        Ok(())
    }
}

/// Discover processes and group them into services.
pub fn discover(config: &DiscoveryConfig) -> Result<ServiceInventory, ServiceError> {
    config.validate()?;
    let clock_ticks = clock_ticks_per_second();
    let boot_time = boot_time_seconds(&config.proc_root);
    let now_ms = now_unix_ms();
    let up_seconds = now_ms / 1_000;

    let mut pids: Vec<u32> = Vec::new();
    for entry in std::fs::read_dir(&config.proc_root).map_err(|_| ServiceError::Unavailable)? {
        let entry = entry.map_err(|_| ServiceError::Unavailable)?;
        if let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        {
            pids.push(pid);
        }
    }
    pids.sort_unstable();
    let truncated = pids.len() > config.max_processes;
    pids.truncate(config.max_processes);

    let port_map = if config.collect_ports {
        read_listening_ports(&config.proc_root)
    } else {
        BTreeMap::new()
    };
    let mut instances = Vec::new();
    let mut services: BTreeSet<String> = BTreeSet::new();
    let scanned = pids.len();
    for pid in pids {
        let root = config.proc_root.join(pid.to_string());
        let Some(stat) = read_stat(&root)? else {
            continue;
        };
        let status = read_status(&root)?;
        let executable = std::fs::read_link(root.join("exe"))
            .ok()
            .map(|path| sanitize(&path.to_string_lossy(), MAX_TEXT_CHARS))
            .unwrap_or_default();
        let cgroup = read_cgroup(&root)?;
        if is_kernel_thread(pid, stat.ppid, &executable, &cgroup) {
            continue;
        }
        let (fd_count, socket_inodes) = if config.collect_fds {
            scan_fds(&root, MAX_FD_SCAN)
        } else {
            (0, Vec::new())
        };
        let (io_read_bytes, io_write_bytes) = if config.collect_io {
            read_process_io(&root)
        } else {
            (0, 0)
        };
        let mut listening_ports = Vec::new();
        if config.collect_ports {
            for inode in socket_inodes {
                if let Some(ports) = port_map.get(&inode) {
                    for port in ports {
                        if !listening_ports.contains(port) {
                            listening_ports.push(*port);
                        }
                    }
                }
            }
            listening_ports.sort_unstable();
            listening_ports.truncate(MAX_LISTENING_PORTS);
        }
        let pressure = if config.collect_pressure && !cgroup.is_empty() {
            read_pressure(&config.cgroup_root, &cgroup)
        } else {
            None
        };
        let cgroup_limits = if config.collect_cgroup_limits && !cgroup.is_empty() {
            read_cgroup_limits(&config.cgroup_root, &cgroup)
        } else {
            None
        };
        let service_id = service_id(&cgroup, &executable, &stat.name);
        let container_id = service_id.strip_prefix("container:").map(str::to_owned);
        if !services.contains(&service_id) {
            if services.len() >= config.max_services {
                continue;
            }
            services.insert(service_id.clone());
        }
        let instance_id = instance_id(pid, stat.start_time_ticks);
        let start_seconds = stat.start_time_ticks / clock_ticks;
        let uptime_ms = up_seconds
            .saturating_sub(boot_time)
            .saturating_sub(start_seconds)
            .saturating_mul(1_000);
        instances.push(ServiceInstance {
            service_id,
            instance_id,
            pid,
            ppid: stat.ppid,
            name: stat.name,
            executable,
            cgroup,
            uid: status.uid,
            state: stat.state,
            threads: status.threads,
            rss_kib: status.rss_kib,
            fd_count,
            start_time_ticks: stat.start_time_ticks,
            cpu_ticks: stat.utime + stat.stime,
            uptime_ms,
            vsz_kib: stat.vsize / 1024,
            io_read_bytes,
            io_write_bytes,
            listening_ports,
            cgroup_limits,
            pressure,
            container_id,
        });
    }
    instances.sort_by(|left, right| {
        left.service_id
            .cmp(&right.service_id)
            .then_with(|| left.pid.cmp(&right.pid))
    });
    let systemd_units = discover_systemd_units(
        &config.systemd_unit_roots,
        &instances,
        config.max_systemd_units,
    );
    let containers = config
        .container_socket
        .as_deref()
        .and_then(|socket| discover_containers(socket, config.max_containers).ok())
        .unwrap_or_default();
    let registered_services = match &config.manual_services_path {
        Some(path) => load_manual_services(path)?,
        None => Vec::new(),
    };
    let services = services.len();
    Ok(ServiceInventory {
        schema_version: SERVICES_SCHEMA_VERSION,
        generated_at_unix_ms: now_ms,
        processes_scanned: scanned,
        services,
        truncated,
        instances,
        systemd_units,
        containers,
        registered_services,
    })
}

/// Derive a logical service identity from cgroup ownership, then executable,
/// then process name. The result is sanitized and bounded.
pub fn service_id(cgroup: &str, executable: &str, name: &str) -> String {
    if let Some(container) = cgroup_container(cgroup) {
        return format!("container:{container}");
    }
    if let Some(unit) = cgroup_unit(cgroup) {
        return format!("unit:{unit}");
    }
    let base = executable
        .rsplit('/')
        .next()
        .filter(|value| !value.is_empty())
        .unwrap_or(name);
    format!("process:{}", sanitize(base, 64))
}

fn cgroup_unit(cgroup: &str) -> Option<String> {
    for segment in cgroup.split('/').rev() {
        if let Some(unit) = segment.strip_suffix(".service")
            && !unit.is_empty()
        {
            return Some(sanitize(unit, 100));
        }
        if let Some(unit) = segment.strip_suffix(".scope")
            && !unit.is_empty()
        {
            return Some(sanitize(unit, 100));
        }
    }
    None
}

fn cgroup_container(cgroup: &str) -> Option<String> {
    let segments: Vec<&str> = cgroup.split('/').filter(|part| !part.is_empty()).collect();
    for (index, segment) in segments.iter().enumerate() {
        // systemd driver: docker-<id>.scope, libpod-<id>.scope, ...
        for marker in ["docker-", "libpod-", "cri-containerd-", "crio-"] {
            if let Some(rest) = segment.strip_prefix(marker)
                && let Some(id) = hex_prefix(rest)
            {
                return Some(id);
            }
        }
        // cgroupfs driver: docker/<id>, libpod/<id>
        if matches!(*segment, "docker" | "libpod" | "crio")
            && let Some(next) = segments.get(index + 1)
            && let Some(id) = hex_prefix(next)
        {
            return Some(id);
        }
    }
    None
}

fn hex_prefix(value: &str) -> Option<String> {
    let id: String = value.chars().take_while(char::is_ascii_hexdigit).collect();
    (id.len() >= 12).then(|| id[..12].to_owned())
}

/// Stable per-process-lifetime identity: the same PID with a different start
/// time is a restart and gets a different ID.
pub fn instance_id(pid: u32, start_time_ticks: u64) -> String {
    let digest = Sha256::digest(format!("{pid}:{start_time_ticks}").as_bytes());
    let mut output = String::from("inst-");
    for byte in digest.iter().take(12) {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

/// Tracks instances between snapshots to report appearances, disappearances,
/// and restarts without unbounded memory.
#[derive(Debug, Clone, Default)]
pub struct ServiceTracker {
    max_services: usize,
    known: BTreeMap<String, BTreeSet<String>>,
    restarts: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceChange {
    pub service_id: String,
    pub instances: usize,
    pub appeared: usize,
    pub disappeared: usize,
    pub restarts: u64,
}

impl ServiceTracker {
    pub fn new(max_services: usize) -> Self {
        Self {
            max_services: max_services.clamp(1, MAX_SERVICES),
            ..Self::default()
        }
    }

    /// Compare a snapshot with the previous one. A new instance for an existing
    /// service increments its restart count.
    pub fn observe(&mut self, inventory: &ServiceInventory) -> Vec<ServiceChange> {
        let mut current: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for instance in &inventory.instances {
            current
                .entry(instance.service_id.clone())
                .or_default()
                .insert(instance.instance_id.clone());
        }
        let mut changes = Vec::new();
        for (service_id, instances) in &current {
            if !self.known.contains_key(service_id) && self.known.len() >= self.max_services {
                continue;
            }
            let previous = self.known.get(service_id).cloned().unwrap_or_default();
            let appeared = instances.difference(&previous).count();
            let disappeared = previous.difference(instances).count();
            if appeared > 0 && !previous.is_empty() {
                *self.restarts.entry(service_id.clone()).or_default() += appeared as u64;
            }
            changes.push(ServiceChange {
                service_id: service_id.clone(),
                instances: instances.len(),
                appeared,
                disappeared,
                restarts: self.restarts.get(service_id).copied().unwrap_or(0),
            });
            self.known.insert(service_id.clone(), instances.clone());
        }
        for (service_id, previous) in &self.known {
            if !current.contains_key(service_id) {
                changes.push(ServiceChange {
                    service_id: service_id.clone(),
                    instances: 0,
                    appeared: 0,
                    disappeared: previous.len(),
                    restarts: self.restarts.get(service_id).copied().unwrap_or(0),
                });
            }
        }
        let stale: Vec<String> = self
            .known
            .keys()
            .filter(|service| !current.contains_key(*service))
            .cloned()
            .collect();
        for service in stale {
            self.known.remove(&service);
        }
        changes
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    Cpu,
    Memory,
    Threads,
    Fds,
    Uptime,
    Vsz,
    Io,
    Pressure,
}

#[derive(Debug, Clone)]
pub struct MonitorConfig {
    pub enabled: BTreeSet<Metric>,
    pub max_samples: usize,
}

impl Default for MonitorConfig {
    fn default() -> Self {
        Self {
            enabled: BTreeSet::from([
                Metric::Cpu,
                Metric::Memory,
                Metric::Threads,
                Metric::Fds,
                Metric::Uptime,
                Metric::Vsz,
                Metric::Io,
                Metric::Pressure,
            ]),
            max_samples: MAX_SERVICES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceSample {
    pub service_id: String,
    pub instance_id: String,
    pub pid: u32,
    pub sampled_at_unix_ms: u64,
    pub cpu_percent: Option<f64>,
    pub rss_kib: Option<u64>,
    pub threads: Option<u32>,
    pub fd_count: Option<u32>,
    pub uptime_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vsz_kib: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io_read_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io_write_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure: Option<PressureStats>,
}

/// Samples process metrics and computes CPU percent from the delta between
/// successive samples of the same instance.
#[derive(Debug, Clone)]
pub struct ProcessSampler {
    config: MonitorConfig,
    clock_ticks: u64,
    previous: BTreeMap<String, (u64, u64, u64)>, // instance -> (ticks, at_ms, pid)
}

impl ProcessSampler {
    pub fn new(config: MonitorConfig) -> Self {
        Self {
            config,
            clock_ticks: clock_ticks_per_second(),
            previous: BTreeMap::new(),
        }
    }

    pub fn sample(&mut self, inventory: &ServiceInventory) -> Vec<ServiceSample> {
        let now = inventory.generated_at_unix_ms;
        let mut samples = Vec::new();
        let mut current = BTreeMap::new();
        for instance in inventory.instances.iter().take(self.config.max_samples) {
            let ticks = instance.cpu_ticks;
            let cpu_percent = self
                .previous
                .get(&instance.instance_id)
                .filter(|(_, at, pid)| *pid == u64::from(instance.pid) && now > *at)
                .map(|(previous_ticks, at, _)| {
                    let elapsed_ms = now - at;
                    let delta = ticks.saturating_sub(*previous_ticks) as f64;
                    100.0 * delta / self.clock_ticks as f64 / (elapsed_ms as f64 / 1_000.0)
                });
            current.insert(
                instance.instance_id.clone(),
                (ticks, now, u64::from(instance.pid)),
            );
            samples.push(ServiceSample {
                service_id: instance.service_id.clone(),
                instance_id: instance.instance_id.clone(),
                pid: instance.pid,
                sampled_at_unix_ms: now,
                cpu_percent: self
                    .config
                    .enabled
                    .contains(&Metric::Cpu)
                    .then_some(cpu_percent)
                    .flatten()
                    .map(|value| (value * 100.0).round() / 100.0),
                rss_kib: self
                    .config
                    .enabled
                    .contains(&Metric::Memory)
                    .then_some(instance.rss_kib),
                threads: self
                    .config
                    .enabled
                    .contains(&Metric::Threads)
                    .then_some(instance.threads),
                fd_count: self
                    .config
                    .enabled
                    .contains(&Metric::Fds)
                    .then_some(instance.fd_count),
                uptime_ms: self
                    .config
                    .enabled
                    .contains(&Metric::Uptime)
                    .then_some(instance.uptime_ms),
                vsz_kib: self
                    .config
                    .enabled
                    .contains(&Metric::Vsz)
                    .then_some(instance.vsz_kib),
                io_read_bytes: self
                    .config
                    .enabled
                    .contains(&Metric::Io)
                    .then_some(instance.io_read_bytes),
                io_write_bytes: self
                    .config
                    .enabled
                    .contains(&Metric::Io)
                    .then_some(instance.io_write_bytes),
                pressure: self
                    .config
                    .enabled
                    .contains(&Metric::Pressure)
                    .then_some(instance.pressure.clone())
                    .flatten(),
            });
        }
        self.previous = current;
        samples
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Unknown,
    Up,
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HealthCheckKind {
    Tcp,
    Http {
        path: String,
        expected_status: u16,
    },
    Https {
        path: String,
        expected_status: u16,
    },
    Dns {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_ip: Option<String>,
    },
    /// MySQL/MariaDB liveness: read the initial server greeting.
    Mysql,
    /// Redis liveness: send PING and require +PONG.
    Redis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthCheckConfig {
    pub check_id: String,
    pub service_id: String,
    pub host: String,
    pub port: u16,
    pub kind: HealthCheckKind,
    pub interval_ms: u64,
    pub timeout_ms: u64,
    pub failure_threshold: u32,
    pub recovery_threshold: u32,
}

impl HealthCheckConfig {
    pub fn validate(&self) -> Result<(), ServiceError> {
        if self.check_id.is_empty()
            || self.check_id.len() > MAX_TEXT_CHARS
            || self.service_id.is_empty()
            || self.service_id.len() > MAX_TEXT_CHARS
        {
            return Err(ServiceError::InvalidField("check_id"));
        }
        if self.host.is_empty()
            || self.host.len() > MAX_TEXT_CHARS
            || self.host.chars().any(char::is_control)
            || self.host.contains('/')
        {
            return Err(ServiceError::InvalidField("host"));
        }
        if self.port == 0 {
            return Err(ServiceError::InvalidField("port"));
        }
        if !(MIN_CHECK_INTERVAL_MS..=MAX_CHECK_INTERVAL_MS).contains(&self.interval_ms) {
            return Err(ServiceError::InvalidField("interval_ms"));
        }
        if !(MIN_CHECK_TIMEOUT_MS..=MAX_CHECK_TIMEOUT_MS).contains(&self.timeout_ms)
            || self.timeout_ms > self.interval_ms
        {
            return Err(ServiceError::InvalidField("timeout_ms"));
        }
        if self.failure_threshold == 0 || self.failure_threshold > 20 {
            return Err(ServiceError::InvalidField("failure_threshold"));
        }
        if self.recovery_threshold == 0 || self.recovery_threshold > 20 {
            return Err(ServiceError::InvalidField("recovery_threshold"));
        }
        if let HealthCheckKind::Dns { expected_ip } = &self.kind
            && let Some(expected_ip) = expected_ip
            && expected_ip.parse::<std::net::IpAddr>().is_err()
        {
            return Err(ServiceError::InvalidField("expected_ip"));
        }
        if let HealthCheckKind::Http {
            path,
            expected_status,
        }
        | HealthCheckKind::Https {
            path,
            expected_status,
        } = &self.kind
        {
            if !path.starts_with('/')
                || path.len() > 2_048
                || path
                    .chars()
                    .any(|character| character.is_control() || character == ' ')
            {
                return Err(ServiceError::InvalidField("path"));
            }
            if *expected_status < 100 || *expected_status > 599 {
                return Err(ServiceError::InvalidField("expected_status"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeOutcome {
    pub success: bool,
    pub latency_ms: u64,
    pub status_code: Option<u16>,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthCheckState {
    pub check_id: String,
    pub status: HealthStatus,
    pub consecutive_failures: u32,
    pub consecutive_successes: u32,
    pub last_outcome: Option<ProbeOutcome>,
}

impl HealthCheckState {
    pub fn new(check_id: impl Into<String>) -> Self {
        Self {
            check_id: check_id.into(),
            status: HealthStatus::Unknown,
            consecutive_failures: 0,
            consecutive_successes: 0,
            last_outcome: None,
        }
    }

    /// Apply one probe result. Thresholds prevent a single probe from declaring
    /// an outage or a recovery.
    pub fn apply(&mut self, outcome: ProbeOutcome, config: &HealthCheckConfig) {
        if outcome.success {
            self.consecutive_failures = 0;
            self.consecutive_successes += 1;
            if self.consecutive_successes >= config.recovery_threshold {
                self.status = HealthStatus::Up;
            }
        } else {
            self.consecutive_successes = 0;
            self.consecutive_failures += 1;
            if self.consecutive_failures >= config.failure_threshold {
                self.status = HealthStatus::Down;
            }
        }
        self.last_outcome = Some(outcome);
    }
}

/// Run one bounded probe. TCP and plain HTTP are implemented; HTTPS returns a
/// typed failure because no verified TLS client is wired here.
pub fn probe(config: &HealthCheckConfig) -> ProbeOutcome {
    probe_with_roots(config, native_roots())
}

/// Probe with an explicit trust store. Callers that pin a private CA use this;
/// `probe` uses the platform certificate store.
pub fn probe_with_roots(config: &HealthCheckConfig, roots: Option<RootCertStore>) -> ProbeOutcome {
    let started = Instant::now();
    if let Err(error) = config.validate() {
        return failure(started, error.code().to_owned(), None);
    }
    let addresses = match (config.host.as_str(), config.port).to_socket_addrs() {
        Ok(addresses) => addresses.collect::<Vec<_>>(),
        Err(_) => return failure(started, "dns_failed".to_owned(), None),
    };
    if addresses.is_empty() {
        return failure(started, "dns_no_address".to_owned(), None);
    }
    if let HealthCheckKind::Dns { expected_ip } = &config.kind {
        return match expected_ip {
            Some(expected_ip) => {
                let expected: std::net::IpAddr = match expected_ip.parse() {
                    Ok(expected) => expected,
                    Err(_) => return failure(started, "dns_invalid_expected".to_owned(), None),
                };
                if addresses.iter().any(|address| address.ip() == expected) {
                    ProbeOutcome {
                        success: true,
                        latency_ms: elapsed_ms(started),
                        status_code: None,
                        error_code: None,
                    }
                } else {
                    failure(started, "dns_unexpected_address".to_owned(), None)
                }
            }
            None => ProbeOutcome {
                success: true,
                latency_ms: elapsed_ms(started),
                status_code: None,
                error_code: None,
            },
        };
    }
    let timeout = Duration::from_millis(config.timeout_ms);
    let mut stream = None;
    for address in &addresses {
        if let Ok(connected) = TcpStream::connect_timeout(address, timeout) {
            stream = Some(connected);
            break;
        }
    }
    let Some(mut stream) = stream else {
        return failure(started, "connect_failed".to_owned(), None);
    };
    if stream.set_read_timeout(Some(timeout)).is_err()
        || stream.set_write_timeout(Some(timeout)).is_err()
    {
        return failure(started, "socket_config_failed".to_owned(), None);
    }
    match &config.kind {
        HealthCheckKind::Tcp => ProbeOutcome {
            success: true,
            latency_ms: elapsed_ms(started),
            status_code: None,
            error_code: None,
        },
        HealthCheckKind::Mysql => {
            // Greeting: 3-byte payload length, sequence id 0, then protocol
            // version 10 and a NUL-terminated server version.
            let mut greeting = [0u8; 64];
            match stream.read(&mut greeting) {
                Ok(read) if read >= 5 && greeting[3] == 0 && greeting[4] == 10 => ProbeOutcome {
                    success: true,
                    latency_ms: elapsed_ms(started),
                    status_code: None,
                    error_code: None,
                },
                Ok(_) => failure(started, "mysql_greeting_invalid".to_owned(), None),
                Err(_) => failure(started, "mysql_greeting_timeout".to_owned(), None),
            }
        }
        HealthCheckKind::Redis => {
            use std::io::Write as _;
            if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_err() {
                return failure(started, "request_write_failed".to_owned(), None);
            }
            let mut line = Vec::new();
            let mut byte = [0u8; 1];
            while line.len() < 64 {
                match stream.read(&mut byte) {
                    Ok(0) => break,
                    Ok(_) => {
                        line.push(byte[0]);
                        if byte[0] == b'\n' {
                            break;
                        }
                    }
                    Err(_) => return failure(started, "response_read_failed".to_owned(), None),
                }
            }
            if line.starts_with(b"+PONG") {
                ProbeOutcome {
                    success: true,
                    latency_ms: elapsed_ms(started),
                    status_code: None,
                    error_code: None,
                }
            } else {
                failure(started, "redis_unexpected_response".to_owned(), None)
            }
        }
        HealthCheckKind::Http {
            path,
            expected_status,
        } => {
            let request = format!(
                "GET {path} HTTP/1.1\\r\\nHost: {}:{}\\r\\nUser-Agent: ops-agent-health\\r\\nAccept: */*\\r\\nConnection: close\\r\\n\\r\\n",
                config.host, config.port
            );
            use std::io::Write as _;
            if stream.write_all(request.as_bytes()).is_err() {
                return failure(started, "request_write_failed".to_owned(), None);
            }
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                match stream.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(read) => {
                        buffer.extend_from_slice(&chunk[..read]);
                        if buffer.len() > MAX_HEALTH_BODY_BYTES
                            || buffer.windows(4).any(|w| w == b"\\r\\n\\r\\n")
                        {
                            break;
                        }
                    }
                    Err(_) => return failure(started, "response_read_failed".to_owned(), None),
                }
            }
            let text = String::from_utf8_lossy(&buffer);
            let status = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse::<u16>().ok());
            match status {
                Some(code) if code == *expected_status => ProbeOutcome {
                    success: true,
                    latency_ms: elapsed_ms(started),
                    status_code: Some(code),
                    error_code: None,
                },
                Some(code) => ProbeOutcome {
                    success: false,
                    latency_ms: elapsed_ms(started),
                    status_code: Some(code),
                    error_code: Some("unexpected_status".to_owned()),
                },
                None => failure(started, "response_invalid".to_owned(), None),
            }
        }
        HealthCheckKind::Https {
            path,
            expected_status,
        } => {
            let Some(roots) = roots else {
                return failure(started, "tls_roots_unavailable".to_owned(), None);
            };
            let tls_config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let server_name = match ServerName::try_from(config.host.clone()) {
                Ok(server_name) => server_name,
                Err(_) => return failure(started, "tls_server_name_invalid".to_owned(), None),
            };
            let connection = match ClientConnection::new(Arc::new(tls_config), server_name) {
                Ok(connection) => connection,
                Err(_) => return failure(started, "tls_config_failed".to_owned(), None),
            };
            let mut tls = StreamOwned::new(connection, stream);
            let request = format!(
                "GET {path} HTTP/1.1\r\nHost: {}\r\nUser-Agent: ops-agent-health\r\nAccept: */*\r\nConnection: close\r\n\r\n",
                config.host
            );
            use std::io::Write as _;
            if tls.write_all(request.as_bytes()).is_err() {
                return failure(started, "tls_request_write_failed".to_owned(), None);
            }
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                match tls.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(read) => {
                        buffer.extend_from_slice(&chunk[..read]);
                        if buffer.len() > MAX_HEALTH_BODY_BYTES
                            || buffer.windows(4).any(|window| window == b"\r\n\r\n")
                        {
                            break;
                        }
                    }
                    Err(_) => return failure(started, "tls_response_read_failed".to_owned(), None),
                }
            }
            let text = String::from_utf8_lossy(&buffer);
            let status = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse::<u16>().ok());
            match status {
                Some(code) if code == *expected_status => ProbeOutcome {
                    success: true,
                    latency_ms: elapsed_ms(started),
                    status_code: Some(code),
                    error_code: None,
                },
                Some(code) => ProbeOutcome {
                    success: false,
                    latency_ms: elapsed_ms(started),
                    status_code: Some(code),
                    error_code: Some("unexpected_status".to_owned()),
                },
                None => failure(started, "tls_response_invalid".to_owned(), None),
            }
        }
        HealthCheckKind::Dns { .. } => unreachable!("DNS is handled before connect"),
    }
}

fn native_roots() -> Option<RootCertStore> {
    let result = rustls_native_certs::load_native_certs();
    if result.certs.is_empty() {
        return None;
    }
    let mut store = RootCertStore::empty();
    let (added, _) = store.add_parsable_certificates(result.certs);
    (added > 0).then_some(store)
}

fn failure(started: Instant, code: String, status: Option<u16>) -> ProbeOutcome {
    ProbeOutcome {
        success: false,
        latency_ms: elapsed_ms(started),
        status_code: status,
        error_code: Some(code),
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis() as u64
}

/// Configuration for a bounded discovery/monitoring loop.
#[derive(Debug, Clone)]
pub struct MonitorOptions {
    pub discovery: DiscoveryConfig,
    pub interval_ms: u64,
    pub health_checks: Vec<HealthCheckConfig>,
    pub max_health_checks: usize,
    /// Operator-configured, bounded log sources.
    pub log_sources: Vec<LogSource>,
}

impl Default for MonitorOptions {
    fn default() -> Self {
        Self {
            discovery: DiscoveryConfig::default(),
            interval_ms: 15_000,
            health_checks: Vec::new(),
            max_health_checks: 64,
            log_sources: Vec::new(),
        }
    }
}

impl MonitorOptions {
    fn validate(&self) -> Result<(), ServiceError> {
        if !(MIN_MONITOR_INTERVAL_MS..=MAX_MONITOR_INTERVAL_MS).contains(&self.interval_ms) {
            return Err(ServiceError::InvalidField("interval_ms"));
        }
        if self.health_checks.len() > self.max_health_checks || self.health_checks.len() > 256 {
            return Err(ServiceError::InvalidField("health_checks"));
        }
        if self.log_sources.len() > MAX_LOG_SOURCES {
            return Err(ServiceError::InvalidField("log_sources"));
        }
        let mut seen = BTreeSet::new();
        for check in &self.health_checks {
            check.validate()?;
            if !seen.insert(check.check_id.clone()) {
                return Err(ServiceError::InvalidField("duplicate_check_id"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthReport {
    pub config: HealthCheckConfig,
    pub state: HealthCheckState,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MonitorTick {
    pub inventory: ServiceInventory,
    pub samples: Vec<ServiceSample>,
    pub changes: Vec<ServiceChange>,
    pub health: Vec<HealthReport>,
    /// New lines read from operator-configured sources this tick.
    pub logs: Vec<ServiceLogLine>,
}

#[derive(Debug)]
struct HealthEntry {
    config: HealthCheckConfig,
    state: HealthCheckState,
    last_run_ms: u64,
}

/// A bounded, caller-driven monitor. One [`ServiceMonitor::tick`] performs one
/// discovery, one sample batch, one change comparison, and any due health
/// probes. It never sleeps or spawns an unbounded loop.
#[derive(Debug)]
pub struct ServiceMonitor {
    options: MonitorOptions,
    sampler: ProcessSampler,
    tracker: ServiceTracker,
    health: BTreeMap<String, HealthEntry>,
    logs: ServiceLogTailer,
    cycles: u64,
}

impl ServiceMonitor {
    pub fn new(options: MonitorOptions) -> Result<Self, ServiceError> {
        options.validate()?;
        let max_services = options.discovery.max_services;
        let tailer = ServiceLogTailer::new(options.log_sources.clone())?;
        let mut health = BTreeMap::new();
        for check in &options.health_checks {
            health.insert(
                check.check_id.clone(),
                HealthEntry {
                    config: check.clone(),
                    state: HealthCheckState::new(&check.check_id),
                    last_run_ms: 0,
                },
            );
        }
        Ok(Self {
            options,
            sampler: ProcessSampler::new(MonitorConfig::default()),
            tracker: ServiceTracker::new(max_services),
            health,
            logs: tailer,
            cycles: 0,
        })
    }

    pub fn cycles(&self) -> u64 {
        self.cycles
    }

    /// Run one bounded cycle. Health probes run only when their interval has
    /// elapsed; a probe never declares an outage or recovery by itself.
    pub fn tick(&mut self) -> Result<MonitorTick, ServiceError> {
        let inventory = discover(&self.options.discovery)?;
        let samples = self.sampler.sample(&inventory);
        let changes = self.tracker.observe(&inventory);
        let now = inventory.generated_at_unix_ms;
        for entry in self.health.values_mut() {
            if now.saturating_sub(entry.last_run_ms) >= entry.config.interval_ms {
                let outcome = probe(&entry.config);
                entry.state.apply(outcome, &entry.config);
                entry.last_run_ms = now;
            }
        }
        self.cycles = self.cycles.saturating_add(1);
        let logs = self.logs.tail(now);
        let health = self
            .health
            .values()
            .map(|entry| HealthReport {
                config: entry.config.clone(),
                state: entry.state.clone(),
            })
            .collect();
        Ok(MonitorTick {
            inventory,
            samples,
            changes,
            health,
            logs,
        })
    }

    /// Run a fixed number of cycles for tests and bounded jobs. This does not
    /// sleep; a long-running caller supplies its own interval.
    pub fn run_bounded(&mut self, cycles: usize) -> Result<Vec<MonitorTick>, ServiceError> {
        let mut ticks = Vec::with_capacity(cycles.min(1_024));
        for _ in 0..cycles {
            ticks.push(self.tick()?);
        }
        Ok(ticks)
    }

    pub fn health_state(&self, check_id: &str) -> Option<&HealthCheckState> {
        self.health.get(check_id).map(|entry| &entry.state)
    }
}

// ---------------------------------------------------------------------------
// /proc parsing
// ---------------------------------------------------------------------------

struct ProcStat {
    name: String,
    state: ProcessState,
    ppid: u32,
    utime: u64,
    stime: u64,
    start_time_ticks: u64,
    vsize: u64,
}

struct ProcStatus {
    uid: u32,
    threads: u32,
    rss_kib: u64,
}

fn read_stat(root: &Path) -> Result<Option<ProcStat>, ServiceError> {
    let text = match read_bounded(&root.join("stat"), 4_096) {
        Ok(text) => text,
        Err(_) => return Ok(None),
    };
    let open = text.find('(').ok_or(ServiceError::Invalid)?;
    let close = text.rfind(')').ok_or(ServiceError::Invalid)?;
    if close <= open {
        return Err(ServiceError::Invalid);
    }
    let name = sanitize(&text[open + 1..close], MAX_TEXT_CHARS);
    let rest: Vec<&str> = text[close + 1..].split_whitespace().collect();
    if rest.len() < 20 {
        return Err(ServiceError::Invalid);
    }
    let state = ProcessState::parse(rest[0].chars().next().unwrap_or('?'));
    let ppid = rest[1].parse().map_err(|_| ServiceError::Invalid)?;
    let utime = rest[11].parse().map_err(|_| ServiceError::Invalid)?;
    let stime = rest[12].parse().map_err(|_| ServiceError::Invalid)?;
    let start_time_ticks = rest[19].parse().map_err(|_| ServiceError::Invalid)?;
    let vsize = rest[20].parse().unwrap_or(0);
    Ok(Some(ProcStat {
        name,
        state,
        ppid,
        utime,
        stime,
        start_time_ticks,
        vsize,
    }))
}

fn read_status(root: &Path) -> Result<ProcStatus, ServiceError> {
    let text =
        read_bounded(&root.join("status"), 16 * 1024).map_err(|_| ServiceError::Unavailable)?;
    let mut uid = 0;
    let mut threads = 0;
    let mut rss_kib = 0;
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("Uid:") {
            uid = value
                .split_whitespace()
                .next()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
        } else if let Some(value) = line.strip_prefix("Threads:") {
            threads = value.trim().parse().unwrap_or(0);
        } else if let Some(value) = line.strip_prefix("VmRSS:") {
            rss_kib = value
                .split_whitespace()
                .next()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
        }
    }
    Ok(ProcStatus {
        uid,
        threads,
        rss_kib,
    })
}

fn read_cgroup(root: &Path) -> Result<String, ServiceError> {
    let text = read_bounded(&root.join("cgroup"), 16 * 1024).unwrap_or_default();
    for line in text.lines() {
        if let Some((_, path)) = line.split_once(':')
            && let Some((_, path)) = path.split_once(':')
        {
            return Ok(sanitize(path, MAX_CGROUP_CHARS));
        }
    }
    Ok(String::new())
}

/// Kernel threads have no executable, live in the root cgroup, and are the
/// init task or descendants of kthreadd. They are not services.
fn is_kernel_thread(pid: u32, ppid: u32, executable: &str, cgroup: &str) -> bool {
    executable.is_empty() && cgroup == "/" && (pid == 2 || ppid == 0 || ppid == 2)
}

fn read_cgroup_limits(cgroup_root: &Path, cgroup: &str) -> Option<CgroupLimits> {
    let root = cgroup_root.join(cgroup.trim_start_matches('/'));
    if !root.is_dir() {
        return None;
    }
    let memory_max_bytes = read_bounded(&root.join("memory.max"), 64)
        .ok()
        .and_then(|text| parse_cgroup_number(text.trim()));
    let (cpu_max_quota_us, cpu_max_period_us) = read_bounded(&root.join("cpu.max"), 64)
        .ok()
        .and_then(|text| {
            let mut parts = text.split_whitespace();
            let quota = parts.next()?.to_owned();
            let period = parts.next()?.to_owned();
            Some((parse_cgroup_number(&quota), parse_cgroup_number(&period)))
        })
        .unwrap_or((None, None));
    let (cpu_nr_throttled, cpu_throttled_us) = read_bounded(&root.join("cpu.stat"), 4 * 1024)
        .map(|text| {
            let mut throttled = None;
            let mut throttled_us = None;
            for line in text.lines() {
                let mut parts = line.split_whitespace();
                match (parts.next(), parts.next()) {
                    (Some("nr_throttled"), Some(value)) => throttled = value.parse::<u64>().ok(),
                    (Some("throttled_usec"), Some(value)) => {
                        throttled_us = value.parse::<u64>().ok()
                    }
                    // cgroup v1 / older kernels report nanoseconds.
                    (Some("throttled_time"), Some(value)) => {
                        throttled_us = value.parse::<u64>().ok().map(|ns| ns / 1_000)
                    }
                    _ => {}
                }
            }
            (throttled, throttled_us)
        })
        .unwrap_or((None, None));
    Some(CgroupLimits {
        memory_max_bytes,
        cpu_max_quota_us,
        cpu_max_period_us,
        cpu_nr_throttled,
        cpu_throttled_us,
    })
}

fn parse_cgroup_number(value: &str) -> Option<u64> {
    if value == "max" {
        None
    } else {
        value.parse().ok()
    }
}

fn scan_fds(root: &Path, max: usize) -> (u32, Vec<u64>) {
    let mut count = 0u32;
    let mut socket_inodes = Vec::new();
    if let Ok(entries) = std::fs::read_dir(root.join("fd")) {
        for entry in entries.take(max) {
            let Ok(entry) = entry else { continue };
            count = count.saturating_add(1);
            let Ok(target) = std::fs::read_link(entry.path()) else {
                continue;
            };
            let target = target.to_string_lossy();
            if let Some(rest) = target.strip_prefix("socket:[")
                && let Some(inode) = rest.strip_suffix(']').and_then(|value| value.parse().ok())
            {
                socket_inodes.push(inode);
            }
        }
    }
    (count, socket_inodes)
}

fn read_process_io(root: &Path) -> (u64, u64) {
    let Ok(text) = read_bounded(&root.join("io"), 4 * 1024) else {
        return (0, 0);
    };
    let mut read_bytes = 0;
    let mut write_bytes = 0;
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("read_bytes:") {
            read_bytes = value.trim().parse().unwrap_or(0);
        } else if let Some(value) = line.strip_prefix("write_bytes:") {
            write_bytes = value.trim().parse().unwrap_or(0);
        }
    }
    (read_bytes, write_bytes)
}

fn read_pressure(cgroup_root: &Path, cgroup: &str) -> Option<PressureStats> {
    let root = cgroup_root.join(cgroup.trim_start_matches('/'));
    if !root.is_dir() {
        return None;
    }
    let cpu = read_pressure_file(&root.join("cpu.pressure"));
    let memory = read_pressure_file(&root.join("memory.pressure"));
    let io = read_pressure_file(&root.join("io.pressure"));
    if cpu.is_none() && memory.is_none() && io.is_none() {
        return None;
    }
    Some(PressureStats {
        cpu_some_avg10: cpu,
        memory_some_avg10: memory,
        io_some_avg10: io,
    })
}

fn read_pressure_file(path: &Path) -> Option<f64> {
    let text = read_bounded(path, MAX_PRESSURE_BYTES).ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("some ") {
            for field in rest.split_whitespace() {
                if let Some(value) = field.strip_prefix("avg10=") {
                    return value.parse().ok();
                }
            }
        }
    }
    None
}

fn read_listening_ports(proc_root: &Path) -> BTreeMap<u64, BTreeSet<u16>> {
    let mut map: BTreeMap<u64, BTreeSet<u16>> = BTreeMap::new();
    for (name, require_listen) in [
        ("tcp", true),
        ("tcp6", true),
        ("udp", false),
        ("udp6", false),
    ] {
        let Ok(text) = read_bounded(&proc_root.join("net").join(name), MAX_NET_BYTES) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() < 10 {
                continue;
            }
            let state = fields[3];
            if require_listen {
                if state != "0A" {
                    continue;
                }
            } else if state != "07" {
                continue;
            }
            let Some((_, port_hex)) = fields[1].rsplit_once(':') else {
                continue;
            };
            let Ok(port) = u16::from_str_radix(port_hex, 16) else {
                continue;
            };
            if port == 0 {
                continue;
            }
            let Ok(inode) = fields[9].parse::<u64>() else {
                continue;
            };
            if inode != 0 {
                map.entry(inode).or_default().insert(port);
            }
        }
    }
    map
}

fn discover_systemd_units(
    roots: &[PathBuf],
    instances: &[ServiceInstance],
    max: usize,
) -> Vec<SystemdUnit> {
    let mut units: BTreeMap<String, String> = BTreeMap::new();
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        for entry in entries.take(max.saturating_mul(4)) {
            let Ok(entry) = entry else { continue };
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !(name.ends_with(".service") || name.ends_with(".scope")) {
                continue;
            }
            if units.len() >= max {
                break;
            }
            if units.contains_key(&name) {
                continue;
            }
            let description = read_bounded(&entry.path(), 16 * 1024)
                .ok()
                .and_then(|text| {
                    text.lines()
                        .find_map(|line| line.strip_prefix("Description="))
                        .map(|value| sanitize(value, MAX_TEXT_CHARS))
                })
                .unwrap_or_default();
            units.insert(name, description);
        }
    }
    for instance in instances {
        if let Some(unit) = instance.service_id.strip_prefix("unit:") {
            let service = format!("{unit}.service");
            let scope = format!("{unit}.scope");
            if !units.contains_key(&service) && !units.contains_key(&scope) {
                units.insert(service, String::new());
            }
        }
    }
    let mut output: Vec<SystemdUnit> = units
        .into_iter()
        .take(max)
        .map(|(unit, description)| {
            let stem = unit
                .strip_suffix(".service")
                .or_else(|| unit.strip_suffix(".scope"))
                .unwrap_or(&unit);
            let service_id = format!("unit:{stem}");
            let count = instances
                .iter()
                .filter(|instance| instance.service_id == service_id)
                .count();
            SystemdUnit {
                unit,
                description,
                state: if count > 0 { "active" } else { "inactive" }.to_owned(),
                instances: count,
            }
        })
        .collect();
    output.sort_by(|left, right| left.unit.cmp(&right.unit));
    output
}

fn load_manual_services(path: &Path) -> Result<Vec<RegisteredService>, ServiceError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let text = read_bounded(path, MAX_MANUAL_BYTES)?;
    let config: ManualServiceConfig =
        serde_json::from_str(&text).map_err(|_| ServiceError::Invalid)?;
    if config.schema_version != SERVICES_SCHEMA_VERSION
        || config.services.len() > MAX_MANUAL_SERVICES
    {
        return Err(ServiceError::Invalid);
    }
    let mut seen = BTreeSet::new();
    let mut services = Vec::new();
    for service in config.services {
        if !valid_service_id(&service.service_id)
            || service.display_name.is_empty()
            || service.display_name.chars().count() > MAX_TEXT_CHARS
            || !seen.insert(service.service_id.clone())
        {
            return Err(ServiceError::Invalid);
        }
        services.push(RegisteredService {
            service_id: service.service_id,
            display_name: sanitize(&service.display_name, MAX_TEXT_CHARS),
            description: sanitize(&service.description, MAX_TEXT_CHARS),
        });
    }
    Ok(services)
}

pub(crate) fn valid_service_id(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= MAX_TEXT_CHARS
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "-_.:".contains(character))
}

fn discover_containers(socket: &Path, max: usize) -> Result<Vec<ContainerSummary>, ServiceError> {
    let body = unix_http_get(socket, &format!("/containers/json?limit={max}"))?;
    if body.len() > MAX_CONTAINER_BYTES {
        return Err(ServiceError::TooLarge);
    }
    let parsed: serde_json::Value =
        serde_json::from_slice(&body).map_err(|_| ServiceError::Invalid)?;
    let Some(items) = parsed.as_array() else {
        return Err(ServiceError::Invalid);
    };
    let mut containers = Vec::new();
    for item in items.iter().take(max) {
        let Some(id) = item.get("Id").and_then(|value| value.as_str()) else {
            continue;
        };
        let id = sanitize(id, 64);
        if id.len() < 12 || !id.chars().all(|character| character.is_ascii_hexdigit()) {
            continue;
        }
        let name = item
            .get("Names")
            .and_then(|value| value.as_array())
            .and_then(|names| names.first())
            .and_then(|value| value.as_str())
            .map(|value| sanitize(value.trim_start_matches('/'), MAX_TEXT_CHARS))
            .unwrap_or_default();
        let image = item
            .get("Image")
            .and_then(|value| value.as_str())
            .map(|value| sanitize(value, MAX_TEXT_CHARS))
            .unwrap_or_default();
        let state = item
            .get("State")
            .and_then(|value| value.as_str())
            .map(|value| sanitize(value, 32))
            .unwrap_or_default();
        let short = &id[..12];
        containers.push(ContainerSummary {
            container_id: short.to_owned(),
            service_id: format!("container:{short}"),
            name,
            image,
            state,
        });
    }
    Ok(containers)
}

fn unix_http_get(socket: &Path, path: &str) -> Result<Vec<u8>, ServiceError> {
    use std::io::Write as _;
    use std::os::unix::net::UnixStream;

    let mut stream = UnixStream::connect(socket).map_err(|_| ServiceError::Unavailable)?;
    let _ = stream.set_read_timeout(Some(Duration::from_millis(2_000)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(2_000)));
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|_| ServiceError::Unavailable)?;
    let mut buffer = Vec::new();
    std::io::Read::by_ref(&mut stream)
        .take((MAX_CONTAINER_BYTES + 64 * 1024) as u64)
        .read_to_end(&mut buffer)
        .map_err(|_| ServiceError::Unavailable)?;
    let header_end = buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or(ServiceError::Invalid)?;
    let head = String::from_utf8_lossy(&buffer[..header_end]);
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or(ServiceError::Invalid)?;
    if status != 200 {
        return Err(ServiceError::Unavailable);
    }
    Ok(buffer[header_end + 4..].to_vec())
}

fn read_bounded(path: &Path, max: usize) -> Result<String, ServiceError> {
    let mut file = std::fs::File::open(path).map_err(|_| ServiceError::Unavailable)?;
    let mut buffer = Vec::new();
    file.by_ref()
        .take(max as u64 + 1)
        .read_to_end(&mut buffer)
        .map_err(|_| ServiceError::Unavailable)?;
    if buffer.len() > max {
        return Err(ServiceError::TooLarge);
    }
    String::from_utf8(buffer).map_err(|_| ServiceError::Invalid)
}

fn boot_time_seconds(proc_root: &Path) -> u64 {
    read_bounded(&proc_root.join("stat"), 16 * 1024)
        .ok()
        .and_then(|text| {
            text.lines()
                .find(|line| line.starts_with("btime "))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|value| value.parse::<u64>().ok())
        })
        .unwrap_or(0)
}

/// Linux `USER_HZ`, the unit of `/proc/<pid>/stat` time fields, is 100 on
/// every supported architecture in practice.
const CLOCK_TICKS: u64 = 100;

fn clock_ticks_per_second() -> u64 {
    CLOCK_TICKS
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Remove control characters and bound the length.
pub fn sanitize(value: &str, max: usize) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(max)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Resolve a `host:port` target for callers that already validated it.
pub fn resolve(target: &str) -> Option<SocketAddr> {
    target.to_socket_addrs().ok()?.next()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let unique = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "agent-services-test-{}-{}-{unique}",
                std::process::id(),
                now_unix_ms()
            ));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }

        fn proc_root(&self) -> PathBuf {
            self.0.join("proc")
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn write_process(
        root: &Path,
        pid: u32,
        name: &str,
        state: char,
        ppid: u32,
        start_ticks: u64,
        utime: u64,
        stime: u64,
        cgroup: &str,
        exe: &str,
        rss_kib: u64,
        threads: u32,
        fds: u32,
    ) {
        let dir = root.join(pid.to_string());
        std::fs::create_dir_all(&dir).expect("process dir");
        let rest = format!(
            "{state} {ppid} 0 0 0 0 0 0 0 0 0 {utime} {stime} 0 0 20 0 1 0 {start_ticks} 0 0 0 0 0 0"
        );
        std::fs::write(dir.join("stat"), format!("{pid} ({name}) {rest}\n")).expect("stat");
        std::fs::write(
            dir.join("status"),
            format!("Name:\t{name}\nUid:\t1000\t1000\t1000\t1000\nThreads:\t{threads}\nVmRSS:\t{rss_kib} kB\n"),
        )
        .expect("status");
        std::fs::write(dir.join("cgroup"), format!("0::/{cgroup}\n")).expect("cgroup");
        if !exe.is_empty() {
            std::os::unix::fs::symlink(exe, dir.join("exe")).expect("exe");
        }
        let fd_dir = dir.join("fd");
        std::fs::create_dir_all(&fd_dir).expect("fd dir");
        for index in 0..fds {
            std::fs::write(fd_dir.join(index.to_string()), b"").expect("fd");
        }
    }

    fn fixture() -> (TempDir, DiscoveryConfig) {
        let dir = TempDir::new();
        let root = dir.proc_root();
        std::fs::create_dir_all(&root).expect("proc root");
        std::fs::write(root.join("stat"), "cpu 1 2 3\nbtime 1000\n").expect("proc stat");
        write_process(
            &root,
            10,
            "worker",
            'S',
            1,
            500,
            30,
            10,
            "system.slice/worker.service",
            "/usr/bin/worker",
            1_024,
            4,
            3,
        );
        write_process(
            &root,
            11,
            "worker",
            'R',
            10,
            900,
            5,
            5,
            "system.slice/worker.service",
            "/usr/bin/worker",
            2_048,
            8,
            5,
        );
        write_process(
            &root,
            20,
            "redis-server",
            'S',
            1,
            100,
            1,
            1,
            "system.slice/redis.service",
            "/usr/bin/redis-server",
            512,
            2,
            2,
        );
        write_process(
            &root,
            30,
            "container-app",
            'S',
            1,
            200,
            1,
            1,
            "docker/0123456789abcdef0123456789abcdef.scope",
            "/usr/bin/container-app",
            256,
            1,
            1,
        );
        let mut config = DiscoveryConfig::with_proc_root(root);
        config.container_socket = None;
        config.systemd_unit_roots = Vec::new();
        config.manual_services_path = None;
        (dir, config)
    }

    #[test]
    fn discovery_groups_services_and_bounds_the_snapshot() {
        let (_dir, mut config) = fixture();
        let inventory = discover(&config).expect("discover");
        assert_eq!(inventory.processes_scanned, 4);
        assert_eq!(inventory.services, 3);
        assert!(!inventory.truncated);
        assert_eq!(inventory.instances.len(), 4);
        let worker = inventory
            .summary()
            .into_iter()
            .find(|service| service.service_id == "unit:worker")
            .expect("worker");
        assert_eq!(worker.instances, 2);
        assert_eq!(worker.total_rss_kib, 3_072);
        assert_eq!(worker.total_fds, 8);
        assert_eq!(worker.executables, vec!["/usr/bin/worker"]);
        assert!(
            inventory
                .summary()
                .iter()
                .any(|service| service.service_id == "container:0123456789ab")
        );
        assert_eq!(
            inventory.instances[0].instance_id,
            instance_id(
                inventory.instances[0].pid,
                inventory.instances[0].start_time_ticks
            )
        );

        config.max_processes = 2;
        let truncated = discover(&config).expect("discover");
        assert!(truncated.truncated);
        assert_eq!(truncated.processes_scanned, 2);
        assert_eq!(truncated.instances.len(), 2);
    }

    #[test]
    fn invalid_bounds_and_oversized_output_are_rejected() {
        let (_dir, mut config) = fixture();
        config.max_processes = 0;
        assert_eq!(
            discover(&config).unwrap_err().code(),
            "service_invalid_field"
        );
        config.max_processes = MAX_PROCESSES + 1;
        assert!(discover(&config).is_err());
    }

    #[test]
    fn identities_are_stable_and_sanitized() {
        assert_eq!(service_id("system.slice/a.service", "/x", "x"), "unit:a");
        assert_eq!(service_id("", "/usr/bin/foo", "foo"), "process:foo");
        assert_eq!(service_id("", "", "bar"), "process:bar");
        assert_eq!(
            service_id("docker/abcdef0123456789abcdef0123456789.scope", "", "x"),
            "container:abcdef012345"
        );
        assert_eq!(instance_id(1, 1), instance_id(1, 1));
        assert_ne!(instance_id(1, 1), instance_id(1, 2));
        assert_eq!(sanitize("a\u{0}b", 10), "a b");
        assert_eq!(sanitize("abcdef", 3), "abc");
    }

    #[test]
    fn restart_tracking_is_bounded_and_counts_new_instances() {
        let (_dir, config) = fixture();
        let inventory = discover(&config).expect("discover");
        let mut tracker = ServiceTracker::new(8);
        let first = tracker.observe(&inventory);
        let worker = first
            .iter()
            .find(|change| change.service_id == "unit:worker")
            .expect("worker");
        assert_eq!(worker.appeared, 2);
        assert_eq!(worker.restarts, 0);

        let mut restarted = inventory.clone();
        for instance in &mut restarted.instances {
            if instance.service_id == "unit:worker" {
                instance.instance_id = format!("{}-new", instance.instance_id);
            }
        }
        let changes = tracker.observe(&restarted);
        let worker = changes
            .iter()
            .find(|change| change.service_id == "unit:worker")
            .expect("worker");
        assert_eq!(worker.appeared, 2);
        assert_eq!(worker.disappeared, 2);
        assert_eq!(worker.restarts, 2);
    }

    #[test]
    fn the_sampler_reports_cpu_only_with_a_previous_sample() {
        let (_dir, config) = fixture();
        let inventory = discover(&config).expect("discover");
        let mut sampler = ProcessSampler::new(MonitorConfig::default());
        let first = sampler.sample(&inventory);
        assert!(first.iter().all(|sample| sample.cpu_percent.is_none()));
        assert!(first.iter().all(|sample| sample.rss_kib.is_some()));

        std::thread::sleep(Duration::from_millis(5));
        for pid in [10u32, 11, 20, 30] {
            let path = config.proc_root.join(pid.to_string()).join("stat");
            let stat = std::fs::read_to_string(&path).expect("stat");
            let mut fields: Vec<&str> = stat.split_whitespace().collect();
            let close = stat.rfind(')').expect("comm");
            let _ = &mut fields;
            let prefix = &stat[..=close];
            let rest: Vec<&str> = stat[close + 1..].split_whitespace().collect();
            let mut rest: Vec<String> = rest.iter().map(|value| (*value).to_owned()).collect();
            rest[11] = (rest[11].parse::<u64>().expect("utime") + 100).to_string();
            rest[12] = (rest[12].parse::<u64>().expect("stime") + 100).to_string();
            std::fs::write(&path, format!("{prefix} {}\n", rest.join(" "))).expect("stat");
        }
        let later = discover(&config).expect("rediscover");
        let second = sampler.sample(&later);
        assert!(
            second
                .iter()
                .any(|sample| sample.cpu_percent.unwrap_or(0.0) > 0.0)
        );
    }

    #[test]
    fn health_thresholds_prevent_single_probe_outage_and_recovery_claims() {
        let config = HealthCheckConfig {
            check_id: "check-1".to_owned(),
            service_id: "svc-1".to_owned(),
            host: "127.0.0.1".to_owned(),
            port: 9,
            kind: HealthCheckKind::Tcp,
            interval_ms: 1_000,
            timeout_ms: 100,
            failure_threshold: 3,
            recovery_threshold: 2,
        };
        config.validate().expect("valid");
        let mut state = HealthCheckState::new("check-1");
        let failure = ProbeOutcome {
            success: false,
            latency_ms: 1,
            status_code: None,
            error_code: Some("connect_failed".to_owned()),
        };
        for expected in [
            HealthStatus::Unknown,
            HealthStatus::Unknown,
            HealthStatus::Down,
        ] {
            state.apply(failure.clone(), &config);
            assert_eq!(state.status, expected);
        }
        let success = ProbeOutcome {
            success: true,
            latency_ms: 1,
            status_code: None,
            error_code: None,
        };
        state.apply(success.clone(), &config);
        assert_eq!(state.status, HealthStatus::Down);
        state.apply(success, &config);
        assert_eq!(state.status, HealthStatus::Up);

        let mut invalid = config.clone();
        invalid.failure_threshold = 0;
        assert_eq!(
            invalid.validate().unwrap_err().code(),
            "service_invalid_field"
        );
        invalid = config.clone();
        invalid.timeout_ms = invalid.interval_ms + 1;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn tcp_and_http_probes_are_bounded_and_typed() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut request = [0u8; 512];
                let _ = stream.read(&mut request);
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            }
        });
        let config = HealthCheckConfig {
            check_id: "http-1".to_owned(),
            service_id: "svc-1".to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
            kind: HealthCheckKind::Http {
                path: "/health".to_owned(),
                expected_status: 200,
            },
            interval_ms: 1_000,
            timeout_ms: 500,
            failure_threshold: 2,
            recovery_threshold: 1,
        };
        let outcome = probe(&config);
        assert!(outcome.success, "{outcome:?}");
        assert_eq!(outcome.status_code, Some(200));
        server.join().expect("server");

        let tcp = HealthCheckConfig {
            kind: HealthCheckKind::Tcp,
            port,
            ..config
        };
        let outcome = probe(&tcp);
        assert!(!outcome.success);
        assert_eq!(outcome.error_code.as_deref(), Some("connect_failed"));

        let mut bad = tcp.clone();
        bad.port = 0;
        assert_eq!(bad.validate().unwrap_err().code(), "service_invalid_field");
    }

    #[test]
    fn the_inventory_output_is_bounded() {
        let (_dir, config) = fixture();
        let inventory = discover(&config).expect("discover");
        let bytes = inventory.to_json_bounded().expect("bounded");
        assert!(!bytes.is_empty());
        assert!(bytes.len() <= MAX_OUTPUT_BYTES);
        let decoded: ServiceInventory = serde_json::from_slice(&bytes).expect("round trip");
        assert_eq!(decoded, inventory);
    }

    #[test]
    fn cgroup_limits_and_throttling_are_bounded_and_optional() {
        let (dir, mut config) = fixture();
        config.cgroup_root = dir.0.join("cgroup");
        let cgroup_root = config.cgroup_root.clone();
        let unit = cgroup_root.join("system.slice/worker.service");
        std::fs::create_dir_all(&unit).expect("cgroup dir");
        std::fs::write(unit.join("memory.max"), b"1073741824\n").expect("memory");
        std::fs::write(unit.join("cpu.max"), b"50000 100000\n").expect("cpu");
        std::fs::write(
            unit.join("cpu.stat"),
            b"nr_periods 10\nnr_throttled 7\nthrottled_usec 1234\n",
        )
        .expect("cpu stat");
        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .instances
            .iter()
            .find(|instance| instance.service_id == "unit:worker")
            .expect("worker");
        let limits = worker.cgroup_limits.as_ref().expect("limits");
        assert_eq!(limits.memory_max_bytes, Some(1_073_741_824));
        assert_eq!(limits.cpu_max_quota_us, Some(50_000));
        assert_eq!(limits.cpu_max_period_us, Some(100_000));
        assert_eq!(limits.cpu_nr_throttled, Some(7));
        assert_eq!(limits.cpu_throttled_us, Some(1_234));

        std::fs::write(unit.join("memory.max"), b"max\n").expect("memory");
        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .instances
            .iter()
            .find(|instance| instance.service_id == "unit:worker")
            .expect("worker");
        assert_eq!(
            worker
                .cgroup_limits
                .as_ref()
                .expect("limits")
                .memory_max_bytes,
            None
        );

        config.collect_cgroup_limits = false;
        let inventory = discover(&config).expect("discover");
        assert!(
            inventory
                .instances
                .iter()
                .all(|instance| instance.cgroup_limits.is_none())
        );
    }
    #[test]
    fn listening_ports_and_io_are_attributed_to_instances() {
        let (dir, mut config) = fixture();
        let root = dir.proc_root();
        std::fs::create_dir_all(root.join("net")).expect("net dir");
        std::fs::write(
            root.join("net/tcp"),
            "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12345 1 0 0 10 0\n   1: 0100007F:0050 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 99999 1 0 0 10 0\n",
        )
        .expect("tcp");
        std::fs::write(
            root.join("10/io"),
            "rchar: 1\nwchar: 2\nsyscr: 3\nsyscw: 4\nread_bytes: 111\nwrite_bytes: 222\n",
        )
        .expect("io");
        std::os::unix::fs::symlink("socket:[12345]", root.join("10/fd/9")).expect("socket fd");

        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .instances
            .iter()
            .find(|instance| instance.pid == 10)
            .expect("pid 10");
        assert_eq!(worker.listening_ports, vec![8080]);
        assert_eq!(worker.io_read_bytes, 111);
        assert_eq!(worker.io_write_bytes, 222);

        config.collect_ports = false;
        config.collect_io = false;
        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .instances
            .iter()
            .find(|instance| instance.pid == 10)
            .expect("pid 10");
        assert!(worker.listening_ports.is_empty());
        assert_eq!(worker.io_read_bytes, 0);
    }

    #[test]
    fn pressure_is_read_from_the_instance_cgroup() {
        let (dir, mut config) = fixture();
        config.cgroup_root = dir.0.join("cgroup");
        let unit = config.cgroup_root.join("system.slice/worker.service");
        std::fs::create_dir_all(&unit).expect("cgroup");
        std::fs::write(
            unit.join("cpu.pressure"),
            "some avg10=1.25 avg60=0.50 avg300=0.10 total=5\n",
        )
        .expect("cpu pressure");
        std::fs::write(
            unit.join("memory.pressure"),
            "some avg10=2.50 avg60=0.25 avg300=0.05 total=9\n",
        )
        .expect("mem pressure");
        std::fs::write(
            unit.join("io.pressure"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )
        .expect("io pressure");

        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .instances
            .iter()
            .find(|instance| instance.pid == 10)
            .expect("pid 10");
        let pressure = worker.pressure.as_ref().expect("pressure");
        assert_eq!(pressure.cpu_some_avg10, Some(1.25));
        assert_eq!(pressure.memory_some_avg10, Some(2.50));
        assert_eq!(pressure.io_some_avg10, Some(0.0));

        config.collect_pressure = false;
        let inventory = discover(&config).expect("discover");
        assert!(
            inventory
                .instances
                .iter()
                .all(|instance| instance.pressure.is_none())
        );
    }

    #[test]
    fn systemd_units_are_enumerated_and_correlated() {
        let (dir, mut config) = fixture();
        let units = dir.0.join("units");
        std::fs::create_dir_all(&units).expect("units");
        std::fs::write(
            units.join("worker.service"),
            "[Unit]\nDescription=Example worker\n\n[Service]\nExecStart=/usr/bin/worker\n",
        )
        .expect("unit");
        std::fs::write(units.join("idle.service"), "[Unit]\nDescription=Idle\n").expect("unit");
        config.systemd_unit_roots = vec![units];

        let inventory = discover(&config).expect("discover");
        let worker = inventory
            .systemd_units
            .iter()
            .find(|unit| unit.unit == "worker.service")
            .expect("worker unit");
        assert_eq!(worker.description, "Example worker");
        assert_eq!(worker.state, "active");
        assert_eq!(worker.instances, 2);
        let idle = inventory
            .systemd_units
            .iter()
            .find(|unit| unit.unit == "idle.service")
            .expect("idle unit");
        assert_eq!(idle.state, "inactive");
        assert_eq!(idle.instances, 0);
    }

    #[test]
    fn containers_are_discovered_over_a_unix_socket() {
        use std::io::{Read as _, Write as _};
        use std::os::unix::net::UnixListener;

        let (dir, mut config) = fixture();
        let socket = dir.0.join("containers.sock");
        let listener = UnixListener::bind(&socket).expect("bind");
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut request = [0u8; 512];
            let _ = stream.read(&mut request);
            let body = r#"[
                {"Id":"0123456789abcdef0123456789abcdef","Names":["/payments"],"Image":"example/payments:1","State":"running"},
                {"Id":"bad","Names":["/ignored"],"Image":"x","State":"running"}
            ]"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).expect("write");
        });
        config.container_socket = Some(socket);
        let inventory = discover(&config).expect("discover");
        server.join().expect("server");
        assert_eq!(inventory.containers.len(), 1);
        let container = &inventory.containers[0];
        assert_eq!(container.container_id, "0123456789ab");
        assert_eq!(container.service_id, "container:0123456789ab");
        assert_eq!(container.name, "payments");
        assert_eq!(container.image, "example/payments:1");
        assert_eq!(container.state, "running");
    }

    #[test]
    fn manual_service_registration_is_validated_and_merged() {
        let (dir, mut config) = fixture();
        let path = dir.0.join("manual.json");
        std::fs::write(
            &path,
            r#"{"schema_version":1,"services":[
                {"service_id":"logical:payments","display_name":"Payments","description":"Logical group"},
                {"service_id":"logical:search","display_name":"Search"}
            ]}"#,
        )
        .expect("manual");
        config.manual_services_path = Some(path.clone());
        let inventory = discover(&config).expect("discover");
        assert_eq!(inventory.registered_services.len(), 2);
        assert_eq!(
            inventory.registered_services[0].service_id,
            "logical:payments"
        );
        assert_eq!(
            inventory.registered_services[0].description,
            "Logical group"
        );

        std::fs::write(
            &path,
            r#"{"schema_version":1,"services":[
                {"service_id":"logical:payments","display_name":"Payments"},
                {"service_id":"logical:payments","display_name":"Duplicate"}
            ]}"#,
        )
        .expect("manual");
        assert!(matches!(discover(&config), Err(ServiceError::Invalid)));
    }

    #[test]
    fn monitor_runs_bounded_cycles_and_health_checks() {
        use std::net::TcpListener;

        let (dir, config) = fixture();
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let port = listener.local_addr().expect("addr").port();
        let health = HealthCheckConfig {
            check_id: "worker-tcp".to_owned(),
            service_id: "unit:worker".to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
            kind: HealthCheckKind::Tcp,
            interval_ms: 1_000,
            timeout_ms: 500,
            failure_threshold: 1,
            recovery_threshold: 1,
        };
        let options = MonitorOptions {
            discovery: config,
            interval_ms: 1_000,
            health_checks: vec![health],
            max_health_checks: 4,
            log_sources: Vec::new(),
        };
        let mut monitor = ServiceMonitor::new(options).expect("monitor");
        let ticks = monitor.run_bounded(2).expect("ticks");
        assert_eq!(ticks.len(), 2);
        assert_eq!(monitor.cycles(), 2);
        assert_eq!(ticks[0].inventory.instances.len(), 4);
        assert!(!ticks[0].samples.is_empty());
        assert!(!ticks[0].changes.is_empty());
        assert_eq!(ticks[0].health.len(), 1);
        assert_eq!(ticks[0].health[0].state.status, HealthStatus::Up);
        assert_eq!(
            monitor.health_state("worker-tcp").expect("state").status,
            HealthStatus::Up
        );
        drop(listener);
        let _ = dir;
    }
    #[test]
    fn dns_probe_checks_resolution_and_expected_address() {
        let config = HealthCheckConfig {
            check_id: "dns".to_owned(),
            service_id: "unit:worker".to_owned(),
            host: "localhost".to_owned(),
            port: 80,
            kind: HealthCheckKind::Dns {
                expected_ip: Some("127.0.0.1".to_owned()),
            },
            interval_ms: 1_000,
            timeout_ms: 500,
            failure_threshold: 1,
            recovery_threshold: 1,
        };
        assert!(probe(&config).success);
        let config = HealthCheckConfig {
            kind: HealthCheckKind::Dns {
                expected_ip: Some("192.0.2.1".to_owned()),
            },
            ..config
        };
        let outcome = probe(&config);
        assert!(!outcome.success);
        assert_eq!(
            outcome.error_code.as_deref(),
            Some("dns_unexpected_address")
        );
    }

    #[test]
    fn https_probe_verifies_a_pinned_certificate() {
        use rcgen::generate_simple_self_signed;
        use rustls::ServerConfig;
        use rustls::pki_types::PrivatePkcs8KeyDer;
        use std::io::Write as _;
        use std::net::TcpListener;

        let certified = generate_simple_self_signed(vec!["localhost".to_owned()]).expect("cert");
        let certificate = certified.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let server_config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key.into())
            .expect("server config");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let connection =
                rustls::ServerConnection::new(Arc::new(server_config)).expect("connection");
            let mut tls = rustls::StreamOwned::new(connection, stream);
            let mut buffer = [0u8; 1024];
            let _ = tls.read(&mut buffer);
            tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .expect("write");
        });

        let config = HealthCheckConfig {
            check_id: "https".to_owned(),
            service_id: "unit:worker".to_owned(),
            host: "localhost".to_owned(),
            port,
            kind: HealthCheckKind::Https {
                path: "/health".to_owned(),
                expected_status: 200,
            },
            interval_ms: 3_000,
            timeout_ms: 2_000,
            failure_threshold: 1,
            recovery_threshold: 1,
        };
        let mut roots = RootCertStore::empty();
        roots.add(certificate).expect("root");
        let outcome = probe_with_roots(&config, Some(roots));
        assert!(outcome.success, "{outcome:?}");
        assert_eq!(outcome.status_code, Some(200));
        server.join().expect("server");

        // Without the pinned root, verification fails closed.
        let outcome = probe_with_roots(&config, Some(RootCertStore::empty()));
        assert!(!outcome.success);
    }

    fn probe_config(kind: HealthCheckKind, port: u16) -> HealthCheckConfig {
        HealthCheckConfig {
            check_id: "db".to_owned(),
            service_id: "unit:worker".to_owned(),
            host: "127.0.0.1".to_owned(),
            port,
            kind,
            interval_ms: 3_000,
            timeout_ms: 2_000,
            failure_threshold: 1,
            recovery_threshold: 1,
        }
    }

    #[test]
    fn mysql_and_redis_probes_check_the_protocol_greeting() {
        use std::io::{Read as _, Write as _};
        use std::net::TcpListener;

        // MySQL sends a handshake v10 greeting first.
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let mysql = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let _ = stream.write_all(&[
                0x4a, 0x00, 0x00, 0x00, 0x0a, b'8', b'.', b'0', b'.', b'0', 0x00,
            ]);
        });
        let outcome = probe(&probe_config(HealthCheckKind::Mysql, port));
        assert!(outcome.success, "{outcome:?}");
        mysql.join().expect("mysql");

        // Redis answers PING with +PONG.
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let redis = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut request = [0u8; 32];
            let read = stream.read(&mut request).expect("read");
            assert_eq!(&request[..read], b"*1\r\n$4\r\nPING\r\n");
            stream.write_all(b"+PONG\r\n").expect("write");
        });
        let outcome = probe(&probe_config(HealthCheckKind::Redis, port));
        assert!(outcome.success, "{outcome:?}");
        redis.join().expect("redis");

        // Wrong protocol answers are failures, not successes.
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let wrong = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n");
        });
        let outcome = probe(&probe_config(HealthCheckKind::Mysql, port));
        assert!(!outcome.success);
        assert_eq!(
            outcome.error_code.as_deref(),
            Some("mysql_greeting_invalid")
        );
        wrong.join().expect("wrong");

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let rejected = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut request = [0u8; 32];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(b"-NOAUTH Authentication required.\r\n");
        });
        let outcome = probe(&probe_config(HealthCheckKind::Redis, port));
        assert!(!outcome.success);
        assert_eq!(
            outcome.error_code.as_deref(),
            Some("redis_unexpected_response")
        );
        rejected.join().expect("rejected");
    }
}
