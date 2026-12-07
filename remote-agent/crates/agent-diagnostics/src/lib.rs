//! Bounded, read-only Linux host diagnostics.
//!
//! Collectors use `/proc` and `statvfs` directly. They never invoke a shell,
//! accept a command, or expose arbitrary paths. Every list is capped and every
//! file read has a byte bound.

use std::ffi::CString;
use std::fs::File;
use std::io::Read;

use agent_protocol::{ErrorCode, OperationError, OperationId};
use serde::Serialize;

const MAX_TELEMETRY_BYTES: u64 = 64 * 1024;
const MAX_LIST_ITEMS: usize = 32;

#[derive(Debug, thiserror::Error)]
pub enum DiagnosticError {
    #[error("telemetry source is unavailable")]
    Unavailable,
    #[error("telemetry source exceeds the read bound")]
    TooLarge,
    #[error("telemetry source could not be parsed")]
    Invalid,
    #[error("operation is not supported by this diagnostics backend")]
    Unsupported,
}

impl From<DiagnosticError> for OperationError {
    fn from(error: DiagnosticError) -> Self {
        match error {
            DiagnosticError::Unavailable | DiagnosticError::Invalid => Self::new(
                ErrorCode::ExecutionError,
                "host telemetry could not be read",
            ),
            DiagnosticError::TooLarge => Self::new(
                ErrorCode::ExecutionError,
                "host telemetry exceeded the read bound",
            ),
            DiagnosticError::Unsupported => {
                Self::new(ErrorCode::UnknownOperation, "operation is not supported")
            }
        }
    }
}

pub trait Diagnostics: Send + Sync {
    fn collect(&self, operation: OperationId) -> Result<serde_json::Value, DiagnosticError>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemDiagnostics;

impl Diagnostics for SystemDiagnostics {
    fn collect(&self, operation: OperationId) -> Result<serde_json::Value, DiagnosticError> {
        let value =
            match operation {
                OperationId::HostCpuInspect => serde_json::to_value(read_cpu_snapshot()?)
                    .map_err(|_| DiagnosticError::Invalid)?,
                OperationId::HostMemoryInspect => {
                    serde_json::to_value(parse_meminfo(&read_bounded("/proc/meminfo")?)?)
                        .map_err(|_| DiagnosticError::Invalid)?
                }
                OperationId::HostDiskInspect => serde_json::to_value(read_disk_usage("/")?)
                    .map_err(|_| DiagnosticError::Invalid)?,
                OperationId::HostFilesystemInspect => {
                    serde_json::to_value(parse_mounts(&read_bounded("/proc/mounts")?)?)
                        .map_err(|_| DiagnosticError::Invalid)?
                }
                OperationId::HostNetworkInspect => {
                    serde_json::to_value(parse_net_dev(&read_bounded("/proc/net/dev")?)?)
                        .map_err(|_| DiagnosticError::Invalid)?
                }
                OperationId::HostUptimeInspect => {
                    serde_json::to_value(parse_uptime(&read_bounded("/proc/uptime")?)?)
                        .map_err(|_| DiagnosticError::Invalid)?
                }
                // Mutating operations belong to the privileged helper. The
                // unprivileged runtime never executes them.
                OperationId::ServiceRestart => return Err(DiagnosticError::Unsupported),
            };
        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CpuSnapshot {
    pub logical_cpus: usize,
    pub load_1m: f64,
    pub load_5m: f64,
    pub load_15m: f64,
    pub runnable_tasks: u64,
    pub total_tasks: u64,
    pub last_pid: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MemorySnapshot {
    pub total_kib: u64,
    pub free_kib: u64,
    pub available_kib: u64,
    pub buffers_kib: u64,
    pub cached_kib: u64,
    pub swap_total_kib: u64,
    pub swap_free_kib: u64,
    pub used_kib: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DiskSnapshot {
    pub path: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub available_bytes: u64,
    pub used_bytes: u64,
    pub used_percent: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MountSnapshot {
    pub device: String,
    pub mount_point: String,
    pub filesystem: String,
    pub options: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MountsSnapshot {
    pub mounts: Vec<MountSnapshot>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NetworkInterfaceSnapshot {
    pub interface: String,
    pub rx_bytes: u64,
    pub rx_packets: u64,
    pub rx_errors: u64,
    pub rx_dropped: u64,
    pub tx_bytes: u64,
    pub tx_packets: u64,
    pub tx_errors: u64,
    pub tx_dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct NetworkSnapshot {
    pub interfaces: Vec<NetworkInterfaceSnapshot>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct UptimeSnapshot {
    pub uptime_seconds: f64,
    pub idle_seconds: f64,
}

fn read_bounded(path: &str) -> Result<String, DiagnosticError> {
    let mut file = File::open(path).map_err(|_| DiagnosticError::Unavailable)?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_TELEMETRY_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| DiagnosticError::Unavailable)?;
    if bytes.len() as u64 > MAX_TELEMETRY_BYTES {
        return Err(DiagnosticError::TooLarge);
    }
    String::from_utf8(bytes).map_err(|_| DiagnosticError::Invalid)
}

fn read_cpu_snapshot() -> Result<CpuSnapshot, DiagnosticError> {
    let load = parse_loadavg(&read_bounded("/proc/loadavg")?)?;
    let logical_cpus = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1);
    Ok(CpuSnapshot {
        logical_cpus,
        load_1m: load.load_1m,
        load_5m: load.load_5m,
        load_15m: load.load_15m,
        runnable_tasks: load.runnable_tasks,
        total_tasks: load.total_tasks,
        last_pid: load.last_pid,
    })
}

struct LoadAverage {
    load_1m: f64,
    load_5m: f64,
    load_15m: f64,
    runnable_tasks: u64,
    total_tasks: u64,
    last_pid: u64,
}

fn parse_loadavg(text: &str) -> Result<LoadAverage, DiagnosticError> {
    let fields: Vec<&str> = text.split_whitespace().collect();
    if fields.len() < 5 {
        return Err(DiagnosticError::Invalid);
    }
    let load_1m = fields[0].parse().map_err(|_| DiagnosticError::Invalid)?;
    let load_5m = fields[1].parse().map_err(|_| DiagnosticError::Invalid)?;
    let load_15m = fields[2].parse().map_err(|_| DiagnosticError::Invalid)?;
    let (runnable, total) = fields[3].split_once('/').ok_or(DiagnosticError::Invalid)?;
    let runnable_tasks = runnable.parse().map_err(|_| DiagnosticError::Invalid)?;
    let total_tasks = total.parse().map_err(|_| DiagnosticError::Invalid)?;
    let last_pid = fields[4].parse().map_err(|_| DiagnosticError::Invalid)?;
    Ok(LoadAverage {
        load_1m,
        load_5m,
        load_15m,
        runnable_tasks,
        total_tasks,
        last_pid,
    })
}

fn parse_meminfo(text: &str) -> Result<MemorySnapshot, DiagnosticError> {
    let mut values = std::collections::BTreeMap::new();
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(value) = rest.split_whitespace().next() else {
            continue;
        };
        if let Ok(parsed) = value.parse::<u64>() {
            values.insert(key.trim(), parsed);
        }
    }
    let total_kib = *values.get("MemTotal").ok_or(DiagnosticError::Invalid)?;
    let free_kib = *values.get("MemFree").unwrap_or(&0);
    let available_kib = *values.get("MemAvailable").unwrap_or(&free_kib);
    let buffers_kib = *values.get("Buffers").unwrap_or(&0);
    let cached_kib = *values.get("Cached").unwrap_or(&0);
    let swap_total_kib = *values.get("SwapTotal").unwrap_or(&0);
    let swap_free_kib = *values.get("SwapFree").unwrap_or(&0);
    Ok(MemorySnapshot {
        total_kib,
        free_kib,
        available_kib,
        buffers_kib,
        cached_kib,
        swap_total_kib,
        swap_free_kib,
        used_kib: total_kib.saturating_sub(available_kib),
    })
}

fn parse_uptime(text: &str) -> Result<UptimeSnapshot, DiagnosticError> {
    let fields: Vec<&str> = text.split_whitespace().collect();
    if fields.len() < 2 {
        return Err(DiagnosticError::Invalid);
    }
    Ok(UptimeSnapshot {
        uptime_seconds: fields[0].parse().map_err(|_| DiagnosticError::Invalid)?,
        idle_seconds: fields[1].parse().map_err(|_| DiagnosticError::Invalid)?,
    })
}

fn parse_mounts(text: &str) -> Result<MountsSnapshot, DiagnosticError> {
    let mut mounts = Vec::new();
    let mut truncated = false;
    for line in text.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 4 {
            continue;
        }
        if mounts.len() == MAX_LIST_ITEMS {
            truncated = true;
            break;
        }
        mounts.push(MountSnapshot {
            device: unescape_mount_field(fields[0]),
            mount_point: unescape_mount_field(fields[1]),
            filesystem: fields[2].to_owned(),
            options: fields[3].to_owned(),
        });
    }
    Ok(MountsSnapshot { mounts, truncated })
}

fn unescape_mount_field(value: &str) -> String {
    value
        .replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
}

fn parse_net_dev(text: &str) -> Result<NetworkSnapshot, DiagnosticError> {
    let mut interfaces = Vec::new();
    let mut truncated = false;
    for line in text.lines().skip(2) {
        let Some((name, rest)) = line.split_once(':') else {
            continue;
        };
        let fields: Vec<&str> = rest.split_whitespace().collect();
        if fields.len() < 16 {
            continue;
        }
        if interfaces.len() == MAX_LIST_ITEMS {
            truncated = true;
            break;
        }
        let number = |index: usize| -> Result<u64, DiagnosticError> {
            fields[index].parse().map_err(|_| DiagnosticError::Invalid)
        };
        interfaces.push(NetworkInterfaceSnapshot {
            interface: name.trim().to_owned(),
            rx_bytes: number(0)?,
            rx_packets: number(1)?,
            rx_errors: number(2)?,
            rx_dropped: number(3)?,
            tx_bytes: number(8)?,
            tx_packets: number(9)?,
            tx_errors: number(10)?,
            tx_dropped: number(11)?,
        });
    }
    Ok(NetworkSnapshot {
        interfaces,
        truncated,
    })
}

fn read_disk_usage(path: &str) -> Result<DiskSnapshot, DiagnosticError> {
    let c_path = CString::new(path).map_err(|_| DiagnosticError::Invalid)?;
    // SAFETY: `statvfs` writes into a zeroed, correctly sized libc struct. The
    // path is a NUL-terminated CString owned by this function for the call.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let result = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if result != 0 {
        return Err(DiagnosticError::Unavailable);
    }
    let block_size = stat.f_frsize as u64;
    let total_bytes = (stat.f_blocks as u64).saturating_mul(block_size);
    let free_bytes = (stat.f_bfree as u64).saturating_mul(block_size);
    let available_bytes = (stat.f_bavail as u64).saturating_mul(block_size);
    let used_bytes = total_bytes.saturating_sub(free_bytes);
    let used_percent = if total_bytes == 0 {
        0.0
    } else {
        (used_bytes as f64 / total_bytes as f64) * 100.0
    };
    Ok(DiskSnapshot {
        path: path.to_owned(),
        total_bytes,
        free_bytes,
        available_bytes,
        used_bytes,
        used_percent,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_meminfo_and_computes_used_memory() {
        let snapshot = parse_meminfo(
            "MemTotal:       16384000 kB\n\
             MemFree:         1000000 kB\n\
             MemAvailable:    8000000 kB\n\
             Buffers:          200000 kB\n\
             Cached:          4000000 kB\n\
             SwapTotal:       2000000 kB\n\
             SwapFree:        1500000 kB\n",
        )
        .expect("meminfo");
        assert_eq!(snapshot.total_kib, 16_384_000);
        assert_eq!(snapshot.available_kib, 8_000_000);
        assert_eq!(snapshot.used_kib, 8_384_000);
        assert_eq!(snapshot.swap_free_kib, 1_500_000);
    }

    #[test]
    fn rejects_meminfo_without_total() {
        assert!(parse_meminfo("MemFree: 1 kB\n").is_err());
    }

    #[test]
    fn parses_load_average() {
        let load = parse_loadavg("0.50 0.40 0.30 2/345 6789\n").expect("loadavg");
        assert_eq!(load.load_1m, 0.50);
        assert_eq!(load.runnable_tasks, 2);
        assert_eq!(load.total_tasks, 345);
        assert_eq!(load.last_pid, 6789);
    }

    #[test]
    fn parses_uptime() {
        let uptime = parse_uptime("12345.67 98765.43\n").expect("uptime");
        assert_eq!(uptime.uptime_seconds, 12_345.67);
        assert_eq!(uptime.idle_seconds, 98_765.43);
    }

    #[test]
    fn parses_mounts_and_unescapes_spaces() {
        let snapshot = parse_mounts(
            "/dev/disk\\040one /mnt/a ext4 rw,relatime 0 0\n\
             tmpfs /tmp tmpfs rw,nosuid 0 0\n",
        )
        .expect("mounts");
        assert_eq!(snapshot.mounts.len(), 2);
        assert_eq!(snapshot.mounts[0].device, "/dev/disk one");
        assert_eq!(snapshot.mounts[1].mount_point, "/tmp");
        assert!(!snapshot.truncated);
    }

    #[test]
    fn mount_list_is_bounded() {
        let text = (0..40)
            .map(|index| format!("/dev/sd{index} /mnt/{index} ext4 rw 0 0\n"))
            .collect::<String>();
        let snapshot = parse_mounts(&text).expect("mounts");
        assert_eq!(snapshot.mounts.len(), MAX_LIST_ITEMS);
        assert!(snapshot.truncated);
    }

    #[test]
    fn parses_network_counters() {
        let snapshot = parse_net_dev(
            "Inter-|   Receive                                                |  Transmit\n\
             face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n\
             eth0: 1000 10 1 2 0 0 0 0 2000 20 3 4 0 0 0 0\n",
        )
        .expect("netdev");
        assert_eq!(snapshot.interfaces.len(), 1);
        let interface = &snapshot.interfaces[0];
        assert_eq!(interface.interface, "eth0");
        assert_eq!(interface.rx_bytes, 1000);
        assert_eq!(interface.rx_dropped, 2);
        assert_eq!(interface.tx_bytes, 2000);
        assert_eq!(interface.tx_dropped, 4);
    }

    #[test]
    fn system_diagnostics_collects_every_registered_operation() {
        let diagnostics = SystemDiagnostics;
        for operation in OperationId::ALL {
            let value = diagnostics.collect(operation).expect("host telemetry");
            assert!(value.is_object(), "{operation} must return an object");
        }
    }
}
