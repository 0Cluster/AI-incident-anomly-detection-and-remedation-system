//! Process sandbox for the privileged helper: capabilities, Landlock, seccomp.
//!
//! The order is deliberate: drop capabilities and set `no_new_privs`, restrict
//! the filesystem with Landlock, then install a seccomp allowlist. Seccomp is
//! last because it also blocks the syscalls used to weaken the sandbox.
//!
//! This is a defense-in-depth layer, not a proof of privilege separation. It
//! must be combined with a correct peer check and grant verification, and it
//! has only been exercised unprivileged (see the `sandbox-check` mode), not in
//! a host-root installation.

use std::path::{Path, PathBuf};

pub const MAX_READ_PATHS: usize = 16;
pub const MAX_EXEC_PATHS: usize = 4;
pub const MAX_PATH_CHARS: usize = 4_096;

#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error("sandbox is unsupported here: {0}")]
    Unsupported(&'static str),
    #[error("sandbox syscall {0} failed with errno {1}")]
    Syscall(&'static str, i32),
    #[error("sandbox configuration is invalid: {0}")]
    InvalidConfig(&'static str),
}

impl SandboxError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unsupported(_) => "sandbox_unsupported",
            Self::Syscall(_, _) => "sandbox_syscall_failed",
            Self::InvalidConfig(_) => "sandbox_config_invalid",
        }
    }
}

/// Filesystem paths the sandboxed process may read. Writes are never allowed.
/// A service-control profile additionally allows execute on fixed paths and
/// intentionally omits the read-only seccomp filter because it must spawn the
/// configured `systemctl` binary. It still runs with `no_new_privs`, dropped
/// capabilities, and Landlock filesystem confinement.
#[derive(Debug, Clone, Default)]
pub struct SandboxConfig {
    read_paths: Vec<PathBuf>,
    exec_paths: Vec<PathBuf>,
    allow_spawn: bool,
}

impl SandboxConfig {
    pub fn new(read_paths: impl IntoIterator<Item = PathBuf>) -> Result<Self, SandboxError> {
        Self::build(read_paths, Vec::new(), false)
    }

    /// Profile for the narrow `service.restart` helper operation. Reads are
    /// limited to the fixed service-control paths; execute is limited to the
    /// configured `systemctl` binary and its ELF interpreter. Process creation
    /// is permitted because the operation is implemented by executing that
    /// fixed binary directly.
    pub fn service_control(
        systemctl: impl Into<PathBuf>,
        read_paths: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Self, SandboxError> {
        let systemctl = systemctl.into();
        let interpreter = elf_interpreter(&systemctl)?;
        Self::build(read_paths, vec![systemctl, interpreter], true)
    }

    fn build(
        read_paths: impl IntoIterator<Item = PathBuf>,
        exec_paths: Vec<PathBuf>,
        allow_spawn: bool,
    ) -> Result<Self, SandboxError> {
        let read_paths: Vec<PathBuf> = read_paths.into_iter().collect();
        if read_paths.is_empty() || read_paths.len() > MAX_READ_PATHS {
            return Err(SandboxError::InvalidConfig("read_paths"));
        }
        if exec_paths.len() > MAX_EXEC_PATHS {
            return Err(SandboxError::InvalidConfig("exec_paths"));
        }
        for path in read_paths.iter().chain(exec_paths.iter()) {
            let text = path.to_string_lossy();
            if !path.is_absolute()
                || text.chars().count() > MAX_PATH_CHARS
                || text.chars().any(|character| character == '\0')
            {
                return Err(SandboxError::InvalidConfig("path"));
            }
        }
        Ok(Self {
            read_paths,
            exec_paths,
            allow_spawn,
        })
    }

    pub fn read_paths(&self) -> &[PathBuf] {
        &self.read_paths
    }

    pub fn exec_paths(&self) -> &[PathBuf] {
        &self.exec_paths
    }

    pub fn allows_spawn(&self) -> bool {
        self.allow_spawn
    }
}

/// Largest ELF header region read before seeking to the interpreter string.
const MAX_ELF_HEADER_BYTES: usize = 64 * 1024;
/// Bound on a PT_INTERP string.
const MAX_INTERPRETER_BYTES: u64 = 4 * 1024;

/// Read the ELF `PT_INTERP` path of a binary.
///
/// Executing a dynamically linked binary also executes its interpreter, so
/// Landlock must grant `EXECUTE` on that exact path too. Only a regular ELF
/// file with one bounded interpreter string is accepted; scripts are rejected.
fn elf_interpreter(path: &Path) -> Result<PathBuf, SandboxError> {
    use std::io::{Read as _, Seek as _, SeekFrom};

    let mut file =
        std::fs::File::open(path).map_err(|_| SandboxError::InvalidConfig("exec_path"))?;
    let mut header = vec![0u8; MAX_ELF_HEADER_BYTES];
    let read = file
        .read(&mut header)
        .map_err(|_| SandboxError::InvalidConfig("exec_path"))?;
    let bytes = &header[..read];
    if bytes.len() < 52 || &bytes[0..4] != b"\x7fELF" {
        return Err(SandboxError::Unsupported("elf_required"));
    }
    let class = bytes[4];
    let endian = bytes[5];
    let read_u16 = |offset: usize| -> Option<u16> {
        let raw = bytes.get(offset..offset + 2)?;
        Some(match endian {
            1 => u16::from_le_bytes([raw[0], raw[1]]),
            2 => u16::from_be_bytes([raw[0], raw[1]]),
            _ => return None,
        })
    };
    let read_u32 = |offset: usize| -> Option<u32> {
        let raw = bytes.get(offset..offset + 4)?;
        let array = [raw[0], raw[1], raw[2], raw[3]];
        Some(match endian {
            1 => u32::from_le_bytes(array),
            2 => u32::from_be_bytes(array),
            _ => return None,
        })
    };
    let read_u64 = |offset: usize| -> Option<u64> {
        let raw = bytes.get(offset..offset + 8)?;
        let mut array = [0u8; 8];
        array.copy_from_slice(raw);
        Some(match endian {
            1 => u64::from_le_bytes(array),
            2 => u64::from_be_bytes(array),
            _ => return None,
        })
    };
    let (program_offset, entry_size, entry_count) = match class {
        2 => (
            read_u64(32).ok_or(SandboxError::Unsupported("elf"))?,
            read_u16(54).ok_or(SandboxError::Unsupported("elf"))?,
            read_u16(56).ok_or(SandboxError::Unsupported("elf"))?,
        ),
        1 => (
            u64::from(read_u32(28).ok_or(SandboxError::Unsupported("elf"))?),
            read_u16(42).ok_or(SandboxError::Unsupported("elf"))?,
            read_u16(44).ok_or(SandboxError::Unsupported("elf"))?,
        ),
        _ => return Err(SandboxError::Unsupported("elf")),
    };
    if entry_count == 0 || entry_count > 128 || !(32..=128).contains(&entry_size) {
        return Err(SandboxError::Unsupported("elf"));
    }
    for index in 0..u64::from(entry_count) {
        let base = program_offset
            .checked_add(index.saturating_mul(u64::from(entry_size)))
            .ok_or(SandboxError::Unsupported("elf"))? as usize;
        let kind = read_u32(base).ok_or(SandboxError::Unsupported("elf"))?;
        if kind != 3 {
            continue;
        }
        let (offset, size) = match class {
            2 => (
                read_u64(base + 8).ok_or(SandboxError::Unsupported("elf"))?,
                read_u64(base + 32).ok_or(SandboxError::Unsupported("elf"))?,
            ),
            _ => (
                u64::from(read_u32(base + 4).ok_or(SandboxError::Unsupported("elf"))?),
                u64::from(read_u32(base + 16).ok_or(SandboxError::Unsupported("elf"))?),
            ),
        };
        if size == 0 || size > MAX_INTERPRETER_BYTES {
            return Err(SandboxError::Unsupported("elf_interpreter"));
        }
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| SandboxError::InvalidConfig("exec_path"))?;
        let mut raw = vec![0u8; size as usize];
        file.read_exact(&mut raw)
            .map_err(|_| SandboxError::InvalidConfig("exec_path"))?;
        let end = raw.iter().position(|byte| *byte == 0).unwrap_or(raw.len());
        let text = std::str::from_utf8(&raw[..end])
            .map_err(|_| SandboxError::Unsupported("elf_interpreter"))?;
        if !text.starts_with('/')
            || text.len() > MAX_PATH_CHARS
            || text.chars().any(|character| character == '\0')
        {
            return Err(SandboxError::Unsupported("elf_interpreter"));
        }
        return Ok(PathBuf::from(text));
    }
    Err(SandboxError::Unsupported("elf_interpreter"))
}

/// What the sandbox actually enabled, for the audit record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SandboxReport {
    pub landlock_abi: u32,
    pub seccomp_installed: bool,
    pub capabilities_dropped: bool,
}

/// Apply the sandbox to the current process/thread. Irreversible.
pub fn apply(config: &SandboxConfig) -> Result<SandboxReport, SandboxError> {
    if !cfg!(target_os = "linux") {
        return Err(SandboxError::Unsupported("linux_required"));
    }
    drop_capabilities()?;
    // SAFETY: prctl with these arguments has no memory-safety preconditions.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(SandboxError::Syscall("prctl_no_new_privs", errno()));
    }
    let landlock_abi = apply_landlock(config)?;
    install_seccomp(if config.allows_spawn() {
        SeccompProfile::ServiceControl
    } else {
        SeccompProfile::ReadOnly
    })?;
    Ok(SandboxReport {
        landlock_abi,
        seccomp_installed: true,
        capabilities_dropped: true,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeccompProfile {
    /// No process creation, exec, or network.
    ReadOnly,
    /// The narrow `service.restart` profile: it can spawn the configured
    /// binary and speak to systemd over its Unix socket, nothing more.
    ServiceControl,
}

fn errno() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

fn drop_capabilities() -> Result<(), SandboxError> {
    #[repr(C)]
    struct CapHeader {
        version: u32,
        pid: i32,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CapData {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
    let header = CapHeader {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let data = [
        CapData {
            effective: 0,
            permitted: 0,
            inheritable: 0,
        },
        CapData {
            effective: 0,
            permitted: 0,
            inheritable: 0,
        },
    ];
    // SAFETY: both pointers refer to initialized, correctly sized structs.
    let result =
        unsafe { libc::syscall(libc::SYS_capset, std::ptr::from_ref(&header), data.as_ptr()) };
    if result != 0 {
        return Err(SandboxError::Syscall("capset", errno()));
    }
    Ok(())
}

#[repr(C)]
struct LandlockRulesetAttr {
    handled_access_fs: u64,
    handled_access_net: u64,
}

#[repr(C)]
struct LandlockPathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1 << 0;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;
const ACCESS_FS_EXECUTE: u64 = 1 << 0;
const ACCESS_FS_WRITE_FILE: u64 = 1 << 1;
const ACCESS_FS_READ_FILE: u64 = 1 << 2;
const ACCESS_FS_READ_DIR: u64 = 1 << 3;
const ACCESS_FS_REMOVE_DIR: u64 = 1 << 4;
const ACCESS_FS_REMOVE_FILE: u64 = 1 << 5;
const ACCESS_FS_MAKE_CHAR: u64 = 1 << 6;
const ACCESS_FS_MAKE_DIR: u64 = 1 << 7;
const ACCESS_FS_MAKE_REG: u64 = 1 << 8;
const ACCESS_FS_MAKE_SOCK: u64 = 1 << 9;
const ACCESS_FS_MAKE_FIFO: u64 = 1 << 10;
const ACCESS_FS_MAKE_BLOCK: u64 = 1 << 11;
const ACCESS_FS_MAKE_SYM: u64 = 1 << 12;
const ACCESS_FS_REFER: u64 = 1 << 13;
const ACCESS_FS_TRUNCATE: u64 = 1 << 14;
const ACCESS_NET_BIND_TCP: u64 = 1 << 0;
const ACCESS_NET_CONNECT_TCP: u64 = 1 << 1;

fn apply_landlock(config: &SandboxConfig) -> Result<u32, SandboxError> {
    // SAFETY: a null ruleset with a zero size is the documented ABI probe.
    let abi = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<LandlockRulesetAttr>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    if abi < 1 {
        return Err(SandboxError::Unsupported("landlock_unavailable"));
    }
    let abi = abi.min(u32::MAX as libc::c_long) as u32;

    // Handle everything the running kernel's ABI understands, so a path that
    // is not explicitly allowed can be neither read nor written.
    let mut handled = ACCESS_FS_EXECUTE
        | ACCESS_FS_WRITE_FILE
        | ACCESS_FS_READ_FILE
        | ACCESS_FS_READ_DIR
        | ACCESS_FS_REMOVE_DIR
        | ACCESS_FS_REMOVE_FILE
        | ACCESS_FS_MAKE_CHAR
        | ACCESS_FS_MAKE_DIR
        | ACCESS_FS_MAKE_REG
        | ACCESS_FS_MAKE_SOCK
        | ACCESS_FS_MAKE_FIFO
        | ACCESS_FS_MAKE_BLOCK
        | ACCESS_FS_MAKE_SYM;
    if abi >= 2 {
        handled |= ACCESS_FS_REFER;
    }
    if abi >= 3 {
        handled |= ACCESS_FS_TRUNCATE;
    }
    // ABI 4 adds TCP bind/connect. With no network rules, every TCP bind and
    // connect is denied; AF_UNIX sockets (systemd's private socket) remain
    // usable. Older kernels do not know the field, so only pass it when the
    // running ABI supports it.
    let attr = LandlockRulesetAttr {
        handled_access_fs: handled,
        handled_access_net: if abi >= 4 {
            ACCESS_NET_BIND_TCP | ACCESS_NET_CONNECT_TCP
        } else {
            0
        },
    };
    let attr_size = if abi >= 4 {
        std::mem::size_of::<LandlockRulesetAttr>()
    } else {
        std::mem::size_of::<u64>()
    };
    // SAFETY: the attribute is initialized and its size is passed exactly.
    let ruleset_fd = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::from_ref(&attr),
            attr_size,
            0u32,
        )
    };
    if ruleset_fd < 0 {
        return Err(SandboxError::Syscall("landlock_create_ruleset", errno()));
    }
    let ruleset_fd = ruleset_fd as i32;

    for path in config.read_paths() {
        // O_PATH opens the object itself without read permission checks.
        let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()) else {
            // SAFETY: closing an owned descriptor.
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::InvalidConfig("read_path"));
        };
        // SAFETY: c_path is NUL-terminated and the flags are valid.
        let path_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if path_fd < 0 {
            // SAFETY: closing an owned descriptor.
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::Syscall("open_read_path", errno()));
        }
        let rule = LandlockPathBeneathAttr {
            allowed_access: ACCESS_FS_READ_FILE | ACCESS_FS_READ_DIR,
            parent_fd: path_fd,
        };
        // SAFETY: the rule refers to `path_fd`, which is open until after the call.
        let added = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                ruleset_fd,
                LANDLOCK_RULE_PATH_BENEATH,
                std::ptr::from_ref(&rule),
                0u32,
            )
        };
        // SAFETY: closing owned descriptors.
        unsafe {
            libc::close(path_fd);
        }
        if added != 0 {
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::Syscall("landlock_add_rule", errno()));
        }
    }

    for path in config.exec_paths() {
        let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()) else {
            // SAFETY: closing an owned descriptor.
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::InvalidConfig("exec_path"));
        };
        // O_PATH opens the object itself without read permission checks.
        // SAFETY: c_path is NUL-terminated and the flags are valid.
        let path_fd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if path_fd < 0 {
            // SAFETY: closing an owned descriptor.
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::Syscall("open_exec_path", errno()));
        }
        let rule = LandlockPathBeneathAttr {
            allowed_access: ACCESS_FS_EXECUTE | ACCESS_FS_READ_FILE,
            parent_fd: path_fd,
        };
        // SAFETY: the rule refers to `path_fd`, which is open until after the call.
        let added = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                ruleset_fd,
                LANDLOCK_RULE_PATH_BENEATH,
                std::ptr::from_ref(&rule),
                0u32,
            )
        };
        // SAFETY: closing owned descriptors.
        unsafe {
            libc::close(path_fd);
        }
        if added != 0 {
            unsafe { libc::close(ruleset_fd) };
            return Err(SandboxError::Syscall("landlock_add_rule", errno()));
        }
    }

    // SAFETY: no_new_privs is already set and the ruleset fd is valid.
    let restricted = unsafe { libc::syscall(libc::SYS_landlock_restrict_self, ruleset_fd, 0u32) };
    // SAFETY: closing an owned descriptor.
    unsafe {
        libc::close(ruleset_fd);
    }
    if restricted != 0 {
        return Err(SandboxError::Syscall("landlock_restrict_self", errno()));
    }
    Ok(abi)
}

fn install_seccomp(profile: SeccompProfile) -> Result<(), SandboxError> {
    use libc::{
        BPF_JUMP, BPF_STMT, SECCOMP_RET_ALLOW, SECCOMP_RET_ERRNO, SECCOMP_RET_KILL_PROCESS,
    };

    // Deny by default. The read-only allowlist covers only what the helper
    // needs after installation: bounded file reads, memory, the already-open
    // socket, and the audit write. Any process creation, exec, network, or
    // privilege change is absent and therefore returns EPERM.
    const ALLOWED: &[libc::c_long] = &[
        libc::SYS_read,
        libc::SYS_write,
        // Rust's UnixStream uses send/recv with MSG_NOSIGNAL (the sendto and
        // recvfrom syscalls on Linux), and the helper always writes its
        // response after the sandbox is installed.
        libc::SYS_sendto,
        libc::SYS_recvfrom,
        libc::SYS_close,
        libc::SYS_fstat,
        libc::SYS_newfstatat,
        libc::SYS_statx,
        libc::SYS_lseek,
        libc::SYS_pread64,
        libc::SYS_readv,
        libc::SYS_writev,
        libc::SYS_openat,
        libc::SYS_open,
        libc::SYS_readlinkat,
        libc::SYS_getdents64,
        libc::SYS_mmap,
        libc::SYS_mprotect,
        libc::SYS_munmap,
        libc::SYS_brk,
        libc::SYS_rt_sigaction,
        libc::SYS_rt_sigprocmask,
        libc::SYS_rt_sigreturn,
        libc::SYS_sigaltstack,
        libc::SYS_futex,
        libc::SYS_sched_yield,
        libc::SYS_nanosleep,
        libc::SYS_clock_nanosleep,
        libc::SYS_clock_gettime,
        libc::SYS_gettimeofday,
        libc::SYS_getpid,
        libc::SYS_gettid,
        libc::SYS_getuid,
        libc::SYS_geteuid,
        libc::SYS_getgid,
        libc::SYS_getegid,
        libc::SYS_uname,
        libc::SYS_fsync,
        libc::SYS_fdatasync,
        libc::SYS_exit,
        libc::SYS_exit_group,
    ];

    // Additional syscalls needed to spawn the fixed binary and speak to
    // systemd over its private Unix socket. Privilege changes, mounts, ptrace,
    // BPF, and namespace manipulation remain absent. TCP is denied separately
    // by Landlock, so `socket`/`connect` here only serve AF_UNIX.
    const SERVICE_CONTROL: &[libc::c_long] = &[
        libc::SYS_clone,
        libc::SYS_clone3,
        libc::SYS_fork,
        libc::SYS_vfork,
        libc::SYS_execve,
        libc::SYS_wait4,
        libc::SYS_waitid,
        libc::SYS_pipe2,
        libc::SYS_dup,
        libc::SYS_dup2,
        libc::SYS_dup3,
        libc::SYS_fcntl,
        libc::SYS_prctl,
        libc::SYS_getrandom,
        libc::SYS_socket,
        libc::SYS_socketpair,
        libc::SYS_bind,
        libc::SYS_connect,
        libc::SYS_sendto,
        libc::SYS_sendmsg,
        libc::SYS_recvfrom,
        libc::SYS_recvmsg,
        libc::SYS_getsockopt,
        libc::SYS_setsockopt,
        libc::SYS_getsockname,
        libc::SYS_getpeername,
        libc::SYS_shutdown,
        libc::SYS_ppoll,
        libc::SYS_poll,
        libc::SYS_epoll_create1,
        libc::SYS_epoll_ctl,
        libc::SYS_epoll_wait,
        libc::SYS_epoll_pwait,
        libc::SYS_ioctl,
        libc::SYS_access,
        libc::SYS_faccessat,
        libc::SYS_faccessat2,
        libc::SYS_statfs,
        libc::SYS_fstatfs,
        libc::SYS_sched_getaffinity,
        libc::SYS_getresuid,
        libc::SYS_getresgid,
        libc::SYS_getgroups,
        libc::SYS_set_tid_address,
        libc::SYS_set_robust_list,
        libc::SYS_rseq,
        libc::SYS_clock_getres,
        libc::SYS_arch_prctl,
        libc::SYS_prlimit64,
        libc::SYS_madvise,
        libc::SYS_mremap,
        libc::SYS_getcwd,
        libc::SYS_capget,
        libc::SYS_getppid,
        libc::SYS_getpgrp,
        libc::SYS_getsid,
        libc::SYS_getpgid,
        libc::SYS_rt_sigpending,
        libc::SYS_restart_syscall,
        libc::SYS_eventfd2,
        libc::SYS_sched_getparam,
        libc::SYS_sched_getscheduler,
    ];
    let mut allowed: Vec<libc::c_long> = ALLOWED.to_vec();
    if profile == SeccompProfile::ServiceControl {
        allowed.extend_from_slice(SERVICE_CONTROL);
    }

    // Load the architecture word and refuse anything but x86_64 or aarch64.
    let arch = std::env::consts::ARCH;
    let expected_arch: u32 = match arch {
        "x86_64" => 0xc000_003e,
        "aarch64" => 0xc000_00b7,
        _ => return Err(SandboxError::Unsupported("architecture")),
    };
    const AUDIT_ARCH_OFFSET: u32 = 4;
    const SYSCALL_NR_OFFSET: u32 = 0;
    const BPF_LD_W_ABS: u16 = 0x20;
    const BPF_JEQ_K: u16 = 0x15;
    const BPF_RET_K: u16 = 0x06;

    let mut filter: Vec<libc::sock_filter> = Vec::with_capacity(4 + allowed.len() * 2);
    // SAFETY: BPF_STMT/BPF_JUMP only construct plain data.
    unsafe {
        filter.push(BPF_STMT(BPF_LD_W_ABS, AUDIT_ARCH_OFFSET));
        filter.push(BPF_JUMP(BPF_JEQ_K, expected_arch, 1, 0));
        filter.push(BPF_STMT(BPF_RET_K, SECCOMP_RET_KILL_PROCESS));
        filter.push(BPF_STMT(BPF_LD_W_ABS, SYSCALL_NR_OFFSET));
        for number in &allowed {
            filter.push(BPF_JUMP(BPF_JEQ_K, *number as u32, 0, 1));
            filter.push(BPF_STMT(BPF_RET_K, SECCOMP_RET_ALLOW));
        }
        filter.push(BPF_STMT(
            BPF_RET_K,
            SECCOMP_RET_ERRNO | (libc::EPERM as u32 & 0x0000_ffff),
        ));
    }
    let program = libc::sock_fprog {
        len: u16::try_from(filter.len()).map_err(|_| SandboxError::Unsupported("filter"))?,
        filter: filter.as_mut_ptr(),
    };
    // SAFETY: the program points to a live filter for the duration of the call.
    let result = unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::SECCOMP_MODE_FILTER as libc::c_ulong,
            std::ptr::from_ref(&program),
            0,
            0,
        )
    };
    if result != 0 {
        return Err(SandboxError::Syscall("prctl_seccomp", errno()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_is_validated() {
        assert!(matches!(
            SandboxConfig::new(Vec::new()),
            Err(SandboxError::InvalidConfig("read_paths"))
        ));
        assert!(matches!(
            SandboxConfig::new(vec![PathBuf::from("relative")]),
            Err(SandboxError::InvalidConfig("path"))
        ));
        let too_many: Vec<PathBuf> = (0..MAX_READ_PATHS + 1)
            .map(|index| PathBuf::from(format!("/tmp/{index}")))
            .collect();
        assert!(SandboxConfig::new(too_many).is_err());
        assert!(SandboxConfig::new(vec![PathBuf::from("/proc")]).is_ok());

        // Use this test binary as a real ELF subject so the interpreter is
        // discovered from the file itself.
        let self_binary = std::env::current_exe().expect("current exe");
        let control = SandboxConfig::service_control(
            self_binary.clone(),
            vec![PathBuf::from("/proc"), PathBuf::from("/run")],
        )
        .expect("service control");
        assert!(control.allows_spawn());
        assert_eq!(control.exec_paths()[0], self_binary);
        assert_eq!(control.exec_paths().len(), 2);
        assert!(control.exec_paths()[1].is_absolute());
        assert!(control.exec_paths()[1].exists());
        assert!(
            SandboxConfig::service_control(
                PathBuf::from("systemctl"),
                vec![PathBuf::from("/proc")],
            )
            .is_err()
        );
        // A script has no ELF interpreter and is rejected.
        let script = std::env::temp_dir().join(format!(
            "agent-helper-script-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::write(&script, b"#!/bin/sh\nexit 0\n").expect("script");
        assert!(
            SandboxConfig::service_control(script.clone(), vec![PathBuf::from("/proc")]).is_err()
        );
        let _ = std::fs::remove_file(script);
    }
}
