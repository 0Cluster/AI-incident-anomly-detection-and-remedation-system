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

use std::path::PathBuf;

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
    /// configured `systemctl` binary. Process creation is permitted because
    /// the operation is implemented by executing that fixed binary directly.
    pub fn service_control(
        systemctl: impl Into<PathBuf>,
        read_paths: impl IntoIterator<Item = PathBuf>,
    ) -> Result<Self, SandboxError> {
        Self::build(read_paths, vec![systemctl.into()], true)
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
    if !config.allows_spawn() {
        install_seccomp()?;
    }
    Ok(SandboxReport {
        landlock_abi,
        seccomp_installed: !config.allows_spawn(),
        capabilities_dropped: true,
    })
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
    let attr = LandlockRulesetAttr {
        handled_access_fs: handled,
    };
    // SAFETY: the attribute is initialized and its size is passed exactly.
    let ruleset_fd = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::from_ref(&attr),
            std::mem::size_of::<LandlockRulesetAttr>(),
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

fn install_seccomp() -> Result<(), SandboxError> {
    use libc::{
        BPF_JUMP, BPF_STMT, SECCOMP_RET_ALLOW, SECCOMP_RET_ERRNO, SECCOMP_RET_KILL_PROCESS,
    };

    // Deny by default. The allowlist covers only what the helper needs after
    // installation: bounded file reads, memory, the already-open socket, and
    // the audit write. Any process creation, exec, network, or privilege
    // change is absent and therefore returns EPERM.
    const ALLOWED: &[libc::c_long] = &[
        libc::SYS_read,
        libc::SYS_write,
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

    let mut filter: Vec<libc::sock_filter> = Vec::with_capacity(4 + ALLOWED.len() * 2);
    // SAFETY: BPF_STMT/BPF_JUMP only construct plain data.
    unsafe {
        filter.push(BPF_STMT(BPF_LD_W_ABS, AUDIT_ARCH_OFFSET));
        filter.push(BPF_JUMP(BPF_JEQ_K, expected_arch, 1, 0));
        filter.push(BPF_STMT(BPF_RET_K, SECCOMP_RET_KILL_PROCESS));
        filter.push(BPF_STMT(BPF_LD_W_ABS, SYSCALL_NR_OFFSET));
        for number in ALLOWED {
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

        let control = SandboxConfig::service_control(
            PathBuf::from("/usr/bin/systemctl"),
            vec![PathBuf::from("/proc"), PathBuf::from("/run")],
        )
        .expect("service control");
        assert!(control.allows_spawn());
        assert_eq!(control.exec_paths(), [PathBuf::from("/usr/bin/systemctl")]);
        assert!(
            SandboxConfig::service_control(
                PathBuf::from("systemctl"),
                vec![PathBuf::from("/proc")],
            )
            .is_err()
        );
    }
}
