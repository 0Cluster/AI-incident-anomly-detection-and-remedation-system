# Remote Agent Deployment Artifacts

**Status:** Designed, not installed or verified. The systemd units under
`remote-agent/deploy/systemd/` pass `systemd-analyze verify` for syntax (with an
expected warning that the referenced binaries do not exist in this repository).
No service was started, no helper was installed, and no sandbox setting was
tested against a running process.

## 1. Units

```text
ops-agent.service    unprivileged agent, User=ops-agent
ops-helper.socket    /run/ops-helper/helper.sock, root:ops-helper, mode 0660
ops-helper.service   privileged helper, root, no network, socket-activated
```

The agent unit sets `NoNewPrivileges=true`, so the agent cannot become the
helper. The helper unit restricts address families to `AF_UNIX` and drops all
capabilities; the installation must add back only the minimum needed by an
actual privileged operation.

## 2. Hardening settings

Both units use:

```ini
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true
MemoryDenyWriteExecute=true
SystemCallFilter=@system-service
```

The helper additionally uses `PrivateNetwork=true`,
`RestrictAddressFamilies=AF_UNIX`, empty `CapabilityBoundingSet`, and
`StandardInput=socket`.

These settings are a starting point. Each must be tested against the real
service and host; a setting that breaks a required function must be relaxed
deliberately and documented, not removed wholesale.

## 3. What is missing

- `node-agent serve`: the CLI has no long-running mode, so `ops-agent.service`
  cannot start the current binary as written.
- The real privileged helper binary and its privileged operations.
- seccomp/landlock profiles beyond the systemd syscall filter.
- Installation scripts, user/group creation, and file ownership.
- Certificate provisioning for mTLS.
- Verification under a real systemd instance with privilege separation.

## 4. Verification performed

```bash
cd remote-agent/deploy/systemd
systemd-analyze verify ./ops-agent.service ./ops-helper.service ./ops-helper.socket
```

Output is limited to “Command ... is not executable”, which is expected because
the binaries are not installed. Unit syntax and dependency ordering are valid.
