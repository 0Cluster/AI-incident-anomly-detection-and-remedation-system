# Split topology: agent on a VPS/KVM, control plane on the host

The node agent is unprivileged and can run on a remote instance while the
control plane stays on the development host. The control-plane server binary is
`remote-agent/apps/ops-control`.

```text
 KVM / VPS                                  Host (this machine)
┌──────────────────────────┐   mTLS     ┌────────────────────────────────┐
│ node-agent serve         │ ─────────► │ ops-control serve              │
│  agent.json              │  :7443     │  control.jsonl / journal.jsonl │
│  agent.pem / agent.key   │            │  CA, grant key, queued jobs    │
│  enrollment.token        │            │ host.uptime.inspect backend    │
└──────────────────────────┘            └────────────────────────────────┘
```

The agent executes the six allowlisted R0 read-only host diagnostics. It does
not need root on the KVM instance. The control plane signs grants and verifies
the agent certificate; the agent verifies the grant independently.

## One-time setup on the host

1. Build the server:

   ```sh
   cd remote-agent
   cargo build --release -p ops-control
   ```

2. Find the address the KVM instance can reach (use the LAN IP, or
   `127.0.0.1` with an SSH tunnel):

   ```sh
   ip -4 addr show scope global | grep inet
   ```

3. Initialize identities, CA, certificates, grant key, and enrollment token:

   ```sh
   ./target/release/ops-control init \
     --dir ~/ops-control \
     --tenant tenant-a \
     --host host-1 \
     --environment prod \
     --agent-id agent-1 \
     --server-name 192.0.2.10 \
     --operation host.uptime.inspect \
     --agent-bind 0.0.0.0:7443
   ```

   `--server-name` must exactly match the host part of the agent's
   `control_endpoint`: it is the server certificate SAN. An IP address works
   (an IP SAN is issued); a DNS name must resolve from the KVM instance.

   This writes private material (`0600`) under `~/ops-control` and an
   agent-side directory at `~/ops-control/agent` containing `agent.json`,
   `agent.pem`, `agent.key`, `ca.pem`, and `enrollment.token`.

4. Queue one authorized job (the durable store is exclusively locked while the
   server runs, so queue first):

   ```sh
   ./target/release/ops-control queue \
     --dir ~/ops-control --operation host.uptime.inspect
   ```

   One job per `queue` command. The grant TTL is 5 minutes and the enrollment
   token is single-use with a 1-hour TTL.

   If the token was consumed (for example by an aborted handshake) or expired,
   reissue it without rebuilding the identity - with `serve` stopped:
   ```sh
   ./target/release/ops-control enroll --dir ~/ops-control
   scp ~/ops-control/agent/enrollment.token <user>@<kvm>:~/ops-agent/
   ```
   Restart the agent afterwards: it reads the token file at startup.

## Copy the agent material to the KVM instance

```sh
rsync -az ~/ops-control/agent/ <user>@<kvm>:~/ops-agent/
```

Build or copy the agent binary (same CPU architecture and a compatible glibc):

```sh
# on the KVM instance
cd ~/capstone/remote-agent && cargo build --release -p node-agent
cp target/release/node-agent ~/ops-agent/
```

or copy the host binary when both are x86_64 Linux:

```sh
scp remote-agent/target/release/node-agent <user>@<kvm>:~/ops-agent/
```

## Run

On the host (keep it running; `--wait-results` exits after the queued job is
terminal). Add `--metrics-bind 127.0.0.1:9464` to expose the latest service
metrics as Prometheus gauges (`GET /metrics`):

```sh
./target/release/ops-control serve --dir ~/ops-control \
  --wait-results --timeout-seconds 120 --metrics-bind 127.0.0.1:9464
```

On the KVM instance:

```sh
cd ~/ops-agent
./node-agent serve --config agent.json --max-results 1 --max-sessions 1
```

Expected, and verified locally over both `localhost` and `127.0.0.1`:

```text
{"serving_agent_transport":"...:7443", ...}
{"dispatched":"job-...","session":"ses_..."}
{"job_id":"job-...","state":"Succeeded"}
# agent: {"event":"session_complete","fields":{"results_accepted":1,...}} exit 0
```

If the KVM instance cannot reach the host port, either open it on the host
firewall or forward it over SSH:

```sh
# on the KVM instance
ssh -N -L 7443:127.0.0.1:7443 <user>@<host>
# then init with --server-name 127.0.0.1 and connect to https://127.0.0.1:7443
```

## Inspecting and resolving jobs

The durable store is exclusively locked while `serve` runs, so these commands
need the server stopped:

```sh
./target/release/ops-control jobs --dir ~/ops-control
./target/release/ops-control reconcile --dir ~/ops-control \
  --job-id job-... --resolution unknown_outcome --reason agent_aborted
```

`reconcile` applies to a job that was dispatched but whose outcome is unknown
(the agent exited or the connection was lost before a result). It never
re-sends the job. A job left `dispatched` is not retried automatically.

An agent started with `--max-results 1` exits after one accepted result. If
several jobs are queued, either start it with a larger `--max-results` or queue
one job per agent run; otherwise the extra jobs stay dispatched and need
reconciliation.

## Security notes

- Both sides authenticate with certificates from the same local CA. The server
  requires a client certificate and checks its revocation/validity at session
  open when the CA is configured.
- The agent private key and enrollment token are `0600`; the CA key and grant
  signing seed on the host are `0600`. Never copy `ca.key` or `grant.key` to the
  agent.
- The enrollment token is consumed on first successful session and expires
  after one hour.
- `ops-control` has no Control API listener, database, or HA; job queueing is
  an offline CLI step. This is a local control plane, not a production service.
- A user-namespace or rootless result is not host-root privilege separation.
