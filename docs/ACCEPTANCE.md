# Local acceptance record

This file records what was actually executed in this working tree. It is not a
deployment claim.

## Reproducible suites

```sh
# Rust agent/control plane
cd remote-agent
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# Java services
cd ..
mvn test

# Python AI analyst
cd services/ai-analyst
.venv/bin/python -m ruff check ai_analyst tests
.venv/bin/python -m mypy ai_analyst
.venv/bin/python -m pytest -q
```

Optional integration suites, skipped unless their environment is provided:

```sh
# MySQL-backed repositories (a disposable database is created and dropped)
OPS_IT=true OPS_IT_DB_URL="jdbc:mysql://127.0.0.1:3306/?sslMode=DISABLED" \
OPS_IT_DB_USER=root OPS_IT_DB_PASSWORD=... \
mvn -pl services/operations-service -am test -Dtest='*RepositoryIntegrationTest'

# Qdrant/Redis-backed AI tests
# start the compose "ai"/"db" profiles, then re-run pytest
```

## Verified results

| Check | Result |
|-------|--------|
| Rust workspace tests | 341 passed, 0 failed |
| Rust clippy (`-D warnings`) | clean |
| Java suite (`mvn test`) | 261 tests, 0 failures, 0 errors, 25 opt-in skipped |
| Python suite | 159 passed, 4 skipped (Qdrant/Redis absent) |
| Ruff and mypy | clean |
| MySQL V4 repository integration | 2 passed against MySQL 8.0.40 (rootless Podman) |
| `ops-helper sandbox-check` | allowed read and `/proc` read succeed; write, outside read, exec, socket, and fork denied (Landlock ABI 10) |

## Split topology on a single KVM/VPS guest

Verified: the control plane (`ops-control`) ran on this host and the
unprivileged `node-agent` ran on a KVM guest (`vnm`/`paradox`), connected over
mTLS to `192.168.122.1:7443`. A queued job was dispatched, executed
(`host.uptime.inspect`), and recorded `Succeeded`; the agent reported
`results_accepted: 1` and exited 0.

Procedure: [docs/remote-agent-vps.md](remote-agent-vps.md).

Not verified: multi-VPS behavior or network partitions (a second node is not
available), and per-process network attribution on the guest.

## Not verified here (external)

- host-root installation of the helper and real privilege separation;
- a real HSM/PKCS#11 token, public CA, or live EST/ACME server;
- hosted LLM/embedding providers, a deployed OTel collector/Langfuse, or
  Multi-VPS measurements;
- production IdP, MySQL/Kafka cluster, or the observability Compose images.

These are labelled unimplemented or external in `docs/plan.md`; no result above
should be read as evidence for them.
