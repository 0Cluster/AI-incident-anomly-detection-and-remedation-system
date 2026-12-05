# R1d — Durable Session Registration and Resume

**Status:** Implemented and tested on loopback. Not a deployed transport. No
certificate-bound identity, session migration, multi-process session store, or
load test is implemented.

## 1. Why this increment

Day 15 and R1b treated an enrollment token as the only way to start a session.
A dropped stream lost the in-memory session, and reconnecting required a new
enrollment token. That is operationally wrong for a long-lived host agent and
makes token lifetime the reconnect budget.

R1d adds a separate, rotating session credential:

```text
enrollment token  -> one session registration (long-lived credential)
session token     -> one stream resume (rotating, single-use)
```

## 2. Wire contract

`agent-contracts/proto/agent/v1/agent.proto` adds:

```text
AgentMessage.Resume(ResumeHello)
ResumeHello {
  session_id, agent_id, tenant_id, host_id, environment,
  resume_token, requested_capabilities, nonce, sent_at_unix_ms
}
ServerHello {
  ...,
  session_resume_token,
  resumed
}
```

The schema stays `agent.v1`; this is an additive message/field change. A
protocol-version mismatch is still rejected before any token is consumed.

## 3. Durable session record

`agent-control` persists `SessionRecord`:

```text
tenant, host, environment, agent, session_id,
resume_token_hash (SHA-256), capabilities,
created_at, expires_at, resumed_at, revoked_at, revocation reason
```

Rules:

- Registration requires an existing consumed enrollment for the same session ID,
  agent, tenant, host, and environment.
- Only the token hash is persisted; the plaintext token is returned once.
- Registration is idempotent for the exact same record; a different record for
  the same session ID is a conflict.
- Resume rotates the token hash and records `SessionResumed`.
- Revocation is durable and idempotent; a revoked session cannot resume.
- Resume rejects unknown/replayed tokens, malformed tokens, expired sessions,
  revoked sessions, and any binding mismatch.
- Rotation invalidates the previous token immediately, so replaying the old
  token fails with `session_resume_unknown_token`.

## 4. Agent-side resume

`agent-session` adds `AgentSession::resume` and `ReconnectBackoff`:

- `resume` validates expiry, token shape, and the enrollment binding before
  presenting the token.
- A successful resume preserves the session identity and capabilities, rotates
  the token, and marks the session as resumed.
- `ReconnectBackoff` is bounded and exhausts after a fixed attempt count; a
  caller must not reconnect forever. It has no jitter in this increment.
- `SessionError::Resume` carries a stable machine code.

`agent-transport` handles `AgentMessage.Resume`:

- the durable store performs registration/resume; memory mode returns
  `session_resume_unavailable`;
- the server registers the stream in the in-memory session map only after a
  successful resume;
- a second stream for the same session is rejected with
  `session_already_active`;
- the rotated token is returned in `ServerHello`.

## 5. Tests

```text
agent-session     20 tests
agent-control     23 tests (including session tests)
agent-transport   10 tests
agent-contracts    7 tests
```

Covered behavior:

- durable resume over real mTLS loopback, including token rotation;
- replaying the pre-rotation token is denied;
- the rotated token works;
- wrong binding and wrong session ID are denied;
- revoked and expired sessions cannot resume;
- session registration without a consumed enrollment fails;
- registration and resume survive a store reopen with only hashes on disk;
- memory-mode resume returns a stable denial code;
- reconnect backoff is bounded and resets.

## 6. Remaining risks

- Session records are in the same append-only JSON file as jobs and
  enrollments. There is no separate session database or TTL index.
- Durable enrollment/session appends and `sync_data` run synchronously on the
  async connection task under a mutex. This is a loopback/library slice, not a
  measured server design.
- Sessions are still tracked in memory per process. A restart can resume from
  the durable record, but two control-plane processes have no distributed
  session ownership or fencing.
- The session token is a bearer credential. It is hashed at rest but is not
  bound to the client certificate or an agent private key.
- There is no jitter, rate limit, or server-side lockout on resume attempts.
- No restart, partition, or reconnect storm test was run.
