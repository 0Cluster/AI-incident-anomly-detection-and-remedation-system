"use strict";

// Local operator console. It talks only to the same-origin /api/v1 facade.
// Every server value is inserted with textContent, never innerHTML.

const state = {
  tenant: "tenant-a",
  operator: "operator-1",
  token: "",
  view: "jobs",
  timer: null,
  csrf: "",
};

const $ = (id) => document.getElementById(id);

function headers(extra) {
  const result = Object.assign({}, extra || {});
  if (state.tenant) result["X-Tenant-Id"] = state.tenant;
  if (state.operator) result["X-Operator-Id"] = state.operator;
  if (state.token) result["Authorization"] = "Bearer " + state.token;
  if (state.csrf) result["X-CSRF-Token"] = state.csrf;
  return result;
}

async function api(path, options) {
  const settings = Object.assign({ headers: headers() }, options || {});
  if (settings.body !== undefined && typeof settings.body !== "string") {
    settings.body = JSON.stringify(settings.body);
    settings.headers["Content-Type"] = "application/json";
  }
  const response = await fetch("/api/v1" + path, settings);
  const text = await response.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch (_) { data = text; }
  if (!response.ok) {
    const error = new Error((data && data.error) || "HTTP " + response.status);
    error.status = response.status;
    error.data = data;
    throw error;
  }
  return data;
}

function setStatus(el, message, kind) {
  el.textContent = message || "";
  el.className = "status" + (kind ? " " + kind : "");
}

function cell(row, text, tag) {
  const td = document.createElement(tag || "td");
  td.textContent = text === undefined || text === null ? "" : String(text);
  row.appendChild(td);
  return td;
}

function button(label, className, onClick) {
  const element = document.createElement("button");
  element.textContent = label;
  if (className) element.className = className;
  element.addEventListener("click", onClick);
  return element;
}

function shortId(value) {
  return value ? String(value).slice(0, 12) : "";
}

function detailSection(title) {
  const heading = document.createElement("h3");
  heading.textContent = title;
  return heading;
}

function detailTable(headers, rows) {
  const table = document.createElement("table");
  const head = document.createElement("thead");
  const headRow = document.createElement("tr");
  for (const label of headers) {
    const th = document.createElement("th");
    th.textContent = label;
    headRow.appendChild(th);
  }
  head.appendChild(headRow);
  table.appendChild(head);
  const body = document.createElement("tbody");
  for (const values of rows) {
    const row = document.createElement("tr");
    for (const value of values) cell(row, value);
    body.appendChild(row);
  }
  table.appendChild(body);
  return table;
}

function detailJson(data) {
  const pre = document.createElement("pre");
  pre.textContent = JSON.stringify(data, null, 2);
  return pre;
}

function showDetail(title, nodes) {
  $("detail-title").textContent = title;
  $("detail-body").replaceChildren(...nodes);
  $("detail").showModal();
}

async function loadJobs() {
  const data = await api("/jobs");
  const body = $("jobs-body");
  body.replaceChildren();
  for (const job of data.jobs || []) {
    const row = document.createElement("tr");
    cell(row, shortId(job.job_id)).title = job.job_id;
    cell(row, job.request ? job.request.operation_id : "");
    cell(row, job.request ? job.request.host_id : "");
    cell(row, job.state);
    cell(row, job.created_at);
    const actions = cell(row, "");
    actions.appendChild(button("Details", "", () => showJob(job.job_id)));
    if (job.state === "CREATED" || job.state === "DISPATCHED") {
      actions.appendChild(document.createTextNode(" "));
      actions.appendChild(button("Cancel", "danger", () => cancelJob(job.job_id)));
    }
    body.appendChild(row);
  }
}

async function showJob(jobId) {
  const data = await api("/jobs/" + encodeURIComponent(jobId));
  let events = [];
  try {
    events = (await api("/jobs/" + encodeURIComponent(jobId) + "/timeline")).events || [];
  } catch (_) {
    events = [];
  }
  const job = data.job || {};
  const request = job.request || {};
  showDetail("Job " + jobId, [
    detailTable(
      ["Field", "Value"],
      [
        ["State", job.state],
        ["Operation", request.operation_id + " v" + request.operation_version],
        ["Host", request.host_id],
        ["Agent", request.agent_id],
        ["Proposer", request.proposer],
        ["Policy version", job.policy_version],
        ["Decision", job.decision_id],
        ["Approval", job.approval_id],
        ["Grant", job.grant_id],
        ["Request digest", data.request_digest],
        ["Created", job.created_at],
      ]
    ),
    detailSection("Lifecycle"),
    events.length
      ? detailTable(
          ["#", "Type", "Detail", "At"],
          events.map((event) => [event.sequence, event.type, event.detail, event.at])
        )
      : detailJson({ events: "no lifecycle events recorded" }),
  ]);
}

async function cancelJob(jobId) {
  const reason = window.prompt("Cancellation reason", "operator request");
  if (reason === null) return;
  try {
    await api("/jobs/" + encodeURIComponent(jobId) + "/cancel", {
      method: "POST",
      body: { reason },
    });
    await refresh();
  } catch (error) {
    window.alert("Cancel failed: " + error.message);
  }
}

async function loadApprovals() {
  const data = await api("/approvals");
  const body = $("approvals-body");
  body.replaceChildren();
  for (const approval of data.approvals || []) {
    const row = document.createElement("tr");
    cell(row, shortId(approval.approval_id)).title = approval.approval_id;
    cell(row, shortId(approval.job_id)).title = approval.job_id;
    cell(row, approval.approver);
    cell(row, approval.revoked_at ? "revoked" : approval.approved ? "approved" : "rejected");
    cell(row, shortId(approval.digest)).title = approval.digest;
    const actions = cell(row, "");
    if (approval.revoked_at) {
      // Revocation is terminal for this approval.
    } else if (approval.approved === false) {
      // Already rejected; nothing to do.
    } else {
      actions.appendChild(button("Revoke", "danger", () => revoke(approval)));
    }
    body.appendChild(row);
  }
}

async function decide(approval, approved) {
  const reason = window.prompt(approved ? "Approval reason" : "Rejection reason", "");
  if (reason === null) return;
  const expected = window.prompt("Expected digest (copy from the table)", approval.digest || "");
  if (expected === null) return;
  try {
    await api(
      "/approvals/" + encodeURIComponent(approval.approval_id) +
        (approved ? "/approve" : "/reject"),
      { method: "POST", body: { reason, expected_digest: expected } }
    );
    await refresh();
  } catch (error) {
    window.alert("Decision failed: " + error.message);
  }
}

async function revoke(approval) {
  const reason = window.prompt("Revocation reason", "operator revocation");
  if (reason === null) return;
  try {
    await api(
      "/approvals/" + encodeURIComponent(approval.approval_id) + "/revoke",
      { method: "POST", body: { reason } }
    );
    await refresh();
  } catch (error) {
    window.alert("Revoke failed: " + error.message);
  }
}

async function loadAudit() {
  const data = await api("/audit");
  const body = $("audit-body");
  body.replaceChildren();
  for (const event of (data.events || []).slice().reverse()) {
    const row = document.createElement("tr");
    cell(row, event.sequence);
    cell(row, event.type);
    cell(row, shortId(event.job_id)).title = event.job_id || "";
    cell(row, event.detail);
    cell(row, event.at);
    body.appendChild(row);
  }
}

async function loadOperations() {
  const data = await api("/operations");
  const body = $("operations-body");
  const select = $("job-operation");
  body.replaceChildren();
  select.replaceChildren();
  for (const operation of data.operations || []) {
    const row = document.createElement("tr");
    cell(row, operation.operation_id);
    cell(row, operation.version);
    cell(row, operation.risk_class);
    cell(row, operation.capability);
    cell(row, operation.approval_required ? "required" : "automatic");
    body.appendChild(row);

    const option = document.createElement("option");
    option.value = operation.operation_id + "|" + operation.version;
    option.textContent = operation.operation_id + " v" + operation.version +
      " (" + operation.risk_class + ")";
    select.appendChild(option);
  }
  const policy = await api("/policies");
  $("policy-version").textContent = policy.policy_version;
}

async function loadServices() {
  const data = await api("/services");
  const body = $("services-body");
  body.replaceChildren();
  for (const service of data.services || []) {
    const row = document.createElement("tr");
    cell(row, service.service_id);
    cell(row, service.host_id);
    cell(row, service.kind);
    cell(row, service.state);
    cell(row, service.updated_at);
    const actions = cell(row, "");
    actions.appendChild(button("Details", "", () => showService(service.service_id)));
    body.appendChild(row);
  }
}

async function showService(serviceId) {
  const detail = await api("/services/" + encodeURIComponent(serviceId));
  const service = detail.service || {};
  const health = (detail.health || []).map((check) => [
    check.status,
    check.consecutive_failures,
    check.detail,
    check.observed_at,
  ]);
  const instances = (detail.instances || []).map((instance) => [
    instance.instance_id,
    instance.pid,
    instance.state,
    instance.observed_at,
  ]);
  const anomalies = (detail.recent_anomalies || []).map((anomaly) => [
    anomaly.metric_name,
    anomaly.severity,
    anomaly.score,
    anomaly.method,
    anomaly.observed_at,
  ]);
  showDetail("Service " + serviceId, [
    detailTable(
      ["Field", "Value"],
      [
        ["Host", service.host_id],
        ["Kind", service.kind],
        ["Display name", service.display_name],
        ["State", service.state],
        ["Created", service.created_at],
        ["Updated", service.updated_at],
      ]
    ),
    detailSection("Health checks"),
    health.length
      ? detailTable(["Status", "Failures", "Detail", "Observed"], health)
      : detailJson({ health: "no health checks recorded" }),
    detailSection("Instances"),
    instances.length
      ? detailTable(["Instance", "PID", "State", "Observed"], instances)
      : detailJson({ instances: "no instances recorded" }),
    detailSection("Recent anomalies"),
    anomalies.length
      ? detailTable(["Metric", "Severity", "Score", "Method", "Observed"], anomalies)
      : detailJson({ anomalies: "no anomalies recorded" }),
  ]);
}

async function loadInvestigations() {
  const data = await api("/investigations");
  const body = $("investigations-body");
  body.replaceChildren();
  for (const record of data.investigations || []) {
    const row = document.createElement("tr");
    cell(row, shortId(record.incident_id)).title = record.incident_id;
    cell(row, record.status);
    cell(row, record.root_cause);
    cell(row, record.requested_by);
    cell(row, record.updated_at);
    const actions = cell(row, "");
    actions.appendChild(button("Details", "", () => showInvestigation(record.incident_id)));
    body.appendChild(row);
  }
}

async function showInvestigation(incidentId) {
  const record = await api("/investigations/" + encodeURIComponent(incidentId));
  showDetail("Investigation " + incidentId, [
    detailTable(
      ["Field", "Value"],
      [
        ["Status", record.status],
        ["Root cause", record.root_cause],
        ["Requested by", record.requested_by],
        ["Trace", record.trace_id],
        ["Created", record.created_at],
        ["Updated", record.updated_at],
      ]
    ),
    detailSection("Findings"),
    detailJson(record.summary || {}),
  ]);
}

async function loadIncidents() {
  const data = await api("/incidents");
  const body = $("incidents-body");
  body.replaceChildren();
  for (const incident of data.incidents || []) {
    const row = document.createElement("tr");
    cell(row, shortId(incident.incident_id)).title = incident.incident_id;
    cell(row, incident.service_name);
    cell(row, incident.status);
    cell(row, incident.severity);
    cell(row, incident.version);
    cell(row, incident.updated_at);
    const actions = cell(row, "");
    actions.appendChild(button("Details", "", () => showIncident(incident.incident_id)));
    body.appendChild(row);
  }
}

async function showIncident(incidentId) {
  const detail = await api("/incidents/" + encodeURIComponent(incidentId));
  let events = [];
  try {
    events = (await api(
      "/incidents/" + encodeURIComponent(incidentId) + "/timeline"
    )).events || [];
  } catch (_) {
    events = [];
  }
  const incident = detail.incident || {};
  showDetail("Incident " + incidentId, [
    detailTable(
      ["Field", "Value"],
      [
        ["Service", incident.service_name],
        ["Title", incident.title],
        ["Status", incident.status],
        ["Severity", incident.severity],
        ["Owner", incident.owner_id],
        ["Evidence", incident.evidence_ref],
        ["Dedupe key", incident.dedupe_key],
        ["Version", incident.version],
        ["Created", incident.created_at],
        ["Updated", incident.updated_at],
        ["Resolved", incident.resolved_at],
      ]
    ),
    detailSection("Timeline"),
    events.length
      ? detailTable(
          ["#", "Event", "Transition", "Actor", "Evidence", "Recorded"],
          events.map((event) => [
            event.sequence,
            event.event_type,
            (event.from_status || "-") + " -> " + (event.to_status || "-"),
            event.actor,
            event.evidence_ref,
            event.recorded_at,
          ])
        )
      : detailJson({ events: "no timeline entries recorded" }),
  ]);
}

async function submitJob(event) {
  event.preventDefault();
  const status = $("job-submit-status");
  const [operationId, version] = $("job-operation").value.split("|");
  try {
    const body = {
      host_id: $("job-host").value,
      agent_id: $("job-agent").value,
      operation_id: operationId,
      operation_version: Number(version || $("job-operation-version").value),
      playbook_version: Number($("job-playbook-version").value),
      proposer: $("job-proposer").value,
    };
    const argumentsText = $("job-arguments").value.trim();
    if (argumentsText) {
      body.arguments = JSON.parse(argumentsText);
    } else {
      body.parameter_hash = $("job-parameter-hash").value;
    }
    const result = await api("/jobs", {
      method: "POST",
      body,
    });
    setStatus(status, "Submitted " + result.job.job_id, "ok");
    await refresh();
  } catch (error) {
    setStatus(status, error.message, "error");
  }
}

async function refresh() {
  const status = $("status");
  try {
    if (state.view === "jobs") await loadJobs();
    if (state.view === "approvals") await loadApprovals();
    if (state.view === "audit") await loadAudit();
    if (state.view === "operations") await loadOperations();
    if (state.view === "services") await loadServices();
    if (state.view === "investigations") await loadInvestigations();
    if (state.view === "incidents") await loadIncidents();
    setStatus(status, "Updated " + new Date().toLocaleTimeString(), "ok");
  } catch (error) {
    if (error.status === 401 && !state.token) {
      setStatus(status, "Session expired. Open /login to sign in.", "error");
    } else {
      setStatus(status, error.message + (error.status ? " (" + error.status + ")" : ""), "error");
    }
  }
}

function show(view) {
  state.view = view;
  for (const section of document.querySelectorAll(".view")) {
    section.classList.toggle("hidden", section.id !== "view-" + view);
  }
  for (const tab of document.querySelectorAll(".tabs button")) {
    tab.classList.toggle("active", tab.dataset.view === view);
  }
  refresh();
}

async function connect() {
  state.tenant = $("tenant").value.trim();
  state.operator = $("operator").value.trim();
  state.token = $("token").value.trim();
  state.csrf = "";
  // A browser session (OIDC login) also provides a CSRF token. Absent a
  // session, the header/token fields above are used.
  try {
    const info = await api("/session");
    state.csrf = info.csrf_token || "";
    if (info.tenant_id) state.tenant = info.tenant_id;
    if (info.subject) state.operator = info.subject;
    setStatus($("status"), "Signed in as " + info.subject, "ok");
  } catch (error) {
    if (error.status === 401) {
      setStatus($("status"), "Not signed in. Open /login to sign in, or use a bearer token.", "");
    }
  }
  refresh();
}

function schedule() {
  if (state.timer) clearInterval(state.timer);
  state.timer = $("auto").checked ? setInterval(refresh, 5000) : null;
}

$("connect").addEventListener("click", connect);
$("auto").addEventListener("change", schedule);
$("job-form").addEventListener("submit", submitJob);
$("detail-close").addEventListener("click", () => $("detail").close());
for (const tab of document.querySelectorAll(".tabs button")) {
  tab.addEventListener("click", () => show(tab.dataset.view));
}

connect();
schedule();
