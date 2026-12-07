//! Static, bounded MCP resources and prompts.
//!
//! Nothing here is generated from host state or model input. Resource contents
//! are small, auditable operator guidance; prompts are fixed templates with
//! bounded substitution. This keeps the MCP surface useful without turning it
//! into a file, shell, or configuration channel.

use serde_json::{Value, json};

pub const RESOURCE_OPERATIONS_URI: &str = "ops://resources/operations";
pub const RESOURCE_SECURITY_URI: &str = "ops://resources/security-boundary";
pub const MAX_PROMPT_TEXT_CHARS: usize = 4_096;

pub fn resource_definitions() -> Vec<Value> {
    vec![
        json!({
            "uri": RESOURCE_OPERATIONS_URI,
            "name": "operations_catalog",
            "description": "Bounded read-only operations available to the AI analyst.",
            "mimeType": "application/json"
        }),
        json!({
            "uri": RESOURCE_SECURITY_URI,
            "name": "security_boundary",
            "description": "What the intelligence plane may and may not do.",
            "mimeType": "text/plain"
        }),
    ]
}

pub fn read_resource(uri: &str) -> Result<Value, &'static str> {
    match uri {
        RESOURCE_OPERATIONS_URI => Ok(json!({
            "uri": RESOURCE_OPERATIONS_URI,
            "mimeType": "application/json",
            "text": json!({
                "read_only": [
                    "services.list", "services.get", "services.inspect",
                    "services.metrics", "services.health", "services.check_health",
                    "services.anomalies", "hosts.list", "hosts.get"
                ],
                "mutating": [],
                "note": "Mutating work requires a typed proposal, policy, approval and a signed grant."
            }).to_string()
        })),
        RESOURCE_SECURITY_URI => Ok(json!({
            "uri": RESOURCE_SECURITY_URI,
            "mimeType": "text/plain",
            "text": "AI output is untrusted evidence, never authority. It cannot approve, sign grants, execute privileged operations, set tenant context, or read arbitrary files."
        })),
        _ => Err("resource_not_found"),
    }
}

pub fn prompt_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "summarize_service_health",
            "description": "Summarize bounded health evidence for one service.",
            "arguments": [{"name": "service_id", "required": true}]
        }),
        json!({
            "name": "explain_anomaly",
            "description": "Explain one anomaly using attributed evidence only.",
            "arguments": [{"name": "incident_id", "required": true}]
        }),
    ]
}

pub fn get_prompt(name: &str, arguments: &Value) -> Result<Value, &'static str> {
    let (text, required) = match name {
        "summarize_service_health" => (
            "Using only the MCP health evidence for this tenant, summarize the observed state of the service and list the exact evidence references. Do not infer unobserved causes.",
            "service_id",
        ),
        "explain_anomaly" => (
            "Using only attributed incident evidence and retrieved runbooks, explain the anomaly, state uncertainty, and propose a typed next step. Do not claim authority to execute.",
            "incident_id",
        ),
        _ => return Err("prompt_not_found"),
    };
    let value = arguments
        .get(required)
        .and_then(Value::as_str)
        .ok_or("invalid_arguments")?;
    if value.is_empty()
        || value.len() > MAX_PROMPT_TEXT_CHARS
        || value.chars().any(char::is_control)
    {
        return Err("invalid_arguments");
    }
    Ok(json!({
        "description": format!("{name} prompt"),
        "messages": [{
            "role": "user",
            "content": {"type": "text", "text": format!("{text}\n{required}: {value}")}
        }]
    }))
}
