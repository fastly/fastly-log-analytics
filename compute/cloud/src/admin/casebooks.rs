use crate::admin::Error;
use crate::auth::Role;
use crate::http::{Request, Response};
use crate::shell::Runtime;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Serialize, Deserialize, Clone)]
pub struct Casebook {
    pub id: String,
    pub service_id: String,
    pub title: String,
    pub summary: String,
    pub status: String,
    pub pinned_charts: String,
    pub bubbleup_diffs: String,
    pub patterns: String,
    pub sample_req_ids: String,
    pub hypotheses: String,
    pub unknowns: String,
    pub confidence: String,
    pub coverage: String,
    pub limitation: String,
    pub created_by: String,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Deserialize)]
pub struct CasebookCreate {
    pub service_id: String,
    pub title: String,
    pub summary: String,
    pub status: String,
    pub pinned_charts: String,
    pub bubbleup_diffs: String,
    pub patterns: String,
    pub sample_req_ids: String,
    pub hypotheses: String,
    pub unknowns: String,
    pub confidence: String,
    pub coverage: String,
    pub limitation: String,
}

#[derive(Deserialize)]
pub struct CasebookUpdate {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub status: Option<String>,
    pub pinned_charts: Option<String>,
    pub bubbleup_diffs: Option<String>,
    pub patterns: Option<String>,
    pub sample_req_ids: Option<String>,
    pub hypotheses: Option<String>,
    pub unknowns: Option<String>,
    pub confidence: Option<String>,
    pub coverage: Option<String>,
    pub limitation: Option<String>,
}

fn load(
    runtime: &impl Runtime,
    service_id: &str,
) -> Result<(Option<String>, Vec<Casebook>), Error> {
    let key = format!("casebooks:{service_id}");
    match runtime
        .admin_get(&key)
        .map_err(|_| Error::new(500, "storage_error"))?
    {
        Some(record) => {
            let list =
                serde_json::from_value::<Vec<Casebook>>(record.value.clone()).unwrap_or_default();
            Ok((Some(record.generation), list))
        }
        None => Ok((None, Vec::new())),
    }
}

fn valid_status(status: &str) -> bool {
    matches!(status, "open" | "mitigated" | "resolved")
}

fn valid_confidence(confidence: &str) -> bool {
    matches!(confidence, "high" | "medium" | "low")
}

fn scrub_json_or_ip(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    if let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(raw) {
        crate::mcp::scrub_json_value(&mut parsed);
        return crate::mcp::scrub_ip_text(&parsed.to_string());
    }
    crate::mcp::scrub_ip_text(raw)
}

fn redact_casebook(mut cb: Casebook) -> Casebook {
    cb.title = crate::mcp::scrub_ip_text(&cb.title);
    cb.summary = crate::mcp::scrub_ip_text(&cb.summary);
    cb.pinned_charts = scrub_json_or_ip(&cb.pinned_charts);
    cb.bubbleup_diffs = scrub_json_or_ip(&cb.bubbleup_diffs);
    cb.patterns = scrub_json_or_ip(&cb.patterns);
    cb.sample_req_ids = scrub_json_or_ip(&cb.sample_req_ids);
    cb.hypotheses = scrub_json_or_ip(&cb.hypotheses);
    cb.unknowns = scrub_json_or_ip(&cb.unknowns);
    cb.coverage = crate::mcp::scrub_ip_text(&cb.coverage);
    cb.limitation = crate::mcp::scrub_ip_text(&cb.limitation);
    cb
}

pub fn handle(
    runtime: &impl Runtime,
    service_id: &str,
    role: Role,
    request: &Request,
) -> Result<Response, Error> {
    let (path_only, query) = request
        .path
        .split_once('?')
        .unwrap_or((request.path.as_str(), ""));
    if !query.is_empty() {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            if k == "service_id" && !v.is_empty() && v != service_id {
                return Err(Error::new(403, "service_not_authorized"));
            }
        }
    }
    let mut parts: Vec<_> = path_only.split('/').filter(|p| !p.is_empty()).collect();
    if parts.last() == Some(&"") {
        parts.pop();
    }

    match (request.method.as_str(), parts.as_slice()) {
        ("GET", ["api", "casebooks"]) => {
            let (_, mut list) = load(runtime, service_id)?;
            list.sort_by(|a, b| {
                b.updated_at
                    .total_cmp(&a.updated_at)
                    .then_with(|| b.created_at.total_cmp(&a.created_at))
                    .then_with(|| b.id.cmp(&a.id))
            });
            let masked: Vec<Casebook> = if role == Role::AnalystNoPii {
                list.into_iter().map(redact_casebook).collect()
            } else {
                list
            };
            Ok(Response::json(
                200,
                &serde_json::to_value(&masked).unwrap_or(json!([])),
            ))
        }
        ("POST", ["api", "casebooks"]) => {
            if role != Role::Admin {
                return Err(Error::new(403, "role_not_authorized"));
            }
            let req: CasebookCreate = request
                .json()
                .map_err(|_| Error::new(400, "invalid_input"))?;
            if req.service_id != service_id {
                return Err(Error::new(403, "service_not_authorized"));
            }
            if !valid_status(&req.status) || !valid_confidence(&req.confidence) {
                return Err(Error::new(400, "invalid_input"));
            }

            let rand_bytes = runtime
                .random()
                .map_err(|_| Error::new(503, "random_unavailable"))?;
            let id = hex::encode(&rand_bytes[..16]);
            let now = runtime.now() as f64;

            let cb = Casebook {
                id: id.clone(),
                service_id: service_id.to_string(),
                title: req.title,
                summary: req.summary,
                status: req.status,
                pinned_charts: req.pinned_charts,
                bubbleup_diffs: req.bubbleup_diffs,
                patterns: req.patterns,
                sample_req_ids: req.sample_req_ids,
                hypotheses: req.hypotheses,
                unknowns: req.unknowns,
                confidence: req.confidence,
                coverage: req.coverage,
                limitation: req.limitation,
                created_by: "admin".to_string(),
                created_at: now,
                updated_at: now,
            };

            let (generation, mut list) = load(runtime, service_id)?;
            list.push(cb.clone());

            let key = format!("casebooks:{service_id}");
            let committed = runtime
                .admin_cas(&key, generation.as_deref(), &json!(list))
                .map_err(|_| Error::new(500, "storage_error"))?;
            if !committed {
                return Err(Error::new(409, "conflict"));
            }
            Ok(Response::json(200, &serde_json::to_value(&cb).unwrap()))
        }
        ("GET", ["api", "casebooks", id]) => {
            let (_, list) = load(runtime, service_id)?;
            if let Some(cb) = list.into_iter().find(|c| c.id == *id) {
                let out = if role == Role::AnalystNoPii {
                    redact_casebook(cb)
                } else {
                    cb
                };
                Ok(Response::json(200, &serde_json::to_value(&out).unwrap()))
            } else {
                Err(Error::new(404, "not_found"))
            }
        }
        ("PATCH", ["api", "casebooks", id]) => {
            if role != Role::Admin {
                return Err(Error::new(403, "role_not_authorized"));
            }
            let req: CasebookUpdate = request
                .json()
                .map_err(|_| Error::new(400, "invalid_input"))?;
            if req.status.as_deref().is_some_and(|s| !valid_status(s))
                || req
                    .confidence
                    .as_deref()
                    .is_some_and(|c| !valid_confidence(c))
            {
                return Err(Error::new(400, "invalid_input"));
            }
            let (generation, mut list) = load(runtime, service_id)?;

            if let Some(cb) = list.iter_mut().find(|c| c.id == *id) {
                if let Some(v) = req.title {
                    cb.title = v;
                }
                if let Some(v) = req.summary {
                    cb.summary = v;
                }
                if let Some(v) = req.status {
                    cb.status = v;
                }
                if let Some(v) = req.pinned_charts {
                    cb.pinned_charts = v;
                }
                if let Some(v) = req.bubbleup_diffs {
                    cb.bubbleup_diffs = v;
                }
                if let Some(v) = req.patterns {
                    cb.patterns = v;
                }
                if let Some(v) = req.sample_req_ids {
                    cb.sample_req_ids = v;
                }
                if let Some(v) = req.hypotheses {
                    cb.hypotheses = v;
                }
                if let Some(v) = req.unknowns {
                    cb.unknowns = v;
                }
                if let Some(v) = req.confidence {
                    cb.confidence = v;
                }
                if let Some(v) = req.coverage {
                    cb.coverage = v;
                }
                if let Some(v) = req.limitation {
                    cb.limitation = v;
                }

                cb.updated_at = runtime.now() as f64;

                let updated_cb = cb.clone();
                let key = format!("casebooks:{service_id}");
                let committed = runtime
                    .admin_cas(&key, generation.as_deref(), &json!(list))
                    .map_err(|_| Error::new(500, "storage_error"))?;
                if !committed {
                    return Err(Error::new(409, "conflict"));
                }
                Ok(Response::json(
                    200,
                    &serde_json::to_value(&updated_cb).unwrap(),
                ))
            } else {
                Err(Error::new(404, "not_found"))
            }
        }
        ("DELETE", ["api", "casebooks", id]) => {
            if role != Role::Admin {
                return Err(Error::new(403, "role_not_authorized"));
            }
            let (generation, mut list) = load(runtime, service_id)?;
            let initial_len = list.len();
            list.retain(|c| c.id != *id);
            if list.len() < initial_len {
                let key = format!("casebooks:{service_id}");
                let committed = runtime
                    .admin_cas(&key, generation.as_deref(), &json!(list))
                    .map_err(|_| Error::new(500, "storage_error"))?;
                if !committed {
                    return Err(Error::new(409, "conflict"));
                }
                Ok(Response::json(200, &json!({"ok": true})))
            } else {
                Err(Error::new(404, "not_found"))
            }
        }
        _ => Err(Error::new(404, "not_found")),
    }
}
