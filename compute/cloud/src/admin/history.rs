use super::{rfc3339_from_secs, Job, Service, MAX_HISTORY_ENTRIES};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const FORMAT_LIMIT: usize = 20;
const RETENTION: &[&str] = &["log_retention_days", "rum_retention_days", "delete_after"];

fn fields(snapshot: &Value) -> BTreeSet<String> {
    if snapshot["logging_enabled"] == false {
        return BTreeSet::new();
    }
    // Older deployed snapshots predate frozen IDs. Never use the pending service's IDs.
    match snapshot["active_log_field_ids"].as_array() {
        Some(ids) => ids
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        None => crate::catalog::active_log_field_ids(&snapshot["log_fields"])
            .into_iter()
            .collect(),
    }
}

fn groups(snapshot: &Value) -> Vec<&str> {
    let config = &snapshot["log_fields"];
    let selected = config["groups"].as_array().or_else(|| {
        let preset = config["preset"].as_str()?;
        crate::catalog::data()["presets"][preset]["groups"].as_array()
    });
    crate::catalog::loggable_group_ids()
        .into_iter()
        .filter(|id| selected.is_some_and(|list| list.iter().any(|g| g == *id)))
        .collect()
}

fn changes(before: &Value, after: &Value, keys: &[&str]) -> Value {
    let mut diff = json!({});
    for &key in keys {
        if before[key] != after[key] {
            diff[key] = json!({"from":before[key], "to":after[key]});
        }
    }
    diff
}

pub(super) fn retention_changes(previous: &Value, service: &Service) -> Option<Value> {
    let current = json!({
        "log_retention_days":service.log_retention_days,
        "rum_retention_days":service.rum_retention_days,
        "delete_after":service.delete_after
    });
    let diff = changes(previous, &current, RETENTION);
    (diff != json!({})).then_some(diff)
}

pub(super) fn retention_event(value: &mut Value, diff: Option<Value>) {
    if let Some(details) = diff {
        let audit = &value["_audit"];
        value["_audit"]["service_events"] = json!([{
            "at":audit["at"], "actor":audit["actor"], "event":"cron_settings_update", "details":details
        }]);
    }
}

pub(super) fn completed(previous: &Value, value: &mut Value, job: &Job) {
    if job.dry_run || !job.activate {
        return;
    }
    retention_event(value, job.retention_changes.clone());
    let (Some(version), Some(at)) = (job.draft_version, job.activated_at) else {
        return;
    };
    let mut events = vec![];
    let mut push = |event: &str, details: Value| {
        events.push(json!({"at":at, "actor":job.actor, "event":event, "details":details}));
    };
    let before = &previous["deployed_snapshot"];
    if job.kind == "provision" {
        push(
            "provision",
            json!({
                "version":version, "fos_bucket_name":value["fos_bucket"], "fos_prefix":value["fos_prefix"],
                "fos_region":value["fos_region"], "sample_rate":value["sample_rate"],
                "log_period":value["log_period"], "edge_only":value["edge_only"],
                "log_retention_days":value["log_retention_days"], "delete_after":value["delete_after"],
                "log_fields":{"groups":groups(value)}
            }),
        );
        if value["logging_enabled"] == true {
            push(
                "log_format_change",
                json!({
                    "source":"provisioning", "version":version,
                    "groups_before":[], "groups_after":groups(value),
                    "fields_added":[], "fields_removed":[]
                }),
            );
        }
    } else if job.kind == "teardown" {
        push("teardown", json!({"version":version}));
    } else if before.is_object() {
        let old = fields(before);
        let new = fields(value);
        if old != new {
            push(
                "log_format_change",
                json!({
                    "source":"reconciler", "version":version,
                    "groups_before":groups(before), "groups_after":groups(value),
                    "fields_added":new.difference(&old).collect::<Vec<_>>(),
                    "fields_removed":old.difference(&new).collect::<Vec<_>>()
                }),
            );
        }
        let mut diff = changes(
            before,
            value,
            &[
                "logging_enabled",
                "log_period",
                "sample_rate",
                "edge_only",
                "compression_codec",
                "wire_format",
            ],
        );
        if before["custom_condition"] != value["custom_condition"] {
            diff["custom_condition"] =
                json!({"from":"previous condition","to":"updated condition"});
        }
        if diff != json!({}) {
            diff["log_fields_deployed"] = (old != new).into();
            push("logging_settings_update", diff);
        }
    }
    if events.is_empty() {
        events.push(
            json!({"at":at, "actor":job.actor, "event":"fastly_activation",
            "details":{"version":version, "previous_version":job.source_version}}),
        );
    }
    if let Some(retention) = value["_audit"]["service_events"].as_array_mut() {
        retention.extend(events);
    } else {
        value["_audit"]["service_events"] = events.into();
    }
}

pub(super) fn preserve(previous: &Value, value: &mut Value) {
    if let Some(history) = previous.get("_service_history") {
        value["_service_history"] = history.clone();
    }
}

pub(super) fn append(previous: &Value, value: &mut Value) {
    // The outbox is trimmed after archival. Keep the UI's bounded history in the same CAS.
    let Some(events) = value["_audit"]["service_events"].as_array() else {
        preserve(previous, value);
        return;
    };
    let seq = previous["_audit_outbox_base"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(
            previous["_audit_outbox"]
                .as_array()
                .map_or(0, |rows| rows.len() as u64),
        );
    let mut history = events.clone();
    for event in &mut history {
        event["seq"] = seq.into();
    }
    history.extend(
        previous["_service_history"]
            .as_array()
            .into_iter()
            .flatten()
            .cloned(),
    );
    let (mut formats, mut others) = (0, 0);
    history.retain(|item| {
        if item["event"] == "log_format_change" {
            formats += 1;
            formats <= FORMAT_LIMIT
        } else {
            others += 1;
            others <= MAX_HISTORY_ENTRIES - FORMAT_LIMIT
        }
    });
    value["_service_history"] = history.into();
}

pub(super) fn formats(record: &Value) -> Value {
    record["_service_history"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["event"] == "log_format_change")
        .take(FORMAT_LIMIT)
        .map(|item| {
            let mut details = item["details"].clone();
            details["changed_at"] = rfc3339_from_secs(item["at"].as_u64().unwrap_or(0)).into();
            details["changed_by"] = item["actor"].clone();
            details
        })
        .collect()
}
