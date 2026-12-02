mod common;

use common::FixtureRuntime;
use fastly_log_analytics::{
    admin::{casebooks, ApiRequest, FosRequest},
    auth::Role,
    http::Request as AppRequest,
    shell::Runtime,
};
use serde_json::json;
use std::time::Duration;

#[test]
fn runtime_kv_matches_fixture_adapter_cas_contract() {
    let runtime = FixtureRuntime::new();

    assert!(runtime
        .adapter
        .cas("state:one", None, &json!({"n": 1}))
        .unwrap());
    let runtime_record = runtime.admin_get("state:one").unwrap().unwrap();
    let adapter_record = runtime.adapter.get("state:one").unwrap().unwrap();
    assert_eq!(runtime_record.generation, adapter_record.generation);
    assert_eq!(runtime_record.value, adapter_record.value);
    assert!(!runtime
        .admin_cas("state:one", Some("stale"), &json!({"n": 2}))
        .unwrap());
    let generation = runtime.admin_get("state:one").unwrap().unwrap().generation;
    assert!(runtime
        .admin_cas("state:one", Some(&generation), &json!({"n": 2}))
        .unwrap());
    assert_eq!(
        runtime.admin_get("state:one").unwrap().unwrap().value,
        json!({"n": 2})
    );
}

#[test]
fn runtime_fos_matches_fixture_adapter_for_reads_and_lists() {
    let runtime = FixtureRuntime::new();
    let created = runtime
        .admin_api(ApiRequest {
            method: "POST",
            path: "/resources/object-storage/access-keys",
            query: "",
            token: "fixture-token",
            body: Some(json!({
                "name": "fixture",
                "permission": "read-write-admin",
                "buckets": []
            })),
            timeout: Duration::from_secs(1),
        })
        .unwrap();
    let access_key = created.body["access_key"].as_str().unwrap();
    let secret_key = created.body["secret_key"].as_str().unwrap();
    let request = |method, key, body| FosRequest {
        method,
        region: "us-east-1",
        bucket: "fixture-bucket",
        key,
        query: "",
        access_key,
        secret_key,
        body,
        timeout: Duration::from_secs(1),
        response_limit: 4096,
        content_md5: None,
    };

    assert_eq!(
        runtime
            .admin_fos(request("PUT", "", vec![]))
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        runtime
            .admin_fos(request("PUT", "logs/one", b"payload".to_vec()))
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        runtime
            .admin_fos(request("GET", "logs/one", vec![]))
            .unwrap()
            .body,
        runtime.adapter.bucket_objects("fixture-bucket")["logs/one"]
    );
    assert_eq!(
        runtime.admin_fos(request("GET", "", vec![])).unwrap().body,
        runtime
            .adapter
            .fos(request("GET", "", vec![]))
            .unwrap()
            .body
    );
}

#[test]
fn casebooks_route_handles_query_string_and_service_scope() {
    let runtime = FixtureRuntime::new();
    let ok_req = AppRequest {
        method: "GET".into(),
        path: "/api/casebooks?service_id=svc-1".into(),
        headers: Default::default(),
        body: vec![],
    };
    let ok_resp = match casebooks::handle(&runtime, "svc-1", Role::Admin, &ok_req) {
        Ok(resp) => resp,
        Err(err) => panic!("expected 200, got {} {}", err.status, err.code),
    };
    assert_eq!(ok_resp.status, 200);

    let denied_req = AppRequest {
        method: "GET".into(),
        path: "/api/casebooks?service_id=other-svc".into(),
        headers: Default::default(),
        body: vec![],
    };
    match casebooks::handle(&runtime, "svc-1", Role::Admin, &denied_req) {
        Ok(resp) => panic!("expected 403, got {}", resp.status),
        Err(err) => assert_eq!(err.status, 403),
    }
}

fn casebook_req(method: &str, path: &str, body: serde_json::Value) -> AppRequest {
    AppRequest {
        method: method.into(),
        path: path.into(),
        headers: Default::default(),
        body: if body.is_null() {
            vec![]
        } else {
            serde_json::to_vec(&body).unwrap()
        },
    }
}

fn casebook_payload(title: &str, status: &str, confidence: &str) -> serde_json::Value {
    json!({
        "service_id": "svc-1",
        "title": title,
        "summary": "summary",
        "status": status,
        "pinned_charts": "[]",
        "bubbleup_diffs": "[]",
        "patterns": "[]",
        "sample_req_ids": "[]",
        "hypotheses": "[]",
        "unknowns": "[]",
        "confidence": confidence,
        "coverage": "complete",
        "limitation": "none",
    })
}

#[test]
fn casebooks_enforce_admin_writes_validation_scrubbing_and_ordering() {
    let runtime = FixtureRuntime::new();

    // 1. Role::Analyst gets 403 on POST/PATCH/DELETE and 200 on GET.
    let create_payload = casebook_payload("Edge 5xx", "open", "high");
    let analyst_post = casebooks::handle(
        &runtime,
        "svc-1",
        Role::Analyst,
        &casebook_req("POST", "/api/casebooks", create_payload.clone()),
    )
    .err()
    .unwrap();
    assert_eq!(analyst_post.status, 403);

    let created_resp = casebooks::handle(
        &runtime,
        "svc-1",
        Role::Admin,
        &casebook_req("POST", "/api/casebooks", create_payload),
    )
    .unwrap();
    assert_eq!(created_resp.status, 200);
    let created: serde_json::Value = serde_json::from_slice(&created_resp.body).unwrap();
    let id_a = created["id"].as_str().unwrap().to_string();

    for (method, path, body) in [
        (
            "PATCH",
            format!("/api/casebooks/{id_a}"),
            json!({ "title": "updated" }),
        ),
        ("DELETE", format!("/api/casebooks/{id_a}"), json!(null)),
    ] {
        let err = casebooks::handle(
            &runtime,
            "svc-1",
            Role::Analyst,
            &casebook_req(method, &path, body),
        )
        .err()
        .unwrap();
        assert_eq!(err.status, 403, "{method} {path} must reject Analyst");
    }

    assert_eq!(
        casebooks::handle(
            &runtime,
            "svc-1",
            Role::Analyst,
            &casebook_req("GET", "/api/casebooks", json!(null))
        )
        .unwrap()
        .status,
        200
    );
    assert_eq!(
        casebooks::handle(
            &runtime,
            "svc-1",
            Role::Analyst,
            &casebook_req("GET", &format!("/api/casebooks/{id_a}"), json!(null))
        )
        .unwrap()
        .status,
        200
    );

    // 2. Invalid status/confidence rejected on POST and PATCH with 400 invalid_input.
    for bad in [
        casebook_payload("bad status", "closed", "high"),
        casebook_payload("bad conf", "open", "certain"),
    ] {
        let err = casebooks::handle(
            &runtime,
            "svc-1",
            Role::Admin,
            &casebook_req("POST", "/api/casebooks", bad),
        )
        .err()
        .unwrap();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "invalid_input");
    }
    for bad_patch in [
        json!({ "status": "bogus" }),
        json!({ "confidence": "nope" }),
    ] {
        let err = casebooks::handle(
            &runtime,
            "svc-1",
            Role::Admin,
            &casebook_req("PATCH", &format!("/api/casebooks/{id_a}"), bad_patch),
        )
        .err()
        .unwrap();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "invalid_input");
    }

    // Rename id_a in KV so FixtureRuntime's constant random() doesn't collide on the next POST.
    let key = "casebooks:svc-1";
    let rec = runtime.admin_get(key).unwrap().unwrap();
    let mut initial_list: Vec<casebooks::Casebook> = serde_json::from_value(rec.value).unwrap();
    initial_list[0].id = "cb-a".into();
    assert!(runtime
        .admin_cas(
            key,
            Some(&rec.generation),
            &serde_json::to_value(&initial_list).unwrap()
        )
        .unwrap());

    // 3. Role::AnalystNoPii scrubs IPv6 and trailing-dot IPv4 on list and detail.
    let mut pii_payload = casebook_payload(
        "Traffic from 2001:db8::1 and 1.2.3.4.",
        "mitigated",
        "medium",
    );
    pii_payload["summary"] = json!("Encoded 2001%3Adb8%3A%3A1 and 10.20.30.40.");
    pii_payload["pinned_charts"] = json!(json!([{
        "id": "ev-pii",
        "kind": "query",
        "title": "Session trace",
        "edge_sid": "secret-edge-sid",
        "cookie_session": "secret-cookie-sess",
        "cid": "secret-cid",
        "client_ip": "198.51.100.42"
    }])
    .to_string());
    let pii_resp = casebooks::handle(
        &runtime,
        "svc-1",
        Role::Admin,
        &casebook_req("POST", "/api/casebooks", pii_payload),
    )
    .unwrap();
    let pii_cb: serde_json::Value = serde_json::from_slice(&pii_resp.body).unwrap();
    let id_b = pii_cb["id"].as_str().unwrap().to_string();

    let no_pii_detail: serde_json::Value = serde_json::from_slice(
        &casebooks::handle(
            &runtime,
            "svc-1",
            Role::AnalystNoPii,
            &casebook_req("GET", &format!("/api/casebooks/{id_b}"), json!(null)),
        )
        .unwrap()
        .body,
    )
    .unwrap();
    assert_eq!(
        no_pii_detail["title"],
        "Traffic from [REDACTED_IP] and [REDACTED_IP]."
    );
    assert_eq!(
        no_pii_detail["summary"],
        "Encoded [REDACTED_IP] and [REDACTED_IP]."
    );
    let scrubbed_charts = no_pii_detail["pinned_charts"].as_str().unwrap();
    assert!(!scrubbed_charts.contains("secret-edge-sid"));
    assert!(!scrubbed_charts.contains("secret-cookie-sess"));
    assert!(!scrubbed_charts.contains("secret-cid"));
    assert!(!scrubbed_charts.contains("198.51.100.42"));
    assert!(scrubbed_charts.contains("[REDACTED_PII]"));

    let no_pii_list: Vec<casebooks::Casebook> = serde_json::from_slice(
        &casebooks::handle(
            &runtime,
            "svc-1",
            Role::AnalystNoPii,
            &casebook_req("GET", "/api/casebooks", json!(null)),
        )
        .unwrap()
        .body,
    )
    .unwrap();
    let no_pii_b = no_pii_list.iter().find(|c| c.id == id_b).unwrap();
    assert_eq!(
        no_pii_b.title,
        "Traffic from [REDACTED_IP] and [REDACTED_IP]."
    );
    assert_eq!(no_pii_b.summary, "Encoded [REDACTED_IP] and [REDACTED_IP].");

    // 4. GET /api/casebooks sorts by updated_at DESC, created_at DESC, id DESC.
    let rec = runtime.admin_get(key).unwrap().unwrap();
    let mut list: Vec<casebooks::Casebook> = serde_json::from_value(rec.value).unwrap();
    list[0].updated_at = 10.0;
    list[0].created_at = 10.0;
    list[1].updated_at = 20.0;
    list[1].created_at = 5.0;
    let mut cb_tie = list[0].clone();
    cb_tie.id = "zzz".into();
    cb_tie.updated_at = 20.0;
    cb_tie.created_at = 5.0;
    list.push(cb_tie);
    assert!(runtime
        .admin_cas(
            key,
            Some(&rec.generation),
            &serde_json::to_value(&list).unwrap()
        )
        .unwrap());

    let listed: Vec<casebooks::Casebook> = serde_json::from_slice(
        &casebooks::handle(
            &runtime,
            "svc-1",
            Role::Analyst,
            &casebook_req("GET", "/api/casebooks", json!(null)),
        )
        .unwrap()
        .body,
    )
    .unwrap();
    assert_eq!(listed[0].updated_at, 20.0);
    assert_eq!(listed[0].id, "zzz");
    assert_eq!(listed[1].id, list[1].id);
    assert_eq!(listed[2].id, "cb-a");
}
