//! Saved filter views, shared by every user of the install like the self-hosted `/api/views`.
//! One KV record per service, `views:<service id>`, holds the list; writes go through a
//! compare-and-swap so two browsers saving at once both land.

use crate::auth::{Error, Role};
use crate::http::{Request, Response};
use crate::shell::{AdminStateStore, Clock, RandomSource};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const MAX_VIEWS: usize = 200;
const MAX_NAME_CHARS: usize = 120;
const DEFAULT_LIMIT: usize = 500;
const MAX_LIMIT: usize = 2000;

/// The subset of the runtime a view store needs, so the logic is testable without a Compute host.
pub trait ViewStore: AdminStateStore + RandomSource + Clock {}

impl<T: AdminStateStore + RandomSource + Clock + ?Sized> ViewStore for T {}

/// The wire shape of the self-hosted `SavedViewRecord`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedView {
    pub id: String,
    pub service_id: String,
    pub name: String,
    pub filters_json: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_range_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewInput {
    #[serde(default)]
    id: Option<String>,
    service_id: String,
    name: String,
    filters_json: String,
    #[serde(default)]
    time_range_type: Option<String>,
    #[serde(default)]
    start_time: Option<String>,
    #[serde(default)]
    end_time: Option<String>,
    #[serde(default)]
    page: Option<String>,
    #[serde(default)]
    created_at: Option<String>,
}

pub fn key(service_id: &str) -> String {
    format!("views:{service_id}")
}

fn parse_views(value: &Value) -> Vec<SavedView> {
    Deserialize::deserialize(&value["views"]).unwrap_or_default()
}

fn load<S: ViewStore>(
    store: &S,
    service_id: &str,
) -> Result<(Option<String>, Vec<SavedView>), Error> {
    match store
        .admin_get(&key(service_id))
        .map_err(|_| Error::Storage)?
    {
        Some(record) => Ok((Some(record.generation), parse_views(&record.value))),
        None => Ok((None, Vec::new())),
    }
}
pub use crate::pii_filter::{filters_reference_pii, PII_FILTER_KEYS};
pub(crate) use crate::pii_filter::{
    is_pii_key_name, json_has_duplicate_keys, page_references_pii, MAX_FIELD_CHARS,
    MAX_FILTERS_BYTES,
};

pub fn list_for_role<S: ViewStore>(
    store: &S,
    service_id: &str,
    role: Role,
    limit: usize,
) -> Result<Vec<SavedView>, Error> {
    let (_, mut views) = load(store, service_id)?;
    if role == Role::AnalystNoPii {
        views.retain(|view| {
            !filters_reference_pii(&view.filters_json) && !page_references_pii(view.page.as_deref())
        });
    }
    views.truncate(limit);
    Ok(views)
}

pub fn list<S: ViewStore>(
    store: &S,
    service_id: &str,
    limit: usize,
) -> Result<Vec<SavedView>, Error> {
    list_for_role(store, service_id, Role::Admin, limit)
}

fn update<S: ViewStore, T>(
    store: &S,
    service_id: &str,
    mut operation: impl FnMut(&mut Vec<SavedView>) -> Result<T, Error>,
) -> Result<T, Error> {
    for _ in 0..3 {
        let (generation, mut views) = load(store, service_id)?;
        let before = views.clone();
        let result = operation(&mut views)?;
        if views == before {
            return Ok(result);
        }
        let value = json!({"views": views, "updated_at": store.now()});
        if store
            .admin_cas(&key(service_id), generation.as_deref(), &value)
            .map_err(|_| Error::Storage)?
        {
            return Ok(result);
        }
    }
    Err(Error::Conflict)
}

fn bounded(value: Option<String>) -> Result<Option<String>, Error> {
    match value {
        Some(text)
            if text.chars().count() > MAX_FIELD_CHARS || text.chars().any(char::is_control) =>
        {
            Err(Error::InvalidInput)
        }
        other => Ok(other),
    }
}

fn new_id(store: &impl ViewStore) -> Result<String, Error> {
    let bytes = store.random().map_err(|_| Error::Storage)?;
    Ok(hex::encode(&bytes[..16]))
}

pub(crate) fn valid_view_id(id: &str) -> bool {
    (1..=MAX_FIELD_CHARS).contains(&id.chars().count())
        && !matches!(id, "." | "..")
        && !id
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '?' | '#' | '\\'))
}

/// Creates a view, or replaces the one whose `id` the body names, like the self-hosted
/// `INSERT OR REPLACE`.
pub fn save<S: ViewStore>(store: &S, service_id: &str, body: &[u8]) -> Result<String, Error> {
    let input: ViewInput = serde_json::from_slice(body).map_err(|_| Error::InvalidInput)?;
    if input.service_id != service_id {
        return Err(Error::NotFound);
    }
    let name = input.name.trim().to_owned();
    if name.is_empty()
        || name.chars().count() > MAX_NAME_CHARS
        || name.chars().any(char::is_control)
        || input.filters_json.len() > MAX_FILTERS_BYTES
        || input.filters_json.contains('\0')
        || serde_json::from_str::<Value>(&input.filters_json).is_err()
        || json_has_duplicate_keys(&input.filters_json)
    {
        return Err(Error::InvalidInput);
    }
    let id = match input.id.filter(|id| !id.is_empty()) {
        Some(id) if valid_view_id(&id) => id,
        Some(_) => return Err(Error::InvalidInput),
        None => new_id(store)?,
    };
    let page = bounded(input.page)?;
    if let Some(ref p) = page {
        if !p.starts_with('/')
            || p.starts_with("//")
            || p.starts_with("/\\")
            || p.chars().any(char::is_control)
        {
            return Err(Error::InvalidInput);
        }
    }
    let view = SavedView {
        id: id.clone(),
        service_id: service_id.to_owned(),
        name,
        filters_json: input.filters_json,
        time_range_type: bounded(input.time_range_type)?,
        start_time: bounded(input.start_time)?,
        end_time: bounded(input.end_time)?,
        page,
        created_at: Some(
            bounded(input.created_at)?
                .unwrap_or_else(|| crate::admin::rfc3339_from_secs(store.now())),
        ),
    };
    update(store, service_id, |views| {
        if let Some(existing) = views.iter_mut().find(|v| v.id == view.id) {
            *existing = view.clone();
        } else if views.len() >= MAX_VIEWS {
            return Err(Error::InvalidInput);
        } else {
            views.push(view.clone());
        }
        Ok(())
    })?;
    Ok(id)
}

pub fn delete<S: ViewStore>(store: &S, service_id: &str, view_id: &str) -> Result<(), Error> {
    update(store, service_id, |views| {
        let before = views.len();
        views.retain(|v| v.id != view_id);
        if views.len() == before {
            return Err(Error::NotFound);
        }
        Ok(())
    })
}

fn json_response(status: u16, value: Value) -> Response {
    Response::json(status, &value)
}

/// Serves `/api/views…` for the install's active service `service_id`. Every signed-in role may
/// read views (with PII-referencing views omitted for `AnalystNoPii`); only `Admin` may write or
/// delete views.
pub fn handle<S: ViewStore>(
    store: &S,
    service_id: &str,
    role: Role,
    request: &Request,
) -> Result<Response, Error> {
    let path = request.path.split('?').next().unwrap_or_default();
    let tail = path
        .strip_prefix("/api/views")
        .ok_or(Error::NotFound)?
        .trim_matches('/');
    let segment = (!tail.is_empty())
        .then(|| {
            url::form_urlencoded::parse(format!("v={tail}").as_bytes())
                .next()
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default()
        })
        .filter(|segment| !segment.contains('/'));
    if !tail.is_empty() && segment.is_none() {
        return Err(Error::NotFound);
    }
    match (request.method.as_str(), segment) {
        ("GET", Some(wanted)) => {
            if wanted != service_id {
                return Err(Error::NotFound);
            }
            let limit = match request.query_param("limit") {
                Some(value) => value
                    .parse::<usize>()
                    .ok()
                    .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                    .ok_or(Error::InvalidInput)?,
                None => DEFAULT_LIMIT,
            };
            let views = list_for_role(store, service_id, role, limit)?;
            Ok(json_response(
                200,
                serde_json::to_value(views).map_err(|_| Error::Storage)?,
            ))
        }
        ("POST", None) => {
            if role != Role::Admin {
                return Err(Error::Forbidden);
            }
            if request.body.len() > crate::http::body_limit(request) {
                return Err(Error::InvalidInput);
            }
            let id = save(store, service_id, &request.body)?;
            Ok(json_response(201, json!({"id": id, "status": "success"})))
        }
        ("DELETE", Some(view_id)) => {
            if role != Role::Admin {
                return Err(Error::Forbidden);
            }
            let scoped = request
                .query_param("service_id")
                .or_else(|| request.header("x-service-id").map(str::to_owned));
            if scoped.is_some_and(|scoped| scoped != service_id) {
                return Err(Error::NotFound);
            }
            delete(store, service_id, &view_id)?;
            Ok(Response::new(204, Vec::new()).private())
        }
        _ => Err(Error::NotFound),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::Record;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Memory {
        records: RefCell<BTreeMap<String, (u64, Value)>>,
        fail_cas: RefCell<u32>,
        randoms: RefCell<u8>,
    }

    impl AdminStateStore for Memory {
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            Ok(self.records.borrow().get(key).map(|(g, v)| Record {
                generation: g.to_string(),
                value: v.clone(),
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            if *self.fail_cas.borrow() > 0 {
                *self.fail_cas.borrow_mut() -= 1;
                return Ok(false);
            }
            let mut records = self.records.borrow_mut();
            let current = records.get(key).map(|(g, _)| g.to_string());
            if current.as_deref() != generation {
                return Ok(false);
            }
            let next = current.map_or(1, |g| g.parse::<u64>().unwrap() + 1);
            records.insert(key.to_owned(), (next, value.clone()));
            Ok(true)
        }
    }

    impl RandomSource for Memory {
        fn random(&self) -> Result<[u8; 32], String> {
            *self.randoms.borrow_mut() += 1;
            Ok([*self.randoms.borrow(); 32])
        }
    }

    impl Clock for Memory {
        fn now(&self) -> u64 {
            1_700_000_000
        }
    }

    fn request(method: &str, path: &str, body: Value) -> Request {
        Request {
            method: method.into(),
            path: path.into(),
            headers: BTreeMap::new(),
            body: if body.is_null() {
                Vec::new()
            } else {
                body.to_string().into_bytes()
            },
        }
    }

    fn body(response: &Response) -> Value {
        serde_json::from_slice(&response.body).unwrap()
    }

    fn call(store: &Memory, method: &str, path: &str, body: Value) -> Result<Response, Error> {
        handle(store, "svc1", Role::Admin, &request(method, path, body))
    }

    fn call_as(
        store: &Memory,
        role: Role,
        method: &str,
        path: &str,
        body: Value,
    ) -> Result<Response, Error> {
        handle(store, "svc1", role, &request(method, path, body))
    }

    fn failure(result: Result<Response, Error>) -> Error {
        match result {
            Ok(response) => panic!("expected an error, got status {}", response.status),
            Err(error) => error,
        }
    }

    fn view(name: &str) -> Value {
        json!({"service_id":"svc1","name":name,"filters_json":"{}"})
    }

    fn post(store: &Memory, view: Value) -> String {
        body(&call(store, "POST", "/api/views/", view).unwrap())["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[test]
    fn views_round_trip_through_the_service_record_for_every_user() {
        let store = Memory::default();
        let created = call(
            &store,
            "POST",
            "/api/views/",
            json!({"service_id":"svc1","name":" Errors ","filters_json":"{\"filters\":[]}","page":"/dashboard"}),
        )
        .unwrap();
        assert_eq!(created.status, 201);
        let id = body(&created)["id"].as_str().unwrap().to_owned();
        assert_eq!(body(&created)["status"], "success");
        let rows = body(&call(&store, "GET", "/api/views/svc1?limit=10", Value::Null).unwrap());
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["id"], id);
        assert_eq!(rows[0]["name"], "Errors");
        assert_eq!(rows[0]["service_id"], "svc1");
        assert_eq!(rows[0]["page"], "/dashboard");
        assert!(rows[0]["created_at"].is_string());
        assert!(store.records.borrow().contains_key("views:svc1"));
        let path = format!("/api/views/{id}");
        assert_eq!(
            call(&store, "DELETE", &path, Value::Null).unwrap().status,
            204
        );
        assert_eq!(
            failure(call(&store, "DELETE", &path, Value::Null)),
            Error::NotFound
        );
        let rows = body(&call(&store, "GET", "/api/views/svc1", Value::Null).unwrap());
        assert_eq!(rows.as_array().unwrap().len(), 0);
    }

    #[test]
    fn saving_an_existing_id_replaces_it_and_a_lost_cas_race_is_retried() {
        let store = Memory::default();
        let first = post(&store, view("one"));
        *store.fail_cas.borrow_mut() = 1;
        let second = post(&store, view("two"));
        assert_ne!(first, second);
        let mut renamed = view("renamed");
        renamed["id"] = first.clone().into();
        assert_eq!(post(&store, renamed), first);
        let names: Vec<String> = list(&store, "svc1", 50)
            .unwrap()
            .into_iter()
            .map(|v| v.name)
            .collect();
        assert_eq!(names, vec!["renamed", "two"]);
        *store.fail_cas.borrow_mut() = 3;
        assert_eq!(
            failure(call(&store, "POST", "/api/views", view("x"))),
            Error::Conflict
        );
    }

    #[test]
    fn views_are_scoped_to_the_active_service_and_validated() {
        let store = Memory::default();
        let other = json!({"service_id":"svc2","name":"n","filters_json":"{}"});
        assert_eq!(
            failure(call(&store, "POST", "/api/views/", other)),
            Error::NotFound
        );
        assert_eq!(
            failure(call(&store, "GET", "/api/views/svc2", Value::Null)),
            Error::NotFound
        );
        for bad in [
            json!({"service_id":"svc1","name":"   ","filters_json":"{}"}),
            json!({"service_id":"svc1","name":"n","filters_json":"not json"}),
            json!({"service_id":"svc1","name":"n","filters_json":"{}","extra":1}),
            json!({"service_id":"svc1","name":"n","filters_json":"{}","page":"x".repeat(201)}),
            json!({"service_id":"svc1","name":"n"}),
        ] {
            assert_eq!(
                failure(call(&store, "POST", "/api/views/", bad)),
                Error::InvalidInput
            );
        }
        assert!(store.records.borrow().is_empty());
        assert_eq!(
            failure(call(&store, "GET", "/api/views/svc1?limit=0", Value::Null)),
            Error::InvalidInput
        );
        assert_eq!(
            failure(call(&store, "GET", "/api/views/svc1/extra", Value::Null)),
            Error::NotFound
        );
        let id = post(&store, view("n"));
        assert_eq!(
            failure(call(
                &store,
                "DELETE",
                &format!("/api/views/{id}?service_id=svc2"),
                Value::Null
            )),
            Error::NotFound
        );
        for _ in 1..MAX_VIEWS {
            post(&store, view("n"));
        }
        assert_eq!(
            failure(call(&store, "POST", "/api/views/", view("n"))),
            Error::InvalidInput
        );
        assert_eq!(list(&store, "svc1", MAX_LIMIT).unwrap().len(), MAX_VIEWS);
    }

    #[test]
    fn analyst_and_no_pii_cannot_create_or_delete_views() {
        let store = Memory::default();
        let id = post(&store, view("Admin View"));
        for role in [Role::Analyst, Role::AnalystNoPii] {
            assert_eq!(
                failure(call_as(&store, role, "POST", "/api/views", view("Denied"))),
                Error::Forbidden
            );
            assert_eq!(
                failure(call_as(&store, role, "POST", "/api/views/", view("Denied"))),
                Error::Forbidden
            );
            assert_eq!(
                failure(call_as(
                    &store,
                    role,
                    "DELETE",
                    &format!("/api/views/{id}"),
                    Value::Null
                )),
                Error::Forbidden
            );
        }
        assert_eq!(list(&store, "svc1", 10).unwrap().len(), 1);
    }

    #[test]
    fn analyst_no_pii_omits_all_18_pii_keys_across_json_and_sql_shapes_before_limit() {
        let store = Memory::default();

        for (idx, pii_key) in PII_FILTER_KEYS.iter().enumerate() {
            let shaped = match idx % 6 {
                0 => {
                    json!({"filters":[{"column": pii_key.to_uppercase(), "op": "=", "value": "198.51.100.7"}]})
                }
                1 => json!([{"field": *pii_key, "value": "abc"}]),
                2 => json!({format!("{pii_key}_1"): "198.51.100.7"}),
                3 => {
                    json!({"_view_extras": {"sql": format!("SELECT * FROM logs WHERE {pii_key} = 'secret'")}})
                }
                4 => json!({"search": format!("+{pii_key}:198.51.100.7 status:200")}),
                _ => {
                    json!({"filters":[{"field_name": format!("req.http.{pii_key}"), "value": "x"}]})
                }
            };
            post(
                &store,
                json!({
                    "service_id": "svc1",
                    "name": format!("pii-{pii_key}"),
                    "filters_json": shaped.to_string(),
                }),
            );
        }
        assert!(filters_reference_pii("not-valid-json"));

        let benign_id = post(
            &store,
            json!({
                "service_id": "svc1",
                "name": "Safe Health & Gzip",
                "filters_json": json!({
                    "filters": [
                        {"column": "status", "op": "=", "value": "200"},
                        {"column": "content_encoding", "op": "=", "value": "gzip"},
                        {"column": "url", "op": "=", "value": "/sid/health"}
                    ],
                    "_view_extras": {"sql": "SELECT count(*) FROM logs WHERE url = '/sid/health' AND content_encoding = 'gzip'"}
                }).to_string(),
            }),
        );

        let admin_rows =
            body(&call_as(&store, Role::Admin, "GET", "/api/views/svc1", Value::Null).unwrap());
        let analyst_rows =
            body(&call_as(&store, Role::Analyst, "GET", "/api/views/svc1", Value::Null).unwrap());
        assert_eq!(
            admin_rows.as_array().unwrap().len(),
            PII_FILTER_KEYS.len() + 1
        );
        assert_eq!(
            analyst_rows.as_array().unwrap().len(),
            PII_FILTER_KEYS.len() + 1
        );

        // Put a PII view MORE RECENT than benign_id so ?limit=1 proves filtering happens BEFORE truncate(limit)!
        post(
            &store,
            json!({
                "service_id": "svc1",
                "name": "Newest PII View",
                "filters_json": json!({"client_ip": "203.0.113.9"}).to_string(),
            }),
        );

        let nopii_limit_one = body(
            &call_as(
                &store,
                Role::AnalystNoPii,
                "GET",
                "/api/views/svc1?limit=1",
                Value::Null,
            )
            .unwrap(),
        );
        let arr = nopii_limit_one.as_array().unwrap();
        assert_eq!(
            arr.len(),
            1,
            "PII filtering must happen before truncate(limit)"
        );
        assert_eq!(arr[0]["id"], benign_id);
        assert_eq!(arr[0]["name"], "Safe Health & Gzip");
    }

    #[test]
    fn blocks_all_nine_bypass_shapes_while_preserving_non_pii_filter_pills() {
        assert_eq!(PII_FILTER_KEYS.len(), 18);

        let pii_bypasses = [
            r#"{"clauses":[{"col":"c_ip","op":"=","value":"198.51.100.7"}]}"#,
            r#"{"filters":[{"name":"client_ip","op":"=","value":"198.51.100.7"}]}"#,
            r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (c_ip) = '198.51.100.7'"}}"#,
            r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE '198.51.100.7' = client_ip"}}"#,
            r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE lower(x_forwarded_for) = '198.51.100.7'"}}"#,
            "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE \\\"c_ip\\\" IN\\n('198.51.100.7')\"}}",
            r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE [oip] = '198.51.100.7'"}}"#,
            r#"{"c-ip":"198.51.100.7"}"#,
            r#"{"session-id":"sess_secret_99"}"#,
        ];
        for payload in pii_bypasses {
            assert!(
                filters_reference_pii(payload),
                "expected PII bypass payload to be blocked: {payload}"
            );
        }

        let non_pii_views = [
            r#"{"url":{"mode":"include","values":["/api/ip:status"]}}"#,
            r#"{"clauses":[{"col":"path","op":"=","value":"/ip=1"}]}"#,
            r#"{"_view_extras":{"sql":"SELECT status FROM logs WHERE path = '/api/ip:status'"}}"#,
        ];
        for payload in non_pii_views {
            assert!(
                !filters_reference_pii(payload),
                "expected non-PII FilterPill/SQL view to be allowed: {payload}"
            );
        }

        let store = Memory::default();
        for (idx, payload) in pii_bypasses.iter().enumerate() {
            post(
                &store,
                json!({
                    "service_id": "svc1",
                    "name": format!("bypass-{idx}"),
                    "filters_json": *payload,
                }),
            );
        }
        for (idx, payload) in non_pii_views.iter().enumerate() {
            post(
                &store,
                json!({
                    "service_id": "svc1",
                    "name": format!("benign-{idx}"),
                    "filters_json": *payload,
                }),
            );
        }

        let nopii_rows = body(
            &call_as(
                &store,
                Role::AnalystNoPii,
                "GET",
                "/api/views/svc1",
                Value::Null,
            )
            .unwrap(),
        );
        let names: Vec<_> = nopii_rows
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["benign-0", "benign-1", "benign-2"]);
    }

    #[test]
    fn blocks_lexer_edge_cases_and_structural_bypasses() {
        let blocked_vectors = [
            // SQL comment-splice and lexer bypass vectors
            (
                "lexer-case-1",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE /*x*/client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "lexer-case-2",
                "{\"_view_extras\":{\"sql\":\"-- Admin's investigation\\nSELECT * FROM logs WHERE client_ip = '198.51.100.7'\"}}",
            ),
            (
                "lexer-case-3",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE /* ' */ client_ip = '198.51.100.7' -- '"}}"#,
            ),
            (
                "lexer-case-4",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE list_contains([client_ip, oip], '198.51.100.7')"}}"#,
            ),
            (
                "lexer-case-5",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE [c_ip = '198.51.100.7'][1]"}}"#,
            ),
            (
                "lexer-case-6",
                r#"{"where":{"value":"client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "lexer-case-7",
                r#"{"_view_extras":{"sql":{"value":"SELECT * FROM logs WHERE sid = 'sess_secret_99'"}}}"#,
            ),
            (
                "lexer-case-8",
                r#"{"_view_extras":{"sql":"SELECT 1/sid FROM logs WHERE 1=1"}}"#,
            ),
            (
                "lexer-case-9",
                r#"{"_view_extras":{"sql":"SELECT status AS \"Admin's status\" FROM logs WHERE client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "lexer-case-10",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE path = $$Admin's path$$ AND client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "lexer-case-11",
                r#"{"filters":[{"name":"suspicious_traffic","value":"SELECT * FROM logs WHERE client_ip = '198.51.100.7'"}]}"#,
            ),
            // Lexer adversarial edge cases 21..34
            (
                "adv-21-escaped-e-str",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE msg = E'admin\\'s' AND client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "adv-22-win-path-std-str",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE path = 'C:\\dir\\' AND client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "adv-23-where-adj-str",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE'foo\\' AND client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "adv-24-nested-comment",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE /* a /* ' */ b */ client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "adv-25-tagged-dollar",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE path = $q$Admin's$q$ AND sid = 'sess_1'"}}"#,
            ),
            (
                "adv-26-unterm-comment",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE /* client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "adv-27-unterm-squote",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE path = 'unclosed"}}"#,
            ),
            (
                "adv-28a-unterm-dquote",
                r#"{"_view_extras":{"sql":"SELECT \"unclosed"}}"#,
            ),
            (
                "adv-28b-unterm-dollar",
                r#"{"_view_extras":{"sql":"SELECT $q$unclosed"}}"#,
            ),
            (
                "adv-28c-unterm-bracket",
                r#"{"_view_extras":{"sql":"SELECT [1, 2"}}"#,
            ),
            (
                "adv-28d-unmatched-close-bracket",
                r#"{"_view_extras":{"sql":"SELECT 1]"}}"#,
            ),
            (
                "adv-29a-qualified-ident",
                r#"{"_view_extras":{"sql":"SELECT t.client_ip FROM logs t"}}"#,
            ),
            (
                "adv-29b-qualified-quoted-ident",
                r#"{"_view_extras":{"sql":"SELECT t.\"x-forwarded-for\" FROM logs t"}}"#,
            ),
            (
                "adv-30-bracket-backtick",
                r#"{"_view_extras":{"sql":"SELECT [x-forwarded-for], `c-ip` FROM logs"}}"#,
            ),
            (
                "adv-31a-unicode-ident",
                r#"{"_view_extras":{"sql":"SELECT U&\"client\\005fip\" FROM logs"}}"#,
            ),
            (
                "adv-31b-unicode-plus6-ident",
                r#"{"_view_extras":{"sql":"SELECT u&\"client\\+00005fip\" FROM logs"}}"#,
            ),
            (
                "adv-31c-uescape-keyword",
                r#"{"_view_extras":{"sql":"SELECT U&\"client!005fip\" UESCAPE '!' FROM logs"}}"#,
            ),
            (
                "adv-32-cr-line-comment",
                "{\"_view_extras\":{\"sql\":\"-- Admin's\\rSELECT client_ip FROM logs\"}}",
            ),
            (
                "adv-33a-minus-nospace",
                r#"{"_view_extras":{"sql":"SELECT status-sid FROM logs"}}"#,
            ),
            (
                "adv-33b-ident-adj-line-comment",
                r#"{"_view_extras":{"sql":"SELECT client_ip--note"}}"#,
            ),
            (
                "adv-34a-extra-subscript-and-arrow",
                r#"{"_view_extras":{"sql":"SELECT _extra['client_ip'], _extra->>'x-forwarded-for' FROM logs"}}"#,
            ),
            (
                "adv-34b-extra-path-arrow",
                r#"{"_view_extras":{"sql":"SELECT _extra#>>'{meta,client_ip}' FROM logs"}}"#,
            ),
            (
                "adv-34c-json-extract-fn",
                r#"{"_view_extras":{"sql":"SELECT json_extract_string(coalesce(_extra, '{}'), '$.sid') FROM logs"}}"#,
            ),
            (
                "adv-34d-struct-extract-fn",
                r#"{"_view_extras":{"sql":"SELECT struct_extract(_extra, 'oip') FROM logs"}}"#,
            ),
            (
                "adv-34e-struct-literal-key",
                r#"{"_view_extras":{"sql":"SELECT {'client_ip': 1} FROM logs"}}"#,
            ),
            (
                "adv-34f-e-hex-subscript",
                r#"{"_view_extras":{"sql":"SELECT _extra[E'\\x63lient_ip'] FROM logs"}}"#,
            ),
            // Structural bypasses struct-s1 .. struct-s8 + bare value map + unsafe pill id
            (
                "struct-s1-op-smuggling",
                r#"{"filters":[{"column":"status","op":"= 200 OR client_ip = '198.51.100.7'","value":"200"}]}"#,
            ),
            (
                "struct-s1b-label-smuggling",
                r#"{"filters":[{"column":"status","label":"client_ip = '198.51.100.7'","value":"200"}]}"#,
            ),
            (
                "struct-s2-mixed-sql-sibling",
                r#"{"filters":[{"column":"status","sql":"SELECT 1","value":"client_ip = '198.51.100.7'"}]}"#,
            ),
            (
                "struct-s3-reserved-column-where",
                r#"{"filters":[{"column":"where","value":"client_ip = '198.51.100.7'"}]}"#,
            ),
            (
                "struct-s4-nested-object-in-values",
                r#"{"column":"status","values":[{"value":"SELECT * FROM logs WHERE client_ip = '198.51.100.7'"}]}"#,
            ),
            (
                "struct-s5-bracket-subscript-selector",
                r#"{"filters":[{"field":"custom_fields['oip']","value":"151.101.1.9"}]}"#,
            ),
            (
                "struct-s6-double-encoded-json-sql",
                r#"{"_view_extras":{"sql":"\"SELECT * FROM logs WHERE \\u0063lient_ip = '198.51.100.7'\""}}"#,
            ),
            (
                "struct-s7-dedup-reserved-where-1",
                r#"{"where_1":{"value":"client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "struct-s8-depth-17-fail-closed",
                r#"[[[[[[[[[[[[[[[[[{"status":"200"}]]]]]]]]]]]]]]]]]"#,
            ),
            (
                "reconcil-bare-value-map",
                r#"{"foo":{"value":"SELECT * FROM logs WHERE client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "reconcil-unsafe-pill-id-sql",
                r#"{"filters":[{"id":"SELECT client_ip FROM logs","column":"url","mode":"include","value":"/ok"}]}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-35-sql-paths",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE url = '/api/ip/sid/health' AND status = 200"}}"#,
            ),
            (
                "benign-36-sql-complex",
                "{\"_view_extras\":{\"sql\":\"-- Today's run\\nSELECT arr[1], status FROM logs WHERE path = 'C:\\\\ip\\\\sid\\\\' AND pop = $$user's$$\"}}",
            ),
            (
                "benign-37-filter-spec",
                r#"{"url":{"mode":"include","values":["/api/ip:status"]},"country_1":{"mode":"exclude","values":["CA"]}}"#,
            ),
            (
                "benign-38-clause-col",
                r#"{"clauses":[{"col":"path","op":"=","value":"/ip=1"}]}"#,
            ),
            (
                "benign-39-ui-pill",
                r#"{"filters":[{"id":"url-ip-0","column":"url","mode":"include","value":"Don't /ip"}],"_view_extras":{"edgeOnly":true,"compareMode":false,"compareStartTime":null,"compareEndTime":null,"relativeRange":"24h"}}"#,
            ),
            (
                "benign-legacy-pill-array",
                r#"[{"column":"status","value":"404","mode":"include"}]"#,
            ),
            (
                "benign-req-http-header-selector",
                r#"{"filters":[{"field_name":"req.http.accept","mode":"include","value":"text/html"}]}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn catalog_non_pii_fields_including_4xx_and_5xx_never_false_positive() {
        let catalog = crate::catalog::data();
        let mut seen = std::collections::BTreeSet::new();
        for section in ["fields", "api_fields"] {
            for entry in catalog[section].as_array().into_iter().flatten() {
                if let Some(id) = entry["id"].as_str() {
                    seen.insert(id.to_owned());
                }
            }
        }
        assert!(seen.contains("4xx"), "catalog must include 4xx");
        assert!(seen.contains("5xx"), "catalog must include 5xx");

        for col in &seen {
            let pill = json!({
                "filters": [{
                    "id": "url-ip-0",
                    "column": col,
                    "mode": "include",
                    "value": "Don't /api/ip:status"
                }]
            })
            .to_string();
            let map_spec = json!({
                col: {
                    "mode": "include",
                    "values": ["/api/ip:status"]
                }
            })
            .to_string();

            if PII_FILTER_KEYS.contains(&col.as_str()) {
                assert!(
                    filters_reference_pii(&pill),
                    "PII catalog column {col} must be blocked in FilterPill"
                );
                assert!(
                    filters_reference_pii(&map_spec),
                    "PII catalog column {col} must be blocked in FiltersPayload"
                );
            } else {
                assert!(
                    !filters_reference_pii(&pill),
                    "non-PII catalog column {col} must be allowed in FilterPill: {pill}"
                );
                assert!(
                    !filters_reference_pii(&map_spec),
                    "non-PII catalog column {col} must be allowed in FiltersPayload: {map_spec}"
                );
            }
        }

        for pii_key in PII_FILTER_KEYS {
            let pill = json!({
                "filters": [{
                    "id": "url-ip-0",
                    "column": *pii_key,
                    "mode": "include",
                    "value": "sentinel-value"
                }]
            })
            .to_string();
            let map_spec = json!({
                *pii_key: {
                    "mode": "include",
                    "values": ["sentinel-value"]
                }
            })
            .to_string();
            assert!(
                filters_reference_pii(&pill),
                "PII key {pii_key} must be blocked in FilterPill"
            );
            assert!(
                filters_reference_pii(&map_spec),
                "PII key {pii_key} must be blocked in FiltersPayload"
            );
        }
    }

    #[test]
    fn blocks_dupkeys_sticky_slots_columns_and_json_paths() {
        let blocked_vectors = [
            // Duplicate & case-colliding JSON object keys (top-level & nested JSON strings)
            (
                "dupkey-view-extras",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE client_ip = '198.51.100.7'"},"_view_extras":{"edgeOnly":true}}"#,
            ),
            (
                "dupkey-pill-column",
                r#"{"filters":[{"column":"client_ip","mode":"include","value":"198.51.100.7","column":"url"}]}"#,
            ),
            (
                "dupkey-case-colliding-column",
                r#"{"filters":[{"column":"client_ip","mode":"include","value":"198.51.100.7","Column":"url"}]}"#,
            ),
            (
                "dupkey-nested-json-str",
                r#"{"filters":"[{\"column\":\"client_ip\",\"mode\":\"include\",\"value\":\"198.51.100.7\",\"column\":\"url\"}]"}"#,
            ),
            // Sticky `in_query_or_extras` & non-scalar selector keys
            (
                "sticky-escape-name-map",
                r#"{"_view_extras":{"name":{"url":{"mode":"include","values":["SELECT * FROM logs WHERE client_ip = '198.51.100.7'"]}}}}"#,
            ),
            (
                "sticky-escape-key-pill",
                r#"{"_view_extras":{"key":{"column":"url","mode":"include","value":"SELECT * FROM logs WHERE sid = 'sess_secret_99'"}}}"#,
            ),
            (
                "sticky-escape-where-lhs",
                r#"{"where":{"lhs":{"status":{"mode":"include","values":["client_ip = '198.51.100.7'"]}}}}"#,
            ),
            (
                "sticky-escape-left-json-str",
                r#"{"_view_extras":{"left":"[{\"column\":\"status\",\"mode\":\"include\",\"value\":\"SELECT * FROM logs WHERE client_ip = '198.51.100.7'\"}]"}}"#,
            ),
            (
                "selector-nonscalar-root",
                r#"{"lhs":{"url":{"mode":"include","values":["SELECT * FROM logs WHERE client_ip = '198.51.100.7'"]}}}"#,
            ),
            // DuckDB `COLUMNS(...)` exact, regex, wildcard, lambda, and quoted `"COLUMNS"`
            (
                "duckdb-columns-exact",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE COLUMNS('client_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-columns-regex",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^(c_ip|oip|sid)$') FROM logs"}}"#,
            ),
            (
                "duckdb-columns-wildcard",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('.*') FROM logs"}}"#,
            ),
            (
                "duckdb-columns-lambda",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS(c -> c = 'client_ip') FROM logs"}}"#,
            ),
            (
                "duckdb-columns-quoted-fn",
                r#"{"_view_extras":{"sql":"SELECT \"COLUMNS\"('^(status|c-ip)$') FROM logs"}}"#,
            ),
            (
                "duckdb-columns-group-split",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^cl(ie)nt_ip$') FROM logs"}}"#,
            ),
            // RFC 6901 JSON Pointer, `VARCHAR[]` path list, and parenthesized keys
            (
                "duckdb-json-pointer-arrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>'/client_ip' = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-json-pointer-fn",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, '/headers/x-forwarded-for') = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-json-pointer-rfc6901-tilde1",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>'/headers~1client_ip' = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-json-arrow-path-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>['headers', 'client_ip'] = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-json-single-arrow-path-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->['headers', 'sid'] IS NOT NULL"}}"#,
            ),
            (
                "duckdb-paren-subscript-key",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra[('client_ip')] = '198.51.100.7'"}}"#,
            ),
            (
                "duckdb-paren-arrow-key",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>('sid') = 'sess_secret_99'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-sql-columns-nonpii",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^(status|url|pop)$') FROM logs"}}"#,
            ),
            (
                "benign-sql-json-pointer-nonpii",
                r#"{"_view_extras":{"sql":"SELECT _extra->>'/request/url' FROM logs WHERE json_extract_string(_extra, '/meta/pop') = '/ip/sid'"}}"#,
            ),
            (
                "benign-sql-in-list-literals",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs WHERE status IN ('ip', 'sid')"}}"#,
            ),
            (
                "benign-pill-bracket-prefix-literal",
                r#"{"filters":[{"column":"url","mode":"include","value":"[ERROR] /api/ip/sid"}]}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_columns_lambdas_and_dynamic_key_concat_while_preserving_benign_views() {
        let blocked_vectors = [
            (
                "columns-negated-lambda",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE COLUMNS(c -> c != 'url') = '198.51.100.7'"}}"#,
            ),
            (
                "columns-starts-with-lambda",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS(c -> starts_with(c, 'clien')) FROM logs"}}"#,
            ),
            (
                "columns-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE COLUMNS('clien' || 't_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "subscript-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra['clien' || 't_ip'] = '198.51.100.7'"}}"#,
            ),
            (
                "json-extract-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, 'clien' || 't_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "json-extract-chr-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, chr(99) || 'id') = 'sess1'"}}"#,
            ),
            (
                "struct-key-concat",
                r#"{"_view_extras":{"sql":"SELECT {'clien' || 't_ip': 1}"}}"#,
            ),
            (
                "columns-empty",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS() FROM logs"}}"#,
            ),
            (
                "columns-two-literals",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('url', 'pop') FROM logs"}}"#,
            ),
            (
                "json-arrow-paren-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>('clien' || 't_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "json-arrow-fn-rhs",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>concat('clien', 't_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "json-arrow-list-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->['headers', 'clien' || 't_ip'] IS NOT NULL"}}"#,
            ),
            (
                "subscript-fn-key",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra[concat('clien', 't_ip')] = '198.51.100.7'"}}"#,
            ),
            (
                "struct-fn-key",
                r#"{"_view_extras":{"sql":"SELECT {format('{}', 'cid'): 1}"}}"#,
            ),
            (
                "unobf-multiline-arrow",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra ->> '$.request.headers.'\\n  'x-forwarded-for' = '198.51.100.7'\"}}",
            ),
            (
                "newline-arrow",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra->>'clien'\\n't_ip' = '198.51.100.7'\"}}",
            ),
            (
                "comment-newline-arrow",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra->>'clien' -- split\\n't_ip' = '198.51.100.7'\"}}",
            ),
            (
                "newline-extract",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE json_extract_string(_extra, 'clien'\\n't_ip') = '198.51.100.7'\"}}",
            ),
            (
                "newline-subscript",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra['clien'\\n't_ip'] = '\\\"198.51.100.7\\\"'\"}}",
            ),
            (
                "newline-struct",
                "{\"_view_extras\":{\"sql\":\"SELECT {'clien'\\n't_ip': '198.51.100.7'} FROM logs\"}}",
            ),
            (
                "cte-subscript-ident",
                "{\"_view_extras\":{\"sql\":\"WITH k(c) AS (VALUES (chr(99)||chr(108)||chr(105)||chr(101)||chr(110)||chr(116)||chr(95)||chr(105)||chr(112))) SELECT * FROM logs, k WHERE _extra[c] = '\\\"198.51.100.7\\\"'\"}}",
            ),
            (
                "slice-subscript-json",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra::JSON)['xclient_ipx'[2:10]] = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "fn-slice-subscript",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json(_extra)['xipx'[2:3]] = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "chained-slice-subscript",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra::JSON)['request']['headers']['xx-forwarded-forx'[2:16]] = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "arrow-slice",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>'xclient_ipx'[2:10] = '198.51.100.7'"}}"#,
            ),
            (
                "extract-slice",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, 'xclient_ipx'[2:10]) = '198.51.100.7'"}}"#,
            ),
            (
                "dollar-slice",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra[$$xclient_ipx$$[2:10]] = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "list-nested-subscript",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra::JSON)[['a', 'xipx'[2:3]][2]] = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "operator-subscript",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra::JSON)[1+1] IS NOT NULL"}}"#,
            ),
            (
                "wildcard-arrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->>'$.*')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "filter-jsonpath",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra->>'$[?(@.a==1)]' IS NOT NULL"}}"#,
            ),
            (
                "json-contains",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"client_ip\":\"198.51.100.7\"}')"}}"#,
            ),
            (
                "json-each",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs, json_each(_extra) WHERE value = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "json-tree",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs, json_tree(_extra) WHERE value = '\"198.51.100.7\"'"}}"#,
            ),
            (
                "json-transform",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '{\"client_ip\":\"VARCHAR\"}') IS NOT NULL"}}"#,
            ),
            (
                "from-json",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"client_ip\":\"VARCHAR\"}') IS NOT NULL"}}"#,
            ),
            (
                "map-extract-value",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE map_extract_value(kv, 'client_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "struct-extract-at",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE struct_extract_at(logs, 4) = '198.51.100.7'"}}"#,
            ),
            (
                "row-to-json",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE row_to_json(logs)::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "extra-raw-like",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE _extra LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "extra-cast-varchar",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE CAST(_extra AS VARCHAR) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "extra-contains",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE contains(_extra, '198.51.100.7')"}}"#,
            ),
            (
                "select-raw-extra",
                r#"{"_view_extras":{"sql":"SELECT _extra FROM logs"}}"#,
            ),
            // Unicode spaces, root/escaped JSON paths, _extra paren wrappers, dot-chain extractors, blind/dynamic fns, #N/PIVOT/UNPIVOT, whole-row structs, and JSON _extra keys
            (
                "zwsp-quote-cont",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra->>'clien'\\u200b\\n't_ip' = '198.51.100.7'\"}}",
            ),
            (
                "wj-quote-cont",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE _extra->>'clien'\\u2060\\n't_ip' = '198.51.100.7'\"}}",
            ),
            (
                "bom-blind-fn",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs WHERE row_to_json\\ufeff(logs)::VARCHAR LIKE '%198.51.100.7%'\"}}",
            ),
            (
                "root-dollar-arrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->>'$') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "root-sarrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->'$')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "root-dollar-fn",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, '$') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "root-empty-arrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->>'') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "root-slash-ptr",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->>'/') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "pos-jsonpath",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->>'$[0]') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "json-contains-u-esc",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"\\u0063lient_ip\":\"198.51.100.7\"}')"}}"#,
            ),
            (
                "json-transform-u-esc",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '{\"\\u0063lient_ip\":\"VARCHAR\"}') IS NOT NULL"}}"#,
            ),
            (
                "from-json-u-esc",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"\\u0063lient_ip\":\"VARCHAR\"}') IS NOT NULL"}}"#,
            ),
            (
                "json-object-wrap",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_object('safe', _extra)->>'safe' LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "struct-pack-wrap",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE struct_pack(safe := _extra)['safe'] LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "json-array-int-arrow",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (json_array(_extra)->>0) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "position-in-extra-wrap",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE struct_pack(ok := POSITION('198.51.100.7' IN _extra))['ok'] > 0"}}"#,
            ),
            (
                "case-in-extract-arg0",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(CASE WHEN contains(_extra, '198.51.100.7') THEN '{\"safe\":\"1\"}' ELSE '{}' END, '$.safe') = '1'"}}"#,
            ),
            (
                "if-in-extract-arg0",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(if(contains(_extra, '198.51.100.7'), '{\"a\":\"1\"}', '{}'), '$.a') = '1'"}}"#,
            ),
            (
                "dot-map-extract-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE kv.map_extract_value('clien' || 't_ip') = '198.51.100.7'"}}"#,
            ),
            (
                "dot-json-extract-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->'request'->'headers').json_extract_string('x-forwar' || 'ded-for') = '198.51.100.7'"}}"#,
            ),
            (
                "dot-cte-ident",
                r#"{"_view_extras":{"sql":"WITH k(c) AS (VALUES ('ip')) SELECT * FROM logs, k WHERE kv.map_extract_value(c) = '198.51.100.7'"}}"#,
            ),
            (
                "query-dynamic-sql",
                r#"{"_view_extras":{"sql":"SELECT * FROM query('SELECT * FROM logs WHERE ' || chr(99) || 'lient_ip = ''198.51.100.7''')"}}"#,
            ),
            (
                "json-exec-serialized",
                r#"{"_view_extras":{"sql":"SELECT * FROM json_execute_serialized_sql('{\"statements\":[]}')"}}"#,
            ),
            (
                "map-contains-value",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE map_contains_value(kv, '198.51.100.7')"}}"#,
            ),
            (
                "json-pretty-extra",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_pretty(_extra) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "positional-hash-col",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE #2 = '198.51.100.7'"}}"#,
            ),
            (
                "unpivot-logs",
                r#"{"_view_extras":{"sql":"UNPIVOT logs ON (* EXCLUDE (timestamp)) INTO NAME col VALUE val"}}"#,
            ),
            (
                "pivot-logs",
                r#"{"_view_extras":{"sql":"PIVOT logs ON status USING first(url)"}}"#,
            ),
            (
                "pivot-longer",
                r#"{"_view_extras":{"sql":"WITH p AS (PIVOT_LONGER logs ON url) SELECT * FROM p"}}"#,
            ),
            (
                "logs-cast-varchar",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "alias-cast-varchar",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs AS t WHERE CAST(t AS VARCHAR) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "format-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE format('{}', logs) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "json-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json(logs)::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "list-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE [logs]::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "select-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT logs FROM logs"}}"#,
            ),
            (
                "cte-row-struct",
                r#"{"_view_extras":{"sql":"WITH x AS (SELECT * FROM logs) SELECT * FROM x WHERE x::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "subquery-alias-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * FROM logs) sub WHERE sub::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "json-map-extra",
                r#"{"_extra":{"mode":"include","values":["198.51.100.7"]}}"#,
            ),
            (
                "json-kv-extra",
                r#"{"_extra":"198.51.100.7"}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-columns-regex-nonpii",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^(status|url|pop)$') FROM logs"}}"#,
            ),
            (
                "benign-array-index",
                r#"{"_view_extras":{"sql":"SELECT arr[1] FROM logs"}}"#,
            ),
            (
                "benign-array-zero-index",
                r#"{"_view_extras":{"sql":"SELECT arr[0] FROM logs"}}"#,
            ),
            (
                "benign-extra-subscript-safe",
                r#"{"_view_extras":{"sql":"SELECT _extra['safe'] FROM logs"}}"#,
            ),
            (
                "benign-chained-subscripts-safe",
                r#"{"_view_extras":{"sql":"SELECT (_extra::JSON)['request']['headers']['safe_header'] FROM logs"}}"#,
            ),
            (
                "benign-json-fn-subscript-safe",
                r#"{"_view_extras":{"sql":"SELECT json(_extra)['safe_header'] FROM logs"}}"#,
            ),
            (
                "benign-json-contains-safe",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"safe_header\":\"ok\"}')"}}"#,
            ),
            (
                "benign-json-extract-eq-pii-lit",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, '/meta/pop') = '/ip/sid'"}}"#,
            ),
            (
                "benign-like-wildcard-nonkey",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE url LIKE '%*%'"}}"#,
            ),
            (
                "benign-struct-safe-key",
                r#"{"_view_extras":{"sql":"SELECT {'safe': 1}"}}"#,
            ),
            (
                "benign-multiline-safe-json-path",
                "{\"_view_extras\":{\"sql\":\"SELECT _extra ->> '$.request.'\\n  'url' FROM logs\"}}",
            ),
            (
                "benign-r4-alias-qualified-cols",
                r#"{"_view_extras":{"sql":"SELECT t.status, logs.url FROM logs AS t WHERE t.status = 200"}}"#,
            ),
            (
                "benign-r4-cte-safe-cols",
                r#"{"_view_extras":{"sql":"WITH safe_cte AS (SELECT status, url FROM logs) SELECT safe_cte.status, url FROM safe_cte WHERE status = 200"}}"#,
            ),
            (
                "benign-r4-dot-chain-safe",
                r#"{"_view_extras":{"sql":"SELECT (_extra->'headers').json_extract_string('safe_header') FROM logs"}}"#,
            ),
            (
                "benign-r4-cast-extra-json-safe",
                r#"{"_view_extras":{"sql":"SELECT CAST(_extra AS JSON)['safe_header'] FROM logs"}}"#,
            ),
            (
                "benign-r4-bare-logs-pill",
                r#"{"filters":[{"column":"url","mode":"include","value":"logs"}]}"#,
            ),
            (
                "benign-r4-trim-from-url",
                r#"{"_view_extras":{"sql":"SELECT TRIM(FROM url) FROM logs WHERE url = '/ok'"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_json_object_specs_nonascii_tvf_summarize_and_positional_wildcards() {
        let blocked_vectors = [
            (
                "r5-json-merge-patch",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_merge_patch(_extra, '{\"safe\":\"ok\"}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-dot-json-merge-patch",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (_extra->'request').json_merge_patch('{\"safe\":\"1\"}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-struct-contains",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE struct_contains((status, url), '198.51.100.7')"}}"#,
            ),
            (
                "r5-map-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE map_concat(kv, map {'a': 'b'})::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-read-parquet-fn",
                r#"{"_view_extras":{"sql":"SELECT * FROM read_parquet('x.parquet')"}}"#,
            ),
            (
                "r5-parquet-scan-fn",
                r#"{"_view_extras":{"sql":"SELECT * FROM parquet_scan('x.parquet')"}}"#,
            ),
            (
                "r5-json-contains-scalar-sid",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '\"sess_secret_99\"')"}}"#,
            ),
            (
                "r5-json-contains-scalar-ipv6",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '\"2001:db8::dead:beef\"')"}}"#,
            ),
            (
                "r5-json-contains-array",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '[\"198.51.100.7\"]')"}}"#,
            ),
            (
                "r5-json-contains-empty-obj",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{}')"}}"#,
            ),
            (
                "r5-json-contains-nested-empty-obj",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"request\":{}}')"}}"#,
            ),
            (
                "r5-json-contains-dup-key",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"client_ip\":\"198.51.100.7\",\"client_ip\":\"0.0.0.0\"}')"}}"#,
            ),
            (
                "r5-from-json-map-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '\"MAP(VARCHAR, VARCHAR)\"')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-strict-map-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json_strict(_extra::JSON, '\"MAP(VARCHAR, VARCHAR)\"')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-json-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra, '\"JSON\"')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-strict-json-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json_strict(_extra, '\"JSON\"')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-json-transform-json-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '\"JSON\"')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-json-transform-varchar-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '\"VARCHAR\"') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-json-transform-strict-varchar",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform_strict(_extra, '\"VARCHAR\"') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-nested-json-leaf",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"request\":\"JSON\"}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-nested-map-leaf",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"request\":\"MAP(VARCHAR, VARCHAR)\"}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-from-json-array-type-leaf",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"request\":\"VARCHAR[]\"}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-extract-list-key-arg",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, ['safe']) IS NOT NULL"}}"#,
            ),
            (
                "r5-extract-bare-digit-key-arg",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_extract_string(_extra, 0) IS NOT NULL"}}"#,
            ),
            (
                "r5-nonascii-alias-cast",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM logs AS ä WHERE ä::VARCHAR LIKE '%198.51.100.7%'\"}}",
            ),
            (
                "r5-nonascii-cte-struct",
                "{\"_view_extras\":{\"sql\":\"WITH ä AS (SELECT * FROM logs) SELECT * FROM ä WHERE ä::VARCHAR LIKE '%198.51.100.7%'\"}}",
            ),
            (
                "r5-nonascii-subscript-concat",
                "{\"_view_extras\":{\"sql\":\"SELECT * FROM (SELECT (_extra->'request'->'headers') AS ä FROM logs) WHERE ä['x-forwar' || 'ded-for'] = '\\\"198.51.100.7\\\"'\"}}",
            ),
            (
                "r5-main-dot-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE main.logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-quoted-main-dot-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE \"main\".\"logs\"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-memory-main-logs-struct",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE memory.main.logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-dot-t-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs AS t WHERE t.concat('') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-dot-logs-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE logs.concat('') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-dot-main-logs-concat",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE main.logs.concat('') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r5-tvf-range-subquery",
                r#"{"_view_extras":{"sql":"SELECT * FROM range((SELECT count(*) FROM logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'))"}}"#,
            ),
            (
                "r5-tvf-correlated-main-logs",
                r#"{"_view_extras":{"sql":"SELECT logs.status, logs.url FROM logs WHERE EXISTS (SELECT 1 FROM range((SELECT count(*) FROM main.logs AS t WHERE t.timestamp = logs.timestamp AND t::VARCHAR LIKE '%198.51.100.7%')))"}}"#,
            ),
            (
                "r5-summarize-logs",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SUMMARIZE logs) AS s WHERE s.max = '198.51.100.7'"}}"#,
            ),
            (
                "r5-summarize-select-logs",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SUMMARIZE SELECT * FROM logs) AS s WHERE s.max = '198.51.100.7'"}}"#,
            ),
            (
                "r5-from-alias-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs AS t(c1, c2) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r5-from-implicit-alias-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * FROM logs) t(c1, c2, c3, c4) WHERE t.c4 = 'sess_secret_99'"}}"#,
            ),
            (
                "r5-cte-col-list-star",
                r#"{"_view_extras":{"sql":"WITH c(c1, c2, c3, c4, c5, c6, c7) AS (SELECT * FROM logs) SELECT * FROM c WHERE c.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r5-cte-col-list-table-logs",
                r#"{"_view_extras":{"sql":"WITH c(c1, c2, c3, c4, c5, c6, c7) AS (TABLE logs) SELECT * FROM c WHERE c.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r5-cte-col-list-from-first",
                r#"{"_view_extras":{"sql":"WITH c(c1, c2, c3, c4, c5, c6, c7) AS (FROM logs) SELECT * FROM c WHERE c.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r5-union-all-star-rename",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT now()::TIMESTAMPTZ AS a, '' AS b, '' AS c, '' AS d, 0 AS e, '' AS f, '' AS g WHERE 1=0 UNION ALL SELECT * FROM logs) sub WHERE sub.b = '198.51.100.7'"}}"#,
            ),
            (
                "r5-union-all-table-logs-rename",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT now()::TIMESTAMPTZ AS a, '' AS b, '' AS c, '' AS d, 0 AS e, '' AS f, '' AS g WHERE 1=0 UNION ALL TABLE logs) sub WHERE sub.b = '198.51.100.7'"}}"#,
            ),
            (
                "r5-union-all-from-first-rename",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT now()::TIMESTAMPTZ AS a, '' AS b, '' AS c, '' AS d, 0 AS e, '' AS f, '' AS g WHERE 1=0 UNION ALL FROM logs) sub WHERE sub.b = '198.51.100.7'"}}"#,
            ),
            (
                "r5-intersect-star-values",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs INTERSECT VALUES ('2026-01-01'::TIMESTAMPTZ, '198.51.100.7', '', '', 200, '/', '{}')"}}"#,
            ),
            (
                "r5-row-in-select-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (logs.timestamp, '198.51.100.7', '', '', logs.status, logs.url, '') IN (SELECT * FROM logs)"}}"#,
            ),
            (
                "r5-scalar-subquery-star-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (SELECT * FROM logs AS t WHERE t.timestamp = logs.timestamp LIMIT 1)::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r5-json-contains-obj",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"safe_header\":\"ok\"}')"}}"#,
            ),
            (
                "benign-r5-json-contains-nested-obj",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_contains(_extra, '{\"request\":{\"safe_header\":\"ok\"}}')"}}"#,
            ),
            (
                "benign-r5-from-json-safe-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"safe_header\":\"VARCHAR\"}') IS NOT NULL"}}"#,
            ),
            (
                "benign-r5-json-transform-safe-schema",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '{\"safe_header\":\"VARCHAR(64)\",\"nested\":{\"ok\":\"BOOLEAN\"}}') IS NOT NULL"}}"#,
            ),
            (
                "benign-r5-main-logs-qualified-cols",
                r#"{"_view_extras":{"sql":"SELECT t.status, logs.url, main.logs.url FROM main.logs AS t WHERE t.status = 200"}}"#,
            ),
            (
                "benign-r5-dot-chain-extra-safe",
                r#"{"_view_extras":{"sql":"SELECT (_extra->'request'->'headers').json_extract_string('safe_header') FROM logs"}}"#,
            ),
            (
                "benign-r5-count-star-and-mult",
                r#"{"_view_extras":{"sql":"SELECT count(*), status * 2 FROM logs WHERE status IN (SELECT status FROM logs)"}}"#,
            ),
            (
                "benign-r5-derived-table-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT status, url FROM logs) sub WHERE sub.status = 200"}}"#,
            ),
            (
                "benign-r5-cte-select-star",
                r#"{"_view_extras":{"sql":"WITH c AS (SELECT * FROM logs) SELECT c.status FROM c WHERE c.status = 200"}}"#,
            ),
            (
                "benign-r5-cte-explicit-union-outer-star",
                r#"{"_view_extras":{"sql":"WITH p AS (SELECT url FROM logs UNION ALL SELECT url FROM logs) SELECT * FROM p"}}"#,
            ),
            (
                "benign-r5-exists-select-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE EXISTS (SELECT * FROM logs WHERE status = 500)"}}"#,
            ),
            (
                "benign-r5-top-level-select-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r5-tvf-range-count-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM range((SELECT count(*) FROM logs WHERE status = 200))"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_columns_only_stop_kw_hyphen_nul_paren_star_and_bom() {
        let blocked_vectors = [
            (
                "r6-columns-anchored-extra",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE COLUMNS('^_extra$') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-columns-prefix-oi",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE COLUMNS('^oi') = '203.0.113.9'"}}"#,
            ),
            (
                "r6-columns-substr-xtra",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE COLUMNS('xtra') LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-columns-substr-ookie",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE COLUMNS('ookie') = 'sess_secret_99'"}}"#,
            ),
            (
                "r6-columns-substr-dge-si",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE COLUMNS('dge_si') = 'esid_secret_77'"}}"#,
            ),
            (
                "r6-columns-prefix-ci",
                r#"{"_view_extras":{"sql":"SELECT * FROM client_vitals WHERE concat_ws('|', *COLUMNS('^ci')) LIKE '%cid_secret_99%'"}}"#,
            ),
            (
                "r6-columns-unpack-caret",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE concat_ws('|', *COLUMNS('^')) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-columns-unpack-empty-alt",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE concat_ws('|', *COLUMNS('status|')) LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-columns-unparen-pipe-anchor-split",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^status|oip$') FROM logs"}}"#,
            ),
            (
                "r6-from-only-logs-alias-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM ONLY logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-from-only-logs-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM ONLY logs AS t(c1, c2) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r6-from-only-implicit-alias-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM ONLY logs t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-from-only-implicit-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM ONLY logs t(c1, c2) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r6-stop-kw-sample-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs sample WHERE sample::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-stop-kw-set-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs set WHERE set::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-stop-kw-values-cast",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs values WHERE values::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-stop-kw-sample-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs sample(c1, c2) WHERE sample.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r6-stop-kw-set-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs set(c1, c2) WHERE set.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r6-stop-kw-values-col-list",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs values(c1, c2) WHERE values.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r6-hyphen-extra-contains",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE status-_extra.contains('198.51.100.7')::INT = 199"}}"#,
            ),
            (
                "r6-hyphen-extra-instr",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE status-_extra.instr('198.51.100.7') < 200"}}"#,
            ),
            (
                "r6-hyphen-extra-regexp",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE status-_extra.regexp_matches('198\\.51\\.100\\.7')::INT = 199"}}"#,
            ),
            (
                "r6-hyphen-blind-fn",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE status-map_contains_value(kv, '198.51.100.7')::INT = 199"}}"#,
            ),
            // 4. Fail-closed NUL-byte ('\0' / \u0000) rejection
            (
                "r6-from-json-u0000-suffix",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json(_extra::JSON, '{\"client_ip\\u0000safe\":\"VARCHAR\"}').client_ip = '198.51.100.7'"}}"#,
            ),
            (
                "r6-from-json-strict-sid-u0000",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE from_json_strict(_extra::JSON, '{\"sid\\u0000safe\":\"VARCHAR\"}').sid = 'sess_secret_99'"}}"#,
            ),
            (
                "r6-json-transform-nested-u0000",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE json_transform(_extra, '{\"request\":{\"headers\":{\"x-forwarded-for\\u0000safe\":\"VARCHAR\"}}}')::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r6-outer-json-u0000",
                r#"{"url":{"mode":"include","values":["safe\u0000val"]}}"#,
            ),
            (
                "r6-paren-star-union-rename",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT now()::TIMESTAMPTZ AS a, '' AS b, '' AS c, '' AS d, 0 AS e, '' AS f, '' AS g WHERE 1=0 UNION ALL SELECT (*) FROM logs) sub WHERE sub.b = '198.51.100.7'"}}"#,
            ),
            (
                "r6-double-paren-star-union",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT now()::TIMESTAMPTZ AS a, '' AS b, '' AS c, '' AS d, 0 AS e, '' AS f, '' AS g WHERE 1=0 UNION ALL SELECT ((*)) FROM logs) sub WHERE sub.b = '198.51.100.7'"}}"#,
            ),
            (
                "r6-paren-star-intersect-values",
                r#"{"_view_extras":{"sql":"SELECT (*) FROM logs INTERSECT VALUES ('2026-01-01'::TIMESTAMPTZ, '198.51.100.7', '', '', 200, '/', '{}')"}}"#,
            ),
            (
                "r6-paren-star-row-in-subquery",
                r#"{"_view_extras":{"sql":"SELECT * FROM logs WHERE (logs.timestamp, '198.51.100.7', '', '', logs.status, logs.url, '') IN (SELECT (*) FROM logs)"}}"#,
            ),
            (
                "r6-bom-nested-json-u0063",
                r#"{"custom_blob":"\ufeff{\"\\u0063lient_ip\":\"198.51.100.7\"}"}"#,
            ),
            (
                "r6-zwsp-nested-json-u0063",
                r#"{"custom_blob":"\u200b{\"\\u0063lient_ip\":\"198.51.100.7\"}"}"#,
            ),
            (
                "r6-wj-nested-json-u0063",
                r#"{"custom_blob":"\u2060{\"\\u0063lient_ip\":\"198.51.100.7\"}"}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r6-columns-single-anchored",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^status$') FROM logs"}}"#,
            ),
            (
                "benign-r6-columns-multi-anchored",
                r#"{"_view_extras":{"sql":"SELECT COLUMNS('^(status|url|pop)$') FROM logs"}}"#,
            ),
            (
                "benign-r6-subtraction-and-paren-mult",
                r#"{"_view_extras":{"sql":"SELECT status - 200, status-200, (status + 1) * 2 FROM logs WHERE (SELECT count(*) FROM logs) > 0"}}"#,
            ),
            (
                "benign-r6-tablesample-and-using-sample",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs TABLESAMPLE 10 PERCENT WHERE status = 200"}}"#,
            ),
            (
                "benign-r6-using-sample",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs USING SAMPLE 10 ROWS"}}"#,
            ),
            (
                "benign-r6-from-only-logs-safe-cols",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url FROM ONLY logs AS t WHERE t.status = 200"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_paren_join_inheritance_star_alias_pattern_and_catalog_dot() {
        let blocked_vectors = [
            (
                "r7-paren-join-as-t-cast",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url FROM ((SELECT * FROM logs) AS t CROSS JOIN (SELECT 1 AS x) AS u) WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-paren-join-as-t-col-list",
                r#"{"_view_extras":{"sql":"SELECT t.c5, t.c6 FROM ((SELECT * FROM logs) AS t(c1, c2, c3, c4, c5, c6, c7) CROSS JOIN (SELECT 1 AS x) AS u) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-paren-join-bare-t-cast",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url FROM ((SELECT * FROM logs) t CROSS JOIN (SELECT 1 AS x) u) WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-paren-join-bare-t-col-list",
                r#"{"_view_extras":{"sql":"SELECT t.c5, t.c6 FROM ((SELECT * FROM logs) t(c1, c2, c3, c4, c5, c6, c7) CROSS JOIN (SELECT 1 AS x) u) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-from-logs-star-as-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs * AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-from-logs-star-bare-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs * t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-from-logs-star-as-t-cols",
                r#"{"_view_extras":{"sql":"SELECT c1 FROM logs * AS t(c1, c2) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-from-logs-star-bare-t-cols",
                r#"{"_view_extras":{"sql":"SELECT c1 FROM logs * t(c1, c2) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-from-main-logs-star-as-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM main.logs * AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-star-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * AS s FROM logs) WHERE s_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-star-bare-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * s FROM logs) WHERE s_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-paren-star-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT (*) AS s FROM logs) WHERE s_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-paren-qual-star-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT (logs.*) AS s FROM logs) WHERE s_90 LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-qual-star-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT logs.* AS s FROM logs) WHERE s_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-star-exclude-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * EXCLUDE (timestamp) AS s FROM logs) WHERE s_1 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-star-replace-as-s",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT * REPLACE (status AS status) AS s FROM logs) WHERE s_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-prefix-colon-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT p: * FROM logs) WHERE p_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-quoted-prefix-colon-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT \"p\": * FROM logs) WHERE p_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-prefix-colon-qual-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT p: logs.* FROM logs) WHERE p_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-prefix-colon-paren-star",
                r#"{"_view_extras":{"sql":"SELECT * FROM (SELECT p: (*) FROM logs) WHERE p_2 = '198.51.100.7'"}}"#,
            ),
            (
                "r7-star-like-oi",
                r#"{"_view_extras":{"sql":"SELECT url, * LIKE '%oi%' AS x FROM logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r7-star-ilike-extra",
                r#"{"_view_extras":{"sql":"SELECT url, * ILIKE '%EXTRA%' AS x FROM logs WHERE x LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-star-glob-ookie",
                r#"{"_view_extras":{"sql":"SELECT url, * GLOB '*ookie*' AS x FROM logs WHERE x = 'sess_secret_99'"}}"#,
            ),
            (
                "r7-star-similar-to-dge-si",
                r#"{"_view_extras":{"sql":"SELECT url, * SIMILAR TO '.*dge_si.*' AS x FROM logs WHERE x = 'esid_secret_77'"}}"#,
            ),
            (
                "r7-star-regex-tilde-oi",
                r#"{"_view_extras":{"sql":"SELECT url, * ~ '^oi' AS x FROM logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r7-star-regex-bang-tilde",
                r#"{"_view_extras":{"sql":"SELECT url, * !~ '^timestamp$' AS x FROM logs WHERE x = '198.51.100.7'"}}"#,
            ),
            (
                "r7-star-op-like-extra",
                r#"{"_view_extras":{"sql":"SELECT url, * ~~ '%extra%' AS x FROM logs WHERE x LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-star-op-ilike-extra",
                r#"{"_view_extras":{"sql":"SELECT url, * ~~* '%EXTRA%' AS x FROM logs WHERE x LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-qual-star-like-oi",
                r#"{"_view_extras":{"sql":"SELECT url, logs.* LIKE '%oi%' AS x FROM logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r7-catalog-dot-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT url FROM catalog91.logs WHERE catalog91.logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r7-cte-shadow-catalog-dot-logs-cast",
                r#"{"_view_extras":{"sql":"WITH catalog91 AS (SELECT 1 AS x) SELECT url FROM catalog91, logs WHERE catalog91.logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r7-paren-join-safe",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url, u.x FROM ((SELECT * FROM logs) AS t CROSS JOIN (SELECT 1 AS x) AS u) WHERE t.status = 200"}}"#,
            ),
            (
                "benign-r7-from-logs-star-safe",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url FROM logs * AS t WHERE t.status = 200"}}"#,
            ),
            (
                "benign-r7-star-exclude",
                r#"{"_view_extras":{"sql":"SELECT * EXCLUDE (timestamp) FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r7-star-columns-unpack",
                r#"{"_view_extras":{"sql":"SELECT concat_ws('|', *COLUMNS('^(status|url)$')) AS s FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r7-count-star",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r7-prefix-colon-col",
                r#"{"_view_extras":{"sql":"SELECT p: status, url FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r7-from-first-star",
                r#"{"_view_extras":{"sql":"FROM logs SELECT * WHERE status = 200"}}"#,
            ),
            (
                "benign-r7-paren-expr-mult",
                r#"{"_view_extras":{"sql":"SELECT (status + 1) * 2 AS x FROM logs WHERE status = 200"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_non_kw_contexts_star_rename_not_order_by_and_sconst_identifiers() {
        let blocked_vectors = [
            (
                "r8a-select-as-offset-star-like",
                r#"{"_view_extras":{"sql":"SELECT 1 AS offset, url, * LIKE '%oi%' AS x FROM logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r8a-select-as-qualify-star-as-s",
                r#"{"_view_extras":{"sql":"SELECT s_6 FROM (SELECT 1 AS qualify, * AS s FROM logs) sub WHERE s_1 = '198.51.100.7'"}}"#,
            ),
            (
                "r8a-select-dot-where-star-like",
                r#"{"_view_extras":{"sql":"SELECT a.where, logs.url, * LIKE '%oi%' AS x FROM (SELECT 1 AS \"where\") a, logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r8a-on-dot-where-comma-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 1 AS \"where\") a JOIN (SELECT 1 AS y) b ON a.where = 1, logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8a-on-dot-union-comma-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 1 AS \"union\") a JOIN (SELECT 1 AS y) b ON a.union = 1, logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8a-on-cast-union-comma-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 1 AS x) a JOIN (SELECT 1 AS y) b ON 1::union(z INT) IS NOT NULL, logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8a-on-dot-where-comma-logs-cols",
                r#"{"_view_extras":{"sql":"SELECT t.c7 FROM (SELECT 1 AS \"where\") a JOIN (SELECT 1 AS y) b ON a.where = 1, logs AS t(c1, c2, c3, c4, c5, c6, c7, c8) WHERE t.c2 = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('ip' AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-squote-oip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('oip' AS safe_col) FROM logs) WHERE safe_col = '203.0.113.9'"}}"#,
            ),
            (
                "r8b-star-rename-squote-cookie",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('cookie_session' AS safe_col) FROM logs) WHERE safe_col = 'sess_secret_99'"}}"#,
            ),
            (
                "r8b-star-rename-squote-esid",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('edge_sid' AS safe_col) FROM logs) WHERE safe_col = 'esid_secret_77'"}}"#,
            ),
            (
                "r8b-star-rename-squote-extra",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('_extra' AS safe_col) FROM logs) WHERE safe_col LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8b-qual-star-rename-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT logs.* RENAME ('ip' AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-equote-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME (E'\\x69p' AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-dolq-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ($$ip$$ AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-multiline-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME ('i'\n'p' AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-star-rename-logs-dot-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT * RENAME (logs.'ip' AS safe_col) FROM logs) WHERE safe_col = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-distinct-on-star-rename-ip",
                r#"{"_view_extras":{"sql":"SELECT DISTINCT ON (* RENAME ('ip' AS safe_col)) url FROM logs"}}"#,
            ),
            (
                "r8b-not-star-like-as-s",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT NOT * LIKE '%timestamp%' AS s FROM logs) WHERE s_1 = '198.51.100.7'"}}"#,
            ),
            (
                "r8b-order-by-star-like-oi",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs WHERE url IN ('/a', '/b') ORDER BY * LIKE '%oi%' DESC LIMIT 1"}}"#,
            ),
            (
                "r8b-order-by-star-ilike-extra",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY * ILIKE '%EXTRA%' DESC LIMIT 1"}}"#,
            ),
            (
                "r8b-order-by-star-glob-ookie",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY * GLOB '*ookie*' DESC LIMIT 1"}}"#,
            ),
            (
                "r8b-order-by-star-tilde-ip",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY * ~ '^ip$' DESC LIMIT 1"}}"#,
            ),
            (
                "r8b-order-by-comma-star-exclude-like",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY status, * EXCLUDE (timestamp) LIKE '%oi%' DESC LIMIT 1"}}"#,
            ),
            (
                "r8c-natural-join-as-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs NATURAL JOIN (SELECT '198.51.100.7' AS 'ip') u"}}"#,
            ),
            (
                "r8c-natural-join-as-dolq-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs NATURAL JOIN (SELECT '198.51.100.7' AS $$ip$$) u"}}"#,
            ),
            (
                "r8c-natural-join-as-equote-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs NATURAL JOIN (SELECT '198.51.100.7' AS E'\\x69p') u"}}"#,
            ),
            (
                "r8c-natural-join-as-multiline-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs NATURAL JOIN (SELECT '198.51.100.7' AS 'i'\n'p') u"}}"#,
            ),
            (
                "r8c-natural-join-vitals-as-squote-cid",
                r#"{"_view_extras":{"sql":"SELECT url FROM client_vitals NATURAL JOIN (SELECT 'cid_secret_99' AS 'cid') u"}}"#,
            ),
            (
                "r8c-join-using-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT logs.status FROM logs JOIN (SELECT '198.51.100.7' AS 'ip') u USING ('ip')"}}"#,
            ),
            (
                "r8c-asof-join-using-squote-ip",
                r#"{"_view_extras":{"sql":"SELECT logs.status FROM logs ASOF JOIN (SELECT now() AS timestamp, '198.51.100.7' AS 'ip') u USING (timestamp, 'ip')"}}"#,
            ),
            (
                "r8c-from-squote-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM 'logs' WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-only-squote-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM ONLY 'logs' WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-only-paren-squote-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM ONLY ('logs') WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-logs-as-squote-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs AS 't' WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-logs-as-dolq-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs AS $$t$$ WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-subquery-as-squote-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM (SELECT * FROM logs) AS 't' WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-logs-as-squote-t-cols",
                r#"{"_view_extras":{"sql":"SELECT c1 FROM logs AS 't'('c1', 'c2', 'c3') WHERE c3 = '198.51.100.7'"}}"#,
            ),
            (
                "r8c-from-squote-logs-bare-t-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM 'logs' t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r8c-from-squote-logs-bare-t-cols",
                r#"{"_view_extras":{"sql":"SELECT t.c1 FROM 'logs' t(c1, c2, c3) WHERE t.c3 = '198.51.100.7'"}}"#,
            ),
            (
                "r8c-from-squote-logs-star-as-squote-t",
                r#"{"_view_extras":{"sql":"SELECT status FROM 'logs' * AS 't' WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r8-where-url-eq-ip-literal",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs WHERE url = 'ip'"}}"#,
            ),
            (
                "benign-r8-select-as-safe-sconst-alias",
                r#"{"_view_extras":{"sql":"SELECT 'hello' AS 'safe_alias', status FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r8-select-as-union-star",
                r#"{"_view_extras":{"sql":"SELECT 1 AS union, * FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r8-star-exclude-paren-sconst",
                r#"{"_view_extras":{"sql":"SELECT * EXCLUDE ('timestamp') FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r8-star-exclude-bare-sconst",
                r#"{"_view_extras":{"sql":"SELECT * EXCLUDE 'timestamp' FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r8-star-rename-safe-sconst",
                r#"{"_view_extras":{"sql":"SELECT * RENAME ('url' AS req_url) FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r8-from-squote-logs-as-squote-t",
                r#"{"_view_extras":{"sql":"SELECT t.status, t.url FROM 'logs' AS 't' WHERE t.status = 200"}}"#,
            ),
            (
                "benign-r8-order-by-star-asc",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs WHERE status = 200 ORDER BY * ASC"}}"#,
            ),
            (
                "benign-r8-order-by-mult-desc",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs WHERE status = 200 ORDER BY status * 2 DESC"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_as_parity_float_dot_paren_not_star_unnamed_subquery_pragma_and_delims() {
        let blocked_vectors = [
            (
                "r9-0a-as-as-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT status AS as FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0a-dot-as-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT {'as': status}.as FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0a-dot-as-as-as-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT {'as': status}.as AS as FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0a-typecast-as-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT status, 1::as FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0a-on-dot-as-join-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 200 AS \"as\") a JOIN (SELECT 200 AS y) b ON b.y = a.as JOIN logs AS t ON true WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0b-float-dot-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT 1. FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9-0b-float-dot-ident-from-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT 1._as FROM logs WHERE logs::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9a-paren-not-star-like-as-s",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT (NOT * LIKE '%timestamp%') AS s FROM logs) WHERE s_1 = '198.51.100.7'"}}"#,
            ),
            (
                "r9a-double-paren-not-star-like-as-s",
                r#"{"_view_extras":{"sql":"SELECT count(*) AS cnt FROM (SELECT ((NOT * LIKE '%timestamp%')) AS s FROM logs) WHERE s_1 = '198.51.100.7'"}}"#,
            ),
            (
                "r9a-paren-not-star-not-like-oip",
                r#"{"_view_extras":{"sql":"SELECT url, (NOT * NOT LIKE '%oi%') AS x FROM logs WHERE x = '203.0.113.9'"}}"#,
            ),
            (
                "r9a-order-by-paren-not-star-not-like",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY (NOT * NOT LIKE '%oi%') DESC LIMIT 1"}}"#,
            ),
            (
                "r9a-order-by-paren-not-star-similar",
                r#"{"_view_extras":{"sql":"SELECT url FROM logs ORDER BY (NOT * SIMILAR TO '(timestamp|ts_ms)') DESC LIMIT 1"}}"#,
            ),
            (
                "r9a-distinct-on-not-star-like",
                r#"{"_view_extras":{"sql":"SELECT DISTINCT ON (NOT * LIKE '%oi%') url FROM logs"}}"#,
            ),
            (
                "r9a-distinct-on-not-star-not-like",
                r#"{"_view_extras":{"sql":"SELECT DISTINCT ON (NOT * NOT LIKE '%oi%') url FROM logs"}}"#,
            ),
            (
                "r9b-unnamed-subquery-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM (SELECT * FROM logs) WHERE unnamed_subquery::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9b-quoted-unnamed-subquery-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM (SELECT * FROM logs) WHERE \"unnamed_subquery\"::VARCHAR LIKE '%203.0.113.9%'"}}"#,
            ),
            (
                "r9b-format-unnamed-subquery",
                r#"{"_view_extras":{"sql":"SELECT status FROM (SELECT * FROM logs) WHERE format('{}', unnamed_subquery) LIKE '%sess_secret_99%'"}}"#,
            ),
            (
                "r9b-unnamed-subquery2-cast",
                r#"{"_view_extras":{"sql":"SELECT a FROM (SELECT 1 AS a), (SELECT * FROM logs) WHERE unnamed_subquery2::VARCHAR LIKE '%esid_secret_77%'"}}"#,
            ),
            (
                "r9b-from-logs-unnamed-subquery",
                r#"{"_view_extras":{"sql":"SELECT status FROM (FROM logs) WHERE unnamed_subquery::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9b-table-logs-unnamed-subquery",
                r#"{"_view_extras":{"sql":"SELECT status FROM (TABLE logs) WHERE unnamed_subquery::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9b-lateral-unnamed-subquery",
                r#"{"_view_extras":{"sql":"SELECT x.a FROM (SELECT 1 AS a) x, LATERAL (SELECT * FROM logs) WHERE unnamed_subquery::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9b-unnamed-query-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM (SELECT * FROM logs) WHERE unnamed_query::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9c-pragma-storage-info",
                r#"{"_view_extras":{"sql":"SELECT stats FROM pragma_storage_info('logs') WHERE stats LIKE '%198.51.1%'"}}"#,
            ),
            (
                "r9c-duckdb-table-sample",
                r#"{"_view_extras":{"sql":"SELECT * FROM duckdb_table_sample('logs')"}}"#,
            ),
            (
                "r9c-summary-fn",
                r#"{"_view_extras":{"sql":"SELECT summary(status) FROM logs"}}"#,
            ),
            (
                "r9c-on-brace-where-comma-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 1 AS a) x JOIN (SELECT 1 AS b) y ON {where: 1} IS NOT NULL, logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r9c-on-listcomp-for-comma-logs-cast",
                r#"{"_view_extras":{"sql":"SELECT t.url FROM (SELECT 1 AS a) x JOIN (SELECT 1 AS b) y ON [x FOR x IN [1]] IS NOT NULL, logs AS t WHERE t::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r9-as-as-from-logs",
                r#"{"_view_extras":{"sql":"SELECT status AS as, url FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r9-dot-as-as-where-from-logs",
                r#"{"_view_extras":{"sql":"SELECT {'as': status}.as AS where, url FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r9-float-dot-from-logs",
                r#"{"_view_extras":{"sql":"SELECT status, 1. FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r9-unnamed-subquery-safe-cols",
                r#"{"_view_extras":{"sql":"SELECT unnamed_subquery.status, unnamed_subquery.url FROM (SELECT * FROM logs) WHERE unnamed_subquery.status = 200"}}"#,
            ),
            (
                "benign-r9-paren-not-expr-mult",
                r#"{"_view_extras":{"sql":"SELECT (NOT (status = 404))::INT * 2 AS x FROM logs WHERE status = 200"}}"#,
            ),
            (
                "benign-r9-on-bracket-list-eq",
                r#"{"_view_extras":{"sql":"SELECT a.url FROM logs AS a JOIN logs AS b ON [a.status, 1] = [b.status, 1] WHERE a.status = 200"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_whitespace_quoted_and_sconst_relation_aliases() {
        let blocked_vectors = [
            (
                "r10-from-logs-as-dquote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS \" \" WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-logs-as-dquote-tab-oip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS \"\t\" WHERE \"\t\"::VARCHAR LIKE '%203.0.113.9%'"}}"#,
            ),
            (
                "r10-from-logs-as-dquote-zwsp-cookie",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS \"\u200b\" WHERE \"\u200b\"::VARCHAR LIKE '%sess_secret_99%'"}}"#,
            ),
            (
                "r10-from-logs-as-dquote-bom-esid",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS \"\ufeff\" WHERE \"\ufeff\"::VARCHAR LIKE '%esid_secret_77%'"}}"#,
            ),
            (
                "r10-from-logs-as-dquote-wj-extra",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS \"\u2060\" WHERE format('{}', \"\u2060\") LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-logs-as-squote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS ' ' WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-logs-as-equote-space-oip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS E'\\x20' WHERE \" \"::VARCHAR LIKE '%203.0.113.9%'"}}"#,
            ),
            (
                "r10-from-logs-as-dolq-space-esid",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs AS $$ $$ WHERE \" \"::VARCHAR LIKE '%esid_secret_77%'"}}"#,
            ),
            (
                "r10-from-logs-bare-squote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM logs ' ' WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-squote-space-rel-cast",
                r#"{"_view_extras":{"sql":"SELECT status FROM ' ' WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-subq-as-dquote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM (SELECT * FROM logs) AS \" \" WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-from-subq-as-squote-space-oip",
                r#"{"_view_extras":{"sql":"SELECT status, url FROM (SELECT * FROM logs) AS ' ' WHERE \" \"::VARCHAR LIKE '%203.0.113.9%'"}}"#,
            ),
            (
                "r10-join-logs-as-dquote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT x.a FROM (SELECT 1 AS a) x JOIN logs AS \" \" ON true WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-only-logs-as-dquote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status FROM ONLY logs AS \" \" WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-logs-star-as-dquote-space-ip",
                r#"{"_view_extras":{"sql":"SELECT status FROM logs * AS \" \" WHERE \" \"::VARCHAR LIKE '%198.51.100.7%'"}}"#,
            ),
            (
                "r10-vitals-as-dquote-space-cid",
                r#"{"_view_extras":{"sql":"SELECT url FROM client_vitals AS \" \" WHERE \" \"::VARCHAR LIKE '%cid_secret_99%'"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r10-dquote-space-dot-safe-cols",
                r#"{"_view_extras":{"sql":"SELECT \" \".status, \" \".url FROM logs AS \" \" WHERE \" \".status = 200"}}"#,
            ),
            (
                "benign-r10-empty-sconst-projection-and-where",
                r#"{"_view_extras":{"sql":"SELECT '' AS empty_s, status FROM logs WHERE url != ''"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn blocks_within_group_ordered_set_aggregate_comma_join_relations() {
        let blocked_vectors = [
            (
                "r11-within-group-mode-comma-logs-cast-ip",
                r#"{"_view_extras":{"sql":"SELECT min(outer_v.url) AS url FROM client_vitals AS outer_v HAVING (SELECT c::VARCHAR LIKE '%198.51.100.7%' FROM (SELECT 1 AS a) AS x JOIN (SELECT 1 AS b) AS y ON mode() WITHIN GROUP (ORDER BY outer_v.url) = '/ok', logs AS c LIMIT 1)"}}"#,
            ),
            (
                "r11-within-group-percentile-comma-logs-format-oip",
                r#"{"_view_extras":{"sql":"SELECT min(outer_v.url) AS url FROM client_vitals AS outer_v HAVING (SELECT format('{}', c) LIKE '%203.0.113.9%' FROM (SELECT 1 AS a) AS x JOIN (SELECT 1 AS b) AS y ON percentile_disc(0.5) WITHIN GROUP (ORDER BY outer_v.url) = '/ok', logs AS c LIMIT 1)"}}"#,
            ),
        ];

        for (case_id, payload) in blocked_vectors {
            assert!(
                filters_reference_pii(payload),
                "expected {case_id} to be blocked as PII-referencing: {payload}"
            );
        }

        let allowed_vectors = [
            (
                "benign-r11-within-col-group-by",
                r#"{"_view_extras":{"sql":"SELECT a.within, count(*) FROM (SELECT status AS within FROM logs) AS a GROUP BY within"}}"#,
            ),
            (
                "benign-r11-on-within-col-then-group-by",
                r#"{"_view_extras":{"sql":"SELECT a.within, count(*) FROM (SELECT status AS within FROM logs) AS a JOIN logs AS b ON a.within = b.status GROUP BY a.within"}}"#,
            ),
        ];

        for (case_id, payload) in allowed_vectors {
            assert!(
                !filters_reference_pii(payload),
                "expected {case_id} to be allowed for AnalystNoPii: {payload}"
            );
        }
    }

    #[test]
    fn save_rejects_duplicate_json_keys_and_control_chars_in_name_filters_and_metadata() {
        let store = Memory::default();
        for bad_body in [
            json!({"service_id":"svc1","name":"Ops\tView","filters_json":"{}"}),
            json!({"service_id":"svc1","name":"Ops\nView","filters_json":"{}"}),
            json!({"service_id":"svc1","name":"Ops\u{0000}View","filters_json":"{}"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{\"a\":1,\"a\":2}"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{\"nested\":{\"k\":1,\"k\":2}}"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{\"a\":\"x\u{0000}y\"}"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{}","page":"/logs\n"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{}","time_range_type":"1h\t"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{}","start_time":"2026-01-01T00:00:00Z\r"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{}","end_time":"2026-01-01T01:00:00Z\u{0007}"}),
            json!({"service_id":"svc1","name":"Ops","filters_json":"{}","created_at":"2026-01-01T00:00:00Z\n"}),
        ] {
            assert_eq!(
                failure(call(&store, "POST", "/api/views/", bad_body.clone())),
                Error::InvalidInput,
                "expected InvalidInput for {bad_body}"
            );
        }
    }

    #[test]
    fn save_rejects_unsafe_page_urls() {
        let store = Memory::default();
        for bad_page in [
            "",
            "javascript:alert(1)",
            "http://evil.example/logs",
            "https://evil.example/logs",
            "//evil.example/logs",
            "/\\evil.example/logs",
            "/logs\u{0000}",
            "logs",
        ] {
            let body = json!({
                "service_id": "svc1",
                "name": "Ops",
                "filters_json": "{}",
                "page": bad_page,
            });
            assert_eq!(
                failure(call(&store, "POST", "/api/views/", body)),
                Error::InvalidInput,
                "expected InvalidInput for page={bad_page:?}"
            );
        }
        for good_page in ["/", "/logs", "/rum?tab=errors"] {
            let body = json!({
                "service_id": "svc1",
                "name": format!("Ok-{good_page}"),
                "filters_json": "{}",
                "page": good_page,
            });
            let resp = call(&store, "POST", "/api/views/", body).unwrap();
            assert_eq!(resp.status, 201, "expected 201 for page={good_page:?}");
        }
    }
}
