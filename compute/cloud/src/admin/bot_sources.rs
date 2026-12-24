use crate::admin::Error;
use crate::http::{Request, Response};
use crate::shell::Runtime;
use serde::{Deserialize, Serialize};
use serde_json::json;

const STATE_KEY: &str = "bot_sources:config";
const MAX_BODY_BYTES: usize = 4096;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct BotSource {
    id: String,
    name: String,
    url: String,
    enabled: bool,
    #[serde(rename = "type")]
    source_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    category: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_updated: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entry_count: Option<u64>,
    #[serde(default = "default_status")]
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status_message: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BotSourceCreate {
    id: String,
    name: String,
    url: String,
    enabled: bool,
    #[serde(rename = "type")]
    source_type: String,
    #[serde(default)]
    category: Option<String>,
}

fn default_status() -> String {
    "not_cached".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BotSourceUpdate {
    name: Option<String>,
    url: Option<String>,
    enabled: Option<bool>,
    category: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct BotSourceState {
    sources: Vec<BotSource>,
}

fn defaults() -> Result<Vec<BotSource>, Error> {
    serde_json::from_str::<BotSourceState>(include_str!(
        "../../../../catalog_data/bot_sources.json"
    ))
    .map(|catalog| catalog.sources)
    .map_err(|_| Error::new(500, "bot_source_catalog_invalid"))
}

fn load(runtime: &impl Runtime) -> Result<(Option<String>, Vec<BotSource>), Error> {
    let Some(record) = runtime
        .admin_get(STATE_KEY)
        .map_err(|_| Error::new(503, "state_unavailable"))?
    else {
        return Ok((None, defaults()?));
    };
    let sources = if record.value.is_array() {
        serde_json::from_value::<Vec<BotSource>>(record.value)
    } else {
        serde_json::from_value::<BotSourceState>(record.value).map(|state| state.sources)
    }
    .map_err(|_| Error::new(500, "state_invalid"))?;
    if sources.iter().any(|source| validate(source).is_err()) {
        return Err(Error::new(500, "state_invalid"));
    }
    Ok((Some(record.generation), sources))
}

fn catalog_source(id: &str) -> Result<Option<BotSource>, Error> {
    Ok(defaults()?.into_iter().find(|source| source.id == id))
}

fn validate(source: &BotSource) -> Result<(), Error> {
    let Some(catalog) = catalog_source(&source.id)? else {
        return Err(Error::new(400, "invalid_bot_source"));
    };
    if source.name != catalog.name
        || source.url != catalog.url
        || source.source_type != catalog.source_type
        || source.category != catalog.category
    {
        return Err(Error::new(400, "invalid_bot_source_url"));
    }
    Ok(())
}

fn parse_body<T: serde::de::DeserializeOwned>(request: &Request) -> Result<T, Error> {
    if request.body.len() > MAX_BODY_BYTES {
        return Err(Error::new(413, "bot_source_payload_too_large"));
    }
    request
        .json()
        .map_err(|_| Error::new(400, "invalid_bot_source"))
}

fn expected_generation<'a>(
    request: &'a Request,
    current: Option<&str>,
) -> Result<Option<&'a str>, Error> {
    let expected = request.header("if-match");
    if current.is_some() && expected != current {
        return Err(Error::new(409, "bot_sources_conflict"));
    }
    Ok(expected)
}

fn save(
    runtime: &impl Runtime,
    expected: Option<&str>,
    sources: &[BotSource],
) -> Result<String, Error> {
    let value = serde_json::to_value(BotSourceState {
        sources: sources.to_vec(),
    })
    .map_err(|_| Error::new(500, "state_encoding_failed"))?;
    let (committed, new_gen) = runtime
        .admin_cas_gen(STATE_KEY, expected, &value)
        .map_err(|_| Error::new(503, "state_unavailable"))?;
    if !committed {
        return Err(Error::new(409, "bot_sources_conflict"));
    }
    if let Some(generation) = new_gen {
        return Ok(generation);
    }
    runtime
        .admin_get(STATE_KEY)
        .map_err(|_| Error::new(503, "state_unavailable"))?
        .map(|record| record.generation)
        .ok_or_else(|| Error::new(503, "state_unavailable"))
}

fn list_response(generation: Option<String>, sources: Vec<BotSource>) -> Result<Response, Error> {
    let value =
        serde_json::to_value(sources).map_err(|_| Error::new(500, "state_encoding_failed"))?;
    Ok(Response::json(
        200,
        &json!({
            "sources": value,
            "generation": generation,
            "rdns": {"total": 0, "pending": 0, "last_enrichment_at": null},
            "refresh_supported": false,
            "refresh_status": "unavailable",
        }),
    ))
}

pub fn handle(runtime: &impl Runtime, request: &Request) -> Result<Response, Error> {
    let path = request.path.split('?').next().unwrap_or_default();
    let parts: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
    match (request.method.as_str(), parts.as_slice()) {
        ("GET", ["api", "admin", "bot-sources"]) => {
            let (generation, sources) = load(runtime)?;
            list_response(generation, sources)
        }
        ("GET", ["api", "admin", "bot-sources", "classifier"])
        | ("GET", ["api", "bot-sources", "classifier"]) => {
            let (generation, sources) = load(runtime)?;
            let enabled: Vec<_> = sources
                .iter()
                .filter(|source| source.enabled && source.source_type == "ua")
                .map(|source| source.id.as_str())
                .collect();
            Ok(Response::json(
                200,
                &json!({"enabled_ua_source_ids": enabled, "generation": generation}),
            ))
        }
        ("POST", ["api", "admin", "bot-sources"]) => {
            let create: BotSourceCreate = parse_body(request)?;
            let source = BotSource {
                id: create.id,
                name: create.name,
                url: create.url,
                enabled: create.enabled,
                source_type: create.source_type,
                category: create.category,
                last_updated: None,
                entry_count: None,
                status: default_status(),
                status_message: None,
            };
            validate(&source)?;
            let (generation, mut sources) = load(runtime)?;
            if sources.iter().any(|existing| existing.id == source.id) {
                return Err(Error::new(409, "bot_source_exists"));
            }
            let expected = expected_generation(request, generation.as_deref())?;
            sources.push(source.clone());
            let generation = save(runtime, expected, &sources)?;
            crate::admin::purge_front_surrogates_best_effort(
                runtime,
                None,
                &["fla-bot-classifier"],
            );
            Ok(Response::json(
                201,
                &json!({"source": source, "generation": generation}),
            ))
        }
        ("PATCH", ["api", "admin", "bot-sources", id]) => {
            let update: BotSourceUpdate = parse_body(request)?;
            let (generation, mut sources) = load(runtime)?;
            let expected = expected_generation(request, generation.as_deref())?;
            let source = sources
                .iter_mut()
                .find(|source| source.id == *id)
                .ok_or_else(|| Error::new(404, "bot_source_not_found"))?;
            if let Some(name) = update.name {
                source.name = name;
            }
            if let Some(url) = update.url {
                source.url = url;
                source.last_updated = None;
                source.entry_count = None;
                source.status = default_status();
                source.status_message = None;
            }
            if let Some(enabled) = update.enabled {
                source.enabled = enabled;
            }
            if let Some(category) = update.category {
                source.category = Some(category);
            }
            validate(source)?;
            let updated = source.clone();
            let generation = save(runtime, expected, &sources)?;
            crate::admin::purge_front_surrogates_best_effort(
                runtime,
                None,
                &["fla-bot-classifier"],
            );
            Ok(Response::json(
                200,
                &json!({"source": updated, "generation": generation}),
            ))
        }
        ("DELETE", ["api", "admin", "bot-sources", id]) => {
            let (generation, mut sources) = load(runtime)?;
            let expected = expected_generation(request, generation.as_deref())?;
            let before = sources.len();
            sources.retain(|source| source.id != *id);
            if sources.len() == before {
                return Err(Error::new(404, "bot_source_not_found"));
            }
            let generation = save(runtime, expected, &sources)?;
            crate::admin::purge_front_surrogates_best_effort(
                runtime,
                None,
                &["fla-bot-classifier"],
            );
            Ok(Response::json(
                200,
                &json!({"ok": true, "generation": generation}),
            ))
        }
        ("POST", ["api", "admin", "bot-sources", id, "refresh"]) => {
            let (generation, mut sources) = load(runtime)?;
            let expected = expected_generation(request, generation.as_deref())?;
            let source = sources
                .iter_mut()
                .find(|source| source.id == *id)
                .ok_or_else(|| Error::new(404, "bot_source_not_found"))?;
            source.status = "unavailable".into();
            source.status_message =
                Some("External source fetching is unavailable in this Compute deployment.".into());
            save(runtime, expected, &sources)?;
            Err(Error::new(503, "source_refresh_unavailable"))
        }
        ("POST", ["api", "admin", "bot-sources", "refresh"])
        | ("POST", ["api", "admin", "bots", "refresh"]) => {
            let (generation, mut sources) = load(runtime)?;
            let expected = expected_generation(request, generation.as_deref())?;
            for source in sources.iter_mut().filter(|source| source.enabled) {
                source.status = "unavailable".into();
                source.status_message = Some(
                    "External source fetching is unavailable in this Compute deployment.".into(),
                );
            }
            save(runtime, expected, &sources)?;
            Err(Error::new(503, "source_refresh_unavailable"))
        }
        _ => Err(Error::new(404, "not_found")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct DummyRt {
        kv: RefCell<BTreeMap<String, (String, Value)>>,
        next_generation: Cell<u64>,
    }

    impl crate::setup::SetupStores for DummyRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl Runtime for DummyRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0x22; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000_000
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            Ok(self
                .kv
                .borrow()
                .get(key)
                .map(|(generation, value)| crate::admin::Record {
                    value: value.clone(),
                    generation: generation.clone(),
                }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let mut kv = self.kv.borrow_mut();
            let current = kv.get(key).map(|(generation, _)| generation.as_str());
            if current != generation {
                return Ok(false);
            }
            let next = self.next_generation.get() + 1;
            self.next_generation.set(next);
            kv.insert(key.to_owned(), (next.to_string(), value.clone()));
            Ok(true)
        }
        fn admin_api(
            &self,
            _: crate::admin::ApiRequest<'_>,
        ) -> Result<crate::admin::ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_api_raw(
            &self,
            _: crate::admin::ApiRawRequest<'_>,
        ) -> Result<crate::admin::ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_fos(
            &self,
            _: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            Err("unused".into())
        }
    }

    fn request(method: &str, path: &str, body: Value, generation: Option<&str>) -> Request {
        let mut headers = BTreeMap::new();
        if let Some(generation) = generation {
            headers.insert("if-match".into(), generation.into());
        }
        Request {
            method: method.into(),
            path: path.into(),
            headers,
            body: serde_json::to_vec(&body).unwrap(),
        }
    }

    fn body(response: Response) -> Value {
        serde_json::from_slice(&response.body).unwrap()
    }

    #[test]
    fn lists_default_sources_and_classifier_configuration() {
        let rt = DummyRt::default();
        let list = handle(
            &rt,
            &request("GET", "/api/admin/bot-sources", json!({}), None),
        )
        .expect("list");
        let listed = body(list);
        assert_eq!(listed["sources"].as_array().unwrap().len(), 5);
        assert_eq!(listed["generation"], Value::Null);

        let classifier = handle(
            &rt,
            &request("GET", "/api/admin/bot-sources/classifier", json!({}), None),
        )
        .expect("classifier");
        assert_eq!(
            body(classifier)["enabled_ua_source_ids"],
            json!(["well-known-bots"])
        );
    }

    #[test]
    fn defaults_are_loaded_from_the_canonical_catalog() {
        let parsed: BotSourceState =
            serde_json::from_str(include_str!("../../../../catalog_data/bot_sources.json"))
                .expect("catalog");
        assert_eq!(defaults().expect("defaults"), parsed.sources);
    }

    #[test]
    fn validates_source_dto_and_never_accepts_credentials() {
        let rt = DummyRt::default();
        for invalid in [
            json!({"id":"private","name":"Private","url":"https://user:pass@example.com/feed","enabled":true,"type":"ua"}),
            json!({"id":"query","name":"Query","url":"https://example.com/feed?token=secret","enabled":true,"type":"ua"}),
            json!({"id":"local","name":"Local","url":"https://localhost/feed","enabled":true,"type":"ua"}),
            json!({"id":"arbitrary","name":"Arbitrary","url":"https://example.com/feed","enabled":true,"type":"ua"}),
            json!({"id":"credential","name":"Credential","url":"https://example.com/feed","enabled":true,"type":"ua","token":"secret"}),
            json!({"id":"bad type","name":"Bad","url":"https://example.com/feed","enabled":true,"type":"header"}),
        ] {
            let error = match handle(
                &rt,
                &request("POST", "/api/admin/bot-sources", invalid, None),
            ) {
                Err(error) => error,
                Ok(_) => panic!("invalid source accepted"),
            };
            assert_eq!(error.status, 400);
        }

        let oversized = request(
            "POST",
            "/api/admin/bot-sources",
            json!({
                "id":"well-known-bots",
                "name":"x".repeat(5_000),
                "url":"https://raw.githubusercontent.com/arcjet/well-known-bots/main/well-known-bots.json",
                "enabled":true,
                "type":"ua"
            }),
            None,
        );
        let error = match handle(&rt, &oversized) {
            Err(error) => error,
            Ok(_) => panic!("oversized source accepted"),
        };
        assert_eq!(error.status, 413);
    }

    #[test]
    fn crud_is_generation_safe_and_refresh_reports_unavailable() {
        let rt = DummyRt::default();
        let removed = handle(
            &rt,
            &request(
                "DELETE",
                "/api/admin/bot-sources/tor-exit-nodes",
                json!({}),
                None,
            ),
        )
        .expect("delete default");
        assert_eq!(body(removed)["generation"], "1");
        let created = handle(
            &rt,
            &request(
                "POST",
                "/api/admin/bot-sources",
                json!({
                    "id":"tor-exit-nodes",
                    "name":"Tor Exit Nodes (Official)",
                    "url":"https://check.torproject.org/torbulkexitlist",
                    "enabled":true,
                    "type":"ip",
                    "category":"anonymizer"
                }),
                Some("1"),
            ),
        )
        .expect("create");
        assert_eq!(body(created)["source"]["id"], "tor-exit-nodes");

        let conflict = match handle(
            &rt,
            &request(
                "PATCH",
                "/api/admin/bot-sources/tor-exit-nodes",
                json!({"enabled":false}),
                Some("stale"),
            ),
        ) {
            Err(error) => error,
            Ok(_) => panic!("stale write accepted"),
        };
        assert_eq!(conflict.status, 409);

        let updated = handle(
            &rt,
            &request(
                "PATCH",
                "/api/admin/bot-sources/tor-exit-nodes",
                json!({"enabled":false}),
                Some("2"),
            ),
        )
        .expect("update");
        assert_eq!(body(updated)["source"]["enabled"], false);

        let refresh = match handle(
            &rt,
            &request(
                "POST",
                "/api/admin/bot-sources/tor-exit-nodes/refresh",
                json!({}),
                Some("3"),
            ),
        ) {
            Err(error) => error,
            Ok(_) => panic!("refresh must not fake success"),
        };
        assert_eq!(refresh.status, 503);
        assert_eq!(refresh.code, "source_refresh_unavailable");

        let listed = body(
            handle(
                &rt,
                &request("GET", "/api/admin/bot-sources", json!({}), None),
            )
            .expect("list"),
        );
        let source = listed["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == "tor-exit-nodes")
            .unwrap();
        assert_eq!(source["status"], "unavailable");

        let deleted = handle(
            &rt,
            &request(
                "DELETE",
                "/api/admin/bot-sources/tor-exit-nodes",
                json!({}),
                Some("4"),
            ),
        )
        .expect("delete");
        assert_eq!(body(deleted), json!({"ok":true,"generation":"5"}));
        let binding = rt.kv.borrow();
        let stored = &binding.get(STATE_KEY).expect("state").1;
        assert!(stored.is_object());
        assert!(stored["sources"].is_array());
    }

    #[test]
    fn bot_source_mutations_purge_front_classifier_best_effort() {
        struct PurgeRt {
            inner: DummyRt,
            purged: RefCell<Vec<String>>,
            fail_purge: bool,
        }
        impl crate::setup::SetupStores for PurgeRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for PurgeRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "front_service_id").then(|| "frontSvc123".into()))
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok((name == "t").then(|| "tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.inner.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                if key == "admin:install" {
                    return Ok(Some(crate::admin::Record {
                        value: json!({"service_id": "svc1", "job_id": null, "fence": 0}),
                        generation: "1".into(),
                    }));
                }
                if key == "svc:svc1" {
                    return Ok(Some(crate::admin::Record {
                        value: json!({
                            "service_id": "svc1", "name": "n", "status": "active",
                            "created_at": 0, "updated_at": 0, "config_version": 1,
                            "logging_enabled": true, "logging_endpoint_name": "e",
                            "log_period": 120, "sample_rate": 1, "edge_only": false,
                            "custom_condition": "", "fos_bucket": "b", "fos_prefix": "",
                            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [],
                            "field_limits": {}, "fastly_token_ref": "t",
                            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
                            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
                            "last_activated_version": null, "last_reconcile": null,
                            "pending_job_id": null
                        }),
                        generation: "1".into(),
                    }));
                }
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, generation, value)
            }
            fn admin_api(
                &self,
                req: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                self.purged.borrow_mut().push(req.path.to_owned());
                if self.fail_purge {
                    return Err("purge_failed".into());
                }
                Ok(crate::admin::ApiResponse {
                    status: 200,
                    body: json!({}),
                    retry_after: None,
                })
            }
            fn admin_api_raw(
                &self,
                req: crate::admin::ApiRawRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                self.inner.admin_api_raw(req)
            }
            fn admin_fos(
                &self,
                req: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.inner.admin_fos(req)
            }
        }

        let rt = PurgeRt {
            inner: DummyRt::default(),
            purged: RefCell::new(Vec::new()),
            fail_purge: true,
        };
        let patched = handle(
            &rt,
            &request(
                "PATCH",
                "/api/admin/bot-sources/well-known-bots",
                json!({"enabled": false}),
                None,
            ),
        )
        .expect("patch must succeed even if front purge fails");
        assert_eq!(patched.status, 200);
        assert_eq!(
            rt.purged.borrow().as_slice(),
            ["/service/frontSvc123/purge/fla-bot-classifier"]
        );
    }
}
