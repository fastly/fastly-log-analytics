#[cfg(any(test, target_arch = "wasm32"))]
use std::collections::BTreeMap;

pub const CONFIG_KEYS: &[&str] = &[
    "public_base_url",
    "fla_service_id",
    "worker_service_id",
    "front_service_id",
    "worker_host",
    "compute_host",
    "install_name",
    "secret_store_id",
    "config_store_id",
    "kv_store_id",
    "front_auth_dictionary_id",
    "buckets_dictionary_id",
    "credentials_dictionary_id",
    "raw_prefix",
    "out_prefix",
    "window_s",
    "grace_s",
    "clock_interval_s",
    "run_interval_s",
];

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn cache_config_bundle(cache: &mut BTreeMap<String, Option<String>>, raw: &str) {
    if let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(raw) {
        for (k, v) in map {
            // Mode A may relink services before the bundle update propagates.
            // SDK config() caches each standalone lookup once, on demand.
            if matches!(
                k.as_str(),
                "worker_service_id" | "fla_service_id" | "front_service_id"
            ) {
                continue;
            }
            cache.entry(k).or_insert(Some(v));
        }
    }
}

pub const SECRET_KEYS: &[&str] = &[
    "front_key",
    "cdn_key",
    "worker_secret",
    "session_key",
    "admin_setup_hash",
    "fastly_token",
];

/// Secrets an operator rotates by writing a standalone Secret Store entry: the app
/// reads that entry ahead of its secret bundle, folds it in, then deletes it. Covers
/// `front_key` and `cdn_key` (written standalone by the provisioner's `recover_relink`)
/// and the per-service `fastly_token.<service_id>`, `fos_ak.<service_id>`, and
/// `fos_sk.<service_id>` refs, not just the install-wide `fastly_token`.
pub fn rotatable_secret(name: &str) -> bool {
    matches!(
        name,
        "admin_setup_hash" | "fastly_token" | "front_key" | "cdn_key"
    ) || ["fastly_token.", "fos_ak.", "fos_sk."]
        .iter()
        .any(|prefix| {
            name.strip_prefix(prefix).is_some_and(|sid| {
                !sid.is_empty() && sid.len() <= 64 && sid.bytes().all(|b| b.is_ascii_alphanumeric())
            })
        })
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) struct SecretBundlePlan<'a> {
    pub desired: BTreeMap<String, String>,
    pub cleanup: Vec<&'a str>,
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn secret_bundle_plan<'a>(
    edge_bundle: &BTreeMap<String, String>,
    standalone: &'a [String],
    mut read: impl FnMut(&str) -> Result<Option<String>, String>,
) -> Result<SecretBundlePlan<'a>, String> {
    let mut desired = edge_bundle.clone();
    let mut cleanup = Vec::new();
    for name in standalone {
        if name.starts_with("fos_recovery.") || name.starts_with("fos_tmp_") {
            continue;
        }
        if !edge_bundle.contains_key(name) || rotatable_secret(name) {
            // A listed rotation may not be visible at this edge yet, or the read budget ran out.
            let Some(value) = read(name)? else {
                continue;
            };
            if edge_bundle.get(name) != Some(&value) {
                desired.insert(name.clone(), value);
                continue;
            }
        }
        cleanup.push(name.as_str());
    }
    Ok(SecretBundlePlan { desired, cleanup })
}

pub trait SetupStores {
    fn config_present(&self, name: &str) -> Result<bool, String>;
    fn secret_present(&self, name: &str) -> Result<bool, String>;
    fn state_linked(&self) -> Result<bool, String>;
}

pub struct MissingEntry {
    pub store: &'static str,
    pub name: &'static str,
    pub command: String,
}

pub fn missing_entries(stores: &impl SetupStores) -> Result<Vec<MissingEntry>, String> {
    let mut missing = Vec::new();
    for &name in CONFIG_KEYS {
        if !stores.config_present(name)? {
            missing.push(MissingEntry {
                store: "Config",
                name,
                command: format!(
                    "fastly config-store-entry create --store-id=<config-store-id> --key={name} --stdin"
                ),
            });
        }
    }
    for &name in SECRET_KEYS {
        if !stores.secret_present(name)? {
            let command = if name == "admin_setup_hash" {
                "make admin-reset".to_owned()
            } else {
                format!(
                    "fastly secret-store-entry create --store-id=<secret-store-id> --name={name} --stdin"
                )
            };
            missing.push(MissingEntry {
                store: "Secret",
                name,
                command,
            });
        }
    }
    if !stores.state_linked()? {
        missing.push(MissingEntry {
            store: "KV",
            name: "fla_state",
            command: "fastly service resource-link create --service-id=<compute-service-id> --version=latest --name=fla_state --resource-id=<kv-store-id>".to_owned(),
        });
    }
    Ok(missing)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    struct Stores {
        config: BTreeSet<String>,
        secrets: BTreeSet<String>,
        kv_linked: bool,
    }

    #[test]
    fn config_bundle_cannot_mask_relinked_service_ids() {
        let mut cache = BTreeMap::new();
        cache_config_bundle(
            &mut cache,
            r#"{"worker_service_id":"old","fla_service_id":"old","front_service_id":"old","window_s":"60"}"#,
        );
        for id in ["worker_service_id", "fla_service_id", "front_service_id"] {
            assert!(!cache.contains_key(id));
        }
        assert_eq!(cache["window_s"].as_deref(), Some("60"));
    }

    impl SetupStores for Stores {
        fn config_present(&self, name: &str) -> Result<bool, String> {
            Ok(self.config.contains(name))
        }
        fn secret_present(&self, name: &str) -> Result<bool, String> {
            Ok(self.secrets.contains(name))
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(self.kv_linked)
        }
    }

    #[test]
    fn incomplete_install_only_exposes_names_and_commands() {
        let stores = Stores {
            config: BTreeSet::new(),
            secrets: BTreeSet::new(),
            kv_linked: false,
        };
        let missing = missing_entries(&stores).unwrap();
        assert!(missing.iter().any(|entry| entry.name == "front_key"));
        assert!(missing.iter().any(|entry| entry.name == "public_base_url"));
        assert!(missing
            .iter()
            .any(|entry| entry.store == "KV" && entry.name == "fla_state"));
        assert!(missing
            .iter()
            .all(|entry| !entry.command.contains("--value=")));
        assert_eq!(
            missing
                .iter()
                .find(|entry| entry.name == "admin_setup_hash")
                .unwrap()
                .command,
            "make admin-reset"
        );
    }

    #[test]
    fn goal1_setup_does_not_require_a_management_token() {
        let stores = Stores {
            config: CONFIG_KEYS.iter().map(|name| (*name).to_owned()).collect(),
            secrets: SECRET_KEYS
                .iter()
                .filter(|name| **name != "fastly_admin_token")
                .map(|name| (*name).to_owned())
                .collect(),
            kv_linked: true,
        };
        assert!(missing_entries(&stores).unwrap().is_empty());
    }

    #[test]
    fn standalone_rotation_secrets_are_rotatable_but_other_secrets_are_not() {
        assert!(rotatable_secret("fastly_token"));
        assert!(rotatable_secret("admin_setup_hash"));
        assert!(rotatable_secret("front_key"));
        assert!(rotatable_secret("cdn_key"));
        assert!(rotatable_secret("fastly_token.svcFixture0123456789ab"));
        assert!(rotatable_secret("fos_ak.svcFixture0123456789ab"));
        assert!(rotatable_secret("fos_sk.svcFixture0123456789ab"));
        for name in [
            "fastly_token.",
            "fastly_tokens",
            "fastly_token.a/b",
            "fos_ak.",
            "fos_sk.",
            "fos_ak.a/b",
            "fos_sk.a/b",
            "session_key",
            "worker_secret",
            "flp_bundle",
        ] {
            assert!(!rotatable_secret(name), "{name}");
        }
    }

    #[test]
    fn reconciliation_folds_standalone_rotations_into_an_existing_bundle() {
        let bundle = BTreeMap::from([
            ("front_key".to_owned(), "old-front".to_owned()),
            ("cdn_key".to_owned(), "old-cdn".to_owned()),
        ]);
        for (name, rotated, other) in [
            ("front_key", "new-front", "cdn_key"),
            ("cdn_key", "new-cdn", "front_key"),
        ] {
            let standalone = [name.to_owned()];
            let plan = secret_bundle_plan(&bundle, &standalone, |key| {
                Ok((key == name).then(|| rotated.to_owned()))
            })
            .unwrap();
            assert_eq!(plan.desired[name], rotated);
            assert_eq!(plan.desired[other], bundle[other]);
            assert!(plan.cleanup.is_empty());
        }
    }

    #[test]
    fn reconciliation_only_cleans_up_confirmed_rotations() {
        let bundle = BTreeMap::from([
            ("front_key".to_owned(), "old-front".to_owned()),
            ("cdn_key".to_owned(), "new-cdn".to_owned()),
        ]);
        let standalone = [
            "front_key".to_owned(),
            "cdn_key".to_owned(),
            "fos_tmp_ak.fixture".to_owned(),
            "fos_recovery.fixture.id".to_owned(),
        ];
        let plan = secret_bundle_plan(&bundle, &standalone, |key| {
            Ok((key == "cdn_key").then(|| "new-cdn".to_owned()))
        })
        .unwrap();
        assert_eq!(plan.cleanup, ["cdn_key"]);
    }

    #[test]
    fn provisioning_does_not_require_service_credentials_or_oidc() {
        let stores = Stores {
            config: CONFIG_KEYS.iter().map(|name| (*name).to_owned()).collect(),
            secrets: SECRET_KEYS.iter().map(|name| (*name).to_owned()).collect(),
            kv_linked: true,
        };
        assert!(missing_entries(&stores).unwrap().is_empty());
        assert!(!SECRET_KEYS.contains(&"fos_ak"));
        assert!(!SECRET_KEYS.contains(&"oidc_client_secret"));
    }
}
