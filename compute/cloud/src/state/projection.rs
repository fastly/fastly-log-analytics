use super::{StateError, StateStore, VersionedState};
use crate::auth::{AuditEntry, AuthState, Role, User};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

const ROOT: &str = "auth:state";
const CALL_LIMIT: u32 = 24;

#[derive(Clone, Debug)]
pub struct KvRecord {
    pub generation: String,
    pub value: Vec<u8>,
    pub revision: Option<u64>,
}

/// `None` requires insert-only; `Some` requires an exact generation-match write.
pub trait Kv {
    fn get(&self, key: &str) -> Result<Option<KvRecord>, StateError>;
    fn get_many(&self, keys: &[&str]) -> Vec<Result<Option<KvRecord>, StateError>> {
        keys.iter().map(|key| self.get(key)).collect()
    }
    fn put(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &[u8],
        revision: Option<u64>,
    ) -> Result<bool, StateError>;
}

fn is_valid_user_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Envelope {
    state: AuthState,
    revision: u64,
    user_revisions: BTreeMap<String, u64>,
    pending: Vec<Change>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Change {
    key: String,
    value: Value,
    previous: Option<Value>,
    #[serde(default)]
    previous_revision: Option<u64>,
}
#[derive(Clone)]
struct Snapshot {
    generation: Option<String>,
    envelope: Envelope,
}

/// Create once per request: budgets and snapshots must not survive request boundaries.
pub struct ProjectedStore<K: Kv> {
    kv: K,
    now: u64,
    calls: Cell<u32>,
    conflicts: Cell<u32>,
    snapshot: RefCell<Option<Snapshot>>,
}

impl<K: Kv> ProjectedStore<K> {
    pub fn new(kv: K, now: u64) -> Self {
        Self {
            kv,
            now,
            calls: Cell::new(0),
            conflicts: Cell::new(0),
            snapshot: RefCell::new(None),
        }
    }
    pub fn calls(&self) -> u32 {
        self.calls.get()
    }
    pub fn conflicts(&self) -> u32 {
        self.conflicts.get()
    }
    fn charge(&self) -> Result<(), StateError> {
        if self.calls.get() >= CALL_LIMIT {
            return Err(StateError("KV request budget exhausted".into()));
        }
        self.calls.set(self.calls.get() + 1);
        Ok(())
    }
    fn get(&self, key: &str) -> Result<Option<KvRecord>, StateError> {
        self.charge()?;
        self.kv.get(key)
    }
    fn get_many(
        &self,
        keys: &[&str],
    ) -> Result<Vec<Result<Option<KvRecord>, StateError>>, StateError> {
        let count = u32::try_from(keys.len())
            .map_err(|_| StateError("KV request budget exhausted".into()))?;
        if self.calls.get().saturating_add(count) > CALL_LIMIT {
            return Err(StateError("KV request budget exhausted".into()));
        }
        self.calls.set(self.calls.get() + count);
        Ok(self.kv.get_many(keys))
    }
    fn put(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &[u8],
        revision: Option<u64>,
    ) -> Result<bool, StateError> {
        self.charge()?;
        let success = self.kv.put(key, expected, value, revision)?;
        if !success {
            self.conflicts.set(self.conflicts.get() + 1);
        }
        Ok(success)
    }
    fn marker(revision: u64) -> String {
        format!("auth:projection:{revision:020}")
    }
    fn read_snapshot(&self) -> Result<Snapshot, StateError> {
        let root = self.get(ROOT)?;
        Ok(self.finish_snapshot(root)?.0)
    }
    fn finish_snapshot(&self, root: Option<KvRecord>) -> Result<(Snapshot, bool), StateError> {
        let snapshot = match root {
            Some(record) => Snapshot {
                generation: Some(record.generation),
                envelope: serde_json::from_slice(&record.value)
                    .map_err(|_| StateError("invalid auth coordinator".into()))?,
            },
            None => Snapshot {
                generation: None,
                envelope: Envelope::default(),
            },
        };
        let mut repaired = false;
        if snapshot.envelope.revision > 0
            && self
                .get(&Self::marker(snapshot.envelope.revision))?
                .is_none()
        {
            self.materialize(&snapshot.envelope)?;
            repaired = true;
        }
        *self.snapshot.borrow_mut() = Some(snapshot.clone());
        Ok((snapshot, repaired))
    }
    fn materialize(&self, envelope: &Envelope) -> Result<(), StateError> {
        for change in &envelope.pending {
            self.project(change, envelope.revision)?;
        }
        let key = Self::marker(envelope.revision);
        if !self.put(&key, None, b"true", Some(envelope.revision))? && self.get(&key)?.is_none() {
            return Err(StateError("projection acknowledgement conflict".into()));
        }
        Ok(())
    }
    fn project(&self, change: &Change, revision: u64) -> Result<(), StateError> {
        let expected = serde_json::to_vec(&change.value)
            .map_err(|_| StateError("invalid projection".into()))?;
        if change.previous.is_none()
            && !change.key.starts_with("user:")
            && self.put(&change.key, None, &expected, Some(revision))?
        {
            return Ok(());
        }
        for _ in 0..2 {
            let current = self.get(&change.key)?;
            if let Some(record) = &current {
                if record.revision.is_some_and(|r| r > revision) {
                    return Err(StateError("projection superseded".into()));
                }
                let value: Value = serde_json::from_slice(&record.value)
                    .map_err(|_| StateError("invalid materialized record".into()))?;
                if record.revision == Some(revision) && value == change.value {
                    return Ok(());
                }
                if change.key.starts_with("user:")
                    && value != change.value
                    && change
                        .previous
                        .as_ref()
                        .is_some_and(|previous| previous != &value)
                    && (record.revision.is_none()
                        || record.revision == Some(revision)
                        || record.revision == change.previous_revision)
                {
                    // Preserve account-owner edits; normalize metadata so load_user imports them.
                    if record.revision.is_none() {
                        return Ok(());
                    }
                    if self.put(&change.key, Some(&record.generation), &record.value, None)? {
                        return Ok(());
                    }
                    continue;
                }
            } else if change.key.starts_with("user:") && change.previous.is_some() {
                return Ok(());
            }
            if self.put(
                &change.key,
                current.as_ref().map(|r| r.generation.as_str()),
                &expected,
                Some(revision),
            )? {
                return Ok(());
            }
        }
        Err(StateError("projection generation conflict".into()))
    }
    fn commit(
        &self,
        expected: Option<&str>,
        next: &AuthState,
        force_user: Option<&str>,
    ) -> Result<bool, StateError> {
        let cached = self.snapshot.borrow().clone();
        let old = match cached {
            Some(snapshot) if snapshot.generation.as_deref() == expected => snapshot,
            _ => self.read_snapshot()?,
        };
        if old.generation.as_deref() != expected {
            return Ok(false);
        }
        let revision = old
            .envelope
            .revision
            .checked_add(1)
            .ok_or_else(|| StateError("revision exhausted".into()))?;
        let mut envelope = Envelope {
            state: next.clone(),
            revision,
            user_revisions: old.envelope.user_revisions.clone(),
            pending: Vec::new(),
        };
        let old_records = records(&old.envelope.state, self.now)?;
        let next_records = records(next, self.now)?;
        for (key, value) in &next_records {
            let previous = old_records.get(key);
            if previous != Some(value) || force_user.is_some_and(|id| key == &format!("user:{id}"))
            {
                envelope.pending.push(Change {
                    key: key.clone(),
                    value: value.clone(),
                    previous: previous.cloned(),
                    previous_revision: key
                        .strip_prefix("user:")
                        .and_then(|id| old.envelope.user_revisions.get(id).copied()),
                });
                if let Some(id) = key.strip_prefix("user:") {
                    envelope.user_revisions.insert(id.into(), revision);
                }
            }
        }
        for (key, value) in &old_records {
            if !next_records.contains_key(key) && !key.starts_with("audit:") {
                envelope.pending.push(Change {
                    key: key.clone(),
                    value: Value::Null,
                    previous: Some(value.clone()),
                    previous_revision: key
                        .strip_prefix("user:")
                        .and_then(|id| old.envelope.user_revisions.get(id).copied()),
                });
                if let Some(id) = key.strip_prefix("user:") {
                    envelope.user_revisions.insert(id.into(), revision);
                }
            }
        }
        let needed = 2 * envelope.pending.len() as u32 + 2;
        if self.calls.get().saturating_add(needed) > CALL_LIMIT {
            return Err(StateError("mutation exceeds remaining KV budget".into()));
        }
        let value =
            serde_json::to_vec(&envelope).map_err(|_| StateError("invalid coordinator".into()))?;
        if !self.put(ROOT, expected, &value, Some(revision))? {
            *self.snapshot.borrow_mut() = None;
            return Ok(false);
        }
        *self.snapshot.borrow_mut() = None;
        self.materialize(&envelope)?;
        Ok(true)
    }
    fn compact_loaded_state(mut state: AuthState) -> Result<AuthState, StateError> {
        state.audit_offset = state
            .audit_offset
            .checked_add(state.audit.len() as u64)
            .ok_or_else(|| StateError("audit sequence exhausted".into()))?;
        state.recent_audit.append(&mut state.audit);
        if state.recent_audit.len() > 50 {
            let drain_count = state.recent_audit.len() - 50;
            state.recent_audit.drain(..drain_count);
        }
        Ok(state)
    }
    fn load_user_from_snapshot(
        &self,
        id: &str,
        user_key: &str,
        snapshot: Snapshot,
        prefetched: Option<Result<Option<KvRecord>, StateError>>,
    ) -> Result<Option<User>, StateError> {
        let Some(canonical) = snapshot.envelope.state.users.get(id) else {
            return Ok(None);
        };
        let record_opt = match prefetched {
            Some(result) => result?,
            None => self.get(user_key)?,
        };
        let Some(record) = record_opt else {
            return Ok(None);
        };
        let user: User = match serde_json::from_slice(&record.value) {
            Ok(user) => user,
            Err(_) if record.value == b"null" => return Ok(None),
            Err(_) => return Err(StateError("invalid user record".into())),
        };
        let expected = snapshot.envelope.user_revisions.get(id).copied();
        if record.revision.is_some() && record.revision != expected {
            return Err(StateError("user projection revision mismatch".into()));
        }
        if &user == canonical && record.revision == expected {
            return Ok(Some(user));
        }
        if user.id != id || user.display_name.trim().is_empty() || user.display_name.len() > 200 {
            return Err(StateError("invalid CLI user edit".into()));
        }
        // A lookup can be stale. Prove this is still the primary's CLI edit
        // before importing it into the authoritative coordination record.
        if !self.put(
            user_key,
            Some(&record.generation),
            &record.value,
            record.revision,
        )? {
            return Err(StateError("CLI user edit was superseded".into()));
        }
        let mut state = snapshot.envelope.state;
        state.audit_offset = state
            .audit_offset
            .checked_add(state.audit.len() as u64)
            .ok_or_else(|| StateError("audit sequence exhausted".into()))?;
        state.recent_audit.append(&mut state.audit);
        if state.recent_audit.len() > 50 {
            let drain_count = state.recent_audit.len() - 50;
            state.recent_audit.drain(..drain_count);
        }
        state.users.insert(id.into(), user.clone());
        if !state.users.values().any(|u| {
            u.role == Role::Admin && !u.revoked && u.credentials.iter().any(|c| !c.revoked)
        }) {
            return Err(StateError("CLI edit would remove last admin".into()));
        }
        state.audit.push(AuditEntry {
            actor: "cli".into(),
            action: "user_edited".into(),
            target: id.into(),
            time: self.now,
            ip: String::new(),
        });
        if !self.commit(snapshot.generation.as_deref(), &state, Some(id))? {
            return Err(StateError("CLI edit generation conflict".into()));
        }
        Ok(Some(user))
    }
}

impl<K: Kv> StateStore for ProjectedStore<K> {
    fn load(&self) -> Result<VersionedState, StateError> {
        let cached = self.snapshot.borrow().clone();
        let snapshot = match cached {
            Some(snapshot) => snapshot,
            None => self.read_snapshot()?,
        };
        let state = Self::compact_loaded_state(snapshot.envelope.state)?;
        Ok(VersionedState {
            generation: snapshot.generation,
            state,
        })
    }
    fn load_user(&self, id: &str) -> Result<Option<User>, StateError> {
        if !is_valid_user_id(id) {
            return Ok(None);
        }
        let cached = self.snapshot.borrow().clone();
        let snapshot = match cached {
            Some(snapshot) => snapshot,
            None => self.read_snapshot()?,
        };
        let user_key = format!("user:{id}");
        self.load_user_from_snapshot(id, &user_key, snapshot, None)
    }
    fn load_user_and_state(&self, id: &str) -> Result<Option<(User, AuthState)>, StateError> {
        if !is_valid_user_id(id) {
            return Ok(None);
        }
        let user_key = format!("user:{id}");
        let cached = self.snapshot.borrow().clone();
        let (snapshot, prefetched_user) = match cached {
            Some(snapshot) => (snapshot, None),
            None => {
                let mut results = self.get_many(&[ROOT, &user_key])?.into_iter();
                let root = results
                    .next()
                    .unwrap_or_else(|| Err(StateError("KV lookup missing result".into())))?;
                let user_result = results
                    .next()
                    .unwrap_or_else(|| Err(StateError("KV lookup missing result".into())));
                let (snapshot, repaired) = self.finish_snapshot(root)?;
                (snapshot, (!repaired).then_some(user_result))
            }
        };
        let Some(user) = self.load_user_from_snapshot(id, &user_key, snapshot, prefetched_user)?
        else {
            return Ok(None);
        };
        let cached = self.snapshot.borrow().clone();
        let snapshot = match cached {
            Some(snapshot) => snapshot,
            None => self.read_snapshot()?,
        };
        Ok(Some((
            user,
            Self::compact_loaded_state(snapshot.envelope.state)?,
        )))
    }
    fn compare_and_swap(
        &self,
        expected: Option<&str>,
        next: &AuthState,
    ) -> Result<bool, StateError> {
        self.commit(expected, next, None)
    }
}

fn records(state: &AuthState, now: u64) -> Result<BTreeMap<String, Value>, StateError> {
    let mut result = BTreeMap::new();
    for (id, user) in &state.users {
        result.insert(
            format!("user:{id}"),
            serde_json::to_value(user).map_err(serialization)?,
        );
    }
    for (id, invite) in &state.invites {
        if invite.expires_at > now && !invite.revoked {
            result.insert(
                format!("invite:{id}"),
                serde_json::to_value(invite).map_err(serialization)?,
            );
        }
    }
    for (id, challenge) in &state.challenges {
        if challenge.expires_at > now {
            result.insert(
                format!("webauthn_challenge:{id}"),
                serde_json::to_value(challenge).map_err(serialization)?,
            );
        }
    }
    result.insert(
        "auth:setup_failures".into(),
        serde_json::to_value(&state.setup).map_err(serialization)?,
    );
    for (index, entry) in state.audit.iter().enumerate() {
        let sequence = state
            .audit_offset
            .checked_add(index as u64)
            .ok_or_else(|| StateError("audit sequence exhausted".into()))?;
        result.insert(
            format!("audit:{sequence:020}"),
            serde_json::to_value(entry).map_err(serialization)?,
        );
    }
    Ok(result)
}
fn serialization(_: serde_json::Error) -> StateError {
    StateError("record serialization failed".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[derive(Default)]
    struct CountingKv {
        items: RefCell<BTreeMap<String, KvRecord>>,
        ops: RefCell<Vec<(&'static str, String)>>,
        next_gen: Cell<u64>,
    }

    impl Kv for &CountingKv {
        fn get(&self, key: &str) -> Result<Option<KvRecord>, StateError> {
            self.ops.borrow_mut().push(("get", key.to_owned()));
            Ok(self.items.borrow().get(key).cloned())
        }
        fn put(
            &self,
            key: &str,
            expected: Option<&str>,
            value: &[u8],
            revision: Option<u64>,
        ) -> Result<bool, StateError> {
            self.ops.borrow_mut().push(("put", key.to_owned()));
            let mut items = self.items.borrow_mut();
            let matches = match (expected, items.get(key)) {
                (None, None) => true,
                (Some(gen), Some(existing)) => existing.generation == gen,
                _ => false,
            };
            if !matches {
                return Ok(false);
            }
            let gen = self.next_gen.get() + 1;
            self.next_gen.set(gen);
            items.insert(
                key.to_owned(),
                KvRecord {
                    generation: gen.to_string(),
                    value: value.to_vec(),
                    revision,
                },
            );
            Ok(true)
        }
    }

    #[test]
    fn project_new_non_user_key_uses_add_before_get_and_falls_back_on_conflict() {
        let kv = CountingKv::default();
        let store = ProjectedStore::new(&kv, 100);
        for key in [
            "audit:00000000000000000001",
            "invite:inv1",
            "webauthn_challenge:ch1",
        ] {
            kv.ops.borrow_mut().clear();
            let change = Change {
                key: key.into(),
                value: serde_json::json!({"ok": true}),
                previous: None,
                previous_revision: None,
            };
            store.project(&change, 1).unwrap();
            assert_eq!(*kv.ops.borrow(), vec![("put", key.to_owned())]);
        }

        // Replay of an already-materialized key returns Ok(false) on Add, then falls back to get.
        kv.ops.borrow_mut().clear();
        let replay = Change {
            key: "audit:00000000000000000001".into(),
            value: serde_json::json!({"ok": true}),
            previous: None,
            previous_revision: None,
        };
        store.project(&replay, 1).unwrap();
        assert_eq!(
            *kv.ops.borrow(),
            vec![
                ("put", "audit:00000000000000000001".to_owned()),
                ("get", "audit:00000000000000000001".to_owned()),
            ]
        );

        // Superseded revision is still rejected without overwriting.
        kv.items.borrow_mut().insert(
            "invite:superseded".into(),
            KvRecord {
                generation: "9".into(),
                value: serde_json::to_vec(&serde_json::json!({"newer": true})).unwrap(),
                revision: Some(5),
            },
        );
        let stale = Change {
            key: "invite:superseded".into(),
            value: serde_json::json!({"older": true}),
            previous: None,
            previous_revision: None,
        };
        assert!(store.project(&stale, 2).is_err());

        // New user:* keys still read before writing.
        kv.ops.borrow_mut().clear();
        let new_user = Change {
            key: "user:u1".into(),
            value: serde_json::json!({"id": "u1"}),
            previous: None,
            previous_revision: None,
        };
        store.project(&new_user, 1).unwrap();
        assert_eq!(
            *kv.ops.borrow(),
            vec![("get", "user:u1".to_owned()), ("put", "user:u1".to_owned()),]
        );
    }
}
