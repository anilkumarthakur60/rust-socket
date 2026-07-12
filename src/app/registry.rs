use crate::config::AppConfig;
use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::watch;

/// In-memory lookup table for configured Pusher applications.
///
/// Dual-indexed by `id` and `key` for O(1) lookups on both paths. The registry
/// is **read-only at runtime** — apps come from the declarative config (root
/// `apps[]` + `apps.d/`), and the only way to add, remove, or modify one is to
/// edit a file and reload (SIGHUP) or restart. No HTTP endpoint can mutate this.
///
/// Each app also carries a `watch::Sender<bool>` that's set to `true` when a
/// reload removes or disables the app. Connection actors clone the receiver
/// and use it as a per-app drain signal: removing an app from `apps.d/` (or
/// setting `enabled: false`) cleanly closes every socket for *that* tenant
/// with a Pusher 4200 reconnect frame, while leaving every other tenant
/// untouched.
///
/// Entries are `Arc<AppConfig>`: lookups are a refcount bump, and a reload
/// replaces an app's `Arc` only when its config actually changed, so live
/// connections can cheaply notice (`Arc::ptr_eq`) and pick up the new one.
#[derive(Clone)]
pub struct AppRegistry {
    by_id: Arc<DashMap<String, Arc<AppConfig>>>,
    by_key: Arc<DashMap<String, Arc<AppConfig>>>,
    drain: Arc<DashMap<String, watch::Sender<bool>>>,
    /// Serializes reloads (SIGHUP and the file watcher can fire together).
    reload_lock: Arc<std::sync::Mutex<()>>,
}

impl AppRegistry {
    pub fn new(apps: Vec<AppConfig>) -> Self {
        let by_id = DashMap::new();
        let by_key = DashMap::new();
        let drain = DashMap::new();
        for app in apps {
            let (tx, _rx) = watch::channel(false);
            drain.insert(app.id.clone(), tx);
            let app = Arc::new(app);
            by_id.insert(app.id.clone(), app.clone());
            by_key.insert(app.key.clone(), app);
        }
        Self {
            by_id: Arc::new(by_id),
            by_key: Arc::new(by_key),
            drain: Arc::new(drain),
            reload_lock: Arc::new(std::sync::Mutex::new(())),
        }
    }

    pub fn get_by_id(&self, app_id: &str) -> Option<Arc<AppConfig>> {
        self.by_id.get(app_id).map(|r| r.clone())
    }

    pub fn get_by_key(&self, app_key: &str) -> Option<Arc<AppConfig>> {
        self.by_key.get(app_key).map(|r| r.clone())
    }

    /// All apps sorted by id — used by the admin dashboard.
    pub fn all_apps(&self) -> Vec<Arc<AppConfig>> {
        let mut apps: Vec<Arc<AppConfig>> = self.by_id.iter().map(|r| r.value().clone()).collect();
        apps.sort_by(|a, b| a.id.cmp(&b.id));
        apps
    }

    /// Drain receiver for one app. `None` if the app was never registered;
    /// otherwise the receiver flips to `true` the moment the app is removed
    /// via `replace_apps`. Connection actors watch this alongside the global
    /// shutdown channel.
    pub fn drain_watch(&self, app_id: &str) -> Option<watch::Receiver<bool>> {
        self.drain.get(app_id).map(|r| r.subscribe())
    }

    /// Replace the registry contents from a freshly-loaded config (SIGHUP path).
    ///
    /// Returns a diff: `(added_ids, removed_ids, updated_ids)`. The caller
    /// uses these for logging; they're sorted alphabetically.
    ///
    /// For *removed* apps: the per-app drain watch is fired, which causes
    /// every live socket for that tenant to send a Pusher 4200 frame and close
    /// cleanly. New WebSocket upgrades (4001) and REST calls (404) for those
    /// apps fail immediately. Other apps are untouched. *Disabling* an app
    /// fires its drain the same way; new upgrades then get 4003 and REST
    /// calls 403. Adds and other updates take effect on the next operation.
    pub fn replace_apps(&self, new_apps: Vec<AppConfig>) -> RegistryDiff {
        let _reload = self.reload_lock.lock().unwrap_or_else(|e| e.into_inner());
        let old_ids: std::collections::HashSet<String> =
            self.by_id.iter().map(|r| r.key().clone()).collect();
        let new_ids: std::collections::HashSet<String> =
            new_apps.iter().map(|a| a.id.clone()).collect();

        let mut updated: Vec<String> = Vec::new();

        // 1. Drop apps that no longer exist. Fire each one's drain signal so
        //    its connection actors emit a 4200 and close.
        let removed: Vec<String> = {
            let mut v: Vec<String> = old_ids.difference(&new_ids).cloned().collect();
            v.sort();
            v
        };
        for id in &removed {
            if let Some((_, old)) = self.by_id.remove(id) {
                self.by_key.remove_if(&old.key, |_, v| v.id == *id);
            }
            if let Some((_, tx)) = self.drain.remove(id) {
                let _ = tx.send(true);
                // tx is dropped at end of scope; receivers see the value flip,
                // exit their select, and run cleanup.
            }
        }

        // 2. Add or update everything in the new set. Only mark an app as
        //    `updated` when its contents actually changed — a SIGHUP that
        //    touches one file shouldn't list every other app as "updated".
        for app in new_apps {
            let existing = self.by_id.get(&app.id).map(|r| r.value().clone());
            let was_present = existing.is_some();
            let changed = existing.as_ref().is_some_and(|e| **e != app);
            if was_present && !changed {
                continue;
            }
            // by_key may need rebinding if the key rotated. Only drop the old
            // key if it still points at *this* app: when two apps swap keys,
            // the other app may already own it.
            if let Some(ref e) = existing {
                if e.key != app.key {
                    self.by_key.remove_if(&e.key, |_, v| v.id == app.id);
                }
            }
            let disabled_now = existing.as_ref().is_some_and(|e| e.enabled) && !app.enabled;
            let app = Arc::new(app);
            self.by_id.insert(app.id.clone(), app.clone());
            self.by_key.insert(app.key.clone(), app.clone());
            if !was_present || disabled_now {
                // First-time add → create a fresh drain watch. Disabled →
                // close the app's sockets like a removal (after the new
                // config is in place, so reconnects see 4003), and start a
                // fresh watch for when it's enabled again.
                let (tx, _) = watch::channel(false);
                if let Some(old) = self.drain.insert(app.id.clone(), tx) {
                    let _ = old.send(true);
                }
            }
            if was_present {
                updated.push(app.id.clone());
            }
        }
        updated.sort();

        // 3. Added = new ∩ ¬old.
        let added: Vec<String> = {
            let mut v: Vec<String> = new_ids.difference(&old_ids).cloned().collect();
            v.sort();
            v
        };

        RegistryDiff {
            added,
            removed,
            updated,
        }
    }
}

/// Summary of what changed during a `replace_apps` call. Returned for logging.
#[derive(Debug, Default)]
pub struct RegistryDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub updated: Vec<String>,
}

impl RegistryDiff {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.updated.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app(id: &str, key: &str) -> AppConfig {
        serde_json::from_value(serde_json::json!({
            "id": id, "key": key, "secret": "s", "name": id
        }))
        .unwrap()
    }

    #[test]
    fn swapping_keys_between_apps_keeps_both() {
        let reg = AppRegistry::new(vec![app("a", "k1"), app("b", "k2")]);
        let diff = reg.replace_apps(vec![app("a", "k2"), app("b", "k1")]);
        assert_eq!(diff.updated, vec!["a", "b"]);
        assert_eq!(reg.get_by_key("k1").unwrap().id, "b");
        assert_eq!(reg.get_by_key("k2").unwrap().id, "a");
    }

    #[test]
    fn unchanged_apps_keep_their_arc() {
        let reg = AppRegistry::new(vec![app("a", "k1"), app("b", "k2")]);
        let before = reg.get_by_id("a").unwrap();
        let mut b = app("b", "k2");
        b.enable_client_messages = false;
        let diff = reg.replace_apps(vec![app("a", "k1"), b]);
        assert_eq!(diff.updated, vec!["b"]);
        assert!(Arc::ptr_eq(&before, &reg.get_by_id("a").unwrap()));
        assert!(!reg.get_by_id("b").unwrap().enable_client_messages);
    }
}
