use crate::config::AppConfig;
use dashmap::DashMap;
use std::sync::Arc;

/// In-memory lookup table for configured Pusher applications.
///
/// Dual-indexed by `id` and `key` for O(1) lookups on both paths.
/// `AppConfig` is cheap to clone (small struct), so reads return owned values
/// with no lifetime coupling to the map.
#[derive(Clone)]
pub struct AppRegistry {
    by_id: Arc<DashMap<String, AppConfig>>,
    by_key: Arc<DashMap<String, AppConfig>>,
}

impl AppRegistry {
    pub fn new(apps: Vec<AppConfig>) -> Self {
        let by_id = DashMap::new();
        let by_key = DashMap::new();
        for app in apps {
            by_id.insert(app.id.clone(), app.clone());
            by_key.insert(app.key.clone(), app);
        }
        Self {
            by_id: Arc::new(by_id),
            by_key: Arc::new(by_key),
        }
    }

    pub fn get_by_id(&self, app_id: &str) -> Option<AppConfig> {
        self.by_id.get(app_id).map(|r| r.clone())
    }

    pub fn get_by_key(&self, app_key: &str) -> Option<AppConfig> {
        self.by_key.get(app_key).map(|r| r.clone())
    }

    /// All apps sorted by id — used by the admin dashboard.
    pub fn all_apps(&self) -> Vec<AppConfig> {
        let mut apps: Vec<AppConfig> = self.by_id.iter().map(|r| r.value().clone()).collect();
        apps.sort_by(|a, b| a.id.cmp(&b.id));
        apps
    }

    /// Insert a new app at runtime. Returns `false` if either the id or key
    /// already exists — duplicate keys would silently route traffic to the
    /// wrong tenant, so we reject the whole insertion atomically.
    pub fn insert_app(&self, app: AppConfig) -> bool {
        if self.by_id.contains_key(&app.id) || self.by_key.contains_key(&app.key) {
            return false;
        }
        self.by_id.insert(app.id.clone(), app.clone());
        self.by_key.insert(app.key.clone(), app);
        true
    }

    /// Remove an app at runtime. New WebSocket upgrades and REST publishes
    /// will start rejecting with `AppNotFound` immediately. Existing
    /// connections continue until they disconnect naturally — there is no
    /// per-app force-disconnect path yet.
    pub fn remove_app(&self, app_id: &str) -> bool {
        let Some((_, app)) = self.by_id.remove(app_id) else {
            return false;
        };
        self.by_key.remove(&app.key);
        true
    }

    /// Update safe runtime-mutable fields for an existing app.
    /// Returns `false` if the app id is not found.
    /// Immutable fields (`id`, `key`, `secret`, `name`) are ignored.
    pub fn update_app(&self, app_id: &str, patch: AppPatch) -> bool {
        let Some(mut by_id_entry) = self.by_id.get_mut(app_id) else {
            return false;
        };
        let app = by_id_entry.value_mut();
        if let Some(v) = patch.enabled {
            app.enabled = v;
        }
        if let Some(v) = patch.max_connections {
            app.max_connections = v;
        }
        if let Some(v) = patch.enable_client_messages {
            app.enable_client_messages = v;
        }
        if let Some(ref v) = patch.webhooks {
            app.webhooks = v.clone();
        }

        // Mirror changes into the by_key index.
        let key = app.key.clone();
        drop(by_id_entry);
        if let Some(mut by_key_entry) = self.by_key.get_mut(&key) {
            let app = by_key_entry.value_mut();
            if let Some(v) = patch.enabled {
                app.enabled = v;
            }
            if let Some(v) = patch.max_connections {
                app.max_connections = v;
            }
            if let Some(v) = patch.enable_client_messages {
                app.enable_client_messages = v;
            }
            if let Some(ref v) = patch.webhooks {
                app.webhooks = v.clone();
            }
        }
        true
    }
}

/// Partial-update payload for `AppRegistry::update_app`.
/// All fields are optional — only `Some` values are applied.
#[derive(Debug, Clone, Default)]
pub struct AppPatch {
    pub enabled: Option<bool>,
    pub max_connections: Option<usize>,
    pub enable_client_messages: Option<bool>,
    pub webhooks: Option<Vec<crate::config::WebhookConfig>>,
}
