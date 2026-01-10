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
    by_id:  Arc<DashMap<String, AppConfig>>,
    by_key: Arc<DashMap<String, AppConfig>>,
}

impl AppRegistry {
    pub fn new(apps: Vec<AppConfig>) -> Self {
        let by_id  = DashMap::new();
        let by_key = DashMap::new();
        for app in apps {
            by_id.insert(app.id.clone(), app.clone());
            by_key.insert(app.key.clone(), app);
        }
        Self { by_id: Arc::new(by_id), by_key: Arc::new(by_key) }
    }

    pub fn get_by_id(&self, app_id: &str) -> Option<AppConfig> {
        self.by_id.get(app_id).map(|r| r.clone())
    }

    pub fn get_by_key(&self, app_key: &str) -> Option<AppConfig> {
        self.by_key.get(app_key).map(|r| r.clone())
    }
}
