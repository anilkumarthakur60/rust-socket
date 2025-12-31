use crate::config::AppConfig;
use dashmap::DashMap;
use std::sync::Arc;

/// In-memory registry of configured Pusher apps.
#[derive(Clone)]
pub struct AppManager {
    /// Keyed by app_id
    by_id: Arc<DashMap<String, AppConfig>>,
    /// Keyed by app_key
    by_key: Arc<DashMap<String, AppConfig>>,
}

impl AppManager {
    pub fn new(apps: Vec<AppConfig>) -> Self {
        let by_id: DashMap<String, AppConfig> = DashMap::new();
        let by_key: DashMap<String, AppConfig> = DashMap::new();

        for app in apps {
            by_id.insert(app.id.clone(), app.clone());
            by_key.insert(app.key.clone(), app);
        }

        AppManager {
            by_id: Arc::new(by_id),
            by_key: Arc::new(by_key),
        }
    }

    pub fn find_by_id(&self, app_id: &str) -> Option<AppConfig> {
        self.by_id.get(app_id).map(|r| r.clone())
    }

    pub fn find_by_key(&self, app_key: &str) -> Option<AppConfig> {
        self.by_key.get(app_key).map(|r| r.clone())
    }
}
