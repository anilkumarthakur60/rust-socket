use std::sync::Arc;

use crate::{
    config::AppConfig, crypto::verify_pusher_signature, error::AppError, router::state::AppState,
};

/// Max allowed clock skew between the caller's `auth_timestamp` and ours.
const MAX_TIMESTAMP_SKEW_SECS: u64 = 600;

/// Verify a Pusher-signed REST request and return the app it targets.
///
/// Follows the Pusher HTTP API spec: the signed string is
/// `"{METHOD}\n{path}\n{query}"`, where `query` is every query parameter
/// except `auth_signature`, keys lowercased, sorted by key, joined as
/// `key=value` with `&` (values URL-decoded). Signing over *all* params —
/// not a fixed list — is what lets `filter_by_prefix` / `info` from the
/// official libraries verify.
///
/// Also enforces:
/// - the app must be enabled (`403` otherwise),
/// - `auth_key` must equal the app's key,
/// - `auth_timestamp` is required and within ±600 s (replay window),
/// - `body_md5` is required for a non-empty body and must match it.
pub(super) fn verify_signed(
    state: &AppState,
    app_id: &str,
    method: &str,
    path: &str,
    raw_query: Option<&str>,
    body: &[u8],
) -> Result<Arc<AppConfig>, AppError> {
    let app = state
        .apps
        .get_by_id(app_id)
        .ok_or_else(|| AppError::AppNotFound(app_id.into()))?;

    let mut params: Vec<(String, String)> =
        form_urlencoded::parse(raw_query.unwrap_or("").as_bytes())
            .map(|(k, v)| (k.to_lowercase(), v.into_owned()))
            .collect();

    let get = |name: &str| {
        params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };

    let sig = get("auth_signature").ok_or(AppError::InvalidSignature)?;

    if get("auth_key").as_deref() != Some(app.key.as_str()) {
        return Err(AppError::InvalidSignature);
    }

    let ts: i64 = get("auth_timestamp")
        .ok_or(AppError::InvalidSignature)?
        .parse()
        .map_err(|_| AppError::InvalidSignature)?;
    if chrono::Utc::now().timestamp().abs_diff(ts) > MAX_TIMESTAMP_SKEW_SECS {
        return Err(AppError::Unauthorized);
    }

    if !body.is_empty() {
        let expected = get("body_md5").ok_or(AppError::InvalidSignature)?;
        if format!("{:x}", md5::compute(body)) != expected {
            return Err(AppError::InvalidSignature);
        }
    }

    params.retain(|(k, _)| k != "auth_signature");
    params.sort();
    let qs = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    if !verify_pusher_signature(&app.secret, method, path, &qs, &sig) {
        return Err(AppError::InvalidSignature);
    }
    // Checked after the signature, so only the app's owner learns it's off.
    if !app.enabled {
        return Err(AppError::AppDisabled(app.id.clone()));
    }
    Ok(app)
}
