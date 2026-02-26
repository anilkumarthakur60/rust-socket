use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Compute HMAC-SHA256 and return lowercase hex string.
pub fn hmac_sha256(secret: &str, message: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key size");
    mac.update(message.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// Constant-time equality check to prevent timing attacks.
pub fn hmac_verify(secret: &str, message: &str, expected_hex: &str) -> bool {
    let computed = hmac_sha256(secret, message);
    // compare_strings is timing-safe via constant-time cmp
    constant_time_eq(computed.as_bytes(), expected_hex.as_bytes())
}

/// Length-preserving constant-time byte equality. Use anywhere a secret is
/// compared with attacker-controlled input (HMAC verification, admin keys).
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

/// Verify a Pusher REST API signature.
///
/// Pusher signs: `"{method}\n{path}\n{query_string}"` with the app secret.
pub fn verify_pusher_signature(
    secret: &str,
    method: &str,
    path: &str,
    query_params: &str,
    auth_signature: &str,
) -> bool {
    let to_sign = format!("{method}\n{path}\n{query_params}");
    hmac_verify(secret, &to_sign, auth_signature)
}

/// Sign a private-channel auth response.
///
/// Format: `"{socket_id}:{channel_name}"` (optionally `":{channel_data}"`)
pub fn sign_channel_auth(
    secret: &str,
    socket_id: &str,
    channel_name: &str,
    channel_data: Option<&str>,
) -> String {
    let message = match channel_data {
        Some(data) => format!("{socket_id}:{channel_name}:{data}"),
        None => format!("{socket_id}:{channel_name}"),
    };
    hmac_sha256(secret, &message)
}
