//! API-key parsing and the permission checks from `internal/shared/permission`.

pub mod token;

use std::collections::BTreeMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::Value;

const ACTION_ALL: &str = "*";
const CHANNEL_STATS: &str = "_stats";
const CHANNEL_LOGS: &str = "_logs";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Permission {
    resources: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiKeyParts {
    pub public_id: String,
    pub secret: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AuthError {
    InvalidPermission,
    InvalidApiKey,
}

impl Permission {
    pub fn allows_subscribe(&self, resource: &str) -> bool {
        let action = match resource {
            CHANNEL_STATS => "stats",
            CHANNEL_LOGS => "logs",
            _ => "subscribe",
        };
        self.can(resource, action)
    }

    pub fn allows_publish(&self, resource: &str) -> bool {
        self.can(resource, "publish")
    }

    pub fn allows_enqueue(&self, resource: &str) -> bool {
        self.can(resource, "enqueue") || self.can(resource, "publish")
    }

    pub fn allows_dequeue(&self, resource: &str) -> bool {
        self.can(resource, "dequeue") || self.can(resource, "subscribe")
    }

    pub fn can(&self, resource: &str, action: &str) -> bool {
        if let Some(actions) = self.resources.get("*") {
            if contains_action(actions, ACTION_ALL) || contains_action(actions, action) {
                return true;
            }
        }
        if let Some(actions) = self.resources.get(resource) {
            if contains_action(actions, action) {
                return true;
            }
        }
        false
    }

    pub fn to_json(&self) -> Value {
        let map = self
            .resources
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    Value::Array(v.iter().cloned().map(Value::String).collect()),
                )
            })
            .collect();
        Value::Object(map)
    }
}

fn contains_action(actions: &[String], target: &str) -> bool {
    actions
        .iter()
        .any(|action| action == ACTION_ALL || action == target)
}

/// Parses a permission document. Empty or JSON null is an empty grant.
/// The direct map is preferred; `{"resources": {...}}` is the legacy shape.
pub fn permission_from_json(data: &[u8]) -> Result<Permission, AuthError> {
    let trimmed = trim_ascii(data);
    if trimmed.is_empty() || trimmed == b"null" {
        return Ok(Permission {
            resources: BTreeMap::new(),
        });
    }
    if let Ok(resources) = serde_json::from_slice::<BTreeMap<String, Vec<String>>>(trimmed) {
        return Ok(Permission { resources });
    }
    #[derive(serde::Deserialize)]
    struct Wrapped {
        resources: BTreeMap<String, Vec<String>>,
    }
    let wrapped: Wrapped =
        serde_json::from_slice(trimmed).map_err(|_| AuthError::InvalidPermission)?;
    Ok(Permission {
        resources: wrapped.resources,
    })
}

#[allow(dead_code)] // exercised by unit tests; the socket path uses Permission directly
pub fn can_subscribe(data: &[u8], resource: &str) -> Result<bool, AuthError> {
    Ok(permission_from_json(data)?.allows_subscribe(resource))
}

#[allow(dead_code)] // exercised by unit tests; the socket path uses Permission directly
pub fn can_publish(data: &[u8], resource: &str) -> Result<bool, AuthError> {
    Ok(permission_from_json(data)?.allows_publish(resource))
}

pub fn wildcard_permission() -> Permission {
    permission_from_json(br#"{"*":["*"]}"#).expect("default permission")
}

/// `Authorization: Basic base64(publicId:secret)`.
pub fn parse_basic_authorization(header: &str) -> Result<ApiKeyParts, AuthError> {
    let encoded = header
        .strip_prefix("Basic ")
        .ok_or(AuthError::InvalidApiKey)?;
    decode_key_material(encoded)
}

/// Query `api_key`: percent-decoded, then standard base64 of `publicId:secret`.
pub fn parse_api_key_query(value: &str) -> Result<ApiKeyParts, AuthError> {
    let decoded = percent_decode(value)?;
    decode_key_material(&decoded)
}

fn decode_key_material(encoded: &str) -> Result<ApiKeyParts, AuthError> {
    let bytes = STANDARD
        .decode(encoded.trim())
        .map_err(|_| AuthError::InvalidApiKey)?;
    let text = String::from_utf8(bytes).map_err(|_| AuthError::InvalidApiKey)?;
    let mut parts = text.split(':');
    let public_id = parts.next().unwrap_or("");
    let secret = parts.next().unwrap_or("");
    if public_id.is_empty() || secret.is_empty() || parts.next().is_some() {
        return Err(AuthError::InvalidApiKey);
    }
    Ok(ApiKeyParts {
        public_id: public_id.to_string(),
        secret: secret.to_string(),
    })
}

fn trim_ascii(data: &[u8]) -> &[u8] {
    let start = data
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(data.len());
    let end = data
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map(|i| i + 1)
        .unwrap_or(start);
    &data[start..end]
}

fn percent_decode(input: &str) -> Result<String, AuthError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(AuthError::InvalidApiKey);
            }
            let hi = hex_val(bytes[i + 1])?;
            let lo = hex_val(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| AuthError::InvalidApiKey)
}

fn hex_val(b: u8) -> Result<u8, AuthError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(AuthError::InvalidApiKey),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn can_subscribe_allow_and_deny() {
        let cases = [
            (r#"{"*":["subscribe"]}"#, "_stats", false),
            (r#"{"*":["subscribe"]}"#, "_logs", false),
            (r#"{"*":["stats"]}"#, "_stats", true),
            (r#"{"*":["logs"]}"#, "_logs", true),
            (r#"{"*":["stats"]}"#, "_logs", false),
            (r#"{"*":["logs"]}"#, "_stats", false),
            (r#"{"*":["*"]}"#, "_stats", true),
            (r#"{"*":["subscribe"]}"#, "notifications", true),
            (r#"{"*":["stats"]}"#, "notifications", false),
            (r#"{"_stats":["stats"]}"#, "_stats", true),
            (r#"{"_logs":["logs"]}"#, "_logs", true),
        ];
        for (perm, resource, want) in cases {
            let got = can_subscribe(perm.as_bytes(), resource).unwrap();
            assert_eq!(got, want, "{perm} on {resource}");
        }
    }

    #[test]
    fn can_publish_allow_and_deny() {
        let cases = [
            (r#"{"*":["*"]}"#, "notifications", true),
            (r#"{"*":["publish"]}"#, "notifications", true),
            (r#"{"*":["subscribe"]}"#, "notifications", false),
            (r#"{"notifications":["publish"]}"#, "notifications", true),
            (r#"{"notifications":["publish"]}"#, "other", false),
            (r#"{"notifications":["*"]}"#, "notifications", true),
            (r#"{"*":["publish"]}"#, "_stats", true),
            (r#"{"_stats":["stats"]}"#, "_stats", false),
        ];
        for (perm, resource, want) in cases {
            let got = can_publish(perm.as_bytes(), resource).unwrap();
            assert_eq!(got, want, "{perm} on {resource}");
        }
    }

    #[test]
    fn legacy_resources_wrapper_and_null() {
        let wrapped = br#"{"resources":{"notifications":["subscribe"]}}"#;
        assert!(can_subscribe(wrapped, "notifications").unwrap());
        assert!(!can_subscribe(b"null", "notifications").unwrap());
        assert!(!can_subscribe(b"  {}", "notifications").unwrap());
        assert!(can_subscribe(b"nope", "notifications").is_err());
        let star = permission_from_json(br#"{"*":["*"]}"#).unwrap();
        assert_eq!(star.to_json(), serde_json::json!({"*": ["*"]}));
    }

    #[test]
    fn parses_basic_and_query_api_key() {
        let raw = "00000000001:s+ecret/with_chars";
        let encoded = STANDARD.encode(raw.as_bytes());
        let header = format!("Basic {encoded}");
        let parts = parse_basic_authorization(&header).unwrap();
        assert_eq!(parts.public_id, "00000000001");
        assert_eq!(parts.secret, "s+ecret/with_chars");

        let mut query = String::new();
        for b in encoded.bytes() {
            match b {
                b'+' => query.push_str("%2B"),
                b'/' => query.push_str("%2F"),
                b'=' => query.push_str("%3D"),
                c => query.push(c as char),
            }
        }
        let from_query = parse_api_key_query(&query).unwrap();
        assert_eq!(from_query, parts);
        assert!(parse_basic_authorization("Bearer nope").is_err());
        assert!(parse_api_key_query("%%%").is_err());
    }
}
