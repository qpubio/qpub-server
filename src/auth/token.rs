//! JWT issue/verify and token-request canonical signing (Go parity).

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;

use crate::config::TokenConfig;
use crate::id::{self, UlidGenerator};
use crate::raft::meta_sm::{ApiKey, Meta};

use super::{permission_from_json, AuthError, Permission};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug)]
pub enum TokenError {
    Invalid,
    Expired,
    Revoked,
    BadSignature,
    BadPermission,
}

#[derive(Debug, Serialize, Deserialize)]
struct ApiKeyClaims {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    permission: Option<Value>,
    jti: String,
    iat: i64,
    exp: i64,
}

pub fn permission_has_data(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Object(map) => !map.is_empty(),
        Value::Array(arr) => !arr.is_empty(),
        _ => true,
    }
}

fn algorithm(method: &str) -> Option<Algorithm> {
    match method {
        "HS256" => Some(Algorithm::HS256),
        "HS384" => Some(Algorithm::HS384),
        "HS512" => Some(Algorithm::HS512),
        _ => None,
    }
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs() as i64
}

pub fn issue_api_key_token(
    cfg: &TokenConfig,
    api_key_public_id: &str,
    secret: &str,
    permission: Option<Value>,
    alias: &str,
    expires_in_secs: u64,
) -> Result<String, TokenError> {
    let alg = algorithm(&cfg.signing_method).ok_or(TokenError::Invalid)?;
    let jti = UlidGenerator::new().generate().as_str().to_string();
    let iat = now_secs();
    let exp = iat + expires_in_secs as i64;
    let claims = ApiKeyClaims {
        alias: if alias.is_empty() {
            None
        } else {
            Some(alias.to_string())
        },
        permission,
        jti,
        iat,
        exp,
    };
    sign_hs_token(
        alg,
        api_key_public_id,
        secret,
        &serde_json::to_value(&claims).map_err(|_| TokenError::Invalid)?,
    )
}

fn sign_hs_token(
    alg: Algorithm,
    aki: &str,
    secret: &str,
    payload: &Value,
) -> Result<String, TokenError> {
    let alg_name = match alg {
        Algorithm::HS256 => "HS256",
        Algorithm::HS384 => "HS384",
        Algorithm::HS512 => "HS512",
        _ => return Err(TokenError::Invalid),
    };
    let header = serde_json::json!({"alg": alg_name, "typ": "JWT", "aki": aki});
    let header_b64 = b64url_json(&header)?;
    let payload_b64 = b64url_json(payload)?;
    let signing_input = format!("{header_b64}.{payload_b64}");
    let mac = hmac_for_alg(alg, secret.as_bytes(), signing_input.as_bytes())?;
    Ok(format!("{signing_input}.{}", b64url_bytes(&mac)))
}

fn hmac_for_alg(alg: Algorithm, secret: &[u8], data: &[u8]) -> Result<Vec<u8>, TokenError> {
    use sha2::{Sha384, Sha512};
    match alg {
        Algorithm::HS256 => {
            let mut mac = HmacSha256::new_from_slice(secret).map_err(|_| TokenError::Invalid)?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        Algorithm::HS384 => {
            let mut mac =
                Hmac::<Sha384>::new_from_slice(secret).map_err(|_| TokenError::Invalid)?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        Algorithm::HS512 => {
            let mut mac =
                Hmac::<Sha512>::new_from_slice(secret).map_err(|_| TokenError::Invalid)?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        _ => Err(TokenError::Invalid),
    }
}

fn b64url_json(value: &Value) -> Result<String, TokenError> {
    let bytes = serde_json::to_vec(value).map_err(|_| TokenError::Invalid)?;
    Ok(b64url_bytes(&bytes))
}

fn b64url_bytes(bytes: &[u8]) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    URL_SAFE_NO_PAD.encode(bytes)
}

pub struct VerifiedToken {
    #[allow(dead_code)]
    pub jti: String,
    pub alias: String,
    pub permission: Option<Value>,
}

pub fn verify_api_key_token(
    cfg: &TokenConfig,
    meta: &Meta,
    secret: &str,
    token: &str,
) -> Result<VerifiedToken, TokenError> {
    let alg = algorithm(&cfg.signing_method).ok_or(TokenError::Invalid)?;
    let mut validation = Validation::new(alg);
    validation.validate_exp = true;
    let data = decode::<ApiKeyClaims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map_err(|err| {
        if err.to_string().contains("ExpiredSignature") {
            TokenError::Expired
        } else {
            TokenError::Invalid
        }
    })?;
    if meta.is_revoked(&data.claims.jti) {
        return Err(TokenError::Revoked);
    }
    Ok(VerifiedToken {
        jti: data.claims.jti,
        alias: data.claims.alias.unwrap_or_default(),
        permission: data.claims.permission,
    })
}

pub fn decode_token_header_aki(token: &str) -> Option<String> {
    let header_b64 = token.split('.').next()?;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let bytes = URL_SAFE_NO_PAD.decode(header_b64).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    value
        .get("aki")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

pub fn authenticate_api_key_token(
    cfg: &TokenConfig,
    meta: &Meta,
    token: &str,
    hash_length: usize,
) -> Result<(ApiKey, VerifiedToken), TokenError> {
    let aki = decode_token_header_aki(token).ok_or(TokenError::Invalid)?;
    let internal = id::parse_hash_id(&aki, hash_length).map_err(|_| TokenError::Invalid)?;
    let key = meta.key(internal).ok_or(TokenError::Invalid)?;
    if key.status != crate::raft::meta_sm::KeyStatus::Active {
        return Err(TokenError::Invalid);
    }
    let verified = verify_api_key_token(cfg, meta, &key.secret, token)?;
    Ok((key.clone(), verified))
}

pub fn effective_permission(
    key: &ApiKey,
    verified: &VerifiedToken,
) -> Result<Permission, AuthError> {
    if let Some(ref perm) = verified.permission {
        if permission_has_data(perm) {
            return permission_from_json(perm.to_string().as_bytes());
        }
    }
    Ok(key.permission.clone())
}

#[derive(Debug, Deserialize)]
pub struct TokenRequestBody {
    pub aki: String,
    #[serde(default)]
    pub permission: Option<Value>,
    #[serde(default)]
    pub alias: String,
    pub timestamp: i64,
    pub signature: String,
}

pub fn token_request_tolerance() -> Duration {
    std::env::var("TOKEN_REQUEST_TIMESTAMP_TOLERANCE")
        .ok()
        .and_then(|s| humantime::parse_duration(&s))
        .filter(|d| *d > Duration::ZERO)
        .unwrap_or(Duration::from_secs(300))
}

pub fn verify_token_request(
    key: &ApiKey,
    key_id_param: &str,
    body: &TokenRequestBody,
) -> Result<Permission, TokenError> {
    if key.public_id.as_str() != key_id_param || body.aki != key_id_param {
        return Err(TokenError::Invalid);
    }
    if key.status != crate::raft::meta_sm::KeyStatus::Active {
        return Err(TokenError::Invalid);
    }
    let tolerance = token_request_tolerance();
    let now = now_secs();
    let diff = (now - body.timestamp).unsigned_abs();
    if diff > tolerance.as_secs() {
        return Err(TokenError::Invalid);
    }
    let canonical = build_canonical_token_request(body)?;
    if !verify_canonical_signature(&canonical, key.secret.as_bytes(), &body.signature) {
        return Err(TokenError::BadSignature);
    }
    if let Some(ref perm) = body.permission {
        if permission_has_data(perm) {
            return permission_from_json(perm.to_string().as_bytes())
                .map_err(|_| TokenError::BadPermission);
        }
    }
    Ok(key.permission.clone())
}

fn build_canonical_token_request(body: &TokenRequestBody) -> Result<String, TokenError> {
    let mut lines = vec![
        format!("aki={}", body.aki),
        format!("timestamp={}", body.timestamp),
    ];
    if !body.alias.is_empty() {
        lines.push(format!("alias={}", body.alias));
    }
    if let Some(ref perm) = body.permission {
        if permission_has_data(perm) {
            lines.push(format!(
                "permission={}",
                canonical_json(perm).map_err(|_| TokenError::Invalid)?
            ));
        }
    }
    Ok(lines.join("\n"))
}

fn canonical_json(value: &Value) -> Result<String, serde_json::Error> {
    let sorted = sort_json(value);
    serde_json::to_string(&sorted)
}

fn sort_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> =
                map.iter().map(|(k, v)| (k.clone(), sort_json(v))).collect();
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sort_json).collect()),
        other => other.clone(),
    }
}

fn verify_canonical_signature(canonical: &str, secret: &[u8], signature: &str) -> bool {
    let sig = signature.trim();
    if sig.is_empty() {
        return false;
    }
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    let decoded = match STANDARD.decode(sig) {
        Ok(b) => b,
        Err(_) => return false,
    };
    if decoded.len() != 32 {
        return false;
    }
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac");
    mac.update(canonical.as_bytes());
    mac.verify_slice(&decoded).is_ok()
}

pub fn bearer_from_header(value: &str) -> Option<&str> {
    value
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub fn query_unescape_token(raw: &str) -> String {
    auth_query_unescape(raw).unwrap_or_else(|_| raw.to_string())
}

fn auth_query_unescape(input: &str) -> Result<String, ()> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(());
            }
            let hi = hex_digit(bytes[i + 1])?;
            let lo = hex_digit(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| ())
}

fn hex_digit(b: u8) -> Result<u8, ()> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(()),
    }
}

// Avoid pulling humantime — parse simple duration for tolerance env
mod humantime {
    use std::time::Duration;

    pub fn parse_duration(s: &str) -> Option<Duration> {
        let s = s.trim();
        if let Some(secs) = s.strip_suffix('s') {
            if !s.contains('m') {
                let n: u64 = secs.parse().ok()?;
                return Some(Duration::from_secs(n));
            }
        }
        if let Some(mins) = s.strip_suffix('m') {
            let n: u64 = mins.parse().ok()?;
            return Some(Duration::from_secs(n * 60));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::wildcard_permission;
    use crate::config::TokenConfig;
    use crate::id::ProjectId;
    use crate::raft::meta_sm::{self, ApplyOutcome, KeyStatus, MetaCommand};

    fn token_cfg() -> TokenConfig {
        TokenConfig {
            signing_method: "HS256".into(),
            api_key_duration_secs: 3600,
            api_key_max_duration_secs: 86400,
        }
    }

    fn sample_key(meta: &mut meta_sm::Meta) -> ApiKey {
        apply_key(meta)
    }

    fn apply_key(meta: &mut meta_sm::Meta) -> ApiKey {
        meta_sm::apply(meta, MetaCommand::CreateTenant { id: ProjectId(1) }).unwrap();
        let ApplyOutcome::Key(key) = meta_sm::apply(
            meta,
            MetaCommand::CreateKey {
                tenant: ProjectId(1),
                name: "k".into(),
                secret: "vector-secret-key-for-jwt-tests-only!!".into(),
                permission: wildcard_permission(),
                status: KeyStatus::Active,
                expires_at: None,
            },
        )
        .unwrap() else {
            panic!("key");
        };
        key
    }

    #[test]
    fn issue_and_verify_roundtrip() {
        let mut meta = meta_sm::Meta::new(11);
        let key = sample_key(&mut meta);
        let perm = serde_json::json!({"c": ["publish"]});
        let tok = issue_api_key_token(
            &token_cfg(),
            key.public_id.as_str(),
            &key.secret,
            Some(perm.clone()),
            "a",
            600,
        )
        .unwrap();
        let verified = verify_api_key_token(&token_cfg(), &meta, &key.secret, &tok).unwrap();
        assert_eq!(verified.alias, "a");
        assert_eq!(verified.permission, Some(perm));
    }

    #[test]
    fn revoked_fails_after_meta_apply() {
        let mut meta = meta_sm::Meta::new(11);
        let key = sample_key(&mut meta);
        let tok = issue_api_key_token(
            &token_cfg(),
            key.public_id.as_str(),
            &key.secret,
            None,
            "",
            600,
        )
        .unwrap();
        let jti = verify_api_key_token(&token_cfg(), &meta, &key.secret, &tok)
            .unwrap()
            .jti;
        meta_sm::apply(&mut meta, MetaCommand::RevokeToken { jti: jti.clone() }).unwrap();
        assert!(matches!(
            verify_api_key_token(&token_cfg(), &meta, &key.secret, &tok),
            Err(TokenError::Revoked)
        ));
    }

    #[test]
    fn verify_go_vector_token_when_present() {
        #[derive(serde::Deserialize)]
        struct Vectors {
            jwt: Option<JwtFixture>,
        }
        #[derive(serde::Deserialize)]
        struct JwtFixture {
            secret: String,
            token: String,
            jti: String,
        }
        let v: Vectors =
            serde_json::from_str(include_str!("../../tests/vectors/go-edefc7c.json")).unwrap();
        let Some(jwt) = v.jwt else {
            return;
        };
        let mut meta = meta_sm::Meta::new(11);
        let _key = sample_key(&mut meta);
        let verified = verify_api_key_token(&token_cfg(), &meta, &jwt.secret, &jwt.token).unwrap();
        assert_eq!(verified.jti, jwt.jti);
    }
}
