//! Public ids and ULIDs, matching `internal/shared/id`.
//!
//! The hash salt is unused. Project 0's public id is the sentinel `"0"`, not the
//! 11-character encoding of zero.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::RngCore;
use serde::{Deserialize, Serialize};

const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Internal tenant id. Not a connection index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProjectId(pub i64);

/// 11-character public id, or the sentinel `"0"` for project 0.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PublicId(String);

/// 22-character unpadded URL-safe base64 of a 16-byte ULID.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Ulid(String);

#[derive(Debug, PartialEq, Eq)]
pub enum IdError {
    InvalidHash,
    #[allow(dead_code)] // returned by Ulid::to_bytes, which the vectors call
    InvalidUlid,
}

impl fmt::Display for IdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IdError::InvalidHash => write!(f, "invalid hash id"),
            IdError::InvalidUlid => write!(f, "invalid ulid"),
        }
    }
}

impl std::error::Error for IdError {}

impl PublicId {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn from_encoded(value: String) -> Self {
        PublicId(value)
    }
}

impl Ulid {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn from_encoded(value: String) -> Self {
        Ulid(value)
    }

    pub fn from_bytes(bytes: &[u8; 16]) -> Self {
        Ulid(URL_SAFE_NO_PAD.encode(bytes))
    }

    #[allow(dead_code)] // vector tests round-trip through this
    pub fn to_bytes(&self) -> Result<[u8; 16], IdError> {
        let raw = URL_SAFE_NO_PAD
            .decode(self.0.as_bytes())
            .map_err(|_| IdError::InvalidUlid)?;
        raw.try_into().map_err(|_| IdError::InvalidUlid)
    }
}

impl fmt::Display for PublicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for Ulid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Public id for a project. Zero is the sentinel `"0"`.
pub fn project_public_id(id: ProjectId, length: usize) -> PublicId {
    if id.0 == 0 {
        PublicId("0".to_string())
    } else {
        PublicId(encode_base62_fixed(id.0, length))
    }
}

/// Encodes `num` as base62, padded with leading zeros to `length`.
/// Negative numbers encode as an empty string. Values that need more than
/// `length` digits keep the least-significant digits.
pub fn encode_base62_fixed(num: i64, length: usize) -> String {
    if num < 0 {
        return String::new();
    }
    let mut n = num as u64;
    let mut digits = Vec::new();
    if n == 0 {
        digits.push(ALPHABET[0]);
    } else {
        while n > 0 {
            digits.push(ALPHABET[(n % 62) as usize]);
            n /= 62;
        }
        digits.reverse();
    }
    while digits.len() < length {
        digits.insert(0, ALPHABET[0]);
    }
    if digits.len() > length {
        let skip = digits.len() - length;
        digits.drain(..skip);
    }
    String::from_utf8(digits).expect("alphabet is ascii")
}

/// Decodes a fixed-length public id. The length must match `length`.
pub fn parse_hash_id(hash: &str, length: usize) -> Result<i64, IdError> {
    if hash.len() != length {
        return Err(IdError::InvalidHash);
    }
    decode_base62(hash)
}

/// `"0"` is project 0. Any other value is a fixed-length hash.
pub fn parse_project_public_id(hash: &str, length: usize) -> Result<ProjectId, IdError> {
    if hash == "0" {
        return Ok(ProjectId(0));
    }
    Ok(ProjectId(parse_hash_id(hash, length)?))
}

fn decode_base62(encoded: &str) -> Result<i64, IdError> {
    let mut result: i64 = 0;
    for ch in encoded.chars() {
        let index = ALPHABET
            .iter()
            .position(|c| *c as char == ch)
            .ok_or(IdError::InvalidHash)?;
        result = result
            .checked_mul(62)
            .and_then(|v| v.checked_add(index as i64))
            .ok_or(IdError::InvalidHash)?;
    }
    Ok(result)
}

/// Monotonic ULID generator. The 80-bit random suffix increments inside one millisecond.
#[derive(Debug)]
pub struct UlidGenerator {
    last: Option<(u64, u128)>,
}

impl UlidGenerator {
    pub fn new() -> Self {
        Self { last: None }
    }

    pub fn generate(&mut self) -> Ulid {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let (ms, rand80) = match self.last {
            Some((prev_ms, prev_rand)) if now <= prev_ms => {
                if prev_rand >= (1u128 << 80) - 1 {
                    (prev_ms + 1, 0)
                } else {
                    (prev_ms, prev_rand + 1)
                }
            }
            _ => (now, random_80()),
        };
        self.last = Some((ms, rand80));
        Ulid::from_bytes(&pack_ulid(ms, rand80))
    }
}

impl Default for UlidGenerator {
    fn default() -> Self {
        Self::new()
    }
}

fn random_80() -> u128 {
    let mut buf = [0u8; 16];
    rand::rng().fill_bytes(&mut buf);
    u128::from_be_bytes(buf) & ((1u128 << 80) - 1)
}

fn pack_ulid(ms: u64, rand80: u128) -> [u8; 16] {
    let mut out = [0u8; 16];
    let ms = ms & 0x0000_FFFF_FFFF_FFFF;
    out[0] = (ms >> 40) as u8;
    out[1] = (ms >> 32) as u8;
    out[2] = (ms >> 24) as u8;
    out[3] = (ms >> 16) as u8;
    out[4] = (ms >> 8) as u8;
    out[5] = ms as u8;
    let rand80 = rand80 & ((1u128 << 80) - 1);
    for i in 0..10 {
        out[15 - i] = (rand80 >> (8 * i)) as u8;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Vectors {
        hash_length: usize,
        sentinel_project_zero: String,
        hash_of_zero: String,
        hashids: Vec<HashRow>,
        ulids: Vec<UlidRow>,
    }

    #[derive(Deserialize)]
    struct HashRow {
        int: i64,
        hash: String,
    }

    #[derive(Deserialize)]
    struct UlidRow {
        bytes_hex: String,
        ulid: String,
    }

    fn vectors() -> Vectors {
        serde_json::from_str(include_str!("../tests/vectors/go-edefc7c.json")).unwrap()
    }

    #[test]
    fn matches_go_vectors() {
        let v = vectors();
        assert_eq!(v.sentinel_project_zero, "0");
        assert_ne!(v.sentinel_project_zero, v.hash_of_zero);
        assert_eq!(
            project_public_id(ProjectId(0), v.hash_length).as_str(),
            v.sentinel_project_zero
        );
        assert_eq!(encode_base62_fixed(0, v.hash_length), v.hash_of_zero);

        for row in &v.hashids {
            assert_eq!(
                encode_base62_fixed(row.int, v.hash_length),
                row.hash,
                "hash {}",
                row.int
            );
            if row.int >= 0 {
                assert_eq!(
                    parse_hash_id(&row.hash, v.hash_length).unwrap(),
                    row.int,
                    "parse {}",
                    row.hash
                );
            }
        }

        for row in &v.ulids {
            let bytes = hex_decode(&row.bytes_hex);
            let encoded = Ulid::from_bytes(&bytes);
            assert_eq!(encoded.as_str(), row.ulid);
            assert_eq!(encoded.as_str().len(), 22);
            assert_eq!(encoded.to_bytes().unwrap(), bytes);
        }
    }

    #[test]
    fn sentinel_is_not_the_hash_of_zero() {
        let v = vectors();
        assert!(parse_hash_id("0", v.hash_length).is_err());
        assert_eq!(
            parse_project_public_id("0", v.hash_length).unwrap(),
            ProjectId(0)
        );
        let hashed = encode_base62_fixed(1001, v.hash_length);
        assert_eq!(
            parse_project_public_id(&hashed, v.hash_length).unwrap(),
            ProjectId(1001)
        );
    }

    #[test]
    fn generated_ulids_are_monotonic_and_22_chars() {
        let mut gen = UlidGenerator::new();
        let mut prev = [0u8; 16];
        for i in 0..32 {
            let id = gen.generate();
            assert_eq!(id.as_str().len(), 22);
            let bytes = id.to_bytes().unwrap();
            if i > 0 {
                assert!(bytes > prev);
            }
            prev = bytes;
        }
    }

    fn hex_decode(s: &str) -> [u8; 16] {
        let mut out = [0u8; 16];
        for i in 0..16 {
            out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap();
        }
        out
    }
}
