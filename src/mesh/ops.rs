//! Binary payloads for mesh pub/sub ops (`OP_SUB`, `OP_UNSUB`, `OP_MSG`).

use crate::id::TenantId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterestOp {
    pub tenant: TenantId,
    pub pattern: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MsgOp {
    pub tenant: TenantId,
    pub channel: String,
    /// Pre-encoded WebSocket text frame (action 10 data).
    pub frame: Vec<u8>,
}

pub fn encode_interest(tenant: TenantId, pattern: &str) -> Vec<u8> {
    let pat = pattern.as_bytes();
    let mut buf = Vec::with_capacity(8 + 2 + pat.len());
    buf.extend_from_slice(&tenant.0.to_le_bytes());
    buf.extend_from_slice(&(pat.len() as u16).to_le_bytes());
    buf.extend_from_slice(pat);
    buf
}

pub fn decode_interest(payload: &[u8]) -> Result<InterestOp, OpError> {
    if payload.len() < 10 {
        return Err(OpError::Truncated);
    }
    let tenant = TenantId(i64::from_le_bytes(payload[0..8].try_into().unwrap()));
    let pat_len = u16::from_le_bytes(payload[8..10].try_into().unwrap()) as usize;
    if payload.len() < 10 + pat_len {
        return Err(OpError::Truncated);
    }
    let pattern = std::str::from_utf8(&payload[10..10 + pat_len])
        .map_err(|_| OpError::Utf8)?
        .to_string();
    if payload.len() != 10 + pat_len {
        return Err(OpError::Trailing);
    }
    Ok(InterestOp { tenant, pattern })
}

pub fn encode_msg(tenant: TenantId, channel: &str, frame: &[u8]) -> Vec<u8> {
    let ch = channel.as_bytes();
    let mut buf = Vec::with_capacity(8 + 2 + ch.len() + 4 + frame.len());
    buf.extend_from_slice(&tenant.0.to_le_bytes());
    buf.extend_from_slice(&(ch.len() as u16).to_le_bytes());
    buf.extend_from_slice(ch);
    buf.extend_from_slice(&(frame.len() as u32).to_le_bytes());
    buf.extend_from_slice(frame);
    buf
}

pub fn decode_msg(payload: &[u8]) -> Result<MsgOp, OpError> {
    if payload.len() < 14 {
        return Err(OpError::Truncated);
    }
    let tenant = TenantId(i64::from_le_bytes(payload[0..8].try_into().unwrap()));
    let ch_len = u16::from_le_bytes(payload[8..10].try_into().unwrap()) as usize;
    if payload.len() < 10 + ch_len + 4 {
        return Err(OpError::Truncated);
    }
    let channel = std::str::from_utf8(&payload[10..10 + ch_len])
        .map_err(|_| OpError::Utf8)?
        .to_string();
    let off = 10 + ch_len;
    let frame_len = u32::from_le_bytes(payload[off..off + 4].try_into().unwrap()) as usize;
    if payload.len() < off + 4 + frame_len {
        return Err(OpError::Truncated);
    }
    let frame = payload[off + 4..off + 4 + frame_len].to_vec();
    if payload.len() != off + 4 + frame_len {
        return Err(OpError::Trailing);
    }
    Ok(MsgOp {
        tenant,
        channel,
        frame,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub enum OpError {
    Truncated,
    Trailing,
    Utf8,
}

impl std::fmt::Display for OpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "truncated op"),
            Self::Trailing => write!(f, "trailing op bytes"),
            Self::Utf8 => write!(f, "invalid utf-8"),
        }
    }
}

impl std::error::Error for OpError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interest_round_trip() {
        let raw = encode_interest(TenantId(1001), "foo.*");
        let op = decode_interest(&raw).unwrap();
        assert_eq!(op.tenant, TenantId(1001));
        assert_eq!(op.pattern, "foo.*");
    }

    #[test]
    fn msg_round_trip() {
        let frame = br#"{"action":10,"channel":"x"}"#.to_vec();
        let raw = encode_msg(TenantId(7), "bench", &frame);
        let op = decode_msg(&raw).unwrap();
        assert_eq!(op.tenant, TenantId(7));
        assert_eq!(op.channel, "bench");
        assert_eq!(op.frame, frame);
    }
}
