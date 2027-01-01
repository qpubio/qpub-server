//! Length-prefixed mesh frames (TCP/TLS). P9 heartbeats; P10 adds pub/sub ops.

use std::io;

use bytes::{Buf, BufMut, BytesMut};
use crc32fast::Hasher as Crc32;

/// Wire version for `MeshFrame`.
pub const FRAME_VERSION: u8 = 1;
/// Reject frames larger than this (snapshot install is one frame).
pub const MAX_FRAME_BODY: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Ping = 1,
    Pong = 2,
    Heartbeat = 3,
    OpSub = 4,
    OpUnsub = 5,
    OpMsg = 6,
    OpRaftRpc = 7,
    OpQueueRpc = 8,
    OpQueueWake = 9,
}

impl FrameType {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Ping),
            2 => Some(Self::Pong),
            3 => Some(Self::Heartbeat),
            4 => Some(Self::OpSub),
            5 => Some(Self::OpUnsub),
            6 => Some(Self::OpMsg),
            7 => Some(Self::OpRaftRpc),
            8 => Some(Self::OpQueueRpc),
            9 => Some(Self::OpQueueWake),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MeshFrame {
    pub frame_type: FrameType,
    pub payload: Vec<u8>,
}

impl MeshFrame {
    pub fn ping() -> Self {
        Self {
            frame_type: FrameType::Ping,
            payload: Vec::new(),
        }
    }

    pub fn pong() -> Self {
        Self {
            frame_type: FrameType::Pong,
            payload: Vec::new(),
        }
    }

    pub fn heartbeat(node_id: impl Into<Vec<u8>>) -> Self {
        Self {
            frame_type: FrameType::Heartbeat,
            payload: node_id.into(),
        }
    }

    pub fn op_sub(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpSub,
            payload,
        }
    }

    pub fn op_unsub(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpUnsub,
            payload,
        }
    }

    pub fn op_msg(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpMsg,
            payload,
        }
    }

    pub fn op_raft_rpc(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpRaftRpc,
            payload,
        }
    }

    pub fn op_queue_rpc(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpQueueRpc,
            payload,
        }
    }

    pub fn op_queue_wake(payload: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::OpQueueWake,
            payload,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let body_len = 2 + self.payload.len() + 4;
        let mut buf = BytesMut::with_capacity(4 + body_len);
        buf.put_u32(body_len as u32);
        buf.put_u8(FRAME_VERSION);
        buf.put_u8(self.frame_type as u8);
        buf.put_slice(&self.payload);
        let mut crc = Crc32::new();
        crc.update(&[FRAME_VERSION, self.frame_type as u8]);
        crc.update(&self.payload);
        buf.put_u32(crc.finalize());
        buf.to_vec()
    }

    pub fn decode(mut data: &[u8]) -> Result<Self, FrameError> {
        if data.len() < 4 {
            return Err(FrameError::Truncated);
        }
        let body_len = data.get_u32() as usize;
        if data.len() < body_len {
            return Err(FrameError::Truncated);
        }
        let body = &data[..body_len];
        data = &data[body_len..];
        if !data.is_empty() {
            return Err(FrameError::TrailingBytes);
        }
        if body.len() < 1 + 4 {
            return Err(FrameError::Truncated);
        }
        let version = body[0];
        if version != FRAME_VERSION {
            return Err(FrameError::BadVersion(version));
        }
        let frame_type = FrameType::from_u8(body[1]).ok_or(FrameError::UnknownType(body[1]))?;
        let payload_end = body.len() - 4;
        let payload = body[2..payload_end].to_vec();
        let mut crc_given = [0u8; 4];
        crc_given.copy_from_slice(&body[payload_end..]);
        let crc_given = u32::from_be_bytes(crc_given);
        let mut crc = Crc32::new();
        crc.update(&body[0..2]);
        crc.update(&payload);
        if crc.finalize() != crc_given {
            return Err(FrameError::CrcMismatch);
        }
        Ok(Self {
            frame_type,
            payload,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrameError {
    Truncated,
    TooLarge(usize),
    TrailingBytes,
    BadVersion(u8),
    UnknownType(u8),
    CrcMismatch,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "truncated frame"),
            Self::TooLarge(n) => write!(f, "frame body {n} exceeds max"),
            Self::TrailingBytes => write!(f, "trailing bytes after frame"),
            Self::BadVersion(v) => write!(f, "unsupported frame version {v}"),
            Self::UnknownType(t) => write!(f, "unknown frame type {t}"),
            Self::CrcMismatch => write!(f, "crc mismatch"),
        }
    }
}

impl std::error::Error for FrameError {}

/// Incremental decoder for a single TCP stream.
pub struct FrameDecoder {
    buf: BytesMut,
}

impl Default for FrameDecoder {
    fn default() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }
}

impl FrameDecoder {
    pub fn push(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
    }

    pub fn next_frame(&mut self) -> Result<Option<MeshFrame>, FrameError> {
        if self.buf.len() < 4 {
            return Ok(None);
        }
        let body_len = u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize;
        if body_len > MAX_FRAME_BODY {
            return Err(FrameError::TooLarge(body_len));
        }
        let total = 4 + body_len;
        if self.buf.len() < total {
            return Ok(None);
        }
        let frame_bytes = self.buf.split_to(total).freeze();
        MeshFrame::decode(&frame_bytes).map(Some)
    }
}

impl From<FrameError> for io::Error {
    fn from(value: FrameError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_frames() {
        for frame in [
            MeshFrame::ping(),
            MeshFrame::pong(),
            MeshFrame::heartbeat("node-a"),
        ] {
            let bytes = frame.encode();
            let back = MeshFrame::decode(&bytes).expect("decode");
            assert_eq!(frame, back);
        }
    }

    #[test]
    fn rejects_truncated() {
        let full = MeshFrame::heartbeat("x").encode();
        assert_eq!(
            MeshFrame::decode(&full[..full.len() - 2]),
            Err(FrameError::Truncated)
        );
    }

    #[test]
    fn decoder_streams_chunks() {
        let bytes = MeshFrame::ping().encode();
        let mut dec = FrameDecoder::default();
        dec.push(&bytes[..3]);
        assert!(dec.next_frame().unwrap().is_none());
        dec.push(&bytes[3..]);
        let frame = dec.next_frame().unwrap().expect("frame");
        assert_eq!(frame.frame_type, FrameType::Ping);
    }
}
