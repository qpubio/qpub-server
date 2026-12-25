//! Cluster membership view shared with the control API and HRW.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    Alive,
    Suspect,
    Down,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberView {
    pub node_id: String,
    pub state: MemberState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub swim_addr: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mesh_tcp_addr: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct LiveMemberSet {
    pub members: Vec<MemberView>,
}

/// Parsed seed: `node_id@host:udp_port:tcp_port` or `host:udp_port:tcp_port`.
#[derive(Clone, Debug)]
pub struct SeedSpec {
    pub node_id: Option<String>,
    pub swim_addr: SocketAddr,
    pub mesh_tcp_addr: SocketAddr,
}
