//! Cluster mesh (SWIM membership + multiplexed TCP/TLS). Standalone skips all sockets.

pub mod bridge;
pub mod hrw;
pub mod interest;
pub mod metrics;
pub mod ops;
pub mod raft_bridge;
pub mod swim;
pub mod tls;
pub mod transport;
pub mod types;
pub mod wheel;

pub use bridge::MeshCluster;
pub use swim::spawn as spawn_mesh;
pub use tls::MeshTls;
pub use transport::MeshFrame;
pub use types::{LiveMemberSet, MemberState, MemberView};

use std::sync::Arc;

use arc_swap::ArcSwap;

/// Snapshot source for `GET /control/v1/server` and HRW.
#[derive(Clone)]
pub struct MeshHandle {
    members: Arc<ArcSwap<LiveMemberSet>>,
    cluster: Option<MeshCluster>,
}

impl MeshHandle {
    pub fn snapshot(&self) -> Arc<LiveMemberSet> {
        self.members.load_full()
    }

    pub fn cluster(&self) -> Option<&MeshCluster> {
        self.cluster.as_ref()
    }
}
