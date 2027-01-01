//! Live cluster checks for P9 SWIM mesh (3 nodes, kill -9, standalone ports).

use std::collections::HashMap;
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

const BIN: &str = env!("CARGO_BIN_EXE_qpub-server");
static CLUSTER_LOCK: Mutex<()> = Mutex::new(());

fn cluster_guard() -> MutexGuard<'static, ()> {
    CLUSTER_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

struct Node {
    _child: Child,
    control_port: u16,
    ws_port: u16,
    /// Keeps per-node `DATA_DIR` on disk until the process exits.
    _data_dir: tempfile::TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self._child.kill();
        let _ = self._child.wait();
    }
}

impl Node {
    fn spawn(
        name: &str,
        control: u16,
        rest: u16,
        ws: u16,
        mesh_tcp: u16,
        mesh_udp: u16,
        seeds: &str,
    ) -> Self {
        let data_dir = tempfile::tempdir().expect("tempdir");
        let child = Command::new(BIN)
            .env("CLUSTER_MODE", "cluster")
            .env("NODE_ID", name)
            .env("SEEDS", seeds)
            .env("PORT_CONTROL_API", control.to_string())
            .env("PORT_REST_API", rest.to_string())
            .env("PORT_WEBSOCKET", ws.to_string())
            .env("PORT_MESH_TCP", mesh_tcp.to_string())
            .env("PORT_MESH_UDP", mesh_udp.to_string())
            .env("MESH_TLS_INSECURE", "1")
            .env("DATA_DIR", data_dir.path())
            .env(
                "CLUSTER_BOOTSTRAP",
                if seeds.is_empty() { "1" } else { "0" },
            )
            .env("CONTROL_API_TOKEN", "")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn node");
        Self {
            _child: child,
            control_port: control,
            ws_port: ws,
            _data_dir: data_dir,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_sharded(
        name: &str,
        control: u16,
        rest: u16,
        ws: u16,
        mesh_tcp: u16,
        mesh_udp: u16,
        seeds: &str,
        shards: usize,
    ) -> (Self, u16) {
        let data_dir = tempfile::tempdir().expect("tempdir");
        let child = Command::new(BIN)
            .env("CLUSTER_MODE", "cluster")
            .env("NODE_ID", name)
            .env("SEEDS", seeds)
            .env("QUEUE_SHARDS", shards.to_string())
            .env("PORT_CONTROL_API", control.to_string())
            .env("PORT_REST_API", rest.to_string())
            .env("PORT_WEBSOCKET", ws.to_string())
            .env("PORT_MESH_TCP", mesh_tcp.to_string())
            .env("PORT_MESH_UDP", mesh_udp.to_string())
            .env("MESH_TLS_INSECURE", "1")
            .env("DATA_DIR", data_dir.path())
            .env(
                "CLUSTER_BOOTSTRAP",
                if seeds.is_empty() { "1" } else { "0" },
            )
            .env("CONTROL_API_TOKEN", "")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn node");
        (
            Self {
                _child: child,
                control_port: control,
                ws_port: ws,
                _data_dir: data_dir,
            },
            rest,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_reusing_data(
        name: &str,
        control: u16,
        rest: u16,
        ws: u16,
        mesh_tcp: u16,
        mesh_udp: u16,
        seeds: &str,
        data_dir: &std::path::Path,
    ) -> Self {
        Self::spawn_reusing_data_sharded(
            name, control, rest, ws, mesh_tcp, mesh_udp, seeds, data_dir, 8,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_reusing_data_sharded(
        name: &str,
        control: u16,
        rest: u16,
        ws: u16,
        mesh_tcp: u16,
        mesh_udp: u16,
        seeds: &str,
        data_dir: &std::path::Path,
        shards: usize,
    ) -> Self {
        let child = Command::new(BIN)
            .env("CLUSTER_MODE", "cluster")
            .env("NODE_ID", name)
            .env("SEEDS", seeds)
            .env("QUEUE_SHARDS", shards.to_string())
            .env("PORT_CONTROL_API", control.to_string())
            .env("PORT_REST_API", rest.to_string())
            .env("PORT_WEBSOCKET", ws.to_string())
            .env("PORT_MESH_TCP", mesh_tcp.to_string())
            .env("PORT_MESH_UDP", mesh_udp.to_string())
            .env("MESH_TLS_INSECURE", "1")
            .env("DATA_DIR", data_dir)
            .env(
                "CLUSTER_BOOTSTRAP",
                if seeds.is_empty() { "1" } else { "0" },
            )
            .env("CONTROL_API_TOKEN", "")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn node");
        Self {
            _child: child,
            control_port: control,
            ws_port: ws,
            _data_dir: tempfile::tempdir().expect("placeholder"),
        }
    }

    fn wait_healthy(&self) {
        let url = format!("http://127.0.0.1:{}/health", self.control_port);
        for _ in 0..300 {
            if reqwest::blocking::get(&url)
                .map(|r| r.status().is_success())
                .unwrap_or(false)
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("node on :{} not healthy", self.control_port);
    }
}

fn alive_count(doc: &Value) -> usize {
    doc["members"]
        .as_array()
        .expect("members array")
        .iter()
        .filter(|m| m["state"] == "alive")
        .count()
}

fn wait_alive(control_port: u16, want: usize, timeout: Duration) {
    let url = format!("http://127.0.0.1:{}/control/v1/server", control_port);
    let start = Instant::now();
    loop {
        if let Ok(resp) = reqwest::blocking::get(&url) {
            if let Ok(doc) = resp.json::<Value>() {
                if alive_count(&doc) >= want {
                    return;
                }
            }
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for {want} alive members on :{control_port}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_down(control_port: u16, node_id: &str, timeout: Duration) {
    let url = format!("http://127.0.0.1:{}/control/v1/server", control_port);
    let start = Instant::now();
    loop {
        if let Ok(resp) = reqwest::blocking::get(&url) {
            if let Ok(doc) = resp.json::<Value>() {
                let down = doc["members"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|m| m["node_id"] == node_id && m["state"] == "down");
                if down {
                    return;
                }
            }
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for {node_id} down on :{control_port}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_p9_three_node_membership_kill_and_rejoin() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:8152:8151";
    let seed_n1_n2 = format!("{seed_n1},node-2@127.0.0.1:8252:8251");

    let n1 = Node::spawn("node-1", 8091, 8111, 8131, 8151, 8152, "");
    n1.wait_healthy();

    let n2 = Node::spawn("node-2", 8191, 8211, 8231, 8251, 8252, seed_n1);
    n2.wait_healthy();

    let n3 = Node::spawn("node-3", 8291, 8311, 8331, 8351, 8352, seed_n1_n2.as_str());
    n3.wait_healthy();

    wait_alive(n1.control_port, 3, Duration::from_secs(15));
    wait_alive(n2.control_port, 3, Duration::from_secs(5));
    wait_alive(n3.control_port, 3, Duration::from_secs(5));

    let pid = n3._child.id();
    std::process::Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()
        .expect("kill -9 node-3");
    drop(n3);

    wait_down(n1.control_port, "node-3", Duration::from_secs(2));
    wait_down(n2.control_port, "node-3", Duration::from_secs(2));

    let n3 = Node::spawn("node-3", 8291, 8311, 8331, 8351, 8352, seed_n1_n2.as_str());
    n3.wait_healthy();
    wait_alive(n1.control_port, 3, Duration::from_secs(15));
}

#[test]
fn standalone_does_not_bind_mesh_ports() {
    let _guard = cluster_guard();
    let data_dir = tempfile::tempdir().expect("tempdir");
    let mut child = Command::new(BIN)
        .env("CLUSTER_MODE", "standalone")
        .env("PORT_CONTROL_API", "18091")
        .env("PORT_REST_API", "18111")
        .env("PORT_WEBSOCKET", "18131")
        .env("DATA_DIR", data_dir.path())
        .env("CONTROL_API_TOKEN", "")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn standalone");

    let health = "http://127.0.0.1:18091/health";
    for _ in 0..200 {
        if reqwest::blocking::get(health)
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    assert!(mesh_port_free(18151), "standalone bound mesh tcp");
    assert!(mesh_port_free(18152), "standalone bound mesh udp");

    let _ = child.kill();
    let _ = child.wait();
}

fn mesh_port_free(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

fn provision_tenant(control_port: u16, id: i64) -> String {
    let base = format!("http://127.0.0.1:{control_port}");
    let client = reqwest::blocking::Client::new();
    let created: Value = client
        .post(format!("{base}/control/v1/tenants"))
        .json(&serde_json::json!({ "id": id }))
        .send()
        .expect("create tenant")
        .json()
        .expect("tenant json");
    let tid = created["id"].as_i64().expect("tenant id");
    let path = if tid < 0 {
        tid.to_string()
    } else {
        format!("{:020}", tid)
    };
    client
        .put(format!("{base}/control/v1/tenants/{path}/limits"))
        .json(&serde_json::json!({
            "inbound_per_second": -1,
            "outbound_per_second": -1,
        }))
        .send()
        .expect("limits")
        .error_for_status()
        .expect("limits ok");
    let key_resp = client
        .post(format!("{base}/control/v1/tenants/{path}/keys"))
        .json(&serde_json::json!({
            "name": "cluster-test",
            "permission": { "*": ["*"] },
        }))
        .send()
        .expect("key");
    assert_eq!(
        key_resp.status(),
        reqwest::StatusCode::CREATED,
        "create key"
    );
    let key: Value = key_resp.json().expect("key json");
    let kid = key["id"].as_str().expect("key id");
    let secret = key["secret_key"].as_str().expect("secret");
    use base64::Engine;
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{kid}:{secret}"));
    format!("Basic {token}")
}

fn mesh_op_msg_sent_total(control_port: u16) -> u64 {
    let url = format!("http://127.0.0.1:{control_port}/control/v1/metrics");
    let doc: Value = reqwest::blocking::get(&url)
        .expect("metrics")
        .json()
        .expect("metrics json");
    let Some(mesh) = doc.get("mesh") else {
        return 0;
    };
    let sent = mesh.get("frames_sent_by_peer").and_then(|v| v.as_object());
    let Some(sent) = sent else {
        return 0;
    };
    let mut total = 0u64;
    for counts in sent.values() {
        if let Some(n) = counts.get("op_msg").and_then(|v| v.as_u64()) {
            total += n;
        }
    }
    total
}

#[test]
fn cross_node_pubsub_ten_k() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:9152:9151";
    let n1 = Node::spawn("node-1", 9091, 9111, 9131, 9151, 9152, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 9191, 9211, 9231, 9251, 9252, seed_n1);
    n2.wait_healthy();
    wait_alive(n1.control_port, 2, Duration::from_secs(15));

    let auth_n1 = provision_tenant(n1.control_port, 9001);
    wait_tenant(n2.control_port, 9001, Duration::from_secs(30));
    let auth_n2 = auth_n1.clone();

    let received = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let received_sub = std::sync::Arc::clone(&received);
    let sub_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        rt.block_on(async {
            use futures_util::{SinkExt, StreamExt};
            use tokio_tungstenite::tungstenite::client::IntoClientRequest;
            let mut req = "ws://127.0.0.1:9231/v1".into_client_request().unwrap();
            req.headers_mut()
                .insert(http::header::AUTHORIZATION, auth_n2.parse().unwrap());
            let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
            ws.send(tokio_tungstenite::tungstenite::Message::Text(
                r#"{"action":4,"channel":"cluster.bench"}"#.into(),
            ))
            .await
            .unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                if let tokio_tungstenite::tungstenite::Message::Text(t) = msg {
                    let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
                    if v.get("action").and_then(|a| a.as_i64()) == Some(5) {
                        continue;
                    }
                    if v.get("action").and_then(|a| a.as_i64()) == Some(10) {
                        received_sub.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if received_sub.load(std::sync::atomic::Ordering::Relaxed) >= 10_000 {
                            break;
                        }
                    }
                }
            }
        });
    });

    std::thread::sleep(Duration::from_millis(600));

    let pub_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("pub rt");
    pub_rt.block_on(async {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = "ws://127.0.0.1:9131/v1".into_client_request().unwrap();
        req.headers_mut().insert(
            http::header::AUTHORIZATION,
            auth_n1.parse().unwrap(),
        );
        let (ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        let (mut write, mut read) = ws.split();
        tokio::spawn(async move {
            while read.next().await.is_some() {}
        });
        for seq in 0..10_000 {
            let body = format!(
                r#"{{"action":8,"channel":"cluster.bench","messages":[{{"data":{{"seq":{seq}}}}}]}}"#
            );
            write
                .send(tokio_tungstenite::tungstenite::Message::Text(body.into()))
                .await
                .unwrap();
        }
    });

    for _ in 0..800 {
        if received.load(std::sync::atomic::Ordering::Relaxed) >= 10_000 {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = sub_handle.join();
    panic!(
        "expected 10000 deliveries, got {}",
        received.load(std::sync::atomic::Ordering::Relaxed)
    );
}

#[test]
fn publish_without_remote_interest_sends_no_op_msg() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:8352:8351";
    let n1 = Node::spawn("node-1", 8391, 8411, 8431, 8351, 8352, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 8491, 8511, 8531, 8451, 8452, seed_n1);
    n2.wait_healthy();
    wait_alive(n1.control_port, 2, Duration::from_secs(15));

    let auth = provision_tenant(n1.control_port, 9002);
    let before = mesh_op_msg_sent_total(n1.control_port);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    rt.block_on(async {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = "ws://127.0.0.1:8431/v1".into_client_request().unwrap();
        req.headers_mut()
            .insert(http::header::AUTHORIZATION, auth.parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            r#"{"action":8,"channel":"nobody.here","messages":[{"data":{"x":1}}]}"#.into(),
        ))
        .await
        .unwrap();
    });

    std::thread::sleep(Duration::from_millis(100));
    let after = mesh_op_msg_sent_total(n1.control_port);
    assert_eq!(after, before, "unexpected OP_MSG frames");
}

#[test]
fn swim_down_drops_remote_interest_within_two_seconds() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:8552:8551";
    let n1 = Node::spawn("node-1", 8591, 8611, 8631, 8551, 8552, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 8691, 8711, 8731, 8651, 8652, seed_n1);
    n2.wait_healthy();
    wait_alive(n1.control_port, 2, Duration::from_secs(15));

    let auth_n1 = provision_tenant(n1.control_port, 9003);
    wait_tenant(n2.control_port, 9003, Duration::from_secs(30));
    let auth_n2 = auth_n1.clone();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    rt.block_on(async {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = "ws://127.0.0.1:8731/v1".into_client_request().unwrap();
        req.headers_mut()
            .insert(http::header::AUTHORIZATION, auth_n2.parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            r#"{"action":4,"channel":"down.test"}"#.into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
    });
    std::thread::sleep(Duration::from_millis(400));

    let baseline = mesh_op_msg_sent_total(n1.control_port);
    let pid = n2._child.id();
    std::process::Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()
        .expect("kill");
    drop(n2);
    wait_down(n1.control_port, "node-2", Duration::from_secs(2));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    rt.block_on(async {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = "ws://127.0.0.1:8631/v1".into_client_request().unwrap();
        req.headers_mut()
            .insert(http::header::AUTHORIZATION, auth_n1.parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            r#"{"action":8,"channel":"down.test","messages":[{"data":{"n":1}}]}"#.into(),
        ))
        .await
        .unwrap();
    });
    std::thread::sleep(Duration::from_millis(100));
    let after = mesh_op_msg_sent_total(n1.control_port);
    assert_eq!(after, baseline, "OP_MSG after peer down");
}

fn server_doc(control_port: u16) -> Value {
    let url = format!("http://127.0.0.1:{control_port}/control/v1/server");
    reqwest::blocking::get(&url)
        .expect("server")
        .json()
        .expect("server json")
}

fn group0_applied_index(control_port: u16) -> u64 {
    server_doc(control_port)
        .get("group0_applied_index")
        .and_then(|v| v.as_u64())
        .unwrap_or(0)
}

fn create_key_only(control_port: u16, tenant_id: i64) -> (String, String, u64) {
    let base = format!("http://127.0.0.1:{control_port}");
    let client = reqwest::blocking::Client::new();
    let path = if tenant_id < 0 {
        tenant_id.to_string()
    } else {
        format!("{:020}", tenant_id)
    };
    let resp = client
        .post(format!("{base}/control/v1/tenants/{path}/keys"))
        .json(&serde_json::json!({
            "name": "p11-repl",
            "permission": { "*": ["*"] },
        }))
        .send()
        .expect("key");
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED, "create key");
    let key: Value = resp.json().expect("key json");
    let index = group0_applied_index(control_port);
    (
        key["id"].as_str().expect("key id").to_string(),
        key["secret_key"].as_str().expect("secret").to_string(),
        index,
    )
}

fn wait_tenant(control_port: u16, tenant_id: i64, timeout: Duration) {
    let path = format!("{:020}", tenant_id);
    let url = format!("http://127.0.0.1:{control_port}/control/v1/tenants/{path}");
    let start = Instant::now();
    loop {
        if reqwest::blocking::get(&url)
            .map(|r| r.status().is_success())
            .unwrap_or(false)
        {
            return;
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for tenant {tenant_id} on :{control_port}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn create_tenant_and_key(control_port: u16, tenant_id: i64) -> (String, String, u64) {
    let base = format!("http://127.0.0.1:{control_port}");
    let client = reqwest::blocking::Client::new();
    let path = if tenant_id < 0 {
        tenant_id.to_string()
    } else {
        format!("{:020}", tenant_id)
    };
    client
        .post(format!("{base}/control/v1/tenants"))
        .json(&serde_json::json!({ "id": tenant_id }))
        .send()
        .expect("tenant")
        .error_for_status()
        .expect("tenant ok");
    client
        .put(format!("{base}/control/v1/tenants/{path}/limits"))
        .json(&serde_json::json!({
            "inbound_per_second": -1,
            "outbound_per_second": -1,
        }))
        .send()
        .expect("limits")
        .error_for_status()
        .expect("limits ok");
    let resp = client
        .post(format!("{base}/control/v1/tenants/{path}/keys"))
        .json(&serde_json::json!({
            "name": "p11-repl",
            "permission": { "*": ["*"] },
        }))
        .send()
        .expect("key");
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED, "create key");
    let key: Value = resp.json().expect("key json");
    let index = group0_applied_index(control_port);
    (
        key["id"].as_str().expect("key id").to_string(),
        key["secret_key"].as_str().expect("secret").to_string(),
        index,
    )
}

fn wait_group0_leader(control_port: u16, timeout: Duration) {
    let start = Instant::now();
    loop {
        if server_doc(control_port)
            .get("group0_leader_raft_id")
            .and_then(|v| v.as_u64())
            .is_some_and(|id| id > 0)
        {
            return;
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for group0 leader on :{control_port}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn living_leader_port(ports: &[u16]) -> Option<u16> {
    for port in ports {
        let Ok(resp) = reqwest::blocking::get(format!("http://127.0.0.1:{port}/control/v1/server"))
        else {
            continue;
        };
        let Ok(doc) = resp.json::<Value>() else {
            continue;
        };
        let leader = doc.get("group0_leader_raft_id").and_then(|v| v.as_u64());
        let self_id = doc.get("group0_raft_id").and_then(|v| v.as_u64());
        if leader.is_some() && leader == self_id {
            return Some(*port);
        }
    }
    None
}

fn wait_living_leader(ports: &[u16], timeout: Duration) -> u16 {
    let start = Instant::now();
    loop {
        if let Some(port) = living_leader_port(ports) {
            return port;
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for a living group0 leader on {ports:?}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_ws_auth(ws_port: u16, auth: &str, timeout: Duration) {
    let start = Instant::now();
    loop {
        if ws_connect_auth(ws_port, auth) {
            return;
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for WS auth on :{ws_port}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn wait_group0_ready(ports: &[u16], timeout: Duration) {
    for port in ports {
        wait_applied_at_least(*port, 5, timeout);
    }
}

fn wait_applied_at_least(control_port: u16, min_index: u64, timeout: Duration) {
    let start = Instant::now();
    loop {
        if group0_applied_index(control_port) >= min_index {
            return;
        }
        if start.elapsed() > timeout {
            panic!(
                "timeout: :{control_port} applied={} want>={min_index}",
                group0_applied_index(control_port)
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn basic_auth_token(key_id: &str, secret: &str) -> String {
    use base64::Engine;
    let token = base64::engine::general_purpose::STANDARD.encode(format!("{key_id}:{secret}"));
    format!("Basic {token}")
}

fn ws_connect_auth(ws_port: u16, auth: &str) -> bool {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("rt");
    rt.block_on(async {
        use futures_util::StreamExt;
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = format!("ws://127.0.0.1:{ws_port}/v1")
            .into_client_request()
            .unwrap();
        req.headers_mut()
            .insert(http::header::AUTHORIZATION, auth.parse().unwrap());
        let Ok((mut ws, _)) = tokio_tungstenite::connect_async(req).await else {
            return false;
        };
        matches!(
            ws.next().await,
            Some(Ok(tokio_tungstenite::tungstenite::Message::Text(_)))
        )
    })
}

#[test]
fn p11_meta_replicates_key_for_ws_auth() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:7552:7551";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:7652:7651");
    let n1 = Node::spawn("node-1", 7491, 7511, 7531, 7551, 7552, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 7591, 7611, 7631, 7651, 7652, seed_n1);
    n2.wait_healthy();
    let n3 = Node::spawn("node-3", 7691, 7711, 7731, 7751, 7752, seed_all.as_str());
    n3.wait_healthy();
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    wait_group0_leader(n1.control_port, Duration::from_secs(30));
    wait_group0_leader(n2.control_port, Duration::from_secs(30));
    wait_group0_ready(
        &[n1.control_port, n2.control_port, n3.control_port],
        Duration::from_secs(45),
    );

    create_tenant_and_key(n1.control_port, 7101);
    wait_tenant(n2.control_port, 7101, Duration::from_secs(60));
    let (kid, secret, idx) = create_key_only(n2.control_port, 7101);
    wait_applied_at_least(n3.control_port, idx, Duration::from_secs(30));
    wait_tenant(n3.control_port, 7101, Duration::from_secs(30));
    let auth = basic_auth_token(&kid, &secret);
    wait_ws_auth(n3.ws_port, auth.as_str(), Duration::from_secs(15));
}

fn leader_control_port(nodes: &[(&Node, &str)]) -> Option<u16> {
    for (node, _) in nodes {
        let doc = server_doc(node.control_port);
        let leader = doc.get("group0_leader_raft_id")?.as_u64()?;
        let self_id = doc.get("group0_raft_id")?.as_u64()?;
        if leader == self_id {
            return Some(node.control_port);
        }
    }
    None
}

#[test]
fn p11_survives_group0_leader_kill() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:7852:7851";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:7952:7951");
    let mut n1 = Node::spawn("node-1", 7791, 7811, 7831, 7851, 7852, "");
    n1.wait_healthy();
    let mut n2 = Node::spawn("node-2", 7891, 7911, 7931, 7951, 7952, seed_n1);
    n2.wait_healthy();
    let mut n3 = Node::spawn("node-3", 7991, 8011, 8031, 8051, 8052, seed_all.as_str());
    n3.wait_healthy();
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    wait_group0_leader(n1.control_port, Duration::from_secs(45));
    wait_group0_leader(n2.control_port, Duration::from_secs(45));
    wait_group0_leader(n3.control_port, Duration::from_secs(45));
    wait_group0_ready(
        &[n1.control_port, n2.control_port, n3.control_port],
        Duration::from_secs(45),
    );

    let nodes = vec![(&n1, "node-1"), (&n2, "node-2"), (&n3, "node-3")];
    let start = Instant::now();
    let leader_port = loop {
        if let Some(p) = leader_control_port(&nodes) {
            break p;
        }
        if start.elapsed() > Duration::from_secs(30) {
            panic!("no group0 leader elected");
        }
        std::thread::sleep(Duration::from_millis(100));
    };

    let (killed_id, survivor_port) = if leader_port == n1.control_port {
        std::process::Command::new("kill")
            .args(["-9", &n1._child.id().to_string()])
            .status()
            .expect("kill");
        let _ = n1._child.wait();
        ("node-1", n2.control_port)
    } else if leader_port == n2.control_port {
        std::process::Command::new("kill")
            .args(["-9", &n2._child.id().to_string()])
            .status()
            .expect("kill");
        let _ = n2._child.wait();
        ("node-2", n1.control_port)
    } else {
        std::process::Command::new("kill")
            .args(["-9", &n3._child.id().to_string()])
            .status()
            .expect("kill");
        let _ = n3._child.wait();
        ("node-3", n1.control_port)
    };

    wait_down(survivor_port, killed_id, Duration::from_secs(15));
    let remaining: Vec<u16> = [n1.control_port, n2.control_port, n3.control_port]
        .into_iter()
        .filter(|p| *p != leader_port)
        .collect();
    let new_leader = wait_living_leader(&remaining, Duration::from_secs(90));
    create_tenant_and_key(new_leader, 7102);
    for port in remaining {
        wait_tenant(port, 7102, Duration::from_secs(30));
    }
}

#[test]
fn p11_restarted_node_catches_up_applied_index() {
    let _guard = cluster_guard();
    let seed_n1 = "node-1@127.0.0.1:8452:8451";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:8552:8551");
    let n1_data = tempfile::tempdir().expect("n1 data");
    let n2_data = tempfile::tempdir().expect("n2 data");
    let n3_data = tempfile::tempdir().expect("n3 data");
    let mut n1 =
        Node::spawn_reusing_data("node-1", 8791, 8811, 8831, 8451, 8452, "", n1_data.path());
    n1.wait_healthy();
    let mut n2 = Node::spawn_reusing_data(
        "node-2",
        8891,
        8911,
        8931,
        8551,
        8552,
        seed_n1,
        n2_data.path(),
    );
    n2.wait_healthy();
    let mut n3 = Node::spawn_reusing_data(
        "node-3",
        8991,
        9011,
        9031,
        8651,
        8652,
        seed_all.as_str(),
        n3_data.path(),
    );
    n3.wait_healthy();
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    wait_group0_leader(n1.control_port, Duration::from_secs(45));
    wait_group0_leader(n2.control_port, Duration::from_secs(45));
    wait_group0_leader(n3.control_port, Duration::from_secs(45));
    wait_group0_ready(
        &[n1.control_port, n2.control_port, n3.control_port],
        Duration::from_secs(45),
    );

    let nodes = vec![(&n1, "node-1"), (&n2, "node-2"), (&n3, "node-3")];
    let leader_port = leader_control_port(&nodes).expect("leader");
    let (kid, secret, _) = create_tenant_and_key(n1.control_port, 7103);
    wait_tenant(n2.control_port, 7103, Duration::from_secs(30));
    wait_tenant(n3.control_port, 7103, Duration::from_secs(30));

    let (restart_name, restart_seeds, restart_data, control, rest, ws, tcp, udp) =
        if leader_port == n1.control_port {
            let pid = n1._child.id();
            std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status()
                .expect("kill");
            let _ = n1._child.wait();
            (
                "node-1",
                seed_n1,
                n1_data.path().to_path_buf(),
                8791,
                8811,
                8831,
                8451,
                8452,
            )
        } else if leader_port == n2.control_port {
            let pid = n2._child.id();
            std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status()
                .expect("kill");
            let _ = n2._child.wait();
            (
                "node-2",
                seed_n1,
                n2_data.path().to_path_buf(),
                8891,
                8911,
                8931,
                8551,
                8552,
            )
        } else {
            let pid = n3._child.id();
            std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status()
                .expect("kill");
            let _ = n3._child.wait();
            (
                "node-3",
                seed_all.as_str(),
                n3_data.path().to_path_buf(),
                8991,
                9011,
                9031,
                8651,
                8652,
            )
        };

    let remaining: Vec<u16> = [n1.control_port, n2.control_port, n3.control_port]
        .into_iter()
        .filter(|p| *p != leader_port)
        .collect();
    let survivor = wait_living_leader(&remaining, Duration::from_secs(45));
    let (_kid2, _secret2, idx) = create_key_only(survivor, 7103);

    let restarted = Node::spawn_reusing_data(
        restart_name,
        control,
        rest,
        ws,
        tcp,
        udp,
        restart_seeds,
        &restart_data,
    );
    restarted.wait_healthy();
    wait_applied_at_least(restarted.control_port, idx, Duration::from_secs(120));
    wait_tenant(restarted.control_port, 7103, Duration::from_secs(30));
    let auth = basic_auth_token(&kid, &secret);
    wait_ws_auth(restarted.ws_port, auth.as_str(), Duration::from_secs(15));
}

fn tenant_path(id: i64) -> String {
    if id < 0 {
        id.to_string()
    } else {
        format!("{id:020}")
    }
}

/// Returns the HTTP status, or 0 on a transport error (e.g. a killed node).
fn q_enqueue(
    client: &reqwest::blocking::Client,
    rest: u16,
    auth: &str,
    queue: &str,
    seq: i64,
) -> u16 {
    let url = format!("http://127.0.0.1:{rest}/v1/queue/{queue}/jobs");
    match client
        .post(&url)
        .header("authorization", auth)
        .json(&json!({ "payload": { "seq": seq } }))
        .send()
    {
        Ok(r) => r.status().as_u16(),
        Err(_) => 0,
    }
}

fn q_pull(
    client: &reqwest::blocking::Client,
    rest: u16,
    auth: &str,
    queue: &str,
    worker: &str,
    batch: usize,
    wait: &str,
) -> Vec<(String, u64, i64)> {
    let url = format!("http://127.0.0.1:{rest}/v1/queue/{queue}/pull");
    let Ok(resp) = client
        .post(&url)
        .header("authorization", auth)
        .json(&json!({ "worker_id": worker, "batch_size": batch, "wait": wait }))
        .send()
    else {
        return Vec::new();
    };
    if !resp.status().is_success() {
        return Vec::new();
    }
    let Ok(doc) = resp.json::<Value>() else {
        return Vec::new();
    };
    doc["jobs"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|j| {
                    let id = j["id"].as_str()?.to_string();
                    let token = j["lease_token"].as_u64()?;
                    let seq = j["payload"]["seq"].as_i64()?;
                    Some((id, token, seq))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn q_ack(
    client: &reqwest::blocking::Client,
    rest: u16,
    auth: &str,
    queue: &str,
    job_id: &str,
    worker: &str,
    token: u64,
) -> u16 {
    let url = format!("http://127.0.0.1:{rest}/v1/queue/{queue}/jobs/{job_id}/ack");
    match client
        .post(&url)
        .header("authorization", auth)
        .json(&json!({ "worker_id": worker, "lease_token": token }))
        .send()
    {
        Ok(r) => r.status().as_u16(),
        Err(_) => 0,
    }
}

/// `(completed, active)` for one queue; `active == i64::MAX` signals the shard
/// had no reachable leader (keep waiting rather than reading a false zero).
fn q_counts(control: u16, tpath: &str, queue: &str) -> (i64, i64) {
    let url =
        format!("http://127.0.0.1:{control}/control/v1/tenants/{tpath}/queues/{queue}/jobs/counts");
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let Ok(resp) = client.get(&url).send() else {
        return (0, i64::MAX);
    };
    if !resp.status().is_success() {
        return (0, i64::MAX);
    }
    let Ok(doc) = resp.json::<Value>() else {
        return (0, i64::MAX);
    };
    let completed = doc["completed"].as_i64().unwrap_or(0);
    let active: i64 = ["pending", "scheduled", "running"]
        .iter()
        .map(|k| doc[*k].as_i64().unwrap_or(0))
        .sum();
    (completed, active)
}

/// Sums `(completed, active)` across `queues`, trying each control port until
/// one answers for every queue. Returns `active == i64::MAX` if none could.
fn q_totals(controls: &[u16], tpath: &str, queues: &[String]) -> (i64, i64) {
    for c in controls {
        let mut completed = 0i64;
        let mut active = 0i64;
        let mut ok = true;
        for q in queues {
            let (cc, aa) = q_counts(*c, tpath, q);
            if aa == i64::MAX {
                ok = false;
                break;
            }
            completed += cc;
            active += aa;
        }
        if ok {
            return (completed, active);
        }
    }
    (0, i64::MAX)
}

fn node_raft_id(control: u16) -> Option<u64> {
    server_doc(control)["queue_shards"]
        .as_array()?
        .first()?
        .get("raft_id")?
        .as_u64()
}

fn shard_leader_ids(control: u16) -> Vec<Option<u64>> {
    server_doc(control)["queue_shards"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|s| s.get("leader_raft_id").and_then(|v| v.as_u64()))
                .collect()
        })
        .unwrap_or_default()
}

fn wait_all_shards_have_leader(controls: &[u16], shards: usize, timeout: Duration) {
    let start = Instant::now();
    loop {
        for c in controls {
            let leaders = shard_leader_ids(*c);
            if leaders.len() == shards && leaders.iter().all(|l| l.is_some()) {
                return;
            }
        }
        if start.elapsed() > timeout {
            panic!("timeout waiting for all {shards} shard leaders");
        }
        std::thread::sleep(Duration::from_millis(150));
    }
}

fn wait_all_shards_replicated(
    controls: &[u16],
    shards: usize,
    want_voters: usize,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        for c in controls {
            let doc = server_doc(*c);
            if let Some(arr) = doc["queue_shards"].as_array() {
                if arr.len() == shards
                    && arr.iter().all(|s| {
                        s["leader_raft_id"].as_u64().is_some()
                            && s["voters"].as_u64().unwrap_or(0) as usize >= want_voters
                    })
                {
                    return;
                }
            }
        }
        if start.elapsed() > timeout {
            let dump = server_doc(controls[0])["queue_shards"].clone();
            panic!("timeout waiting for {shards} shards to reach {want_voters} voters: {dump}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn wait_shard_leaders_spread(control: u16, shards: usize, timeout: Duration) {
    let start = Instant::now();
    loop {
        let leaders: Vec<u64> = shard_leader_ids(control).into_iter().flatten().collect();
        let distinct: HashMap<u64, ()> = leaders.iter().copied().map(|id| (id, ())).collect();
        if leaders.len() == shards && distinct.len() >= 3 {
            return;
        }
        if start.elapsed() > timeout {
            panic!(
                "timeout waiting for shard leaders to spread: {:?}",
                server_doc(control)["queue_shards"]
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn busiest_shard_leader_port(controls: &[u16], shards: usize) -> u16 {
    let mut leaders = Vec::new();
    for c in controls {
        let l = shard_leader_ids(*c);
        if l.len() == shards && l.iter().all(|x| x.is_some()) {
            leaders = l;
            break;
        }
    }
    let mut tally: HashMap<u64, usize> = HashMap::new();
    for l in leaders.into_iter().flatten() {
        *tally.entry(l).or_default() += 1;
    }
    let busiest_raft = tally
        .into_iter()
        .max_by_key(|(_, n)| *n)
        .map(|(id, _)| id)
        .expect("a shard leader");
    for c in controls {
        if node_raft_id(*c) == Some(busiest_raft) {
            return *c;
        }
    }
    panic!("no control port maps to raft id {busiest_raft}");
}

fn kill_by_control(nodes: &[&Node], control: u16) {
    for n in nodes {
        if n.control_port == control {
            let _ = Command::new("kill")
                .args(["-9", &n._child.id().to_string()])
                .status();
        }
    }
}

#[test]
fn p12_parked_pull_wakes_across_nodes() {
    let _guard = cluster_guard();
    let shards = 4;
    let seed_n1 = "node-1@127.0.0.1:12152:12151";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:12252:12251");
    let (n1, rest1) = Node::spawn_sharded("node-1", 12091, 12111, 12131, 12151, 12152, "", shards);
    n1.wait_healthy();
    let (n2, _rest2) =
        Node::spawn_sharded("node-2", 12191, 12211, 12231, 12251, 12252, seed_n1, shards);
    n2.wait_healthy();
    let (n3, rest3) = Node::spawn_sharded(
        "node-3", 12291, 12311, 12331, 12351, 12352, &seed_all, shards,
    );
    n3.wait_healthy();

    let controls = [n1.control_port, n2.control_port, n3.control_port];
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    let tenant = 12001;
    let auth = provision_tenant(n1.control_port, tenant);
    wait_tenant(n2.control_port, tenant, Duration::from_secs(30));
    wait_tenant(n3.control_port, tenant, Duration::from_secs(30));
    wait_all_shards_have_leader(&controls, shards, Duration::from_secs(60));
    wait_shard_leaders_spread(n1.control_port, shards, Duration::from_secs(20));

    let queue = "parkq";
    let auth_pull = auth.clone();
    let handle = std::thread::spawn(move || {
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(12))
            .build()
            .unwrap();
        let start = Instant::now();
        let jobs = q_pull(&client, rest1, &auth_pull, queue, "parked", 1, "8000ms");
        (jobs, start.elapsed())
    });

    std::thread::sleep(Duration::from_millis(700));
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    assert_eq!(
        q_enqueue(&client, rest3, &auth, queue, 777),
        201,
        "enqueue via node-3"
    );

    let (jobs, elapsed) = handle.join().expect("pull thread");
    assert!(!jobs.is_empty(), "parked puller got no job (wake lost)");
    assert_eq!(jobs[0].2, 777, "unexpected job payload");
    assert!(
        elapsed >= Duration::from_millis(700),
        "pull returned before the remote enqueue ({elapsed:?})"
    );
    assert!(
        elapsed < Duration::from_secs(7),
        "woke only at deadline ({elapsed:?}); cross-node wake did not fire"
    );

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!(
        "http://127.0.0.1:{}/v1/queue/{queue}/jobs/{}/ack",
        rest3, jobs[0].0
    );
    let resp = client
        .post(&url)
        .header("authorization", &auth)
        .json(&json!({ "worker_id": "parked" }))
        .send()
        .expect("cross-node ack without token");
    assert_eq!(
        resp.status().as_u16(),
        409,
        "cross-node ack without lease_token must fail"
    );
    let resp = client
        .post(&url)
        .header("authorization", &auth)
        .json(&json!({ "worker_id": "parked", "lease_token": jobs[0].1 }))
        .send()
        .expect("cross-node ack");
    assert_eq!(
        resp.status().as_u16(),
        200,
        "cross-node ack with lease_token"
    );
}

#[test]
fn p12_queue_exactly_once_across_shard_leader_kill() {
    let _guard = cluster_guard();
    let shards = 4;
    let seed_n1 = "node-1@127.0.0.1:13152:13151";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:13252:13251");
    let (n1, rest1) = Node::spawn_sharded("node-1", 13091, 13111, 13131, 13151, 13152, "", shards);
    n1.wait_healthy();
    let (n2, rest2) =
        Node::spawn_sharded("node-2", 13191, 13211, 13231, 13251, 13252, seed_n1, shards);
    n2.wait_healthy();
    let (n3, rest3) = Node::spawn_sharded(
        "node-3", 13291, 13311, 13331, 13351, 13352, &seed_all, shards,
    );
    n3.wait_healthy();

    let controls = [n1.control_port, n2.control_port, n3.control_port];
    let rests = [rest1, rest2, rest3];
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    let tenant = 13001;
    let tpath = tenant_path(tenant);
    let auth = provision_tenant(n1.control_port, tenant);
    wait_tenant(n2.control_port, tenant, Duration::from_secs(30));
    wait_tenant(n3.control_port, tenant, Duration::from_secs(30));
    wait_all_shards_replicated(&controls, shards, 3, Duration::from_secs(90));
    wait_shard_leaders_spread(n1.control_port, shards, Duration::from_secs(20));

    {
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        assert_eq!(q_enqueue(&client, rests[0], &auth, "fenceq", -1), 201);
        let jobs = loop_pull(&client, &rests, &auth, "fenceq", "fencew");
        let (job_id, token, _) = &jobs[0];
        let stale = q_ack(
            &client,
            rests[1],
            &auth,
            "fenceq",
            job_id,
            "fencew",
            token + 7,
        );
        assert_eq!(stale, 409, "stale-lease ack must be rejected");
        let good = q_ack(&client, rests[0], &auth, "fenceq", job_id, "fencew", *token);
        assert_eq!(good, 200, "valid ack after stale rejection");
    }

    let queues: Vec<String> = (0..6).map(|i| format!("q{i}")).collect();
    let total = 200usize;
    let acked: Arc<Mutex<HashMap<i64, u32>>> = Arc::new(Mutex::new(HashMap::new()));
    let acked_jobs: Arc<Mutex<HashMap<String, u32>>> = Arc::new(Mutex::new(HashMap::new()));
    let ack_fail: Arc<Mutex<HashMap<u16, u32>>> = Arc::new(Mutex::new(HashMap::new()));
    let next_seq = Arc::new(AtomicUsize::new(0));
    let produce_failed = Arc::new(AtomicUsize::new(0));
    let produced = Arc::new(AtomicUsize::new(0));
    let err_window: Arc<Mutex<(Option<Instant>, Option<Instant>)>> =
        Arc::new(Mutex::new((None, None)));
    let stop = Arc::new(AtomicBool::new(false));

    let mut producers = Vec::new();
    for _ in 0..32 {
        let auth = auth.clone();
        let queues = queues.clone();
        let next_seq = Arc::clone(&next_seq);
        let err_window = Arc::clone(&err_window);
        let produce_failed = Arc::clone(&produce_failed);
        let produced = Arc::clone(&produced);
        producers.push(std::thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(8))
                .build()
                .unwrap();
            loop {
                let seq = next_seq.fetch_add(1, Ordering::SeqCst);
                if seq >= total {
                    break;
                }
                let q = &queues[seq % queues.len()];
                let enq_start = Instant::now();
                let mut attempt = 0usize;
                loop {
                    let rest = rests[(seq + attempt) % rests.len()];
                    if q_enqueue(&client, rest, &auth, q, seq as i64) == 201 {
                        produced.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    if enq_start.elapsed() > Duration::from_secs(60) {
                        produce_failed.fetch_add(1, Ordering::SeqCst);
                        break;
                    }
                    let now = Instant::now();
                    let mut w = err_window.lock().unwrap();
                    w.0.get_or_insert(now);
                    w.1 = Some(now);
                    drop(w);
                    attempt += 1;
                    std::thread::sleep(Duration::from_millis(80));
                }
            }
        }));
    }

    let live_rests = Arc::new(Mutex::new(rests.to_vec()));
    let mut workers = Vec::new();
    for w in 0..32 {
        let auth = auth.clone();
        let queues = queues.clone();
        let acked = Arc::clone(&acked);
        let acked_jobs = Arc::clone(&acked_jobs);
        let ack_fail = Arc::clone(&ack_fail);
        let stop = Arc::clone(&stop);
        let live_rests = Arc::clone(&live_rests);
        workers.push(std::thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(8))
                .build()
                .unwrap();
            let worker = format!("w{w}");
            while !stop.load(Ordering::Relaxed) {
                let mut got = false;
                let ports = live_rests.lock().unwrap().clone();
                if ports.is_empty() {
                    break;
                }
                for (qi, q) in queues.iter().enumerate() {
                    let pull_rest = ports[(w + qi) % ports.len()];
                    let jobs = q_pull(&client, pull_rest, &auth, q, &worker, 5, "250ms");
                    for (job_id, token, seq) in jobs {
                        got = true;
                        let mut st = 0u16;
                        for hop in 0..ports.len() {
                            let ack_rest = ports[(w + qi + 1 + hop) % ports.len()];
                            st = q_ack(&client, ack_rest, &auth, q, &job_id, &worker, token);
                            if st == 200 || st == 409 {
                                break;
                            }
                        }
                        if st == 200 {
                            *acked.lock().unwrap().entry(seq).or_insert(0) += 1;
                            *acked_jobs
                                .lock()
                                .unwrap()
                                .entry(job_id.clone())
                                .or_insert(0) += 1;
                        } else {
                            *ack_fail.lock().unwrap().entry(st).or_insert(0) += 1;
                        }
                    }
                }
                if !got {
                    std::thread::sleep(Duration::from_millis(40));
                }
            }
        }));
    }

    std::thread::sleep(Duration::from_millis(900));
    let kill_port = busiest_shard_leader_port(&controls, shards);
    let kill_at = Instant::now();
    kill_by_control(&[&n1, &n2, &n3], kill_port);
    let survivors: Vec<u16> = controls
        .iter()
        .copied()
        .filter(|p| *p != kill_port)
        .collect();
    let survivor_rests: Vec<u16> = [
        (n1.control_port, rest1),
        (n2.control_port, rest2),
        (n3.control_port, rest3),
    ]
    .into_iter()
    .filter(|(c, _)| *c != kill_port)
    .map(|(_, r)| r)
    .collect();
    *live_rests.lock().unwrap() = survivor_rests;

    for h in producers {
        h.join().expect("producer");
    }
    assert_eq!(
        produce_failed.load(Ordering::SeqCst),
        0,
        "some enqueues never succeeded; a shard stayed leaderless"
    );

    let drain_start = Instant::now();
    let mut last_log = Instant::now();
    loop {
        let distinct = acked.lock().unwrap().len();
        let (completed, active) = q_totals(&survivors, &tpath, &queues);
        let want = produced.load(Ordering::SeqCst);
        if active == 0 && completed as usize >= want && want >= total {
            break;
        }
        if last_log.elapsed() > Duration::from_secs(5) {
            eprintln!(
                "  draining: client={distinct}/{total} server={completed} active={active} fails={:?} at {:?}",
                ack_fail.lock().unwrap(),
                drain_start.elapsed()
            );
            last_log = Instant::now();
        }
        if drain_start.elapsed() > Duration::from_secs(180) {
            panic!(
                "drain timeout: client_acked={distinct}/{total} server_completed={completed} server_active={active} fails={:?} shards={}",
                ack_fail.lock().unwrap(),
                server_doc(survivors[0])["queue_shards"]
            );
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    stop.store(true, Ordering::Relaxed);
    for h in workers {
        h.join().expect("worker");
    }

    let missing: Vec<usize> = (0..total)
        .filter(|seq| !acked.lock().unwrap().contains_key(&(*seq as i64)))
        .collect();
    assert!(
        missing.is_empty(),
        "seqs whose successful enqueue never completed: {missing:?}"
    );

    let doubles: Vec<(String, u32)> = acked_jobs
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, c)| **c > 1)
        .map(|(id, c)| (id.clone(), *c))
        .collect();
    assert!(doubles.is_empty(), "double-accepted acks: {doubles:?}");

    let verify_start = Instant::now();
    let (completed, active) = loop {
        let (c, a) = q_totals(&survivors, &tpath, &queues);
        if (c as usize >= total && a == 0) || verify_start.elapsed() > Duration::from_secs(30) {
            break (c, a);
        }
        std::thread::sleep(Duration::from_millis(250));
    };
    let want = produced.load(Ordering::SeqCst);
    assert!(
        want >= total,
        "produced {want} successful 201s, want at least {total} seqs"
    );
    assert!(
        completed as usize >= want,
        "server completed {completed} jobs, want at least {want} successful 201s"
    );
    assert_eq!(active, 0, "no active jobs left on server");

    let window = err_window.lock().unwrap();
    let window_ms = match (window.0, window.1) {
        (Some(a), Some(b)) => b.duration_since(a).as_millis(),
        _ => 0,
    };
    eprintln!(
        "P12 exactly-once: killed shard-leader control :{kill_port}; enqueue-error window {window_ms}ms; drained in {:?} after kill",
        kill_at.elapsed()
    );
}

#[test]
fn p12_shard_restart_recovers_enqueued_job() {
    let _guard = cluster_guard();
    let shards = 4;
    let seed_n1 = "node-1@127.0.0.1:14152:14151";
    let seed_all = format!("{seed_n1},node-2@127.0.0.1:14252:14251");
    let n1_data = tempfile::tempdir().expect("n1 data");
    let n2_data = tempfile::tempdir().expect("n2 data");
    let n3_data = tempfile::tempdir().expect("n3 data");
    let n1 = Node::spawn_reusing_data_sharded(
        "node-1",
        14091,
        14111,
        14131,
        14151,
        14152,
        "",
        n1_data.path(),
        shards,
    );
    n1.wait_healthy();
    let n2 = Node::spawn_reusing_data_sharded(
        "node-2",
        14191,
        14211,
        14231,
        14251,
        14252,
        seed_n1,
        n2_data.path(),
        shards,
    );
    n2.wait_healthy();
    let n3 = Node::spawn_reusing_data_sharded(
        "node-3",
        14291,
        14311,
        14331,
        14351,
        14352,
        &seed_all,
        n3_data.path(),
        shards,
    );
    n3.wait_healthy();
    let controls = [n1.control_port, n2.control_port, n3.control_port];
    wait_alive(n1.control_port, 3, Duration::from_secs(20));
    let tenant = 14001;
    let auth = provision_tenant(n1.control_port, tenant);
    wait_tenant(n2.control_port, tenant, Duration::from_secs(30));
    wait_tenant(n3.control_port, tenant, Duration::from_secs(30));
    wait_all_shards_have_leader(&controls, shards, Duration::from_secs(60));
    wait_all_shards_replicated(&controls, shards, 3, Duration::from_secs(90));

    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    assert_eq!(q_enqueue(&client, 14111, &auth, "restartq", 42), 201);

    let shard = queue_shard_for(tenant, "restartq", shards);
    let leader = shard_leader_ids(n1.control_port)
        .get(shard)
        .copied()
        .flatten()
        .expect("restartq shard leader");
    let (victim, data, name, control, rest, ws, tcp, udp) =
        if node_raft_id(n1.control_port) == Some(leader) {
            (
                &n1,
                n1_data.path(),
                "node-1",
                14091,
                14111,
                14131,
                14151,
                14152,
            )
        } else if node_raft_id(n2.control_port) == Some(leader) {
            (
                &n2,
                n2_data.path(),
                "node-2",
                14191,
                14211,
                14231,
                14251,
                14252,
            )
        } else {
            (
                &n3,
                n3_data.path(),
                "node-3",
                14291,
                14311,
                14331,
                14351,
                14352,
            )
        };
    let pid = victim._child.id();
    Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()
        .expect("kill");
    let restarted = Node::spawn_reusing_data_sharded(
        name, control, rest, ws, tcp, udp, &seed_all, data, shards,
    );
    restarted.wait_healthy();
    let survivor = if n1.control_port == control {
        n2.control_port
    } else {
        n1.control_port
    };
    wait_alive(survivor, 3, Duration::from_secs(30));
    wait_all_shards_have_leader(
        &[n1.control_port, n2.control_port, n3.control_port],
        shards,
        Duration::from_secs(60),
    );
    wait_all_shards_replicated(
        &[n1.control_port, n2.control_port, n3.control_port],
        shards,
        3,
        Duration::from_secs(90),
    );
    let jobs = loop_pull(&client, &[14111, 14211, 14311], &auth, "restartq", "rw");
    assert_eq!(jobs[0].2, 42);
    let mut acked = 0u16;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(20) {
        for rest in [14111, 14211, 14311] {
            acked = q_ack(
                &client, rest, &auth, "restartq", &jobs[0].0, "rw", jobs[0].1,
            );
            if acked == 200 || acked == 409 {
                break;
            }
        }
        if acked == 200 || acked == 409 {
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(acked, 200, "ack after shard restart");
}

fn queue_shard_for(tenant: i64, queue: &str, shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    let mut bytes = Vec::with_capacity(8 + queue.len());
    bytes.extend_from_slice(&tenant.to_le_bytes());
    bytes.extend_from_slice(queue.as_bytes());
    (xxhash_rust::xxh64::xxh64(&bytes, 0) % (shards as u64)) as usize
}

fn loop_pull(
    client: &reqwest::blocking::Client,
    rests: &[u16],
    auth: &str,
    queue: &str,
    worker: &str,
) -> Vec<(String, u64, i64)> {
    let start = Instant::now();
    loop {
        for rest in rests {
            let jobs = q_pull(client, *rest, auth, queue, worker, 1, "500ms");
            if !jobs.is_empty() {
                return jobs;
            }
        }
        if start.elapsed() > Duration::from_secs(20) {
            panic!("no job claimable from {queue}");
        }
    }
}
