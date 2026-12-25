//! Live cluster checks for P9 SWIM mesh (3 nodes, kill -9, standalone ports).

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_qpub-server");

struct Node {
    _child: Child,
    control_port: u16,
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
            .env("CONTROL_API_TOKEN", "")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn node");
        Self {
            _child: child,
            control_port: control,
            _data_dir: data_dir,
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
    let key: Value = client
        .post(format!("{base}/control/v1/tenants/{path}/keys"))
        .json(&serde_json::json!({
            "name": "cluster-test",
            "permission": { "*": ["*"] },
        }))
        .send()
        .expect("key")
        .json()
        .expect("key json");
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
    let seed_n1 = "node-1@127.0.0.1:9152:9151";
    let n1 = Node::spawn("node-1", 9091, 9111, 9131, 9151, 9152, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 9191, 9211, 9231, 9251, 9252, seed_n1);
    n2.wait_healthy();
    wait_alive(n1.control_port, 2, Duration::from_secs(15));

    let auth_n1 = provision_tenant(n1.control_port, 9001);
    let auth_n2 = provision_tenant(n2.control_port, 9001);
    std::thread::sleep(Duration::from_millis(600));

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
    let seed_n1 = "node-1@127.0.0.1:8552:8551";
    let n1 = Node::spawn("node-1", 8591, 8611, 8631, 8551, 8552, "");
    n1.wait_healthy();
    let n2 = Node::spawn("node-2", 8691, 8711, 8731, 8651, 8652, seed_n1);
    n2.wait_healthy();
    wait_alive(n1.control_port, 2, Duration::from_secs(15));

    let auth_n1 = provision_tenant(n1.control_port, 9003);
    let auth_n2 = provision_tenant(n2.control_port, 9003);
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
