//! Live cluster checks for P9 SWIM mesh (3 nodes, kill -9, standalone ports).

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_qpub-server");

struct Node {
    _child: Child,
    control_port: u16,
    data_dir: tempfile::TempDir,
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
            data_dir,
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

    fn server_json(&self) -> Value {
        let url = format!("http://127.0.0.1:{}/control/v1/server", self.control_port);
        let resp = reqwest::blocking::get(&url).expect("get server");
        assert!(resp.status().is_success());
        resp.json().expect("json")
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
fn three_node_membership_kill_and_rejoin() {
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
