use std::fs::OpenOptions;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command as Process, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use kv::{Command, Response};
use net::{Client, NodeStatus};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(10);

struct Cluster {
    dir: TempDir,
    addrs: Vec<String>,
    nodes: Vec<Option<Child>>,
}

impl Cluster {
    fn start(size: usize) -> Cluster {
        // берём у ОС свободные порты и сразу их отпускаем
        let listeners: Vec<TcpListener> = (0..size)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap().to_string())
            .collect();
        drop(listeners);

        let mut cluster = Cluster {
            dir: tempfile::tempdir().unwrap(),
            addrs,
            nodes: (0..size).map(|_| None).collect(),
        };
        for index in 0..size {
            cluster.spawn(index);
        }
        cluster
    }

    fn data_dir(&self, index: usize) -> PathBuf {
        self.dir.path().join(format!("node{}", index + 1))
    }

    fn spawn(&mut self, index: usize) {
        let peers: Vec<String> = self
            .addrs
            .iter()
            .enumerate()
            .map(|(i, addr)| format!("{}={addr}", i + 1))
            .collect();
        let child = Process::new(env!("CARGO_BIN_EXE_raft-node"))
            .arg("--id")
            .arg((index + 1).to_string())
            .arg("--peers")
            .arg(peers.join(","))
            .arg("--data-dir")
            .arg(self.data_dir(index))
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.nodes[index] = Some(child);
    }

    fn kill(&mut self, index: usize) {
        if let Some(mut child) = self.nodes[index].take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }

    fn client(&self) -> Client {
        let mut client = Client::new(self.addrs.clone());
        client.max_attempts = 60;
        client.retry_delay = Duration::from_millis(100);
        client
    }

    fn status(&self, index: usize) -> Option<NodeStatus> {
        self.nodes[index].as_ref()?;
        self.client().status(&self.addrs[index]).ok()
    }

    fn wait_for_leader(&self) -> usize {
        let deadline = Instant::now() + WAIT;
        while Instant::now() < deadline {
            let leader = (0..self.nodes.len())
                .find(|&index| self.status(index).is_some_and(|s| s.role == "Leader"));
            if let Some(leader) = leader {
                return leader;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("no leader elected");
    }

    fn wait_until_caught_up(&self, index: usize) {
        let deadline = Instant::now() + WAIT;
        while Instant::now() < deadline {
            let leader = self.wait_for_leader();
            let target = self.status(leader).map(|s| s.commit_index);
            let applied = self.status(index).map(|s| s.last_applied);
            if target.is_some() && applied == target {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        panic!("node {} did not catch up", index + 1);
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for index in 0..self.nodes.len() {
            self.kill(index);
        }
    }
}

fn put(client: &Client, key: &str, value: &str) {
    let command = Command::Put {
        key: key.to_string(),
        value: value.to_string(),
    };
    assert_eq!(client.execute(&command).unwrap(), Response::Ok);
}

fn get(client: &Client, key: &str) -> Option<String> {
    let command = Command::Get {
        key: key.to_string(),
    };
    match client.execute(&command).unwrap() {
        Response::Value(value) => value,
        other => panic!("unexpected response {other:?}"),
    }
}

#[test]
fn cluster_survives_leader_crash_and_restarts() {
    let mut cluster = Cluster::start(3);
    let client = cluster.client();

    put(&client, "a", "1");
    put(&client, "b", "2");
    assert_eq!(get(&client, "a").as_deref(), Some("1"));

    let old_leader = cluster.wait_for_leader();
    cluster.kill(old_leader);
    put(&client, "c", "3");
    assert_eq!(get(&client, "a").as_deref(), Some("1"));
    let new_leader = cluster.wait_for_leader();
    assert_ne!(new_leader, old_leader);

    // портим хвост WAL, будто узел упал посреди записи
    let wal_path = cluster.data_dir(old_leader).join("raft.wal");
    let wal = OpenOptions::new().write(true).open(&wal_path).unwrap();
    let len = wal.metadata().unwrap().len();
    wal.set_len(len - 5).unwrap();
    drop(wal);

    cluster.spawn(old_leader);
    cluster.wait_until_caught_up(old_leader);

    // теперь большинство возможно только с вернувшимся узлом
    cluster.kill(new_leader);
    assert_eq!(get(&client, "c").as_deref(), Some("3"));
    let delete = Command::Delete {
        key: "a".to_string(),
    };
    assert_eq!(client.execute(&delete).unwrap(), Response::Deleted(true));
    assert_eq!(get(&client, "a"), None);

    for index in 0..3 {
        cluster.kill(index);
    }
    for index in 0..3 {
        cluster.spawn(index);
    }
    assert_eq!(get(&client, "a"), None);
    assert_eq!(get(&client, "b").as_deref(), Some("2"));
    assert_eq!(get(&client, "c").as_deref(), Some("3"));
}
