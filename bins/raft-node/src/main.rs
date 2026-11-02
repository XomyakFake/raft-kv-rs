mod node;

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use raft::{Config, NodeId, RaftNode};
use wal::WalStorage;

use node::Node;

#[derive(Parser)]
#[command(about = "Raft key-value node")]
struct Args {
    #[arg(long, help = "Идентификатор этого узла")]
    id: NodeId,

    #[arg(
        long,
        value_delimiter = ',',
        required = true,
        help = "Все узлы кластера, включая этот: 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
    )]
    peers: Vec<String>,

    #[arg(long, help = "Каталог для WAL (по умолчанию data/node<id>)")]
    data_dir: Option<PathBuf>,

    #[arg(
        long,
        default_value_t = 10,
        help = "Длительность одного тика в миллисекундах"
    )]
    tick_ms: u64,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("raft-node: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<(), Box<dyn Error>> {
    let cluster = parse_peers(&args.peers)?;
    let listen_addr = cluster
        .get(&args.id)
        .ok_or("--peers must contain the address of this node")?
        .clone();
    if args.tick_ms == 0 {
        return Err("--tick-ms must be positive".into());
    }

    let data_dir = args
        .data_dir
        .unwrap_or_else(|| PathBuf::from(format!("data/node{}", args.id)));
    fs::create_dir_all(&data_dir)?;
    let (storage, state) = WalStorage::open(&data_dir.join("raft.wal"))?;
    eprintln!(
        "[node {}] wal: term {}, voted for {:?}, {} log entries, {} bytes of broken tail dropped",
        args.id,
        state.hard_state.term,
        state.hard_state.voted_for,
        state.log.len(),
        storage.dropped_tail(),
    );

    let peer_ids: Vec<NodeId> = cluster
        .keys()
        .copied()
        .filter(|&id| id != args.id)
        .collect();
    // seed свой у каждого узла и каждого запуска
    let seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64 ^ args.id;
    let raft = RaftNode::new(args.id, peer_ids, Config::default(), seed, state);

    let listener = TcpListener::bind(&listen_addr)?;
    eprintln!("[node {}] listening on {listen_addr}", args.id);

    // сетевые потоки только кладут события в канал, всё состояние узла в одном потоке
    let (events_tx, events_rx) = mpsc::channel();
    thread::spawn(move || {
        net::server::serve(listener, move |request| {
            node::handle_request(request, &events_tx)
        })
    });

    let node = Node::new(raft, storage, cluster);
    node.run(events_rx, Duration::from_millis(args.tick_ms))?;
    Ok(())
}

fn parse_peers(peers: &[String]) -> Result<BTreeMap<NodeId, String>, String> {
    let mut cluster = BTreeMap::new();
    for peer in peers {
        let (id, addr) = peer
            .split_once('=')
            .ok_or_else(|| format!("bad peer '{peer}', expected id=host:port"))?;
        let id: NodeId = id
            .trim()
            .parse()
            .map_err(|_| format!("bad node id in '{peer}'"))?;
        if cluster.insert(id, addr.trim().to_string()).is_some() {
            return Err(format!("node id {id} is listed twice"));
        }
    }
    Ok(cluster)
}

#[cfg(test)]
mod tests {
    use super::parse_peers;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_peer_list() {
        let cluster = parse_peers(&strings(&["1=127.0.0.1:7001", "2=localhost:7002"])).unwrap();
        assert_eq!(cluster.len(), 2);
        assert_eq!(cluster[&1], "127.0.0.1:7001");
        assert_eq!(cluster[&2], "localhost:7002");
    }

    #[test]
    fn rejects_bad_peer_list() {
        assert!(parse_peers(&strings(&["127.0.0.1:7001"])).is_err());
        assert!(parse_peers(&strings(&["x=127.0.0.1:7001"])).is_err());
        assert!(parse_peers(&strings(&["1=a:1", "1=b:2"])).is_err());
    }
}
