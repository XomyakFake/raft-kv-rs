use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use kv::{Command, Response};
use net::Client;

#[derive(Parser)]
#[command(about = "Client for the raft key-value cluster")]
struct Args {
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003",
        help = "Адреса узлов кластера через запятую"
    )]
    cluster: Vec<String>,

    #[arg(
        long,
        default_value_t = 4000,
        help = "Таймаут одного запроса в миллисекундах"
    )]
    timeout_ms: u64,

    #[arg(
        long,
        default_value_t = 20,
        help = "Сколько раз пробовать, прежде чем сдаться"
    )]
    attempts: u32,

    #[arg(long, short, help = "Показывать редиректы и повторы")]
    verbose: bool,

    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    #[command(about = "Записать значение по ключу")]
    Put { key: String, value: String },
    #[command(about = "Прочитать значение")]
    Get { key: String },
    #[command(about = "Удалить ключ")]
    Delete { key: String },
    #[command(about = "Показать состояние каждого узла")]
    Status,
}

fn main() -> ExitCode {
    let args = Args::parse();
    let mut client = Client::new(args.cluster.clone());
    client.timeout = Duration::from_millis(args.timeout_ms);
    client.max_attempts = args.attempts;
    client.verbose = args.verbose;

    let command = match args.action {
        Action::Put { key, value } => Command::Put { key, value },
        Action::Get { key } => Command::Get { key },
        Action::Delete { key } => Command::Delete { key },
        Action::Status => {
            print_status(&client, &args.cluster);
            return ExitCode::SUCCESS;
        }
    };
    match client.execute(&command) {
        Ok(Response::Ok) => println!("OK"),
        Ok(Response::Value(Some(value))) => println!("{value}"),
        Ok(Response::Value(None)) => println!("(not found)"),
        Ok(Response::Deleted(true)) => println!("deleted"),
        Ok(Response::Deleted(false)) => println!("(not found)"),
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

fn print_status(client: &Client, cluster: &[String]) {
    for addr in cluster {
        match client.status(addr) {
            Ok(s) => {
                let leader = s.leader_id.map_or("?".to_string(), |id| id.to_string());
                println!(
                    "{addr}  node {}  {:<9}  term {}  leader {}  log {}  commit {}  applied {}",
                    s.id, s.role, s.term, leader, s.last_log_index, s.commit_index, s.last_applied
                );
            }
            Err(err) => println!("{addr}  unreachable ({err})"),
        }
    }
}
