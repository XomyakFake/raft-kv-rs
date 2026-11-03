use std::fmt;
use std::io;
use std::thread;
use std::time::Duration;

use kv::Command;

use crate::frame;
use crate::proto::{NodeStatus, Reply, Request};

pub struct Client {
    servers: Vec<String>,
    pub timeout: Duration,
    pub max_attempts: u32,
    pub retry_delay: Duration,
    pub verbose: bool,
}

#[derive(Debug)]
pub enum ClientError {
    NoServers,
    Unavailable { attempts: u32, last_error: String },
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientError::NoServers => write!(f, "no servers given"),
            ClientError::Unavailable {
                attempts,
                last_error,
            } => write!(
                f,
                "no answer after {attempts} attempts, last error: {last_error}"
            ),
        }
    }
}

impl std::error::Error for ClientError {}

impl Client {
    pub fn new(servers: Vec<String>) -> Client {
        Client {
            servers,
            timeout: Duration::from_secs(4),
            max_attempts: 20,
            retry_delay: Duration::from_millis(150),
            verbose: false,
        }
    }

    pub fn execute(&self, command: &Command) -> Result<kv::Response, ClientError> {
        if self.servers.is_empty() {
            return Err(ClientError::NoServers);
        }
        let request = Request::Command(command.clone());
        let mut addr = self.servers[0].clone();
        let mut next_server = 1;
        let mut followed_hint = false;
        let mut last_error = String::new();

        // at least once, при потере ответа команда может попасть в лог дважды
        for attempt in 1..=self.max_attempts {
            match self.call(&addr, &request) {
                Ok(Reply::Done(response)) => return Ok(response),
                Ok(Reply::NotLeader {
                    leader_addr: Some(leader),
                }) => {
                    self.log(
                        attempt,
                        &format!("{addr} is not the leader, going to {leader}"),
                    );
                    last_error = format!("{addr}: not the leader");
                    if followed_hint {
                        // вторая подсказка подряд значит, что идут выборы, ждём
                        thread::sleep(self.retry_delay);
                    }
                    followed_hint = true;
                    addr = leader;
                    continue;
                }
                Ok(Reply::NotLeader { leader_addr: None }) => {
                    last_error = format!("{addr}: not the leader, leader is unknown");
                }
                Ok(Reply::Failed(reason)) => last_error = format!("{addr}: {reason}"),
                Ok(Reply::Status(_)) => last_error = format!("{addr}: unexpected reply"),
                Err(err) => last_error = format!("{addr}: {err}"),
            }
            self.log(attempt, &last_error);
            followed_hint = false;
            addr = self.servers[next_server % self.servers.len()].clone();
            next_server += 1;
            thread::sleep(self.retry_delay);
        }
        Err(ClientError::Unavailable {
            attempts: self.max_attempts,
            last_error,
        })
    }

    pub fn status(&self, addr: &str) -> io::Result<NodeStatus> {
        match self.call(addr, &Request::Status)? {
            Reply::Status(status) => Ok(status),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unexpected reply: {other:?}"),
            )),
        }
    }

    fn call(&self, addr: &str, request: &Request) -> io::Result<Reply> {
        let mut stream = crate::connect(addr, self.timeout)?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        frame::send(&mut stream, request)?;
        frame::recv(&mut stream)
    }

    fn log(&self, attempt: u32, message: &str) {
        if self.verbose {
            eprintln!("attempt {attempt}: {message}");
        }
    }
}
