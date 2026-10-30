use std::collections::HashMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Put { key: String, value: String },
    // get идёт через лог, иначе отрезанный от сети бывший лидер вернул бы старое значение
    Get { key: String },
    Delete { key: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    Ok,
    Value(Option<String>),
    Deleted(bool),
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        bincode::serialize(self).expect("command is always serializable")
    }

    pub fn decode(bytes: &[u8]) -> Result<Command, bincode::Error> {
        bincode::deserialize(bytes)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KvStore {
    map: HashMap<String, String>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, command: Command) -> Response {
        match command {
            Command::Put { key, value } => {
                self.map.insert(key, value);
                Response::Ok
            }
            Command::Get { key } => Response::Value(self.map.get(&key).cloned()),
            Command::Delete { key } => Response::Deleted(self.map.remove(&key).is_some()),
        }
    }

    // чтение мимо лога, только для тестов и симулятора
    pub fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(String::as_str)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(key: &str, value: &str) -> Command {
        Command::Put {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn get(key: &str) -> Command {
        Command::Get {
            key: key.to_string(),
        }
    }

    fn delete(key: &str) -> Command {
        Command::Delete {
            key: key.to_string(),
        }
    }

    #[test]
    fn get_missing_key() {
        let mut store = KvStore::new();
        assert_eq!(store.apply(get("a")), Response::Value(None));
    }

    #[test]
    fn put_then_get() {
        let mut store = KvStore::new();
        assert_eq!(store.apply(put("a", "1")), Response::Ok);
        assert_eq!(
            store.apply(get("a")),
            Response::Value(Some("1".to_string()))
        );
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn put_overwrites() {
        let mut store = KvStore::new();
        store.apply(put("a", "1"));
        store.apply(put("a", "2"));
        assert_eq!(store.get("a"), Some("2"));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn delete_removes_key() {
        let mut store = KvStore::new();
        store.apply(put("a", "1"));
        assert_eq!(store.apply(delete("a")), Response::Deleted(true));
        assert_eq!(store.apply(get("a")), Response::Value(None));
        assert_eq!(store.apply(delete("a")), Response::Deleted(false));
        assert!(store.is_empty());
    }

    #[test]
    fn get_does_not_change_state() {
        let mut store = KvStore::new();
        store.apply(put("a", "1"));
        let before = store.clone();
        store.apply(get("a"));
        store.apply(get("missing"));
        assert_eq!(store, before);
    }

    #[test]
    fn same_commands_give_same_state() {
        let commands = vec![
            put("a", "1"),
            put("b", "2"),
            delete("a"),
            get("b"),
            put("c", "3"),
            put("b", "4"),
        ];
        let mut first = KvStore::new();
        let mut second = KvStore::new();
        for command in &commands {
            let a = first.apply(command.clone());
            let b = second.apply(command.clone());
            assert_eq!(a, b);
        }
        assert_eq!(first, second);
    }

    #[test]
    fn command_roundtrip() {
        for command in [put("key", "value"), get("key"), delete("key"), put("", "")] {
            let bytes = command.encode();
            assert_eq!(Command::decode(&bytes).unwrap(), command);
        }
    }

    #[test]
    fn decode_garbage_is_an_error() {
        assert!(Command::decode(&[0xff, 0xff, 0xff, 0xff, 0xff]).is_err());
        assert!(Command::decode(&[]).is_err());
    }
}
