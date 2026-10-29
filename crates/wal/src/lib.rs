mod storage;

pub use storage::WalStorage;

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

const HEADER_LEN: usize = 8;

pub struct Wal {
    file: File,
    dropped_tail: u64,
}

impl Wal {
    pub fn open(path: &Path) -> io::Result<(Wal, Vec<Vec<u8>>)> {
        let is_new = !path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        // без fsync каталога новый файл может пропасть после отключения питания
        if is_new {
            sync_parent_dir(path)?;
        }
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        let (records, valid_len) = read_valid_records(&data);
        let dropped_tail = (data.len() - valid_len) as u64;
        if dropped_tail > 0 {
            // обрезаем сам файл, иначе новые записи легли бы после мусора и не прочитались бы
            file.set_len(valid_len as u64)?;
            file.sync_all()?;
        }
        Ok((Wal { file, dropped_tail }, records))
    }

    pub fn dropped_tail(&self) -> u64 {
        self.dropped_tail
    }

    pub fn append(&mut self, payload: &[u8]) -> io::Result<()> {
        assert!(!payload.is_empty(), "empty wal record");
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "wal record is too large"))?;
        // [len u32 LE][crc32 u32 LE][payload], crc считается по payload
        let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
        buf.extend_from_slice(payload);
        self.file.write_all(&buf)
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }
}

fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

fn read_valid_records(data: &[u8]) -> (Vec<Vec<u8>>, usize) {
    let mut records = Vec::new();
    let mut pos = 0;
    loop {
        let rest = &data[pos..];
        if rest.len() < HEADER_LEN {
            break;
        }
        let len = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        let crc = u32::from_le_bytes([rest[4], rest[5], rest[6], rest[7]]);
        // пустых записей мы не пишем, а хвост из нулей выглядит как пустая запись с верным crc
        if len == 0 || rest.len() - HEADER_LEN < len {
            break;
        }
        let payload = &rest[HEADER_LEN..HEADER_LEN + len];
        if crc32fast::hash(payload) != crc {
            break;
        }
        records.push(payload.to_vec());
        pos += HEADER_LEN + len;
    }
    (records, pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_file_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let (_, records) = Wal::open(&dir.path().join("wal")).unwrap();
        assert!(records.is_empty());
    }

    #[test]
    fn records_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal");
        {
            let (mut wal, _) = Wal::open(&path).unwrap();
            wal.append(b"first").unwrap();
            wal.append(b"second record").unwrap();
            wal.sync().unwrap();
        }
        let (mut wal, records) = Wal::open(&path).unwrap();
        assert_eq!(records, vec![b"first".to_vec(), b"second record".to_vec()]);

        wal.append(b"third").unwrap();
        wal.sync().unwrap();
        let (_, records) = Wal::open(&path).unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[2], b"third");
    }

    #[test]
    fn record_layout_is_len_crc_payload() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal");
        let (mut wal, _) = Wal::open(&path).unwrap();
        wal.append(b"abc").unwrap();
        wal.sync().unwrap();

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.len(), 8 + 3);
        assert_eq!(&bytes[0..4], &3u32.to_le_bytes());
        assert_eq!(&bytes[4..8], &crc32fast::hash(b"abc").to_le_bytes());
        assert_eq!(&bytes[8..], b"abc");
    }
}
