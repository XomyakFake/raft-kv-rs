use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use wal::Wal;

const RECORDS: [&[u8]; 3] = [b"first", b"second record", b"third"];
const HEADER_LEN: u64 = 8;

fn wal_with_records(dir: &Path) -> PathBuf {
    let path = dir.join("wal");
    let (mut wal, _) = Wal::open(&path).unwrap();
    for record in RECORDS {
        wal.append(record).unwrap();
    }
    wal.sync().unwrap();
    path
}

fn len_of_first(count: usize) -> u64 {
    RECORDS[..count]
        .iter()
        .map(|r| HEADER_LEN + r.len() as u64)
        .sum()
}

fn cut_file(path: &Path, len: u64) {
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(len).unwrap();
}

fn append_bytes(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(bytes).unwrap();
}

fn file_len(path: &Path) -> u64 {
    fs::metadata(path).unwrap().len()
}

#[test]
fn tail_cut_in_the_middle_of_payload_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    // от третьей записи остались заголовок и два байта payload
    cut_file(&path, len_of_first(2) + HEADER_LEN + 2);

    let (mut wal, records) = Wal::open(&path).unwrap();
    assert_eq!(records, vec![RECORDS[0].to_vec(), RECORDS[1].to_vec()]);
    assert_eq!(wal.dropped_tail(), HEADER_LEN + 2);
    assert_eq!(file_len(&path), len_of_first(2));

    wal.append(b"new").unwrap();
    wal.sync().unwrap();
    let (wal, records) = Wal::open(&path).unwrap();
    assert_eq!(wal.dropped_tail(), 0);
    assert_eq!(
        records,
        vec![RECORDS[0].to_vec(), RECORDS[1].to_vec(), b"new".to_vec()]
    );
}

#[test]
fn tail_cut_in_the_middle_of_header_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    cut_file(&path, len_of_first(2) + 3);

    let (_, records) = Wal::open(&path).unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(file_len(&path), len_of_first(2));
}

#[test]
fn any_cut_point_keeps_exactly_the_complete_records() {
    let dir = tempfile::tempdir().unwrap();
    let original = wal_with_records(dir.path());
    let bytes = fs::read(&original).unwrap();

    for cut in 0..=bytes.len() {
        let path = dir.path().join(format!("wal-{cut}"));
        fs::write(&path, &bytes[..cut]).unwrap();
        let complete = (0..=RECORDS.len())
            .rev()
            .find(|&count| len_of_first(count) <= cut as u64)
            .unwrap();

        let (_, records) = Wal::open(&path).unwrap();
        assert_eq!(records.len(), complete, "cut at byte {cut}");
        for (record, expected) in records.iter().zip(RECORDS) {
            assert_eq!(record, expected, "cut at byte {cut}");
        }
        assert_eq!(file_len(&path), len_of_first(complete), "cut at byte {cut}");
    }
}

#[test]
fn record_with_wrong_crc_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let (_, records) = Wal::open(&path).unwrap();
    assert_eq!(records, vec![RECORDS[0].to_vec(), RECORDS[1].to_vec()]);
    assert_eq!(file_len(&path), len_of_first(2));
}

#[test]
fn garbage_after_last_record_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    append_bytes(
        &path,
        &[0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06],
    );

    let (_, records) = Wal::open(&path).unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(file_len(&path), len_of_first(3));
}

#[test]
fn zero_filled_tail_is_not_read_as_records() {
    // после падения в конце файла могут остаться нули, а crc32 пустой строки тоже 0
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    append_bytes(&path, &[0u8; 64]);

    let (_, records) = Wal::open(&path).unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(file_len(&path), len_of_first(3));
}

#[test]
fn everything_after_a_broken_record_is_dropped() {
    // после битой записи границы следующих уже не найти
    let dir = tempfile::tempdir().unwrap();
    let path = wal_with_records(dir.path());
    let mut bytes = fs::read(&path).unwrap();
    let inside_second = len_of_first(1) + HEADER_LEN + 1;
    bytes[inside_second as usize] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let (_, records) = Wal::open(&path).unwrap();
    assert_eq!(records, vec![RECORDS[0].to_vec()]);
    assert_eq!(file_len(&path), len_of_first(1));
}
