use std::io::{self, Read, Write};

use serde::de::DeserializeOwned;
use serde::Serialize;

// без лимита битый заголовок заставил бы выделить до 4 ГБ
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

pub fn write_frame(writer: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame is too large",
        ));
    }
    // фрейм это [len u32 BE][payload], у TCP нет границ сообщений
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    writer.write_all(&buf)?;
    writer.flush()
}

pub fn read_frame(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut header = [0u8; 4];
    reader.read_exact(&mut header)?;
    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame is too large",
        ));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload)?;
    Ok(payload)
}

pub fn send<T: Serialize>(writer: &mut impl Write, value: &T) -> io::Result<()> {
    let bytes = bincode::serialize(value).map_err(invalid_data)?;
    write_frame(writer, &bytes)
}

pub fn recv<T: DeserializeOwned>(reader: &mut impl Read) -> io::Result<T> {
    let bytes = read_frame(reader)?;
    bincode::deserialize(&bytes).map_err(invalid_data)
}

fn invalid_data(err: bincode::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn frame_layout_is_big_endian_len_then_payload() {
        let mut buf = Vec::new();
        write_frame(&mut buf, b"abc").unwrap();
        assert_eq!(buf, [0, 0, 0, 3, b'a', b'b', b'c']);
    }

    #[test]
    fn frames_are_read_back_one_by_one() {
        let mut buf = Vec::new();
        write_frame(&mut buf, b"first").unwrap();
        write_frame(&mut buf, b"").unwrap();
        write_frame(&mut buf, b"third").unwrap();

        let mut reader = Cursor::new(buf);
        assert_eq!(read_frame(&mut reader).unwrap(), b"first");
        assert_eq!(read_frame(&mut reader).unwrap(), b"");
        assert_eq!(read_frame(&mut reader).unwrap(), b"third");
        let err = read_frame(&mut reader).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    struct OneByteReader(Cursor<Vec<u8>>);

    impl Read for OneByteReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let limit = buf.len().min(1);
            self.0.read(&mut buf[..limit])
        }
    }

    #[test]
    fn frame_split_across_reads_is_assembled() {
        let mut buf = Vec::new();
        write_frame(&mut buf, b"hello world").unwrap();
        let mut reader = OneByteReader(Cursor::new(buf));
        assert_eq!(read_frame(&mut reader).unwrap(), b"hello world");
    }

    #[test]
    fn connection_closed_in_the_middle_of_a_frame() {
        let mut buf = Vec::new();
        write_frame(&mut buf, b"hello world").unwrap();
        buf.truncate(buf.len() - 4);
        let err = read_frame(&mut Cursor::new(buf)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        let err = read_frame(&mut Cursor::new(vec![0, 0])).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn oversized_frame_is_rejected_before_allocation() {
        let header = (MAX_FRAME_LEN as u32 + 1).to_be_bytes();
        let err = read_frame(&mut Cursor::new(header.to_vec())).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let err = read_frame(&mut Cursor::new(vec![0xff; 8])).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn typed_send_and_recv() {
        let value = (42u64, "text".to_string(), vec![1u8, 2, 3]);
        let mut buf = Vec::new();
        send(&mut buf, &value).unwrap();
        let back: (u64, String, Vec<u8>) = recv(&mut Cursor::new(buf)).unwrap();
        assert_eq!(back, value);
    }

    #[test]
    fn recv_of_wrong_type_is_an_error_not_a_panic() {
        let mut buf = Vec::new();
        write_frame(&mut buf, &[1, 2, 3]).unwrap();
        let result: io::Result<String> = recv(&mut Cursor::new(buf));
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}
