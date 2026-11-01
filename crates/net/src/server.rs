use std::io::{self, BufReader};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

use crate::frame;
use crate::proto::{Reply, Request};

pub fn serve<H>(listener: TcpListener, handler: H)
where
    H: Fn(Request) -> Option<Reply> + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let handler = Arc::clone(&handler);
                thread::spawn(move || {
                    // обычно это просто закрытое соединение
                    let _ = handle_connection(stream, handler.as_ref());
                });
            }
            Err(err) => eprintln!("accept failed: {err}"),
        }
    }
}

fn handle_connection<H>(stream: TcpStream, handler: &H) -> io::Result<()>
where
    H: Fn(Request) -> Option<Reply>,
{
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;
    loop {
        let request: Request = frame::recv(&mut reader)?;
        if let Some(reply) = handler(request) {
            frame::send(&mut writer, &reply)?;
        }
    }
}
