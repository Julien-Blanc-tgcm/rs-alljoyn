use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

const MAX_AUTH_LINE_LEN: usize = 4096;

pub async fn read_auth_line<R>(reader: &mut R) -> io::Result<String>
where
    R: AsyncRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let byte = reader.read_u8().await?;
        line.push(byte);
        if line.len() > MAX_AUTH_LINE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "authentication line is too long",
            ));
        }
        if byte == b'\n' {
            break;
        }
    }
    if line.len() < 2 || line[line.len() - 2..] != *b"\r\n" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "authentication line must end in CRLF",
        ));
    }
    line.truncate(line.len() - 2);
    String::from_utf8(line).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "authentication line is not ASCII",
        )
    })
}

pub fn is_guid(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
