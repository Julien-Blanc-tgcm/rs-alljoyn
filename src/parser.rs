use std::fmt;

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::message::{Endian, HeaderField, Message, MessageType};

pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 128 * 1024 * 1024;
const FIXED_HEADER_SIZE: usize = 16;

#[derive(Debug)]
pub enum DecodeError {
    InvalidByteOrder(u8),
    InvalidMessageType(u8),
    InvalidProtocolVersion(u8),
    ZeroSerial,
    MessageTooLarge { size: usize, limit: usize },
    InvalidHeader(&'static str),
    InvalidBody(&'static str),
    InvalidSignature(&'static str),
    InvalidUtf8,
    UnsupportedFieldType { field: u8, signature: String },
    DuplicateField(u8),
    Io(std::io::Error),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidByteOrder(value) => write!(f, "invalid byte-order marker {value:#x}"),
            Self::InvalidMessageType(value) => write!(f, "invalid message type {value}"),
            Self::InvalidProtocolVersion(value) => {
                write!(f, "unsupported protocol version {value}")
            }
            Self::ZeroSerial => f.write_str("message serial must not be zero"),
            Self::MessageTooLarge { size, limit } => {
                write!(f, "message size {size} exceeds limit {limit}")
            }
            Self::InvalidHeader(reason) => write!(f, "invalid message header: {reason}"),
            Self::InvalidBody(reason) => write!(f, "invalid message body: {reason}"),
            Self::InvalidSignature(reason) => write!(f, "invalid signature: {reason}"),
            Self::InvalidUtf8 => f.write_str("header contains invalid UTF-8"),
            Self::UnsupportedFieldType { field, signature } => {
                write!(f, "unsupported type {signature:?} for header field {field}")
            }
            Self::DuplicateField(field) => write!(f, "duplicate header field {field}"),
            Self::Io(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for DecodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for DecodeError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// Buffers arbitrary chunks and extracts complete wire messages.
#[derive(Debug)]
pub struct MessageDecoder {
    buffer: Vec<u8>,
    max_message_size: usize,
}

impl Default for MessageDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_MESSAGE_SIZE)
    }
}

impl MessageDecoder {
    pub fn new(max_message_size: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_message_size,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    pub fn next_message(&mut self) -> Result<Option<Message>, DecodeError> {
        let Some((message, consumed)) = parse_message(&self.buffer, self.max_message_size)? else {
            return Ok(None);
        };
        self.buffer.drain(..consumed);
        Ok(Some(message))
    }

    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }
}

/// Reads one complete message from an asynchronous byte stream.
pub async fn read_message<R>(reader: &mut R) -> Result<Message, DecodeError>
where
    R: AsyncRead + Unpin,
{
    read_message_with_limit(reader, DEFAULT_MAX_MESSAGE_SIZE).await
}

async fn read_message_with_limit<R>(
    reader: &mut R,
    max_message_size: usize,
) -> Result<Message, DecodeError>
where
    R: AsyncRead + Unpin,
{
    let mut fixed_header = [0; FIXED_HEADER_SIZE];
    reader.read_exact(&mut fixed_header).await?;
    let (_, total_size) = message_size(&fixed_header, max_message_size)?;
    let mut bytes = Vec::with_capacity(total_size);
    bytes.extend_from_slice(&fixed_header);
    bytes.resize(total_size, 0);
    reader.read_exact(&mut bytes[FIXED_HEADER_SIZE..]).await?;
    parse_message(&bytes, max_message_size)?
        .map(|(message, _)| message)
        .ok_or(DecodeError::InvalidHeader("truncated message"))
}

fn parse_message(
    bytes: &[u8],
    max_message_size: usize,
) -> Result<Option<(Message, usize)>, DecodeError> {
    if bytes.len() < FIXED_HEADER_SIZE {
        return Ok(None);
    }
    let (endian, total_size) = message_size(&bytes[..FIXED_HEADER_SIZE], max_message_size)?;
    if bytes.len() < total_size {
        return Ok(None);
    }

    let message_type =
        MessageType::try_from(bytes[1]).map_err(|_| DecodeError::InvalidMessageType(bytes[1]))?;
    let flags = bytes[2];
    let version = bytes[3];
    if version != 1 {
        return Err(DecodeError::InvalidProtocolVersion(version));
    }
    let serial = read_u32(&bytes[8..12], endian);
    if serial == 0 {
        return Err(DecodeError::ZeroSerial);
    }
    let fields_len = read_u32(&bytes[12..16], endian) as usize;
    let fields_end = FIXED_HEADER_SIZE + fields_len;
    let body_start = align_to(fields_end, 8);
    if bytes[fields_end..body_start].iter().any(|byte| *byte != 0) {
        return Err(DecodeError::InvalidHeader(
            "header-to-body padding must be zero",
        ));
    }
    let fields = parse_fields(&bytes[FIXED_HEADER_SIZE..fields_end], endian)?;
    let body = bytes[body_start..total_size].to_vec();

    Ok(Some((
        Message {
            endian,
            message_type,
            flags,
            version,
            serial,
            fields,
            body,
        },
        total_size,
    )))
}

fn message_size(
    fixed_header: &[u8],
    max_message_size: usize,
) -> Result<(Endian, usize), DecodeError> {
    let endian = match fixed_header[0] {
        b'l' => Endian::Little,
        b'B' => Endian::Big,
        value => return Err(DecodeError::InvalidByteOrder(value)),
    };
    let body_len = read_u32(&fixed_header[4..8], endian) as usize;
    let fields_len = read_u32(&fixed_header[12..16], endian) as usize;
    let body_start = align_to(
        FIXED_HEADER_SIZE
            .checked_add(fields_len)
            .ok_or(DecodeError::InvalidHeader("length overflow"))?,
        8,
    );
    let total_size = body_start
        .checked_add(body_len)
        .ok_or(DecodeError::InvalidHeader("length overflow"))?;
    if total_size > max_message_size {
        return Err(DecodeError::MessageTooLarge {
            size: total_size,
            limit: max_message_size,
        });
    }
    Ok((endian, total_size))
}

fn parse_fields(bytes: &[u8], endian: Endian) -> Result<Vec<HeaderField>, DecodeError> {
    let mut fields = Vec::new();
    let mut seen = [false; 20];
    let mut offset = 0;
    while offset < bytes.len() {
        align_header(bytes, &mut offset, 8)?;
        if offset >= bytes.len() {
            return Err(DecodeError::InvalidHeader("truncated field alignment"));
        }
        let code = *bytes
            .get(offset)
            .ok_or(DecodeError::InvalidHeader("truncated field code"))?;
        offset += 1;
        let signature = read_signature(bytes, &mut offset)?;
        let variant_types = crate::body::parse_signature(&signature)?;
        if variant_types.len() != 1 {
            return Err(DecodeError::InvalidHeader(
                "field variant must contain exactly one complete type",
            ));
        }
        let field = match (code, signature.as_str()) {
            (1, "o") => HeaderField::Path(read_string(bytes, &mut offset, endian)?),
            (2, "s") => HeaderField::Interface(read_string(bytes, &mut offset, endian)?),
            (3, "s") => HeaderField::Member(read_string(bytes, &mut offset, endian)?),
            (4, "s") => HeaderField::ErrorName(read_string(bytes, &mut offset, endian)?),
            (5, "u") => HeaderField::ReplySerial(read_u32_aligned(bytes, &mut offset, endian)?),
            (6, "s") => HeaderField::Destination(read_string(bytes, &mut offset, endian)?),
            (7, "s") => HeaderField::Sender(read_string(bytes, &mut offset, endian)?),
            (8, "g") => HeaderField::Signature(read_signature(bytes, &mut offset)?),
            (9, "u") => HeaderField::UnixFds(read_u32_aligned(bytes, &mut offset, endian)?),
            (13, "u") => HeaderField::SessionId(read_u32_aligned(bytes, &mut offset, endian)?),
            (0, _) => return Err(DecodeError::InvalidHeader("field code zero is invalid")),
            (10..=u8::MAX, _) => {
                crate::body::skip_value(bytes, &mut offset, endian, &signature)?;
                continue;
            }
            _ => {
                return Err(DecodeError::UnsupportedFieldType {
                    field: code,
                    signature,
                })
            }
        };
        if let Some(already_seen) = seen.get_mut(code as usize) {
            if *already_seen {
                return Err(DecodeError::DuplicateField(code));
            }
            *already_seen = true;
        }
        fields.push(field);
    }
    Ok(fields)
}

fn read_signature(bytes: &[u8], offset: &mut usize) -> Result<String, DecodeError> {
    let len = *bytes
        .get(*offset)
        .ok_or(DecodeError::InvalidHeader("truncated signature length"))? as usize;
    *offset += 1;
    let end = offset
        .checked_add(len)
        .ok_or(DecodeError::InvalidHeader("signature length overflow"))?;
    let content = bytes
        .get(*offset..end)
        .ok_or(DecodeError::InvalidHeader("truncated signature"))?;
    if bytes.get(end) != Some(&0) {
        return Err(DecodeError::InvalidHeader(
            "signature is not NUL-terminated",
        ));
    }
    *offset = end + 1;
    let signature = String::from_utf8(content.to_vec()).map_err(|_| DecodeError::InvalidUtf8)?;
    crate::body::parse_signature(&signature)?;
    Ok(signature)
}

fn read_string(bytes: &[u8], offset: &mut usize, endian: Endian) -> Result<String, DecodeError> {
    align_header(bytes, offset, 4)?;
    let len_end = offset
        .checked_add(4)
        .ok_or(DecodeError::InvalidHeader("string length overflow"))?;
    let len_bytes = bytes
        .get(*offset..len_end)
        .ok_or(DecodeError::InvalidHeader("truncated string length"))?;
    let len = read_u32(len_bytes, endian) as usize;
    let start = len_end;
    let end = start
        .checked_add(len)
        .ok_or(DecodeError::InvalidHeader("string length overflow"))?;
    if bytes.get(end) != Some(&0) {
        return Err(DecodeError::InvalidHeader("string is not NUL-terminated"));
    }
    *offset = end + 1;
    String::from_utf8(
        bytes
            .get(start..end)
            .ok_or(DecodeError::InvalidHeader("truncated string"))?
            .to_vec(),
    )
    .map_err(|_| DecodeError::InvalidUtf8)
}

fn read_u32_aligned(bytes: &[u8], offset: &mut usize, endian: Endian) -> Result<u32, DecodeError> {
    align_header(bytes, offset, 4)?;
    let end = offset
        .checked_add(4)
        .ok_or(DecodeError::InvalidHeader("integer offset overflow"))?;
    let value = read_u32(
        bytes
            .get(*offset..end)
            .ok_or(DecodeError::InvalidHeader("truncated integer"))?,
        endian,
    );
    *offset = end;
    Ok(value)
}

fn align_header(bytes: &[u8], offset: &mut usize, alignment: usize) -> Result<(), DecodeError> {
    let aligned = align_to(*offset, alignment);
    let padding = bytes
        .get(*offset..aligned)
        .ok_or(DecodeError::InvalidHeader("truncated alignment padding"))?;
    if padding.iter().any(|byte| *byte != 0) {
        return Err(DecodeError::InvalidHeader("alignment padding must be zero"));
    }
    *offset = aligned;
    Ok(())
}

fn read_u32(bytes: &[u8], endian: Endian) -> u32 {
    let bytes = [bytes[0], bytes[1], bytes[2], bytes[3]];
    match endian {
        Endian::Little => u32::from_le_bytes(bytes),
        Endian::Big => u32::from_be_bytes(bytes),
    }
}

fn align_to(offset: usize, alignment: usize) -> usize {
    (offset + alignment - 1) & !(alignment - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire_message(endian: Endian, fields: &[u8], body: &[u8]) -> Vec<u8> {
        let body_start = align_to(FIXED_HEADER_SIZE + fields.len(), 8);
        let mut bytes = vec![0; body_start + body.len()];
        bytes[0] = match endian {
            Endian::Little => b'l',
            Endian::Big => b'B',
        };
        bytes[1] = MessageType::Signal as u8;
        bytes[3] = 1;
        bytes[4..8].copy_from_slice(&(body.len() as u32).to_le_bytes());
        bytes[8..12].copy_from_slice(&7_u32.to_le_bytes());
        bytes[12..16].copy_from_slice(&(fields.len() as u32).to_le_bytes());
        bytes[FIXED_HEADER_SIZE..FIXED_HEADER_SIZE + fields.len()].copy_from_slice(fields);
        bytes[body_start..].copy_from_slice(body);
        if endian == Endian::Big {
            bytes[4..8].copy_from_slice(&(body.len() as u32).to_be_bytes());
            bytes[8..12].copy_from_slice(&7_u32.to_be_bytes());
            bytes[12..16].copy_from_slice(&(fields.len() as u32).to_be_bytes());
        }
        bytes
    }

    #[test]
    fn decoder_waits_for_a_complete_message_and_handles_big_endian() {
        let bytes = wire_message(Endian::Big, &[], &[0xaa, 0xbb]);
        let mut decoder = MessageDecoder::default();
        decoder.push(&bytes[..9]);
        assert!(decoder.next_message().unwrap().is_none());
        decoder.push(&bytes[9..]);
        let message = decoder.next_message().unwrap().unwrap();
        assert_eq!(message.endian, Endian::Big);
        assert_eq!(message.serial, 7);
        assert_eq!(message.body, [0xaa, 0xbb]);
        assert!(decoder.next_message().unwrap().is_none());
    }

    #[test]
    fn decoder_extracts_concatenated_messages_and_header_fields() {
        let fields = [3, 1, b's', 0, 4, 0, 0, 0, b'T', b'e', b's', b't', 0];
        let first = wire_message(Endian::Little, &fields, &[]);
        let second = wire_message(Endian::Little, &[], &[1, 2, 3]);
        let mut decoder = MessageDecoder::default();
        decoder.push(&[first, second].concat());
        let message = decoder.next_message().unwrap().unwrap();
        assert_eq!(message.fields, [HeaderField::Member("Test".to_owned())]);
        assert!(decoder.next_message().unwrap().is_some());
        assert_eq!(decoder.buffered_len(), 0);
    }

    #[test]
    fn decoder_rejects_messages_above_the_configured_limit() {
        let bytes = wire_message(Endian::Little, &[], &[]);
        let mut decoder = MessageDecoder::new(bytes.len() - 1);
        decoder.push(&bytes);
        assert!(matches!(
            decoder.next_message(),
            Err(DecodeError::MessageTooLarge { .. })
        ));
    }

    #[test]
    fn decoder_skips_unknown_compatible_header_fields() {
        let fields = [10, 1, b'u', 0, 9, 0, 0, 0];
        let bytes = wire_message(Endian::Little, &fields, &[]);
        let mut decoder = MessageDecoder::default();
        decoder.push(&bytes);
        assert!(decoder.next_message().unwrap().unwrap().fields.is_empty());
    }

    #[test]
    fn message_decodes_body_using_its_signature_header() {
        let fields = [8, 1, b'g', 0, 1, b'i', 0];
        let bytes = wire_message(Endian::Little, &fields, &[42, 0, 0, 0]);
        let mut decoder = MessageDecoder::default();
        decoder.push(&bytes);
        assert_eq!(
            decoder
                .next_message()
                .unwrap()
                .unwrap()
                .decode_body()
                .unwrap(),
            [crate::Value::Int32(42)]
        );
    }

    #[test]
    fn decoder_rejects_nonzero_header_to_body_padding() {
        let fields = [8, 1, b'g', 0, 1, b'i', 0];
        let mut bytes = wire_message(Endian::Little, &fields, &[42, 0, 0, 0]);
        bytes[23] = 1;
        let mut decoder = MessageDecoder::default();
        decoder.push(&bytes);
        assert!(matches!(
            decoder.next_message(),
            Err(DecodeError::InvalidHeader(_))
        ));
    }
}
