use std::fmt;

use crate::body::{is_valid_object_path, parse_signature, SignatureType, Value};
use crate::message::{Endian, HeaderField, Message};

const FIXED_HEADER_SIZE: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodeError {
    ZeroSerial,
    InvalidProtocolVersion(u8),
    InvalidString,
    InvalidSignature,
    InvalidBody(&'static str),
    DuplicateField(u8),
    LengthOverflow,
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroSerial => f.write_str("message serial must not be zero"),
            Self::InvalidProtocolVersion(version) => {
                write!(f, "unsupported protocol version {version}")
            }
            Self::InvalidString => f.write_str("message strings must not contain NUL"),
            Self::InvalidSignature => f.write_str("invalid message signature"),
            Self::InvalidBody(reason) => write!(f, "invalid message body: {reason}"),
            Self::DuplicateField(field) => write!(f, "duplicate header field {field}"),
            Self::LengthOverflow => f.write_str("message length exceeds the wire format limit"),
        }
    }
}

impl std::error::Error for EncodeError {}

pub fn encode_body(
    endian: Endian,
    signature: &str,
    values: &[Value],
) -> Result<Vec<u8>, EncodeError> {
    let types = parse_signature(signature).map_err(|_| EncodeError::InvalidSignature)?;
    if types.len() != values.len() {
        return Err(EncodeError::InvalidBody(
            "argument count does not match the signature",
        ));
    }

    let mut body = Vec::new();
    for (ty, value) in types.iter().zip(values) {
        encode_value(&mut body, endian, ty, value)?;
    }
    Ok(body)
}

fn encode_value(
    body: &mut Vec<u8>,
    endian: Endian,
    ty: &SignatureType,
    value: &Value,
) -> Result<(), EncodeError> {
    match (ty, value) {
        (SignatureType::Byte, Value::Byte(value)) => body.push(*value),
        (SignatureType::Boolean, Value::Boolean(value)) => {
            align_vec(body, 4);
            append_u32(body, u32::from(*value), endian);
        }
        (SignatureType::Int16, Value::Int16(value)) => {
            align_vec(body, 2);
            append_u16(body, *value as u16, endian);
        }
        (SignatureType::UInt16, Value::UInt16(value)) => {
            align_vec(body, 2);
            append_u16(body, *value, endian);
        }
        (SignatureType::Int32, Value::Int32(value)) => {
            align_vec(body, 4);
            append_u32(body, *value as u32, endian);
        }
        (SignatureType::UInt32, Value::UInt32(value)) => {
            align_vec(body, 4);
            append_u32(body, *value, endian);
        }
        (SignatureType::Int64, Value::Int64(value)) => {
            align_vec(body, 8);
            append_u64(body, *value as u64, endian);
        }
        (SignatureType::UInt64, Value::UInt64(value)) => {
            align_vec(body, 8);
            append_u64(body, *value, endian);
        }
        (SignatureType::Double, Value::Double(value)) => {
            align_vec(body, 8);
            append_u64(body, value.to_bits(), endian);
        }
        (SignatureType::String, Value::String(value)) => encode_string(body, value, endian)?,
        (SignatureType::ObjectPath, Value::ObjectPath(value)) => {
            if !is_valid_object_path(value) {
                return Err(EncodeError::InvalidBody("invalid object path"));
            }
            encode_string(body, value, endian)?;
        }
        (SignatureType::Signature, Value::Signature(value)) => {
            if value.len() > u8::MAX as usize || parse_signature(value).is_err() {
                return Err(EncodeError::InvalidSignature);
            }
            encode_signature(body, value)?;
        }
        (SignatureType::Handle, Value::Handle(value)) => {
            align_vec(body, 4);
            append_u32(body, *value, endian);
        }
        (
            SignatureType::Array(element_type),
            Value::Array {
                element_type: value_type,
                values,
            },
        ) => {
            if value_type != element_type.as_ref() {
                return Err(EncodeError::InvalidBody(
                    "array element type does not match the signature",
                ));
            }
            align_vec(body, 4);
            let length_offset = body.len();
            append_u32(body, 0, endian);
            align_vec(body, element_type.alignment());
            let array_start = body.len();
            for value in values {
                encode_value(body, endian, element_type, value)?;
            }
            let length =
                u32::try_from(body.len() - array_start).map_err(|_| EncodeError::LengthOverflow)?;
            write_u32(&mut body[length_offset..length_offset + 4], length, endian);
        }
        (SignatureType::Struct(fields), Value::Struct(values)) => {
            if fields.len() != values.len() {
                return Err(EncodeError::InvalidBody(
                    "struct field count does not match the signature",
                ));
            }
            align_vec(body, 8);
            for (field, value) in fields.iter().zip(values) {
                encode_value(body, endian, field, value)?;
            }
        }
        (SignatureType::DictEntry(key_type, value_type), Value::DictEntry(key, value)) => {
            align_vec(body, 8);
            encode_value(body, endian, key_type, key)?;
            encode_value(body, endian, value_type, value)?;
        }
        (SignatureType::Variant, Value::Variant { signature, value }) => {
            let mut signature_string = String::new();
            append_signature_type(&mut signature_string, signature);
            if !matches!(parse_signature(&signature_string), Ok(types) if types.len() == 1) {
                return Err(EncodeError::InvalidSignature);
            }
            encode_signature(body, &signature_string)?;
            encode_value(body, endian, signature, value)?;
        }
        _ => {
            return Err(EncodeError::InvalidBody(
                "value type does not match the signature",
            ))
        }
    }
    Ok(())
}

fn append_signature_type(signature: &mut String, ty: &SignatureType) {
    match ty {
        SignatureType::Byte => signature.push('y'),
        SignatureType::Boolean => signature.push('b'),
        SignatureType::Int16 => signature.push('n'),
        SignatureType::UInt16 => signature.push('q'),
        SignatureType::Int32 => signature.push('i'),
        SignatureType::UInt32 => signature.push('u'),
        SignatureType::Int64 => signature.push('x'),
        SignatureType::UInt64 => signature.push('t'),
        SignatureType::Double => signature.push('d'),
        SignatureType::String => signature.push('s'),
        SignatureType::ObjectPath => signature.push('o'),
        SignatureType::Signature => signature.push('g'),
        SignatureType::Handle => signature.push('h'),
        SignatureType::Array(element_type) => {
            signature.push('a');
            append_signature_type(signature, element_type);
        }
        SignatureType::Struct(fields) => {
            signature.push('(');
            for field in fields {
                append_signature_type(signature, field);
            }
            signature.push(')');
        }
        SignatureType::DictEntry(key_type, value_type) => {
            signature.push('{');
            append_signature_type(signature, key_type);
            append_signature_type(signature, value_type);
            signature.push('}');
        }
        SignatureType::Variant => signature.push('v'),
    }
}

fn append_u16(body: &mut Vec<u8>, value: u16, endian: Endian) {
    body.extend_from_slice(&match endian {
        Endian::Little => value.to_le_bytes(),
        Endian::Big => value.to_be_bytes(),
    });
}

fn append_u64(body: &mut Vec<u8>, value: u64, endian: Endian) {
    body.extend_from_slice(&match endian {
        Endian::Little => value.to_le_bytes(),
        Endian::Big => value.to_be_bytes(),
    });
}

pub(crate) fn encode_message(message: &Message) -> Result<Vec<u8>, EncodeError> {
    if message.serial == 0 {
        return Err(EncodeError::ZeroSerial);
    }
    if message.version != 1 {
        return Err(EncodeError::InvalidProtocolVersion(message.version));
    }
    let body_len = u32::try_from(message.body.len()).map_err(|_| EncodeError::LengthOverflow)?;
    let fields = encode_fields(&message.fields, message.endian)?;
    let fields_len = u32::try_from(fields.len()).map_err(|_| EncodeError::LengthOverflow)?;
    let body_start = align_to(FIXED_HEADER_SIZE + fields.len(), 8);
    let total_len = body_start
        .checked_add(message.body.len())
        .ok_or(EncodeError::LengthOverflow)?;
    let mut bytes = vec![0; total_len];

    bytes[0] = match message.endian {
        Endian::Little => b'l',
        Endian::Big => b'B',
    };
    bytes[1] = message.message_type as u8;
    bytes[2] = message.flags;
    bytes[3] = message.version;
    write_u32(&mut bytes[4..8], body_len, message.endian);
    write_u32(&mut bytes[8..12], message.serial, message.endian);
    write_u32(&mut bytes[12..16], fields_len, message.endian);
    bytes[FIXED_HEADER_SIZE..FIXED_HEADER_SIZE + fields.len()].copy_from_slice(&fields);
    bytes[body_start..].copy_from_slice(&message.body);
    Ok(bytes)
}

fn encode_fields(fields: &[HeaderField], endian: Endian) -> Result<Vec<u8>, EncodeError> {
    let mut bytes = Vec::new();
    let mut seen = [false; 20];
    let mut ordered: Vec<&HeaderField> = fields.iter().collect();
    ordered.sort_by_key(|field| field.code());
    for field in ordered {
        let code = field.code();
        if seen[code as usize] {
            return Err(EncodeError::DuplicateField(code));
        }
        seen[code as usize] = true;
        align_vec(&mut bytes, 8);
        bytes.push(code);
        match field {
            HeaderField::Path(value) => {
                encode_variant_signature(&mut bytes, "o");
                encode_string(&mut bytes, value, endian)?;
            }
            HeaderField::Interface(value)
            | HeaderField::Member(value)
            | HeaderField::ErrorName(value)
            | HeaderField::Destination(value)
            | HeaderField::Sender(value) => {
                encode_variant_signature(&mut bytes, "s");
                encode_string(&mut bytes, value, endian)?;
            }
            HeaderField::ReplySerial(value)
            | HeaderField::UnixFds(value)
            | HeaderField::SessionId(value) => {
                encode_variant_signature(&mut bytes, "u");
                align_vec(&mut bytes, 4);
                append_u32(&mut bytes, *value, endian);
            }
            HeaderField::Signature(value) => {
                if parse_signature(value).is_err() || value.len() > u8::MAX as usize {
                    return Err(EncodeError::InvalidSignature);
                }
                encode_variant_signature(&mut bytes, "g");
                encode_signature(&mut bytes, value)?;
            }
        }
    }
    Ok(bytes)
}

fn encode_variant_signature(bytes: &mut Vec<u8>, signature: &str) {
    bytes.push(signature.len() as u8);
    bytes.extend_from_slice(signature.as_bytes());
    bytes.push(0);
}

fn encode_signature(bytes: &mut Vec<u8>, signature: &str) -> Result<(), EncodeError> {
    let length = u8::try_from(signature.len()).map_err(|_| EncodeError::LengthOverflow)?;
    bytes.push(length);
    bytes.extend_from_slice(signature.as_bytes());
    bytes.push(0);
    Ok(())
}

fn encode_string(bytes: &mut Vec<u8>, value: &str, endian: Endian) -> Result<(), EncodeError> {
    if value.as_bytes().contains(&0) {
        return Err(EncodeError::InvalidString);
    }
    let length = u32::try_from(value.len()).map_err(|_| EncodeError::LengthOverflow)?;
    align_vec(bytes, 4);
    append_u32(bytes, length, endian);
    bytes.extend_from_slice(value.as_bytes());
    bytes.push(0);
    Ok(())
}

fn append_u32(bytes: &mut Vec<u8>, value: u32, endian: Endian) {
    let encoded = match endian {
        Endian::Little => value.to_le_bytes(),
        Endian::Big => value.to_be_bytes(),
    };
    bytes.extend_from_slice(&encoded);
}

fn write_u32(bytes: &mut [u8], value: u32, endian: Endian) {
    let encoded = match endian {
        Endian::Little => value.to_le_bytes(),
        Endian::Big => value.to_be_bytes(),
    };
    bytes.copy_from_slice(&encoded);
}

fn align_vec(bytes: &mut Vec<u8>, alignment: usize) {
    let aligned = align_to(bytes.len(), alignment);
    bytes.resize(aligned, 0);
}

fn align_to(offset: usize, alignment: usize) -> usize {
    (offset + alignment - 1) & !(alignment - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_aligned_values_in_both_endiannesses() {
        let values = [
            Value::Byte(7),
            Value::Boolean(true),
            Value::Int16(-2),
            Value::UInt16(42),
            Value::Int32(-123),
            Value::UInt32(456),
            Value::Int64(-789),
            Value::UInt64(1011),
            Value::Double(1.5),
            Value::String("hello".to_owned()),
            Value::ObjectPath("/org/example".to_owned()),
            Value::Signature("a{sv}".to_owned()),
            Value::Handle(12),
        ];
        let signature = "ybnqiuxtdsogh";

        for endian in [Endian::Little, Endian::Big] {
            let body = encode_body(endian, signature, &values).unwrap();
            let message = Message {
                endian,
                message_type: crate::MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 1,
                fields: vec![HeaderField::Signature(signature.to_owned())],
                body,
            };
            assert_eq!(message.decode_body().unwrap(), values);
        }
    }

    #[test]
    fn encodes_arrays_of_structs_and_variants() {
        let signature = "a(ys)v";
        let values = [
            Value::Array {
                element_type: SignatureType::Struct(vec![
                    SignatureType::Byte,
                    SignatureType::String,
                ]),
                values: vec![Value::Struct(vec![
                    Value::Byte(7),
                    Value::String("x".to_owned()),
                ])],
            },
            Value::Variant {
                signature: SignatureType::String,
                value: Box::new(Value::String("inside variant".to_owned())),
            },
        ];
        let body = encode_body(Endian::Little, signature, &values).unwrap();
        let message = Message {
            endian: Endian::Little,
            message_type: crate::MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: 1,
            fields: vec![HeaderField::Signature(signature.to_owned())],
            body,
        };
        assert_eq!(message.decode_body().unwrap(), values);
    }

    #[test]
    fn rejects_values_that_do_not_match_the_signature() {
        assert!(encode_body(Endian::Little, "i", &[Value::String("no".to_owned())]).is_err());
        assert!(encode_body(Endian::Little, "i", &[]).is_err());
        assert!(encode_body(
            Endian::Little,
            "o",
            &[Value::ObjectPath("not/a/path".to_owned())]
        )
        .is_err());
        assert!(encode_body(Endian::Little, "s", &[Value::String("has\0nul".to_owned())]).is_err());
    }
}
