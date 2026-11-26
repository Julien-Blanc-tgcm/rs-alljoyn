use crate::message::Endian;
use crate::parser::DecodeError;

const MAX_SIGNATURE_LEN: usize = 255;
const MAX_CONTAINER_DEPTH: usize = 32;
const MAX_TOTAL_NESTING_DEPTH: usize = 64;
const MAX_ARRAY_LEN: usize = 1 << 26;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignatureType {
    Byte,
    Boolean,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Double,
    String,
    ObjectPath,
    Signature,
    Handle,
    Array(Box<Self>),
    Struct(Vec<Self>),
    DictEntry(Box<Self>, Box<Self>),
    Variant,
}

impl SignatureType {
    pub(crate) fn alignment(&self) -> usize {
        match self {
            Self::Byte | Self::Signature | Self::Variant => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Boolean
            | Self::Int32
            | Self::UInt32
            | Self::String
            | Self::ObjectPath
            | Self::Handle
            | Self::Array(_) => 4,
            Self::Int64 | Self::UInt64 | Self::Double | Self::Struct(_) | Self::DictEntry(_, _) => {
                8
            }
        }
    }

    fn is_basic(&self) -> bool {
        !matches!(
            self,
            Self::Array(_) | Self::Struct(_) | Self::DictEntry(_, _) | Self::Variant
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Byte(u8),
    Boolean(bool),
    Int16(i16),
    UInt16(u16),
    Int32(i32),
    UInt32(u32),
    Int64(i64),
    UInt64(u64),
    Double(f64),
    String(String),
    ObjectPath(String),
    Signature(String),
    Handle(u32),
    Array {
        element_type: SignatureType,
        values: Vec<Self>,
    },
    Struct(Vec<Self>),
    DictEntry(Box<Self>, Box<Self>),
    Variant {
        signature: SignatureType,
        value: Box<Self>,
    },
}

/// Parses a D-Bus/AllJoyn signature into its complete top-level types.
pub fn parse_signature(signature: &str) -> Result<Vec<SignatureType>, DecodeError> {
    if signature.len() > MAX_SIGNATURE_LEN {
        return Err(DecodeError::InvalidSignature("longer than 255 bytes"));
    }
    if !signature.is_ascii() {
        return Err(DecodeError::InvalidSignature("must contain only ASCII"));
    }

    let bytes = signature.as_bytes();
    let mut index = 0;
    let nesting = Nesting::default();
    let mut types = Vec::new();
    while index < bytes.len() {
        types.push(parse_type(bytes, &mut index, false, nesting)?);
    }
    Ok(types)
}

#[derive(Debug, Clone, Copy, Default)]
struct Nesting {
    arrays: usize,
    structs: usize,
    total: usize,
}

impl Nesting {
    fn array(self) -> Result<Self, DecodeError> {
        let next = Self {
            arrays: self.arrays + 1,
            total: self.total + 1,
            ..self
        };
        next.validate()
    }

    fn structure(self) -> Result<Self, DecodeError> {
        let next = Self {
            structs: self.structs + 1,
            total: self.total + 1,
            ..self
        };
        next.validate()
    }

    fn variant(self) -> Result<Self, DecodeError> {
        Self {
            total: self.total + 1,
            ..self
        }
        .validate()
    }

    fn validate(self) -> Result<Self, DecodeError> {
        if self.arrays > MAX_CONTAINER_DEPTH || self.structs > MAX_CONTAINER_DEPTH {
            return Err(DecodeError::InvalidSignature(
                "array or struct nesting depth exceeds 32",
            ));
        }
        if self.total > MAX_TOTAL_NESTING_DEPTH {
            return Err(DecodeError::InvalidSignature(
                "container nesting exceeds 64",
            ));
        }
        Ok(self)
    }
}

fn parse_type(
    bytes: &[u8],
    index: &mut usize,
    dict_entry_allowed: bool,
    nesting: Nesting,
) -> Result<SignatureType, DecodeError> {
    let code = *bytes
        .get(*index)
        .ok_or(DecodeError::InvalidSignature("expected a type"))?;
    *index += 1;
    let ty = match code {
        b'y' => SignatureType::Byte,
        b'b' => SignatureType::Boolean,
        b'n' => SignatureType::Int16,
        b'q' => SignatureType::UInt16,
        b'i' => SignatureType::Int32,
        b'u' => SignatureType::UInt32,
        b'x' => SignatureType::Int64,
        b't' => SignatureType::UInt64,
        b'd' => SignatureType::Double,
        b's' => SignatureType::String,
        b'o' => SignatureType::ObjectPath,
        b'g' => SignatureType::Signature,
        b'h' => SignatureType::Handle,
        b'v' => {
            nesting.variant()?;
            SignatureType::Variant
        }
        b'a' => SignatureType::Array(Box::new(parse_type(bytes, index, true, nesting.array()?)?)),
        b'(' => {
            let nested = nesting.structure()?;
            let mut fields = Vec::new();
            while bytes.get(*index) != Some(&b')') {
                if *index >= bytes.len() {
                    return Err(DecodeError::InvalidSignature("unterminated struct"));
                }
                fields.push(parse_type(bytes, index, false, nested)?);
            }
            *index += 1;
            if fields.is_empty() {
                return Err(DecodeError::InvalidSignature("empty struct"));
            }
            SignatureType::Struct(fields)
        }
        b'{' if dict_entry_allowed => {
            let nested = nesting.structure()?;
            let key = parse_type(bytes, index, false, nested)?;
            let value = parse_type(bytes, index, false, nested)?;
            if !key.is_basic() {
                return Err(DecodeError::InvalidSignature(
                    "dictionary key must be a basic type",
                ));
            }
            if bytes.get(*index) != Some(&b'}') {
                return Err(DecodeError::InvalidSignature(
                    "dictionary entry must have exactly two fields",
                ));
            }
            *index += 1;
            SignatureType::DictEntry(Box::new(key), Box::new(value))
        }
        _ => {
            return Err(DecodeError::InvalidSignature(
                "unknown or misplaced type code",
            ))
        }
    };
    Ok(ty)
}

pub(crate) fn decode_body(
    endian: Endian,
    signature: Option<&str>,
    bytes: &[u8],
) -> Result<Vec<Value>, DecodeError> {
    let Some(signature) = signature else {
        return if bytes.is_empty() {
            Ok(Vec::new())
        } else {
            Err(DecodeError::InvalidBody(
                "non-empty body has no signature header",
            ))
        };
    };
    let types = parse_signature(signature)?;
    let mut decoder = Decoder::new(bytes, endian, bytes.len());
    let values = types
        .iter()
        .map(|ty| decoder.decode(ty, Nesting::default()))
        .collect::<Result<Vec<_>, _>>()?;
    if decoder.offset != bytes.len() {
        return Err(DecodeError::InvalidBody(
            "body contains bytes not described by its signature",
        ));
    }
    Ok(values)
}

pub(crate) fn skip_value(
    bytes: &[u8],
    offset: &mut usize,
    endian: Endian,
    signature: &str,
) -> Result<(), DecodeError> {
    let mut types = parse_signature(signature)?;
    if types.len() != 1 {
        return Err(DecodeError::InvalidHeader(
            "variant must contain exactly one complete type",
        ));
    }
    let mut decoder = Decoder {
        bytes,
        offset: *offset,
        limit: bytes.len(),
        endian,
    };
    decoder.decode(&types.remove(0), Nesting::default())?;
    *offset = decoder.offset;
    Ok(())
}

struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
    limit: usize,
    endian: Endian,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8], endian: Endian, limit: usize) -> Self {
        Self {
            bytes,
            offset: 0,
            limit,
            endian,
        }
    }

    fn decode(&mut self, ty: &SignatureType, nesting: Nesting) -> Result<Value, DecodeError> {
        match ty {
            SignatureType::Byte => Ok(Value::Byte(self.read_byte()?)),
            SignatureType::Boolean => match self.read_u32()? {
                0 => Ok(Value::Boolean(false)),
                1 => Ok(Value::Boolean(true)),
                _ => Err(DecodeError::InvalidBody("boolean must be 0 or 1")),
            },
            SignatureType::Int16 => Ok(Value::Int16(self.read_i16()?)),
            SignatureType::UInt16 => Ok(Value::UInt16(self.read_u16()?)),
            SignatureType::Int32 => Ok(Value::Int32(self.read_i32()?)),
            SignatureType::UInt32 => Ok(Value::UInt32(self.read_u32()?)),
            SignatureType::Int64 => Ok(Value::Int64(self.read_i64()?)),
            SignatureType::UInt64 => Ok(Value::UInt64(self.read_u64()?)),
            SignatureType::Double => Ok(Value::Double(f64::from_bits(self.read_u64()?))),
            SignatureType::String => Ok(Value::String(self.read_string()?)),
            SignatureType::ObjectPath => {
                let path = self.read_string()?;
                if !is_valid_object_path(&path) {
                    return Err(DecodeError::InvalidBody("invalid object path"));
                }
                Ok(Value::ObjectPath(path))
            }
            SignatureType::Signature => {
                let signature = self.read_signature()?;
                parse_signature(&signature)?;
                Ok(Value::Signature(signature))
            }
            SignatureType::Handle => Ok(Value::Handle(self.read_u32()?)),
            SignatureType::Array(element_type) => {
                let nested = nesting.array()?;
                self.align(4)?;
                let length = self.read_u32()? as usize;
                if length > MAX_ARRAY_LEN {
                    return Err(DecodeError::InvalidBody(
                        "array length exceeds 64 MiB limit",
                    ));
                }
                self.align(element_type.alignment())?;
                let end = self
                    .offset
                    .checked_add(length)
                    .filter(|end| *end <= self.limit)
                    .ok_or(DecodeError::InvalidBody("array extends past its container"))?;
                let previous_limit = self.limit;
                self.limit = end;
                let mut values = Vec::new();
                while self.offset < end {
                    let start = self.offset;
                    values.push(self.decode(element_type, nested)?);
                    if self.offset <= start {
                        return Err(DecodeError::InvalidBody("array element consumed no bytes"));
                    }
                }

                if self.offset != end {
                    return Err(DecodeError::InvalidBody(
                        "array length is not element-aligned",
                    ));
                }
                self.limit = previous_limit;
                Ok(Value::Array {
                    element_type: (**element_type).clone(),
                    values,
                })
            }
            SignatureType::Struct(fields) => {
                let nested = nesting.structure()?;
                self.align(8)?;
                fields
                    .iter()
                    .map(|field| self.decode(field, nested))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Value::Struct)
            }
            SignatureType::DictEntry(key, value) => {
                let nested = nesting.structure()?;
                self.align(8)?;
                Ok(Value::DictEntry(
                    Box::new(self.decode(key, nested)?),
                    Box::new(self.decode(value, nested)?),
                ))
            }
            SignatureType::Variant => {
                let nested = nesting.variant()?;
                let signature = self.read_signature()?;
                let mut types = parse_signature(&signature)?;
                if types.len() != 1 {
                    return Err(DecodeError::InvalidBody(
                        "variant must contain exactly one complete type",
                    ));
                }
                let signature = types.remove(0);
                let value = self.decode(&signature, nested)?;
                Ok(Value::Variant {
                    signature,
                    value: Box::new(value),
                })
            }
        }
    }

    fn read_byte(&mut self) -> Result<u8, DecodeError> {
        self.read(1).map(|bytes| bytes[0])
    }

    fn read_u16(&mut self) -> Result<u16, DecodeError> {
        self.align(2)?;
        let bytes = self.read(2)?;
        let bytes = [bytes[0], bytes[1]];
        Ok(match self.endian {
            Endian::Little => u16::from_le_bytes(bytes),
            Endian::Big => u16::from_be_bytes(bytes),
        })
    }

    fn read_i16(&mut self) -> Result<i16, DecodeError> {
        self.read_u16().map(|value| value as i16)
    }

    fn read_u32(&mut self) -> Result<u32, DecodeError> {
        self.align(4)?;
        let bytes = self.read(4)?;
        let bytes = [bytes[0], bytes[1], bytes[2], bytes[3]];
        Ok(match self.endian {
            Endian::Little => u32::from_le_bytes(bytes),
            Endian::Big => u32::from_be_bytes(bytes),
        })
    }

    fn read_i32(&mut self) -> Result<i32, DecodeError> {
        self.read_u32().map(|value| value as i32)
    }

    fn read_u64(&mut self) -> Result<u64, DecodeError> {
        self.align(8)?;
        let bytes = self.read(8)?;
        let bytes = [
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ];
        Ok(match self.endian {
            Endian::Little => u64::from_le_bytes(bytes),
            Endian::Big => u64::from_be_bytes(bytes),
        })
    }

    fn read_i64(&mut self) -> Result<i64, DecodeError> {
        self.read_u64().map(|value| value as i64)
    }

    fn read_string(&mut self) -> Result<String, DecodeError> {
        self.align(4)?;
        let length = self.read_u32()? as usize;
        let text = self.read(length)?;
        if text.contains(&0) || self.read_byte()? != 0 {
            return Err(DecodeError::InvalidBody(
                "string contains NUL or has no terminator",
            ));
        }
        String::from_utf8(text.to_vec()).map_err(|_| DecodeError::InvalidUtf8)
    }

    fn read_signature(&mut self) -> Result<String, DecodeError> {
        let length = self.read_byte()? as usize;
        let signature = self.read(length)?;
        if self.read_byte()? != 0 {
            return Err(DecodeError::InvalidBody("signature is not NUL-terminated"));
        }
        String::from_utf8(signature.to_vec()).map_err(|_| DecodeError::InvalidUtf8)
    }

    fn read(&mut self, length: usize) -> Result<&'a [u8], DecodeError> {
        let end = self
            .offset
            .checked_add(length)
            .filter(|end| *end <= self.limit)
            .ok_or(DecodeError::InvalidBody("truncated value"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or(DecodeError::InvalidBody("truncated value"))?;
        self.offset = end;
        Ok(value)
    }

    fn align(&mut self, alignment: usize) -> Result<(), DecodeError> {
        let aligned = self
            .offset
            .checked_add(alignment - 1)
            .map(|offset| offset & !(alignment - 1))
            .ok_or(DecodeError::InvalidBody("alignment overflow"))?;
        let padding = self.read(aligned - self.offset)?;
        if padding.iter().any(|byte| *byte != 0) {
            return Err(DecodeError::InvalidBody("alignment padding must be zero"));
        }
        Ok(())
    }
}

pub(crate) fn is_valid_object_path(path: &str) -> bool {
    if path == "/" {
        return true;
    }
    if !path.starts_with('/') || path.ends_with('/') {
        return false;
    }
    path[1..].split('/').all(|component| {
        !component.is_empty()
            && component
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_scalars_and_strings_from_a_signature() {
        let body = [42, 0, 0, 0, 2, 0, 0, 0, b'o', b'k', 0];
        let values = decode_body(Endian::Little, Some("is"), &body).unwrap();
        assert_eq!(values, [Value::Int32(42), Value::String("ok".to_owned())]);
    }

    #[test]
    fn decodes_arrays_of_aligned_structs() {
        let body = [10, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 1, 0, 0, 0, b'x', 0];
        let values = decode_body(Endian::Little, Some("a(ys)"), &body).unwrap();
        assert_eq!(
            values,
            [Value::Array {
                element_type: SignatureType::Struct(vec![
                    SignatureType::Byte,
                    SignatureType::String,
                ]),
                values: vec![Value::Struct(vec![
                    Value::Byte(7),
                    Value::String("x".to_owned()),
                ])],
            }]
        );
    }

    #[test]
    fn decodes_variants_and_big_endian_values() {
        let variant_body = [1, b's', 0, 0, 2, 0, 0, 0, b'h', b'i', 0];
        assert_eq!(
            decode_body(Endian::Little, Some("v"), &variant_body).unwrap(),
            [Value::Variant {
                signature: SignatureType::String,
                value: Box::new(Value::String("hi".to_owned())),
            }]
        );

        assert_eq!(
            decode_body(Endian::Big, Some("i"), &[0, 0, 0, 42]).unwrap(),
            [Value::Int32(42)]
        );
    }

    #[test]
    fn rejects_invalid_signatures_values_and_trailing_body_bytes() {
        assert!(parse_signature("a{vv}").is_err());
        assert!(decode_body(Endian::Little, Some("b"), &[2, 0, 0, 0]).is_err());
        assert!(decode_body(Endian::Little, Some(""), &[1]).is_err());
    }

    #[test]
    fn enforces_alljoyn_container_depth_limits() {
        assert!(parse_signature(&format!("{}y", "a".repeat(32))).is_ok());
        assert!(parse_signature(&format!("{}y", "a".repeat(33))).is_err());

        let nested_struct = |depth: usize| format!("{}i{}", "(".repeat(depth), ")".repeat(depth));
        assert!(parse_signature(&nested_struct(32)).is_ok());
        assert!(parse_signature(&nested_struct(33)).is_err());

        let mixed_depth = format!("{}{}i{}", "a".repeat(32), "(".repeat(32), ")".repeat(32));
        assert!(parse_signature(&mixed_depth).is_ok());
    }

    #[test]
    fn rejects_invalid_object_paths() {
        let body = [2, 0, 0, 0, b'a', b'b', 0];
        assert!(decode_body(Endian::Little, Some("o"), &body).is_err());
    }
}
