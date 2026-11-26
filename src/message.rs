#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endian {
    Little,
    Big,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MessageType {
    MethodCall = 1,
    MethodReturn = 2,
    Error = 3,
    Signal = 4,
}

impl TryFrom<u8> for MessageType {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, ()> {
        match value {
            1 => Ok(Self::MethodCall),
            2 => Ok(Self::MethodReturn),
            3 => Ok(Self::Error),
            4 => Ok(Self::Signal),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderField {
    Path(String),
    Interface(String),
    Member(String),
    ErrorName(String),
    ReplySerial(u32),
    Destination(String),
    Sender(String),
    Signature(String),
    UnixFds(u32),
    SessionId(u32),
}

impl HeaderField {
    pub(crate) fn code(&self) -> u8 {
        match self {
            Self::Path(_) => 1,
            Self::Interface(_) => 2,
            Self::Member(_) => 3,
            Self::ErrorName(_) => 4,
            Self::ReplySerial(_) => 5,
            Self::Destination(_) => 6,
            Self::Sender(_) => 7,
            Self::Signature(_) => 8,
            Self::UnixFds(_) => 9,
            Self::SessionId(_) => 13,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub endian: Endian,
    pub message_type: MessageType,
    pub flags: u8,
    pub version: u8,
    pub serial: u32,
    pub fields: Vec<HeaderField>,
    pub body: Vec<u8>,
}

impl Message {
    pub fn encode(&self) -> Result<Vec<u8>, crate::EncodeError> {
        crate::encoder::encode_message(self)
    }

    /// Decodes the message body using its header signature.
    pub fn decode_body(&self) -> Result<Vec<crate::Value>, crate::DecodeError> {
        let signature = self.fields.iter().find_map(|field| match field {
            HeaderField::Signature(signature) => Some(signature.as_str()),
            _ => None,
        });
        crate::body::decode_body(self.endian, signature, &self.body)
    }

    pub fn field(&self, code: u8) -> Option<&HeaderField> {
        self.fields.iter().find(|field| field.code() == code)
    }
}
