//! Wire-level AllJoyn primitives shared by the client and the router:
//! message framing, signatures, body values, encoding and TCP authentication
//! line helpers.

pub mod auth;
pub mod body;
pub mod encoder;
pub mod message;
pub mod parser;

pub use body::{parse_signature, SignatureType, Value};
pub use encoder::{encode_body, EncodeError};
pub use message::{Endian, HeaderField, Message, MessageType};
pub use parser::{read_message, DecodeError, MessageDecoder, DEFAULT_MAX_MESSAGE_SIZE};
