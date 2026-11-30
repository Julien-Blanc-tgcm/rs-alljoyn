extern crate self as alljoyn;

mod body;
mod bus;
mod client;
mod encoder;
mod message;
mod parser;
mod router;
mod service;
mod service_value;

pub use alljoyn_client_macros::{alljoyn_client, alljoyn_client_impl};
pub use alljoyn_macros::{alljoyn_service, alljoyn_service_impl, AllJoynValue};
pub use body::{parse_signature, SignatureType, Value};
pub use bus::{
    AboutAnnouncement, AboutAnnouncementReceiver, AboutObjectDescription, AllJoynErrorKind,
    BusAttachment, BusError, CancelFindAdvertisedNameReply, DiscoveryEvent, DiscoveryReceiver,
    FindAdvertisedNameReply, ProxyObject, ReleaseNameReply, RemoteError, RemoteErrorKind,
    RequestNameReply, RouterInfo, SessionJoinRequest, SessionOptions, SessionPortEvent,
    SessionPortReceiver, SignalReceiver, StandardErrorKind, REQUEST_NAME_ALLOW_REPLACEMENT,
    REQUEST_NAME_DO_NOT_QUEUE, REQUEST_NAME_REPLACE_EXISTING,
};
pub use client::{Signal, TypedSignalReceiver};
pub use encoder::{encode_body, EncodeError};
pub use message::{Endian, HeaderField, Message, MessageType};
pub use parser::{read_message, DecodeError, MessageDecoder, DEFAULT_MAX_MESSAGE_SIZE};
pub use router::{Router, RouterError, RouterEvent};
pub use service::ServiceRegistration;
pub use service_value::{AllJoynDictKey, AllJoynOutput, AllJoynValue, AllJoynVariant};
