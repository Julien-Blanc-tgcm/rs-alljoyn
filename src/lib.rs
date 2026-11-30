extern crate self as alljoyn;

mod bus;
mod client;
mod service;
mod service_value;

pub use alljoyn_client_macros::{alljoyn_client, alljoyn_client_impl};
pub use alljoyn_macros::{alljoyn_service, alljoyn_service_impl, AllJoynValue};
pub use alljoyn_router::{Router, RouterError, RouterEvent};
pub use alljoyn_wire::{
    encode_body, parse_signature, read_message, DecodeError, EncodeError, Endian, HeaderField,
    Message, MessageDecoder, MessageType, SignatureType, Value, DEFAULT_MAX_MESSAGE_SIZE,
};
pub use bus::{
    AboutAnnouncement, AboutAnnouncementReceiver, AboutObjectDescription, AllJoynErrorKind,
    BusAttachment, BusError, CancelFindAdvertisedNameReply, DiscoveryEvent, DiscoveryReceiver,
    FindAdvertisedNameReply, ProxyObject, ReleaseNameReply, RemoteError, RemoteErrorKind,
    RequestNameReply, RouterInfo, SessionJoinRequest, SessionOptions, SessionPortEvent,
    SessionPortReceiver, SignalReceiver, StandardErrorKind, REQUEST_NAME_ALLOW_REPLACEMENT,
    REQUEST_NAME_DO_NOT_QUEUE, REQUEST_NAME_REPLACE_EXISTING,
};
pub use client::{Signal, TypedSignalReceiver};
pub use service::ServiceRegistration;
pub use service_value::{AllJoynDictKey, AllJoynOutput, AllJoynValue, AllJoynVariant};
