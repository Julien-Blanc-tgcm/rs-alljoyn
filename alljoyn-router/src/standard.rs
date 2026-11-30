//! Handlers for the standard bus service interfaces
//! (`org.freedesktop.DBus` and `org.alljoyn.Bus`) addressed to the router
//! itself: well-known names, advertisements and discovery.

use std::sync::Arc;

use alljoyn_wire::{encode_body, Endian, HeaderField, Message, MessageType, SignatureType, Value};

use crate::names::{
    is_valid_well_known_name, AdvertiseOutcome, CANCEL_FIND_FAILED, FIND_ALREADY_DISCOVERING,
    FIND_SUCCESS, RELEASE_NOT_OWNER,
};
use crate::{RouterInner, ALLJOYN_BUS_SERVICE, DBUS_SERVICE};

pub(crate) async fn dispatch_bus_call(inner: &Arc<RouterInner>, source: &str, request: Message) {
    let (mut response, announcements) = build_response(inner, source, &request).await;
    response.serial = inner.forward_serial();
    send_to_client(inner, source, response).await;
    for (destination, signal) in announcements {
        send_to_client(inner, &destination, signal).await;
    }
}

async fn build_response(
    inner: &Arc<RouterInner>,
    source: &str,
    request: &Message,
) -> (Message, Vec<(String, Message)>) {
    let interface = header_string(request, 2);
    let member = header_string(request, 3);
    let (Some(interface), Some(member)) = (interface, member) else {
        return (
            error_reply(
                source,
                request,
                "org.freedesktop.DBus.Error.InvalidArgs",
                "message has no interface or member header",
            ),
            Vec::new(),
        );
    };
    match (interface.as_str(), member.as_str()) {
        (DBUS_SERVICE, "Hello") => (
            method_return(source, request, "s", string_body(source)),
            Vec::new(),
        ),
        (DBUS_SERVICE, "RequestName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name), Value::UInt32(flags)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            if !is_valid_well_known_name(name) {
                return (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &format!("{name} is not a valid well-known name"),
                    ),
                    Vec::new(),
                );
            }
            let (disposition, lost) = inner.names.lock().await.request(name, *flags, source);
            let mut announcements = Vec::new();
            if let Some(transport) = lost {
                announcements.extend(lost_signals(inner, name, transport).await);
            }
            (
                method_return(source, request, "u", u32_body(disposition)),
                announcements,
            )
        }
        (DBUS_SERVICE, "ReleaseName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let (disposition, lost) = if name == DBUS_SERVICE || name == ALLJOYN_BUS_SERVICE {
                (RELEASE_NOT_OWNER, None)
            } else {
                inner.names.lock().await.release(name, source)
            };
            let mut announcements = Vec::new();
            if let Some(transport) = lost {
                announcements.extend(lost_signals(inner, name, transport).await);
            }
            (
                method_return(source, request, "u", u32_body(disposition)),
                announcements,
            )
        }
        (DBUS_SERVICE, "ListNames") => {
            let unique_names = inner
                .clients
                .lock()
                .await
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            let names = inner.names.lock().await.list(unique_names.into_iter());
            let values = names.into_iter().map(Value::String).collect();
            (
                method_return(
                    source,
                    request,
                    "as",
                    encode_ok(
                        "as",
                        &[Value::Array {
                            element_type: SignatureType::String,
                            values,
                        }],
                    ),
                ),
                Vec::new(),
            )
        }
        (DBUS_SERVICE, "NameHasOwner") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let has_owner = name == DBUS_SERVICE
                || name == ALLJOYN_BUS_SERVICE
                || inner.names.lock().await.has_owner(name);
            (
                method_return(
                    source,
                    request,
                    "b",
                    encode_ok("b", &[Value::Boolean(has_owner)]),
                ),
                Vec::new(),
            )
        }
        (DBUS_SERVICE, "GetNameOwner") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            if name == DBUS_SERVICE || name == ALLJOYN_BUS_SERVICE {
                return (
                    method_return(source, request, "s", string_body(name)),
                    Vec::new(),
                );
            }
            match inner.names.lock().await.owner(name) {
                Some(owner) => (
                    method_return(source, request, "s", string_body(owner)),
                    Vec::new(),
                ),
                None => (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.NameHasNoOwner",
                        &format!("could not get owner of name {name}"),
                    ),
                    Vec::new(),
                ),
            }
        }
        (DBUS_SERVICE, "AddMatch") | (DBUS_SERVICE, "RemoveMatch") => {
            if let Err(response) = decode_args(source, request) {
                return (response, Vec::new());
            }
            (method_return(source, request, "", Vec::new()), Vec::new())
        }
        (ALLJOYN_BUS_SERVICE, "AdvertiseName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name), Value::UInt16(transport)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            if !is_valid_well_known_name(name) {
                return (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &format!("{name} is not a valid well-known name"),
                    ),
                    Vec::new(),
                );
            }
            let outcome = inner.names.lock().await.advertise(name, *transport, source);
            match outcome {
                AdvertiseOutcome::Success => {
                    let announcements = found_signals(inner, name, *transport).await;
                    (
                        method_return(source, request, "u", u32_body(1)),
                        announcements,
                    )
                }
                AdvertiseOutcome::NotOwner | AdvertiseOutcome::Unknown => (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.AccessDenied",
                        &format!("{name} is not owned by the requesting connection"),
                    ),
                    Vec::new(),
                ),
            }
        }
        (ALLJOYN_BUS_SERVICE, "CancelAdvertiseName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name), Value::UInt16(_)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let removed = inner.names.lock().await.cancel_advertise(name, source);
            let mut announcements = Vec::new();
            if let Some(transport) = removed {
                announcements.extend(lost_signals(inner, name, transport).await);
            }
            (
                method_return(source, request, "u", u32_body(1)),
                announcements,
            )
        }
        (ALLJOYN_BUS_SERVICE, "FindAdvertisedName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(prefix)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let already_discovering = inner.names.lock().await.find(prefix, source);
            if already_discovering {
                return (
                    method_return(source, request, "u", u32_body(FIND_ALREADY_DISCOVERING)),
                    Vec::new(),
                );
            }
            let matches = inner.names.lock().await.advertised_matching_prefix(prefix);
            let announcements = matches
                .into_iter()
                .map(|(name, transport)| {
                    (
                        source.to_owned(),
                        discovery_signal(
                            inner.forward_serial(),
                            "FoundAdvertisedName",
                            &name,
                            transport,
                            prefix,
                            source,
                        ),
                    )
                })
                .collect();
            (
                method_return(source, request, "u", u32_body(FIND_SUCCESS)),
                announcements,
            )
        }
        (ALLJOYN_BUS_SERVICE, "CancelFindAdvertisedName") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(prefix)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let cancelled = inner.names.lock().await.cancel_find(prefix, source);
            (
                method_return(
                    source,
                    request,
                    "u",
                    u32_body(if cancelled { 1 } else { CANCEL_FIND_FAILED }),
                ),
                Vec::new(),
            )
        }
        _ => (
            error_reply(
                source,
                request,
                "org.freedesktop.DBus.Error.UnknownMethod",
                &format!("interface {interface} has no member {member}"),
            ),
            Vec::new(),
        ),
    }
}

async fn found_signals(
    inner: &Arc<RouterInner>,
    name: &str,
    transport: u16,
) -> Vec<(String, Message)> {
    inner
        .names
        .lock()
        .await
        .matching_finders(name)
        .into_iter()
        .map(|(finder, prefix)| {
            (
                finder.clone(),
                discovery_signal(
                    inner.forward_serial(),
                    "FoundAdvertisedName",
                    name,
                    transport,
                    &prefix,
                    &finder,
                ),
            )
        })
        .collect()
}

async fn lost_signals(
    inner: &Arc<RouterInner>,
    name: &str,
    transport: u16,
) -> Vec<(String, Message)> {
    inner
        .names
        .lock()
        .await
        .matching_finders(name)
        .into_iter()
        .map(|(finder, prefix)| {
            (
                finder.clone(),
                discovery_signal(
                    inner.forward_serial(),
                    "LostAdvertisedName",
                    name,
                    transport,
                    &prefix,
                    &finder,
                ),
            )
        })
        .collect()
}

pub(crate) fn discovery_signal(
    serial: u32,
    member: &str,
    name: &str,
    transport: u16,
    prefix: &str,
    destination: &str,
) -> Message {
    Message {
        endian: Endian::Little,
        message_type: MessageType::Signal,
        flags: 0,
        version: 1,
        serial,
        fields: vec![
            HeaderField::Path("/org/alljoyn/Bus".to_owned()),
            HeaderField::Interface(ALLJOYN_BUS_SERVICE.to_owned()),
            HeaderField::Member(member.to_owned()),
            HeaderField::Destination(destination.to_owned()),
            HeaderField::Signature("sqs".to_owned()),
        ],
        body: encode_ok(
            "sqs",
            &[
                string_value(name),
                Value::UInt16(transport),
                string_value(prefix),
            ],
        ),
    }
}

pub(crate) async fn send_unknown_destination_error(
    inner: &Arc<RouterInner>,
    source: &str,
    request: &Message,
    destination: &str,
) {
    let error = error_reply(
        source,
        request,
        "org.freedesktop.DBus.Error.ServiceUnknown",
        &format!("destination {destination} is not connected to the router"),
    );
    send_to_client(inner, source, error).await;
}

pub(crate) async fn send_to_client(
    inner: &Arc<RouterInner>,
    unique_name: &str,
    message: Message,
) -> bool {
    let outbound = inner.clients.lock().await.get(unique_name).cloned();
    match outbound {
        Some(sender) => sender.send(message).await.is_ok(),
        None => false,
    }
}

fn method_return(source: &str, request: &Message, signature: &str, body: Vec<u8>) -> Message {
    let mut fields = vec![
        HeaderField::ReplySerial(request.serial),
        HeaderField::Destination(source.to_owned()),
    ];
    fields.push(HeaderField::Signature(signature.to_owned()));
    Message {
        endian: Endian::Little,
        message_type: MessageType::MethodReturn,
        flags: 0,
        version: 1,
        serial: 0,
        fields,
        body,
    }
}

fn error_reply(source: &str, request: &Message, error_name: &str, text: &str) -> Message {
    let fields = vec![
        HeaderField::ReplySerial(request.serial),
        HeaderField::Destination(source.to_owned()),
        HeaderField::ErrorName(error_name.to_owned()),
        HeaderField::Signature("s".to_owned()),
    ];
    Message {
        endian: Endian::Little,
        message_type: MessageType::Error,
        flags: 0,
        version: 1,
        serial: 0,
        fields,
        body: encode_ok("s", &[string_value(text)]),
    }
}

fn invalid_args(source: &str, request: &Message) -> Message {
    error_reply(
        source,
        request,
        "org.freedesktop.DBus.Error.InvalidArgs",
        "arguments do not match the expected signature",
    )
}

fn decode_args(source: &str, request: &Message) -> Result<Vec<Value>, Message> {
    request
        .decode_body()
        .map_err(|_| invalid_args(source, request))
}

fn header_string(message: &Message, code: u8) -> Option<String> {
    message.fields.iter().find_map(|field| match field {
        HeaderField::Path(value) if code == 1 => Some(value.clone()),
        HeaderField::Interface(value) if code == 2 => Some(value.clone()),
        HeaderField::Member(value) if code == 3 => Some(value.clone()),
        _ => None,
    })
}

fn string_value(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn encode_ok(signature: &str, values: &[Value]) -> Vec<u8> {
    encode_body(Endian::Little, signature, values).expect("static router reply signatures encode")
}

fn string_body(value: &str) -> Vec<u8> {
    encode_ok("s", &[string_value(value)])
}

fn u32_body(value: u32) -> Vec<u8> {
    encode_ok("u", &[Value::UInt32(value)])
}
