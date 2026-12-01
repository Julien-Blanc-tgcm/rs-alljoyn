//! Handlers for the standard bus service interfaces
//! (`org.freedesktop.DBus` and `org.alljoyn.Bus`) addressed to the router
//! itself: well-known names, advertisements and discovery.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::timeout;

use alljoyn_wire::{encode_body, Endian, HeaderField, Message, MessageType, SignatureType, Value};

use crate::matches::MatchRule;
use crate::names::{
    is_valid_well_known_name, AdvertiseOutcome, CANCEL_FIND_FAILED, FIND_ALREADY_DISCOVERING,
    FIND_SUCCESS, RELEASE_NOT_OWNER, RELEASE_RELEASED, REQUEST_PRIMARY_OWNER,
};
use crate::{trace, RouterInner, ALLJOYN_BUS_SERVICE, DBUS_PEER_SERVICE, DBUS_SERVICE};

/// How long the router waits for the host's `AcceptSession` answer before
/// rejecting the join.
const ACCEPT_SESSION_TIMEOUT: Duration = Duration::from_secs(5);
/// `SessionLost` reason reported to remaining members when a session ends.
pub(crate) const SESSION_LOST_REASON_SESSION_END: u32 = 1;

/// `org.alljoyn.Bus.Ping` replies: the name resolves to a connected client.
const PING_REPLY_SUCCESS: u32 = 1;
/// `org.alljoyn.Bus.Ping` replies: the name is unknown to the router.
const PING_REPLY_UNKNOWN_NAME: u32 = 4;
/// `org.alljoyn.Bus.Ping` replies: the name resolves but its owner is no
/// longer connected to the router.
const PING_REPLY_UNREACHABLE: u32 = 6;

/// Handles a method call addressed to one of the router's own services and
/// sends the reply, then any discovery or replayed signals produced as a side
/// effect, to their destinations.
///
/// Every reply carries a router-allocated serial: clients reject messages
/// with serial 0.
pub(crate) async fn dispatch_bus_call(inner: &Arc<RouterInner>, source: &str, request: Message) {
    let (mut response, announcements) = build_response(inner, source, &request).await;
    response.serial = inner.forward_serial();
    send_to_client(inner, source, response).await;
    for (destination, signal) in announcements {
        send_to_client(inner, &destination, signal).await;
    }
}

/// Builds the reply for a call to a router service.
///
/// Returns the reply message plus extra messages to deliver (discovery
/// signals, replayed sessionless signals), each paired with the unique name
/// of its destination client. Handlers return errors with the standard
/// `org.freedesktop.DBus.Error.*` names so clients can classify them.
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
            if disposition == REQUEST_PRIMARY_OWNER && !inner.is_relay_name(source).await {
                let _ = inner
                    .sync_events
                    .send(crate::relay::SyncEvent::NameChanged {
                        name: name.clone(),
                        old_owner: String::new(),
                        new_owner: source.to_owned(),
                    });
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
            let (disposition, lost, promoted) =
                if name == DBUS_SERVICE || name == ALLJOYN_BUS_SERVICE {
                    (RELEASE_NOT_OWNER, None, None)
                } else {
                    inner.names.lock().await.release(name, source)
                };
            let mut announcements = Vec::new();
            if let Some(transport) = lost {
                announcements.extend(lost_signals(inner, name, transport).await);
            }
            if disposition == RELEASE_RELEASED && !inner.is_relay_name(source).await {
                let _ = inner
                    .sync_events
                    .send(crate::relay::SyncEvent::NameChanged {
                        name: name.clone(),
                        old_owner: source.to_owned(),
                        new_owner: promoted.unwrap_or_default(),
                    });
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
        (DBUS_SERVICE, "AddMatch") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(rule)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let Some(parsed) = MatchRule::parse(rule) else {
                return (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &format!("invalid match rule {rule}"),
                    ),
                    Vec::new(),
                );
            };
            inner
                .rules
                .lock()
                .await
                .entry(source.to_owned())
                .or_default()
                .push(parsed.clone());
            if !inner.is_relay_name(source).await {
                let _ = inner.sync_events.send(crate::relay::SyncEvent::RuleAdded {
                    rule: parsed.raw().to_owned(),
                    source: source.to_owned(),
                });
            }
            crate::discovery::ensure_interest_links(inner).await;
            let mut announcements = Vec::new();
            if parsed.wants_sessionless() {
                let cache = inner.sessionless_cache.lock().await;
                for cached in cache.iter() {
                    if parsed.matches_signal(cached, true) {
                        announcements.push((source.to_owned(), cached.clone()));
                    }
                }
            }
            (
                method_return(source, request, "", Vec::new()),
                announcements,
            )
        }
        (DBUS_SERVICE, "RemoveMatch") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(rule)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let Some(parsed) = MatchRule::parse(rule) else {
                return (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.InvalidArgs",
                        &format!("invalid match rule {rule}"),
                    ),
                    Vec::new(),
                );
            };
            let mut rules = inner.rules.lock().await;
            let removed = if let Some(entries) = rules.get_mut(source) {
                if let Some(position) = entries.iter().position(|entry| *entry == parsed) {
                    entries.remove(position);
                    if entries.is_empty() {
                        rules.remove(source);
                    }
                    true
                } else {
                    false
                }
            } else {
                false
            };
            drop(rules);
            if removed {
                if !inner.is_relay_name(source).await {
                    let _ = inner
                        .sync_events
                        .send(crate::relay::SyncEvent::RuleRemoved {
                            rule: rule.clone(),
                            source: source.to_owned(),
                        });
                }
                (method_return(source, request, "", Vec::new()), Vec::new())
            } else {
                (
                    error_reply(
                        source,
                        request,
                        "org.freedesktop.DBus.Error.MatchRuleNotFound",
                        &format!("match rule {rule} is not registered"),
                    ),
                    Vec::new(),
                )
            }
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
            // The reference `AllJoynObj::FindAdvertisedName` appends the name
            // service wildcard to the requested string before storing or
            // forwarding it, so an empty request discovers every name and a
            // prefix discovers everything under it.
            let pattern = crate::discovery::discovery_pattern(prefix);
            let already_discovering = inner.names.lock().await.find(&pattern, source);
            if already_discovering {
                return (
                    method_return(source, request, "u", u32_body(FIND_ALREADY_DISCOVERING)),
                    Vec::new(),
                );
            }
            crate::discovery::send_find(inner, &pattern).await;
            crate::discovery::ensure_interest_links(inner).await;
            let matches = inner
                .names
                .lock()
                .await
                .advertised_matching_prefix(&pattern);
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
                            &pattern,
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
        (ALLJOYN_BUS_SERVICE, "BindSessionPort") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::UInt16(port), options] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let multipoint = decode_multipoint(options);
            let reply = match inner
                .sessions
                .lock()
                .await
                .bind_port(source, *port, multipoint)
            {
                Ok(bound) => {
                    let body = encode_ok(
                        "uq",
                        &[
                            Value::UInt32(crate::sessions::DISPOSITION_OK),
                            Value::UInt16(bound),
                        ],
                    );
                    method_return(source, request, "uq", body)
                }
                Err(()) => {
                    let body = encode_ok("uq", &[Value::UInt32(2), Value::UInt16(0)]);
                    method_return(source, request, "uq", body)
                }
            };
            (reply, Vec::new())
        }
        (ALLJOYN_BUS_SERVICE, "UnbindSessionPort") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::UInt16(port)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let unbound = inner.sessions.lock().await.unbind_port(source, *port);
            let disposition = if unbound {
                crate::sessions::DISPOSITION_OK
            } else {
                crate::sessions::DISPOSITION_FAILED
            };
            (
                method_return(source, request, "u", u32_body(disposition)),
                Vec::new(),
            )
        }
        (ALLJOYN_BUS_SERVICE, "JoinSession") => join_session(inner, source, request).await,
        (ALLJOYN_BUS_SERVICE, "LeaveSession") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::UInt32(session_id)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let Some(destroyed) = inner.sessions.lock().await.leave(*session_id, source) else {
                return (method_return(source, request, "u", u32_body(2)), Vec::new());
            };
            let mirrored = inner
                .remote_sessions
                .lock()
                .await
                .remote_of_local(*session_id);
            if let Some((link_id, remote_id)) = &mirrored {
                crate::relay::send_detach_session(inner, link_id, *remote_id, source).await;
            }
            if !destroyed.is_empty() {
                inner.remote_sessions.lock().await.remove_local(*session_id);
            }
            let mut announcements = Vec::new();
            for (member, id) in destroyed {
                if member == source {
                    continue;
                }
                if inner.is_relay_name(&member).await {
                    if mirrored.is_none() {
                        let owner_link = inner.relays.lock().await.manages(&member);
                        if let Some(link_id) = owner_link {
                            crate::relay::send_session_lost_to_link(
                                inner,
                                &link_id,
                                id,
                                &member,
                                SESSION_LOST_REASON_SESSION_END,
                            )
                            .await;
                        }
                    }
                    continue;
                }
                announcements.push((
                    member,
                    session_lost_signal(
                        inner.forward_serial(),
                        id,
                        SESSION_LOST_REASON_SESSION_END,
                    ),
                ));
            }
            (
                method_return(
                    source,
                    request,
                    "u",
                    u32_body(crate::sessions::DISPOSITION_OK),
                ),
                announcements,
            )
        }
        (ALLJOYN_BUS_SERVICE, "Ping") => {
            let args = match decode_args(source, request) {
                Ok(args) => args,
                Err(response) => return (response, Vec::new()),
            };
            let [Value::String(name), Value::UInt32(_timeout)] = args.as_slice() else {
                return (invalid_args(source, request), Vec::new());
            };
            let reply = ping_name(inner, name).await;
            (
                method_return(source, request, "u", u32_body(reply)),
                Vec::new(),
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
            let pattern = crate::discovery::discovery_pattern(prefix);
            let cancelled = inner.names.lock().await.cancel_find(&pattern, source);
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
        (DBUS_PEER_SERVICE, "Ping") => (method_return(source, request, "", Vec::new()), Vec::new()),
        (DBUS_PEER_SERVICE, "GetMachineId") => (
            method_return(source, request, "s", string_body(&inner.guid)),
            Vec::new(),
        ),
        _ => {
            trace::warn!("no handler for bus service call to {interface}.{member} from {source}");
            (
                error_reply(
                    source,
                    request,
                    "org.freedesktop.DBus.Error.UnknownMethod",
                    &format!("interface {interface} has no member {member}"),
                ),
                Vec::new(),
            )
        }
    }
}

/// Answers an `org.alljoyn.Bus.Ping` call for a unique or well-known name.
///
/// The check is presence-only: a name that resolves to a client still
/// connected to the router is reported as reachable even if that client
/// never answers application-level traffic. The timeout argument of the
/// `su` signature is accepted for wire compatibility but the router answers
/// immediately from its connection state.
async fn ping_name(inner: &Arc<RouterInner>, name: &str) -> u32 {
    if name == DBUS_SERVICE || name == ALLJOYN_BUS_SERVICE {
        return PING_REPLY_SUCCESS;
    }
    let owner = if name.starts_with(':') {
        Some(name.to_owned())
    } else {
        inner.names.lock().await.owner(name).map(str::to_owned)
    };
    match owner {
        None => PING_REPLY_UNKNOWN_NAME,
        Some(owner) => {
            let connected = inner.clients.lock().await.contains_key(&owner);
            if connected {
                PING_REPLY_SUCCESS
            } else {
                PING_REPLY_UNREACHABLE
            }
        }
    }
}

/// Builds one `FoundAdvertisedName` signal per discovery subscription
/// matching `name`.
pub(crate) async fn found_signals(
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

/// Builds one `LostAdvertisedName` signal per discovery subscription
/// matching `name`; used when an advertisement is withdrawn or its owner
/// disconnects.
pub(crate) async fn lost_signals(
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

/// Builds a `FoundAdvertisedName` or `LostAdvertisedName` signal
/// (signature `sqs`: name, transport, matched prefix) addressed to one finder.
/// JoinSession reply with a failure disposition and an empty options array.
pub(crate) fn join_failed_reply(source: &str, request: &Message, disposition: u32) -> Message {
    trace::warn!("join request from {source} failed with disposition {disposition}");
    method_return(
        source,
        request,
        "uua{sv}",
        encode_ok(
            "uua{sv}",
            &[
                Value::UInt32(disposition),
                Value::UInt32(0),
                empty_options(),
            ],
        ),
    )
}

/// JoinSession reply for an accepted join: disposition 1, the session id and
/// the options joined (always empty here).
pub(crate) fn join_success_reply(source: &str, request: &Message, session_id: u32) -> Message {
    method_return(
        source,
        request,
        "uua{sv}",
        encode_ok(
            "uua{sv}",
            &[
                Value::UInt32(crate::sessions::DISPOSITION_OK),
                Value::UInt32(session_id),
                empty_options(),
            ],
        ),
    )
}

pub(crate) fn empty_options() -> Value {
    Value::Array {
        element_type: SignatureType::DictEntry(
            Box::new(SignatureType::String),
            Box::new(SignatureType::Variant),
        ),
        values: Vec::new(),
    }
}

/// Whether a session-options dictionary requests a multipoint session
/// (`multi='b'` entry); unknown or absent entries default to `false`.
fn decode_multipoint(options: &Value) -> bool {
    let Value::Array { values, .. } = options else {
        return false;
    };
    values.iter().any(|entry| match entry {
        Value::DictEntry(key, value) => {
            key.as_ref() == &Value::String("multi".to_owned())
                && matches!(
                    value.as_ref(),
                    Value::Variant { value, .. } if matches!(value.as_ref(), Value::Boolean(true))
                )
        }
        _ => false,
    })
}

/// Builds a `SessionLostWithReason` bus signal (signature `uu`) for one
/// former session member.
pub(crate) fn session_lost_signal(serial: u32, session_id: u32, reason: u32) -> Message {
    Message {
        endian: Endian::Little,
        message_type: MessageType::Signal,
        flags: 0,
        version: 1,
        serial,
        fields: vec![
            HeaderField::Path("/org/alljoyn/Bus".to_owned()),
            HeaderField::Interface(ALLJOYN_BUS_SERVICE.to_owned()),
            HeaderField::Member("SessionLostWithReason".to_owned()),
            HeaderField::Signature("uu".to_owned()),
        ],
        body: encode_ok("uu", &[Value::UInt32(session_id), Value::UInt32(reason)]),
    }
}

/// Asks the host of a freshly created session whether it accepts the joiner,
/// through the `org.alljoyn.Bus.Peer.Session.AcceptSession` call. Returns
/// whether the host accepted before the timeout.
pub(crate) async fn consult_accept_session(
    inner: &Arc<RouterInner>,
    host_unique: &str,
    session_id: u32,
    port: u16,
    joiner: &str,
    options: &Value,
) -> bool {
    let accept_serial = inner.forward_serial();
    let (accept_reply, accept_reply_rx) = tokio::sync::oneshot::channel();
    inner
        .pending_accepts
        .lock()
        .await
        .insert((host_unique.to_owned(), accept_serial), accept_reply);
    let accept_call = Message {
        endian: Endian::Little,
        message_type: MessageType::MethodCall,
        flags: 0,
        version: 1,
        serial: accept_serial,
        fields: vec![
            HeaderField::Path("/org/alljoyn/Bus/Peer".to_owned()),
            HeaderField::Interface("org.alljoyn.Bus.Peer.Session".to_owned()),
            HeaderField::Member("AcceptSession".to_owned()),
            HeaderField::Sender(ALLJOYN_BUS_SERVICE.to_owned()),
            HeaderField::Destination(host_unique.to_owned()),
            HeaderField::Signature("qusa{sv}".to_owned()),
        ],
        body: encode_ok(
            "qusa{sv}",
            &[
                Value::UInt16(port),
                Value::UInt32(session_id),
                string_value(joiner),
                options.clone(),
            ],
        ),
    };
    if !send_to_client(inner, host_unique, accept_call).await {
        inner
            .pending_accepts
            .lock()
            .await
            .remove(&(host_unique.to_owned(), accept_serial));
        return false;
    }
    let accepted = match timeout(ACCEPT_SESSION_TIMEOUT, accept_reply_rx).await {
        Ok(Ok(accepted)) => {
            trace::debug!("AcceptSession for session {session_id}: {accepted}");
            accepted
        }
        _ => {
            trace::warn!("AcceptSession for session {session_id} timed out or failed");
            false
        }
    };
    inner
        .pending_accepts
        .lock()
        .await
        .remove(&(host_unique.to_owned(), accept_serial));
    accepted
}

/// Performs the full join flow: resolve the host, check the bound port, ask
/// the host through `org.alljoyn.Bus.Peer.Session.AcceptSession`, then create
/// the session, reply to the joiner and signal `SessionJoined` to the host.
async fn join_session(
    inner: &Arc<RouterInner>,
    source: &str,
    request: &Message,
) -> (Message, Vec<(String, Message)>) {
    let args = match decode_args(source, request) {
        Ok(args) => args,
        Err(response) => return (response, Vec::new()),
    };
    let [Value::String(host), Value::UInt16(port), options] = args.as_slice() else {
        return (invalid_args(source, request), Vec::new());
    };
    let Some(host_unique) = crate::resolve_destination(inner, host).await else {
        return crate::discovery::join_discovered(inner, source, request, host, *port, options)
            .await;
    };
    let relay_link = inner.relays.lock().await.manages(&host_unique);
    if let Some(link_id) = relay_link {
        return crate::relay::join_remote(inner, &link_id, source, request, host, *port, options)
            .await;
    }
    let Some(_multipoint) = inner.sessions.lock().await.can_join(&host_unique, *port) else {
        return (
            join_failed_reply(source, request, crate::sessions::DISPOSITION_NO_SESSION),
            Vec::new(),
        );
    };
    let session_id = inner
        .sessions
        .lock()
        .await
        .create_session(&host_unique, *port);
    if !consult_accept_session(inner, &host_unique, session_id, *port, source, options).await {
        inner.sessions.lock().await.abandon(session_id);
        return (
            join_failed_reply(source, request, crate::sessions::DISPOSITION_REJECTED),
            Vec::new(),
        );
    }
    if !inner.sessions.lock().await.add_joiner(session_id, source) {
        return (
            join_failed_reply(source, request, crate::sessions::DISPOSITION_FAILED),
            Vec::new(),
        );
    }
    let joined = Message {
        endian: Endian::Little,
        message_type: MessageType::Signal,
        flags: 0,
        version: 1,
        serial: inner.forward_serial(),
        fields: vec![
            HeaderField::Path("/org/alljoyn/Bus/Peer".to_owned()),
            HeaderField::Interface("org.alljoyn.Bus.Peer.Session".to_owned()),
            HeaderField::Member("SessionJoined".to_owned()),
            HeaderField::Destination(host_unique.clone()),
            HeaderField::Signature("qus".to_owned()),
        ],
        body: encode_ok(
            "qus",
            &[
                Value::UInt16(*port),
                Value::UInt32(session_id),
                string_value(source),
            ],
        ),
    };
    trace::info!(
        "session {session_id} created for joiner {source} on host {host_unique} port {port}"
    );
    (
        join_success_reply(source, request, session_id),
        vec![(host_unique, joined)],
    )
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
                string_value(crate::discovery::strip_wildcard(prefix)),
            ],
        ),
    }
}

/// Replies to a method call whose destination resolves to no client with a
/// `ServiceUnknown` error, mirroring D-Bus behaviour.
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

/// Delivers a message to a connected client by unique name. Returns `false`
/// when the client is unknown or its outbound queue is closed.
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

/// Builds a method-return reply for `request`; the serial is assigned later
/// by the caller with `RouterInner::forward_serial`.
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

/// Builds an error reply with the D-Bus `s` body convention (one description
/// string).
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

/// Standard `InvalidArgs` error for calls whose body does not decode.
fn invalid_args(source: &str, request: &Message) -> Message {
    error_reply(
        source,
        request,
        "org.freedesktop.DBus.Error.InvalidArgs",
        "arguments do not match the expected signature",
    )
}

/// Decodes the call body, converting a decode failure into an `InvalidArgs`
/// error reply.
fn decode_args(source: &str, request: &Message) -> Result<Vec<Value>, Message> {
    request
        .decode_body()
        .map_err(|_| invalid_args(source, request))
}

/// Reads a string-valued header field (path, interface or member).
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

/// Encodes a body that must always succeed; panics on a bug, not on client
/// input.
fn encode_ok(signature: &str, values: &[Value]) -> Vec<u8> {
    encode_body(Endian::Little, signature, values).expect("static router reply signatures encode")
}

fn string_body(value: &str) -> Vec<u8> {
    encode_ok("s", &[string_value(value)])
}

fn u32_body(value: u32) -> Vec<u8> {
    encode_ok("u", &[Value::UInt32(value)])
}
