//! AllJoyn TCP message router, developed incrementally.
//!
//! The current implementation is the former MVP router: TCP authentication
//! (`ANONYMOUS`), D-Bus/AllJoyn hello exchanges, unique name attribution and
//! unicast/broadcast message routing. Well-known names, match rules, sessions
//! and bus-to-bus relaying are planned next.

use std::{
    collections::HashMap,
    fmt, io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, ToSocketAddrs},
    sync::{broadcast, mpsc, Mutex},
    task::JoinHandle,
};

use alljoyn_wire::{
    auth::{is_guid, read_auth_line},
    read_message, DecodeError, EncodeError, Endian, HeaderField, Message, MessageType, Value,
};

const ALLJOYN_PROTOCOL_VERSION: u32 = 12;
const MAX_CLIENTS: usize = 1024;
const CLIENT_OUTBOUND_CAPACITY: usize = 64;

#[derive(Debug)]
pub enum RouterError {
    Io(io::Error),
    Task(String),
    Decode(DecodeError),
    Encode(EncodeError),
    InvalidHandshake(&'static str),
    Authentication(String),
    InvalidHello(&'static str),
    UnknownDestination(String),
    UnsupportedMessage(MessageType),
}

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::Task(error) => write!(f, "router client task failed: {error}"),
            Self::Decode(error) => error.fmt(f),
            Self::Encode(error) => error.fmt(f),
            Self::InvalidHandshake(reason) => write!(f, "invalid client handshake: {reason}"),
            Self::Authentication(reason) => write!(f, "client authentication failed: {reason}"),
            Self::InvalidHello(reason) => write!(f, "invalid client Hello message: {reason}"),
            Self::UnknownDestination(name) => write!(f, "no client owns destination {name}"),
            Self::UnsupportedMessage(message_type) => {
                write!(f, "router does not support {message_type:?} messages yet")
            }
        }
    }
}

impl std::error::Error for RouterError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::Encode(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for RouterError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<DecodeError> for RouterError {
    fn from(error: DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<EncodeError> for RouterError {
    fn from(error: EncodeError) -> Self {
        Self::Encode(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouterEvent {
    ClientConnected { unique_name: String },
    ClientDisconnected { unique_name: String },
    ConnectionError { reason: String },
}

struct RouterInner {
    guid: String,
    unique_prefix: String,
    next_unique_id: AtomicU32,
    next_forward_serial: AtomicU32,
    clients: Mutex<HashMap<String, mpsc::Sender<Message>>>,
    routes: Mutex<HashMap<(String, u32), (String, u32)>>,
    events: broadcast::Sender<RouterEvent>,
}

/// Minimal AllJoyn TCP router for anonymous clients and unicast message routing.
///
/// It implements TCP authentication and D-Bus/BusHello exchanges, and routes
/// method calls, replies, errors and explicitly addressed signals by unique name.
pub struct Router {
    listener: TcpListener,
    inner: Arc<RouterInner>,
}

impl Router {
    pub async fn bind<A>(address: A) -> Result<Self, RouterError>
    where
        A: ToSocketAddrs,
    {
        let listener = TcpListener::bind(address).await?;
        let guid = uuid::Uuid::new_v4().simple().to_string();
        let (events, _) = broadcast::channel(128);
        Ok(Self {
            listener,
            inner: Arc::new(RouterInner {
                unique_prefix: format!(":{:.8}.", guid),
                guid,
                next_unique_id: AtomicU32::new(0),
                next_forward_serial: AtomicU32::new(0),
                clients: Mutex::new(HashMap::new()),
                routes: Mutex::new(HashMap::new()),
                events,
            }),
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr, RouterError> {
        self.listener.local_addr().map_err(RouterError::Io)
    }

    pub fn global_guid(&self) -> &str {
        &self.inner.guid
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RouterEvent> {
        self.inner.events.subscribe()
    }

    pub async fn run(self) -> Result<(), RouterError> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let inner = Arc::clone(&self.inner);
            tokio::spawn(async move {
                if let Err(error) = serve_client(stream, inner.clone()).await {
                    let _ = inner.events.send(RouterEvent::ConnectionError {
                        reason: error.to_string(),
                    });
                }
            });
        }
    }
}

impl RouterInner {
    fn unique_name(&self) -> String {
        let id = self
            .next_unique_id
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        format!("{}{id}", self.unique_prefix)
    }

    fn forward_serial(&self) -> u32 {
        loop {
            let serial = self
                .next_forward_serial
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            if serial != 0 {
                return serial;
            }
        }
    }
}

async fn serve_client<S>(mut stream: S, inner: Arc<RouterInner>) -> Result<(), RouterError>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let authenticated_guid = authenticate_client(&mut stream, &inner.guid).await?;
    let hello = read_message(&mut stream).await?;
    let hello_type = parse_hello(&hello)?;
    if let HelloType::BusToBus {
        client_guid,
        protocol_version,
    } = &hello_type
    {
        if client_guid != &authenticated_guid {
            return Err(RouterError::InvalidHello(
                "BusHello GUID does not match the authenticated GUID",
            ));
        }
        if *protocol_version != ALLJOYN_PROTOCOL_VERSION {
            return Err(RouterError::InvalidHello(
                "unsupported AllJoyn protocol version",
            ));
        }
    }

    let unique_name = inner.unique_name();
    let outbound = {
        let mut clients = inner.clients.lock().await;
        if clients.len() >= MAX_CLIENTS {
            return Err(RouterError::InvalidHandshake("router is at capacity"));
        }
        let (sender, receiver) = mpsc::channel(CLIENT_OUTBOUND_CAPACITY);
        clients.insert(unique_name.clone(), sender);
        receiver
    };

    let reply = hello_reply(&hello, &unique_name, &inner.guid, &hello_type);
    if let Err(error) = stream.write_all(&reply.encode()?).await {
        inner.clients.lock().await.remove(&unique_name);
        return Err(RouterError::Io(error));
    }
    let _ = inner.events.send(RouterEvent::ClientConnected {
        unique_name: unique_name.clone(),
    });

    let (reader, writer) = tokio::io::split(stream);
    let writer_task = tokio::spawn(client_writer(writer, outbound));
    let result = client_reader(reader, &inner, &unique_name, writer_task).await;
    inner.clients.lock().await.remove(&unique_name);
    inner
        .routes
        .lock()
        .await
        .retain(|(callee, _), (caller, _)| callee != &unique_name && caller != &unique_name);
    let _ = inner
        .events
        .send(RouterEvent::ClientDisconnected { unique_name });
    result
}

async fn authenticate_client<S>(stream: &mut S, router_guid: &str) -> Result<String, RouterError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if stream.read_u8().await? != 0 {
        return Err(RouterError::InvalidHandshake("first byte must be NUL"));
    }
    let auth_line = read_auth_line(stream)
        .await
        .map_err(|error| RouterError::Authentication(error.to_string()))?;
    if auth_line != "AUTH ANONYMOUS" {
        return Err(RouterError::InvalidHandshake(
            "only AUTH ANONYMOUS is supported",
        ));
    }
    stream
        .write_all(format!("OK {router_guid}\r\n").as_bytes())
        .await?;
    let begin_line = read_auth_line(stream)
        .await
        .map_err(|error| RouterError::Authentication(error.to_string()))?;
    let Some(client_guid) = begin_line.strip_prefix("BEGIN ") else {
        return Err(RouterError::InvalidHandshake(
            "expected BEGIN with client GUID",
        ));
    };
    if !is_guid(client_guid) {
        return Err(RouterError::InvalidHandshake("invalid client GUID"));
    }
    Ok(client_guid.to_owned())
}

enum HelloType {
    Dbus,
    BusToBus {
        client_guid: String,
        protocol_version: u32,
    },
}

fn parse_hello(message: &Message) -> Result<HelloType, RouterError> {
    let matches_field = |code: u8, value: &str| {
        message.fields.iter().any(|field| match (code, field) {
            (1, HeaderField::Path(found))
            | (2, HeaderField::Interface(found))
            | (3, HeaderField::Member(found))
            | (6, HeaderField::Destination(found))
            | (8, HeaderField::Signature(found)) => found == value,
            _ => false,
        })
    };
    if message.message_type == MessageType::MethodCall
        && matches_field(1, "/org/freedesktop/DBus")
        && matches_field(2, "org.freedesktop.DBus")
        && matches_field(3, "Hello")
        && matches_field(6, "org.freedesktop.DBus")
        && message.body.is_empty()
        && message.fields.iter().all(
            |field| !matches!(field, HeaderField::Signature(signature) if !signature.is_empty()),
        )
    {
        return Ok(HelloType::Dbus);
    }
    if message.message_type != MessageType::MethodCall
        || !matches_field(1, "/org/alljoyn/Bus")
        || !matches_field(2, "org.alljoyn.Bus")
        || !matches_field(3, "BusHello")
        || !matches_field(6, "org.alljoyn.Bus")
        || !matches_field(8, "su")
    {
        return Err(RouterError::InvalidHello(
            "expected org.freedesktop.DBus.Hello or org.alljoyn.Bus.BusHello",
        ));
    }
    let args = message.decode_body()?;
    let [Value::String(guid), Value::UInt32(version)] = args.as_slice() else {
        return Err(RouterError::InvalidHello(
            "expected string GUID and uint32 protocol version",
        ));
    };
    if !is_guid(guid) {
        return Err(RouterError::InvalidHello("invalid client GUID"));
    }
    Ok(HelloType::BusToBus {
        client_guid: guid.clone(),
        protocol_version: *version & 0x3fff_ffff,
    })
}

fn hello_reply(
    request: &Message,
    unique_name: &str,
    router_guid: &str,
    hello_type: &HelloType,
) -> Message {
    let mut body = Vec::with_capacity(unique_name.len() + router_guid.len() + 16);
    let signature = match hello_type {
        HelloType::Dbus => {
            encode_string_unpadded(&mut body, unique_name);
            "s"
        }
        HelloType::BusToBus { .. } => {
            encode_string(&mut body, unique_name);
            encode_string(&mut body, router_guid);
            body.extend_from_slice(&ALLJOYN_PROTOCOL_VERSION.to_le_bytes());
            "ssu"
        }
    };
    Message {
        endian: Endian::Little,
        message_type: MessageType::MethodReturn,
        flags: 0,
        version: 1,
        serial: 1,
        fields: vec![
            HeaderField::ReplySerial(request.serial),
            HeaderField::Destination(unique_name.to_owned()),
            HeaderField::Signature(signature.to_owned()),
        ],
        body,
    }
}

fn encode_string_unpadded(body: &mut Vec<u8>, value: &str) {
    body.extend_from_slice(&(value.len() as u32).to_le_bytes());
    body.extend_from_slice(value.as_bytes());
    body.push(0);
}

fn encode_string(body: &mut Vec<u8>, value: &str) {
    encode_string_unpadded(body, value);
    body.resize((body.len() + 3) & !3, 0);
}

async fn client_writer<W>(
    mut writer: W,
    mut outbound: mpsc::Receiver<Message>,
) -> Result<(), RouterError>
where
    W: AsyncWrite + Unpin,
{
    while let Some(message) = outbound.recv().await {
        let bytes = message.encode()?;
        writer.write_all(&bytes).await?;
    }
    Ok(())
}

async fn client_reader<R>(
    mut reader: R,
    inner: &Arc<RouterInner>,
    client_name: &str,
    mut writer_task: JoinHandle<Result<(), RouterError>>,
) -> Result<(), RouterError>
where
    R: AsyncRead + Unpin,
{
    loop {
        tokio::select! {
            message = read_message(&mut reader) => {
                match message {
                    Ok(message) => route_message(inner, client_name, message).await?,
                    Err(DecodeError::Io(error)) if error.kind() == io::ErrorKind::UnexpectedEof => {
                        return Ok(());
                    }
                    Err(error) => return Err(RouterError::Decode(error)),
                }
            }
            writer_result = &mut writer_task => {
                return writer_result
                    .map_err(|error| RouterError::Task(error.to_string()))?;
            }
        }
    }
}

async fn route_message(
    inner: &Arc<RouterInner>,
    source: &str,
    mut message: Message,
) -> Result<(), RouterError> {
    match message.message_type {
        MessageType::MethodCall => {
            let destination = message.fields.iter().find_map(|field| match field {
                HeaderField::Destination(name) => Some(name.clone()),
                _ => None,
            });
            let Some(destination) = destination else {
                return Err(RouterError::InvalidHello("method call has no destination"));
            };
            let serial = message.serial;
            let no_reply = message.flags & 0x01 != 0;
            let outbound = {
                let clients = inner.clients.lock().await;
                clients.get(&destination).cloned()
            }
            .ok_or_else(|| RouterError::UnknownDestination(destination.clone()))?;
            let forwarded_serial = inner.forward_serial();
            if !no_reply {
                inner.routes.lock().await.insert(
                    (destination.clone(), forwarded_serial),
                    (source.to_owned(), serial),
                );
            }
            message.serial = forwarded_serial;
            set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
            if outbound.send(message).await.is_err() {
                if !no_reply {
                    inner
                        .routes
                        .lock()
                        .await
                        .remove(&(destination, forwarded_serial));
                }
                return Err(RouterError::InvalidHandshake(
                    "destination connection closed",
                ));
            }
        }
        MessageType::MethodReturn | MessageType::Error => {
            let reply_serial = message.fields.iter().find_map(|field| match field {
                HeaderField::ReplySerial(serial) => Some(*serial),
                _ => None,
            });
            let Some(reply_serial) = reply_serial else {
                return Err(RouterError::InvalidHandshake(
                    "reply has no reply-serial header",
                ));
            };
            let Some((caller, original_serial)) = inner
                .routes
                .lock()
                .await
                .remove(&(source.to_owned(), reply_serial))
            else {
                return Ok(());
            };
            let outbound = {
                let clients = inner.clients.lock().await;
                clients.get(&caller).cloned()
            }
            .ok_or_else(|| RouterError::UnknownDestination(caller.clone()))?;
            set_field(
                &mut message.fields,
                HeaderField::ReplySerial(original_serial),
            );
            set_field(&mut message.fields, HeaderField::Destination(caller));
            set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
            outbound
                .send(message)
                .await
                .map_err(|_| RouterError::InvalidHandshake("caller connection closed"))?;
        }
        MessageType::Signal => {
            let destination = message.fields.iter().find_map(|field| match field {
                HeaderField::Destination(name) => Some(name.clone()),
                _ => None,
            });
            if let Some(destination) = destination {
                let outbound = {
                    let clients = inner.clients.lock().await;
                    clients.get(&destination).cloned()
                }
                .ok_or(RouterError::UnknownDestination(destination))?;
                set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
                outbound
                    .send(message)
                    .await
                    .map_err(|_| RouterError::InvalidHandshake("destination connection closed"))?;
            } else if message.flags & (0x10 | 0x20) != 0 {
                set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
                let recipients = {
                    let clients = inner.clients.lock().await;
                    clients
                        .iter()
                        .filter(|(name, _)| name.as_str() != source)
                        .map(|(_, sender)| sender.clone())
                        .collect::<Vec<_>>()
                };
                for recipient in recipients {
                    let _ = recipient.send(message.clone()).await;
                }
            }
        }
    }
    Ok(())
}

fn set_field(fields: &mut Vec<HeaderField>, field: HeaderField) {
    if let Some(existing) = fields
        .iter_mut()
        .find(|existing| existing.code() == field.code())
    {
        *existing = field;
    } else {
        fields.push(field);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use alljoyn::{BusAttachment, Endian};

    #[tokio::test]
    async fn two_clients_route_a_method_call_and_reply_over_tcp() {
        let router = Router::bind("127.0.0.1:0").await.unwrap();
        let address = router.local_addr().unwrap();
        let router_task = tokio::spawn(router.run());

        let caller = Arc::new(BusAttachment::new());
        let callee = BusAttachment::new();
        caller.connect_tcp(address).await.unwrap();
        callee.connect_tcp(address).await.unwrap();
        let callee_name = callee.unique_name().unwrap();

        let call = Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 0,
            fields: vec![
                HeaderField::Path("/test".to_owned()),
                HeaderField::Interface("org.example.Test".to_owned()),
                HeaderField::Member("Ping".to_owned()),
                HeaderField::Destination(callee_name),
            ],
            body: Vec::new(),
        };
        let caller_task = {
            let caller = Arc::clone(&caller);
            tokio::spawn(async move { caller.call(call).await })
        };

        let forwarded = callee.receive().await.unwrap();
        assert_eq!(forwarded.message_type, MessageType::MethodCall);
        assert_eq!(
            forwarded.field(7),
            Some(&HeaderField::Sender(caller.unique_name().unwrap()))
        );
        let forwarded_serial = forwarded.serial;
        callee
            .send(Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 0,
                fields: vec![HeaderField::ReplySerial(forwarded_serial)],
                body: Vec::new(),
            })
            .await
            .unwrap();

        let reply = caller_task.await.unwrap().unwrap();
        assert_eq!(reply.message_type, MessageType::MethodReturn);
        assert_eq!(reply.field(5), Some(&HeaderField::ReplySerial(2)));

        caller.disconnect().await;
        callee.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }
}
