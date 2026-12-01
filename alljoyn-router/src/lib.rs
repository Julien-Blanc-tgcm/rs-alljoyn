//! AllJoyn TCP message router, developed incrementally.
//!
//! The current implementation covers TCP authentication (`ANONYMOUS`),
//! D-Bus/AllJoyn hello exchanges, unique name attribution, routing by unique
//! and well-known name, the standard `org.freedesktop.DBus` and
//! `org.alljoyn.Bus` name and discovery methods, sessionless/
//! global-broadcast signal flooding, match-rule based signal delivery, a
//! replayable sessionless signal cache, hosted sessions (bind, join with
//! host acceptance, leave, session-scoped signal delivery), bus-to-bus
//! relaying over TCP (see [`relay`]), and discovery of routing nodes on the
//! local network with the version 0 IP name service of the reference
//! implementation (see [`discovery`]), and with its mDNS-based version 2
//! (see [`mdns`]), selectable per version with
//! [`DiscoveryProtocols`].

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt, io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Instant,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, ToSocketAddrs},
    sync::{broadcast, mpsc, oneshot, Mutex},
    task::JoinHandle,
};

use alljoyn_wire::{
    auth::{is_guid, read_auth_line},
    read_message, DecodeError, EncodeError, Endian, HeaderField, Message, MessageType, Value,
};

mod discovery;
mod matches;
mod mdns;
mod names;
mod relay;
mod sessions;
mod standard;
pub mod trace;

pub use discovery::DiscoveryProtocols;
pub use trace::TraceLevel;

const DBUS_SERVICE: &str = "org.freedesktop.DBus";
const DBUS_PEER_SERVICE: &str = "org.freedesktop.DBus.Peer";
const ALLJOYN_BUS_SERVICE: &str = "org.alljoyn.Bus";
const ALLJOYN_DAEMON_SERVICE: &str = "org.alljoyn.Daemon";

const SIGNAL_FLAG_SESSIONLESS: u8 = 0x10;
const SIGNAL_FLAG_GLOBAL_BROADCAST: u8 = 0x20;
const SESSIONLESS_CACHE_CAPACITY: usize = 128;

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

/// Shared router state, guarded by one mutex per table.
///
/// Locks must never be held across a nested `lock().await` on another table
/// within the same expression: bind each guard to a local variable first
/// (temporary guards live until the end of the enclosing expression and
/// deadlock otherwise).
struct RouterInner {
    guid: String,
    unique_prefix: String,
    next_unique_id: AtomicU32,
    next_forward_serial: AtomicU32,
    clients: Mutex<HashMap<String, mpsc::Sender<Message>>>,
    routes: Mutex<HashMap<(String, u32), (String, u32)>>,
    names: Mutex<names::NameTable>,
    rules: Mutex<HashMap<String, Vec<matches::MatchRule>>>,
    sessionless_cache: Mutex<VecDeque<Message>>,
    sessions: Mutex<sessions::SessionTable>,
    pending_accepts: Mutex<HashMap<(String, u32), oneshot::Sender<bool>>>,
    relays: Mutex<relay::RelayTable>,
    remote_sessions: Mutex<relay::RemoteSessions>,
    pending_relay_replies: Mutex<HashMap<(String, u32), oneshot::Sender<Message>>>,
    sync_events: broadcast::Sender<relay::SyncEvent>,
    discovered: Mutex<discovery::DiscoveredPeers>,
    discovery_commands: Mutex<Option<mpsc::Sender<discovery::Command>>>,
    /// Last dial attempt per peer controller name; used to rate-limit the
    /// interest-driven relay link establishment.
    link_attempts: Mutex<HashMap<String, Instant>>,
    events: broadcast::Sender<RouterEvent>,
}

/// AllJoyn TCP router for anonymous clients.
///
/// It implements TCP authentication and D-Bus/BusHello exchanges, routes
/// method calls, replies, errors and explicitly addressed signals by unique or
/// well-known name, answers the standard `org.freedesktop.DBus` and
/// `org.alljoyn.Bus` name, discovery and session methods, delivers signals by
/// match rules, session membership, broadcast flags, and caches sessionless
/// signals to replay them to late subscribers.
pub struct Router {
    listener: TcpListener,
    inner: Arc<RouterInner>,
}

impl Router {
    /// Binds a TCP listener and prepares the router state. Clients are served
    /// by [`Router::run`].
    pub async fn bind<A>(address: A) -> Result<Self, RouterError>
    where
        A: ToSocketAddrs,
    {
        trace::init_from_env();
        let listener = TcpListener::bind(address).await?;
        let guid = uuid::Uuid::new_v4().simple().to_string();
        let (events, _) = broadcast::channel(128);
        Ok(Self {
            listener,
            inner: Arc::new(RouterInner {
                unique_prefix: format!(":{}.", short_guid(&guid)),
                guid,
                next_unique_id: AtomicU32::new(1),
                next_forward_serial: AtomicU32::new(0),
                clients: Mutex::new(HashMap::new()),
                routes: Mutex::new(HashMap::new()),
                names: Mutex::new(names::NameTable::new()),
                rules: Mutex::new(HashMap::new()),
                sessionless_cache: Mutex::new(VecDeque::new()),
                sessions: Mutex::new(sessions::SessionTable::new()),
                pending_accepts: Mutex::new(HashMap::new()),
                relays: Mutex::new(relay::RelayTable::new()),
                remote_sessions: Mutex::new(relay::RemoteSessions::new()),
                pending_relay_replies: Mutex::new(HashMap::new()),
                sync_events: broadcast::channel(128).0,
                discovered: Mutex::new(discovery::DiscoveredPeers::new()),
                discovery_commands: Mutex::new(None),
                link_attempts: Mutex::new(HashMap::new()),
                events,
            }),
        })
    }

    /// The address the listener is bound to, useful when binding port 0.
    pub fn local_addr(&self) -> Result<SocketAddr, RouterError> {
        self.listener.local_addr().map_err(RouterError::Io)
    }

    /// The router's global GUID, advertised during TCP authentication.
    pub fn global_guid(&self) -> &str {
        &self.inner.guid
    }

    /// Receives connection lifecycle events (connect, disconnect, errors).
    pub fn subscribe(&self) -> broadcast::Receiver<RouterEvent> {
        self.inner.events.subscribe()
    }

    /// Sets the verbosity of the console trace output. The level can also be
    /// set with the `ALLJOYN_ROUTER_TRACE` (or `ALLJOYN_TRACE`) environment
    /// variable, which [`Router::bind`] applies.
    pub fn set_trace_level(&self, level: TraceLevel) {
        trace::set(level);
    }

    /// The shared router state; used by the test helpers.
    #[cfg(test)]
    pub(crate) fn inner(&self) -> Arc<RouterInner> {
        Arc::clone(&self.inner)
    }

    /// Connects this router to a peer routing node as the outbound side of a
    /// bus-to-bus relay link, and returns the link endpoint name: the peer's
    /// controller name `:{peerShortGuid}.1` derived from the GUID the peer
    /// announced during the hello exchange.
    ///
    /// The peer may be another [`Router`] of this implementation or a real
    /// `alljoyn-daemon` listening on the given address (ANONYMOUS
    /// authentication). The link stays up until the peer connection closes;
    /// it imports the peer's names, synchronizes match rules and mirrors
    /// remote sessions. Call this before [`Router::run`].
    pub async fn connect_relay<A>(&self, address: A) -> Result<String, RouterError>
    where
        A: ToSocketAddrs,
    {
        relay::connect(&self.inner, address).await
    }

    /// Enables discovery of routing nodes on the local network with the
    /// version 0 IP name service of the reference implementation: the
    /// router joins the AllJoyn multicast group, periodically announces the
    /// well-known names its clients advertise, answers and emits `WhoHas`
    /// questions, and remembers discovered peers. A local client joining a
    /// session hosted by a name that only exists on a discovered peer then
    /// automatically establishes a relay link to that peer, exactly like the
    /// reference daemon dials addresses reported by its name service.
    ///
    /// The port announced to the peers is the TCP listener port of this
    /// router; bind the listener on a routable interface for peers to be
    /// able to dial back. Discovery is a no-op until this method is called.
    /// Enables the discovery of routing nodes on the local network with
    /// every supported name service protocol.
    pub async fn enable_discovery(&self) -> Result<(), RouterError> {
        self.enable_discovery_with(DiscoveryProtocols::default())
            .await
    }

    /// Enables the discovery of routing nodes on the local network with the
    /// requested name service protocols only, to restrict the router to the
    /// legacy protocol (`v0`), to the mDNS-based one (`v2`), or to enable
    /// both.
    pub async fn enable_discovery_with(
        &self,
        protocols: DiscoveryProtocols,
    ) -> Result<(), RouterError> {
        let port = self.local_addr()?.port();
        discovery::enable(&self.inner, port, protocols)
            .await
            .map_err(RouterError::Io)
    }

    /// Accepts clients forever. Each connection is handled in its own task;
    /// a per-connection error only ends that task and emits a
    /// [`RouterEvent::ConnectionError`].
    pub async fn run(self) -> Result<(), RouterError> {
        loop {
            let (stream, peer) = self.listener.accept().await?;
            trace::debug!("accepted connection from {peer}");
            let inner = Arc::clone(&self.inner);
            tokio::spawn(async move {
                if let Err(error) = serve_client(stream, inner.clone()).await {
                    trace::error!("connection from {peer} failed: {error}");
                    let _ = inner.events.send(RouterEvent::ConnectionError {
                        reason: error.to_string(),
                    });
                }
            });
        }
    }
}

impl RouterInner {
    /// Allocates the next unique bus name `:{guid-prefix}.{counter}`. The
    /// router's own controller endpoint is `.{1}` (see [`controller_name`]);
    /// client and link endpoints start at `.{2}`.
    fn unique_name(&self) -> String {
        let id = self
            .next_unique_id
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        format!("{}{id}", self.unique_prefix)
    }

    /// Allocates a serial for a router-originated message, skipping 0 which
    /// clients reject.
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

    /// The controller endpoint name of this routing node, used as the sender
    /// of router-originated messages on relay links.
    fn router_name(&self) -> String {
        format!("{}1", self.unique_prefix)
    }
}

/// Derives the 8-character short form of a 32-hex-character GUID, exactly
/// like the reference `GUID.cc`: the first 8 raw bytes, each masked with
/// `0x3F` and mapped to `0-9`, `A-Z`, `a-z`, `-` or `_`.
pub(crate) fn short_guid(guid: &str) -> String {
    (0..8)
        .filter_map(|index| u8::from_str_radix(&guid[index * 2..index * 2 + 2], 16).ok())
        .map(|byte| match byte & 0x3f {
            value @ 0..=9 => (b'0' + value) as char,
            value @ 10..=35 => (b'A' + value - 10) as char,
            value @ 36..=61 => (b'a' + value - 36) as char,
            62 => '-',
            _ => '_',
        })
        .collect()
}

/// The controller endpoint name of the routing node owning `guid`:
/// `:{shortGuid}.1`, as built by the reference `AddBusToBusEndpoint`.
pub(crate) fn controller_name(guid: &str) -> String {
    format!(":{}.1", short_guid(guid))
}

async fn serve_client<S>(mut stream: S, inner: Arc<RouterInner>) -> Result<(), RouterError>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let authenticated_guid = authenticate_client(&mut stream, &inner.guid).await?;
    let hello = read_message(&mut stream).await?;
    let hello_type = parse_hello(&hello)?;
    // Relay link endpoints keep real, GUID-derived bus names; plain clients
    // get a unique name allocated by this router.
    let (endpoint_name, assigned_name) = match &hello_type {
        HelloType::Dbus => {
            let assigned = inner.unique_name();
            (assigned.clone(), assigned)
        }
        HelloType::BusToBus {
            client_guid,
            protocol_version,
        } => {
            if client_guid != &authenticated_guid {
                return Err(RouterError::InvalidHello(
                    "BusHello GUID does not match the authenticated GUID",
                ));
            }
            if client_guid == &inner.guid {
                return Err(RouterError::InvalidHello(
                    "router cannot accept a relay link from itself",
                ));
            }
            if *protocol_version < ALLJOYN_PROTOCOL_VERSION {
                return Err(RouterError::InvalidHello(
                    "unsupported AllJoyn protocol version",
                ));
            }
            (crate::controller_name(client_guid), inner.unique_name())
        }
    };
    let is_relay_link = matches!(hello_type, HelloType::BusToBus { .. });
    let outbound = {
        let mut clients = inner.clients.lock().await;
        if clients.len() >= MAX_CLIENTS {
            return Err(RouterError::InvalidHandshake("router is at capacity"));
        }
        if clients.contains_key(&endpoint_name) {
            return Err(RouterError::InvalidHandshake(
                "relay link already established with this peer",
            ));
        }
        let (sender, receiver) = mpsc::channel(CLIENT_OUTBOUND_CAPACITY);
        clients.insert(endpoint_name.clone(), sender);
        receiver
    };

    let reply = hello_reply(&hello, &assigned_name, &inner.guid, &hello_type);
    if let Err(error) = stream.write_all(&reply.encode()?).await {
        inner.clients.lock().await.remove(&endpoint_name);
        return Err(RouterError::Io(error));
    }
    let _ = inner.events.send(RouterEvent::ClientConnected {
        unique_name: endpoint_name.clone(),
    });
    if is_relay_link {
        trace::info!("relay link established with {endpoint_name} (local name {assigned_name})");
    } else {
        trace::info!("client connected as {assigned_name}");
        let _ = inner.sync_events.send(relay::SyncEvent::NameChanged {
            name: assigned_name.clone(),
            old_owner: String::new(),
            new_owner: assigned_name.clone(),
        });
    }

    let (reader, writer) = tokio::io::split(stream);
    let result = if is_relay_link {
        trace::debug!("serving relay link {endpoint_name}");
        let HelloType::BusToBus { client_guid, .. } = &hello_type else {
            return Err(RouterError::InvalidHandshake(
                "relay link hello type mismatch",
            ));
        };
        let prefix = format!(":{}.", crate::short_guid(client_guid));
        let (close_tx, close_rx) = oneshot::channel();
        {
            let outbound_sender = inner.clients.lock().await.get(&endpoint_name).cloned();
            let Some(outbound_sender) = outbound_sender else {
                return Err(RouterError::InvalidHandshake(
                    "relay link has no registered endpoint",
                ));
            };
            inner.relays.lock().await.add_link(
                endpoint_name.clone(),
                outbound_sender,
                close_tx,
                prefix,
                assigned_name.clone(),
            );
        }
        let writer_task = tokio::spawn(relay::link_writer(
            writer,
            outbound,
            Arc::clone(&inner),
            endpoint_name.clone(),
        ));
        relay::start_link_services(&inner, &endpoint_name, close_rx).await;
        relay::run_reader(reader, &inner, &endpoint_name, writer_task).await
    } else {
        let writer_task = tokio::spawn(client_writer(writer, outbound));
        client_reader(reader, &inner, &assigned_name, writer_task).await
    };
    match &result {
        Ok(()) => trace::info!("{endpoint_name} disconnected"),
        Err(error) => trace::error!("{endpoint_name} connection failed: {error}"),
    }
    relay::teardown_link(&inner, &endpoint_name).await;
    inner.clients.lock().await.remove(&endpoint_name);
    inner
        .routes
        .lock()
        .await
        .retain(|(callee, _), (caller, _)| {
            callee != &endpoint_name
                && callee != &assigned_name
                && caller != &endpoint_name
                && caller != &assigned_name
        });
    inner.rules.lock().await.remove(&assigned_name);
    inner
        .pending_accepts
        .lock()
        .await
        .retain(|(host, _), _| host != &assigned_name);
    let mut detached: HashSet<u32> = HashSet::new();
    if !is_relay_link {
        for session_id in inner.sessions.lock().await.member_of(&assigned_name) {
            let mirrored = inner
                .remote_sessions
                .lock()
                .await
                .remote_of_local(session_id);
            let Some((link_id, remote_id)) = mirrored else {
                continue;
            };
            inner.remote_sessions.lock().await.remove_local(session_id);
            relay::send_detach_session(&inner, &link_id, remote_id, &assigned_name).await;
            detached.insert(session_id);
        }
    }
    let lost_sessions = inner.sessions.lock().await.remove_client(&assigned_name);
    for (member, session_id) in lost_sessions {
        if member == assigned_name || detached.contains(&session_id) {
            continue;
        }
        if inner.is_relay_name(&member).await {
            let mirrored = inner
                .remote_sessions
                .lock()
                .await
                .remote_of_local(session_id);
            if mirrored.is_none() {
                let owner_link = inner.relays.lock().await.manages(&member);
                if let Some(link_id) = owner_link {
                    relay::send_session_lost_to_link(
                        &inner,
                        &link_id,
                        session_id,
                        &member,
                        standard::SESSION_LOST_REASON_SESSION_END,
                    )
                    .await;
                }
            }
            continue;
        }
        let signal = standard::session_lost_signal(
            inner.forward_serial(),
            session_id,
            standard::SESSION_LOST_REASON_SESSION_END,
        );
        standard::send_to_client(&inner, &member, signal).await;
    }
    let lost_advertisements = inner.names.lock().await.remove_client(&assigned_name);
    for (name, transport) in &lost_advertisements {
        let finders = inner.names.lock().await.matching_finders(name);
        for (finder, prefix) in finders {
            let signal = standard::discovery_signal(
                inner.forward_serial(),
                "LostAdvertisedName",
                name,
                *transport,
                &prefix,
                &finder,
            );
            standard::send_to_client(&inner, &finder, signal).await;
        }
    }
    if !is_relay_link {
        let _ = inner.sync_events.send(relay::SyncEvent::NameChanged {
            name: assigned_name.clone(),
            old_owner: assigned_name.clone(),
            new_owner: String::new(),
        });
        for (name, _transport) in &lost_advertisements {
            let _ = inner.sync_events.send(relay::SyncEvent::NameChanged {
                name: name.clone(),
                old_owner: assigned_name.clone(),
                new_owner: String::new(),
            });
        }
    }
    let _ = inner.events.send(RouterEvent::ClientDisconnected {
        unique_name: endpoint_name,
    });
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
    assigned_name: &str,
    router_guid: &str,
    hello_type: &HelloType,
) -> Message {
    let mut body = Vec::with_capacity(assigned_name.len() + router_guid.len() + 16);
    let signature = match hello_type {
        HelloType::Dbus => {
            encode_string_unpadded(&mut body, assigned_name);
            "s"
        }
        HelloType::BusToBus { .. } => {
            encode_string(&mut body, assigned_name);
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
            HeaderField::Destination(assigned_name.to_owned()),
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
            if destination == DBUS_SERVICE || destination == ALLJOYN_BUS_SERVICE {
                standard::dispatch_bus_call(inner, source, message).await;
                return Ok(());
            }
            let Some(owner) = resolve_destination(inner, &destination).await else {
                if message.flags & 0x01 == 0 {
                    trace::warn!(
                        "no route for call to {destination}: {}",
                        trace::describe(&message)
                    );
                    standard::send_unknown_destination_error(inner, source, &message, &destination)
                        .await;
                }
                return Ok(());
            };
            trace::debug!("routing {}", trace::describe(&message));
            let serial = message.serial;
            let no_reply = message.flags & 0x01 != 0;
            let outbound = {
                let clients = inner.clients.lock().await;
                clients.get(&owner).cloned()
            }
            .ok_or_else(|| RouterError::UnknownDestination(destination.clone()))?;
            let forwarded_serial = inner.forward_serial();
            if !no_reply {
                inner.routes.lock().await.insert(
                    (owner.clone(), forwarded_serial),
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
            if let Some(pending) = inner
                .pending_accepts
                .lock()
                .await
                .remove(&(source.to_owned(), reply_serial))
            {
                let accepted = message.message_type == MessageType::MethodReturn
                    && message
                        .decode_body()
                        .is_ok_and(|args| matches!(args.as_slice(), [Value::Boolean(true)]));
                let _ = pending.send(accepted);
                return Ok(());
            }
            let Some((caller, original_serial)) = inner
                .routes
                .lock()
                .await
                .remove(&(source.to_owned(), reply_serial))
            else {
                trace::debug!("dropped unmatched reply from {source}");
                return Ok(());
            };
            let outbound = {
                let clients = inner.clients.lock().await;
                clients.get(&caller).cloned()
            };
            let Some(outbound) = outbound else {
                return Ok(());
            };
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
                let Some(target) = resolve_destination(inner, &destination).await else {
                    trace::warn!(
                        "no route for signal to {destination}: {}",
                        trace::describe(&message)
                    );
                    return Ok(());
                };
                trace::debug!("routing {}", trace::describe(&message));
                let outbound = {
                    let clients = inner.clients.lock().await;
                    clients.get(&target).cloned()
                };
                let Some(outbound) = outbound else {
                    return Ok(());
                };
                set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
                outbound
                    .send(message)
                    .await
                    .map_err(|_| RouterError::InvalidHandshake("destination connection closed"))?;
            } else {
                set_field(&mut message.fields, HeaderField::Sender(source.to_owned()));
                let session_id = message.fields.iter().find_map(|field| match field {
                    HeaderField::SessionId(id) => Some(*id),
                    _ => None,
                });
                let sessionless = message.flags & SIGNAL_FLAG_SESSIONLESS != 0;
                let global_broadcast = message.flags & SIGNAL_FLAG_GLOBAL_BROADCAST != 0;
                if session_id.is_none() && sessionless {
                    let mut cache = inner.sessionless_cache.lock().await;
                    if cache.len() >= SESSIONLESS_CACHE_CAPACITY {
                        cache.pop_front();
                    }
                    cache.push_back(message.clone());
                }
                let recipients = if let Some(session_id) = session_id {
                    let members = inner.sessions.lock().await.members(session_id);
                    let clients = inner.clients.lock().await;
                    let mut recipients: Vec<mpsc::Sender<Message>> = Vec::new();
                    for name in members {
                        if name == source {
                            continue;
                        }
                        if let Some(sender) = clients.get(&name) {
                            if recipients
                                .iter()
                                .any(|existing| existing.same_channel(sender))
                            {
                                continue;
                            }
                            recipients.push(sender.clone());
                        }
                    }
                    recipients
                } else if global_broadcast {
                    inner
                        .clients
                        .lock()
                        .await
                        .iter()
                        .filter(|(name, _)| name.as_str() != source)
                        .map(|(_, sender)| sender.clone())
                        .collect::<Vec<_>>()
                } else {
                    let rules = inner.rules.lock().await;
                    inner
                        .clients
                        .lock()
                        .await
                        .iter()
                        .filter(|(name, _)| {
                            name.as_str() != source
                                && rules.get(*name).is_some_and(|client_rules| {
                                    client_rules
                                        .iter()
                                        .any(|rule| rule.matches_signal(&message, sessionless))
                                })
                        })
                        .map(|(_, sender)| sender.clone())
                        .collect::<Vec<_>>()
                };
                trace::trace!(
                    "delivering broadcast to {} client(s): {}",
                    recipients.len(),
                    trace::describe(&message)
                );
                for recipient in recipients {
                    let _ = recipient.send(message.clone()).await;
                }
            }
        }
    }
    Ok(())
}

async fn resolve_destination(inner: &Arc<RouterInner>, destination: &str) -> Option<String> {
    if destination.starts_with(':') {
        let clients = inner.clients.lock().await;
        return if clients.contains_key(destination) {
            Some(destination.to_owned())
        } else {
            None
        };
    }
    inner
        .names
        .lock()
        .await
        .owner(destination)
        .map(str::to_owned)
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
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use alljoyn::{
        BusAttachment, BusError, DiscoveryEvent, FindAdvertisedNameReply, ReleaseNameReply,
        RequestNameReply, SessionOptions, SessionPortEvent, REQUEST_NAME_DO_NOT_QUEUE,
    };
    use alljoyn_wire::{SignatureType, Value};

    async fn start_router() -> (SocketAddr, tokio::task::JoinHandle<Result<(), RouterError>>) {
        let router = Router::bind("127.0.0.1:0").await.unwrap();
        let address = router.local_addr().unwrap();
        let task = tokio::spawn(router.run());
        (address, task)
    }

    #[test]
    fn derives_short_guid_and_controller_name() {
        assert_eq!(short_guid("00112233445566778899aabbccddeeff"), "0HYp4Lct");
        assert_eq!(
            controller_name("00112233445566778899aabbccddeeff"),
            ":0HYp4Lct.1"
        );
    }

    async fn connect(address: SocketAddr) -> BusAttachment {
        let bus = BusAttachment::new();
        bus.connect_tcp(address).await.unwrap();
        bus
    }

    async fn call_bus_service(
        bus: &BusAttachment,
        member: &str,
        signature: &str,
        arguments: &[Value],
    ) -> Result<Vec<Value>, BusError> {
        bus.proxy_object("org.alljoyn.Bus", "/org/alljoyn/Bus")
            .call_method("org.alljoyn.Bus", member, signature, arguments)
            .await
    }

    async fn call_dbus_service(
        bus: &BusAttachment,
        member: &str,
        signature: &str,
        arguments: &[Value],
    ) -> Result<Vec<Value>, BusError> {
        bus.proxy_object("org.freedesktop.DBus", "/org/freedesktop/DBus")
            .call_method("org.freedesktop.DBus", member, signature, arguments)
            .await
    }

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

    #[tokio::test]
    async fn request_release_and_resolve_well_known_names() {
        let (address, router_task) = start_router().await;
        let owner = connect(address).await;
        let other = connect(address).await;

        assert_eq!(
            owner.request_name("org.example.Test", 0).await.unwrap(),
            RequestNameReply::PrimaryOwner
        );
        assert_eq!(
            owner.request_name("org.example.Test", 0).await.unwrap(),
            RequestNameReply::AlreadyOwner
        );
        assert_eq!(
            other
                .request_name("org.example.Test", REQUEST_NAME_DO_NOT_QUEUE)
                .await
                .unwrap(),
            RequestNameReply::Exists
        );
        assert_eq!(
            other.request_name("org.example.Test", 0).await.unwrap(),
            RequestNameReply::InQueue
        );

        let owner_name = owner.unique_name().unwrap();
        let resolved = call_dbus_service(
            &owner,
            "GetNameOwner",
            "s",
            &[Value::String("org.example.Test".to_owned())],
        )
        .await
        .unwrap();
        assert_eq!(resolved, vec![Value::String(owner_name)]);

        let has_owner = call_dbus_service(
            &other,
            "NameHasOwner",
            "s",
            &[Value::String("org.example.Test".to_owned())],
        )
        .await
        .unwrap();
        assert_eq!(has_owner, vec![Value::Boolean(true)]);

        assert_eq!(
            other.release_name("org.example.Test").await.unwrap(),
            ReleaseNameReply::NotOwner
        );
        assert_eq!(
            owner.release_name("org.example.Test").await.unwrap(),
            ReleaseNameReply::Released
        );

        let promoted = call_dbus_service(
            &owner,
            "GetNameOwner",
            "s",
            &[Value::String("org.example.Test".to_owned())],
        )
        .await
        .unwrap();
        assert_eq!(promoted, vec![Value::String(other.unique_name().unwrap())]);

        assert_eq!(
            other.release_name("org.example.Test").await.unwrap(),
            ReleaseNameReply::Released
        );

        let missing = call_dbus_service(
            &owner,
            "GetNameOwner",
            "s",
            &[Value::String("org.example.Test".to_owned())],
        )
        .await
        .unwrap_err();
        assert!(
            matches!(missing, BusError::RemoteError(remote) if remote.error_name == "org.freedesktop.DBus.Error.NameHasNoOwner")
        );

        other.disconnect().await;
        owner.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn answers_the_standard_peer_interface_used_by_keepalives() {
        let router = Router::bind("127.0.0.1:0").await.unwrap();
        let address = router.local_addr().unwrap();
        let guid = router.global_guid().to_owned();
        let router_task = tokio::spawn(router.run());
        let bus = connect(address).await;

        bus.enable_keepalive(Duration::from_secs(10)).await.unwrap();

        let ping = bus
            .proxy_object(DBUS_SERVICE, "/org/freedesktop/DBus")
            .call_method(DBUS_PEER_SERVICE, "Ping", "", &[])
            .await
            .unwrap();
        assert!(ping.is_empty());

        let machine_id = bus
            .proxy_object(DBUS_SERVICE, "/org/freedesktop/DBus")
            .call_method(DBUS_PEER_SERVICE, "GetMachineId", "", &[])
            .await
            .unwrap();
        assert_eq!(machine_id, vec![Value::String(guid)]);

        bus.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn ping_reports_presence_reachability_and_unknown_names() {
        let (address, router_task) = start_router().await;
        let owner = connect(address).await;
        let other = connect(address).await;
        let gone = connect(address).await;
        let gone_name = gone.unique_name().unwrap();
        gone.disconnect().await;

        owner.request_name("org.example.Pinged", 0).await.unwrap();

        let arguments = |name: String| vec![Value::String(name), Value::UInt32(1000)];
        let well_known = call_bus_service(
            &other,
            "Ping",
            "su",
            &arguments("org.example.Pinged".to_owned()),
        )
        .await
        .unwrap();
        assert_eq!(well_known, vec![Value::UInt32(1)]);

        let unique = call_bus_service(
            &other,
            "Ping",
            "su",
            &arguments(owner.unique_name().unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(unique, vec![Value::UInt32(1)]);

        let router_service = call_bus_service(
            &other,
            "Ping",
            "su",
            &arguments("org.alljoyn.Bus".to_owned()),
        )
        .await
        .unwrap();
        assert_eq!(router_service, vec![Value::UInt32(1)]);

        let unknown = call_bus_service(
            &other,
            "Ping",
            "su",
            &arguments("org.example.Nobody".to_owned()),
        )
        .await
        .unwrap();
        assert_eq!(unknown, vec![Value::UInt32(4)]);

        let unreachable = call_bus_service(&other, "Ping", "su", &arguments(gone_name))
            .await
            .unwrap();
        assert_eq!(unreachable, vec![Value::UInt32(6)]);

        owner.disconnect().await;
        other.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn queues_flood_and_route_by_well_known_name() {
        let (address, router_task) = start_router().await;
        let callee = Arc::new(connect(address).await);
        let caller = connect(address).await;
        callee.request_name("org.example.Callee", 0).await.unwrap();
        let caller_name = caller.unique_name().unwrap();

        let callee_task = {
            let callee = Arc::clone(&callee);
            tokio::spawn(async move {
                let request = callee.receive().await.unwrap();
                assert_eq!(
                    request.field(6),
                    Some(&HeaderField::Destination("org.example.Callee".to_owned()))
                );
                assert_eq!(request.field(7), Some(&HeaderField::Sender(caller_name)));
                let reply = Message {
                    endian: Endian::Little,
                    message_type: MessageType::MethodReturn,
                    flags: 0,
                    version: 1,
                    serial: 0,
                    fields: vec![HeaderField::ReplySerial(request.serial)],
                    body: Vec::new(),
                };
                callee.send(reply).await.unwrap();
            })
        };

        let reply = caller
            .proxy_object("org.example.Callee", "/test")
            .call_method("org.example.Test", "Ping", "", &[])
            .await
            .unwrap();
        assert!(reply.is_empty());
        callee_task.await.unwrap();

        caller.disconnect().await;
        callee.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn discovers_advertised_names_and_reports_losses() {
        let (address, router_task) = start_router().await;
        let advertiser = connect(address).await;
        let finder = connect(address).await;

        advertiser
            .request_name("org.example.Service", 0)
            .await
            .unwrap();
        let (reply, mut discovery) = finder.find_advertised_name("org.example").await.unwrap();
        assert_eq!(reply, FindAdvertisedNameReply::Success);

        let advertise_reply = call_bus_service(
            &advertiser,
            "AdvertiseName",
            "sq",
            &[
                Value::String("org.example.Service".to_owned()),
                Value::UInt16(0x0100),
            ],
        )
        .await
        .unwrap();
        assert_eq!(advertise_reply, vec![Value::UInt32(1)]);

        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::FoundAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0100,
                name_prefix: "org.example".to_owned(),
            }
        );

        let denied = call_bus_service(
            &finder,
            "AdvertiseName",
            "sq",
            &[
                Value::String("org.example.Service".to_owned()),
                Value::UInt16(0x0100),
            ],
        )
        .await
        .unwrap_err();
        assert!(
            matches!(denied, BusError::RemoteError(remote) if remote.error_name == "org.freedesktop.DBus.Error.AccessDenied")
        );

        let cancel_reply = call_bus_service(
            &advertiser,
            "CancelAdvertiseName",
            "sq",
            &[
                Value::String("org.example.Service".to_owned()),
                Value::UInt16(0x0100),
            ],
        )
        .await
        .unwrap();
        assert_eq!(cancel_reply, vec![Value::UInt32(1)]);

        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::LostAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0100,
                name_prefix: "org.example".to_owned(),
            }
        );

        finder.disconnect().await;
        advertiser.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn reports_lost_advertised_names_on_disconnect() {
        let (address, router_task) = start_router().await;
        let advertiser = connect(address).await;
        let finder = connect(address).await;

        advertiser
            .request_name("org.example.Service", 0)
            .await
            .unwrap();
        call_bus_service(
            &advertiser,
            "AdvertiseName",
            "sq",
            &[
                Value::String("org.example.Service".to_owned()),
                Value::UInt16(0x0100),
            ],
        )
        .await
        .unwrap();

        let (reply, mut discovery) = finder.find_advertised_name("org.example").await.unwrap();
        assert_eq!(reply, FindAdvertisedNameReply::Success);
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::FoundAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0100,
                name_prefix: "org.example".to_owned(),
            }
        );

        advertiser.disconnect().await;
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::LostAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0100,
                name_prefix: "org.example".to_owned(),
            }
        );

        finder.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    fn sessionless_signal(interface: &str) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::Signal,
            flags: SIGNAL_FLAG_SESSIONLESS,
            version: 1,
            serial: 0,
            fields: vec![
                HeaderField::Path("/org/example".to_owned()),
                HeaderField::Interface(interface.to_owned()),
                HeaderField::Member("Fired".to_owned()),
            ],
            body: Vec::new(),
        }
    }

    #[tokio::test]
    async fn replays_cached_sessionless_signals_on_add_match() {
        let (address, router_task) = start_router().await;
        let announcer = connect(address).await;
        announcer
            .emit_sessionless_signal(
                "/About",
                "org.alljoyn.About",
                "Announce",
                "s",
                &[Value::String("hello".to_owned())],
            )
            .await
            .unwrap();

        let subscriber = connect(address).await;
        let _announcements = subscriber.subscribe_about_announcements();
        subscriber.who_implements().await.unwrap();

        let replayed = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
            .await
            .expect("cached sessionless signal should be replayed")
            .unwrap();
        assert_eq!(replayed.message_type, MessageType::Signal);
        assert_eq!(
            replayed.field(2),
            Some(&HeaderField::Interface("org.alljoyn.About".to_owned()))
        );
        assert_eq!(
            replayed.field(3),
            Some(&HeaderField::Member("Announce".to_owned()))
        );
        assert_eq!(
            replayed.field(7),
            Some(&HeaderField::Sender(announcer.unique_name().unwrap()))
        );
        assert_eq!(
            replayed.decode_body().unwrap(),
            vec![Value::String("hello".to_owned())]
        );

        subscriber.disconnect().await;
        announcer.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn delivers_non_broadcast_signals_only_to_matching_rules() {
        let (address, router_task) = start_router().await;
        let sender_bus = connect(address).await;
        let subscriber = connect(address).await;
        subscriber
            .subscribe_signal(None, "/org/example", "org.example.Events", "Fired", None)
            .await
            .unwrap();

        sender_bus
            .send(sessionless_signal("org.example.Events"))
            .await
            .unwrap();
        let delivered = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
            .await
            .expect("matching signal should be delivered")
            .unwrap();
        assert_eq!(
            delivered.field(2),
            Some(&HeaderField::Interface("org.example.Events".to_owned()))
        );

        sender_bus
            .send(sessionless_signal("org.example.Other"))
            .await
            .unwrap();
        let missed = tokio::time::timeout(Duration::from_millis(100), subscriber.receive()).await;
        assert!(missed.is_err(), "non-matching signal must not be delivered");

        subscriber.disconnect().await;
        sender_bus.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn remove_match_stops_signal_delivery() {
        let (address, router_task) = start_router().await;
        let sender_bus = connect(address).await;
        let subscriber = connect(address).await;
        let mut receiver = subscriber
            .subscribe_signal(None, "/org/example", "org.example.Events", "Fired", None)
            .await
            .unwrap();

        sender_bus
            .send(sessionless_signal("org.example.Events"))
            .await
            .unwrap();
        let delivered = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
            .await
            .expect("matching signal should be delivered")
            .unwrap();
        assert_eq!(
            delivered.field(2),
            Some(&HeaderField::Interface("org.example.Events".to_owned()))
        );

        receiver.unsubscribe().await.unwrap();

        sender_bus
            .send(sessionless_signal("org.example.Events"))
            .await
            .unwrap();
        let missed = tokio::time::timeout(Duration::from_millis(100), subscriber.receive()).await;
        assert!(
            missed.is_err(),
            "signal must not be delivered after RemoveMatch"
        );

        subscriber.disconnect().await;
        sender_bus.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn sessions_bind_join_and_exchange_session_signals() {
        let (address, router_task) = start_router().await;
        let host = Arc::new(connect(address).await);
        let joiner = Arc::new(connect(address).await);
        host.request_name("org.example.Host", 0).await.unwrap();

        let (port, mut receiver) = host
            .bind_session_port(42, SessionOptions::default())
            .await
            .unwrap();
        assert_eq!(port, 42);

        let joiner_task = {
            let joiner = Arc::clone(&joiner);
            tokio::spawn(async move { joiner.join_session("org.example.Host", 42).await })
        };
        let request = receiver.recv().await.unwrap();
        let SessionPortEvent::JoinRequested(join_request) = request else {
            panic!("expected a join request");
        };
        assert_eq!(join_request.session_port, 42);
        assert_eq!(join_request.joiner, joiner.unique_name().unwrap());
        receiver.respond_to_join(&join_request, true).await.unwrap();

        eprintln!("DBG joined");
        let session_id = joiner_task.await.unwrap().unwrap();
        assert_ne!(session_id, 0);
        assert!(matches!(
            receiver.recv().await.unwrap(),
            SessionPortEvent::Joined {
                session_port: 42,
                session_id: joined_id,
                ..
            } if joined_id == session_id
        ));

        joiner
            .emit_signal(
                "/org/example",
                "org.example.Events",
                "Fired",
                "s",
                &[Value::String("ping".to_owned())],
                Some(session_id),
            )
            .await
            .unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), host.receive())
            .await
            .expect("host should receive the session signal")
            .unwrap();
        assert_eq!(
            received.field(19),
            Some(&HeaderField::SessionId(session_id))
        );
        assert_eq!(
            received.field(7),
            Some(&HeaderField::Sender(joiner.unique_name().unwrap()))
        );
        assert_eq!(
            received.decode_body().unwrap(),
            vec![Value::String("ping".to_owned())]
        );

        host.emit_signal(
            "/org/example",
            "org.example.Events",
            "Fired",
            "s",
            &[Value::String("pong".to_owned())],
            Some(session_id),
        )
        .await
        .unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), joiner.receive())
            .await
            .expect("joiner should receive the session signal")
            .unwrap();
        assert_eq!(
            received.field(7),
            Some(&HeaderField::Sender(host.unique_name().unwrap()))
        );

        joiner.leave_session(session_id).await.unwrap();
        assert!(matches!(
            receiver.recv().await.unwrap(),
            SessionPortEvent::Lost {
                session_id: lost_id,
                reason: Some(1),
                disposition: None,
            } if lost_id == session_id
        ));

        joiner
            .emit_signal(
                "/org/example",
                "org.example.Events",
                "Fired",
                "s",
                &[Value::String("stale".to_owned())],
                Some(session_id),
            )
            .await
            .unwrap();
        let stale = tokio::time::timeout(Duration::from_millis(100), host.receive()).await;
        assert!(
            stale.is_err(),
            "signals of a destroyed session must not be delivered"
        );

        joiner.disconnect().await;
        host.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn join_requests_honour_host_acceptance_and_port_state() {
        let (address, router_task) = start_router().await;
        let host = Arc::new(connect(address).await);
        let joiner_one = Arc::new(connect(address).await);
        let joiner_two = Arc::new(connect(address).await);
        host.request_name("org.example.Host", 0).await.unwrap();
        let (port, mut receiver) = host
            .bind_session_port(43, SessionOptions::default())
            .await
            .unwrap();
        assert_eq!(port, 43);

        let rejected = {
            let joiner_one = Arc::clone(&joiner_one);
            tokio::spawn(async move { joiner_one.join_session("org.example.Host", 43).await })
        };
        let request = receiver.recv().await.unwrap();
        let SessionPortEvent::JoinRequested(join_request) = request else {
            panic!("expected a join request");
        };
        receiver
            .respond_to_join(&join_request, false)
            .await
            .unwrap();
        assert!(matches!(
            rejected.await.unwrap(),
            Err(BusError::JoinSessionFailed(5))
        ));

        let joiner_two_task = {
            let joiner_two = Arc::clone(&joiner_two);
            tokio::spawn(async move { joiner_two.join_session("org.example.Host", 43).await })
        };
        let request = receiver.recv().await.unwrap();
        let SessionPortEvent::JoinRequested(join_request) = request else {
            panic!("expected a join request");
        };
        receiver.respond_to_join(&join_request, true).await.unwrap();
        let session_id = joiner_two_task.await.unwrap().unwrap();
        assert_ne!(session_id, 0);

        let late = connect(address).await;
        let refused = late.join_session("org.example.Host", 43).await.unwrap_err();
        assert!(
            matches!(refused, BusError::JoinSessionFailed(2)),
            "a non-multipoint port already in use must refuse the join"
        );
        let no_port = late.join_session("org.example.Host", 44).await.unwrap_err();
        assert!(matches!(no_port, BusError::JoinSessionFailed(2)));
        let no_host = late
            .join_session("org.example.Nobody", 43)
            .await
            .unwrap_err();
        assert!(matches!(no_host, BusError::JoinSessionFailed(2)));

        host.unbind_session_port(43).await.unwrap();
        let unbound = late.join_session("org.example.Host", 43).await.unwrap_err();
        assert!(matches!(unbound, BusError::JoinSessionFailed(2)));

        joiner_two.disconnect().await;
        late.disconnect().await;
        joiner_one.disconnect().await;
        host.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    #[tokio::test]
    async fn host_disconnect_destroys_sessions_for_joiners() {
        let (address, router_task) = start_router().await;
        let host = Arc::new(connect(address).await);
        let joiner = Arc::new(connect(address).await);
        host.request_name("org.example.Host", 0).await.unwrap();
        let (port, mut receiver) = host
            .bind_session_port(45, SessionOptions::default())
            .await
            .unwrap();
        assert_eq!(port, 45);

        let joiner_task = tokio::spawn({
            let joiner = Arc::clone(&joiner);
            async move { joiner.join_session("org.example.Host", 45).await }
        });
        let request = receiver.recv().await.unwrap();
        let SessionPortEvent::JoinRequested(join_request) = request else {
            panic!("expected a join request");
        };
        receiver.respond_to_join(&join_request, true).await.unwrap();
        let session_id = joiner_task.await.unwrap().unwrap();

        host.disconnect().await;
        let lost = tokio::time::timeout(Duration::from_secs(2), joiner.receive())
            .await
            .expect("joiner should be notified of the lost session")
            .unwrap();
        assert_eq!(
            lost.field(2),
            Some(&HeaderField::Interface("org.alljoyn.Bus".to_owned()))
        );
        assert_eq!(
            lost.field(3),
            Some(&HeaderField::Member("SessionLostWithReason".to_owned()))
        );
        assert_eq!(
            lost.decode_body().unwrap(),
            vec![Value::UInt32(session_id), Value::UInt32(1)]
        );

        joiner.disconnect().await;
        router_task.abort();
        let _ = router_task.await;
    }

    const ANNOUNCE_SIGNATURE: &str = "qqa(oas)a{sv}";

    fn announce_arguments() -> Vec<Value> {
        vec![
            Value::UInt16(1),
            Value::UInt16(42),
            Value::Array {
                element_type: SignatureType::Struct(vec![
                    SignatureType::ObjectPath,
                    SignatureType::Array(Box::new(SignatureType::String)),
                ]),
                values: vec![Value::Struct(vec![
                    Value::ObjectPath("/demo".to_owned()),
                    Value::Array {
                        element_type: SignatureType::String,
                        values: vec![Value::String("org.example.Demo.Intf".to_owned())],
                    },
                ])],
            },
            Value::Array {
                element_type: SignatureType::DictEntry(
                    Box::new(SignatureType::String),
                    Box::new(SignatureType::Variant),
                ),
                values: Vec::new(),
            },
        ]
    }

    /// Receives the next message whose member matches `member`, skipping any
    /// other broadcast traffic (announcements, events) shared on the same
    /// incoming channel.
    async fn receive_member(bus: &BusAttachment, member: &str) -> Message {
        loop {
            let message = tokio::time::timeout(Duration::from_secs(5), bus.receive())
                .await
                .expect("message should arrive within 5 s")
                .unwrap();
            if matches!(message.field(3), Some(HeaderField::Member(name)) if name == member) {
                return message;
            }
        }
    }

    #[tokio::test]
    async fn relay_links_two_routers_end_to_end() {
        let router_a = Router::bind("127.0.0.1:0").await.unwrap();
        let address_a = router_a.local_addr().unwrap();
        let router_b = Router::bind("127.0.0.1:0").await.unwrap();
        let address_b = router_b.local_addr().unwrap();
        let task_a = tokio::spawn(router_a.run());
        let link_name = router_b.connect_relay(address_a).await.unwrap();
        assert!(link_name.starts_with(':'));
        let task_b = tokio::spawn(router_b.run());

        let service = Arc::new(connect(address_b).await);
        service
            .request_name("org.example.Relayed", 0)
            .await
            .unwrap();
        assert_eq!(
            call_bus_service(
                &service,
                "AdvertiseName",
                "sq",
                &[
                    Value::String("org.example.Relayed".to_owned()),
                    Value::UInt16(u16::MAX),
                ],
            )
            .await
            .unwrap(),
            vec![Value::UInt32(1)]
        );
        let (port, mut host_receiver) = service
            .bind_session_port(42, SessionOptions::default())
            .await
            .unwrap();
        assert_eq!(port, 42);

        let client = Arc::new(connect(address_a).await);
        let (reply, mut discovery) = client.find_advertised_name("org.example").await.unwrap();
        assert_eq!(reply, FindAdvertisedNameReply::Success);
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::FoundAdvertisedName {
                name: "org.example.Relayed".to_owned(),
                transport: u16::MAX,
                name_prefix: "org.example".to_owned(),
            }
        );

        let mut announcements = client.subscribe_about_announcements();
        client.who_implements().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        service
            .emit_sessionless_signal(
                "/About",
                "org.alljoyn.About",
                "Announce",
                ANNOUNCE_SIGNATURE,
                &announce_arguments(),
            )
            .await
            .unwrap();
        eprintln!("DBG before-announce");
        let announcement = tokio::time::timeout(Duration::from_secs(5), announcements.recv())
            .await
            .expect("announcement should cross the relay link")
            .unwrap();
        assert_eq!(announcement.session_port, 42);
        assert_eq!(announcement.objects.len(), 1);
        assert_eq!(announcement.objects[0].path, "/demo");
        assert_eq!(
            announcement.objects[0].interfaces,
            vec!["org.example.Demo.Intf".to_owned()]
        );
        eprintln!("DBG announce-ok");
        let owner = call_dbus_service(
            &client,
            "GetNameOwner",
            "s",
            &[Value::String("org.example.Relayed".to_owned())],
        )
        .await
        .unwrap();
        assert_eq!(owner, vec![Value::String(announcement.sender.clone())]);

        let joiner_task = {
            let client = Arc::clone(&client);
            tokio::spawn(async move { client.join_session("org.example.Relayed", 42).await })
        };
        let request = host_receiver.recv().await.unwrap();
        let SessionPortEvent::JoinRequested(join_request) = request else {
            panic!("expected a join request");
        };
        assert_eq!(join_request.session_port, 42);
        host_receiver
            .respond_to_join(&join_request, true)
            .await
            .unwrap();
        let session_id = joiner_task.await.unwrap().unwrap();
        assert_ne!(session_id, 0);
        let remote_id = match host_receiver.recv().await.unwrap() {
            SessionPortEvent::Joined {
                session_port: 42,
                session_id,
                ..
            } => session_id,
            other => panic!("expected a joined event, got {other:?}"),
        };

        let service_task = {
            let service = Arc::clone(&service);
            tokio::spawn(async move {
                let request = service.receive().await.unwrap();
                assert_eq!(
                    request.field(2),
                    Some(&HeaderField::Interface("org.example.Demo.Intf".to_owned()))
                );
                assert_eq!(
                    request.field(3),
                    Some(&HeaderField::Member("Echo".to_owned()))
                );
                assert_eq!(
                    request.decode_body().unwrap(),
                    vec![Value::String("ping".to_owned())]
                );
                let reply = Message {
                    endian: Endian::Little,
                    message_type: MessageType::MethodReturn,
                    flags: 0,
                    version: 1,
                    serial: 0,
                    fields: vec![
                        HeaderField::ReplySerial(request.serial),
                        HeaderField::Signature("s".to_owned()),
                    ],
                    body: alljoyn_wire::encode_body(
                        Endian::Little,
                        "s",
                        &[Value::String("pong".to_owned())],
                    )
                    .unwrap(),
                };
                service.send(reply).await.unwrap();
            })
        };
        eprintln!("DBG before-call");
        let reply = client
            .proxy_object("org.example.Relayed", "/demo")
            .call_method(
                "org.example.Demo.Intf",
                "Echo",
                "s",
                &[Value::String("ping".to_owned())],
            )
            .await
            .unwrap();
        assert_eq!(reply, vec![Value::String("pong".to_owned())]);
        service_task.await.unwrap();

        let ping = call_bus_service(
            &client,
            "Ping",
            "su",
            &[
                Value::String("org.example.Relayed".to_owned()),
                Value::UInt32(1000),
            ],
        )
        .await
        .unwrap();
        assert_eq!(ping, vec![Value::UInt32(1)]);

        client
            .emit_signal(
                "/demo",
                "org.example.Demo.Intf",
                "Chirp",
                "s",
                &[Value::String("from-client".to_owned())],
                Some(session_id),
            )
            .await
            .unwrap();
        eprintln!("DBG call-ok");
        let received = receive_member(&service, "Chirp").await;
        assert_eq!(
            received.field(19),
            Some(&HeaderField::SessionId(remote_id)),
            "the session id must be translated to the hosted session id"
        );
        assert_eq!(
            received.decode_body().unwrap(),
            vec![Value::String("from-client".to_owned())]
        );

        service
            .emit_signal(
                "/demo",
                "org.example.Demo.Intf",
                "Chirp",
                "s",
                &[Value::String("from-service".to_owned())],
                Some(remote_id),
            )
            .await
            .unwrap();
        eprintln!("DBG chirp-service-ok");
        let received = receive_member(&client, "Chirp").await;
        assert_eq!(
            received.field(19),
            Some(&HeaderField::SessionId(session_id)),
            "the session id must be translated back to the local session id"
        );
        assert_eq!(
            received.decode_body().unwrap(),
            vec![Value::String("from-service".to_owned())]
        );

        eprintln!("DBG chirp-client-ok");
        let lost_wait = {
            let client = Arc::clone(&client);
            tokio::spawn(async move { receive_member(&client, "SessionLostWithReason").await })
        };
        service.disconnect().await;
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::LostAdvertisedName {
                name: "org.example.Relayed".to_owned(),
                transport: u16::MAX,
                name_prefix: "org.example".to_owned(),
            }
        );
        let lost = lost_wait.await.unwrap();
        assert_eq!(
            lost.decode_body().unwrap(),
            vec![Value::UInt32(session_id), Value::UInt32(1)]
        );

        client.disconnect().await;
        task_a.abort();
        task_b.abort();
        let _ = task_a.await;
        let _ = task_b.await;
    }

    #[tokio::test]
    async fn relay_synchronizes_match_rules_and_late_advertisements() {
        let router_a = Router::bind("127.0.0.1:0").await.unwrap();
        let address_a = router_a.local_addr().unwrap();
        let router_b = Router::bind("127.0.0.1:0").await.unwrap();
        let address_b = router_b.local_addr().unwrap();
        let task_a = tokio::spawn(router_a.run());
        router_b.connect_relay(address_a).await.unwrap();
        let task_b = tokio::spawn(router_b.run());

        let subscriber = Arc::new(connect(address_a).await);
        let mut receiver = subscriber
            .subscribe_signal(None, "/org/example", "org.example.Events", "Fired", None)
            .await
            .unwrap();
        let (reply, mut discovery) = subscriber
            .find_advertised_name("org.example")
            .await
            .unwrap();
        assert_eq!(reply, FindAdvertisedNameReply::Success);

        let emitter = Arc::new(connect(address_b).await);
        tokio::time::sleep(Duration::from_millis(300)).await;
        emitter
            .send(sessionless_signal("org.example.Events"))
            .await
            .unwrap();
        let delivered = tokio::time::timeout(Duration::from_secs(5), subscriber.receive())
            .await
            .expect("the synced match rule should deliver the peer signal")
            .unwrap();
        assert_eq!(
            delivered.field(2),
            Some(&HeaderField::Interface("org.example.Events".to_owned()))
        );
        let sender = match delivered.field(7) {
            Some(HeaderField::Sender(sender)) => sender.clone(),
            other => panic!("expected a sender header, got {other:?}"),
        };

        emitter.request_name("org.example.Late", 0).await.unwrap();
        assert_eq!(
            call_bus_service(
                &emitter,
                "AdvertiseName",
                "sq",
                &[
                    Value::String("org.example.Late".to_owned()),
                    Value::UInt16(0x0100),
                ],
            )
            .await
            .unwrap(),
            vec![Value::UInt32(1)]
        );
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::FoundAdvertisedName {
                name: "org.example.Late".to_owned(),
                transport: u16::MAX,
                name_prefix: "org.example".to_owned(),
            }
        );
        let owner = call_dbus_service(
            &subscriber,
            "GetNameOwner",
            "s",
            &[Value::String("org.example.Late".to_owned())],
        )
        .await
        .unwrap();
        assert_eq!(owner, vec![Value::String(sender)]);

        receiver.unsubscribe().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut second = sessionless_signal("org.example.Events");
        second.body =
            alljoyn_wire::encode_body(Endian::Little, "s", &[Value::String("second".to_owned())])
                .unwrap();
        emitter.send(second).await.unwrap();
        let missed = tokio::time::timeout(Duration::from_millis(300), subscriber.receive()).await;
        assert!(
            missed.is_err(),
            "signal must not be delivered after RemoveMatch synced to the peer"
        );

        subscriber.disconnect().await;
        emitter.disconnect().await;
        task_a.abort();
        task_b.abort();
        let _ = task_a.await;
        let _ = task_b.await;
    }
}
