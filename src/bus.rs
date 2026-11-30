use std::sync::{
    atomic::{AtomicU32, AtomicU8, Ordering},
    Arc,
};
use std::{
    collections::HashMap,
    fmt,
    sync::{Mutex as StdMutex, MutexGuard},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs},
    sync::{broadcast, mpsc, oneshot, watch, Mutex},
    task::JoinHandle,
};

use crate::{read_message, DecodeError, EncodeError, HeaderField, Message, MessageType};

const HELLO_FLAGS: u8 = 0x02 | 0x04;
const MAX_AUTH_LINE_LEN: usize = 4096;
const STATE_NEW: u8 = 0;
const STATE_CONNECTED: u8 = 1;
const STATE_CLOSED: u8 = 2;
const OUTBOUND_CAPACITY: usize = 64;
const INBOUND_CAPACITY: usize = 64;
const SIGNAL_FLAG_SESSIONLESS: u8 = 0x10;
const SIGNAL_FLAG_GLOBAL_BROADCAST: u8 = 0x20;

enum SignalScope {
    Session(u32),
    Global,
    Sessionless,
}

pub const REQUEST_NAME_ALLOW_REPLACEMENT: u32 = 0x1;
pub const REQUEST_NAME_REPLACE_EXISTING: u32 = 0x2;
pub const REQUEST_NAME_DO_NOT_QUEUE: u32 = 0x4;

/// Well-known D-Bus error names. Unrecognized names keep their exact value in
/// [`RemoteError::error_name`] and are classified as `Other`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StandardErrorKind {
    Failed,
    NoMemory,
    ServiceUnknown,
    NameHasNoOwner,
    NoReply,
    IoError,
    BadAddress,
    NotSupported,
    LimitsExceeded,
    AccessDenied,
    AuthFailed,
    NoServer,
    Timeout,
    NoNetwork,
    AddressInUse,
    Disconnected,
    InvalidArgs,
    FileNotFound,
    FileExists,
    UnknownMethod,
    UnknownObject,
    UnknownInterface,
    UnknownProperty,
    PropertyReadOnly,
    TimedOut,
    MatchRuleNotFound,
    MatchRuleInvalid,
    SpawnExecFailed,
    SpawnForkFailed,
    SpawnChildExited,
    SpawnChildSignaled,
    SpawnFailed,
    SpawnFailedToSetup,
    SpawnConfigInvalid,
    SpawnServiceNotValid,
    SpawnServiceNotFound,
    SpawnPermissionsInvalid,
    SpawnFileInvalid,
    SpawnNoMemory,
    UnixProcessIdUnknown,
    InvalidSignature,
    InvalidFileContent,
    SelinuxSecurityContextUnknown,
    AdtAuditDataUnknown,
    ObjectPathInUse,
    InconsistentMessage,
    InteractiveAuthorizationRequired,
    NotContainer,
    Other,
}

/// Error-name families used by the AllJoyn core and standard services.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AllJoynErrorKind {
    BusStatus,
    DaemonStatus,
    Redirect,
    Service,
    Other,
}

/// Classifies a remote error while retaining its original name and text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RemoteErrorKind {
    Standard(StandardErrorKind),
    AllJoyn(AllJoynErrorKind),
    Application,
}

/// Error reply details, retaining the remote name and its optional text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteError {
    /// Exact error name from the D-Bus header, or a placeholder if absent.
    pub error_name: String,
    /// Optional human-readable text from the first string body argument.
    pub message: Option<String>,
    /// Decode failure, if the remote error body was malformed.
    pub body_decode_error: Option<String>,
    /// Classification based on the error name; unknown names are preserved.
    pub kind: RemoteErrorKind,
}

impl fmt::Display for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.error_name)?;
        if let Some(message) = &self.message {
            write!(f, ": {message}")?;
        }
        if let Some(error) = &self.body_decode_error {
            write!(f, " (could not decode remote error body: {error})")?;
        }
        Ok(())
    }
}

impl std::error::Error for RemoteError {}

#[derive(Debug)]
pub enum BusError {
    AlreadyStarted,
    NotConnected,
    NotMethodCall,
    InvalidKeepaliveInterval,
    KeepaliveAlreadyEnabled,
    Timeout,
    InvalidMethodReply(&'static str),
    ConnectionClosed,
    OutboundClosed,
    IncomingClosed,
    IncomingLagged(u64),
    Authentication(String),
    RouterRejected(RemoteError),
    RemoteError(RemoteError),
    InvalidRouterReply(&'static str),
    InvalidDiscoverySignal(&'static str),
    InvalidAboutAnnouncement(&'static str),
    InvalidSignalSubscription(&'static str),
    JoinSessionFailed(u32),
    LeaveSessionFailed(u32),
    BindSessionPortFailed(u32),
    UnbindSessionPortFailed(u32),
    ServiceNameUnavailable(String),
    InvalidServiceValue(String),
    Io(std::io::Error),
    Encode(EncodeError),
    Decode(DecodeError),
}

impl fmt::Display for BusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyStarted => f.write_str("BusAttachment has already been connected"),
            Self::NotConnected => f.write_str("BusAttachment is not connected"),
            Self::NotMethodCall => f.write_str("call() requires a method-call message"),
            Self::InvalidKeepaliveInterval => {
                f.write_str("keepalive interval must be greater than zero")
            }
            Self::KeepaliveAlreadyEnabled => f.write_str("keepalive is already enabled"),
            Self::Timeout => f.write_str("method call timed out"),
            Self::InvalidMethodReply(reason) => write!(f, "cannot reply to method call: {reason}"),
            Self::ConnectionClosed => f.write_str("connection closed before a reply arrived"),
            Self::OutboundClosed => f.write_str("outbound message queue is closed"),
            Self::IncomingClosed => f.write_str("incoming message stream is closed"),
            Self::IncomingLagged(count) => {
                write!(f, "incoming message receiver lagged by {count} messages")
            }
            Self::Authentication(reason) => write!(f, "router authentication failed: {reason}"),
            Self::RouterRejected(error) => write!(f, "router rejected Hello: {error}"),
            Self::RemoteError(error) => write!(f, "remote method failed: {error}"),
            Self::InvalidRouterReply(reason) => write!(f, "invalid router reply: {reason}"),
            Self::InvalidDiscoverySignal(reason) => {
                write!(f, "invalid AllJoyn discovery signal: {reason}")
            }
            Self::InvalidAboutAnnouncement(reason) => {
                write!(f, "invalid About Announce signal: {reason}")
            }
            Self::InvalidSignalSubscription(reason) => {
                write!(f, "invalid signal subscription: {reason}")
            }
            Self::JoinSessionFailed(disposition) => {
                write!(
                    f,
                    "joining AllJoyn session failed with disposition {disposition}"
                )
            }
            Self::LeaveSessionFailed(disposition) => {
                write!(
                    f,
                    "leaving AllJoyn session failed with disposition {disposition}"
                )
            }
            Self::BindSessionPortFailed(disposition) => {
                write!(
                    f,
                    "binding AllJoyn session port failed with disposition {disposition}"
                )
            }
            Self::UnbindSessionPortFailed(disposition) => {
                write!(
                    f,
                    "unbinding AllJoyn session port failed with disposition {disposition}"
                )
            }
            Self::ServiceNameUnavailable(name) => {
                write!(f, "AllJoyn service name {name} is already owned")
            }
            Self::InvalidServiceValue(reason) => {
                write!(f, "invalid Rust value for AllJoyn service: {reason}")
            }
            Self::Io(error) => error.fmt(f),
            Self::Encode(error) => error.fmt(f),
            Self::Decode(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for BusError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Encode(error) => Some(error),
            Self::Decode(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::RouterRejected(error) | Self::RemoteError(error) => Some(error),
            _ => None,
        }
    }
}

impl From<EncodeError> for BusError {
    fn from(error: EncodeError) -> Self {
        Self::Encode(error)
    }
}

impl From<DecodeError> for BusError {
    fn from(error: DecodeError) -> Self {
        Self::Decode(error)
    }
}

impl From<std::io::Error> for BusError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterInfo {
    pub unique_name: String,
    pub guid: String,
    /// D-Bus Hello does not negotiate the AllJoyn protocol version.
    pub protocol_version: Option<u32>,
    /// D-Bus Hello does not negotiate the name-transfer mode.
    pub name_transfer: Option<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestNameReply {
    PrimaryOwner,
    InQueue,
    Exists,
    AlreadyOwner,
    Unknown(u32),
}

impl From<u32> for RequestNameReply {
    fn from(value: u32) -> Self {
        match value {
            1 => Self::PrimaryOwner,
            2 => Self::InQueue,
            3 => Self::Exists,
            4 => Self::AlreadyOwner,
            value => Self::Unknown(value),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseNameReply {
    Released,
    NonExistent,
    NotOwner,
    Unknown(u32),
}

impl From<u32> for ReleaseNameReply {
    fn from(value: u32) -> Self {
        match value {
            1 => Self::Released,
            2 => Self::NonExistent,
            3 => Self::NotOwner,
            value => Self::Unknown(value),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FindAdvertisedNameReply {
    Success,
    AlreadyDiscovering,
    Failed,
    TransportNotAvailable,
    Unknown(u32),
}

impl From<u32> for FindAdvertisedNameReply {
    fn from(value: u32) -> Self {
        match value {
            1 => Self::Success,
            2 => Self::AlreadyDiscovering,
            3 => Self::Failed,
            4 => Self::TransportNotAvailable,
            value => Self::Unknown(value),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelFindAdvertisedNameReply {
    Success,
    Failed,
    Unknown(u32),
}

impl From<u32> for CancelFindAdvertisedNameReply {
    fn from(value: u32) -> Self {
        match value {
            1 => Self::Success,
            2 => Self::Failed,
            value => Self::Unknown(value),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryEvent {
    FoundAdvertisedName {
        name: String,
        transport: u16,
        name_prefix: String,
    },
    LostAdvertisedName {
        name: String,
        transport: u16,
        name_prefix: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AboutObjectDescription {
    pub path: String,
    pub interfaces: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AboutAnnouncement {
    pub sender: String,
    pub version: u16,
    pub session_port: u16,
    pub objects: Vec<AboutObjectDescription>,
}

/// Options used to join a session or bind an AllJoyn session port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionOptions {
    pub traffic: u8,
    pub is_multipoint: bool,
    pub proximity: u8,
    pub transports: u16,
    pub name_transfer: u8,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            traffic: 1,
            is_multipoint: false,
            proximity: 0xff,
            transports: u16::MAX,
            name_transfer: 3,
        }
    }
}

#[derive(Debug)]
pub enum SessionPortEvent {
    JoinRequested(SessionJoinRequest),
    Joined {
        session_port: u16,
        session_id: u32,
        joiner: String,
    },
    Lost {
        session_id: u32,
        reason: Option<u32>,
        disposition: Option<u32>,
    },
}

#[derive(Debug)]
pub struct SessionJoinRequest {
    pub session_port: u16,
    pub session_id: u32,
    pub joiner: String,
    pub options: SessionOptions,
    request: Message,
}

impl SessionJoinRequest {
    /// Accepts or rejects this request by replying to the router's
    /// `org.alljoyn.Bus.Peer.Session.AcceptSession` method call.
    pub async fn respond(&self, bus: &BusAttachment, accepted: bool) -> Result<(), BusError> {
        bus.reply_to_method_call(&self.request, "b", &[crate::Value::Boolean(accepted)])
            .await?;
        Ok(())
    }
}

pub struct DiscoveryReceiver {
    incoming: broadcast::Receiver<Message>,
    closed: watch::Receiver<bool>,
    name_prefix: Option<String>,
}

impl DiscoveryReceiver {
    pub async fn recv(&mut self) -> Result<DiscoveryEvent, BusError> {
        loop {
            if *self.closed.borrow() {
                return Err(BusError::ConnectionClosed);
            }
            let message = tokio::select! {
                message = self.incoming.recv() => {
                    message.map_err(|error| match error {
                        broadcast::error::RecvError::Lagged(count) => BusError::IncomingLagged(count),
                        broadcast::error::RecvError::Closed => BusError::IncomingClosed,
                    })?
                }
                changed = self.closed.changed() => {
                    if changed.is_err() || *self.closed.borrow() {
                        return Err(BusError::ConnectionClosed);
                    }
                    continue;
                }
            };
            if let Some(event) = parse_discovery_event(message)? {
                if self
                    .name_prefix
                    .as_ref()
                    .is_none_or(|prefix| discovery_prefix(&event) == prefix)
                {
                    return Ok(event);
                }
            }
        }
    }
}

pub struct SessionPortReceiver<'a> {
    bus: &'a BusAttachment,
    incoming: broadcast::Receiver<Message>,
    closed: watch::Receiver<bool>,
    session_port: u16,
    sessions: std::collections::HashSet<u32>,
}

impl SessionPortReceiver<'_> {
    /// Receives join requests and successful joins for this bound port.
    ///
    /// Handle `JoinRequested` here. `BusAttachment::receive()` filters the
    /// same `AcceptSession` call so an application dispatcher cannot reply to
    /// it a second time.
    pub async fn recv(&mut self) -> Result<SessionPortEvent, BusError> {
        loop {
            if *self.closed.borrow() {
                return Err(BusError::ConnectionClosed);
            }
            let message = tokio::select! {
                message = self.incoming.recv() => {
                    message.map_err(|error| match error {
                        broadcast::error::RecvError::Lagged(count) => BusError::IncomingLagged(count),
                        broadcast::error::RecvError::Closed => BusError::IncomingClosed,
                    })?
                }
                changed = self.closed.changed() => {
                    if changed.is_err() || *self.closed.borrow() {
                        return Err(BusError::ConnectionClosed);
                    }
                    continue;
                }
            };
            if let Some(event) =
                parse_session_port_event(message, self.session_port, &mut self.sessions)?
            {
                return Ok(event);
            }
        }
    }

    /// Replies to a join request emitted by this receiver.
    pub async fn respond_to_join(
        &self,
        request: &SessionJoinRequest,
        accepted: bool,
    ) -> Result<(), BusError> {
        if request.session_port != self.session_port {
            return Err(BusError::InvalidRouterReply(
                "join request belongs to a different session port",
            ));
        }
        request.respond(self.bus, accepted).await
    }
}

pub struct AboutAnnouncementReceiver {
    incoming: broadcast::Receiver<Message>,
    closed: watch::Receiver<bool>,
}

impl AboutAnnouncementReceiver {
    pub async fn recv(&mut self) -> Result<AboutAnnouncement, BusError> {
        loop {
            if *self.closed.borrow() {
                return Err(BusError::ConnectionClosed);
            }
            let message = tokio::select! {
                message = self.incoming.recv() => {
                    message.map_err(|error| match error {
                        broadcast::error::RecvError::Lagged(count) => BusError::IncomingLagged(count),
                        broadcast::error::RecvError::Closed => BusError::IncomingClosed,
                    })?
                }
                changed = self.closed.changed() => {
                    if changed.is_err() || *self.closed.borrow() {
                        return Err(BusError::ConnectionClosed);
                    }
                    continue;
                }
            };
            if let Some(announcement) = parse_about_announcement(message)? {
                return Ok(announcement);
            }
        }
    }
}

pub struct SignalReceiver<'a> {
    bus: &'a BusAttachment,
    incoming: broadcast::Receiver<Message>,
    closed: watch::Receiver<bool>,
    sender: Option<String>,
    path: String,
    interface: String,
    member: String,
    session_id: Option<u32>,
    match_rule: String,
    active: bool,
}

impl SignalReceiver<'_> {
    /// Receives the next signal matching this subscription.
    pub async fn recv(&mut self) -> Result<Message, BusError> {
        loop {
            if *self.closed.borrow() {
                return Err(BusError::ConnectionClosed);
            }
            let message = tokio::select! {
                message = self.incoming.recv() => {
                    message.map_err(|error| match error {
                        broadcast::error::RecvError::Lagged(count) => BusError::IncomingLagged(count),
                        broadcast::error::RecvError::Closed => BusError::IncomingClosed,
                    })?
                }
                changed = self.closed.changed() => {
                    if changed.is_err() || *self.closed.borrow() {
                        return Err(BusError::ConnectionClosed);
                    }
                    continue;
                }
            };
            if signal_matches(
                &message,
                self.sender.as_deref(),
                &self.path,
                &self.interface,
                &self.member,
                self.session_id,
            ) {
                return Ok(message);
            }
        }
    }

    /// Removes the router match. Call this when the signal is no longer needed.
    pub async fn unsubscribe(&mut self) -> Result<(), BusError> {
        if self.active {
            self.bus.remove_signal_match(&self.match_rule).await?;
            self.active = false;
        }
        Ok(())
    }
}

type PendingCalls = HashMap<u32, oneshot::Sender<Result<Message, BusError>>>;

struct Inner {
    state: AtomicU8,
    next_serial: AtomicU32,
    pending: StdMutex<PendingCalls>,
    incoming: broadcast::Sender<Message>,
    closed: watch::Sender<bool>,
    last_error: watch::Sender<Option<String>>,
    router_info: watch::Sender<Option<RouterInfo>>,
}

impl Inner {
    fn pending(&self) -> MutexGuard<'_, PendingCalls> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn close(&self, reason: Option<String>) {
        self.state.store(STATE_CLOSED, Ordering::Release);
        self.closed.send_replace(true);
        if let Some(reason) = reason {
            self.last_error.send_replace(Some(reason));
        }
    }

    fn allocate_serial(&self) -> u32 {
        loop {
            let serial = self
                .next_serial
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            if serial != 0 {
                return serial;
            }
        }
    }
}

struct PendingCallGuard<'a> {
    inner: &'a Inner,
    serial: u32,
    active: bool,
}

impl PendingCallGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PendingCallGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.inner.pending().remove(&self.serial);
        }
    }
}

struct Connection {
    outbound: mpsc::Sender<Vec<u8>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    keepalive: Option<JoinHandle<()>>,
}

/// Tokio-backed AllJoyn message endpoint over an already-established byte stream.
///
/// The caller owns transport setup and authentication; this type manages message
/// framing, request/reply routing and unsolicited incoming messages. Router
/// `org.freedesktop.DBus.Peer.Ping` calls are answered by the reader task.
pub struct BusAttachment {
    inner: Arc<Inner>,
    connection: Mutex<Option<Connection>>,
    global_guid: String,
}

/// A lightweight proxy for invoking methods on a remote object.
pub struct ProxyObject<'a> {
    bus: &'a BusAttachment,
    destination: String,
    path: String,
    session_id: Option<u32>,
}

impl ProxyObject<'_> {
    /// Associates calls made through this proxy with an established session.
    pub fn with_session_id(mut self, session_id: u32) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Calls a method using its D-Bus/AllJoyn input signature and typed arguments.
    pub async fn call_method(
        &self,
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[crate::Value],
    ) -> Result<Vec<crate::Value>, BusError> {
        let body = crate::encoder::encode_body(crate::Endian::Little, signature, arguments)?;
        let mut fields = vec![
            HeaderField::Path(self.path.clone()),
            HeaderField::Interface(interface.to_owned()),
            HeaderField::Member(member.to_owned()),
            HeaderField::Destination(self.destination.clone()),
            HeaderField::Signature(signature.to_owned()),
        ];
        if let Some(session_id) = self.session_id {
            fields.push(HeaderField::SessionId(session_id));
        }
        let reply = self
            .bus
            .call(Message {
                endian: crate::Endian::Little,
                message_type: MessageType::MethodCall,
                flags: 0,
                version: 1,
                serial: 0,
                fields,
                body,
            })
            .await?;

        if reply.message_type == MessageType::Error {
            return Err(remote_error(&reply));
        }
        if reply.message_type != MessageType::MethodReturn {
            return Err(BusError::InvalidRouterReply(
                "expected a method return or error",
            ));
        }
        Ok(reply.decode_body()?)
    }

    /// Calls a method and returns [`BusError::Timeout`] if it does not finish
    /// within `timeout`. Dropping this future also cancels its pending call.
    pub async fn call_method_with_timeout(
        &self,
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[crate::Value],
        timeout: Duration,
    ) -> Result<Vec<crate::Value>, BusError> {
        tokio::time::timeout(
            timeout,
            self.call_method(interface, member, signature, arguments),
        )
        .await
        .map_err(|_| BusError::Timeout)?
    }

    /// Calls `org.freedesktop.DBus.Introspectable.Introspect` on this object.
    pub async fn introspect(&self) -> Result<String, BusError> {
        let values = self
            .call_method("org.freedesktop.DBus.Introspectable", "Introspect", "", &[])
            .await?;
        let [crate::Value::String(xml)] = values.as_slice() else {
            return Err(BusError::InvalidRouterReply(
                "expected an introspection XML string",
            ));
        };
        Ok(xml.clone())
    }
}

impl BusAttachment {
    pub fn new() -> Self {
        let (incoming, _) = broadcast::channel(INBOUND_CAPACITY);
        let (closed, _) = watch::channel(false);
        let (last_error, _) = watch::channel(None);
        let (router_info, _) = watch::channel(None);
        Self {
            inner: Arc::new(Inner {
                state: AtomicU8::new(STATE_NEW),
                next_serial: AtomicU32::new(0),
                pending: StdMutex::new(HashMap::new()),
                incoming,
                closed,
                last_error,
                router_info,
            }),
            connection: Mutex::new(None),
            global_guid: uuid::Uuid::new_v4().simple().to_string(),
        }
    }

    /// Connects to an AllJoyn TCP router, performs ANONYMOUS SASL authentication,
    /// and completes the standard D-Bus Hello exchange.
    pub async fn connect_tcp<A>(&self, address: A) -> Result<(), BusError>
    where
        A: ToSocketAddrs,
    {
        let stream = TcpStream::connect(address).await?;
        self.connect_to_router(stream).await
    }

    pub fn global_guid(&self) -> &str {
        &self.global_guid
    }

    pub fn router_info(&self) -> Option<RouterInfo> {
        self.inner.router_info.borrow().clone()
    }

    async fn connect_to_router<S>(&self, mut stream: S) -> Result<(), BusError>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let router_guid = authenticate_anonymous(&mut stream, &self.global_guid).await?;

        let hello = dbus_hello(&self.global_guid);
        stream.write_all(&hello.encode()?).await?;
        let response = read_message(&mut stream).await?;
        let unique_name = parse_hello_reply(&response, hello.serial)?;
        let router_info = RouterInfo {
            unique_name,
            guid: router_guid,
            protocol_version: None,
            name_transfer: None,
        };
        self.inner.router_info.send_replace(Some(router_info));
        self.inner
            .next_serial
            .store(hello.serial, Ordering::Relaxed);
        self.connect_stream(stream).await
    }

    /// Attaches to an established Tokio stream. Authentication and discovery are
    /// deliberately left to a later layer.
    pub async fn connect_stream<S>(&self, stream: S) -> Result<(), BusError>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let mut connection = self.connection.lock().await;
        self.inner
            .state
            .compare_exchange(
                STATE_NEW,
                STATE_CONNECTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| BusError::AlreadyStarted)?;

        let (reader, writer) = tokio::io::split(stream);
        let (outbound, outbound_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let reader_task =
            tokio::spawn(read_loop(reader, Arc::clone(&self.inner), outbound.clone()));
        let writer_task = tokio::spawn(write_loop(writer, outbound_rx, Arc::clone(&self.inner)));
        *connection = Some(Connection {
            outbound,
            reader: reader_task,
            writer: writer_task,
            keepalive: None,
        });
        Ok(())
    }

    /// Enables periodic D-Bus Peer.Ping calls to keep an idle router connection
    /// alive. The keepalive is disabled by default and stops on disconnect.
    pub async fn enable_keepalive(&self, interval: std::time::Duration) -> Result<(), BusError> {
        if interval.is_zero() {
            return Err(BusError::InvalidKeepaliveInterval);
        }
        {
            let connection = self.connection.lock().await;
            let Some(connection) = connection.as_ref() else {
                return Err(self.disconnected_error());
            };
            if connection.keepalive.is_some() {
                return Err(BusError::KeepaliveAlreadyEnabled);
            }
        }

        self.ping_router().await?;

        let mut connection = self.connection.lock().await;
        if !self.is_connected() {
            return Err(BusError::ConnectionClosed);
        }
        let Some(connection) = connection.as_mut() else {
            return Err(self.disconnected_error());
        };
        if connection.keepalive.is_some() {
            return Err(BusError::KeepaliveAlreadyEnabled);
        }
        let inner = Arc::clone(&self.inner);
        let outbound = connection.outbound.clone();
        let unique_name = self.unique_name();
        connection.keepalive = Some(tokio::spawn(async move {
            keepalive_loop(inner, outbound, unique_name, interval).await;
        }));
        Ok(())
    }

    pub fn is_connected(&self) -> bool {
        self.inner.state.load(Ordering::Acquire) == STATE_CONNECTED
    }

    /// Returns the reason recorded when a background connection task stopped.
    pub fn last_error(&self) -> Option<String> {
        self.inner.last_error.borrow().clone()
    }

    pub fn unique_name(&self) -> Option<String> {
        self.router_info().map(|info| info.unique_name)
    }

    async fn ping_router(&self) -> Result<(), BusError> {
        let outbound = self.outbound_sender().await?;
        let unique_name = self.unique_name();
        ping_router_inner(&self.inner, &outbound, unique_name.as_deref()).await
    }

    /// Creates a proxy bound to a bus destination and object path.
    pub fn proxy_object<'a>(&'a self, destination: &str, path: &str) -> ProxyObject<'a> {
        ProxyObject {
            bus: self,
            destination: destination.to_owned(),
            path: path.to_owned(),
            session_id: None,
        }
    }

    /// Subscribes to all unsolicited messages and replies without a matching
    /// pending call, including session-port control messages.
    ///
    /// Prefer `receive()` for application dispatch; it omits `AcceptSession`
    /// calls handled through `SessionPortReceiver`.
    pub fn subscribe(&self) -> broadcast::Receiver<Message> {
        self.inner.incoming.subscribe()
    }

    /// Subscribes to AllJoyn `FoundAdvertisedName` and `LostAdvertisedName` signals.
    pub fn subscribe_discovery(&self) -> DiscoveryReceiver {
        self.discovery_receiver(None)
    }

    /// Subscribes to About `Announce` signals. Call this before `who_implements`
    /// so announcements that arrive immediately can be received.
    pub fn subscribe_about_announcements(&self) -> AboutAnnouncementReceiver {
        AboutAnnouncementReceiver {
            incoming: self.inner.incoming.subscribe(),
            closed: self.inner.closed.subscribe(),
        }
    }

    /// Registers a router match and receives one signal identified by its sender,
    /// object path, interface, and member. `session_id` filters signals from a
    /// joined session; use `None` for sessionless or otherwise unscoped signals.
    pub async fn subscribe_signal<'a>(
        &'a self,
        sender: Option<&str>,
        path: &str,
        interface: &str,
        member: &str,
        session_id: Option<u32>,
    ) -> Result<SignalReceiver<'a>, BusError> {
        let match_rule = signal_match_rule(sender, path, interface, member)?;
        let mut receiver = SignalReceiver {
            bus: self,
            incoming: self.inner.incoming.subscribe(),
            closed: self.inner.closed.subscribe(),
            sender: sender.map(str::to_owned),
            path: path.to_owned(),
            interface: interface.to_owned(),
            member: member.to_owned(),
            session_id,
            match_rule,
            active: false,
        };
        self.add_signal_match(&receiver.match_rule).await?;
        receiver.active = true;
        Ok(receiver)
    }

    /// Requests all About `Announce` signals from the router.
    pub async fn who_implements(&self) -> Result<(), BusError> {
        self.add_signal_match(
            "type='signal',interface='org.alljoyn.About',member='Announce',sessionless='t'",
        )
        .await
    }

    /// Removes the match installed by `who_implements`.
    pub async fn cancel_who_implements(&self) -> Result<(), BusError> {
        self.remove_signal_match(
            "type='signal',interface='org.alljoyn.About',member='Announce',sessionless='t'",
        )
        .await
    }

    /// Joins a remote session using the default session options.
    pub async fn join_session(&self, host: &str, port: u16) -> Result<u32, BusError> {
        self.join_session_with_options(host, port, SessionOptions::default())
            .await
    }

    /// Joins a remote session with explicitly requested session options.
    pub async fn join_session_with_options(
        &self,
        host: &str,
        port: u16,
        options: SessionOptions,
    ) -> Result<u32, BusError> {
        let body = crate::encode_body(
            crate::Endian::Little,
            "sqa{sv}",
            &[
                crate::Value::String(host.to_owned()),
                crate::Value::UInt16(port),
                session_options(options),
            ],
        )?;
        let reply = self
            .call(alljoyn_bus_call("JoinSession", "sqa{sv}", body))
            .await?;
        if reply.message_type == MessageType::Error {
            return Err(remote_error(&reply));
        }
        if reply.message_type != MessageType::MethodReturn {
            return Err(BusError::InvalidRouterReply(
                "expected a method return from JoinSession",
            ));
        }
        let args = reply.decode_body()?;
        let [crate::Value::UInt32(disposition), crate::Value::UInt32(session_id), crate::Value::Array { .. }] =
            args.as_slice()
        else {
            return Err(BusError::InvalidRouterReply(
                "expected JoinSession reply signature uua{sv}",
            ));
        };
        if *disposition != 1 || *session_id == 0 {
            return Err(BusError::JoinSessionFailed(*disposition));
        }
        Ok(*session_id)
    }

    /// Binds a local session port so remote peers can request a session.
    ///
    /// The returned receiver is subscribed before the bind request is sent, so
    /// an immediate join request cannot race past the application.
    pub async fn bind_session_port(
        &self,
        requested_port: u16,
        options: SessionOptions,
    ) -> Result<(u16, SessionPortReceiver<'_>), BusError> {
        let mut receiver = SessionPortReceiver {
            bus: self,
            incoming: self.inner.incoming.subscribe(),
            closed: self.inner.closed.subscribe(),
            session_port: requested_port,
            sessions: std::collections::HashSet::new(),
        };
        let body = crate::encode_body(
            crate::Endian::Little,
            "qa{sv}",
            &[
                crate::Value::UInt16(requested_port),
                session_options(options),
            ],
        )?;
        let reply = self
            .call(alljoyn_bus_call("BindSessionPort", "qa{sv}", body))
            .await?;
        if reply.message_type == MessageType::Error {
            return Err(remote_error(&reply));
        }
        if reply.message_type != MessageType::MethodReturn {
            return Err(BusError::InvalidRouterReply(
                "expected a method return from BindSessionPort",
            ));
        }
        let args = reply.decode_body()?;
        let [crate::Value::UInt32(disposition), crate::Value::UInt16(bound_port)] = args.as_slice()
        else {
            return Err(BusError::InvalidRouterReply(
                "expected BindSessionPort reply signature uq",
            ));
        };
        if *disposition != 1 || *bound_port == 0 {
            return Err(BusError::BindSessionPortFailed(*disposition));
        }
        receiver.session_port = *bound_port;
        Ok((*bound_port, receiver))
    }

    /// Unbinds a previously bound local session port.
    pub async fn unbind_session_port(&self, session_port: u16) -> Result<(), BusError> {
        let body = crate::encode_body(
            crate::Endian::Little,
            "q",
            &[crate::Value::UInt16(session_port)],
        )?;
        let reply = self
            .call(alljoyn_bus_call("UnbindSessionPort", "q", body))
            .await?;
        if reply.message_type == MessageType::Error {
            return Err(remote_error(&reply));
        }
        if reply.message_type != MessageType::MethodReturn {
            return Err(BusError::InvalidRouterReply(
                "expected a method return from UnbindSessionPort",
            ));
        }
        let args = reply.decode_body()?;
        let [crate::Value::UInt32(disposition)] = args.as_slice() else {
            return Err(BusError::InvalidRouterReply(
                "expected UnbindSessionPort reply signature u",
            ));
        };
        if *disposition != 1 {
            return Err(BusError::UnbindSessionPortFailed(*disposition));
        }
        Ok(())
    }

    /// Leaves a session previously returned by `join_session`.
    pub async fn leave_session(&self, session_id: u32) -> Result<(), BusError> {
        let body = crate::encode_body(
            crate::Endian::Little,
            "u",
            &[crate::Value::UInt32(session_id)],
        )?;
        let reply = self
            .call(alljoyn_bus_call("LeaveSession", "u", body))
            .await?;
        if reply.message_type == MessageType::Error {
            return Err(remote_error(&reply));
        }
        if reply.message_type != MessageType::MethodReturn {
            return Err(BusError::InvalidRouterReply(
                "expected a method return from LeaveSession",
            ));
        }
        let args = reply.decode_body()?;
        let [crate::Value::UInt32(disposition)] = args.as_slice() else {
            return Err(BusError::InvalidRouterReply(
                "expected LeaveSession reply signature u",
            ));
        };
        if *disposition != 1 {
            return Err(BusError::LeaveSessionFailed(*disposition));
        }
        Ok(())
    }

    pub async fn send(&self, mut message: Message) -> Result<u32, BusError> {
        let outbound = self.outbound_sender().await?;
        self.set_sender(&mut message);
        if message.serial == 0 {
            message.serial = self.inner.allocate_serial();
        }
        let serial = message.serial;
        let bytes = message.encode()?;
        outbound
            .send(bytes)
            .await
            .map_err(|_| BusError::OutboundClosed)?;
        if !self.is_connected() {
            return Err(BusError::ConnectionClosed);
        }
        Ok(serial)
    }

    /// Sends a typed method return for an incoming method-call message.
    ///
    /// The reply is routed to the original sender and carries the original
    /// serial and session id. The caller must pass the request received from
    /// `receive()` (or another incoming-message subscription).
    pub async fn reply_to_method_call(
        &self,
        request: &Message,
        signature: &str,
        arguments: &[crate::Value],
    ) -> Result<u32, BusError> {
        let fields = self.method_reply_fields(request, signature)?;
        let body = crate::encode_body(request.endian, signature, arguments)?;
        self.send(Message {
            endian: request.endian,
            message_type: MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: 0,
            fields,
            body,
        })
        .await
    }

    /// Sends a D-Bus/AllJoyn error reply for an incoming method call.
    pub async fn reply_with_error(
        &self,
        request: &Message,
        error_name: &str,
        description: &str,
    ) -> Result<u32, BusError> {
        if !is_valid_interface_name(error_name) {
            return Err(BusError::InvalidMethodReply(
                "error name must be a dotted interface-style name",
            ));
        }
        let mut fields = self.method_reply_fields(request, "s")?;
        fields.retain(|field| !matches!(field, HeaderField::Signature(_)));
        fields.push(HeaderField::ErrorName(error_name.to_owned()));
        fields.push(HeaderField::Signature("s".to_owned()));
        let body = crate::encode_body(
            request.endian,
            "s",
            &[crate::Value::String(description.to_owned())],
        )?;
        self.send(Message {
            endian: request.endian,
            message_type: MessageType::Error,
            flags: 0,
            version: 1,
            serial: 0,
            fields,
            body,
        })
        .await
    }

    /// Emits a typed signal.
    ///
    /// If `session_id` is `Some`, the signal is scoped to that joined session.
    /// If it is `None`, the signal is emitted as a global broadcast.
    pub async fn emit_signal(
        &self,
        path: &str,
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[crate::Value],
        session_id: Option<u32>,
    ) -> Result<u32, BusError> {
        let scope = if let Some(session_id) = session_id {
            SignalScope::Session(session_id)
        } else {
            SignalScope::Global
        };
        self.emit_signal_with_flags(path, interface, member, signature, arguments, scope)
            .await
    }

    /// Emits a global sessionless signal, which the router can retain and replay
    /// to clients that subscribe after it was sent.
    pub async fn emit_sessionless_signal(
        &self,
        path: &str,
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[crate::Value],
    ) -> Result<u32, BusError> {
        self.emit_signal_with_flags(
            path,
            interface,
            member,
            signature,
            arguments,
            SignalScope::Sessionless,
        )
        .await
    }

    async fn emit_signal_with_flags(
        &self,
        path: &str,
        interface: &str,
        member: &str,
        signature: &str,
        arguments: &[crate::Value],
        scope: SignalScope,
    ) -> Result<u32, BusError> {
        validate_signal_identity(path, interface, member)?;
        let body = crate::encode_body(crate::Endian::Little, signature, arguments)?;
        let mut fields = vec![
            HeaderField::Path(path.to_owned()),
            HeaderField::Interface(interface.to_owned()),
            HeaderField::Member(member.to_owned()),
            HeaderField::Signature(signature.to_owned()),
        ];
        let flags = match scope {
            SignalScope::Session(session_id) => {
                fields.push(HeaderField::SessionId(session_id));
                0
            }
            SignalScope::Global => SIGNAL_FLAG_GLOBAL_BROADCAST,
            SignalScope::Sessionless => SIGNAL_FLAG_SESSIONLESS | SIGNAL_FLAG_GLOBAL_BROADCAST,
        };
        self.send(Message {
            endian: crate::Endian::Little,
            message_type: MessageType::Signal,
            flags,
            version: 1,
            serial: 0,
            fields,
            body,
        })
        .await
    }

    fn method_reply_fields(
        &self,
        request: &Message,
        signature: &str,
    ) -> Result<Vec<HeaderField>, BusError> {
        if request.message_type != MessageType::MethodCall {
            return Err(BusError::InvalidMethodReply("request is not a method call"));
        }
        if request.serial == 0 {
            return Err(BusError::InvalidMethodReply(
                "request serial must not be zero",
            ));
        }
        let sender = request.fields.iter().find_map(|field| match field {
            HeaderField::Sender(sender) => Some(sender.clone()),
            _ => None,
        });
        let Some(sender) = sender else {
            return Err(BusError::InvalidMethodReply("request has no sender header"));
        };
        let mut fields = vec![
            HeaderField::ReplySerial(request.serial),
            HeaderField::Destination(sender),
            HeaderField::Signature(signature.to_owned()),
        ];
        if let Some(session_id) = request.fields.iter().find_map(|field| match field {
            HeaderField::SessionId(session_id) => Some(*session_id),
            _ => None,
        }) {
            fields.push(HeaderField::SessionId(session_id));
        }
        Ok(fields)
    }

    /// Sends a method call and resolves when its matching return or error arrives.
    pub async fn call(&self, message: Message) -> Result<Message, BusError> {
        let outbound = self.outbound_sender().await?;
        let unique_name = self.unique_name();
        call_inner(&self.inner, &outbound, unique_name.as_deref(), message).await
    }

    /// Sends a method call with a deadline, returning [`BusError::Timeout`] if
    /// no reply arrives in time. Dropping this future cancels its pending call.
    pub async fn call_with_timeout(
        &self,
        message: Message,
        timeout: Duration,
    ) -> Result<Message, BusError> {
        tokio::time::timeout(timeout, self.call(message))
            .await
            .map_err(|_| BusError::Timeout)?
    }

    /// Requests ownership of a well-known bus name.
    ///
    /// `flags` uses the `REQUEST_NAME_*` D-Bus name flags.
    pub async fn request_name(&self, name: &str, flags: u32) -> Result<RequestNameReply, BusError> {
        let body = encode_name_and_flags(name, flags)?;
        let reply = self
            .call(bus_daemon_call("RequestName", "su", body))
            .await?;
        Ok(RequestNameReply::from(parse_bus_method_u32(reply)?))
    }

    /// Releases a previously requested well-known bus name.
    pub async fn release_name(&self, name: &str) -> Result<ReleaseNameReply, BusError> {
        let body = encode_bus_string(name)?;
        let reply = self.call(bus_daemon_call("ReleaseName", "s", body)).await?;
        Ok(ReleaseNameReply::from(parse_bus_method_u32(reply)?))
    }

    /// Searches for advertised names beginning with `name_prefix`.
    ///
    /// The returned receiver is subscribed before the search request is sent, so
    /// it can observe matches the router reports immediately.
    pub async fn find_advertised_name(
        &self,
        name_prefix: &str,
    ) -> Result<(FindAdvertisedNameReply, DiscoveryReceiver), BusError> {
        let receiver = self.discovery_receiver(Some(name_prefix.to_owned()));
        let body = encode_bus_string(name_prefix)?;
        let reply = self
            .call(alljoyn_bus_call("FindAdvertisedName", "s", body))
            .await?;
        Ok((
            FindAdvertisedNameReply::from(parse_bus_method_u32(reply)?),
            receiver,
        ))
    }

    /// Stops searching for advertised names beginning with `name_prefix`.
    pub async fn cancel_find_advertised_name(
        &self,
        name_prefix: &str,
    ) -> Result<CancelFindAdvertisedNameReply, BusError> {
        let body = encode_bus_string(name_prefix)?;
        let reply = self
            .call(alljoyn_bus_call("CancelFindAdvertisedName", "s", body))
            .await?;
        Ok(CancelFindAdvertisedNameReply::from(parse_bus_method_u32(
            reply,
        )?))
    }

    async fn add_signal_match(&self, rule: &str) -> Result<(), BusError> {
        let body = encode_bus_string(rule)?;
        parse_empty_method_reply(self.call(bus_daemon_call("AddMatch", "s", body)).await?)
    }

    async fn remove_signal_match(&self, rule: &str) -> Result<(), BusError> {
        let body = encode_bus_string(rule)?;
        parse_empty_method_reply(self.call(bus_daemon_call("RemoveMatch", "s", body)).await?)
    }

    /// Receives the next application message or unmatched reply.
    ///
    /// Session-port control calls such as `AcceptSession` are delivered through
    /// `SessionPortReceiver` and are not returned here.
    pub async fn receive(&self) -> Result<Message, BusError> {
        if !self.is_connected() {
            return Err(self.disconnected_error());
        }
        let mut incoming = self.subscribe();
        let mut closed = self.inner.closed.subscribe();
        loop {
            if *closed.borrow() {
                return Err(BusError::ConnectionClosed);
            }
            tokio::select! {
                message = incoming.recv() => {
                    let message = message.map_err(|error| match error {
                        broadcast::error::RecvError::Lagged(count) => BusError::IncomingLagged(count),
                        broadcast::error::RecvError::Closed => BusError::IncomingClosed,
                    })?;
                    if is_session_accept_call(&message) {
                        continue;
                    }
                    return Ok(message);
                }
                changed = closed.changed() => {
                    if changed.is_err() || *closed.borrow() {
                        return Err(BusError::ConnectionClosed);
                    }
                }
            }
        }
    }

    pub async fn disconnect(&self) {
        self.inner.close(None);
        fail_pending(&self.inner);
        if let Some(mut connection) = self.connection.lock().await.take() {
            drop(connection.outbound);
            if let Some(keepalive) = connection.keepalive.take() {
                let _ = keepalive.await;
            }
            let _ = connection.reader.await;
            let _ = connection.writer.await;
        }
    }

    async fn outbound_sender(&self) -> Result<mpsc::Sender<Vec<u8>>, BusError> {
        if !self.is_connected() {
            return Err(self.disconnected_error());
        }
        self.connection
            .lock()
            .await
            .as_ref()
            .map(|connection| connection.outbound.clone())
            .ok_or_else(|| self.disconnected_error())
    }

    fn disconnected_error(&self) -> BusError {
        match self.inner.state.load(Ordering::Acquire) {
            STATE_NEW => BusError::NotConnected,
            _ => BusError::ConnectionClosed,
        }
    }

    fn set_sender(&self, message: &mut Message) {
        let unique_name = self.unique_name();
        insert_sender(message, unique_name.as_deref());
    }

    fn discovery_receiver(&self, name_prefix: Option<String>) -> DiscoveryReceiver {
        DiscoveryReceiver {
            incoming: self.inner.incoming.subscribe(),
            closed: self.inner.closed.subscribe(),
            name_prefix,
        }
    }
}

async fn call_inner(
    inner: &Inner,
    outbound: &mpsc::Sender<Vec<u8>>,
    unique_name: Option<&str>,
    mut message: Message,
) -> Result<Message, BusError> {
    if message.message_type != MessageType::MethodCall {
        return Err(BusError::NotMethodCall);
    }
    insert_sender(&mut message, unique_name);
    let (reply_tx, reply_rx) = oneshot::channel();
    let (serial, bytes) = {
        let mut pending = inner.pending();
        if inner.state.load(Ordering::Acquire) != STATE_CONNECTED {
            return Err(BusError::ConnectionClosed);
        }
        let serial = loop {
            let serial = inner.allocate_serial();
            if !pending.contains_key(&serial) {
                break serial;
            }
        };
        message.serial = serial;
        let bytes = message.encode()?;
        pending.insert(serial, reply_tx);
        (serial, bytes)
    };

    let mut pending_call = PendingCallGuard {
        inner,
        serial,
        active: true,
    };
    outbound
        .send(bytes)
        .await
        .map_err(|_| BusError::OutboundClosed)?;
    let result = reply_rx.await.map_err(|_| BusError::ConnectionClosed);
    pending_call.disarm();
    result?
}

fn insert_sender(message: &mut Message, unique_name: Option<&str>) {
    let Some(unique_name) = unique_name else {
        return;
    };
    let sender = HeaderField::Sender(unique_name.to_owned());
    if let Some(field) = message
        .fields
        .iter_mut()
        .find(|field| matches!(field, HeaderField::Sender(_)))
    {
        *field = sender;
    } else {
        let index = message
            .fields
            .iter()
            .position(|field| field.code() > sender.code())
            .unwrap_or(message.fields.len());
        message.fields.insert(index, sender);
    }
}

async fn keepalive_loop(
    inner: Arc<Inner>,
    outbound: mpsc::Sender<Vec<u8>>,
    unique_name: Option<String>,
    interval: std::time::Duration,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;
    let mut closed = inner.closed.subscribe();

    loop {
        if *closed.borrow() {
            break;
        }
        tokio::select! {
            _ = ticker.tick() => {
                if inner.state.load(Ordering::Acquire) != STATE_CONNECTED {
                    break;
                }
                if let Err(error) =
                    ping_router_inner(&inner, &outbound, unique_name.as_deref()).await
                {
                    if inner.state.load(Ordering::Acquire) == STATE_CONNECTED {
                        inner.close(Some(format!("router keepalive failed: {error}")));
                        fail_pending(&inner);
                    }
                    break;
                }
            }
            changed = closed.changed() => {
                if changed.is_err() || *closed.borrow() {
                    break;
                }
            }
        }
    }
}

async fn ping_router_inner(
    inner: &Inner,
    outbound: &mpsc::Sender<Vec<u8>>,
    unique_name: Option<&str>,
) -> Result<(), BusError> {
    let reply = call_inner(
        inner,
        outbound,
        unique_name,
        bus_method_call(
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus.Peer",
            "org.freedesktop.DBus",
            "Ping",
            "",
            Vec::new(),
        ),
    )
    .await?;
    if reply.message_type == MessageType::Error {
        return Err(remote_error(&reply));
    }
    if reply.message_type != MessageType::MethodReturn {
        return Err(BusError::InvalidRouterReply(
            "expected a method return from the router ping",
        ));
    }
    if !reply.decode_body()?.is_empty() {
        return Err(BusError::InvalidRouterReply(
            "expected an empty response to the router ping",
        ));
    }
    Ok(())
}

impl Default for BusAttachment {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BusAttachment {
    fn drop(&mut self) {
        self.inner.close(None);
        fail_pending(&self.inner);
    }
}

async fn read_loop<R>(mut reader: R, inner: Arc<Inner>, outbound: mpsc::Sender<Vec<u8>>)
where
    R: AsyncRead + Unpin,
{
    let mut closed = inner.closed.subscribe();
    loop {
        if *closed.borrow() {
            break;
        }
        let result = tokio::select! {
            result = read_message(&mut reader) => Some(result),
            changed = closed.changed() => {
                if changed.is_err() || *closed.borrow() {
                    None
                } else {
                    continue;
                }
            }
        };
        match result {
            Some(Ok(message)) if is_peer_ping_call(&message) => {
                if let Err(error) = reply_to_peer_ping(&inner, &outbound, message).await {
                    inner.close(Some(format!("failed to answer router ping: {error}")));
                    break;
                }
            }
            Some(Ok(message)) => route_message(&inner, message).await,
            Some(Err(error)) => {
                inner.close(Some(error.to_string()));
                break;
            }
            None => break,
        }
    }
    fail_pending(&inner);
}

fn is_peer_ping_call(message: &Message) -> bool {
    message.message_type == MessageType::MethodCall
        && matches!(
            message.field(2),
            Some(HeaderField::Interface(interface))
                if interface == "org.freedesktop.DBus.Peer"
        )
        && matches!(
            message.field(3),
            Some(HeaderField::Member(member)) if member == "Ping"
        )
}

async fn reply_to_peer_ping(
    inner: &Inner,
    outbound: &mpsc::Sender<Vec<u8>>,
    request: Message,
) -> Result<(), BusError> {
    if request.serial == 0 || !request.decode_body()?.is_empty() {
        return Err(BusError::InvalidRouterReply(
            "router Peer.Ping must have a nonzero serial and no arguments",
        ));
    }
    let destination = request.fields.iter().find_map(|field| match field {
        HeaderField::Sender(sender) => Some(sender.clone()),
        _ => None,
    });
    let Some(destination) = destination else {
        return Err(BusError::InvalidRouterReply(
            "router Peer.Ping has no sender",
        ));
    };

    let mut fields = vec![
        HeaderField::ReplySerial(request.serial),
        HeaderField::Destination(destination),
        HeaderField::Signature(String::new()),
    ];
    if let Some(session_id) = request.fields.iter().find_map(|field| match field {
        HeaderField::SessionId(session_id) => Some(*session_id),
        _ => None,
    }) {
        fields.push(HeaderField::SessionId(session_id));
    }
    let unique_name = inner
        .router_info
        .borrow()
        .as_ref()
        .map(|info| info.unique_name.clone());
    let mut reply = Message {
        endian: request.endian,
        message_type: MessageType::MethodReturn,
        flags: 0,
        version: 1,
        serial: inner.allocate_serial(),
        fields,
        body: Vec::new(),
    };
    insert_sender(&mut reply, unique_name.as_deref());
    outbound
        .send(reply.encode()?)
        .await
        .map_err(|_| BusError::OutboundClosed)
}

async fn write_loop<W>(mut writer: W, mut outbound: mpsc::Receiver<Vec<u8>>, inner: Arc<Inner>)
where
    W: AsyncWrite + Unpin,
{
    let mut closed = inner.closed.subscribe();
    loop {
        if *closed.borrow() {
            break;
        }
        let next = tokio::select! {
            message = outbound.recv() => message,
            changed = closed.changed() => {
                if changed.is_err() || *closed.borrow() {
                    None
                } else {
                    continue;
                }
            }
        };
        let Some(bytes) = next else {
            break;
        };
        if let Err(error) = writer.write_all(&bytes).await {
            inner.close(Some(error.to_string()));
            break;
        }
    }
    fail_pending(&inner);
}

async fn authenticate_anonymous<S>(stream: &mut S, global_guid: &str) -> Result<String, BusError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream.write_all(&[0]).await?;
    stream.write_all(b"AUTH ANONYMOUS\r\n").await?;
    let response = read_auth_line(stream).await?;
    let mut parts = response.split_ascii_whitespace();
    let router_guid = match (parts.next(), parts.next(), parts.next()) {
        (Some("OK"), Some(router_guid), None) if is_guid(router_guid) => router_guid.to_owned(),
        (Some("OK"), _, _) => {
            return Err(BusError::Authentication(
                "router returned an invalid GUID".to_owned(),
            ))
        }
        _ => return Err(BusError::Authentication(response)),
    };
    let begin = format!("BEGIN {global_guid}\r\n");
    stream.write_all(begin.as_bytes()).await?;
    Ok(router_guid)
}

pub(crate) async fn read_auth_line<R>(reader: &mut R) -> Result<String, BusError>
where
    R: AsyncRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let byte = reader.read_u8().await?;
        line.push(byte);
        if line.len() > MAX_AUTH_LINE_LEN {
            return Err(BusError::Authentication(
                "authentication response line is too long".to_owned(),
            ));
        }
        if byte == b'\n' {
            break;
        }
    }
    if line.len() < 2 || line[line.len() - 2..] != *b"\r\n" {
        return Err(BusError::Authentication(
            "authentication response must end in CRLF".to_owned(),
        ));
    }
    line.truncate(line.len() - 2);
    String::from_utf8(line)
        .map_err(|_| BusError::Authentication("authentication response is not ASCII".to_owned()))
}

pub(crate) fn is_guid(value: &str) -> bool {
    value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn dbus_hello(global_guid: &str) -> Message {
    let sender = format!(":{:.8}.1", global_guid);
    Message {
        endian: crate::Endian::Little,
        message_type: MessageType::MethodCall,
        flags: HELLO_FLAGS,
        version: 1,
        serial: 1,
        fields: vec![
            HeaderField::Path("/org/freedesktop/DBus".to_owned()),
            HeaderField::Interface("org.freedesktop.DBus".to_owned()),
            HeaderField::Member("Hello".to_owned()),
            HeaderField::Destination("org.freedesktop.DBus".to_owned()),
            HeaderField::Sender(sender),
        ],
        body: Vec::new(),
    }
}

fn bus_daemon_call(member: &str, signature: &str, body: Vec<u8>) -> Message {
    bus_method_call(
        "/org/freedesktop/DBus",
        "org.freedesktop.DBus",
        "org.freedesktop.DBus",
        member,
        signature,
        body,
    )
}

fn alljoyn_bus_call(member: &str, signature: &str, body: Vec<u8>) -> Message {
    bus_method_call(
        "/org/alljoyn/Bus",
        "org.alljoyn.Bus",
        "org.alljoyn.Bus",
        member,
        signature,
        body,
    )
}

fn bus_method_call(
    path: &str,
    interface: &str,
    destination: &str,
    member: &str,
    signature: &str,
    body: Vec<u8>,
) -> Message {
    Message {
        endian: crate::Endian::Little,
        message_type: MessageType::MethodCall,
        flags: 0,
        version: 1,
        serial: 0,
        fields: vec![
            HeaderField::Path(path.to_owned()),
            HeaderField::Interface(interface.to_owned()),
            HeaderField::Member(member.to_owned()),
            HeaderField::Destination(destination.to_owned()),
            HeaderField::Signature(signature.to_owned()),
        ],
        body,
    }
}

pub(crate) fn session_options(options: SessionOptions) -> crate::Value {
    use crate::{SignatureType, Value};

    let dictionary_type = SignatureType::DictEntry(
        Box::new(SignatureType::String),
        Box::new(SignatureType::Variant),
    );
    let entry = |key: &str, signature: SignatureType, value: Value| {
        Value::DictEntry(
            Box::new(Value::String(key.to_owned())),
            Box::new(Value::Variant {
                signature,
                value: Box::new(value),
            }),
        )
    };
    Value::Array {
        element_type: dictionary_type,
        values: vec![
            entry("traf", SignatureType::Byte, Value::Byte(options.traffic)),
            entry(
                "multi",
                SignatureType::Boolean,
                Value::Boolean(options.is_multipoint),
            ),
            entry("prox", SignatureType::Byte, Value::Byte(options.proximity)),
            entry(
                "trans",
                SignatureType::UInt16,
                Value::UInt16(options.transports),
            ),
            entry(
                "names",
                SignatureType::Byte,
                Value::Byte(options.name_transfer),
            ),
        ],
    }
}

fn encode_name_and_flags(name: &str, flags: u32) -> Result<Vec<u8>, crate::EncodeError> {
    let mut body = encode_bus_string(name)?;
    body.resize((body.len() + 3) & !3, 0);
    body.extend_from_slice(&flags.to_le_bytes());
    Ok(body)
}

fn encode_bus_string(value: &str) -> Result<Vec<u8>, crate::EncodeError> {
    if value.as_bytes().contains(&0) {
        return Err(crate::EncodeError::InvalidString);
    }
    let length = u32::try_from(value.len()).map_err(|_| crate::EncodeError::LengthOverflow)?;
    let mut body = Vec::with_capacity(value.len() + 5);
    body.extend_from_slice(&length.to_le_bytes());
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    Ok(body)
}

fn parse_bus_method_u32(message: Message) -> Result<u32, BusError> {
    if message.message_type == MessageType::Error {
        return Err(remote_error(&message));
    }
    if message.message_type != MessageType::MethodReturn {
        return Err(BusError::InvalidRouterReply(
            "expected a method return from the bus daemon",
        ));
    }
    let args = message.decode_body()?;
    let [crate::Value::UInt32(value)] = args.as_slice() else {
        return Err(BusError::InvalidRouterReply(
            "expected a single uint32 method result",
        ));
    };
    Ok(*value)
}

fn parse_empty_method_reply(message: Message) -> Result<(), BusError> {
    if message.message_type == MessageType::Error {
        return Err(remote_error(&message));
    }
    if message.message_type != MessageType::MethodReturn {
        return Err(BusError::InvalidRouterReply(
            "expected an empty method return",
        ));
    }
    if !message.decode_body()?.is_empty() {
        return Err(BusError::InvalidRouterReply(
            "expected a method return with no arguments",
        ));
    }
    Ok(())
}

fn remote_error(message: &Message) -> BusError {
    BusError::RemoteError(remote_error_details(message))
}

fn remote_error_details(message: &Message) -> RemoteError {
    let error_name = message
        .fields
        .iter()
        .find_map(|field| match field {
            HeaderField::ErrorName(name) => Some(name.clone()),
            _ => None,
        })
        .unwrap_or_else(|| "unknown remote error".to_owned());
    let (message_text, body_decode_error) = match message.decode_body() {
        Ok(mut values) => {
            let message = if values.is_empty() {
                None
            } else {
                match values.remove(0) {
                    crate::Value::String(message) => Some(message),
                    _ => None,
                }
            };
            (message, None)
        }
        Err(error) => (None, Some(error.to_string())),
    };
    let kind = classify_remote_error(&error_name);
    RemoteError {
        error_name,
        message: message_text,
        body_decode_error,
        kind,
    }
}

fn classify_remote_error(name: &str) -> RemoteErrorKind {
    const DBUS_ERROR_PREFIX: &str = "org.freedesktop.DBus.Error.";
    if let Some(name) = name.strip_prefix(DBUS_ERROR_PREFIX) {
        let standard_error = match name {
            "Failed" => StandardErrorKind::Failed,
            "NoMemory" => StandardErrorKind::NoMemory,
            "ServiceUnknown" => StandardErrorKind::ServiceUnknown,
            "NameHasNoOwner" => StandardErrorKind::NameHasNoOwner,
            "NoReply" => StandardErrorKind::NoReply,
            "IOError" => StandardErrorKind::IoError,
            "BadAddress" => StandardErrorKind::BadAddress,
            "NotSupported" => StandardErrorKind::NotSupported,
            "LimitsExceeded" => StandardErrorKind::LimitsExceeded,
            "AccessDenied" => StandardErrorKind::AccessDenied,
            "AuthFailed" => StandardErrorKind::AuthFailed,
            "NoServer" => StandardErrorKind::NoServer,
            "Timeout" => StandardErrorKind::Timeout,
            "NoNetwork" => StandardErrorKind::NoNetwork,
            "AddressInUse" => StandardErrorKind::AddressInUse,
            "Disconnected" => StandardErrorKind::Disconnected,
            "InvalidArgs" => StandardErrorKind::InvalidArgs,
            "FileNotFound" => StandardErrorKind::FileNotFound,
            "FileExists" => StandardErrorKind::FileExists,
            "UnknownMethod" => StandardErrorKind::UnknownMethod,
            "UnknownObject" => StandardErrorKind::UnknownObject,
            "UnknownInterface" => StandardErrorKind::UnknownInterface,
            "UnknownProperty" => StandardErrorKind::UnknownProperty,
            "PropertyReadOnly" => StandardErrorKind::PropertyReadOnly,
            "TimedOut" => StandardErrorKind::TimedOut,
            "MatchRuleNotFound" => StandardErrorKind::MatchRuleNotFound,
            "MatchRuleInvalid" => StandardErrorKind::MatchRuleInvalid,
            "Spawn.ExecFailed" => StandardErrorKind::SpawnExecFailed,
            "Spawn.ForkFailed" => StandardErrorKind::SpawnForkFailed,
            "Spawn.ChildExited" => StandardErrorKind::SpawnChildExited,
            "Spawn.ChildSignaled" => StandardErrorKind::SpawnChildSignaled,
            "Spawn.Failed" => StandardErrorKind::SpawnFailed,
            "Spawn.FailedToSetup" => StandardErrorKind::SpawnFailedToSetup,
            "Spawn.ConfigInvalid" => StandardErrorKind::SpawnConfigInvalid,
            "Spawn.ServiceNotValid" => StandardErrorKind::SpawnServiceNotValid,
            "Spawn.ServiceNotFound" => StandardErrorKind::SpawnServiceNotFound,
            "Spawn.PermissionsInvalid" => StandardErrorKind::SpawnPermissionsInvalid,
            "Spawn.FileInvalid" => StandardErrorKind::SpawnFileInvalid,
            "Spawn.NoMemory" => StandardErrorKind::SpawnNoMemory,
            "UnixProcessIdUnknown" => StandardErrorKind::UnixProcessIdUnknown,
            "InvalidSignature" => StandardErrorKind::InvalidSignature,
            "InvalidFileContent" => StandardErrorKind::InvalidFileContent,
            "SELinuxSecurityContextUnknown" => StandardErrorKind::SelinuxSecurityContextUnknown,
            "AdtAuditDataUnknown" => StandardErrorKind::AdtAuditDataUnknown,
            "ObjectPathInUse" => StandardErrorKind::ObjectPathInUse,
            "InconsistentMessage" => StandardErrorKind::InconsistentMessage,
            "InteractiveAuthorizationRequired" => {
                StandardErrorKind::InteractiveAuthorizationRequired
            }
            "NotContainer" => StandardErrorKind::NotContainer,
            _ => StandardErrorKind::Other,
        };
        return RemoteErrorKind::Standard(standard_error);
    }

    let alljoyn_error = match name {
        "org.alljoyn.Bus.ErStatus" => Some(AllJoynErrorKind::BusStatus),
        "org.alljoyn.Daemon.ErStatus" => Some(AllJoynErrorKind::DaemonStatus),
        "org.alljoyn.error.redirect" => Some(AllJoynErrorKind::Redirect),
        name if name.starts_with("org.alljoyn.Error.") => Some(AllJoynErrorKind::Service),
        name if name.starts_with("org.alljoyn.") => Some(AllJoynErrorKind::Other),
        _ => None,
    };
    alljoyn_error
        .map(RemoteErrorKind::AllJoyn)
        .unwrap_or(RemoteErrorKind::Application)
}

fn parse_hello_reply(message: &Message, serial: u32) -> Result<String, BusError> {
    if message.message_type == MessageType::Error {
        return Err(BusError::RouterRejected(remote_error_details(message)));
    }
    if message.message_type != MessageType::MethodReturn
        || !message.fields.iter().any(
            |field| matches!(field, HeaderField::ReplySerial(reply_serial) if *reply_serial == serial),
        )
    {
        return Err(BusError::InvalidRouterReply(
            "expected a method return for Hello",
        ));
    }
    let args = message.decode_body()?;
    let [crate::Value::String(unique_name)] = args.as_slice() else {
        return Err(BusError::InvalidRouterReply(
            "expected Hello reply signature s",
        ));
    };
    if !is_unique_name(unique_name) {
        return Err(BusError::InvalidRouterReply(
            "router returned an invalid unique name",
        ));
    }
    Ok(unique_name.clone())
}

fn is_unique_name(value: &str) -> bool {
    let Some(name) = value.strip_prefix(':') else {
        return false;
    };
    name.split('.').count() >= 2
        && name.split('.').all(|component| {
            !component.is_empty()
                && component
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
}

fn parse_discovery_event(message: Message) -> Result<Option<DiscoveryEvent>, BusError> {
    let is_alljoyn_bus_signal = message.message_type == MessageType::Signal
        && matches!(
            message.field(1),
            Some(HeaderField::Path(path)) if path == "/org/alljoyn/Bus"
        )
        && matches!(
            message.field(2),
            Some(HeaderField::Interface(interface)) if interface == "org.alljoyn.Bus"
        );
    if !is_alljoyn_bus_signal {
        return Ok(None);
    }

    let member = match message.field(3) {
        Some(HeaderField::Member(member)) => member.as_str(),
        _ => return Ok(None),
    };
    if !matches!(member, "FoundAdvertisedName" | "LostAdvertisedName") {
        return Ok(None);
    }

    let args = message.decode_body()?;
    let [crate::Value::String(name), crate::Value::UInt16(transport), crate::Value::String(name_prefix)] =
        args.as_slice()
    else {
        return Err(BusError::InvalidDiscoverySignal("expected signature sqs"));
    };
    let event = match member {
        "FoundAdvertisedName" => DiscoveryEvent::FoundAdvertisedName {
            name: name.clone(),
            transport: *transport,
            name_prefix: name_prefix.clone(),
        },
        "LostAdvertisedName" => DiscoveryEvent::LostAdvertisedName {
            name: name.clone(),
            transport: *transport,
            name_prefix: name_prefix.clone(),
        },
        _ => unreachable!(),
    };
    Ok(Some(event))
}

fn parse_about_announcement(message: Message) -> Result<Option<AboutAnnouncement>, BusError> {
    let is_announce = message.message_type == MessageType::Signal
        && matches!(
            message.field(1),
            Some(HeaderField::Path(path)) if path == "/About"
        )
        && matches!(
            message.field(2),
            Some(HeaderField::Interface(interface)) if interface == "org.alljoyn.About"
        )
        && matches!(
            message.field(3),
            Some(HeaderField::Member(member)) if member == "Announce"
        );
    if !is_announce {
        return Ok(None);
    }

    let sender = match message.field(7) {
        Some(HeaderField::Sender(sender)) => sender.clone(),
        _ => {
            return Err(BusError::InvalidAboutAnnouncement(
                "sender header is missing",
            ))
        }
    };
    let args = message.decode_body()?;
    let [crate::Value::UInt16(version), crate::Value::UInt16(session_port), crate::Value::Array {
        element_type: description_type,
        values: descriptions,
    }, crate::Value::Array {
        element_type: metadata_type,
        ..
    }] = args.as_slice()
    else {
        return Err(BusError::InvalidAboutAnnouncement(
            "expected signature qqa(oas)a{sv}",
        ));
    };

    let expected_description_type = crate::SignatureType::Struct(vec![
        crate::SignatureType::ObjectPath,
        crate::SignatureType::Array(Box::new(crate::SignatureType::String)),
    ]);
    if description_type != &expected_description_type
        || !matches!(metadata_type, crate::SignatureType::DictEntry(_, _))
    {
        return Err(BusError::InvalidAboutAnnouncement(
            "object descriptions or metadata have unexpected types",
        ));
    }

    let mut objects = Vec::with_capacity(descriptions.len());
    for description in descriptions {
        let crate::Value::Struct(fields) = description else {
            return Err(BusError::InvalidAboutAnnouncement(
                "object description is not a struct",
            ));
        };
        let [crate::Value::ObjectPath(path), crate::Value::Array {
            element_type: crate::SignatureType::String,
            values: interfaces,
        }] = fields.as_slice()
        else {
            return Err(BusError::InvalidAboutAnnouncement(
                "object description must contain a path and string array",
            ));
        };
        let interfaces = interfaces
            .iter()
            .map(|interface| match interface {
                crate::Value::String(interface) => Ok(interface.clone()),
                _ => Err(BusError::InvalidAboutAnnouncement(
                    "interface name is not a string",
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        objects.push(AboutObjectDescription {
            path: path.clone(),
            interfaces,
        });
    }

    Ok(Some(AboutAnnouncement {
        sender,
        version: *version,
        session_port: *session_port,
        objects,
    }))
}

fn parse_session_port_event(
    message: Message,
    bound_port: u16,
    sessions: &mut std::collections::HashSet<u32>,
) -> Result<Option<SessionPortEvent>, BusError> {
    let is_peer_session = matches!(
        message.field(1),
        Some(HeaderField::Path(path)) if path == "/org/alljoyn/Bus/Peer"
    ) && matches!(
        message.field(2),
        Some(HeaderField::Interface(interface)) if interface == "org.alljoyn.Bus.Peer.Session"
    );
    let is_bus_signal = matches!(
        message.field(1),
        Some(HeaderField::Path(path)) if path == "/org/alljoyn/Bus"
    ) && matches!(
        message.field(2),
        Some(HeaderField::Interface(interface)) if interface == "org.alljoyn.Bus"
    );
    if !is_peer_session && !is_bus_signal {
        return Ok(None);
    }

    match (message.message_type, message.field(3)) {
        (MessageType::MethodCall, Some(HeaderField::Member(member)))
            if is_peer_session && member == "AcceptSession" =>
        {
            let args = message.decode_body()?;
            let [crate::Value::UInt16(session_port), crate::Value::UInt32(session_id), crate::Value::String(joiner), options] =
                args.as_slice()
            else {
                return Err(BusError::InvalidRouterReply(
                    "expected AcceptSession signature qusa{sv}",
                ));
            };
            if *session_port != bound_port {
                return Ok(None);
            }
            Ok(Some(SessionPortEvent::JoinRequested(SessionJoinRequest {
                session_port: *session_port,
                session_id: *session_id,
                joiner: joiner.clone(),
                options: decode_session_options(options)?,
                request: message,
            })))
        }
        (MessageType::Signal, Some(HeaderField::Member(member)))
            if is_peer_session && member == "SessionJoined" =>
        {
            let args = message.decode_body()?;
            let [crate::Value::UInt16(session_port), crate::Value::UInt32(session_id), crate::Value::String(joiner)] =
                args.as_slice()
            else {
                return Err(BusError::InvalidRouterReply(
                    "expected SessionJoined signature qus",
                ));
            };
            if *session_port != bound_port {
                return Ok(None);
            }
            sessions.insert(*session_id);
            Ok(Some(SessionPortEvent::Joined {
                session_port: *session_port,
                session_id: *session_id,
                joiner: joiner.clone(),
            }))
        }
        (MessageType::Signal, Some(HeaderField::Member(member)))
            if is_bus_signal
                && matches!(
                    member.as_str(),
                    "SessionLost" | "SessionLostWithReason" | "SessionLostWithReasonAndDisposition"
                ) =>
        {
            let args = message.decode_body()?;
            let event = match (member.as_str(), args.as_slice()) {
                ("SessionLost", [crate::Value::UInt32(session_id)]) => (*session_id, None, None),
                (
                    "SessionLostWithReason",
                    [crate::Value::UInt32(session_id), crate::Value::UInt32(reason)],
                ) => (*session_id, Some(*reason), None),
                (
                    "SessionLostWithReasonAndDisposition",
                    [crate::Value::UInt32(session_id), crate::Value::UInt32(reason), crate::Value::UInt32(disposition)],
                ) => (*session_id, Some(*reason), Some(*disposition)),
                _ => {
                    return Err(BusError::InvalidRouterReply(
                        "unexpected SessionLost signal signature",
                    ))
                }
            };
            if sessions.remove(&event.0) {
                Ok(Some(SessionPortEvent::Lost {
                    session_id: event.0,
                    reason: event.1,
                    disposition: event.2,
                }))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

fn is_session_accept_call(message: &Message) -> bool {
    message.message_type == MessageType::MethodCall
        && matches!(
            message.field(1),
            Some(HeaderField::Path(path)) if path == "/org/alljoyn/Bus/Peer"
        )
        && matches!(
            message.field(2),
            Some(HeaderField::Interface(interface))
                if interface == "org.alljoyn.Bus.Peer.Session"
        )
        && matches!(
            message.field(3),
            Some(HeaderField::Member(member)) if member == "AcceptSession"
        )
}

fn decode_session_options(value: &crate::Value) -> Result<SessionOptions, BusError> {
    use crate::{SignatureType, Value};

    let Value::Array {
        element_type: SignatureType::DictEntry(key_type, value_type),
        values,
    } = value
    else {
        return Err(BusError::InvalidRouterReply(
            "session options are not an a{sv} dictionary",
        ));
    };
    if **key_type != SignatureType::String || **value_type != SignatureType::Variant {
        return Err(BusError::InvalidRouterReply(
            "session options have an unexpected dictionary type",
        ));
    }

    let mut options = SessionOptions::default();
    for entry in values {
        let Value::DictEntry(key, value) = entry else {
            return Err(BusError::InvalidRouterReply(
                "session option entry is not a dictionary entry",
            ));
        };
        let (Value::String(key), Value::Variant { value, .. }) = (key.as_ref(), value.as_ref())
        else {
            return Err(BusError::InvalidRouterReply(
                "session option entry has invalid key or variant",
            ));
        };
        match (key.as_str(), value.as_ref()) {
            ("traf", Value::Byte(value)) => options.traffic = *value,
            ("multi", Value::Boolean(value)) => options.is_multipoint = *value,
            ("prox", Value::Byte(value)) => options.proximity = *value,
            ("trans", Value::UInt16(value)) => options.transports = *value,
            ("names", Value::Byte(value)) => options.name_transfer = *value,
            _ => {}
        }
    }
    Ok(options)
}

fn signal_match_rule(
    sender: Option<&str>,
    path: &str,
    interface: &str,
    member: &str,
) -> Result<String, BusError> {
    validate_signal_identity(path, interface, member)?;
    if sender.is_some_and(|sender| {
        sender.is_empty() || sender.bytes().any(|byte| matches!(byte, b'\'' | b'\\' | 0))
    }) {
        return Err(BusError::InvalidSignalSubscription(
            "sender contains invalid match-rule characters",
        ));
    }

    let mut rule = format!("type='signal',path='{path}',interface='{interface}',member='{member}'");
    if let Some(sender) = sender {
        rule.push_str(&format!(",sender='{sender}'"));
    }
    Ok(rule)
}

fn validate_signal_identity(path: &str, interface: &str, member: &str) -> Result<(), BusError> {
    if !crate::body::is_valid_object_path(path) {
        return Err(BusError::InvalidSignalSubscription("invalid object path"));
    }
    if !is_valid_interface_name(interface) {
        return Err(BusError::InvalidSignalSubscription(
            "invalid interface name",
        ));
    }
    if !is_valid_member_name(member) {
        return Err(BusError::InvalidSignalSubscription("invalid member name"));
    }
    Ok(())
}

fn is_valid_interface_name(name: &str) -> bool {
    let parts: Vec<_> = name.split('.').collect();
    parts.len() >= 2
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().enumerate().all(|(index, byte)| {
                    if index == 0 {
                        byte.is_ascii_alphabetic() || byte == b'_'
                    } else {
                        byte.is_ascii_alphanumeric() || byte == b'_'
                    }
                })
        })
}

fn is_valid_member_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().enumerate().all(|(index, byte)| {
            if index == 0 {
                byte.is_ascii_alphabetic() || byte == b'_'
            } else {
                byte.is_ascii_alphanumeric() || byte == b'_'
            }
        })
}

fn signal_matches(
    message: &Message,
    sender: Option<&str>,
    path: &str,
    interface: &str,
    member: &str,
    session_id: Option<u32>,
) -> bool {
    message.message_type == MessageType::Signal
        && matches!(message.field(1), Some(HeaderField::Path(value)) if value == path)
        && matches!(message.field(2), Some(HeaderField::Interface(value)) if value == interface)
        && matches!(message.field(3), Some(HeaderField::Member(value)) if value == member)
        && sender.is_none_or(|sender| {
            matches!(message.field(7), Some(HeaderField::Sender(value)) if value == sender)
        })
        && session_id.is_none_or(|session_id| {
            matches!(message.field(13), Some(HeaderField::SessionId(value)) if *value == session_id)
        })
}

fn discovery_prefix(event: &DiscoveryEvent) -> &str {
    match event {
        DiscoveryEvent::FoundAdvertisedName { name_prefix, .. }
        | DiscoveryEvent::LostAdvertisedName { name_prefix, .. } => name_prefix,
    }
}

async fn route_message(inner: &Inner, message: Message) {
    if matches!(
        message.message_type,
        MessageType::MethodReturn | MessageType::Error
    ) {
        let reply_serial = message.fields.iter().find_map(|field| match field {
            HeaderField::ReplySerial(serial) => Some(*serial),
            _ => None,
        });
        if let Some(reply_serial) = reply_serial {
            if let Some(reply) = inner.pending().remove(&reply_serial) {
                let _ = reply.send(Ok(message));
                return;
            }
        }
    }
    let _ = inner.incoming.send(message);
}

fn fail_pending(inner: &Inner) {
    let mut pending = inner.pending();
    for (_, reply) in pending.drain() {
        let _ = reply.send(Err(BusError::ConnectionClosed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Endian, HeaderField, Message, Value};

    fn method_call(serial: u32) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial,
            fields: vec![
                HeaderField::Path("/test".to_owned()),
                HeaderField::Member("Ping".to_owned()),
            ],
            body: Vec::new(),
        }
    }

    fn method_reply(serial: u32, body: &[u8]) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: serial + 100,
            fields: vec![
                HeaderField::ReplySerial(serial),
                HeaderField::Signature("y".to_owned()),
            ],
            body: body.to_vec(),
        }
    }

    fn error_reply(error_name: &str, message: Option<&str>) -> Message {
        let mut fields = vec![HeaderField::ErrorName(error_name.to_owned())];
        let body = if let Some(message) = message {
            fields.push(HeaderField::Signature("s".to_owned()));
            crate::encode_body(Endian::Little, "s", &[Value::String(message.to_owned())]).unwrap()
        } else {
            Vec::new()
        };
        Message {
            endian: Endian::Little,
            message_type: MessageType::Error,
            flags: 0,
            version: 1,
            serial: 101,
            fields,
            body,
        }
    }

    #[test]
    fn remote_errors_preserve_standard_error_text() {
        let error = remote_error_details(&error_reply(
            "org.freedesktop.DBus.Error.UnknownMethod",
            Some("The requested member does not exist"),
        ));
        assert_eq!(
            error.kind,
            RemoteErrorKind::Standard(StandardErrorKind::UnknownMethod)
        );
        assert_eq!(
            error.message.as_deref(),
            Some("The requested member does not exist")
        );
        assert_eq!(
            error.to_string(),
            "org.freedesktop.DBus.Error.UnknownMethod: The requested member does not exist"
        );

        let unknown =
            remote_error_details(&error_reply("org.freedesktop.DBus.Error.FutureError", None));
        assert_eq!(
            unknown.kind,
            RemoteErrorKind::Standard(StandardErrorKind::Other)
        );
        assert_eq!(unknown.message, None);
        assert_eq!(unknown.error_name, "org.freedesktop.DBus.Error.FutureError");

        let mut malformed = error_reply("org.freedesktop.DBus.Error.Failed", None);
        malformed
            .fields
            .push(HeaderField::Signature("u".to_owned()));
        let malformed = remote_error_details(&malformed);
        assert!(malformed.body_decode_error.is_some());
        assert_eq!(malformed.error_name, "org.freedesktop.DBus.Error.Failed");
    }

    #[test]
    fn remote_errors_classify_alljoyn_names_without_losing_text() {
        let error = remote_error_details(&error_reply(
            "org.alljoyn.Bus.ErStatus",
            Some("ER_BUS_JOINSESSION_REPLY_NO_SESSION"),
        ));
        assert_eq!(
            error.kind,
            RemoteErrorKind::AllJoyn(AllJoynErrorKind::BusStatus)
        );
        assert_eq!(
            error.message.as_deref(),
            Some("ER_BUS_JOINSESSION_REPLY_NO_SESSION")
        );

        let service_error = remote_error_details(&error_reply(
            "org.alljoyn.Error.LanguageNotSupported",
            Some("The language specified is not supported"),
        ));
        assert_eq!(
            service_error.kind,
            RemoteErrorKind::AllJoyn(AllJoynErrorKind::Service)
        );
        assert_eq!(
            service_error.message.as_deref(),
            Some("The language specified is not supported")
        );
    }

    #[tokio::test]
    async fn proxy_call_returns_structured_remote_error_details() {
        let (client, mut server) = tokio::io::duplex(4096);
        let bus = BusAttachment::new();
        bus.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let request = read_message(&mut server).await.unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::Error,
                flags: 0,
                version: 1,
                serial: request.serial + 1,
                fields: vec![
                    HeaderField::ErrorName("org.alljoyn.Bus.ErStatus".to_owned()),
                    HeaderField::ReplySerial(request.serial),
                    HeaderField::Signature("s".to_owned()),
                ],
                body: crate::encode_body(
                    Endian::Little,
                    "s",
                    &[Value::String("session join rejected".to_owned())],
                )
                .unwrap(),
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let error = bus
            .proxy_object(":service.1", "/test")
            .call_method("org.example.Service", "Fail", "", &[])
            .await
            .unwrap_err();
        let BusError::RemoteError(error) = error else {
            panic!("expected a structured remote error");
        };
        assert_eq!(error.error_name, "org.alljoyn.Bus.ErStatus");
        assert_eq!(
            error.kind,
            RemoteErrorKind::AllJoyn(AllJoynErrorKind::BusStatus)
        );
        assert_eq!(error.message.as_deref(), Some("session join rejected"));

        server_task.await.unwrap();
        bus.disconnect().await;
    }

    fn method_return_u32(serial: u32, value: u32) -> Message {
        Message {
            endian: Endian::Little,
            message_type: MessageType::MethodReturn,
            flags: 0,
            version: 1,
            serial: serial + 100,
            fields: vec![
                HeaderField::ReplySerial(serial),
                HeaderField::Signature("u".to_owned()),
            ],
            body: value.to_le_bytes().to_vec(),
        }
    }

    fn discovery_signal(
        serial: u32,
        member: &str,
        name: &str,
        transport: u16,
        name_prefix: &str,
    ) -> Message {
        let mut body = encode_bus_string(name).unwrap();
        body.resize((body.len() + 1) & !1, 0);
        body.extend_from_slice(&transport.to_le_bytes());
        body.resize((body.len() + 3) & !3, 0);
        body.extend(encode_bus_string(name_prefix).unwrap());
        Message {
            endian: Endian::Little,
            message_type: MessageType::Signal,
            flags: 0,
            version: 1,
            serial,
            fields: vec![
                HeaderField::Path("/org/alljoyn/Bus".to_owned()),
                HeaderField::Interface("org.alljoyn.Bus".to_owned()),
                HeaderField::Member(member.to_owned()),
                HeaderField::Signature("sqs".to_owned()),
            ],
            body,
        }
    }

    fn about_announce(serial: u32) -> Message {
        let description_type = crate::SignatureType::Struct(vec![
            crate::SignatureType::ObjectPath,
            crate::SignatureType::Array(Box::new(crate::SignatureType::String)),
        ]);
        let metadata_type = crate::SignatureType::DictEntry(
            Box::new(crate::SignatureType::String),
            Box::new(crate::SignatureType::Variant),
        );
        let body = crate::encode_body(
            Endian::Little,
            "qqa(oas)a{sv}",
            &[
                crate::Value::UInt16(1),
                crate::Value::UInt16(42),
                crate::Value::Array {
                    element_type: description_type,
                    values: vec![crate::Value::Struct(vec![
                        crate::Value::ObjectPath("/org/example".to_owned()),
                        crate::Value::Array {
                            element_type: crate::SignatureType::String,
                            values: vec![crate::Value::String("org.example.Interface".to_owned())],
                        },
                    ])],
                },
                crate::Value::Array {
                    element_type: metadata_type,
                    values: Vec::new(),
                },
            ],
        )
        .unwrap();
        Message {
            endian: Endian::Little,
            message_type: MessageType::Signal,
            flags: 0,
            version: 1,
            serial,
            fields: vec![
                HeaderField::Path("/About".to_owned()),
                HeaderField::Interface("org.alljoyn.About".to_owned()),
                HeaderField::Member("Announce".to_owned()),
                HeaderField::Sender(":service.1".to_owned()),
                HeaderField::Signature("qqa(oas)a{sv}".to_owned()),
            ],
            body,
        }
    }

    #[tokio::test]
    async fn method_call_routes_the_matching_reply() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let call = read_message(&mut server).await.unwrap();
            let reply_serial = call.serial;
            let reply = method_reply(reply_serial, &[7]);
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let reply = attachment.call(method_call(0)).await.unwrap();
        assert_eq!(reply.decode_body().unwrap(), [crate::Value::Byte(7)]);
        server_task.await.unwrap();
        attachment.disconnect().await;
        assert!(!attachment.is_connected());
    }

    #[tokio::test]
    async fn method_call_timeouts_remove_pending_entries() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            read_message(&mut server).await.unwrap();
            read_message(&mut server).await.unwrap();
            std::future::pending::<()>().await;
        });

        assert!(matches!(
            attachment
                .call_with_timeout(method_call(0), Duration::from_millis(10))
                .await,
            Err(BusError::Timeout)
        ));
        assert!(attachment.inner.pending().is_empty());

        assert!(matches!(
            attachment
                .proxy_object(":service.1", "/test")
                .call_method_with_timeout(
                    "org.example.Test",
                    "Ping",
                    "",
                    &[],
                    Duration::from_millis(10)
                )
                .await,
            Err(BusError::Timeout)
        ));
        assert!(attachment.inner.pending().is_empty());

        server_task.abort();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn dropping_a_method_call_future_removes_its_pending_entry() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = std::sync::Arc::new(BusAttachment::new());
        attachment.connect_stream(client).await.unwrap();

        let (request_received, request_received_rx) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            read_message(&mut server).await.unwrap();
            let _ = request_received.send(());
            std::future::pending::<()>().await;
        });

        let call_attachment = std::sync::Arc::clone(&attachment);
        let call_task = tokio::spawn(async move { call_attachment.call(method_call(0)).await });
        request_received_rx.await.unwrap();
        assert_eq!(attachment.inner.pending().len(), 1);

        call_task.abort();
        assert!(call_task.await.unwrap_err().is_cancelled());
        assert!(attachment.inner.pending().is_empty());

        server_task.abort();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn disconnect_fails_pending_method_calls() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = std::sync::Arc::new(BusAttachment::new());
        attachment.connect_stream(client).await.unwrap();

        let (request_received, request_received_rx) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            read_message(&mut server).await.unwrap();
            let _ = request_received.send(());
            std::future::pending::<()>().await;
        });

        let call_attachment = std::sync::Arc::clone(&attachment);
        let call_task = tokio::spawn(async move { call_attachment.call(method_call(0)).await });
        request_received_rx.await.unwrap();
        assert_eq!(attachment.inner.pending().len(), 1);

        attachment.disconnect().await;
        assert!(matches!(
            call_task.await.unwrap(),
            Err(BusError::ConnectionClosed)
        ));
        assert!(attachment.inner.pending().is_empty());

        server_task.abort();
    }

    #[tokio::test]
    async fn automatically_replies_to_router_peer_ping() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        attachment.inner.router_info.send_replace(Some(RouterInfo {
            unique_name: ":client.1".to_owned(),
            guid: "0123456789abcdef0123456789abcdef".to_owned(),
            protocol_version: None,
            name_transfer: None,
        }));

        let server_task = tokio::spawn(async move {
            let ping = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodCall,
                flags: 0,
                version: 1,
                serial: 77,
                fields: vec![
                    HeaderField::Path("/".to_owned()),
                    HeaderField::Interface("org.freedesktop.DBus.Peer".to_owned()),
                    HeaderField::Member("Ping".to_owned()),
                    HeaderField::Sender(":router.1".to_owned()),
                    HeaderField::Signature(String::new()),
                ],
                body: Vec::new(),
            };
            server.write_all(&ping.encode().unwrap()).await.unwrap();

            let reply = read_message(&mut server).await.unwrap();
            assert_eq!(reply.message_type, MessageType::MethodReturn);
            assert_eq!(reply.field(5), Some(&HeaderField::ReplySerial(77)));
            assert_eq!(
                reply.field(6),
                Some(&HeaderField::Destination(":router.1".to_owned()))
            );
            assert_eq!(
                reply.field(7),
                Some(&HeaderField::Sender(":client.1".to_owned()))
            );
            assert_eq!(reply.field(8), Some(&HeaderField::Signature(String::new())));
            assert!(reply.decode_body().unwrap().is_empty());
        });

        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn keepalive_pings_router_immediately_and_periodically() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        assert!(matches!(
            attachment.enable_keepalive(std::time::Duration::ZERO).await,
            Err(BusError::InvalidKeepaliveInterval)
        ));

        let (pings_seen_tx, pings_seen_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let server_task = tokio::spawn(async move {
            for _ in 0..2 {
                let ping = read_message(&mut server).await.unwrap();
                assert_eq!(
                    ping.field(2),
                    Some(&HeaderField::Interface(
                        "org.freedesktop.DBus.Peer".to_owned()
                    ))
                );
                assert_eq!(ping.field(3), Some(&HeaderField::Member("Ping".to_owned())));
                assert!(ping.decode_body().unwrap().is_empty());

                let reply = Message {
                    endian: Endian::Little,
                    message_type: MessageType::MethodReturn,
                    flags: 0,
                    version: 1,
                    serial: 100,
                    fields: vec![
                        HeaderField::ReplySerial(ping.serial),
                        HeaderField::Signature(String::new()),
                    ],
                    body: Vec::new(),
                };
                server.write_all(&reply.encode().unwrap()).await.unwrap();
            }
            pings_seen_tx.send(()).unwrap();
            let _ = finish_rx.await;
        });

        attachment
            .enable_keepalive(std::time::Duration::from_millis(20))
            .await
            .unwrap();
        assert!(matches!(
            attachment
                .enable_keepalive(std::time::Duration::from_millis(20))
                .await,
            Err(BusError::KeepaliveAlreadyEnabled)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), pings_seen_rx)
            .await
            .unwrap()
            .unwrap();

        finish_tx.send(()).unwrap();
        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn replies_to_method_call_with_original_sender_serial_and_session() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let request = Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 37,
            fields: vec![
                HeaderField::Sender(":caller.1".to_owned()),
                HeaderField::SessionId(99),
            ],
            body: Vec::new(),
        };
        attachment
            .reply_to_method_call(&request, "s", &[crate::Value::String("ok".to_owned())])
            .await
            .unwrap();
        let reply = read_message(&mut server).await.unwrap();
        assert_eq!(reply.message_type, MessageType::MethodReturn);
        assert_eq!(reply.field(5), Some(&HeaderField::ReplySerial(37)));
        assert_eq!(
            reply.field(6),
            Some(&HeaderField::Destination(":caller.1".to_owned()))
        );
        assert_eq!(reply.field(13), Some(&HeaderField::SessionId(99)));
        assert_eq!(
            reply.decode_body().unwrap(),
            [crate::Value::String("ok".to_owned())]
        );

        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn emits_typed_global_and_session_signals() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        attachment
            .emit_signal(
                "/test",
                "org.example.Interface",
                "Changed",
                "u",
                &[crate::Value::UInt32(7)],
                None,
            )
            .await
            .unwrap();
        let global = read_message(&mut server).await.unwrap();
        assert_eq!(global.message_type, MessageType::Signal);
        assert_eq!(global.flags & 0x20, 0x20);
        assert_eq!(global.field(13), None);
        assert_eq!(global.decode_body().unwrap(), [crate::Value::UInt32(7)]);

        attachment
            .emit_sessionless_signal(
                "/About",
                "org.alljoyn.About",
                "Announce",
                "s",
                &[crate::Value::String("announcement".to_owned())],
            )
            .await
            .unwrap();
        let sessionless = read_message(&mut server).await.unwrap();
        assert_eq!(
            sessionless.flags & (SIGNAL_FLAG_SESSIONLESS | SIGNAL_FLAG_GLOBAL_BROADCAST),
            SIGNAL_FLAG_SESSIONLESS | SIGNAL_FLAG_GLOBAL_BROADCAST
        );
        assert_eq!(sessionless.field(13), None);
        assert_eq!(
            sessionless.decode_body().unwrap(),
            [crate::Value::String("announcement".to_owned())]
        );

        attachment
            .emit_signal(
                "/test",
                "org.example.Interface",
                "Changed",
                "u",
                &[crate::Value::UInt32(8)],
                Some(42),
            )
            .await
            .unwrap();
        let session = read_message(&mut server).await.unwrap();
        assert_eq!(session.flags & 0x20, 0);
        assert_eq!(session.field(13), Some(&HeaderField::SessionId(42)));
        assert_eq!(session.decode_body().unwrap(), [crate::Value::UInt32(8)]);

        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn proxy_encodes_method_arguments_and_introspects_objects() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        let proxy = attachment.proxy_object("org.example.Test", "/test");

        let server_task = tokio::spawn(async move {
            let call = read_message(&mut server).await.unwrap();
            assert_eq!(call.field(1), Some(&HeaderField::Path("/test".to_owned())));
            assert_eq!(
                call.field(2),
                Some(&HeaderField::Interface("org.example.Interface".to_owned()))
            );
            assert_eq!(call.field(3), Some(&HeaderField::Member("Echo".to_owned())));
            assert_eq!(
                call.decode_body().unwrap(),
                [crate::Value::String("hello".to_owned())]
            );
            let body = crate::encode_body(
                Endian::Little,
                "s",
                &[crate::Value::String("hello".to_owned())],
            )
            .unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 100,
                fields: vec![
                    HeaderField::ReplySerial(call.serial),
                    HeaderField::Signature("s".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            let call = read_message(&mut server).await.unwrap();
            assert_eq!(
                call.field(2),
                Some(&HeaderField::Interface(
                    "org.freedesktop.DBus.Introspectable".to_owned()
                ))
            );
            assert_eq!(
                call.field(3),
                Some(&HeaderField::Member("Introspect".to_owned()))
            );
            let xml = "<node><interface name=\"org.example.Interface\"/></node>";
            let body =
                crate::encode_body(Endian::Little, "s", &[crate::Value::String(xml.to_owned())])
                    .unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 101,
                fields: vec![
                    HeaderField::ReplySerial(call.serial),
                    HeaderField::Signature("s".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        assert_eq!(
            proxy
                .call_method(
                    "org.example.Interface",
                    "Echo",
                    "s",
                    &[crate::Value::String("hello".to_owned())],
                )
                .await
                .unwrap(),
            [crate::Value::String("hello".to_owned())]
        );
        assert_eq!(
            proxy.introspect().await.unwrap(),
            "<node><interface name=\"org.example.Interface\"/></node>"
        );

        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn binds_port_accepts_join_and_receives_session_joined_event() {
        let (client, mut server) = tokio::io::duplex(8192);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let bind = read_message(&mut server).await.unwrap();
            assert_eq!(
                bind.field(3),
                Some(&HeaderField::Member("BindSessionPort".to_owned()))
            );
            assert_eq!(
                bind.decode_body().unwrap(),
                [
                    crate::Value::UInt16(0),
                    session_options(SessionOptions::default()),
                ]
            );
            let body = crate::encode_body(
                Endian::Little,
                "uq",
                &[crate::Value::UInt32(1), crate::Value::UInt16(42)],
            )
            .unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 100,
                fields: vec![
                    HeaderField::ReplySerial(bind.serial),
                    HeaderField::Signature("uq".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            let accept = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodCall,
                flags: 0,
                version: 1,
                serial: 55,
                fields: vec![
                    HeaderField::Path("/org/alljoyn/Bus/Peer".to_owned()),
                    HeaderField::Interface("org.alljoyn.Bus.Peer.Session".to_owned()),
                    HeaderField::Member("AcceptSession".to_owned()),
                    HeaderField::Sender(":router.1".to_owned()),
                    HeaderField::Signature("qusa{sv}".to_owned()),
                ],
                body: crate::encode_body(
                    Endian::Little,
                    "qusa{sv}",
                    &[
                        crate::Value::UInt16(42),
                        crate::Value::UInt32(991),
                        crate::Value::String(":joiner.1".to_owned()),
                        session_options(SessionOptions::default()),
                    ],
                )
                .unwrap(),
            };
            server.write_all(&accept.encode().unwrap()).await.unwrap();

            let response = read_message(&mut server).await.unwrap();
            assert_eq!(response.message_type, MessageType::MethodReturn);
            assert_eq!(response.field(5), Some(&HeaderField::ReplySerial(55)));
            assert_eq!(
                response.decode_body().unwrap(),
                [crate::Value::Boolean(true)]
            );

            let joined = Message {
                endian: Endian::Little,
                message_type: MessageType::Signal,
                flags: 0,
                version: 1,
                serial: 56,
                fields: vec![
                    HeaderField::Path("/org/alljoyn/Bus/Peer".to_owned()),
                    HeaderField::Interface("org.alljoyn.Bus.Peer.Session".to_owned()),
                    HeaderField::Member("SessionJoined".to_owned()),
                    HeaderField::Signature("qus".to_owned()),
                ],
                body: crate::encode_body(
                    Endian::Little,
                    "qus",
                    &[
                        crate::Value::UInt16(42),
                        crate::Value::UInt32(991),
                        crate::Value::String(":joiner.1".to_owned()),
                    ],
                )
                .unwrap(),
            };
            server.write_all(&joined.encode().unwrap()).await.unwrap();

            let lost = Message {
                endian: Endian::Little,
                message_type: MessageType::Signal,
                flags: 0,
                version: 1,
                serial: 57,
                fields: vec![
                    HeaderField::Path("/org/alljoyn/Bus".to_owned()),
                    HeaderField::Interface("org.alljoyn.Bus".to_owned()),
                    HeaderField::Member("SessionLostWithReasonAndDisposition".to_owned()),
                    HeaderField::Signature("uuu".to_owned()),
                ],
                body: crate::encode_body(
                    Endian::Little,
                    "uuu",
                    &[
                        crate::Value::UInt32(991),
                        crate::Value::UInt32(2),
                        crate::Value::UInt32(1),
                    ],
                )
                .unwrap(),
            };
            server.write_all(&lost.encode().unwrap()).await.unwrap();

            let unbind = read_message(&mut server).await.unwrap();
            assert_eq!(
                unbind.field(3),
                Some(&HeaderField::Member("UnbindSessionPort".to_owned()))
            );
            assert_eq!(unbind.decode_body().unwrap(), [crate::Value::UInt16(42)]);
            let body = crate::encode_body(Endian::Little, "u", &[crate::Value::UInt32(1)]).unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 101,
                fields: vec![
                    HeaderField::ReplySerial(unbind.serial),
                    HeaderField::Signature("u".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let (port, mut receiver) = attachment
            .bind_session_port(0, SessionOptions::default())
            .await
            .unwrap();
        assert_eq!(port, 42);
        let SessionPortEvent::JoinRequested(request) = receiver.recv().await.unwrap() else {
            panic!("expected session join request");
        };
        assert_eq!(request.joiner, ":joiner.1");
        assert_eq!(request.session_id, 991);
        assert_eq!(request.options, SessionOptions::default());
        receiver.respond_to_join(&request, true).await.unwrap();
        assert!(matches!(
            receiver.recv().await.unwrap(),
            SessionPortEvent::Joined {
                session_port: 42,
                session_id: 991,
                joiner,
            } if joiner == ":joiner.1"
        ));
        assert!(matches!(
            receiver.recv().await.unwrap(),
            SessionPortEvent::Lost {
                session_id: 991,
                reason: Some(2),
                disposition: Some(1),
            }
        ));
        attachment.unbind_session_port(port).await.unwrap();

        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn joins_and_leaves_a_session_and_uses_its_id_for_proxy_calls() {
        let (client, mut server) = tokio::io::duplex(8192);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        let options = SessionOptions {
            traffic: 1,
            is_multipoint: true,
            proximity: 1,
            transports: 4,
            name_transfer: 1,
        };

        let server_task = tokio::spawn(async move {
            let join = read_message(&mut server).await.unwrap();
            assert_eq!(
                join.field(3),
                Some(&HeaderField::Member("JoinSession".to_owned()))
            );
            assert_eq!(
                join.decode_body().unwrap(),
                [
                    crate::Value::String(":service.1".to_owned()),
                    crate::Value::UInt16(42),
                    session_options(options),
                ]
            );
            let body = crate::encode_body(
                Endian::Little,
                "uua{sv}",
                &[
                    crate::Value::UInt32(1),
                    crate::Value::UInt32(1234),
                    session_options(options),
                ],
            )
            .unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 100,
                fields: vec![
                    HeaderField::ReplySerial(join.serial),
                    HeaderField::Signature("uua{sv}".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            let call = read_message(&mut server).await.unwrap();
            assert_eq!(call.field(13), Some(&HeaderField::SessionId(1234)));
            let body = crate::encode_body(Endian::Little, "", &[]).unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 101,
                fields: vec![
                    HeaderField::ReplySerial(call.serial),
                    HeaderField::Signature("".to_owned()),
                    HeaderField::SessionId(1234),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            let leave = read_message(&mut server).await.unwrap();
            assert_eq!(
                leave.field(3),
                Some(&HeaderField::Member("LeaveSession".to_owned()))
            );
            assert_eq!(leave.decode_body().unwrap(), [crate::Value::UInt32(1234)]);
            let body = crate::encode_body(Endian::Little, "u", &[crate::Value::UInt32(1)]).unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 102,
                fields: vec![
                    HeaderField::ReplySerial(leave.serial),
                    HeaderField::Signature("u".to_owned()),
                ],
                body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let session_id = attachment
            .join_session_with_options(":service.1", 42, options)
            .await
            .unwrap();
        assert_eq!(session_id, 1234);
        let result = attachment
            .proxy_object(":service.1", "/org/example")
            .with_session_id(session_id)
            .call_method("org.example.Interface", "Ping", "", &[])
            .await
            .unwrap();
        assert!(result.is_empty());
        attachment.leave_session(session_id).await.unwrap();

        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[test]
    fn parses_about_announcement_object_paths_and_interfaces() {
        assert_eq!(
            parse_about_announcement(about_announce(1)).unwrap(),
            Some(AboutAnnouncement {
                sender: ":service.1".to_owned(),
                version: 1,
                session_port: 42,
                objects: vec![AboutObjectDescription {
                    path: "/org/example".to_owned(),
                    interfaces: vec!["org.example.Interface".to_owned()],
                }],
            })
        );
    }

    #[tokio::test]
    async fn who_implements_registers_and_removes_the_about_match_rule() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            for expected_member in ["AddMatch", "RemoveMatch"] {
                let request = read_message(&mut server).await.unwrap();
                assert_eq!(
                    request.field(3),
                    Some(&HeaderField::Member(expected_member.to_owned()))
                );
                assert_eq!(
                    request.decode_body().unwrap(),
                    [crate::Value::String(
                        "type='signal',interface='org.alljoyn.About',member='Announce',sessionless='t'"
                            .to_owned()
                    )]
                );
                let body = crate::encode_body(Endian::Little, "", &[]).unwrap();
                let reply = Message {
                    endian: Endian::Little,
                    message_type: MessageType::MethodReturn,
                    flags: 0,
                    version: 1,
                    serial: 100,
                    fields: vec![
                        HeaderField::ReplySerial(request.serial),
                        HeaderField::Signature("".to_owned()),
                    ],
                    body,
                };
                server.write_all(&reply.encode().unwrap()).await.unwrap();
            }
        });

        attachment.who_implements().await.unwrap();
        attachment.cancel_who_implements().await.unwrap();
        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn signal_subscription_registers_filters_and_removes_router_match() {
        let (client, mut server) = tokio::io::duplex(8192);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let server_task = tokio::spawn(async move {
            let add_match = read_message(&mut server).await.unwrap();
            let expected_rule = "type='signal',path='/test',interface='org.example.Interface',member='Changed',sender=':service.1'";
            assert_eq!(
                add_match.decode_body().unwrap(),
                [crate::Value::String(expected_rule.to_owned())]
            );
            let empty_body = crate::encode_body(Endian::Little, "", &[]).unwrap();
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 100,
                fields: vec![
                    HeaderField::ReplySerial(add_match.serial),
                    HeaderField::Signature("".to_owned()),
                ],
                body: empty_body.clone(),
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            for (sender, session_id) in [(":service.1", 41), (":other.1", 42), (":service.1", 42)] {
                let body = crate::encode_body(
                    Endian::Little,
                    "s",
                    &[crate::Value::String(format!("session-{session_id}"))],
                )
                .unwrap();
                let signal = Message {
                    endian: Endian::Little,
                    message_type: MessageType::Signal,
                    flags: 0,
                    version: 1,
                    serial: session_id,
                    fields: vec![
                        HeaderField::Path("/test".to_owned()),
                        HeaderField::Interface("org.example.Interface".to_owned()),
                        HeaderField::Member("Changed".to_owned()),
                        HeaderField::Sender(sender.to_owned()),
                        HeaderField::Signature("s".to_owned()),
                        HeaderField::SessionId(session_id),
                    ],
                    body,
                };
                server.write_all(&signal.encode().unwrap()).await.unwrap();
            }

            let remove_match = read_message(&mut server).await.unwrap();
            assert_eq!(
                remove_match.field(3),
                Some(&HeaderField::Member("RemoveMatch".to_owned()))
            );
            assert_eq!(
                remove_match.decode_body().unwrap(),
                [crate::Value::String(expected_rule.to_owned())]
            );
            let reply = Message {
                endian: Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 101,
                fields: vec![
                    HeaderField::ReplySerial(remove_match.serial),
                    HeaderField::Signature("".to_owned()),
                ],
                body: empty_body,
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();
        });

        let mut signals = attachment
            .subscribe_signal(
                Some(":service.1"),
                "/test",
                "org.example.Interface",
                "Changed",
                Some(42),
            )
            .await
            .unwrap();
        let signal = signals.recv().await.unwrap();
        assert_eq!(
            signal.decode_body().unwrap(),
            [crate::Value::String("session-42".to_owned())]
        );
        signals.unsubscribe().await.unwrap();

        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn requests_and_releases_a_bus_name() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        attachment.inner.router_info.send_replace(Some(RouterInfo {
            unique_name: ":client.1".to_owned(),
            guid: "0123456789abcdef0123456789abcdef".to_owned(),
            protocol_version: None,
            name_transfer: None,
        }));

        let server_task = tokio::spawn(async move {
            let request = read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(3),
                Some(&HeaderField::Member("RequestName".to_owned()))
            );
            assert_eq!(
                request.field(7),
                Some(&HeaderField::Sender(":client.1".to_owned()))
            );
            assert_eq!(
                request.field(8),
                Some(&HeaderField::Signature("su".to_owned()))
            );
            assert_eq!(
                request.decode_body().unwrap(),
                [
                    crate::Value::String("org.example.Test".to_owned()),
                    crate::Value::UInt32(4),
                ]
            );
            server
                .write_all(&method_return_u32(request.serial, 1).encode().unwrap())
                .await
                .unwrap();

            let request = read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(3),
                Some(&HeaderField::Member("ReleaseName".to_owned()))
            );
            assert_eq!(
                request.field(7),
                Some(&HeaderField::Sender(":client.1".to_owned()))
            );
            assert_eq!(
                request.decode_body().unwrap(),
                [crate::Value::String("org.example.Test".to_owned())]
            );
            server
                .write_all(&method_return_u32(request.serial, 1).encode().unwrap())
                .await
                .unwrap();
        });

        assert_eq!(
            attachment
                .request_name("org.example.Test", 4)
                .await
                .unwrap(),
            RequestNameReply::PrimaryOwner
        );
        assert_eq!(
            attachment.release_name("org.example.Test").await.unwrap(),
            ReleaseNameReply::Released
        );
        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn finds_and_cancels_advertised_names_and_receives_discovery_signals() {
        let (client, mut server) = tokio::io::duplex(8192);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        attachment.inner.router_info.send_replace(Some(RouterInfo {
            unique_name: ":client.1".to_owned(),
            guid: "0123456789abcdef0123456789abcdef".to_owned(),
            protocol_version: None,
            name_transfer: None,
        }));

        let server_task = tokio::spawn(async move {
            let request = read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(1),
                Some(&HeaderField::Path("/org/alljoyn/Bus".to_owned()))
            );
            assert_eq!(
                request.field(2),
                Some(&HeaderField::Interface("org.alljoyn.Bus".to_owned()))
            );
            assert_eq!(
                request.field(3),
                Some(&HeaderField::Member("FindAdvertisedName".to_owned()))
            );
            assert_eq!(
                request.field(7),
                Some(&HeaderField::Sender(":client.1".to_owned()))
            );
            assert_eq!(
                request.decode_body().unwrap(),
                [crate::Value::String("org.example".to_owned())]
            );

            let reply = method_return_u32(request.serial, 1).encode().unwrap();
            let unrelated = discovery_signal(
                40,
                "FoundAdvertisedName",
                "org.other.Service",
                0x0010,
                "org.other",
            )
            .encode()
            .unwrap();
            let found = discovery_signal(
                41,
                "FoundAdvertisedName",
                "org.example.Service",
                0x0010,
                "org.example",
            )
            .encode()
            .unwrap();
            let lost = discovery_signal(
                42,
                "LostAdvertisedName",
                "org.example.Service",
                0x0010,
                "org.example",
            )
            .encode()
            .unwrap();
            for frame in [reply, unrelated, found, lost] {
                server.write_all(&frame).await.unwrap();
            }

            let request = read_message(&mut server).await.unwrap();
            assert_eq!(
                request.field(3),
                Some(&HeaderField::Member("CancelFindAdvertisedName".to_owned()))
            );
            assert_eq!(
                request.decode_body().unwrap(),
                [crate::Value::String("org.example".to_owned())]
            );
            server
                .write_all(&method_return_u32(request.serial, 1).encode().unwrap())
                .await
                .unwrap();
        });

        let (reply, mut discovery) = attachment
            .find_advertised_name("org.example")
            .await
            .unwrap();
        assert_eq!(reply, FindAdvertisedNameReply::Success);
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::FoundAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0010,
                name_prefix: "org.example".to_owned(),
            }
        );
        assert_eq!(
            discovery.recv().await.unwrap(),
            DiscoveryEvent::LostAdvertisedName {
                name: "org.example.Service".to_owned(),
                transport: 0x0010,
                name_prefix: "org.example".to_owned(),
            }
        );
        assert_eq!(
            attachment
                .cancel_find_advertised_name("org.example")
                .await
                .unwrap(),
            CancelFindAdvertisedNameReply::Success
        );
        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn unsolicited_messages_are_received() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let signal = Message {
            endian: Endian::Little,
            message_type: MessageType::Signal,
            flags: 0,
            version: 1,
            serial: 10,
            fields: Vec::new(),
            body: Vec::new(),
        };
        server.write_all(&signal.encode().unwrap()).await.unwrap();
        let received = attachment.receive().await.unwrap();
        assert_eq!(received.serial, signal.serial);
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn receive_skips_accept_session_calls_owned_by_session_receiver() {
        let (client, mut server) = tokio::io::duplex(8192);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();

        let accept_session = Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 10,
            fields: vec![
                HeaderField::Path("/org/alljoyn/Bus/Peer".to_owned()),
                HeaderField::Interface("org.alljoyn.Bus.Peer.Session".to_owned()),
                HeaderField::Member("AcceptSession".to_owned()),
            ],
            body: Vec::new(),
        };
        let application_call = Message {
            endian: Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 11,
            fields: vec![
                HeaderField::Path("/org/example/Service".to_owned()),
                HeaderField::Interface("org.example.Service".to_owned()),
                HeaderField::Member("Echo".to_owned()),
            ],
            body: Vec::new(),
        };
        let (close_server, keep_server_open) = oneshot::channel();
        let server_task = tokio::spawn(async move {
            for message in [accept_session, application_call] {
                server.write_all(&message.encode().unwrap()).await.unwrap();
            }
            let _ = keep_server_open.await;
        });

        let received = attachment.receive().await.unwrap();
        assert_eq!(
            received.field(3),
            Some(&HeaderField::Member("Echo".to_owned()))
        );
        close_server.send(()).unwrap();
        server_task.await.unwrap();
        attachment.disconnect().await;
    }

    #[tokio::test]
    async fn discovery_receiver_ends_when_attachment_disconnects() {
        let (client, _server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        attachment.connect_stream(client).await.unwrap();
        let mut discovery = attachment.subscribe_discovery();

        attachment.disconnect().await;
        assert!(matches!(
            discovery.recv().await,
            Err(BusError::ConnectionClosed)
        ));
    }

    #[tokio::test]
    async fn tcp_establishment_authenticates_and_completes_dbus_hello() {
        let (client, mut server) = tokio::io::duplex(4096);
        let attachment = BusAttachment::new();
        let client_guid = attachment.global_guid().to_owned();

        let server_task = tokio::spawn(async move {
            assert_eq!(server.read_u8().await.unwrap(), 0);
            assert_eq!(read_auth_line(&mut server).await.unwrap(), "AUTH ANONYMOUS");
            let router_guid = "0123456789abcdef0123456789abcdef";
            server
                .write_all(format!("OK {router_guid}\r\n").as_bytes())
                .await
                .unwrap();
            assert_eq!(
                read_auth_line(&mut server).await.unwrap(),
                format!("BEGIN {client_guid}")
            );

            let hello = read_message(&mut server).await.unwrap();
            assert_eq!(hello.message_type, MessageType::MethodCall);
            assert_eq!(
                hello.field(1),
                Some(&HeaderField::Path("/org/freedesktop/DBus".to_owned()))
            );
            assert_eq!(
                hello.field(2),
                Some(&HeaderField::Interface("org.freedesktop.DBus".to_owned()))
            );
            assert_eq!(
                hello.field(3),
                Some(&HeaderField::Member("Hello".to_owned()))
            );
            assert_eq!(
                hello.field(6),
                Some(&HeaderField::Destination("org.freedesktop.DBus".to_owned()))
            );
            assert_eq!(
                hello.field(7),
                Some(&HeaderField::Sender(format!(":{:.8}.1", client_guid)))
            );
            assert!(hello.body.is_empty());

            let reply = Message {
                endian: crate::Endian::Little,
                message_type: MessageType::MethodReturn,
                flags: 0,
                version: 1,
                serial: 2,
                fields: vec![
                    HeaderField::ReplySerial(hello.serial),
                    HeaderField::Signature("s".to_owned()),
                ],
                body: encode_bus_string(":router.1").unwrap(),
            };
            server.write_all(&reply.encode().unwrap()).await.unwrap();

            let request = read_message(&mut server).await.unwrap();
            assert_eq!(request.serial, 2);
            assert_eq!(
                request.field(7),
                Some(&HeaderField::Sender(":router.1".to_owned()))
            );
            server
                .write_all(&method_return_u32(request.serial, 1).encode().unwrap())
                .await
                .unwrap();
        });

        attachment.connect_to_router(client).await.unwrap();
        assert!(attachment.is_connected());
        assert_eq!(
            attachment.router_info(),
            Some(RouterInfo {
                unique_name: ":router.1".to_owned(),
                guid: "0123456789abcdef0123456789abcdef".to_owned(),
                protocol_version: None,
                name_transfer: None,
            })
        );
        assert_eq!(
            attachment
                .request_name("org.example.Test", REQUEST_NAME_DO_NOT_QUEUE)
                .await
                .unwrap(),
            RequestNameReply::PrimaryOwner
        );
        attachment.disconnect().await;
        server_task.await.unwrap();
    }
}
