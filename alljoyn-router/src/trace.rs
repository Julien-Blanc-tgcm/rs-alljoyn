//! Lightweight console tracing for the router.
//!
//! The router writes human-readable lines to stderr, tagged with a level and
//! the elapsed time since process start. Verbosity is controlled by a single
//! level that can be set three ways, from the lowest to the highest
//! precedence:
//!
//! 1. The default level, [`TraceLevel::Warn`], so failures are always
//!    visible without any configuration.
//! 2. The `ALLJOYN_ROUTER_TRACE` environment variable (or its alias
//!    `ALLJOYN_TRACE`), read once when a router binds. It accepts a level
//!    name (`error`, `warn`, `info`, `debug`, `trace`, case-insensitive) or
//!    a numeric verbosity like the reference daemon logging levels, where
//!    `0` disables tracing and `7` is the most verbose.
//! 3. [`crate::Router::set_trace_level`] at runtime.
//!
//! Level meanings:
//! - `error`: failed handshakes, broken connections, dropped messages;
//! - `warn`: unroutable messages, rejected sessions, relay anomalies;
//! - `info`: lifecycle events (client/link up and down, sessions, names);
//! - `debug`: routing decisions, relay synchronization, match rules;
//! - `trace`: every message forwarded, received or translated.

use std::fmt::Arguments;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::OnceLock;
use std::time::Instant;

use alljoyn_wire::{HeaderField, Message, MessageType};

/// Verbosity of the console trace output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TraceLevel {
    /// Nothing is printed.
    Off,
    /// Handshake failures, broken connections and dropped messages.
    Error,
    /// Unroutable or rejected messages and relay anomalies.
    Warn,
    /// Lifecycle events: connections, relay links, sessions, names.
    Info,
    /// Routing decisions and relay synchronization details.
    Debug,
    /// Every message forwarded, received or translated.
    Trace,
}

impl TraceLevel {
    /// Parses a level name (case-insensitive) or a numeric verbosity where
    /// `0` is off, `1` is error, `2` is warn, `3` is info, `4` is debug and
    /// anything above is trace.
    pub fn parse(value: &str) -> Option<Self> {
        let trimmed = value.trim();
        if let Ok(number) = trimmed.parse::<u8>() {
            return Some(match number {
                0 => Self::Off,
                1 => Self::Error,
                2 => Self::Warn,
                3 => Self::Info,
                4 => Self::Debug,
                _ => Self::Trace,
            });
        }
        match trimmed.to_ascii_lowercase().as_str() {
            "off" | "none" => Some(Self::Off),
            "error" => Some(Self::Error),
            "warn" | "warning" => Some(Self::Warn),
            "info" => Some(Self::Info),
            "debug" => Some(Self::Debug),
            "trace" => Some(Self::Trace),
            _ => None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }
}

static LEVEL: AtomicU8 = AtomicU8::new(TraceLevel::Warn as u8);
static START: OnceLock<Instant> = OnceLock::new();

pub(crate) fn set(level: TraceLevel) {
    LEVEL.store(level as u8, Ordering::Relaxed);
}

fn level() -> TraceLevel {
    match LEVEL.load(Ordering::Relaxed) {
        0 => TraceLevel::Off,
        1 => TraceLevel::Error,
        2 => TraceLevel::Warn,
        3 => TraceLevel::Info,
        4 => TraceLevel::Debug,
        _ => TraceLevel::Trace,
    }
}

/// Applies the `ALLJOYN_ROUTER_TRACE` (or `ALLJOYN_TRACE`) environment
/// variable when it is set and valid; an invalid value downgrades tracing to
/// [`TraceLevel::Error`] and reports why on stderr.
pub(crate) fn init_from_env() {
    let value = std::env::var("ALLJOYN_ROUTER_TRACE")
        .or_else(|_| std::env::var("ALLJOYN_TRACE"));
    let Some(value) = value.ok() else {
        return;
    };
    match TraceLevel::parse(&value) {
        Some(parsed) => {
            set(parsed);
            eprintln!(
                "[alljoyn-router] trace level {} from environment",
                parsed.label()
            );
        }
        None => {
            set(TraceLevel::Error);
            eprintln!(
                "[alljoyn-router] ignoring invalid trace level {value:?}: \
                 expected error|warn|info|debug|trace or 0-7"
            );
        }
    }
}

fn elapsed() -> String {
    let start = START.get_or_init(Instant::now);
    let elapsed = start.elapsed();
    format!("+{}.{:03}s", elapsed.as_secs(), elapsed.subsec_millis())
}

fn write_line(level: TraceLevel, args: Arguments<'_>) {
    eprintln!("[alljoyn-router {} {}] {args}", elapsed(), level.label());
}

/// Emits one line when the current level is at least `level`.
pub(crate) fn log(level: TraceLevel, args: Arguments<'_>) {
    if crate::trace::level() >= level {
        write_line(level, args);
    }
}

macro_rules! t_error {
    ($($arg:tt)*) => { $crate::trace::log($crate::trace::TraceLevel::Error, format_args!($($arg)*)) };
}
macro_rules! t_warn {
    ($($arg:tt)*) => { $crate::trace::log($crate::trace::TraceLevel::Warn, format_args!($($arg)*)) };
}
macro_rules! t_info {
    ($($arg:tt)*) => { $crate::trace::log($crate::trace::TraceLevel::Info, format_args!($($arg)*)) };
}
macro_rules! t_debug {
    ($($arg:tt)*) => { $crate::trace::log($crate::trace::TraceLevel::Debug, format_args!($($arg)*)) };
}
macro_rules! t_trace {
    ($($arg:tt)*) => { $crate::trace::log($crate::trace::TraceLevel::Trace, format_args!($($arg)*)) };
}

pub(crate) use t_error as error;
pub(crate) use t_warn as warn;
pub(crate) use t_info as info;
pub(crate) use t_debug as debug;
pub(crate) use t_trace as trace;

/// Builds a compact, single-line description of a message for the trace
/// output: type, interface and member (or error name), destination, sender,
/// serial and session id when present.
pub(crate) fn describe(message: &Message) -> String {
    let kind = match message.message_type {
        MessageType::MethodCall => "call",
        MessageType::MethodReturn => "return",
        MessageType::Error => "error",
        MessageType::Signal => "signal",
    };
    let header = |code: u8| {
        message.field(code).map(|field| match field {
            HeaderField::Path(value) => value.clone(),
            HeaderField::Interface(value) => value.clone(),
            HeaderField::Member(value) => value.clone(),
            HeaderField::ErrorName(value) => value.clone(),
            HeaderField::ReplySerial(value) => value.to_string(),
            HeaderField::Destination(value) => value.clone(),
            HeaderField::Sender(value) => value.clone(),
            HeaderField::Signature(value) => value.clone(),
            HeaderField::UnixFds(value) => value.to_string(),
            HeaderField::SessionId(value) => value.to_string(),
        })
    };
    let member = match message.message_type {
        MessageType::Error => header(4),
        _ => header(3),
    };
    let mut description = format!("{kind} serial={}", message.serial);
    if let Some(member) = member {
        description.push(' ');
        description.push_str(&member);
    }
    if let Some(interface) = header(2) {
        description.push_str(" on ");
        description.push_str(&interface);
    }
    if let Some(destination) = header(6) {
        description.push_str(" to ");
        description.push_str(&destination);
    }
    if let Some(sender) = header(7) {
        description.push_str(" from ");
        description.push_str(&sender);
    }
    if let Some(HeaderField::SessionId(session_id)) = message.field(19) {
        description.push_str(" session=");
        description.push_str(&session_id.to_string());
    }
    description
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_level_names() {
        assert_eq!(TraceLevel::parse("trace"), Some(TraceLevel::Trace));
        assert_eq!(TraceLevel::parse("WARN"), Some(TraceLevel::Warn));
        assert_eq!(TraceLevel::parse(" off "), Some(TraceLevel::Off));
        assert_eq!(TraceLevel::parse("nonsense"), None);
    }

    #[test]
    fn parses_numeric_verbosities() {
        assert_eq!(TraceLevel::parse("0"), Some(TraceLevel::Off));
        assert_eq!(TraceLevel::parse("1"), Some(TraceLevel::Error));
        assert_eq!(TraceLevel::parse("3"), Some(TraceLevel::Info));
        assert_eq!(TraceLevel::parse("7"), Some(TraceLevel::Trace));
    }

    #[test]
    fn describes_a_method_call() {
        let message = Message {
            endian: alljoyn_wire::Endian::Little,
            message_type: MessageType::MethodCall,
            flags: 0,
            version: 1,
            serial: 7,
            fields: vec![
                HeaderField::Path("/org/alljoyn/Bus".to_owned()),
                HeaderField::Interface("org.alljoyn.Daemon".to_owned()),
                HeaderField::Member("AttachSession".to_owned()),
                HeaderField::Destination(":0123abcd.1".to_owned()),
                HeaderField::Sender(":0123abcd.2".to_owned()),
                HeaderField::Signature("qsssssa{sv}a(sas)".to_owned()),
            ],
            body: Vec::new(),
        };
        let description = describe(&message);
        assert!(description.contains("call serial=7"));
        assert!(description.contains("AttachSession"));
        assert!(description.contains("org.alljoyn.Daemon"));
        assert!(description.contains("to :0123abcd.1"));
        assert!(description.contains("from :0123abcd.2"));
    }

    #[test]
    fn describes_an_error_reply_with_session() {
        let message = Message {
            endian: alljoyn_wire::Endian::Little,
            message_type: MessageType::Error,
            flags: 0,
            version: 1,
            serial: 9,
            fields: vec![
                HeaderField::ErrorName("org.freedesktop.DBus.Error.UnknownMethod".to_owned()),
                HeaderField::SessionId(42),
            ],
            body: Vec::new(),
        };
        let description = describe(&message);
        assert!(description.contains("error serial=9"));
        assert!(description.contains("UnknownMethod"));
        assert!(description.contains("session=42"));
    }
}
