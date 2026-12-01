//! IP name service: discovery of routing nodes on the local network over UDP
//! multicast, compatible with the reference `alljoyn-daemon`
//! (`IpNameServiceImpl.cc`, `IpNsProtocol.cc`).
//!
//! The reference daemon runs a name service that multicasts `NSPacket`
//! envelopes on the IPv4 group `224.0.0.113`, port 9956. A packet carries
//! `WhoHas` questions ("who advertises these names?") and `IsAt` answers
//! ("I am at this address, this port, advertising these names"). Every
//! participating daemon listens on that port, remembers its peers and
//! reports their names to its local discovery subscribers; the actual
//! bus-to-bus link is established lazily, when a local client shows interest
//! in remote traffic: joining a session hosted by a name that only exists on
//! a remote peer (`AllJoynObj::JoinSessionThread::RunJoin` then dials the
//! address reported by the name service), or holding a match rule or a
//! discovery subscription, which links every discovered peer so that
//! sessionless signals such as the About `Announce` can spread across the
//! synced match rules.
//!
//! ## Wire format of an `NSPacket`
//!
//! - octet 0: the high nibble is the name service protocol version of the
//!   sender (`SVer`, metadata about the peer) and the low nibble the message
//!   version (`MVer`, the layout of the answers); this implementation emits
//!   `MVer` 0 and decodes `MVer` 0 and 1;
//! - octet 1: number of `WhoHas` questions;
//! - octet 2: number of `IsAt` answers;
//! - octet 3: the time-to-live of the answers, in seconds; 0 means the
//!   answers withdraw the names they carry;
//! - then the questions, then the answers, each in their own format.
//!
//! A question or an answer starts with one octet holding the message type in
//! its two high bits (`1` for `IsAt`, `2` for `WhoHas`) followed by six flag
//! bits: `G` (0x20, GUID present), `C` (0x10, the name list is complete),
//! `T` (0x08, TCP transport), `U` (0x04), `S` (0x02, IPv6 address present)
//! and `F` (0x01, IPv4 address present). `IsAt` continues with the number of
//! names, the listening port (big endian), the optional addresses, the
//! optional GUID and the names; `WhoHas` continues with the number of names
//! and the names. Strings are length-prefixed with one octet.
//!
//! Version 1 answers (`MVer` 1) replace the `T`, `U`, `S` and `F` flags with
//! four endpoint flags: `R4` (0x08, a TCP IPv4 endpoint is present), `U4`
//! (0x04, a UDP IPv4 endpoint), `R6` (0x02, a TCP IPv6 endpoint) and `U6`
//! (0x01, a UDP IPv6 endpoint). The port field becomes the `TransportMask`
//! of the announcing transport (big endian), and each present endpoint
//! follows as an address and a big-endian port, in the order `R4`, `U4`,
//! `R6`, `U6`; the GUID and the names are unchanged. Unlike version 0,
//! version 1 answers always carry their addresses: the datagram source is
//! never substituted (`HandleProtocolAnswer`). This decoder normalizes a
//! version 1 answer to its TCP IPv4 endpoint, skipping answers without one
//! or advertising another transport, exactly like the reference, whose only
//! callback for the name service is the TCP transport.
//!
//! The `U` flag deserves a note: name services that also speak newer
//! protocol versions set it on their version 0 emissions as a marker ("a
//! newer packet follows"). Version 0 peers following the reference drop such
//! packets, because they expect the follow-up to carry the information. This
//! implementation does the opposite: it never sets `U` on its own emissions
//! (so every peer processes them) and processes `U`-marked packets it
//! receives, because it does not understand the follow-up and the marked
//! packets carry complete, rewritten addresses. Version 2 peers apply the
//! same trick to their version 1 emissions with the `R6` flag; since this
//! implementation does not speak version 2 either, it processes those
//! packets as well. Neither marker is ever set on our own emissions.
//!
//! Addresses are optional on the wire: when a peer omits them, the source
//! address of the datagram is used, exactly like the reference
//! implementation (`HandleProtocolAnswer`). The wildcard semantics of the
//! question names follow the reference `WildcardMatch`: a pattern matches an
//! advertised name when the name equals the pattern, or when a trailing `*`
//! covers the rest of the name (`?` matches one character).
//!
//! ## Scope and limits
//!
//! - IPv4 only; the reference implementation also covers IPv6 and a
//!   broadcast fallback, which are not implemented here.
//! - Sharing the multicast port with other daemons on the same host requires
//!   the [`SO_REUSEADDR`]() socket option, which the standard library does
//!   not expose; hence the `socket2` dependency.
//!
//! ## Next step: version 2 of the name service
//!
//! The reference daemon also speaks a version 2 of this protocol on the mDNS
//! port 5353, with DNS-shaped headers and AllJoyn-specific records
//! (`advertise.*`, `search.*`, `sender-info.*` and `ping.*` TXT records, SRV
//! records carrying the TCP port, burst identifiers). Despite the `.local.`
//! naming, it is *not* standard mDNS: the packets carry an AllJoyn protocol
//! version, custom record payloads and unsolicited responses, so no
//! off-the-shelf mDNS crate interoperates with it. This module only speaks
//! version 0; version 2 lives in [`crate::mdns`], and
//! [`DiscoveryProtocols`] selects which versions the router speaks.

use std::collections::{BTreeSet, HashMap};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

use crate::mdns;
use crate::names::is_valid_well_known_name;
use crate::standard;
use crate::trace;
use crate::{RouterError, RouterInner, ALLJOYN_BUS_SERVICE, DBUS_SERVICE};

/// IPv4 multicast group of the AllJoyn name service
/// (`IPV4_ALLJOYN_MULTICAST_GROUP` in the reference implementation).
pub(crate) const MULTICAST_GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 113);

/// UDP port of the AllJoyn name service (`MULTICAST_PORT` in the reference
/// implementation).
pub(crate) const MULTICAST_PORT: u16 = 9956;

/// Time-to-live carried by our announcements, mirroring the reference
/// `DEFAULT_DURATION`: peers keep the names for this long without a fresh
/// announcement.
const ANNOUNCEMENT_TTL: u8 = 120;

/// Period between two spontaneous announcements. The reference
/// implementation refreshes its advertisements with a TTL of 120 seconds and
/// bursts announcements on every change; a shorter period keeps newly
/// started peers up to date without measurable traffic.
const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5);

/// The period of the version 2 multicast announcements, two thirds of the
/// [`mdns::ADVERTISEMENT_TTL`], like the reference `RetransmitHandler`.
const V2_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(40);

/// How often a `WhoHas` question is repeated after a local client starts
/// discovering, mirroring the reference burst retransmissions.
const FIND_RETRIES: usize = 3;

/// Interval between the repeated `WhoHas` questions of one discovery
/// request.
const FIND_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum interval between triggered announcements: an announcement request
/// received sooner than this after the previous one is coalesced with the
/// periodic refresh.
const MIN_TRIGGER_INTERVAL: Duration = Duration::from_millis(500);

/// How long a silent peer is remembered, mirroring the reference
/// `DEFAULT_DURATION`: the entry lifetime of an advertisement. The reference
/// retransmits its announcements at `RETRANSMIT_TIME` (two thirds of the
/// duration), so a live peer is only expired after three missed
/// announcements; below that, silence only triggers keepalive probes after
/// [`QUESTION_TIME`].
const PEER_TIMEOUT: Duration = Duration::from_secs(120);

/// Minimum delay between two dial attempts to the same discovered peer for
/// local interest, so a node that refuses links (for example a non-routing
/// device) is not hammered on every incoming packet or match rule.
const LINK_DIAL_COOLDOWN: Duration = Duration::from_secs(60);

/// Silence after which a peer is probed for a keepalive instead of being
/// expired, mirroring the reference `QUESTION_TIME` (`DEFAULT_DURATION / 4`).
const QUESTION_TIME: Duration = Duration::from_secs(30);

/// Minimum interval between two keepalive probes of the same silent peer,
/// mirroring the reference `QUESTION_MODULUS`.
const QUESTION_INTERVAL: Duration = Duration::from_secs(10);

/// How often the peer table is swept for expired peers.
const SWEEP_INTERVAL: Duration = Duration::from_secs(5);

/// `IsAt`/`WhoHas` flag: the GUID is present.
const FLAG_GUID: u8 = 0x20;
/// `IsAt`/`WhoHas` flag: the name list is complete.
const FLAG_COMPLETE: u8 = 0x10;
/// `IsAt`/`WhoHas` flag: the TCP transport is supported.
const FLAG_TCP: u8 = 0x08;
/// `IsAt`/`WhoHas` flag: newer name services mark their version 0 emissions
/// with it; see the module documentation. Only the tests set it: our own
/// emissions never carry it.
#[cfg(test)]
const FLAG_UDP_COMPAT: u8 = 0x04;
/// `IsAt`/`WhoHas` flag: an IPv6 address is present.
const FLAG_IPV6: u8 = 0x02;
/// `IsAt`/`WhoHas` flag: an IPv4 address is present.
const FLAG_IPV4: u8 = 0x01;

/// `IsAt` flag of a version 1 answer: a TCP IPv4 endpoint is present.
const FLAG_RELIABLE_IPV4: u8 = 0x08;
/// `IsAt` flag of a version 1 answer: a UDP IPv4 endpoint is present.
const FLAG_UNRELIABLE_IPV4: u8 = 0x04;
/// `IsAt` flag of a version 1 answer: a TCP IPv6 endpoint is present.
const FLAG_RELIABLE_IPV6: u8 = 0x02;
/// `IsAt` flag of a version 1 answer: a UDP IPv6 endpoint is present.
const FLAG_UNRELIABLE_IPV6: u8 = 0x01;

/// The message type of an `IsAt` answer, encoded in the two high bits of the
/// first octet.
const IS_AT_TYPE: u8 = 1;
/// The message type of a `WhoHas` question, encoded in the two high bits of
/// the first octet.
const WHO_HAS_TYPE: u8 = 2;

/// Highest `NSPacket` message version understood by the decoder: version 1,
/// which the reference daemons emit on the same port as their version 0
/// compatibility emissions.
const MAX_MESSAGE_VERSION: u8 = 1;

/// Transport value reported for names discovered through the version 0 name
/// service: the reference implementation reports `TRANSPORT_TCP`.
pub(crate) const TRANSPORT_TCP: u16 = 0x0004;

/// A `WhoHas` question: the name patterns the sender is looking for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WhoHas {
    pub(crate) names: Vec<String>,
}

impl WhoHas {
    /// Builds a version 0 question for one discovery prefix.
    pub(crate) fn question(prefix: &str) -> Self {
        Self {
            names: vec![prefix.to_owned()],
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut buffer = vec![WHO_HAS_TYPE << 6 | FLAG_TCP];
        buffer.push(self.names.len().min(255) as u8);
        for name in &self.names {
            write_string(&mut buffer, name);
        }
        buffer
    }

    fn decode(buffer: &[u8]) -> Option<(Self, &[u8])> {
        let (&first, rest) = buffer.split_first()?;
        if first >> 6 != WHO_HAS_TYPE {
            return None;
        }
        let (&count, mut rest) = rest.split_first()?;
        let mut names = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let (name, tail) = read_string(rest)?;
            names.push(name.to_owned());
            rest = tail;
        }
        Some((Self { names }, rest))
    }
}

/// An `IsAt` answer: one routing node announcing itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IsAt {
    /// The 32-hex-character GUID of the announcing routing node.
    pub(crate) guid: String,
    /// The port the peer listens on for bus-to-bus TCP connections.
    pub(crate) port: u16,
    /// The bus names the peer advertises, in wire order.
    pub(crate) names: Vec<String>,
    /// The IPv4 address carried by the packet, when the `F` flag was set.
    pub(crate) ipv4: Option<Ipv4Addr>,
}

impl IsAt {
    /// Builds a complete announcement for `guid` listening on `port` and
    /// advertising `names`. The address is omitted: peers fall back to the
    /// datagram source address, like the reference implementation does for
    /// version 0 messages.
    pub(crate) fn announcement(guid: &str, port: u16, names: &[String]) -> Self {
        Self {
            guid: guid.to_owned(),
            port,
            names: names.to_vec(),
            ipv4: None,
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut flags = IS_AT_TYPE << 6 | FLAG_COMPLETE | FLAG_TCP;
        if self.ipv4.is_some() {
            flags |= FLAG_IPV4;
        }
        if !self.guid.is_empty() {
            flags |= FLAG_GUID;
        }
        let mut buffer = Vec::with_capacity(8 + self.guid.len() + self.encoded_names_len());
        buffer.push(flags);
        buffer.push(self.names.len().min(255) as u8);
        buffer.extend_from_slice(&self.port.to_be_bytes());
        if let Some(address) = self.ipv4 {
            buffer.extend_from_slice(&address.octets());
        }
        if !self.guid.is_empty() {
            write_string(&mut buffer, &self.guid);
        }
        for name in &self.names {
            write_string(&mut buffer, name);
        }
        buffer
    }

    /// Parses an `IsAt` answer of the given `message_version` (the low
    /// nibble of octet 0 of the packet). Returns the remaining bytes and the
    /// answer, or `None` in place of the answer when it parses but cannot be
    /// used: no GUID in version 0 (it cannot be keyed), no TCP IPv4 endpoint
    /// or another `TransportMask` in version 1 (the reference implementation
    /// only dials TCP, and never falls back to the datagram source in
    /// version 1). The outer `None` is for answers of another type and for
    /// truncated answers. `U`-marked version 0 answers (compatibility
    /// emissions of newer name services) and `R6`-marked version 1 answers
    /// (compatibility emissions of version 2 peers) are accepted: see the
    /// module documentation.
    pub(crate) fn decode(buffer: &[u8], message_version: u8) -> Option<(Option<Self>, &[u8])> {
        let (&first, rest) = buffer.split_first()?;
        if first >> 6 != IS_AT_TYPE {
            return None;
        }
        let (&count, rest) = rest.split_first()?;
        let mut rest = rest;
        if message_version == 0 {
            let (port_bytes, tail) = rest.split_first_chunk::<2>()?;
            rest = tail;
            let guid_present = first & FLAG_GUID != 0;
            let ipv4_present = first & FLAG_IPV4 != 0;
            let ipv6_present = first & FLAG_IPV6 != 0;
            let port = u16::from_be_bytes(*port_bytes);
            let ipv4 = if ipv4_present {
                let (octets, tail) = rest.split_first_chunk::<4>()?;
                rest = tail;
                Some(Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3]))
            } else {
                None
            };
            if ipv6_present {
                let (_, tail) = rest.split_first_chunk::<16>()?;
                rest = tail;
            }
            if !guid_present {
                return Some((None, rest));
            }
            let (guid, mut rest) = read_string(rest)?;
            let mut names = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (name, tail) = read_string(rest)?;
                names.push(name.to_owned());
                rest = tail;
            }
            Some((
                Some(Self {
                    guid: guid.to_owned(),
                    port,
                    names,
                    ipv4,
                }),
                rest,
            ))
        } else {
            let (mask_bytes, tail) = rest.split_first_chunk::<2>()?;
            rest = tail;
            let transport_mask = u16::from_be_bytes(*mask_bytes);
            let reliable_ipv4 = if first & FLAG_RELIABLE_IPV4 != 0 {
                let (endpoint, tail) = read_endpoint_v4(rest)?;
                rest = tail;
                Some(endpoint)
            } else {
                None
            };
            if first & FLAG_UNRELIABLE_IPV4 != 0 {
                let (_, tail) = read_endpoint_v4(rest)?;
                rest = tail;
            }
            if first & FLAG_RELIABLE_IPV6 != 0 {
                let (_, tail) = rest.split_first_chunk::<18>()?;
                rest = tail;
            }
            if first & FLAG_UNRELIABLE_IPV6 != 0 {
                let (_, tail) = rest.split_first_chunk::<18>()?;
                rest = tail;
            }
            let guid = if first & FLAG_GUID != 0 {
                let (guid, tail) = read_string(rest)?;
                rest = tail;
                Some(guid.to_owned())
            } else {
                None
            };
            let mut names = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (name, tail) = read_string(rest)?;
                names.push(name.to_owned());
                rest = tail;
            }
            let (Some((address, port)), Some(guid), true) =
                (reliable_ipv4, guid, transport_mask == TRANSPORT_TCP)
            else {
                return Some((None, rest));
            };
            Some((
                Some(Self {
                    guid,
                    port,
                    names,
                    ipv4: Some(address),
                }),
                rest,
            ))
        }
    }

    fn encoded_names_len(&self) -> usize {
        self.names.iter().map(|name| 1 + name.len()).sum()
    }
}

/// A version 0 `NSPacket` envelope: questions and answers with the TTL of
/// the answers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct NsPacket {
    pub(crate) timer: u8,
    pub(crate) questions: Vec<WhoHas>,
    pub(crate) answers: Vec<IsAt>,
}

impl NsPacket {
    /// Builds an announcement packet: no questions, one complete `IsAt`
    /// answer with the announcement TTL.
    pub(crate) fn announcement(guid: &str, port: u16, names: &[String]) -> Self {
        Self {
            timer: ANNOUNCEMENT_TTL,
            questions: Vec::new(),
            answers: vec![IsAt::announcement(guid, port, names)],
        }
    }

    /// Builds a discovery packet: one `WhoHas` question for `prefix`, no
    /// answers.
    pub(crate) fn question(prefix: &str) -> Self {
        Self {
            timer: 0,
            questions: vec![WhoHas::question(prefix)],
            answers: Vec::new(),
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buffer = vec![
            0u8,
            self.questions.len().min(255) as u8,
            self.answers.len().min(255) as u8,
            self.timer,
        ];
        for question in &self.questions {
            buffer.extend_from_slice(&question.encode());
        }
        for answer in &self.answers {
            buffer.extend_from_slice(&answer.encode());
        }
        buffer
    }

    /// Parses an `NSPacket` of message version 0 or 1 (higher versions are
    /// skipped; the reference name services that emit them always follow up
    /// with a version 2 emission carrying the same information). Answers
    /// that parse but cannot be used are dropped without failing the packet:
    /// see [`IsAt::decode`].
    pub(crate) fn decode(buffer: &[u8]) -> Option<Self> {
        let (&version, rest) = buffer.split_first()?;
        let message_version = version & 0xf;
        if message_version > MAX_MESSAGE_VERSION {
            return None;
        }
        let (&question_count, rest) = rest.split_first()?;
        let (&answer_count, rest) = rest.split_first()?;
        let (&timer, mut rest) = rest.split_first()?;
        let mut questions = Vec::with_capacity(question_count as usize);
        for _ in 0..question_count {
            let (question, tail) = WhoHas::decode(rest)?;
            questions.push(question);
            rest = tail;
        }
        let mut answers = Vec::with_capacity(answer_count as usize);
        for _ in 0..answer_count {
            let (answer, tail) = IsAt::decode(rest, message_version)?;
            if let Some(answer) = answer {
                answers.push(answer);
            }
            rest = tail;
        }
        Some(Self {
            timer,
            questions,
            answers,
        })
    }
}

fn write_string(buffer: &mut Vec<u8>, value: &str) {
    buffer.push(value.len().min(255) as u8);
    buffer.extend_from_slice(&value.as_bytes()[..value.len().min(255)]);
}

fn read_string(buffer: &[u8]) -> Option<(&str, &[u8])> {
    let (&length, rest) = buffer.split_first()?;
    let (payload, rest) = rest.split_at_checked(length as usize)?;
    Some((std::str::from_utf8(payload).ok()?, rest))
}

/// Reads a version 1 IPv4 endpoint: a big-endian address followed by a
/// big-endian port. Returns the endpoint and the remaining bytes.
fn read_endpoint_v4(buffer: &[u8]) -> Option<((Ipv4Addr, u16), &[u8])> {
    let (octets, rest) = buffer.split_first_chunk::<4>()?;
    let (port_bytes, rest) = rest.split_first_chunk::<2>()?;
    Some((
        (
            Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3]),
            u16::from_be_bytes(*port_bytes),
        ),
        rest,
    ))
}

/// Renders bytes as lowercase hex pairs separated by spaces, for the
/// diagnostic dump of unrecognized packets.
fn hex_dump(bytes: &[u8]) -> String {
    bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether an advertised `name` matches a discovery `pattern`, with the
/// reference `WildcardMatch` semantics: the pattern matches the whole name,
/// a trailing `*` covers the rest of the name and `?` matches one
/// character. Unlike the reference implementation, the result is not
/// inverted: `true` means the name matches.
pub(crate) fn wildcard_match(name: &str, pattern: &str) -> bool {
    let name: Vec<char> = name.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();
    if pattern.is_empty() || name.is_empty() {
        return false;
    }
    let (mut pi, mut si) = (0usize, 0usize);
    while pi < pattern.len() && si < name.len() {
        match pattern[pi] {
            '*' => {
                pi += 1;
                if pi == pattern.len() {
                    return true;
                }
                if pattern[pi] == '*' || pattern[pi] == '?' {
                    return false;
                }
                while si < name.len() && name[si] != pattern[pi] {
                    si += 1;
                }
                pi += 1;
                si += 1;
            }
            '?' => {
                pi += 1;
                si += 1;
            }
            expected => {
                if name[si] != expected {
                    return false;
                }
                pi += 1;
                si += 1;
            }
        }
    }
    if pi == pattern.len() && si == name.len() {
        return true;
    }
    pi < pattern.len() && si == name.len() && pattern[pi] == '*'
}

/// Builds the internal discovery pattern for a client-supplied search string:
/// the reference `AllJoynObj::FindAdvertisedName` appends the name service
/// wildcard to the string before storing or forwarding it, so an empty search
/// discovers every name and a prefix discovers everything under it. A
/// wildcard the caller already provided is kept as is so a pattern never ends
/// with `**`, which [`wildcard_match`] does not support.
pub(crate) fn discovery_pattern(search: &str) -> String {
    if search.ends_with('*') {
        search.to_owned()
    } else {
        format!("{search}*")
    }
}

/// Removes the trailing wildcard from an internal discovery pattern, the way
/// the reference `SendFoundAdvertisedName` cuts the pattern at its last `*`
/// before reporting it to clients: the third argument of
/// `FoundAdvertisedName` / `LostAdvertisedName` is the bare search string the
/// client subscribed with (empty for a find-all subscription).
pub(crate) fn strip_wildcard(pattern: &str) -> &str {
    match pattern.rfind('*') {
        Some(index) => &pattern[..index],
        None => pattern,
    }
}

/// A routing node remembered from its announcements.
#[derive(Debug, Clone)]
pub(crate) struct DiscoveredPeer {
    /// The GUID announced by the peer.
    pub(crate) guid: String,
    /// The address and port to dial to establish a relay link.
    pub(crate) address: SocketAddr,
    /// The names currently advertised by the peer.
    pub(crate) names: BTreeSet<String>,
    last_seen: Instant,
}

/// Routing nodes discovered through the name service, keyed by GUID.
#[derive(Debug, Default)]
pub(crate) struct DiscoveredPeers {
    peers: HashMap<String, DiscoveredPeer>,
    /// Last keepalive probe per GUID; used to rate-limit the pokes sent to
    /// silent peers.
    pokes: HashMap<String, Instant>,
}

/// The names a peer gained and lost in one announcement.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct PeerDelta {
    pub(crate) found: Vec<String>,
    pub(crate) lost: Vec<String>,
}

impl DiscoveredPeers {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Records an announcement. A TTL of 0 withdraws the carried names (all
    /// of them when the announcement is complete); otherwise the names are
    /// added, and with a complete announcement the names the peer no longer
    /// advertises are withdrawn. A peer whose address changes is renewed,
    /// not lost. Only the deltas are reported so the caller can emit the
    /// discovery signals.
    pub(crate) fn update(
        &mut self,
        guid: &str,
        address: SocketAddr,
        names: &[String],
        complete: bool,
        withdraw: bool,
        now: Instant,
    ) -> PeerDelta {
        if withdraw {
            let Some(peer) = self.peers.get_mut(guid) else {
                return PeerDelta::default();
            };
            peer.last_seen = now;
            let lost: Vec<String> = if complete {
                std::mem::take(&mut peer.names).into_iter().collect()
            } else {
                names
                    .iter()
                    .filter(|name| peer.names.remove(name.as_str()))
                    .cloned()
                    .collect()
            };
            return PeerDelta {
                found: Vec::new(),
                lost,
            };
        }
        let is_new = !self.peers.contains_key(guid);
        let peer = self
            .peers
            .entry(guid.to_owned())
            .or_insert_with(|| DiscoveredPeer {
                guid: guid.to_owned(),
                address,
                names: BTreeSet::new(),
                last_seen: now,
            });
        if is_new {
            trace::info!(
                "discovered routing node {guid} at {address} ({} name(s))",
                names.len()
            );
        }
        peer.last_seen = now;
        peer.address = address;
        let mut delta = PeerDelta::default();
        for name in names {
            if peer.names.insert(name.to_owned()) {
                delta.found.push(name.clone());
            }
        }
        if complete {
            let current: BTreeSet<String> = names.iter().cloned().collect();
            let stale: Vec<String> = peer.names.difference(&current).cloned().collect();
            for name in &stale {
                peer.names.remove(name);
            }
            delta.lost = stale;
        }
        delta
    }

    /// Forgets the peers whose last announcement is older than the peer
    /// timeout and returns them, so the caller can report their names as
    /// lost.
    pub(crate) fn expire(&mut self, now: Instant) -> Vec<DiscoveredPeer> {
        let expired: Vec<String> = self
            .peers
            .iter()
            .filter(|(_, peer)| now.duration_since(peer.last_seen) > PEER_TIMEOUT)
            .map(|(guid, _)| guid.clone())
            .collect();
        expired
            .into_iter()
            .filter_map(|guid| {
                self.pokes.remove(&guid);
                self.peers.remove(&guid)
            })
            .collect()
    }

    /// The peers that have been silent long enough to be probed for a
    /// keepalive, mirroring the reference `QuestionTimeHandler`: a peer
    /// silent for more than [`QUESTION_TIME`] is asked (unicast) whether it
    /// still advertises its names, at most once per [`QUESTION_INTERVAL`],
    /// until it expires. A live peer answers and its entry is refreshed.
    pub(crate) fn peers_to_poke(&mut self, now: Instant) -> Vec<DiscoveredPeer> {
        let due: Vec<String> = self
            .peers
            .values()
            .filter(|peer| {
                let silent = now.duration_since(peer.last_seen);
                silent > QUESTION_TIME
                    && silent <= PEER_TIMEOUT
                    && self
                        .pokes
                        .get(&peer.guid)
                        .is_none_or(|at| now.duration_since(*at) >= QUESTION_INTERVAL)
            })
            .map(|peer| peer.guid.clone())
            .collect();
        due.into_iter()
            .filter_map(|guid| {
                self.pokes.insert(guid.clone(), now);
                self.peers.get(&guid).cloned()
            })
            .collect()
    }

    /// The currently remembered peers; used to decide which peers a local
    /// interest (match rule or discovery subscription) should link to.
    pub(crate) fn peers(&self) -> Vec<DiscoveredPeer> {
        self.peers.values().cloned().collect()
    }

    /// The peer advertising `name`, if any.
    pub(crate) fn peer_for_name(&self, name: &str) -> Option<&DiscoveredPeer> {
        self.peers.values().find(|peer| peer.names.contains(name))
    }

    /// Whether no peer is currently known; used by the tests.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }
}

/// The name service protocols the router should speak on the local network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscoveryProtocols {
    /// The AllJoyn legacy name service (UDP multicast 224.0.0.113:9956),
    /// spoken by every reference daemon.
    pub v0: bool,
    /// The mDNS-based name service (UDP multicast 224.0.0.251:5353), the
    /// version 2 of the reference `IpNameServiceImpl`.
    pub v2: bool,
}

impl Default for DiscoveryProtocols {
    fn default() -> Self {
        Self { v0: true, v2: true }
    }
}

/// Commands sent to the name service task by the router services.
pub(crate) enum Command {
    /// Announce the local names now.
    Announce,
    /// Ask the network who advertises `prefix`.
    Find(String),
    /// Establish a relay link to a discovered peer; the reply carries the
    /// peer controller name of the link once it is up. The dial runs in the
    /// name service task rather than in the caller so that the reader chain
    /// (whose message handling can trigger joins on discovered peers) stays
    /// free of the relay dial types, which would otherwise form a recursive
    /// future the compiler cannot prove `Send`.
    Dial {
        /// Address announced by the peer.
        address: SocketAddr,
        /// Channel receiving the dial result.
        reply: oneshot::Sender<Result<String, RouterError>>,
    },
}

/// Handles one packet received on the name service port: processes its
/// answers as peer announcements, responds to its questions when we
/// advertise a matching name, and reports the resulting deltas to the local
/// discovery subscribers. Also called by tests with crafted packets.
pub(crate) async fn process_packet(
    inner: &Arc<RouterInner>,
    source: SocketAddr,
    responder: &UdpSocket,
    packet: &NsPacket,
) {
    for answer in &packet.answers {
        if answer.guid == inner.guid || inner.touches_local_guid(&answer.guid) {
            continue;
        }
        let address = match answer.ipv4 {
            Some(ip) => SocketAddr::from((ip, answer.port)),
            None => SocketAddr::new(source.ip(), answer.port),
        };
        handle_announcement(
            inner,
            &answer.guid,
            address,
            &answer.names,
            true,
            packet.timer == 0,
        )
        .await;
    }
    for question in &packet.questions {
        let matches = local_advertised_names(inner)
            .await
            .into_iter()
            .filter(|name| {
                question
                    .names
                    .iter()
                    .any(|pattern| wildcard_match(name, pattern))
            })
            .collect::<Vec<_>>();
        if matches.is_empty() {
            continue;
        }
        let announcement = NsPacket::announcement(&inner.guid, responder_port(responder), &matches);
        if let Err(error) = responder.send_to(&announcement.encode(), source).await {
            trace::warn!("answer to {source} failed: {error}");
        } else {
            trace::debug!(
                "answered a who-has question from {source} with {} name(s)",
                matches.len()
            );
        }
    }
}

/// Records an announcement from a routing node, whichever name service
/// protocol delivered it: updates the peer table, imports the found names
/// under the peer controller name, reports the delta to the local discovery
/// subscribers, and links to the peer when a local client has expressed an
/// interest.
async fn handle_announcement(
    inner: &Arc<RouterInner>,
    guid: &str,
    address: SocketAddr,
    names: &[String],
    complete: bool,
    withdraw: bool,
) {
    let delta = inner.discovered.lock().await.update(
        guid,
        address,
        names,
        complete,
        withdraw,
        Instant::now(),
    );
    merge_imports(inner, &crate::controller_name(guid), &delta).await;
    report_delta(inner, &delta).await;
    ensure_interest_links(inner).await;
}

/// The port a bound name service socket sends from; only used to build
/// answers, which never carry our address (peers use the datagram source).
fn responder_port(socket: &UdpSocket) -> u16 {
    socket
        .local_addr()
        .map(|address| address.port())
        .unwrap_or(0)
}

/// Reports a discovery delta to the local discovery subscribers.
async fn report_delta(inner: &Arc<RouterInner>, delta: &PeerDelta) {
    for name in &delta.found {
        if !is_advertisable(name) {
            continue;
        }
        for (finder, signal) in standard::found_signals(inner, name, TRANSPORT_TCP).await {
            standard::send_to_client(inner, &finder, signal).await;
        }
    }
    for name in &delta.lost {
        if !is_advertisable(name) {
            continue;
        }
        for (finder, signal) in standard::lost_signals(inner, name, TRANSPORT_TCP).await {
            standard::send_to_client(inner, &finder, signal).await;
        }
    }
}

/// Whether a name is worth announcing or reporting: well-known names only,
/// excluding the bus services the router owns itself. Device services under
/// `org.alljoyn.` (About, Config, ControlPanel, ...) are legitimate
/// advertisements the reference daemon forwards unchanged, so they must not
/// be filtered out.
fn is_advertisable(name: &str) -> bool {
    is_valid_well_known_name(name)
        && name != DBUS_SERVICE
        && name != ALLJOYN_BUS_SERVICE
        && name != crate::ALLJOYN_DAEMON_SERVICE
}

/// Imports the names a peer just started advertising into the local name
/// table, and removes the names it withdrew. The owner is the peer's
/// controller name, the same endpoint identifier a relay link to this peer
/// would use, so routing a message or joining a session for one of those
/// names resolves to the peer once the link exists, and `GetNameOwner`
/// answers with it like the reference daemon answers with the remote node
/// name once its names are known. Locally owned names are never stolen: the
/// first claimant keeps the name.
async fn merge_imports(inner: &Arc<RouterInner>, owner: &str, delta: &PeerDelta) {
    let mut names = inner.names.lock().await;
    for name in &delta.found {
        if !is_advertisable(name) {
            continue;
        }
        match names.owner(name) {
            Some(existing) if existing != owner => continue,
            _ => {
                trace::debug!("importing {name} owned by {owner}");
                names.import(name, owner, TRANSPORT_TCP);
            }
        }
    }
    for name in &delta.lost {
        names.remove_owned(name, owner);
    }
}

/// Builds the announcement describing this routing node: the well-known
/// names advertised by local clients. Names owned by nobody connected
/// (imports from discovered peers and relay links) are never re-announced:
/// the reference name services only advertise locally exported names.
async fn local_advertised_names(inner: &Arc<RouterInner>) -> Vec<String> {
    let entries = inner.names.lock().await.advertised_entries();
    let clients = inner.clients.lock().await;
    let mut names = Vec::new();
    for (name, owner, _transport) in entries {
        if !clients.contains_key(&owner) {
            continue;
        }
        if is_advertisable(&name) {
            names.push(name);
        }
    }
    names.sort();
    names
}

/// Sends one announcement datagram on the name service socket.
async fn announce(socket: &UdpSocket, inner: &Arc<RouterInner>, port: u16) {
    let names = local_advertised_names(inner).await;
    let packet = NsPacket::announcement(&inner.guid, port, &names);
    match socket
        .send_to(&packet.encode(), (MULTICAST_GROUP, MULTICAST_PORT))
        .await
    {
        Ok(_) => trace::debug!(
            "announced {} name(s) on {MULTICAST_GROUP}:{MULTICAST_PORT}",
            names.len()
        ),
        Err(error) => trace::warn!("announcement failed: {error}"),
    }
}

/// Sends one version 2 multicast announcement: an mDNS response describing
/// the bus endpoint and the locally advertised names.
async fn announce_v2(inner: &Arc<RouterInner>, socket: &UdpSocket, port: u16, packet_id: u16) {
    let names = local_advertised_names(inner).await;
    let Some(address) = probe_source_address() else {
        trace::warn!("no IPv4 source address for the version 2 announcement");
        return;
    };
    let Some(message) = mdns::advertisement(
        &inner.guid,
        port,
        address,
        &names,
        mdns::ADVERTISEMENT_TTL,
        packet_id,
    ) else {
        return;
    };
    let packet = match message.to_vec() {
        Ok(packet) => packet,
        Err(error) => {
            trace::warn!("version 2 announcement encoding failed: {error}");
            return;
        }
    };
    match socket
        .send_to(&packet, (mdns::MULTICAST_GROUP, mdns::MULTICAST_PORT))
        .await
    {
        Ok(_) => trace::debug!(
            "announced {} name(s) on {}:{}",
            names.len(),
            mdns::MULTICAST_GROUP,
            mdns::MULTICAST_PORT
        ),
        Err(error) => trace::warn!("version 2 announcement failed: {error}"),
    }
}

/// Finds the local IPv4 address a multicast datagram would leave through,
/// by connecting a throwaway UDP socket to the multicast group and reading
/// the resulting local address; the reference relies on the same trick.
fn probe_source_address() -> Option<std::net::Ipv4Addr> {
    let probe = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    probe
        .connect((mdns::MULTICAST_GROUP, mdns::MULTICAST_PORT))
        .ok()?;
    match probe.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(address) => Some(address),
        std::net::IpAddr::V6(_) => None,
    }
}

/// Sends one version 2 search query, the mDNS equivalent of a `WhoHas`
/// question, three times one second apart with the same `sid` like the v0
/// question burst.
async fn send_search_v2(
    inner: &Arc<RouterInner>,
    socket: &UdpSocket,
    patterns: &[String],
    packet_id: u16,
) {
    let Some(address) = probe_source_address() else {
        return;
    };
    let Some(message) = mdns::search(
        &inner.guid,
        patterns,
        packet_id,
        Some((address, responder_port(socket))),
    ) else {
        return;
    };
    let packet = match message.to_vec() {
        Ok(packet) => packet,
        Err(error) => {
            trace::warn!("version 2 search encoding failed: {error}");
            return;
        }
    };
    for attempt in 0..FIND_RETRIES {
        if attempt > 0 {
            tokio::time::sleep(FIND_RETRY_INTERVAL).await;
        }
        if let Err(error) = socket
            .send_to(&packet, (mdns::MULTICAST_GROUP, mdns::MULTICAST_PORT))
            .await
        {
            trace::warn!("version 2 search failed: {error}");
            break;
        }
    }
    trace::debug!("asked the mDNS network for {patterns:?}");
}

/// Answers one version 2 search query with an advertisement of the locally
/// advertised names matching the query criteria, unicast to the endpoint the
/// searcher announced in its sender info when it provided one, multicast
/// otherwise, like the reference `HandleSearchQuery`.
async fn respond_to_query_v2(
    inner: &Arc<RouterInner>,
    socket: &UdpSocket,
    port: u16,
    query: mdns::SearchQuery,
    packet_id: u16,
) {
    let names = local_advertised_names(inner)
        .await
        .into_iter()
        .filter(|name| mdns::matches(std::slice::from_ref(name), &query.patterns))
        .collect::<Vec<_>>();
    if names.is_empty() {
        return;
    }
    let Some(address) = probe_source_address() else {
        return;
    };
    let Some(message) = mdns::advertisement(
        &inner.guid,
        port,
        address,
        &names,
        mdns::ADVERTISEMENT_TTL,
        packet_id,
    ) else {
        return;
    };
    let packet = match message.to_vec() {
        Ok(packet) => packet,
        Err(error) => {
            trace::warn!("version 2 answer encoding failed: {error}");
            return;
        }
    };
    let destination = query.reply.unwrap_or(SocketAddr::from((
        mdns::MULTICAST_GROUP,
        mdns::MULTICAST_PORT,
    )));
    match socket.send_to(&packet, destination).await {
        Ok(_) => trace::debug!(
            "answered a version 2 search from {} with {} name(s)",
            destination,
            names.len()
        ),
        Err(error) => trace::warn!("version 2 answer failed: {error}"),
    }
}

/// Binds the name service socket: one UDP socket on the multicast port,
/// joined to the AllJoyn multicast group, shareable with other daemons on
/// the same host.
pub(crate) async fn bind_socket() -> std::io::Result<UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_reuse_address(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, MULTICAST_PORT)).into())?;
    socket.join_multicast_v4(&MULTICAST_GROUP, &Ipv4Addr::UNSPECIFIED)?;
    socket.set_multicast_loop_v4(true)?;
    socket.set_nonblocking(true)?;
    UdpSocket::from_std(std::net::UdpSocket::from(socket))
}

/// Binds the version 2 name service socket: one UDP socket on the IANA mDNS
/// port, joined to the mDNS multicast group, shareable with other daemons
/// and with the system mDNS responder on the same host.
pub(crate) async fn bind_mdns_socket() -> std::io::Result<UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, mdns::MULTICAST_PORT)).into())?;
    socket.join_multicast_v4(&mdns::MULTICAST_GROUP, &Ipv4Addr::UNSPECIFIED)?;
    socket.set_multicast_loop_v4(true)?;
    socket.set_nonblocking(true)?;
    UdpSocket::from_std(std::net::UdpSocket::from(socket))
}

/// Runs the name service until the process ends: periodic and triggered
/// announcements, reception of peer packets, repetition of discovery
/// questions and expiry of silent peers. `port` is the bus-to-bus TCP port
/// announced to the peers; `v0` and `mdns` are the sockets of the enabled
/// protocol versions.
pub(crate) async fn run(
    inner: Arc<RouterInner>,
    v0: Option<UdpSocket>,
    mdns_socket: Option<UdpSocket>,
    port: u16,
    mut commands: mpsc::Receiver<Command>,
    protocols: DiscoveryProtocols,
) {
    let mut packet_id: u16 = 0;
    if let Some(socket) = v0.as_ref() {
        announce(socket, &inner, port).await;
    }
    if let Some(socket) = mdns_socket.as_ref() {
        packet_id = packet_id.wrapping_add(1);
        announce_v2(&inner, socket, port, packet_id).await;
    }
    let mut interval = tokio::time::interval(ANNOUNCE_INTERVAL);
    let mut sweep = tokio::time::interval(SWEEP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_triggered = Instant::now();
    let mut v2_interval = tokio::time::interval(V2_ANNOUNCE_INTERVAL);
    v2_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buffer = vec![0u8; 1500];
    let mut mdns_buffer = vec![0u8; 1500];
    loop {
        tokio::select! {
            _ = interval.tick(), if v0.is_some() => {
                announce(v0.as_ref().unwrap(), &inner, port).await;
            }
            _ = v2_interval.tick(), if mdns_socket.is_some() => {
                packet_id = packet_id.wrapping_add(1);
                announce_v2(&inner, mdns_socket.as_ref().unwrap(), port, packet_id).await;
            }
            _ = sweep.tick() => {
                let now = Instant::now();
                let expired = inner.discovered.lock().await.expire(now);
                for peer in expired {
                    trace::info!("routing node {} ({}) expired", peer.guid, peer.address);
                    let lost = peer.names.into_iter().collect::<Vec<_>>();
                    merge_imports(
                        &inner,
                        &crate::controller_name(&peer.guid),
                        &PeerDelta {
                            found: Vec::new(),
                            lost: lost.clone(),
                        },
                    )
                    .await;
                    let delta = PeerDelta {
                        found: Vec::new(),
                        lost,
                    };
                    report_delta(&inner, &delta).await;
                }
                if protocols.v0 {
                    let v0_socket = v0.as_ref();
                    for peer in inner.discovered.lock().await.peers_to_poke(now) {
                        let Some(socket) = v0_socket else {
                            break;
                        };
                        let packet = NsPacket {
                            timer: 0,
                            questions: vec![WhoHas {
                                names: peer.names.iter().cloned().collect(),
                            }],
                            answers: Vec::new(),
                        };
                        if let Err(error) = socket.send_to(&packet.encode(), peer.address).await {
                            trace::warn!("keepalive question to {} failed: {error}", peer.address);
                        } else {
                            trace::debug!(
                                "poked silent routing node {} at {}",
                                peer.guid,
                                peer.address
                            );
                        }
                    }
                }
            }
            command = commands.recv() => match command {
                Some(Command::Announce) => {
                    if last_triggered.elapsed() >= MIN_TRIGGER_INTERVAL {
                        last_triggered = Instant::now();
                        if let Some(socket) = v0.as_ref() {
                            announce(socket, &inner, port).await;
                        }
                        if let Some(socket) = mdns_socket.as_ref() {
                            packet_id = packet_id.wrapping_add(1);
                            announce_v2(&inner, socket, port, packet_id).await;
                        }
                    }
                }
                Some(Command::Dial { address, reply }) => {
                    let dial_inner = Arc::clone(&inner);
                    tokio::spawn(async move {
                        let result = crate::relay::connect(&dial_inner, address).await;
                        let _ = reply.send(result);
                    });
                }
                Some(Command::Find(prefix)) => {
                    if let Some(socket) = v0.as_ref() {
                        let packet = NsPacket::question(&prefix);
                        for attempt in 0..FIND_RETRIES {
                            if attempt > 0 {
                                tokio::time::sleep(FIND_RETRY_INTERVAL).await;
                            }
                            if let Err(error) = socket
                                .send_to(&packet.encode(), (MULTICAST_GROUP, MULTICAST_PORT))
                                .await
                            {
                                trace::warn!("discovery question failed: {error}");
                                break;
                            }
                        }
                        trace::debug!("asked who advertises {prefix}");
                    }
                    if let Some(socket) = mdns_socket.as_ref() {
                        packet_id = packet_id.wrapping_add(1);
                        send_search_v2(&inner, socket, &[prefix], packet_id).await;
                    }
                }
                None => return,
            },
            result = async {
                match v0.as_ref() {
                    Some(socket) => socket.recv_from(&mut buffer).await,
                    None => std::future::pending().await,
                }
            } => match result {
                Ok((size, source)) => {
                    let socket = v0.as_ref().unwrap();
                    if let Some(packet) = NsPacket::decode(&buffer[..size]) {
                        process_packet(&inner, source, socket, &packet).await;
                        if !packet.answers.is_empty() && last_triggered.elapsed() >= MIN_TRIGGER_INTERVAL {
                            last_triggered = Instant::now();
                            announce(socket, &inner, port).await;
                        }
                    } else {
                        trace::debug!(
                            "unrecognized name service packet from {source}: {}",
                            hex_dump(&buffer[..size])
                        );
                    }
                }
                Err(error) => trace::warn!("name service reception failed: {error}"),
            },
            result = async {
                match mdns_socket.as_ref() {
                    Some(socket) => socket.recv_from(&mut mdns_buffer).await,
                    None => std::future::pending().await,
                }
            } => match result {
                Ok((size, source)) => {
                    handle_mdns_packet(&inner, mdns_socket.as_ref().unwrap(), port, &mut packet_id, &mdns_buffer[..size], source).await;
                }
                Err(error) => trace::warn!("mDNS reception failed: {error}"),
            },
        }
    }
}

/// Handles one mDNS datagram: a response from a peer becomes a peer
/// announcement, a query for our service is answered with an advertisement
/// of the matching names.
async fn handle_mdns_packet(
    inner: &Arc<RouterInner>,
    socket: &UdpSocket,
    port: u16,
    packet_id: &mut u16,
    packet: &[u8],
    source: SocketAddr,
) {
    let message = match hickory_proto::op::Message::from_vec(packet) {
        Ok(message) => message,
        Err(error) => {
            trace::debug!("undecodable mDNS packet from {source}: {error}");
            return;
        }
    };
    if let Some(announcement) = mdns::parse_response(&message, source, &inner.guid) {
        trace::debug!(
            "version 2 advertisement from routing node {} at {} ({} name(s))",
            announcement.guid,
            announcement.address,
            announcement.names.len()
        );
        handle_announcement(
            inner,
            &announcement.guid,
            announcement.address,
            &announcement.names,
            true,
            announcement.withdraw,
        )
        .await;
        return;
    }
    if let Some(query) = mdns::parse_query(&message, &inner.guid) {
        *packet_id = packet_id.wrapping_add(1);
        respond_to_query_v2(inner, socket, port, query, *packet_id).await;
    }
}

/// Starts the name service for the router: binds the multicast sockets of
/// the requested protocol versions, spawns the announcement and reception
/// tasks, and keeps the command channel in the router state for the
/// discovery services.
pub(crate) async fn enable(
    inner: &Arc<RouterInner>,
    port: u16,
    protocols: DiscoveryProtocols,
) -> Result<(), std::io::Error> {
    let v0 = if protocols.v0 {
        Some(bind_socket().await?)
    } else {
        None
    };
    let mdns_socket = if protocols.v2 {
        Some(bind_mdns_socket().await?)
    } else {
        None
    };
    let (command_tx, command_rx) = mpsc::channel(8);
    *inner.discovery_commands.lock().await = Some(command_tx);
    tokio::spawn(run(
        Arc::clone(inner),
        v0,
        mdns_socket,
        port,
        command_rx,
        protocols,
    ));
    let mut sync_events = inner.sync_events.subscribe();
    let announce_inner = Arc::clone(inner);
    tokio::spawn(async move {
        while let Ok(event) = sync_events.recv().await {
            if let crate::relay::SyncEvent::NameChanged { .. } = event {
                if let Some(sender) = announce_inner.discovery_commands.lock().await.as_ref() {
                    let _ = sender.send(Command::Announce).await;
                }
            }
        }
    });
    trace::info!(
        "name service enabled (v0: {}, v2: {}), announcing port {port}",
        protocols.v0,
        protocols.v2
    );
    Ok(())
}

/// Asks the network who advertises `prefix`; a no-op when the name service
/// is not enabled.
pub(crate) async fn send_find(inner: &Arc<RouterInner>, prefix: &str) {
    let sender = inner.discovery_commands.lock().await.clone();
    if let Some(sender) = sender {
        let _ = sender.send(Command::Find(prefix.to_owned())).await;
    }
}

/// Joins a session hosted by a name that no local client owns but a
/// discovered peer advertises: establishes a relay link to the peer the way
/// the reference `JoinSessionThread::RunJoin` dials the address reported by
/// the name service, then performs the remote join over the link.
pub(crate) async fn join_discovered(
    inner: &Arc<RouterInner>,
    source: &str,
    request: &crate::Message,
    host: &str,
    port: u16,
    options: &crate::Value,
) -> (crate::Message, Vec<(String, crate::Message)>) {
    let no_session = crate::sessions::DISPOSITION_NO_SESSION;
    let connect_failed = crate::sessions::DISPOSITION_CONNECT_FAILED;
    let failed = crate::sessions::DISPOSITION_FAILED;
    let Some(peer) = inner
        .discovered
        .lock()
        .await
        .peer_for_name(host)
        .map(|peer| (peer.guid.clone(), peer.address))
    else {
        return (
            standard::join_failed_reply(source, request, no_session),
            Vec::new(),
        );
    };
    let (guid, address) = peer;
    let link_id = crate::controller_name(&guid);
    let already_linked = inner.relays.lock().await.link(&link_id).is_some();
    if already_linked {
        return crate::relay::join_remote(inner, &link_id, source, request, host, port, options)
            .await;
    }
    trace::info!("joining {host} on discovered routing node {guid} at {address}");
    let sender = inner.discovery_commands.lock().await.clone();
    let Some(sender) = sender else {
        return (
            standard::join_failed_reply(source, request, failed),
            Vec::new(),
        );
    };
    let (reply, answer) = oneshot::channel();
    if sender.send(Command::Dial { address, reply }).await.is_err() {
        return (
            standard::join_failed_reply(source, request, failed),
            Vec::new(),
        );
    }
    match answer.await {
        Ok(Ok(link_id)) => {
            crate::relay::join_remote(inner, &link_id, source, request, host, port, options).await
        }
        Ok(Err(error @ RouterError::InvalidHandshake(_))) => {
            trace::warn!("relay link to discovered node {guid} refused: {error}");
            (
                standard::join_failed_reply(source, request, no_session),
                Vec::new(),
            )
        }
        Ok(Err(error)) => {
            trace::warn!("relay link to discovered node {guid} failed: {error}");
            (
                standard::join_failed_reply(source, request, connect_failed),
                Vec::new(),
            )
        }
        Err(_) => {
            trace::warn!("relay link dial to discovered node {guid} was dropped");
            (
                standard::join_failed_reply(source, request, failed),
                Vec::new(),
            )
        }
    }
}

/// Establishes relay links to every discovered peer as soon as a local
/// client shows interest in remote traffic: an active match rule
/// (`AddMatch`, which covers `who_implements` and About announcements) or an
/// active discovery subscription. The reference daemon establishes its
/// bus-to-bus links the same lazy way, and needs them before the sessionless
/// signal spreading (`SessionlessObj::SendMatchingThroughEndpoint`) can
/// forward About `Announce` signals across the synced match rules
/// (`DaemonRouter::AddCompatibilityOverride`).
///
/// Attempts are rate-limited per peer with [`LINK_DIAL_COOLDOWN`] so a node
/// that refuses links is not redialed on every packet or match rule; a
/// successful link is skipped through the relay table. Doing nothing when
/// discovery is disabled (no name service task) keeps the router usable as a
/// pure local hub.
pub(crate) async fn ensure_interest_links(inner: &Arc<RouterInner>) {
    let has_interest = {
        let rules = inner.rules.lock().await;
        let names = inner.names.lock().await;
        rules.values().any(|client_rules| !client_rules.is_empty()) || names.has_finders()
    };
    if !has_interest {
        return;
    }
    let Some(sender) = inner.discovery_commands.lock().await.clone() else {
        return;
    };
    for peer in inner.discovered.lock().await.peers() {
        let link_id = crate::controller_name(&peer.guid);
        if inner.relays.lock().await.link(&link_id).is_some() {
            continue;
        }
        {
            let mut attempts = inner.link_attempts.lock().await;
            if attempts
                .get(&link_id)
                .is_some_and(|at| at.elapsed() < LINK_DIAL_COOLDOWN)
            {
                continue;
            }
            attempts.insert(link_id.clone(), Instant::now());
        }
        trace::info!(
            "connecting to routing node {guid} at {address} for local interest",
            guid = peer.guid,
            address = peer.address
        );
        let (reply, answer) = oneshot::channel();
        if sender
            .send(Command::Dial {
                address: peer.address,
                reply,
            })
            .await
            .is_err()
        {
            return;
        }
        let dial_guid = peer.guid.clone();
        tokio::spawn(async move {
            match answer.await {
                Ok(Ok(link)) => {
                    trace::info!("relay link {link} established for local interest");
                }
                Ok(Err(error)) => {
                    trace::warn!("relay link to discovered node {dial_guid} failed: {error}");
                }
                Err(_) => {
                    trace::warn!("relay link dial to discovered node {dial_guid} was dropped");
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_names() -> Vec<String> {
        vec![
            "org.example.Service".to_owned(),
            "org.example.Other".to_owned(),
        ]
    }

    #[test]
    fn round_trips_an_announcement_packet() {
        let packet =
            NsPacket::announcement("aabbccdd00112233445566778899aabb", 9955, &sample_names());
        let decoded = NsPacket::decode(&packet.encode()).expect("a well-formed packet");
        assert_eq!(decoded, packet);
        assert_eq!(decoded.answers[0].guid, "aabbccdd00112233445566778899aabb");
        assert_eq!(decoded.answers[0].port, 9955);
        assert_eq!(decoded.answers[0].names, sample_names());
        assert_eq!(decoded.answers[0].ipv4, None);
    }

    #[test]
    fn round_trips_an_answer_with_an_ipv4_address() {
        let packet = NsPacket {
            timer: 120,
            questions: Vec::new(),
            answers: vec![IsAt {
                guid: "aabbccdd00112233445566778899aabb".to_owned(),
                port: 1234,
                names: vec!["org.example.Solo".to_owned()],
                ipv4: Some(Ipv4Addr::new(192, 168, 1, 7)),
            }],
        };
        let decoded = NsPacket::decode(&packet.encode()).expect("a well-formed packet");
        assert_eq!(decoded, packet);
    }

    #[test]
    fn round_trips_a_discovery_packet() {
        let packet = NsPacket::question("org.example");
        let decoded = NsPacket::decode(&packet.encode()).expect("a well-formed packet");
        assert_eq!(decoded, packet);
    }

    #[test]
    fn accepts_compatibility_marked_answers() {
        let marked =
            NsPacket::announcement("aabbccdd00112233445566778899aabb", 9955, &sample_names());
        let answer = &marked.answers[0];
        let mut encoded = vec![0u8, 0, 1, marked.timer];
        let flags =
            IS_AT_TYPE << 6 | FLAG_GUID | FLAG_COMPLETE | FLAG_TCP | FLAG_UDP_COMPAT | FLAG_IPV4;
        let mut is_at = vec![flags];
        is_at.push(2);
        is_at.extend_from_slice(&9955u16.to_be_bytes());
        is_at.extend_from_slice(&[192, 168, 1, 2]);
        write_string(&mut is_at, &answer.guid);
        for name in &answer.names {
            write_string(&mut is_at, name);
        }
        encoded.extend_from_slice(&is_at);
        let decoded = NsPacket::decode(&encoded).expect("a U-marked packet is accepted");
        assert_eq!(decoded.answers[0].ipv4, Some(Ipv4Addr::new(192, 168, 1, 2)));
    }

    /// Builds a version 1 packet wrapping one answer with the given flags
    /// and endpoint layout.
    fn version_one_packet(flags: u8, answer: &IsAt) -> Vec<u8> {
        let mut encoded = vec![1u8, 0, 1, 0];
        let mut is_at = vec![flags];
        is_at.push(answer.names.len() as u8);
        is_at.extend_from_slice(&TRANSPORT_TCP.to_be_bytes());
        if flags & FLAG_RELIABLE_IPV4 != 0 {
            is_at.extend_from_slice(&[192, 168, 137, 102]);
            is_at.extend_from_slice(&9955u16.to_be_bytes());
        }
        if flags & FLAG_UNRELIABLE_IPV4 != 0 {
            is_at.extend_from_slice(&[192, 168, 137, 102]);
            is_at.extend_from_slice(&9956u16.to_be_bytes());
        }
        if flags & FLAG_RELIABLE_IPV6 != 0 {
            is_at.extend_from_slice(&[0xfe; 16]);
            is_at.extend_from_slice(&9955u16.to_be_bytes());
        }
        if flags & FLAG_UNRELIABLE_IPV6 != 0 {
            is_at.extend_from_slice(&[0xfe; 16]);
            is_at.extend_from_slice(&9956u16.to_be_bytes());
        }
        if flags & FLAG_GUID != 0 {
            write_string(&mut is_at, &answer.guid);
        }
        for name in &answer.names {
            write_string(&mut is_at, name);
        }
        encoded.extend_from_slice(&is_at);
        encoded
    }

    #[test]
    fn decodes_version_one_answers_with_a_reliable_ipv4_endpoint() {
        let answer = IsAt {
            guid: "aabbccdd00112233445566778899aabb".to_owned(),
            port: 9955,
            names: sample_names(),
            ipv4: Some(Ipv4Addr::new(192, 168, 137, 102)),
        };
        let flags =
            IS_AT_TYPE << 6 | FLAG_GUID | FLAG_COMPLETE | FLAG_RELIABLE_IPV4 | FLAG_RELIABLE_IPV6;
        let decoded =
            NsPacket::decode(&version_one_packet(flags, &answer)).expect("a v1 packet decodes");
        assert_eq!(decoded.answers, vec![answer]);
    }

    #[test]
    fn skips_version_one_answers_without_a_usable_tcp_endpoint() {
        let answer = IsAt {
            guid: "aabbccdd00112233445566778899aabb".to_owned(),
            port: 9955,
            names: sample_names(),
            ipv4: None,
        };
        let unreliable = IS_AT_TYPE << 6 | FLAG_GUID | FLAG_COMPLETE | FLAG_UNRELIABLE_IPV4;
        let decoded =
            NsPacket::decode(&version_one_packet(unreliable, &answer)).expect("the packet decodes");
        assert!(decoded.answers.is_empty(), "UDP-only answers are skipped");

        let foreign_transport = IS_AT_TYPE << 6 | FLAG_GUID | FLAG_COMPLETE | FLAG_RELIABLE_IPV4;
        let mut packet = version_one_packet(foreign_transport, &answer);
        packet[4 + 2] = 0x00;
        packet[4 + 3] = 0x08;
        let decoded = NsPacket::decode(&packet).expect("the packet decodes");
        assert!(
            decoded.answers.is_empty(),
            "non-TCP transport masks are skipped"
        );

        let no_guid = IS_AT_TYPE << 6 | FLAG_COMPLETE | FLAG_RELIABLE_IPV4;
        let decoded =
            NsPacket::decode(&version_one_packet(no_guid, &answer)).expect("the packet decodes");
        assert!(decoded.answers.is_empty(), "GUID-less answers are skipped");
    }

    #[test]
    fn rejects_unknown_message_versions() {
        let packet = vec![2u8, 0, 0, 0];
        assert!(NsPacket::decode(&packet).is_none());
    }

    #[test]
    fn rejects_truncated_and_foreign_packets() {
        let mut truncated =
            NsPacket::announcement("aabbccdd00112233445566778899aabb", 9955, &sample_names())
                .encode();
        truncated.truncate(truncated.len() - 4);
        assert!(NsPacket::decode(&truncated).is_none());

        let mut foreign = vec![0u8, 1, 0, 0];
        foreign.extend_from_slice(&[3u8 << 6, 0]);
        assert!(
            NsPacket::decode(&foreign).is_none(),
            "foreign types are skipped"
        );
    }

    /// Replays the console scenario: a client subscribed with the empty
    /// search string (find all) must receive `FoundAdvertisedName` for names
    /// a peer advertises, with the bare prefix it subscribed with, and the
    /// imported name must resolve to the peer's controller name through
    /// `GetNameOwner` so clients can route to it once the relay link exists.
    #[test]
    fn exposes_discovered_names_to_a_find_all_client() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let router = crate::Router::bind("127.0.0.1:0").await.unwrap();
            let address = router.local_addr().unwrap();
            let inner = test_support::router_inner(&router);
            tokio::spawn(router.run());
            use test_client::TestClient;
            let mut subscriber = TestClient::connect(address).await.unwrap();
            TestClient::find_advertised_name(&mut subscriber, "")
                .await
                .unwrap();
            let reply = subscriber.receive().await.unwrap();
            assert_eq!(reply.message_type, alljoyn_wire::MessageType::MethodReturn);

            let guid = "19034eef876746e29eaa3353b9910ffc";
            let source = SocketAddr::from((Ipv4Addr::new(192, 168, 137, 102), 9955));
            let responder_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            responder_socket.set_nonblocking(true).unwrap();
            let responder = UdpSocket::from_std(responder_socket).unwrap();
            let packet = NsPacket::announcement(guid, 9955, &["com.acme.Device".to_owned()]);
            process_packet(&inner, source, &responder, &packet).await;

            let event = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
                .await
                .expect("the discovery subscriber should be notified")
                .unwrap();
            assert_eq!(
                event.decode_body().unwrap(),
                vec![
                    alljoyn_wire::Value::String("com.acme.Device".to_owned()),
                    alljoyn_wire::Value::UInt16(TRANSPORT_TCP),
                    alljoyn_wire::Value::String(String::new()),
                ],
                "the find-all subscriber receives the bare empty prefix"
            );

            let controller = crate::controller_name(guid);
            assert_eq!(
                inner.names.lock().await.owner("com.acme.Device"),
                Some(controller.as_str())
            );
            TestClient::get_name_owner(&mut subscriber, "com.acme.Device")
                .await
                .unwrap();
            let reply = subscriber.receive().await.unwrap();
            assert_eq!(
                reply.decode_body().unwrap(),
                vec![alljoyn_wire::Value::String(controller)],
                "the imported name resolves to the peer controller name"
            );
        });
    }

    /// A client that starts discovering after a peer announcement must get
    /// the already imported names replayed, like the reference
    /// `ProcFindAdvertisement` replays its name map.
    #[test]
    fn replays_discovered_names_to_a_late_subscriber() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let router = crate::Router::bind("127.0.0.1:0").await.unwrap();
            let address = router.local_addr().unwrap();
            let inner = test_support::router_inner(&router);
            tokio::spawn(router.run());

            let guid = "19034eef876746e29eaa3353b9910ffc";
            let source = SocketAddr::from((Ipv4Addr::new(192, 168, 137, 102), 9955));
            let responder_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            responder_socket.set_nonblocking(true).unwrap();
            let responder = UdpSocket::from_std(responder_socket).unwrap();
            let packet = NsPacket::announcement(guid, 9955, &["com.acme.Device".to_owned()]);
            process_packet(&inner, source, &responder, &packet).await;

            use test_client::TestClient;
            let mut subscriber = TestClient::connect(address).await.unwrap();
            TestClient::find_advertised_name(&mut subscriber, "")
                .await
                .unwrap();
            let reply = subscriber.receive().await.unwrap();
            assert_eq!(reply.message_type, alljoyn_wire::MessageType::MethodReturn);
            let event = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
                .await
                .expect("the replayed announcement should be delivered")
                .unwrap();
            assert_eq!(
                event.decode_body().unwrap(),
                vec![
                    alljoyn_wire::Value::String("com.acme.Device".to_owned()),
                    alljoyn_wire::Value::UInt16(TRANSPORT_TCP),
                    alljoyn_wire::Value::String(String::new()),
                ]
            );
        });
    }

    /// A local client with a match rule must cause the router to dial relay
    /// links to the peers it has discovered, so that sessionless signals such
    /// as the About `Announce` can spread over the synced match rules, the
    /// way the reference `SessionlessObj::SendMatchingThroughEndpoint` needs
    /// bus-to-bus endpoints to forward announcements.
    #[tokio::test]
    async fn links_discovered_peers_for_local_interest() {
        let host = crate::Router::bind("127.0.0.1:0").await.unwrap();
        let host_address = host.local_addr().unwrap();
        let host_guid = host.global_guid().to_owned();
        tokio::spawn(host.run());

        let router = crate::Router::bind("127.0.0.1:0").await.unwrap();
        let address = router.local_addr().unwrap();
        let inner = test_support::router_inner(&router);
        router.enable_discovery().await.unwrap();
        tokio::spawn(router.run());

        use test_client::TestClient;
        let mut subscriber = TestClient::connect(address).await.unwrap();
        TestClient::add_match(&mut subscriber, "type='signal',sessionless='t'")
            .await
            .unwrap();
        let reply = subscriber.receive().await.unwrap();
        assert_eq!(reply.message_type, alljoyn_wire::MessageType::MethodReturn);

        let source = host_address;
        let responder_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        responder_socket.set_nonblocking(true).unwrap();
        let responder = UdpSocket::from_std(responder_socket).unwrap();
        let packet = NsPacket::announcement(
            &host_guid,
            host_address.port(),
            &["com.acme.Device".to_owned()],
        );
        process_packet(&inner, source, &responder, &packet).await;

        let link = crate::controller_name(&host_guid);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if inner.relays.lock().await.link(&link).is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the router should have dialed the discovered peer for local interest"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A router restricted to the version 2 name service must discover its
    /// peers through mDNS and link to them for interested local clients,
    /// like the version 0 path does.
    #[tokio::test]
    async fn links_discovered_peers_for_local_interest_with_mdns() {
        let host = crate::Router::bind("127.0.0.1:0").await.unwrap();
        let host_address = host.local_addr().unwrap();
        let host_guid = host.global_guid().to_owned();
        tokio::spawn(host.run());

        let router = crate::Router::bind("127.0.0.1:0").await.unwrap();
        let address = router.local_addr().unwrap();
        let inner = test_support::router_inner(&router);
        router
            .enable_discovery_with(crate::DiscoveryProtocols {
                v0: false,
                v2: true,
            })
            .await
            .unwrap();
        tokio::spawn(router.run());

        use test_client::TestClient;
        let mut subscriber = TestClient::connect(address).await.unwrap();
        TestClient::add_match(&mut subscriber, "type='signal',sessionless='t'")
            .await
            .unwrap();
        let reply = subscriber.receive().await.unwrap();
        assert_eq!(reply.message_type, alljoyn_wire::MessageType::MethodReturn);

        let advertisement = mdns::advertisement(
            &host_guid,
            host_address.port(),
            Ipv4Addr::LOCALHOST,
            &["com.acme.Device".to_owned()],
            mdns::ADVERTISEMENT_TTL,
            1,
        )
        .unwrap();
        let sender = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
        sender
            .join_multicast_v4(&mdns::MULTICAST_GROUP, &Ipv4Addr::UNSPECIFIED)
            .unwrap();
        sender
            .send_to(
                &advertisement.to_vec().unwrap(),
                (mdns::MULTICAST_GROUP, mdns::MULTICAST_PORT),
            )
            .unwrap();

        let link = crate::controller_name(&host_guid);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if inner.relays.lock().await.link(&link).is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the router should have dialed the peer discovered with mDNS"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[test]
    fn filters_only_the_router_bus_services() {
        assert!(is_advertisable("com.acme.Device"));
        assert!(is_advertisable("org.alljoyn.About"));
        assert!(is_advertisable("org.alljoyn.Config"));
        assert!(!is_advertisable("org.freedesktop.DBus"));
        assert!(!is_advertisable("org.alljoyn.Bus"));
        assert!(!is_advertisable("org.alljoyn.Daemon"));
        assert!(!is_advertisable(":unique.name.1"));
        assert!(!is_advertisable("not a bus name"));
    }

    #[test]
    fn wildcard_match_follows_the_reference_semantics() {
        assert!(wildcard_match("org.example.Service", "org.example.Service"));
        assert!(wildcard_match("org.example.Service", "org.example*"));
        assert!(wildcard_match("org.example.Service", "*"));
        assert!(wildcard_match("org.example.Service", "org.?xample.Service"));
        assert!(!wildcard_match("org.example.Service", "org.example"));
        assert!(!wildcard_match("org.example.Service", "org.other.Service"));
        assert!(!wildcard_match("org.example.Service", ""));
        assert!(!wildcard_match("", "*"));
        assert!(!wildcard_match("org.example.Service", "org.ex*other"));
    }

    #[test]
    fn tracks_found_lost_and_withdrawn_names() {
        let now = Instant::now();
        let mut peers = DiscoveredPeers::new();
        let address = SocketAddr::from((Ipv4Addr::new(192, 168, 1, 2), 9955));

        let delta = peers.update("guid1", address, &sample_names(), true, false, now);
        assert_eq!(delta.found, sample_names());
        assert!(delta.lost.is_empty());

        let delta = peers.update("guid1", address, &sample_names(), true, false, now);
        assert!(delta.found.is_empty() && delta.lost.is_empty());

        let remaining = vec!["org.example.Service".to_owned()];
        let delta = peers.update("guid1", address, &remaining, true, false, now);
        assert_eq!(delta.lost, vec!["org.example.Other".to_owned()]);

        let delta = peers.update(
            "guid1",
            address,
            &["org.example.Service".to_owned()],
            false,
            true,
            now,
        );
        assert_eq!(delta.lost, vec!["org.example.Service".to_owned()]);
        assert!(peers.peer_for_name("org.example.Service").is_none());

        assert!(peers.expire(now).is_empty());
        let expired = peers.expire(now + PEER_TIMEOUT + Duration::from_secs(1));
        assert_eq!(expired.len(), 1);
        assert!(peers.is_empty());
    }

    /// A peer silent for more than `QUESTION_TIME` must be probed for a
    /// keepalive, at most once per `QUESTION_INTERVAL`, and must survive
    /// until the full `PEER_TIMEOUT` elapses: the reference retransmits its
    /// announcements every `RETRANSMIT_TIME` (40 s), longer than a naive
    /// 30 s timeout, which produced spurious
    /// `LostAdvertisedName`/`FoundAdvertisedName` cycles.
    #[test]
    fn pokes_silent_peers_instead_of_expiring_them() {
        let now = Instant::now();
        let mut peers = DiscoveredPeers::new();
        let address = SocketAddr::from((Ipv4Addr::new(192, 168, 1, 2), 9955));
        peers.update("guid1", address, &sample_names(), true, false, now);

        assert!(peers.peers_to_poke(now).is_empty());
        assert!(peers.peers_to_poke(now + QUESTION_TIME).is_empty());
        let pokes = peers.peers_to_poke(now + QUESTION_TIME + Duration::from_secs(1));
        assert_eq!(pokes.len(), 1);
        assert_eq!(pokes[0].guid, "guid1");

        assert!(peers
            .peers_to_poke(now + QUESTION_TIME + Duration::from_secs(2))
            .is_empty());
        assert_eq!(
            peers
                .peers_to_poke(now + QUESTION_TIME + Duration::from_secs(1) + QUESTION_INTERVAL)
                .len(),
            1
        );

        assert!(peers
            .expire(now + QUESTION_TIME + QUESTION_INTERVAL)
            .is_empty());
        assert_eq!(
            peers
                .expire(now + PEER_TIMEOUT + Duration::from_secs(1))
                .len(),
            1
        );
        assert!(peers
            .peers_to_poke(now + PEER_TIMEOUT + Duration::from_secs(2))
            .is_empty());
    }

    #[test]
    fn discovers_a_peer_and_reports_its_names_to_finders() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let router = crate::Router::bind("127.0.0.1:0").await.unwrap();
            let address = router.local_addr().unwrap();
            let inner = test_support::router_inner(&router);
            tokio::spawn(router.run());
            use test_client::TestClient;
            let mut subscriber = TestClient::connect(address).await.unwrap();
            TestClient::find_advertised_name(&mut subscriber, "org.example")
                .await
                .unwrap();
            let reply = subscriber
                .receive()
                .await
                .expect("the FindAdvertisedName reply is well-formed");
            assert_eq!(
                reply.message_type,
                alljoyn_wire::MessageType::MethodReturn,
                "FindAdvertisedName is answered"
            );

            let source = SocketAddr::from((Ipv4Addr::new(192, 168, 1, 2), 9955));
            let responder_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            responder_socket.set_nonblocking(true).unwrap();
            let responder = UdpSocket::from_std(responder_socket).unwrap();
            let packet =
                NsPacket::announcement("aabbccdd00112233445566778899aabb", 9955, &sample_names());
            process_packet(&inner, source, &responder, &packet).await;

            let event = tokio::time::timeout(Duration::from_secs(2), subscriber.receive())
                .await
                .expect("the discovery subscriber should be notified")
                .unwrap();
            assert_eq!(
                event.field(3),
                Some(&alljoyn_wire::HeaderField::Member(
                    "FoundAdvertisedName".to_owned()
                ))
            );
            assert_eq!(
                event.decode_body().unwrap(),
                vec![
                    alljoyn_wire::Value::String("org.example.Service".to_owned()),
                    alljoyn_wire::Value::UInt16(TRANSPORT_TCP),
                    alljoyn_wire::Value::String("org.example".to_owned()),
                ]
            );

            let peers = inner.discovered.lock().await;
            assert_eq!(
                peers.peer_for_name("org.example.Other").unwrap().address,
                source
            );
        });
    }

    #[tokio::test]
    async fn exchanges_packets_over_real_multicast() {
        let socket_a = bind_socket().await.expect("multicast should be available");
        let socket_b = bind_socket().await.expect("multicast should be available");
        let packet =
            NsPacket::announcement("aabbccdd00112233445566778899aabb", 9955, &sample_names());
        socket_a
            .send_to(&packet.encode(), (MULTICAST_GROUP, MULTICAST_PORT))
            .await
            .unwrap();
        let mut buffer = vec![0u8; 1500];
        let (size, _source) =
            tokio::time::timeout(Duration::from_secs(2), socket_b.recv_from(&mut buffer))
                .await
                .expect("the peer announcement should be received")
                .unwrap();
        let decoded = NsPacket::decode(&buffer[..size]).expect("a well-formed packet");
        assert_eq!(decoded, packet);
    }

    mod test_client {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        pub(crate) struct TestClient {
            stream: tokio::net::TcpStream,
        }

        impl TestClient {
            pub(crate) async fn connect(address: std::net::SocketAddr) -> std::io::Result<Self> {
                let mut stream = tokio::net::TcpStream::connect(address).await?;
                stream.write_all(&[0]).await?;
                stream.write_all(b"AUTH ANONYMOUS\r\n").await?;
                let mut line = Vec::new();
                let mut byte = [0u8; 1];
                loop {
                    stream.read_exact(&mut byte).await?;
                    if byte[0] == b'\n' {
                        break;
                    }
                    if byte[0] != b'\r' {
                        line.push(byte[0]);
                    }
                }
                stream
                    .write_all(b"BEGIN 00000000000000000000000000000000\r\n")
                    .await?;
                let hello = super::test_support::dbus_hello();
                let hello_bytes = hello.encode().expect("the hello message encodes");
                stream.write_all(&hello_bytes).await?;
                let reply = alljoyn_wire::read_message(&mut stream)
                    .await
                    .expect("the hello reply is well-formed");
                assert_eq!(
                    reply.message_type,
                    alljoyn_wire::MessageType::MethodReturn,
                    "the hello reply is a method return"
                );
                Ok(Self { stream })
            }

            pub(crate) async fn find_advertised_name(
                &mut self,
                prefix: &str,
            ) -> std::io::Result<()> {
                let call = super::test_support::bus_call(
                    "/org/alljoyn/Bus",
                    "org.alljoyn.Bus",
                    2,
                    "FindAdvertisedName",
                    "s",
                    &[alljoyn_wire::Value::String(prefix.to_owned())],
                );
                let bytes = call.encode().expect("test messages encode");
                self.stream.write_all(&bytes).await
            }

            pub(crate) async fn add_match(&mut self, rule: &str) -> std::io::Result<()> {
                let call = super::test_support::bus_call(
                    "/org/freedesktop/DBus",
                    "org.freedesktop.DBus",
                    4,
                    "AddMatch",
                    "s",
                    &[alljoyn_wire::Value::String(rule.to_owned())],
                );
                let bytes = call.encode().expect("test messages encode");
                self.stream.write_all(&bytes).await
            }

            pub(crate) async fn get_name_owner(&mut self, name: &str) -> std::io::Result<()> {
                let call = super::test_support::bus_call(
                    "/org/freedesktop/DBus",
                    "org.freedesktop.DBus",
                    3,
                    "GetNameOwner",
                    "s",
                    &[alljoyn_wire::Value::String(name.to_owned())],
                );
                let bytes = call.encode().expect("test messages encode");
                self.stream.write_all(&bytes).await
            }

            pub(crate) async fn receive(
                &mut self,
            ) -> Result<alljoyn_wire::Message, alljoyn_wire::DecodeError> {
                alljoyn_wire::read_message(&mut self.stream).await
            }
        }
    }

    /// Helpers shared with the lib.rs test module.
    pub(crate) mod test_support {
        use alljoyn_wire::{encode_body, Endian, HeaderField, Message, MessageType, Value};

        pub(crate) fn bus_call(
            path: &str,
            interface: &str,
            serial: u32,
            member: &str,
            signature: &str,
            arguments: &[Value],
        ) -> Message {
            Message {
                endian: Endian::Little,
                message_type: MessageType::MethodCall,
                flags: 0,
                version: 1,
                serial,
                fields: vec![
                    HeaderField::Path(path.to_owned()),
                    HeaderField::Interface(interface.to_owned()),
                    HeaderField::Member(member.to_owned()),
                    HeaderField::Destination(interface.to_owned()),
                    HeaderField::Signature(signature.to_owned()),
                ],
                body: encode_body(Endian::Little, signature, arguments)
                    .expect("test call signatures encode"),
            }
        }

        pub(crate) fn dbus_hello() -> Message {
            Message {
                endian: Endian::Little,
                message_type: MessageType::MethodCall,
                flags: 0,
                version: 1,
                serial: 1,
                fields: vec![
                    HeaderField::Path("/org/freedesktop/DBus".to_owned()),
                    HeaderField::Interface("org.freedesktop.DBus".to_owned()),
                    HeaderField::Member("Hello".to_owned()),
                    HeaderField::Destination("org.freedesktop.DBus".to_owned()),
                ],
                body: Vec::new(),
            }
        }

        pub(crate) fn router_inner(router: &crate::Router) -> std::sync::Arc<crate::RouterInner> {
            router.inner()
        }
    }
}
