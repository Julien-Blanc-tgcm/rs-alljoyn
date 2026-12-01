//! Version 2 IP name service: discovery of routing nodes on the local
//! network with mDNS, compatible with the reference `alljoyn-daemon`
//! (`IpNameServiceImpl` with `TRANSMIT_V2`).
//!
//! The DNS wire format itself (12-octet header, domain names with optional
//! compression, resource records) is delegated to the `hickory-proto` codec;
//! this module only defines the AllJoyn-specific record layout on top of it
//! and the TXT key/value semantics.
//!
//! ## Record layout
//!
//! - **Search query** (`Query`, the reference `IpNameServiceImpl::Query`):
//!   a PTR question for `_alljoyn._tcp.local.` plus two additional TXT
//!   records: `search.<guid>.local.` carrying the search criteria
//!   (`n_<i>=<pattern>`, one `n` key per criterion, groups separated by
//!   `;_<i>` keys) and `sender-info.<guid>.local.` carrying
//!   `txtvers=0`, `pv=2` (`NS_VERSION`), `ajpv=12`
//!   (`ALLJOYN_PROTOCOL_VERSION`), `sid=<packet id>` and optionally
//!   `ipv4=<address>`/`upcv4=<port>`, the unicast endpoint the responder
//!   should reply to.
//! - **Advertisement response** (the reference `Retransmit` with
//!   `TRANSMIT_V2`): answers describing the bus endpoint — PTR
//!   `_alljoyn._tcp.local.` → `<guid>._alljoyn._tcp.local.`, SRV for that
//!   instance name (port = the bus TCP port, target `<guid>.local.`) — and
//!   additional records: the A record of `<guid>.local.` (required by the
//!   reference), `advertise.<guid>.local.` TXT carrying the names grouped by
//!   transport (`t_<i>=<transport mask hex>` followed by the `n_<i>=<name>`
//!   entries of that group) and `sender-info.<guid>.local.` TXT. A record
//!   TTL of 0 withdraws the advertisement (`exiting`).
//!
//! TXT keys used by wildcard criteria (`name`, `implements`, `transport`)
//! are abbreviated over the air (`n`, `i`, `t`) and uniquified with a
//! `_n` suffix because a record may repeat them, exactly like the
//! reference `MDNSTextRData` with `uniquifyKeys = true`; the
//! `sender-info` keys are shared and never suffixed.

use std::net::{Ipv4Addr, SocketAddr};

use hickory_proto::op::{Message, MessageType, Metadata, OpCode, Query};
use hickory_proto::rr::rdata::{A, PTR, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};

use crate::discovery::{wildcard_match, TRANSPORT_TCP};

/// The IANA-assigned IPv4 multicast group for mDNS
/// (`IPV4_MDNS_MULTICAST_GROUP` of the reference).
pub(crate) const MULTICAST_GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);

/// The IANA-assigned port for mDNS (`MULTICAST_MDNS_PORT` of the reference).
pub(crate) const MULTICAST_PORT: u16 = 5353;

/// The service type answered by version 2 participants for the TCP
/// transport.
const SERVICE_TCP: &str = "_alljoyn._tcp.local.";

/// The version of the AllJoyn TXT record layout (`MDNSTextRData::TXTVERS`).
const TXTVERS: u32 = 0;

/// The name service protocol version announced in `sender-info` records
/// (`NS_VERSION` of the reference).
const NS_VERSION: u32 = 2;

/// The AllJoyn wire protocol version announced in `sender-info` records
/// (`ALLJOYN_PROTOCOL_VERSION` of the reference).
const ALLJOYN_PROTOCOL_VERSION: u32 = 12;

/// The record TTL of a live advertisement (`m_tDuration`, the reference
/// `DEFAULT_DURATION`); zero withdraws.
pub(crate) const ADVERTISEMENT_TTL: u32 = 120;

/// Builds the `advertise.<guid>.local.` domain name.
fn advertise_name(guid: &str) -> Option<Name> {
    Name::from_utf8(format!("advertise.{guid}.local.")).ok()
}

/// Builds the `search.<guid>.local.` domain name.
fn search_name(guid: &str) -> Option<Name> {
    Name::from_utf8(format!("search.{guid}.local.")).ok()
}

/// Builds the `sender-info.<guid>.local.` domain name.
fn sender_name(guid: &str) -> Option<Name> {
    Name::from_utf8(format!("sender-info.{guid}.local.")).ok()
}

/// Whether `name` is `<prefix>.<guid>.local.` for some GUID; returns the
/// GUID label in that case.
fn guid_of_prefix(name: &Name, prefix: &str) -> Option<String> {
    let labels: Vec<_> = name
        .iter()
        .map(|label| String::from_utf8_lossy(label).to_ascii_lowercase())
        .collect();
    match labels.as_slice() {
        [label, guid, suffix] if *label == prefix && suffix == "local" => Some(guid.clone()),
        _ => None,
    }
}

/// Extracts the GUID from a `sender-info.<guid>.local.` record name.
fn sender_guid(record: &Record) -> Option<String> {
    guid_of_prefix(&record.name, "sender-info")
}

/// A builder for the character-strings of a TXT record, uniquifying repeated
/// keys with a `_n` suffix like the reference `MDNSTextRData`.
struct TxtBuilder {
    strings: Vec<String>,
    uniquifier: u32,
}

impl TxtBuilder {
    fn new() -> Self {
        Self {
            strings: vec![format!("txtvers={TXTVERS}")],
            uniquifier: 1,
        }
    }

    /// Adds a `key=value` pair with a uniquified key (repeated keys like
    /// `n` and `t` become `n_1`, `n_2`, ...).
    fn unique(&mut self, key: &str, value: &str) {
        self.strings
            .push(format!("{}_{}={}", key, self.uniquifier, value));
        self.uniquifier += 1;
    }

    /// Adds a `key=value` pair with a shared (unsuffixed) key.
    fn shared(&mut self, key: &str, value: &str) {
        self.strings.push(format!("{key}={value}"));
    }

    fn record(self, name: Name, ttl: u32) -> Option<Record> {
        Some(Record::from_rdata(
            name,
            ttl,
            RData::TXT(TXT::try_new(self.strings.iter().map(String::as_bytes)).ok()?),
        ))
    }
}

/// Parses a TXT record into `(base key, value)` pairs in wire order. The
/// base key strips the `_n` uniquifier suffix (`n_12` → `n`); keys without
/// an `=` separator are returned with an empty value.
fn parse_txt(record: &Record) -> Option<Vec<(String, String)>> {
    let RData::TXT(txt) = &record.data else {
        return None;
    };
    Some(
        txt.txt_data
            .iter()
            .map(|bytes| {
                let entry = String::from_utf8_lossy(bytes);
                match entry.split_once('=') {
                    Some((key, value)) => (base_key(key), value.to_owned()),
                    None => (base_key(&entry), String::new()),
                }
            })
            .collect(),
    )
}

/// Strips the `_n` uniquifier suffix of a TXT key.
fn base_key(key: &str) -> String {
    match key.rsplit_once('_') {
        Some((base, digits)) if !base.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) => {
            base.to_owned()
        }
        _ => key.to_owned(),
    }
}

/// Builds a version 2 advertisement, the response sent to search queries and
/// multicast periodically: PTR/SRV answers describing the bus endpoint, the A
/// record of the bus address and the `advertise`/`sender-info` additional
/// records carrying the names. A TTL of 0 withdraws the advertisement.
pub(crate) fn advertisement(
    guid: &str,
    bus_port: u16,
    address: Ipv4Addr,
    names: &[String],
    ttl: u32,
    packet_id: u16,
) -> Option<Message> {
    let service = Name::from_utf8(SERVICE_TCP).ok()?;
    let instance = Name::from_utf8(format!("{guid}.{SERVICE_TCP}")).ok()?;
    let target = Name::from_utf8(format!("{guid}.local.")).ok()?;

    let mut message = Message::query();
    message.metadata = Metadata::new(packet_id, MessageType::Response, OpCode::Query);
    message.queries = Vec::new();
    message.answers = vec![
        Record::from_rdata(service, ttl, RData::PTR(PTR(instance.clone()))),
        Record::from_rdata(
            instance,
            ttl,
            RData::SRV(SRV::new(0, 0, bus_port, target.clone())),
        ),
    ];
    message.additionals = vec![Record::from_rdata(target, ttl, RData::A(A(address)))];
    if let Some(advertise) = advertise_name(guid) {
        let mut txt = TxtBuilder::new();
        txt.unique("t", &format!("{TRANSPORT_TCP:x}"));
        for name in names {
            txt.unique("n", name);
        }
        message.additionals.push(txt.record(advertise, ttl)?);
    }
    if let Some(sender) = sender_name(guid) {
        let mut txt = TxtBuilder::new();
        txt.shared("pv", &NS_VERSION.to_string());
        txt.shared("ajpv", &ALLJOYN_PROTOCOL_VERSION.to_string());
        txt.shared("sid", &packet_id.to_string());
        message.additionals.push(txt.record(sender, ttl)?);
    }
    Some(message)
}

/// Builds a version 2 search query, the mDNS equivalent of a v0 `WhoHas`: a
/// PTR question plus `search`/`sender-info` additional records. The
/// `response` endpoint, when known, is announced in the sender info as the
/// unicast address responders should reply to.
pub(crate) fn search(
    guid: &str,
    patterns: &[String],
    packet_id: u16,
    response: Option<(Ipv4Addr, u16)>,
) -> Option<Message> {
    let service = Name::from_utf8(SERVICE_TCP).ok()?;
    let mut message = Message::query();
    message.metadata = Metadata::new(packet_id, MessageType::Query, OpCode::Query);
    message.queries = vec![Query::query(service, RecordType::PTR)];
    message.additionals = Vec::new();
    if let Some(sender) = sender_name(guid) {
        let mut txt = TxtBuilder::new();
        txt.shared("pv", &NS_VERSION.to_string());
        txt.shared("ajpv", &ALLJOYN_PROTOCOL_VERSION.to_string());
        txt.shared("sid", &packet_id.to_string());
        if let Some((address, port)) = response {
            txt.shared("ipv4", &address.to_string());
            txt.shared("upcv4", &port.to_string());
        }
        message
            .additionals
            .push(txt.record(sender, ADVERTISEMENT_TTL)?);
    }
    if !patterns.is_empty() {
        if let Some(search) = search_name(guid) {
            let mut txt = TxtBuilder::new();
            for pattern in patterns {
                txt.unique("n", pattern);
            }
            message
                .additionals
                .push(txt.record(search, ADVERTISEMENT_TTL)?);
        }
    }
    Some(message)
}

/// A peer advertisement decoded from a version 2 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerAnnouncement {
    /// The GUID announced by the peer.
    pub(crate) guid: String,
    /// The bus TCP endpoint (SRV port and A record address, falling back to
    /// the datagram source address when the A record is missing).
    pub(crate) address: SocketAddr,
    /// The names advertised for the TCP transport.
    pub(crate) names: Vec<String>,
    /// Whether the advertisement withdraws the names (record TTL of 0).
    pub(crate) withdraw: bool,
}

/// Decodes a version 2 response into a peer announcement. Returns `None` for
/// packets that are not AllJoyn advertisements (no PTR/SRV answers or no
/// sender info) and for our own advertisements.
pub(crate) fn parse_response(
    message: &Message,
    remote: SocketAddr,
    self_guid: &str,
) -> Option<PeerAnnouncement> {
    if message.metadata.message_type != MessageType::Response {
        return None;
    }
    let service = Name::from_utf8(SERVICE_TCP).ok()?;
    let ptr = message
        .answers
        .iter()
        .find(|record| record.record_type() == RecordType::PTR && record.name == service)?;
    let RData::PTR(instance) = &ptr.data else {
        return None;
    };
    let srv = message
        .answers
        .iter()
        .find(|record| record.record_type() == RecordType::SRV && record.name == **instance)?;
    let RData::SRV(srv) = &srv.data else {
        return None;
    };
    let sender = message
        .additionals
        .iter()
        .find(|record| record.record_type() == RecordType::TXT && sender_guid(record).is_some())?;
    let guid = sender_guid(sender)?;
    if guid == self_guid {
        return None;
    }
    let address = message
        .additionals
        .iter()
        .find(|record| record.record_type() == RecordType::A && record.name == srv.target)
        .and_then(|record| match &record.data {
            RData::A(address) => Some(address.0),
            _ => None,
        })
        .or_else(|| match remote {
            SocketAddr::V4(address) => Some(*address.ip()),
            _ => None,
        })?;
    let mut names = Vec::new();
    let mut withdraw = true;
    for record in message
        .additionals
        .iter()
        .filter(|record| record.record_type() == RecordType::TXT)
        .filter(|record| {
            record.name.iter().next().is_some_and(|label| {
                String::from_utf8_lossy(label).eq_ignore_ascii_case("advertise")
            })
        })
    {
        let fields = parse_txt(record)?;
        let mut transport = 0;
        for (key, value) in fields {
            match key.as_str() {
                "t" => transport = u32::from_str_radix(&value, 16).unwrap_or(0),
                "n" if transport & u32::from(TRANSPORT_TCP) != 0 => {
                    names.push(value);
                }
                _ => {}
            }
        }
        if record.ttl != 0 {
            withdraw = false;
        }
    }
    if names.is_empty() {
        return None;
    }
    Some(PeerAnnouncement {
        guid,
        address: SocketAddr::from((address, srv.port)),
        names,
        withdraw,
    })
}

/// A search query decoded from a version 2 query packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SearchQuery {
    /// The GUID of the searching node.
    pub(crate) guid: String,
    /// The wildcard patterns asked for; empty means "everything you
    /// advertise".
    pub(crate) patterns: Vec<String>,
    /// The unicast endpoint responders should reply to, announced by the
    /// searcher (`ipv4`/`upcv4`); `None` asks for a multicast response.
    pub(crate) reply: Option<SocketAddr>,
}

/// Decodes a version 2 query into a search query. Returns `None` for packets
/// without the `_alljoyn._tcp.local.` PTR question or without sender info,
/// and for our own queries.
pub(crate) fn parse_query(message: &Message, self_guid: &str) -> Option<SearchQuery> {
    if message.metadata.message_type != MessageType::Query {
        return None;
    }
    let service = Name::from_utf8(SERVICE_TCP).ok()?;
    if !message
        .queries
        .iter()
        .any(|query| query.query_type() == RecordType::PTR && *query.name() == service)
    {
        return None;
    }
    let sender = message
        .additionals
        .iter()
        .find(|record| record.record_type() == RecordType::TXT && sender_guid(record).is_some())?;
    let guid = sender_guid(sender)?;
    if guid == self_guid {
        return None;
    }
    let fields = parse_txt(sender)?;
    let mut ipv4: Option<Ipv4Addr> = None;
    let mut port = 0;
    for (key, value) in fields {
        match key.as_str() {
            "ipv4" => ipv4 = value.parse().ok(),
            "upcv4" => port = value.parse().unwrap_or(0),
            _ => {}
        }
    }
    let reply = match (ipv4, port) {
        (Some(address), port) if port != 0 => Some(SocketAddr::from((address, port))),
        _ => None,
    };
    let mut patterns = Vec::new();
    for record in message
        .additionals
        .iter()
        .filter(|record| record.record_type() == RecordType::TXT)
        .filter(|record| guid_of_prefix(&record.name, "search").is_some())
    {
        for (key, value) in parse_txt(record)? {
            if key == "n" {
                patterns.push(value);
            }
        }
    }
    Some(SearchQuery {
        guid,
        patterns,
        reply,
    })
}

/// Whether any of our `names` matches the query `patterns`; an empty pattern
/// list matches every name.
pub(crate) fn matches(names: &[String], patterns: &[String]) -> bool {
    if patterns.is_empty() {
        return !names.is_empty();
    }
    names
        .iter()
        .any(|name| patterns.iter().any(|pattern| wildcard_match(name, pattern)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_guid() -> &'static str {
        "19034eef876746e29eaa3353b9910ffc"
    }

    fn sample_names() -> Vec<String> {
        vec![
            "org.alljoyn.About.sl.yP3El7d6Y.x1".to_owned(),
            "org.example.Service".to_owned(),
        ]
    }

    fn remote() -> SocketAddr {
        SocketAddr::from(([192, 168, 137, 102], MULTICAST_PORT))
    }

    #[test]
    fn round_trips_an_advertisement() {
        let message = advertisement(
            sample_guid(),
            9955,
            Ipv4Addr::new(192, 168, 137, 102),
            &sample_names(),
            ADVERTISEMENT_TTL,
            7,
        )
        .expect("the advertisement encodes");
        let bytes = message.to_vec().expect("the advertisement serializes");
        let decoded = Message::from_vec(&bytes).expect("the advertisement decodes");
        let announcement = parse_response(&decoded, remote(), "otherguid0000000000000000000000")
            .expect("a well-formed advertisement");
        assert_eq!(announcement.guid, sample_guid());
        assert_eq!(
            announcement.address,
            SocketAddr::from(([192, 168, 137, 102], 9955))
        );
        assert_eq!(announcement.names, sample_names());
        assert!(!announcement.withdraw);
    }

    #[test]
    fn ignores_our_own_advertisement() {
        let message = advertisement(
            sample_guid(),
            9955,
            Ipv4Addr::new(192, 168, 137, 102),
            &sample_names(),
            ADVERTISEMENT_TTL,
            7,
        )
        .expect("the advertisement encodes");
        let bytes = message.to_vec().expect("the advertisement serializes");
        let decoded = Message::from_vec(&bytes).expect("the advertisement decodes");
        assert!(parse_response(&decoded, remote(), sample_guid()).is_none());
    }

    #[test]
    fn decodes_a_withdrawal() {
        let message = advertisement(
            sample_guid(),
            9955,
            Ipv4Addr::new(192, 168, 137, 102),
            &sample_names(),
            0,
            7,
        )
        .expect("the advertisement encodes");
        let bytes = message.to_vec().expect("the advertisement serializes");
        let decoded = Message::from_vec(&bytes).expect("the advertisement decodes");
        let announcement = parse_response(&decoded, remote(), "otherguid0000000000000000000000")
            .expect("a well-formed withdrawal");
        assert!(announcement.withdraw);
        assert_eq!(announcement.names, sample_names());
    }

    #[test]
    fn round_trips_a_search() {
        let message = search(
            sample_guid(),
            &["org.example*".to_owned()],
            11,
            Some((Ipv4Addr::new(192, 168, 137, 5), 5353)),
        )
        .expect("the search encodes");
        let bytes = message.to_vec().expect("the search serializes");
        let decoded = Message::from_vec(&bytes).expect("the search decodes");
        let query =
            parse_query(&decoded, "otherguid0000000000000000000000").expect("a well-formed search");
        assert_eq!(query.guid, sample_guid());
        assert_eq!(query.patterns, vec!["org.example*".to_owned()]);
        assert_eq!(
            query.reply,
            Some(SocketAddr::from(([192, 168, 137, 5], 5353)))
        );
    }

    #[test]
    fn ignores_a_search_without_the_alljoyn_question() {
        let mut message =
            search(sample_guid(), &["*".to_owned()], 11, None).expect("the search encodes");
        message.queries.clear();
        let bytes = message.to_vec().expect("the search serializes");
        let decoded = Message::from_vec(&bytes).expect("the search decodes");
        assert!(parse_query(&decoded, "otherguid0000000000000000000000").is_none());
    }

    #[test]
    fn matches_criteria_with_wildcards() {
        let names = vec!["org.alljoyn.About.sl.yP3El7d6Y.x1".to_owned()];
        assert!(matches(&names, &[]));
        assert!(matches(&names, &["org.alljoyn*".to_owned()]));
        assert!(matches(
            &names,
            &["org.example*".to_owned(), "*".to_owned()]
        ));
        assert!(!matches(&names, &["com.acme*".to_owned()]));
    }
}
