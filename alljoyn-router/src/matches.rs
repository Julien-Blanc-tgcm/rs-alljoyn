//! D-Bus/AllJoyn match rules: parsing and signal matching.

use alljoyn_wire::{HeaderField, Message, MessageType};

/// A parsed match rule, keeping only the keys the router evaluates.
///
/// Unknown keys (for example `arg0='...'`) are accepted and ignored; malformed
/// `key='value'` pairs reject the whole rule.
#[derive(Debug, Clone, Default)]
pub(crate) struct MatchRule {
    /// The rule as written by the client, used when synchronizing rules to
    /// other routing nodes over a relay link.
    raw: String,
    kind: Option<String>,
    interface: Option<String>,
    member: Option<String>,
    sender: Option<String>,
    path: Option<String>,
    sessionless: Option<bool>,
}

impl PartialEq for MatchRule {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.interface == other.interface
            && self.member == other.member
            && self.sender == other.sender
            && self.path == other.path
            && self.sessionless == other.sessionless
    }
}

impl Eq for MatchRule {}

impl MatchRule {
    /// The rule as written by the client.
    pub(crate) fn raw(&self) -> &str {
        &self.raw
    }

    pub(crate) fn parse(rule: &str) -> Option<Self> {
        let mut parsed = Self {
            raw: rule.to_owned(),
            ..Self::default()
        };
        for pair in rule.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let (key, value) = pair.split_once('=')?;
            let value = value.strip_prefix('\'')?.strip_suffix('\'')?;
            match key.trim() {
                "type" => parsed.kind = Some(value.to_owned()),
                "interface" => parsed.interface = Some(value.to_owned()),
                "member" => parsed.member = Some(value.to_owned()),
                "sender" => parsed.sender = Some(value.to_owned()),
                "path" => parsed.path = Some(value.to_owned()),
                "sessionless" => parsed.sessionless = Some(value == "t"),
                _ => {}
            }
        }
        Some(parsed)
    }

    /// Whether the rule explicitly subscribes to sessionless signals; such
    /// rules trigger a replay of the router sessionless cache.
    pub(crate) fn wants_sessionless(&self) -> bool {
        self.sessionless == Some(true)
    }

    /// Whether the rule selects the given signal. Every key present in the
    /// rule must match; absent keys match anything.
    pub(crate) fn matches_signal(&self, message: &Message, sessionless: bool) -> bool {
        if let Some(kind) = &self.kind {
            if kind != "signal" || message.message_type != MessageType::Signal {
                return false;
            }
        }
        if !self.matches_field(message, 1, &self.path) {
            return false;
        }
        if !self.matches_field(message, 2, &self.interface) {
            return false;
        }
        if !self.matches_field(message, 3, &self.member) {
            return false;
        }
        if !self.matches_field(message, 7, &self.sender) {
            return false;
        }
        self.sessionless.is_none_or(|wanted| wanted == sessionless)
    }

    fn matches_field(&self, message: &Message, code: u8, expected: &Option<String>) -> bool {
        let Some(expected) = expected else {
            return true;
        };
        message.fields.iter().any(|field| match (code, field) {
            (1, HeaderField::Path(value))
            | (2, HeaderField::Interface(value))
            | (3, HeaderField::Member(value))
            | (7, HeaderField::Sender(value)) => value == expected,
            _ => false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signal(interface: &str, member: &str, sender: &str) -> Message {
        Message {
            endian: alljoyn_wire::Endian::Little,
            message_type: MessageType::Signal,
            flags: 0,
            version: 1,
            serial: 1,
            fields: vec![
                HeaderField::Path("/org/example".to_owned()),
                HeaderField::Interface(interface.to_owned()),
                HeaderField::Member(member.to_owned()),
                HeaderField::Sender(sender.to_owned()),
            ],
            body: Vec::new(),
        }
    }

    #[test]
    fn parses_and_matches_rule_keys() {
        let rule = MatchRule::parse(
            "type='signal',path='/org/example',interface='org.example.Events',member='Fired',sessionless='t'",
        )
        .unwrap();
        assert!(rule.wants_sessionless());
        assert!(rule.matches_signal(&signal("org.example.Events", "Fired", ":a.1"), true));
        assert!(!rule.matches_signal(&signal("org.example.Events", "Fired", ":a.1"), false));
        assert!(!rule.matches_signal(&signal("org.example.Other", "Fired", ":a.1"), true));
        assert!(!rule.matches_signal(&signal("org.example.Events", "Other", ":a.1"), true));

        let sender_rule =
            MatchRule::parse("type='signal',interface='org.example.Events',sender=':a.1'").unwrap();
        assert!(sender_rule.matches_signal(&signal("org.example.Events", "Fired", ":a.1"), true));
        assert!(!sender_rule.matches_signal(&signal("org.example.Events", "Fired", ":b.1"), true));
    }

    #[test]
    fn absent_keys_match_anything() {
        let rule = MatchRule::parse("interface='org.example.Events'").unwrap();
        assert!(!rule.wants_sessionless());
        assert!(rule.matches_signal(&signal("org.example.Events", "Fired", ":a.1"), false));
        assert!(rule.matches_signal(&signal("org.example.Events", "Other", ":b.1"), true));
        assert!(!rule.matches_signal(&signal("org.example.Other", "Fired", ":a.1"), false));
    }

    #[test]
    fn rejects_malformed_rules() {
        assert!(MatchRule::parse("interface='org.example").is_none());
        assert!(MatchRule::parse("interface").is_none());
        assert!(MatchRule::parse("type='signal',sessionless='t'").is_some());
    }
}
