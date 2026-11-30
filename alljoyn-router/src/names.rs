//! Well-known name table: ownership, request queues, advertisements and
//! discovery subscriptions.

use std::collections::{HashMap, HashSet, VecDeque};

pub(crate) const ALLOW_REPLACEMENT: u32 = 0x1;
pub(crate) const REPLACE_EXISTING: u32 = 0x2;
pub(crate) const DO_NOT_QUEUE: u32 = 0x4;

pub(crate) const REQUEST_PRIMARY_OWNER: u32 = 1;
pub(crate) const REQUEST_IN_QUEUE: u32 = 2;
pub(crate) const REQUEST_EXISTS: u32 = 3;
pub(crate) const REQUEST_ALREADY_OWNER: u32 = 4;

pub(crate) const RELEASE_RELEASED: u32 = 1;
pub(crate) const RELEASE_NON_EXISTENT: u32 = 2;
pub(crate) const RELEASE_NOT_OWNER: u32 = 3;

pub(crate) const FIND_SUCCESS: u32 = 1;
pub(crate) const FIND_ALREADY_DISCOVERING: u32 = 2;
pub(crate) const CANCEL_FIND_FAILED: u32 = 2;

#[derive(Debug)]
struct NameEntry {
    owner: String,
    flags: u32,
    advertised_transport: Option<u16>,
}

#[derive(Debug)]
struct QueuedRequest {
    client: String,
    flags: u32,
}

#[derive(Debug, Default)]
pub(crate) struct NameTable {
    names: HashMap<String, NameEntry>,
    queues: HashMap<String, VecDeque<QueuedRequest>>,
    finders: HashMap<String, HashSet<String>>,
}

impl NameTable {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn request(&mut self, name: &str, flags: u32, client: &str) -> (u32, Option<u16>) {
        if let Some(entry) = self.names.get_mut(name) {
            if entry.owner == client {
                entry.flags = flags;
                return (REQUEST_ALREADY_OWNER, None);
            }
        }
        match self.names.get(name) {
            Some(entry) => {
                if flags & REPLACE_EXISTING != 0 && entry.flags & ALLOW_REPLACEMENT != 0 {
                    let lost = entry.advertised_transport;
                    self.names.insert(
                        name.to_owned(),
                        NameEntry {
                            owner: client.to_owned(),
                            flags,
                            advertised_transport: None,
                        },
                    );
                    self.queues.remove(name);
                    (REQUEST_PRIMARY_OWNER, lost)
                } else if flags & DO_NOT_QUEUE != 0 {
                    (REQUEST_EXISTS, None)
                } else {
                    let queue = self.queues.entry(name.to_owned()).or_default();
                    if !queue
                        .iter()
                        .any(|request| request.client.as_str() == client)
                    {
                        queue.push_back(QueuedRequest {
                            client: client.to_owned(),
                            flags,
                        });
                    }
                    (REQUEST_IN_QUEUE, None)
                }
            }
            None => {
                self.names.insert(
                    name.to_owned(),
                    NameEntry {
                        owner: client.to_owned(),
                        flags,
                        advertised_transport: None,
                    },
                );
                (REQUEST_PRIMARY_OWNER, None)
            }
        }
    }

    pub(crate) fn release(&mut self, name: &str, client: &str) -> (u32, Option<u16>) {
        match self.names.get(name) {
            Some(entry) if entry.owner == client => {
                let lost = entry.advertised_transport;
                self.names.remove(name);
                self.promote_waiter(name);
                (RELEASE_RELEASED, lost)
            }
            Some(_) => (RELEASE_NOT_OWNER, None),
            None => (RELEASE_NON_EXISTENT, None),
        }
    }

    fn promote_waiter(&mut self, name: &str) {
        let request = self
            .queues
            .get_mut(name)
            .and_then(|queue| queue.pop_front());
        if let Some(request) = request {
            self.names.insert(
                name.to_owned(),
                NameEntry {
                    owner: request.client,
                    flags: request.flags & !REPLACE_EXISTING,
                    advertised_transport: None,
                },
            );
        }
        if self.queues.get(name).is_some_and(VecDeque::is_empty) {
            self.queues.remove(name);
        }
    }

    pub(crate) fn owner(&self, name: &str) -> Option<&str> {
        self.names.get(name).map(|entry| entry.owner.as_str())
    }

    pub(crate) fn has_owner(&self, name: &str) -> bool {
        self.names.contains_key(name)
    }

    pub(crate) fn list(&self, unique_names: impl Iterator<Item = String>) -> Vec<String> {
        let mut names: Vec<String> = self.names.keys().cloned().collect();
        names.extend(unique_names);
        names.push(crate::DBUS_SERVICE.to_owned());
        names.push(crate::ALLJOYN_BUS_SERVICE.to_owned());
        names.sort();
        names.dedup();
        names
    }

    pub(crate) fn advertise(
        &mut self,
        name: &str,
        transport: u16,
        client: &str,
    ) -> AdvertiseOutcome {
        match self.names.get_mut(name) {
            Some(entry) if entry.owner == client => {
                entry.advertised_transport = Some(transport);
                AdvertiseOutcome::Success
            }
            Some(_) => AdvertiseOutcome::NotOwner,
            None => AdvertiseOutcome::Unknown,
        }
    }

    pub(crate) fn cancel_advertise(&mut self, name: &str, client: &str) -> Option<u16> {
        self.names
            .get_mut(name)
            .filter(|entry| entry.owner == client)
            .and_then(|entry| entry.advertised_transport.take())
    }

    pub(crate) fn find(&mut self, prefix: &str, client: &str) -> bool {
        !self
            .finders
            .entry(client.to_owned())
            .or_default()
            .insert(prefix.to_owned())
    }

    pub(crate) fn cancel_find(&mut self, prefix: &str, client: &str) -> bool {
        self.finders
            .get_mut(client)
            .is_some_and(|prefixes| prefixes.remove(prefix))
    }

    pub(crate) fn advertised_matching_prefix(&self, prefix: &str) -> Vec<(String, u16)> {
        let mut matches: Vec<_> = self
            .names
            .iter()
            .filter_map(|(name, entry)| {
                entry
                    .advertised_transport
                    .filter(|_| name.starts_with(prefix))
                    .map(|transport| (name.clone(), transport))
            })
            .collect();
        matches.sort();
        matches
    }

    pub(crate) fn matching_finders(&self, name: &str) -> Vec<(String, String)> {
        let mut finders: Vec<(String, String)> = self
            .finders
            .iter()
            .flat_map(|(client, prefixes)| {
                prefixes
                    .iter()
                    .filter(|prefix| name.starts_with(prefix.as_str()))
                    .map(|prefix| (client.clone(), prefix.clone()))
            })
            .collect();
        finders.sort();
        finders
    }

    pub(crate) fn remove_client(&mut self, client: &str) -> Vec<(String, u16)> {
        let mut lost: Vec<(String, u16)> = Vec::new();
        self.names.retain(|name, entry| {
            if entry.owner == client {
                if let Some(transport) = entry.advertised_transport.take() {
                    lost.push((name.clone(), transport));
                }
                false
            } else {
                true
            }
        });
        self.queues.retain(|_, queue| {
            queue.retain(|request| request.client != client);
            !queue.is_empty()
        });
        self.finders.remove(client);
        lost.sort();
        lost
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdvertiseOutcome {
    Success,
    NotOwner,
    Unknown,
}

pub(crate) fn is_valid_well_known_name(name: &str) -> bool {
    if name.is_empty() || name.starts_with(':') {
        return false;
    }
    let segments: Vec<&str> = name.split('.').collect();
    segments.len() >= 2
        && segments.iter().all(|segment| {
            !segment.is_empty()
                && !segment.starts_with(|character: char| character.is_ascii_digit())
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_release_and_queue_names() {
        let mut table = NameTable::new();

        assert_eq!(
            table.request("org.example.Test", 0, ":a.1"),
            (REQUEST_PRIMARY_OWNER, None)
        );
        assert_eq!(
            table.request("org.example.Test", 0, ":a.1"),
            (REQUEST_ALREADY_OWNER, None)
        );
        assert_eq!(
            table.request("org.example.Test", DO_NOT_QUEUE, ":b.1"),
            (REQUEST_EXISTS, None)
        );
        assert_eq!(
            table.request("org.example.Test", 0, ":b.1"),
            (REQUEST_IN_QUEUE, None)
        );
        assert_eq!(table.owner("org.example.Test"), Some(":a.1"));

        assert_eq!(
            table.release("org.example.Test", ":b.1"),
            (RELEASE_NOT_OWNER, None)
        );
        assert_eq!(
            table.release("org.example.Test", ":a.1"),
            (RELEASE_RELEASED, None)
        );
        assert_eq!(table.owner("org.example.Test"), Some(":b.1"));
        assert_eq!(
            table.release("org.example.Test", ":b.1"),
            (RELEASE_RELEASED, None)
        );
        assert_eq!(
            table.release("org.example.Test", ":b.1"),
            (RELEASE_NON_EXISTENT, None)
        );
    }

    #[test]
    fn replace_existing_steals_only_when_allowed() {
        let mut table = NameTable::new();
        table.request("org.example.Test", 0, ":a.1");
        assert_eq!(
            table.request("org.example.Test", REPLACE_EXISTING | DO_NOT_QUEUE, ":b.1"),
            (REQUEST_EXISTS, None)
        );

        table.request("org.example.Test", ALLOW_REPLACEMENT, ":a.1");
        assert_eq!(
            table.request("org.example.Test", REPLACE_EXISTING, ":b.1"),
            (REQUEST_PRIMARY_OWNER, None)
        );
        assert_eq!(table.owner("org.example.Test"), Some(":b.1"));
    }

    #[test]
    fn advertisements_follow_ownership_changes() {
        let mut table = NameTable::new();
        table.request("org.example.Service", ALLOW_REPLACEMENT, ":a.1");
        assert_eq!(
            table.advertise("org.example.Service", 0x0100, ":a.1"),
            AdvertiseOutcome::Success
        );
        assert_eq!(
            table.advertise("org.example.Other", 0x0100, ":a.1"),
            AdvertiseOutcome::Unknown
        );
        assert_eq!(
            table.advertise("org.example.Service", 0x0100, ":b.1"),
            AdvertiseOutcome::NotOwner
        );

        table.find("org.example", ":b.1");
        assert_eq!(
            table.advertised_matching_prefix("org.example"),
            vec![("org.example.Service".to_owned(), 0x0100)]
        );
        assert_eq!(
            table.matching_finders("org.example.Service"),
            vec![(":b.1".to_owned(), "org.example".to_owned())]
        );

        assert_eq!(
            table.request("org.example.Service", REPLACE_EXISTING, ":b.1"),
            (REQUEST_PRIMARY_OWNER, Some(0x0100))
        );
        assert!(table.advertised_matching_prefix("org.example").is_empty());

        assert_eq!(table.cancel_advertise("org.example.Service", ":b.1"), None);
    }

    #[test]
    fn remove_client_drops_its_names_and_registrations() {
        let mut table = NameTable::new();
        table.request("org.example.Service", 0, ":a.1");
        table.advertise("org.example.Service", 0x0004, ":a.1");
        table.request("org.example.Other", 0, ":b.1");
        table.find("org.example", ":a.1");

        let lost = table.remove_client(":a.1");
        assert_eq!(lost, vec![("org.example.Service".to_owned(), 0x0004)]);
        assert_eq!(table.owner("org.example.Service"), None);
        assert_eq!(table.owner("org.example.Other"), Some(":b.1"));
        assert!(table.matching_finders("org.example.Other").is_empty());
    }

    #[test]
    fn validates_well_known_names() {
        assert!(is_valid_well_known_name("org.example.Service"));
        assert!(is_valid_well_known_name("org.example"));
        assert!(!is_valid_well_known_name("org"));
        assert!(!is_valid_well_known_name("org."));
        assert!(!is_valid_well_known_name(".org"));
        assert!(!is_valid_well_known_name("org..example"));
        assert!(!is_valid_well_known_name("org.2example"));
        assert!(!is_valid_well_known_name("org.ex-ample"));
        assert!(!is_valid_well_known_name(":1.42"));
        assert!(!is_valid_well_known_name(""));
    }
}
