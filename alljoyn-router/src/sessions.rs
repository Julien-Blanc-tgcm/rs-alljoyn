//! Session registry: bound session ports, session membership and session ids.
//!
//! The table stores which client bound which session port, with the
//! multipoint option captured at bind time, and the sessions created by
//! accepted joins. Session ids are allocated by the router so they are unique
//! across all clients.

use std::collections::HashMap;

/// Reply disposition for a successful session operation.
pub(crate) const DISPOSITION_OK: u32 = 1;
/// Reply disposition when the target host, port or session does not exist.
pub(crate) const DISPOSITION_NO_SESSION: u32 = 2;
/// The host router could not be reached (`ER_ALLJOYN_JOINSESSION_REPLY_CONNECT_FAILED`).
pub(crate) const DISPOSITION_CONNECT_FAILED: u32 = 4;
/// Reply disposition when the host rejected the join request (or did not
/// answer `AcceptSession` in time).
pub(crate) const DISPOSITION_REJECTED: u32 = 5;
/// Reply disposition for a failed session operation with no more specific
/// code. Matches `ALLJOYN_JOINSESSION_REPLY_FAILED` of the reference daemon.
pub(crate) const DISPOSITION_FAILED: u32 = 10;

/// A created session: its host, the bound port it came from, and its joiners.
#[derive(Debug)]
pub(crate) struct Session {
    host: String,
    port: u16,
    joiners: Vec<String>,
}

#[derive(Debug, Default)]
pub(crate) struct SessionTable {
    ports: HashMap<(String, u16), bool>,
    sessions: HashMap<u32, Session>,
    next_port: u16,
    next_session_id: u32,
}

impl SessionTable {
    pub(crate) fn new() -> Self {
        Self {
            next_port: 1024,
            next_session_id: 1,
            ..Default::default()
        }
    }

    /// Binds a session port for `host`; port 0 allocates a free port.
    /// Returns the bound port, or an error when the requested port is already
    /// bound (by any client).
    pub(crate) fn bind_port(
        &mut self,
        host: &str,
        requested: u16,
        multipoint: bool,
    ) -> Result<u16, ()> {
        if requested != 0 {
            if self.ports.contains_key(&(host.to_owned(), requested)) {
                return Err(());
            }
            self.ports.insert((host.to_owned(), requested), multipoint);
            return Ok(requested);
        }
        loop {
            let candidate = self.next_port;
            self.next_port = self.next_port.wrapping_add(1).max(1024);
            if candidate == 0 || self.ports.contains_key(&(host.to_owned(), candidate)) {
                continue;
            }
            self.ports.insert((host.to_owned(), candidate), multipoint);
            return Ok(candidate);
        }
    }

    /// Unbinds a session port; returns `false` when it was not bound.
    pub(crate) fn unbind_port(&mut self, host: &str, port: u16) -> bool {
        self.ports.remove(&(host.to_owned(), port)).is_some()
    }

    /// Whether a join to `(host, port)` may proceed. Returns the multipoint
    /// flag of the binding, or `None` when the binding does not exist or a
    /// non-multipoint session already occupies the port.
    pub(crate) fn can_join(&self, host: &str, port: u16) -> Option<bool> {
        let multipoint = *self.ports.get(&(host.to_owned(), port))?;
        if !multipoint
            && self
                .sessions
                .values()
                .any(|session| session.host == host && session.port == port)
        {
            return None;
        }
        Some(multipoint)
    }

    /// Creates a session for an accepted join and returns its id.
    pub(crate) fn create_session(&mut self, host: &str, port: u16) -> u32 {
        let id = self.next_session_id;
        self.next_session_id = self.next_session_id.wrapping_add(1).max(1);
        self.sessions.insert(
            id,
            Session {
                host: host.to_owned(),
                port,
                joiners: Vec::new(),
            },
        );
        id
    }

    /// Removes a session unconditionally, for example a relayed session whose
    /// remote side ended. Returns the member unique names, sorted.
    pub(crate) fn destroy(&mut self, session_id: u32) -> Vec<String> {
        let Some(session) = self.sessions.remove(&session_id) else {
            return Vec::new();
        };
        let mut members = vec![session.host];
        members.extend(session.joiners);
        members.sort();
        members.dedup();
        members
    }

    /// Removes a session created for a join that was rejected or timed out
    /// before any joiner joined.
    pub(crate) fn abandon(&mut self, session_id: u32) {
        if self
            .sessions
            .get(&session_id)
            .is_some_and(|session| session.joiners.is_empty())
        {
            self.sessions.remove(&session_id);
        }
    }

    /// Adds a joiner to a session; returns `false` when the session does not
    /// exist or the client already joined it.
    pub(crate) fn add_joiner(&mut self, session_id: u32, joiner: &str) -> bool {
        self.sessions.get_mut(&session_id).is_some_and(|session| {
            if session.joiners.iter().any(|joiner_| joiner_ == joiner) {
                return false;
            }
            session.joiners.push(joiner.to_owned());
            true
        })
    }

    /// Unique names of every member of a session (host and joiners), sorted;
    /// empty when the session does not exist.
    pub(crate) fn members(&self, session_id: u32) -> Vec<String> {
        let Some(session) = self.sessions.get(&session_id) else {
            return Vec::new();
        };
        let mut members = vec![session.host.clone()];
        members.extend(session.joiners.iter().cloned());
        members.sort();
        members.dedup();
        members
    }

    /// The session ids `client` belongs to (host or joiner), sorted.
    pub(crate) fn member_of(&self, client: &str) -> Vec<u32> {
        let mut ids: Vec<u32> = self
            .sessions
            .iter()
            .filter(|(_, session)| {
                session.host == client || session.joiners.iter().any(|j| j == client)
            })
            .map(|(id, _)| *id)
            .collect();
        ids.sort();
        ids
    }

    /// Applies a `LeaveSession` from `client`. Returns the (recipient,
    /// session id) pairs that must receive a `SessionLost` signal when the
    /// session was destroyed — empty when the session continues — or `None`
    /// when `client` is not a member of the session.
    pub(crate) fn leave(&mut self, session_id: u32, client: &str) -> Option<Vec<(String, u32)>> {
        if !self.sessions.contains_key(&session_id) {
            return None;
        }
        let is_host = self
            .sessions
            .get(&session_id)
            .is_some_and(|session| session.host == client);
        if is_host {
            let members = self.members(session_id);
            self.sessions.remove(&session_id);
            return Some(
                members
                    .into_iter()
                    .map(|member| (member, session_id))
                    .collect(),
            );
        }
        let is_member = self
            .sessions
            .get(&session_id)
            .is_some_and(|session| session.joiners.iter().any(|joiner| joiner == client));
        if !is_member {
            return None;
        }
        let position = self
            .sessions
            .get(&session_id)
            .and_then(|session| session.joiners.iter().position(|joiner| joiner == client));
        let session = self.sessions.get_mut(&session_id)?;
        let joiners = &mut session.joiners;
        joiners.remove(position?);
        if joiners.is_empty() {
            let host = session.host.clone();
            self.sessions.remove(&session_id);
            return Some(vec![(host, session_id)]);
        }
        Some(Vec::new())
    }

    /// Cleans up every port binding and session membership of a disconnecting
    /// client. Returns (recipient, session id) pairs for `SessionLost`
    /// signals, sorted and without duplicates per member.
    pub(crate) fn remove_client(&mut self, client: &str) -> Vec<(String, u32)> {
        self.ports.retain(|(host, _), _| host != client);
        let hosted: Vec<u32> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.host == client)
            .map(|(id, _)| *id)
            .collect();
        let mut lost: Vec<(String, u32)> = Vec::new();
        for id in hosted {
            if let Some(session) = self.sessions.remove(&id) {
                lost.extend(session.joiners.into_iter().map(|joiner| (joiner, id)));
            }
        }
        let mut joined: Vec<u32> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.joiners.iter().any(|joiner| joiner == client))
            .map(|(id, _)| *id)
            .collect();
        joined.sort();
        for id in joined {
            let destroyed = {
                let Some(session) = self.sessions.get_mut(&id) else {
                    continue;
                };
                session.joiners.retain(|joiner| joiner != client);
                if session.joiners.is_empty() {
                    Some(session.host.clone())
                } else {
                    None
                }
            };
            if let Some(host) = destroyed {
                self.sessions.remove(&id);
                lost.push((host, id));
            }
        }
        lost.sort();
        lost
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binds_ports_and_reports_conflicts() {
        let mut table = SessionTable::new();
        assert_eq!(table.bind_port(":a.1", 42, false), Ok(42));
        assert_eq!(table.bind_port(":a.1", 42, false), Err(()));
        assert_eq!(
            table.bind_port(":b.1", 42, false),
            Ok(42),
            "session ports are scoped per host"
        );
        assert_eq!(table.can_join(":a.1", 42), Some(false));
        assert_eq!(table.can_join(":a.1", 43), None);

        let allocated = table.bind_port(":c.1", 0, false).unwrap();
        assert_ne!(allocated, 0);
        assert_eq!(table.can_join(":c.1", allocated), Some(false));

        assert!(table.unbind_port(":a.1", 42));
        assert!(!table.unbind_port(":a.1", 42));
        assert_eq!(table.bind_port(":d.1", 42, false), Ok(42));
    }

    #[test]
    fn joins_leave_and_destroy_sessions() {
        let mut table = SessionTable::new();
        table.bind_port(":host.1", 42, false).unwrap();
        assert_eq!(table.can_join(":host.1", 42), Some(false));

        let id = table.create_session(":host.1", 42);
        assert!(table.add_joiner(id, ":joiner.1"));
        assert!(!table.add_joiner(id, ":joiner.1"));
        assert_eq!(
            table.members(id),
            vec![":host.1".to_owned(), ":joiner.1".to_owned()]
        );

        assert_eq!(table.leave(0, ":host.1"), None);
        assert_eq!(
            table.leave(id, ":unknown.1"),
            None,
            "non-member leave is rejected"
        );

        let lost = table.leave(id, ":joiner.1").unwrap();
        assert_eq!(lost, vec![(":host.1".to_owned(), id)]);
        assert_eq!(table.members(id), Vec::<String>::new());
        assert_eq!(table.can_join(":host.1", 42), Some(false));
    }

    #[test]
    fn non_multipoint_ports_admit_a_single_join() {
        let mut table = SessionTable::new();
        table.bind_port(":host.1", 42, false).unwrap();
        let id = table.create_session(":host.1", 42);
        table.add_joiner(id, ":joiner.1");
        assert_eq!(table.can_join(":host.1", 42), None);

        let mut multipoint = SessionTable::new();
        multipoint.bind_port(":host.1", 42, true).unwrap();
        let first = multipoint.create_session(":host.1", 42);
        multipoint.add_joiner(first, ":joiner.1");
        assert_eq!(multipoint.can_join(":host.1", 42), Some(true));
    }

    #[test]
    fn remove_client_destroys_hosted_sessions_and_leaves_joined_ones() {
        let mut table = SessionTable::new();
        table.bind_port(":host.1", 42, true).unwrap();
        let hosted = table.create_session(":host.1", 42);
        table.add_joiner(hosted, ":joiner.1");

        table.bind_port(":joiner.1", 43, false).unwrap();
        let joined = table.create_session(":other.1", 43);
        table.add_joiner(joined, ":joiner.1");

        let lost = table.remove_client(":host.1");
        assert_eq!(lost, vec![(":joiner.1".to_owned(), hosted)]);
        assert_eq!(table.members(hosted), Vec::<String>::new());
        assert_eq!(
            table.members(joined),
            vec![":joiner.1".to_owned(), ":other.1".to_owned()]
        );

        let lost = table.remove_client(":joiner.1");
        assert_eq!(lost, vec![(":other.1".to_owned(), joined)]);
        assert_eq!(table.members(joined), Vec::<String>::new());
    }
}
