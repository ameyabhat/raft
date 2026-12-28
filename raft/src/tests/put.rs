//! Client puts, table-driven.
//!
//! Each `Case` is a complete specification of one scenario: the node's full
//! state before the put, and its full observable result after. There are no
//! defaults and no optional checks. Every field is written out in every row, so
//! a row can be read (and reviewed) without looking anywhere else.
//!
//! The node under test is always id 1. Each row's `put` is the client request
//! the node receives.

use std::collections::BTreeMap;

use super::*;
use crate::messages::ClientOut;

/// A log entry, as written in a table row.
#[derive(Clone, Copy, Debug)]
enum E {
    /// A no-op entry with this term. Setup logs are built from these.
    NoOp(u32),
    /// `Put(term, request_id, key, value)`: a put entry appended in `term`.
    Put(u32, u128, &'static str, u32),
}

/// The node's role before the put, with all of that role's state.
#[derive(Clone, Copy, Debug)]
enum Before {
    Leader {
        /// Every peer, exactly once.
        next_index: &'static [(u32, u32)],
        /// Every peer, exactly once.
        match_index: &'static [(u32, u32)],
    },
    /// Follower that believes `Some(leader)`, or knows no leader.
    Follower {
        leader: Option<u32>,
    },
    Candidate,
}

/// One AppendEntries the leader is expected to send.
#[derive(Clone, Copy, Debug)]
struct Sent {
    to: u32,
    /// (prev_log_index, prev_log_term)
    prev: (u32, u32),
    /// Exactly the entries in the message, in order.
    entries: &'static [E],
    leader_commit: u32,
}

/// The full observable result of the put.
#[derive(Clone, Copy, Debug)]
enum After {
    /// Still leader. `sends` is the complete output, in order.
    Leader {
        sends: &'static [Sent],
        log: &'static [E],
        next_index: &'static [(u32, u32)],
        match_index: &'static [(u32, u32)],
        /// log index -> request id
        pending: &'static [(u32, u128)],
    },
    /// The only output is a Redirect to the client, and the log is unchanged.
    Redirect(Option<u32>),
}

#[derive(Clone, Copy, Debug)]
struct Case {
    name: &'static str,
    /// The client request the node receives: (request_id, key, value).
    put: (u128, &'static str, u32),
    /// All node ids in the cluster, including 1.
    cluster: &'static [u32],
    term: u32,
    log: &'static [E],
    commit: u32,
    before: Before,
    after: After,
}

const CASES: &[Case] = &[
    Case {
        name: "caught-up peers get just the new entry",
        put: (7, "k", 42),
        cluster: &[1, 2, 3],
        term: 1,
        log: &[E::NoOp(1), E::NoOp(1), E::NoOp(1), E::NoOp(1)],
        commit: 0,
        before: Before::Leader {
            next_index: &[(2, 5), (3, 5)],
            match_index: &[(2, 4), (3, 4)],
        },
        after: After::Leader {
            sends: &[
                Sent {
                    to: 2,
                    prev: (4, 1),
                    entries: &[E::Put(1, 7, "k", 42)],
                    leader_commit: 0,
                },
                Sent {
                    to: 3,
                    prev: (4, 1),
                    entries: &[E::Put(1, 7, "k", 42)],
                    leader_commit: 0,
                },
            ],
            log: &[
                E::NoOp(1),
                E::NoOp(1),
                E::NoOp(1),
                E::NoOp(1),
                E::Put(1, 7, "k", 42),
            ],
            next_index: &[(2, 6), (3, 6)],
            match_index: &[(2, 4), (3, 4)],
            pending: &[(5, 7)],
        },
    },
    Case {
        name: "empty log doesn't err",
        put: (7, "k", 42),
        cluster: &[1, 2, 3],
        term: 1,
        log: &[],
        commit: 0,
        before: Before::Leader {
            next_index: &[(2, 1), (3, 1)],
            match_index: &[(2, 0), (3, 0)],
        },
        after: After::Leader {
            sends: &[
                Sent {
                    to: 2,
                    prev: (0, 0),
                    entries: &[E::Put(1, 7, "k", 42)],
                    leader_commit: 0,
                },
                Sent {
                    to: 3,
                    prev: (0, 0),
                    entries: &[E::Put(1, 7, "k", 42)],
                    leader_commit: 0,
                },
            ],
            log: &[E::Put(1, 7, "k", 42)],
            next_index: &[(2, 2), (3, 2)],
            match_index: &[(2, 0), (3, 0)],
            pending: &[(1, 7)],
        },
    },
    Case {
        name: "caught-up peers get just the new entry",
        put: (7, "k", 42),
        cluster: &[1, 2, 3, 4, 5, 6],
        term: 4,
        log: &[
            E::Put(1, 1, "a", 1),
            E::Put(1, 2, "b", 2),
            E::Put(2, 3, "c", 3),
            E::Put(3, 4, "d", 4),
        ],
        commit: 0,
        before: Before::Leader {
            next_index: &[(2, 1), (3, 2), (4, 3), (5, 4), (6, 5)],
            match_index: &[(2, 0), (3, 0), (4, 0), (5, 0), (6, 0)],
        },
        after: After::Leader {
            sends: &[
                Sent {
                    to: 2,
                    prev: (0, 0),
                    entries: &[
                        E::Put(1, 1, "a", 1),
                        E::Put(1, 2, "b", 2),
                        E::Put(2, 3, "c", 3),
                        E::Put(3, 4, "d", 4),
                        E::Put(4, 7, "k", 42),
                    ],
                    leader_commit: 0,
                },
                Sent {
                    to: 3,
                    prev: (1, 1),
                    entries: &[
                        E::Put(1, 2, "b", 2),
                        E::Put(2, 3, "c", 3),
                        E::Put(3, 4, "d", 4),
                        E::Put(4, 7, "k", 42),
                    ],
                    leader_commit: 0,
                },
                Sent {
                    to: 4,
                    prev: (2, 1),
                    entries: &[
                        E::Put(2, 3, "c", 3),
                        E::Put(3, 4, "d", 4),
                        E::Put(4, 7, "k", 42),
                    ],
                    leader_commit: 0,
                },
                Sent {
                    to: 5,
                    prev: (3, 2),
                    entries: &[E::Put(3, 4, "d", 4), E::Put(4, 7, "k", 42)],
                    leader_commit: 0,
                },
                Sent {
                    to: 6,
                    prev: (4, 3),
                    entries: &[E::Put(4, 7, "k", 42)],
                    leader_commit: 0,
                },
            ],
            log: &[
                E::Put(1, 1, "a", 1),
                E::Put(1, 2, "b", 2),
                E::Put(2, 3, "c", 3),
                E::Put(3, 4, "d", 4),
                E::Put(4, 7, "k", 42),
            ],
            next_index: &[(2, 6), (3, 6), (4, 6), (5, 6), (6, 6)],
            match_index: &[(2, 0), (3, 0), (4, 0), (5, 0), (6, 0)],
            pending: &[(5, 7)],
        },
    },
];

#[test]
fn put_cases() {
    for c in CASES {
        run(c);
    }
}

fn run(c: &Case) {
    let name = c.name;

    // ----- setup -----
    let mut n = node(1, c.cluster, &[10], 2);
    n.core.current_term = c.term;
    n.core.log.log = entries(c.log);
    n.core.log.commit_index = c.commit;
    let peers = n.core.peers.clone();
    match c.before {
        Before::Leader {
            next_index,
            match_index,
        } => {
            make_leader(&mut n, 2);
            let l = leader_mut(&mut n);
            l.next_index = per_peer(name, "before.next_index", &peers, next_index);
            l.match_index = per_peer(name, "before.match_index", &peers, match_index);
        }
        Before::Follower { leader } => n.state = ReplicaState::follower_with_leader(10, leader),
        Before::Candidate => n.state = ReplicaState::candidate(10),
    }

    // ----- act -----
    let (put_id, put_key, put_value) = c.put;
    let out = n.next(put(put_id, put_key, put_value));

    // ----- check -----
    match c.after {
        After::Leader {
            sends,
            log,
            next_index,
            match_index,
            pending,
        } => {
            let want: Vec<_> = sends.iter().map(|s| append_entries(c.term, s)).collect();
            assert_eq!(out, want, "[{name}] output");
            assert_eq!(n.core.log.log, entries(log), "[{name}] log");
            let l = leader_mut(&mut n);
            assert_eq!(
                l.next_index,
                per_peer(name, "after.next_index", &peers, next_index),
                "[{name}] next_index"
            );
            assert_eq!(
                l.match_index,
                per_peer(name, "after.match_index", &peers, match_index),
                "[{name}] match_index"
            );
            assert_eq!(
                l.pending_puts,
                pending.iter().copied().collect::<BTreeMap<_, _>>(),
                "[{name}] pending_puts"
            );
        }
        After::Redirect(leader) => {
            let want = vec![EventOut::ClientOut(put_id, ClientOut::Redirect(leader))];
            assert_eq!(out, want, "[{name}] output");
            assert_eq!(n.core.log.log, entries(c.log), "[{name}] log unchanged");
        }
    }
}

fn entries(es: &[E]) -> Vec<(u32, LogEntry<String, u32>)> {
    es.iter()
        .map(|e| match *e {
            E::NoOp(t) => (t, LogEntry::NoOp),
            E::Put(t, id, k, v) => (t, LogEntry::Put(id, (k.to_string(), v))),
        })
        .collect()
}

fn append_entries(term: u32, s: &Sent) -> EventOut<String, u32> {
    send(
        ServerMessage::AppendEntries {
            term,
            leader_id: 1,
            prev_log_index: s.prev.0,
            prev_log_term: s.prev.1,
            entries: entries(s.entries),
            leader_commit: s.leader_commit,
        },
        Destination::To(s.to),
    )
}

/// Builds a per-peer map, panicking unless `rows` lists every peer exactly once.
fn per_peer(name: &str, field: &str, peers: &[u32], rows: &[(u32, u32)]) -> BTreeMap<u32, u32> {
    let map: BTreeMap<u32, u32> = rows.iter().copied().collect();
    let mut want = peers.to_vec();
    want.sort();
    assert!(
        rows.len() == peers.len() && map.keys().copied().eq(want),
        "[{name}] {field} must list every peer exactly once, got {rows:?}"
    );
    map
}
