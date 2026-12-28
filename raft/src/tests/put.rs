//! Client puts, table-driven. Each `Case` is one row: the node's state before
//! the put, and what it should emit (and optionally its state) after.
//!
//! Node under test is always id 1. The put is always `put(PUT_ID, "k", 42)`.
//! Start a row from `BASE` and override only what the case is about:
//!
//!     Case {
//!         name: "lagging peer gets the missing entries",
//!         log: &[1, 1, 1, 1],
//!         next_index: &[(3, 3)],
//!         expect: Expect::Sends(&[
//!             Sent { to: 2, prev: (4, 1), resend: &[] },
//!             Sent { to: 3, prev: (2, 1), resend: &[1, 1] },
//!         ]),
//!         ..BASE
//!     },

use super::*;

const PUT_ID: u128 = 7;

#[derive(Clone, Copy, Debug)]
enum Role {
    Leader,
    /// Follower that believes `Some(leader)`, or knows no leader.
    Follower(Option<u32>),
    Candidate,
}

/// One AppendEntries the leader is expected to send.
#[derive(Clone, Copy, Debug)]
struct Sent {
    to: u32,
    /// (prev_log_index, prev_log_term)
    prev: (u32, u32),
    /// Terms of existing log entries sent ahead of the new put, in order. The
    /// new put entry is always appended to this automatically.
    resend: &'static [u32],
}

#[derive(Clone, Copy, Debug)]
enum Expect {
    /// Exactly these AppendEntries, in this order, and nothing else.
    Sends(&'static [Sent]),
    /// Exactly one Redirect reply to the client, and nothing else.
    Redirect(Option<u32>),
}

#[derive(Clone, Copy, Debug)]
struct Case {
    name: &'static str,

    // ----- setup -----
    role: Role,
    /// All node ids in the cluster, including 1.
    cluster: &'static [u32],
    term: u32,
    /// Term of each entry already in the log (entries are no-ops).
    log: &'static [u32],
    commit: u32,
    /// Leader only: per-peer overrides. Peers not listed keep what winning an
    /// election gives them (next = last log index + 1, match = 0).
    next_index: &'static [(u32, u32)],
    match_index: &'static [(u32, u32)],

    // ----- expected -----
    expect: Expect,
    /// Leader only: if set, the full next_index map after the put.
    next_index_after: Option<&'static [(u32, u32)]>,
    /// Leader only: if set, the full pending_puts map (log index -> request
    /// id) after the put.
    pending_after: Option<&'static [(u32, u128)]>,
}

const BASE: Case = Case {
    name: "",
    role: Role::Leader,
    cluster: &[1, 2, 3],
    term: 1,
    log: &[],
    commit: 0,
    next_index: &[],
    match_index: &[],
    expect: Expect::Sends(&[]),
    next_index_after: None,
    pending_after: None,
};

const CASES: &[Case] = &[Case {
    name: "caught-up peers get just the new entry",
    log: &[1, 1, 1, 1],
    expect: Expect::Sends(&[
        Sent {
            to: 2,
            prev: (4, 1),
            resend: &[],
        },
        Sent {
            to: 3,
            prev: (4, 1),
            resend: &[],
        },
    ]),
    next_index_after: Some(&[(2, 6), (3, 6)]),
    ..BASE
}];

#[test]
fn put_cases() {
    for c in CASES {
        run(c);
    }
}

fn run(c: &Case) {
    let name = c.name;
    let mut n = node(1, c.cluster, &[10], 2);
    n.core.current_term = c.term;
    set_log(&mut n, c.log);
    n.core.log.commit_index = c.commit;

    match c.role {
        Role::Leader => {
            make_leader(&mut n, 2);
            let l = leader_mut(&mut n);
            for &(p, i) in c.next_index {
                l.next_index.insert(p, i);
            }
            for &(p, i) in c.match_index {
                l.match_index.insert(p, i);
            }
        }
        Role::Follower(leader) => n.state = ReplicaState::follower_with_leader(10, leader),
        Role::Candidate => n.state = ReplicaState::candidate(10),
    }

    let out = n.next(put(PUT_ID, "k", 42));

    let expected: Vec<EventOut<String, u32>> = match c.expect {
        Expect::Sends(sends) => sends.iter().map(|s| expected_send(c, s)).collect(),
        Expect::Redirect(leader) => vec![EventOut::ClientOut(
            PUT_ID,
            crate::messages::ClientOut::Redirect(leader),
        )],
    };
    assert_eq!(out, expected, "[{name}] output");

    if let Some(want) = c.next_index_after {
        let got: Vec<(u32, u32)> = leader_mut(&mut n)
            .next_index
            .iter()
            .map(|(&p, &i)| (p, i))
            .collect();
        assert_eq!(got, want, "[{name}] next_index after");
    }
    if let Some(want) = c.pending_after {
        let got: Vec<(u32, u128)> = leader_mut(&mut n)
            .pending_puts
            .iter()
            .map(|(&i, &id)| (i, id))
            .collect();
        assert_eq!(got, want, "[{name}] pending_puts after");
    }
}

fn expected_send(c: &Case, s: &Sent) -> EventOut<String, u32> {
    let mut entries: Vec<(u32, LogEntry<String, u32>)> =
        s.resend.iter().map(|&t| (t, LogEntry::NoOp)).collect();
    entries.push((c.term, LogEntry::Put(PUT_ID, ("k".to_string(), 42))));
    send(
        ServerMessage::AppendEntries {
            term: c.term,
            leader_id: 1,
            prev_log_index: s.prev.0,
            prev_log_term: s.prev.1,
            entries,
            leader_commit: c.commit,
        },
        Destination::To(s.to),
    )
}

fn leader_mut(n: &mut N) -> &mut crate::state::Leader {
    match &mut n.state {
        ReplicaState::Leader(l) => l,
        other => panic!("expected leader, got {other:?}"),
    }
}
