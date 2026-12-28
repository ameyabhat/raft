use super::*;

#[test]
fn stale_append_entries_is_rejected_with_current_term() {
    for state in [ReplicaState::follower(10), ReplicaState::candidate(10)] {
        let mut n = node(1, &[1, 2, 3], &[10, 9], 2);
        n.state = state;
        n.core.current_term = 3;

        let out = n.next(from(2, heartbeat(2, 2)));

        assert_eq!(
            out,
            vec![send(
                ServerMessage::AppendEntriesReply {
                    term: 3,
                    success: false,
                    match_index: None,
                },
                Destination::To(2)
            )]
        );
        assert_eq!(n.core.current_term, 3);
    }
}

#[test]
fn candidate_steps_down_on_same_term_append_entries() {
    let mut n = node(1, &[1, 2, 3], &[10, 9], 2);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 2;

    let out = n.next(from(2, heartbeat(2, 2)));

    assert_eq!(follower_leader(&n), Some(2));
    assert_eq!(follower_timer(&n), 9);
    dbg!(&out);
    assert!(matches!(
        out.as_slice(),
        [EventOut::SendServerMessage(
            ServerMessage::AppendEntriesReply {
                term: 2,
                success: true,
                ..
            },
            Destination::To(2)
        )]
    ));
}

#[test]
fn follower_adopts_leader_and_resets_timer_on_append_entries() {
    let mut n = node(1, &[1, 2, 3], &[3, 9], 2);
    n.core.current_term = 2;

    let out = n.next(from(2, heartbeat(2, 2)));

    assert_eq!(follower_leader(&n), Some(2));
    assert_eq!(follower_timer(&n), 9);
    dbg!(&out);
    assert!(matches!(
        out.as_slice(),
        [EventOut::SendServerMessage(
            ServerMessage::AppendEntriesReply {
                term: 2,
                success: true,
                ..
            },
            Destination::To(2)
        )]
    ));
}
