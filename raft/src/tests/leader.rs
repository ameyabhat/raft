use super::*;

#[test]
fn leader_sends_heartbeat_when_timer_expires() {
    let mut n = node(1, &[1, 2, 3], &[10], 2);
    make_leader(&mut n, 2);
    n.core.current_term = 1;

    let first = n.next(EventIn::Tick);
    assert!(first.is_empty());
    assert_eq!(leader_timer(&n), 1);

    let second = n.next(EventIn::Tick);
    // Empty log, so each peer gets an empty AppendEntries with prev (0, 0).
    assert_eq!(
        second,
        vec![
            send(heartbeat(1, 1), Destination::To(2)),
            send(heartbeat(1, 1), Destination::To(3)),
        ]
    );
    assert_eq!(leader_timer(&n), 2, "timer resets after sending");
}

#[test]
fn leader_rejects_request_vote_at_equal_or_lower_term() {
    for term in [1, 2] {
        let mut n = node(1, &[1, 2, 3], &[10], 2);
        make_leader(&mut n, 2);
        n.core.current_term = 2;

        let out = n.next(from(3, request_vote(term, 3, 0, 0)));

        assert_eq!(out, vec![send(vote_reply(2, false), Destination::To(3))]);
        assert!(matches!(n.state, ReplicaState::Leader(_)));
    }
}

#[test]
fn leader_steps_down_on_higher_term_request_vote() {
    let mut n = node(1, &[1, 2, 3], &[10, 9, 4], 2);
    make_leader(&mut n, 2);
    n.core.current_term = 2;

    n.next(from(3, request_vote(3, 3, 0, 0)));

    assert_eq!(n.core.current_term, 3);
    assert_eq!(follower_leader(&n), None);
}

#[test]
fn leader_steps_down_on_higher_term_append_entries() {
    let mut n = node(1, &[1, 2, 3], &[10, 9, 4], 2);
    make_leader(&mut n, 2);
    n.core.current_term = 2;

    n.next(from(3, heartbeat(3, 3)));

    assert_eq!(n.core.current_term, 3);
    assert_eq!(follower_leader(&n), Some(3));
}
