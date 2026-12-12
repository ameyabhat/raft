use super::*;

#[test]
fn candidate_timeout_restarts_election() {
    let mut n = node(1, &[1, 2, 3], &[10, 6], 1);
    n.state = ReplicaState::candidate(1);
    n.core.current_term = 1;

    let out = n.next(EventIn::Tick);

    assert_eq!(n.core.current_term, 2);
    assert_eq!(candidate_timer(&n), 6);
    assert_eq!(n.core.voted_for(2), Some(1));
    assert_eq!(
        n.core.votes_from_history[&2].len(),
        1,
        "fresh ballot box with only the self-vote"
    );
    assert_eq!(out, vec![send(request_vote(2, 1, 0, 0), Destination::All)]);
}

#[test]
fn candidate_rejects_same_term_request_vote() {
    let mut n = node(1, &[1, 2, 3], &[10], 1);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 2;
    n.core.vote_for(2, 1);

    let out = n.next(from(3, request_vote(2, 3, 0, 0)));

    assert_eq!(out, vec![send(vote_reply(2, false), Destination::To(3))]);
    assert!(matches!(n.state, ReplicaState::Candidate(_)));
}

#[test]
fn candidate_steps_down_and_votes_on_higher_term_request_vote() {
    let mut n = node(1, &[1, 2, 3], &[10, 9, 4], 1);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 2;
    n.core.vote_for(2, 1);

    let out = n.next(from(3, request_vote(3, 3, 0, 0)));

    assert_eq!(n.core.current_term, 3);
    assert!(matches!(n.state, ReplicaState::Follower(_)));
    assert_eq!(n.core.voted_for(3), Some(3));
    assert_eq!(out, vec![send(vote_reply(3, true), Destination::To(3))]);
}

#[test]
fn candidate_wins_with_majority_and_sends_heartbeat() {
    let mut n = node(1, &[1, 2, 3], &[10], 2);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 1;
    n.core.vote_for(1, 1);
    n.core.vote_from(1, 1);

    let out = n.next(from(2, vote_reply(1, true)));

    assert_eq!(leader_timer(&n), 2);
    assert_eq!(out, vec![send(heartbeat(1, 1), Destination::All)]);
}

#[test]
fn candidate_ignores_denied_vote() {
    let mut n = node(1, &[1, 2, 3], &[10], 2);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 1;
    n.core.vote_from(1, 1);

    let out = n.next(from(2, vote_reply(1, false)));

    assert!(out.is_empty());
    assert!(matches!(n.state, ReplicaState::Candidate(_)));
}

#[test]
fn candidate_ignores_stale_grant_from_earlier_term() {
    // The self-vote from the term-1 election is still in the term-1 box, so a
    // late term-1 grant would complete a term-1 majority. It must not elect
    // the node in term 2.
    let mut n = node(1, &[1, 2, 3], &[10], 2);
    n.state = ReplicaState::candidate(5);
    n.core.current_term = 2;
    n.core.vote_from(1, 1);
    n.core.vote_from(2, 1);

    let out = n.next(from(2, vote_reply(1, true)));

    assert!(out.is_empty());
    assert!(matches!(n.state, ReplicaState::Candidate(_)));
}

#[test]
fn quorum_is_a_majority_of_the_full_cluster() {
    // (cluster size, votes, expected)
    let cases = [
        (3, 1, false),
        (3, 2, true),
        (4, 2, false),
        (4, 3, true),
        (5, 2, false),
        (5, 3, true),
    ];
    for (size, votes, expected) in cases {
        let ids: Vec<u32> = (1..=size).collect();
        let mut n = node(1, &ids, &[10], 1);
        n.core.current_term = 1;
        for voter in 1..=votes {
            n.core.vote_from(1, voter);
        }
        assert_eq!(
            n.core.sufficient_votes_in_current_term(),
            expected,
            "cluster of {size} with {votes} votes"
        );
    }
}
