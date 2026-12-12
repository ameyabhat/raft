use super::*;

#[test]
fn follower_tick_counts_down_silently() {
    let mut n = node(1, &[1, 2, 3], &[3], 1);

    let out = n.next(EventIn::Tick);

    assert!(out.is_empty());
    assert_eq!(follower_timer(&n), 2);
}

#[test]
fn follower_timeout_starts_election() {
    let mut n = node(1, &[1, 2, 3], &[1, 7], 1);

    let out = n.next(EventIn::Tick);

    assert_eq!(n.core.current_term, 1);
    assert_eq!(n.core.voted_for(1), Some(1));
    assert!(n.core.votes_from_history[&1].contains(&1));
    assert_eq!(candidate_timer(&n), 7);
    assert_eq!(out, vec![send(request_vote(1, 1, 0, 0), Destination::All)]);
}

#[test]
fn follower_rejects_stale_request_vote() {
    let mut n = node(1, &[1, 2, 3], &[10], 1);
    n.core.current_term = 5;

    let out = n.next(from(2, request_vote(4, 2, 0, 0)));

    assert_eq!(out, vec![send(vote_reply(5, false), Destination::To(2))]);
    assert_eq!(n.core.voted_for(4), None);
    assert_eq!(n.core.voted_for(5), None);
}

#[test]
fn follower_grants_vote_on_higher_term() {
    let mut n = node(1, &[1, 2, 3], &[10, 8], 1);

    let out = n.next(from(2, request_vote(1, 2, 0, 0)));

    assert_eq!(out, vec![send(vote_reply(1, true), Destination::To(2))]);
    assert_eq!(n.core.current_term, 1);
    assert_eq!(n.core.voted_for(1), Some(2));
    assert_eq!(follower_timer(&n), 8, "granting a vote resets the timer");
}

#[test]
fn follower_rejects_second_candidate_without_resetting_timer() {
    let mut n = node(1, &[1, 2, 3], &[10, 99], 1);
    n.core.current_term = 1;
    n.core.vote_for(1, 3);

    let out = n.next(from(2, request_vote(1, 2, 0, 0)));

    assert_eq!(out, vec![send(vote_reply(1, false), Destination::To(2))]);
    assert_eq!(n.core.voted_for(1), Some(3));
    assert_eq!(
        follower_timer(&n),
        10,
        "rejecting a vote must not reset the timer"
    );
}

#[test]
fn follower_regrants_to_same_candidate() {
    let mut n = node(1, &[1, 2, 3], &[10, 8], 1);
    n.core.current_term = 1;
    n.core.vote_for(1, 2);

    let out = n.next(from(2, request_vote(1, 2, 0, 0)));

    assert_eq!(out, vec![send(vote_reply(1, true), Destination::To(2))]);
}

#[test]
fn follower_rejects_candidate_with_stale_log_despite_higher_term() {
    // Voter's log ends at (index 2, term 3). Candidate is at term 5 but its
    // log ends at term 1 — the partitioned-node case.
    let mut n = node(1, &[1, 2, 3], &[10, 8], 1);
    set_log(&mut n, &[1, 3]);
    n.core.current_term = 3;

    let out = n.next(from(2, request_vote(5, 2, 5, 1)));

    assert_eq!(
        n.core.current_term, 5,
        "term is adopted even when rejecting"
    );
    assert_eq!(out, vec![send(vote_reply(5, false), Destination::To(2))]);
    assert_eq!(n.core.voted_for(5), None);
}

#[test]
fn follower_grants_when_candidate_last_term_higher_but_log_shorter() {
    // Voter's log ends at (index 3, term 2). Candidate's ends at (index 1, term 3).
    let mut n = node(1, &[1, 2, 3], &[10, 8], 1);
    set_log(&mut n, &[2, 2, 2]);
    n.core.current_term = 2;

    let out = n.next(from(2, request_vote(3, 2, 1, 3)));

    assert_eq!(out, vec![send(vote_reply(3, true), Destination::To(2))]);
    assert_eq!(n.core.voted_for(3), Some(2));
}
