//! Invariants stated in the README, plus regression pins for 0.2.1.

use flux_telepathy::*;

/// Correction: priority is a function of the kind. Before 0.2.1,
/// `send(.., MsgKind::Broadcast, ..)` gave 3 while `broadcast` gave 2.
#[test]
fn priority_is_a_function_of_kind() {
    let kinds = [
        (MsgKind::Tell, 3),
        (MsgKind::Ask, 3),
        (MsgKind::Delegate, 3),
        (MsgKind::Broadcast, 2),
        (MsgKind::Report, 5),
        (MsgKind::Emergency, 10),
    ];
    let mut t = Telepathy::new();
    for (k, p) in &kinds {
        assert_eq!(k.priority(), *p);
        t.send(1, 2, k.clone(), "x", 1.0);
    }
    t.broadcast(1, "b", 1.0);
    t.emergency(1, "e");
    t.deliver();
    for m in t.filter_trust(0.0) {
        assert_eq!(m.priority(), m.kind().priority(), "{:?}", m.kind());
    }
}

/// Nothing is visible before `deliver`; ids are 1, 2, 3, ... in send order;
/// delivery preserves order.
#[test]
fn queue_then_deliver() {
    let mut t = Telepathy::new();
    let ids: Vec<u64> = (0..5)
        .map(|i| t.send(1, 2, MsgKind::Tell, &i.to_string(), 0.5))
        .collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(t.inbox_count(2), 0);
    assert_eq!(t.outbox_count(), 5);
    t.deliver();
    assert_eq!(t.outbox_count(), 0);
    let got: Vec<&str> = t.receive(2).iter().map(|m| m.payload()).collect();
    assert_eq!(got, vec!["0", "1", "2", "3", "4"]);
    assert_eq!(t.receive(2).len(), 5); // receive does not mark read
}

/// Addressing: to = 0 reaches every agent but the sender; direct messages only
/// their recipient (including a self-addressed one).
#[test]
fn addressing() {
    let mut t = Telepathy::new();
    t.broadcast(1, "all", 0.9);
    t.send(1, 2, MsgKind::Ask, "two", 0.9);
    t.send(3, 3, MsgKind::Tell, "self", 0.9);
    t.deliver();
    assert_eq!(t.inbox_count(1), 0);
    assert_eq!(t.inbox_count(2), 2);
    assert_eq!(t.inbox_count(3), 2); // broadcast + self-addressed
    assert_eq!(t.inbox_count(99), 1);
}

/// Threshold semantics: pass iff trust >= threshold; NaN trust never passes;
/// NaN threshold passes nothing; filter_trust ignores recipient/read state.
#[test]
fn trust_threshold_semantics() {
    let mut t = Telepathy::new();
    t.send(1, 2, MsgKind::Tell, "edge", 0.3);
    t.send(1, 2, MsgKind::Tell, "below", 0.299);
    t.send(1, 2, MsgKind::Tell, "nan", f64::NAN);
    t.send(1, 5, MsgKind::Tell, "other", 0.9);
    t.deliver();
    let got: Vec<&str> = t.receive(2).iter().map(|m| m.payload()).collect();
    assert_eq!(got, vec!["edge"]);
    assert_eq!(t.filter_trust(0.0).len(), 3); // NaN excluded, agent 5's included
    t.set_trust_threshold(f64::NAN);
    assert_eq!(t.inbox_count(5), 0);
}

/// Read state: mark_read for direct messages; mark_read_by per agent for
/// broadcasts; undelivered messages cannot be marked.
#[test]
fn read_state() {
    let mut t = Telepathy::new();
    let d = t.send(1, 2, MsgKind::Tell, "d", 0.9);
    assert!(!t.mark_read(d)); // still in the outbox
    let b = t.broadcast(1, "b", 0.9);
    t.deliver();
    assert!(!t.mark_read(b)); // broadcasts are per agent
    assert!(t.mark_read(d));
    assert!(t.mark_read(d)); // idempotent, true again
    assert!(t.mark_read_by(2, b));
    assert!(!t.mark_read_by(2, b)); // already read by 2
    assert!(!t.mark_read_by(1, b)); // sender's own broadcast
    assert_eq!(t.inbox_count(2), 0);
    assert_eq!(t.inbox_count(3), 1);
    assert!(!t.mark_read(999));
}
