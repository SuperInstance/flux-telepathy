# flux-telepathy

An in-process message board for agents identified by `u32`: `send`
queues a message with a kind, a fixed priority and a sender-stated
trust value; `deliver` makes the queue readable; `receive` returns the
unread messages addressed to an agent whose trust meets a threshold.
Agent `0` means "everyone except the sender". Despite the name, nothing
leaves the process and nothing about trust is verified.

```toml
[dependencies]
flux-telepathy = "0.2.1"
```

## Why it exists

How do several agents simulated in one process pass each other short
messages with an explicit delivery step (so a simulation can tick), a
priority, and a way to ignore low-trust senders? This crate is that
data structure, in plain `std` with no dependencies.

What it deliberately is **not**:

- **Not networking or IPC.** No sockets, no threads, no persistence.
  For cross-process messaging use a real transport (e.g. a channel
  crate, a message broker).
- **Not a trust model.** `trust` is a number the *sender* supplies; the
  crate only compares it to a threshold. To compute trust from
  behaviour, use
  [flux-trust](https://github.com/SuperInstance/flux-trust) and pass its
  score in.
- **Not indirect / environmental communication.** For traces left in a
  shared environment that decay over time, use
  [flux-stigmergy](https://github.com/SuperInstance/flux-stigmergy).
- **Not a scheduler.** A `Delegate` message is a label; for running
  delegated tasks with priorities and deadlines use
  [flux-dream-cycle](https://github.com/SuperInstance/flux-dream-cycle).

Corrected in 0.2.1 (pinned in `tests/textbook_invariants.rs`): a
`MsgKind::Broadcast` sent through `send` got priority 3 while
`broadcast` gave 2; priority is now a function of the kind alone
(`MsgKind::priority`). Every public item is now documented, including
behaviour that was previously only in the code (`receive` does not mark
read; `filter_trust` ignores recipient, read state and threshold; NaN
handling).

## Theory

The model is a two-stage queue plus per-message read state.

**State.** An outbox and an inbox (`Vec<Message>`, both in send order),
a counter `next_id` starting at 1, and a threshold `τ` (default 0.3).

**Messages.** `Message { id, from, to, kind, payload, trust, priority }`
plus read state. `id` is assigned 1, 2, 3, … per `Telepathy` in send
order. `priority = kind.priority()`:

| `MsgKind` | priority |
|---|---|
| `Emergency` | 10 |
| `Report` | 5 |
| `Tell`, `Ask`, `Delegate` | 3 |
| `Broadcast` | 2 |

**Addressing.** A message is *addressed to* agent `a` iff `to == a`, or
`to == 0` and `from != a`. So `to = 0` reaches every agent id except the
sender (including ids that never sent anything), and a self-addressed
direct message (`to == from != 0`) reaches its sender.

**Visibility.** `receive(a)` returns exactly the delivered messages
that are addressed to `a`, unread by `a`, and have `trust ≥ τ`, in
delivery order. With IEEE comparison semantics a NaN `trust` never
passes and a NaN `τ` passes nothing.

**Invariants** (all tested):

1. Before `deliver`, `receive` and `inbox_count` see none of the queued
   messages; `deliver` moves all of them, preserving order, and empties
   the outbox.
2. `inbox_count(a) == receive(a).len()`; `receive` is idempotent (it
   does not mark anything read).
3. Direct messages have one read flag (`mark_read`); broadcasts
   (`to == 0`) have a per-agent read set (`mark_read_by`). Reading by
   one agent never hides a broadcast from another.
4. The inbox is never pruned.

## Worked example

Agent 1 sends a direct `Tell` to 2 (trust 0.8) and a low-trust `Ask`
(trust 0.1), broadcasts (0.9), and raises an emergency (trust 1.0).
After `deliver`, agent 2 sees 3 messages (the 0.1 one is below
`τ = 0.3`), of which 1 has priority ≥ 5; agent 1 sees none of its own
broadcasts; agent 7 sees the 2 messages sent to everyone.

```rust
use flux_telepathy::{MsgKind, Telepathy};

let mut t = Telepathy::new();
let tell = t.send(1, 2, MsgKind::Tell, "hello", 0.8);
t.send(1, 2, MsgKind::Ask, "low trust", 0.1);
let all = t.broadcast(1, "all hands", 0.9);
t.emergency(1, "fire");
assert_eq!(t.inbox_count(2), 0); // nothing arrives before deliver
t.deliver();

let seen: Vec<&str> = t.receive(2).iter().map(|m| m.payload()).collect();
assert_eq!(seen, vec!["hello", "all hands", "fire"]);
assert_eq!(t.receive_priority(2, 5).len(), 1); // the emergency
assert_eq!(t.inbox_count(1), 0);
assert_eq!(t.inbox_count(7), 2);

// Reading: direct messages once, broadcasts per agent.
assert!(t.mark_read(tell));
assert!(!t.mark_read(all));          // broadcasts need mark_read_by
assert!(t.mark_read_by(2, all));
assert_eq!(t.inbox_count(2), 1);     // only "fire" left for agent 2
assert_eq!(t.inbox_count(7), 2);     // agent 7 is unaffected

// filter_trust looks at the whole inbox, read or not, any recipient.
assert_eq!(t.filter_trust(0.5).len(), 3);
assert_eq!(MsgKind::Broadcast.priority(), 2);
```

## API guide

Nothing panics in practice and nothing returns `Result`/`Option`;
failures are `false` returns or empty results. (The id counter is a
`u64` incremented per send; overflow would need 2⁶⁴ sends.)

| Signature | Behaviour |
|---|---|
| `Telepathy::new() -> Telepathy` (also `Default`) | empty, `τ = 0.3` |
| `send(&mut self, from: u32, to: u32, kind: MsgKind, payload: &str, trust: f64) -> u64` | queue; returns id; `to = 0` = everyone but `from` |
| `broadcast(&mut self, from: u32, payload: &str, trust: f64) -> u64` | `send(from, 0, Broadcast, …)` |
| `emergency(&mut self, from: u32, payload: &str) -> u64` | `send(from, 0, Emergency, payload, 1.0)` |
| `deliver(&mut self)` | outbox → inbox, order kept |
| `receive(&mut self, agent: u32) -> Vec<&Message>` | visibility rule above; O(inbox) |
| `receive_priority(&mut self, agent: u32, min_priority: u8) -> Vec<&Message>` | plus `priority ≥ min_priority` |
| `inbox_count(&self, agent: u32) -> usize` | `receive(agent).len()` |
| `outbox_count(&self) -> usize` | queued, undelivered |
| `mark_read(&mut self, id: u64) -> bool` | `false`: unknown id, undelivered, or a broadcast; repeat calls return `true` |
| `mark_read_by(&mut self, agent: u32, id: u64) -> bool` | `false`: no delivered message `id` unread and addressed to `agent` |
| `set_trust_threshold(&mut self, t: f64)` | NaN passes nothing |
| `filter_trust(&self, min: f64) -> Vec<&Message>` | whole inbox with `trust ≥ min` |
| `MsgKind::{Tell, Ask, Delegate, Broadcast, Report, Emergency}`, `.priority() -> u8` | table above |
| `Message::{id, from, to, kind, payload, trust, priority}` | accessors; `Clone`, `Debug` |

`receive` takes `&mut self` for historical reasons; it does not mutate.

## Honest limitations

- Single process, single thread; `Telepathy` is not shared across
  threads by the crate (wrap it yourself).
- Trust is self-reported by the sender and unchecked; any sender can
  claim 1.0. `emergency` always claims 1.0.
- The inbox grows forever; there is no deletion, TTL, or capacity.
- Lookups are linear scans of the inbox (O(n) per call).
- Agent id `0` is reserved for "everyone" and cannot be a direct
  recipient.
- No `serde` derives; no ordering by priority (filter only).

## Not this? Look next

- **Need computed, behaviour-based trust scores?** Use
  [flux-trust](https://github.com/SuperInstance/flux-trust) — it keeps a
  trust table; this crate only compares a sender-supplied number.
- **Need communication through a shared, decaying environment rather
  than addressed messages?** Use
  [flux-stigmergy](https://github.com/SuperInstance/flux-stigmergy).
- **Need to schedule and retry delegated work by priority/deadline?**
  Use [flux-dream-cycle](https://github.com/SuperInstance/flux-dream-cycle).
- **Need messages across processes or machines?** Use a network
  transport; nothing here serialises.

## Goes with

- Recipe — trust-gated chatter: score peers in
  [flux-trust](https://github.com/SuperInstance/flux-trust) (`f64`
  score) → pass it as the `trust: f64` argument of `send` → receivers
  call `set_trust_threshold(τ)` and `receive(id)` (`Vec<&Message>`) →
  feed outcomes back into flux-trust.
- Recipe — task hand-off: `send(.., MsgKind::Delegate, payload, ..)` →
  the receiving agent turns `payload` (`&str`) into a task in
  [flux-dream-cycle](https://github.com/SuperInstance/flux-dream-cycle)
  → reports back with `MsgKind::Report` (priority 5).
- Arriving from flux-stigmergy because you need addressed, per-recipient
  messages with read state? This crate is that.
- Map: synergy `INTERCONNECTIONS.md` (SuperInstance estate catalog).

## Help improve / expand

- **Inbox pruning.** Add `purge_read(&mut self) -> usize` removing direct
  messages marked read and broadcasts read by a caller-given set of
  agents. Pin: `inbox_count` for every agent is unchanged by a purge.
  Done: `cargo test` green.
- **Priority order.** Add `receive_sorted(&self, agent) -> Vec<&Message>`
  ordered by priority then id. Pin: emergencies first, ties in send
  order.
- **`&self` receive.** Add `peek(&self, agent)` with the same result as
  `receive` (additive). Pin: equality with `receive` on the worked
  example.

## References

- Hewitt, C., Bishop, P., Steiger, R. (1973). A universal modular ACTOR
  formalism for artificial intelligence. *IJCAI*. (Addressed
  asynchronous messages between agents.)
- FIPA (2002). *FIPA ACL Message Structure Specification*, SC00061G.
  (Performatives such as inform/request — the role played here by
  `MsgKind` labels.)
- IEEE Std 754-2019, §5.11 (comparisons with NaN are false — the basis
  of the NaN threshold behaviour).

MIT. No dependencies.
