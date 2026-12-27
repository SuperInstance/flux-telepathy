# Changelog

## 0.2.1

- `send(.., MsgKind::Broadcast, ..)` gave priority 3 while `broadcast` gave 2;
  priority is now a function of the kind alone (new `MsgKind::priority`).
  Pinned in `tests/textbook_invariants.rs`.
- `Message` derives `Debug`.
- Every public item documented (`#![warn(missing_docs)]`), including that
  `receive` does not mark messages read and `filter_trust` ignores recipient,
  read state and threshold.
- README rewritten as a textbook chapter and included as the crate docs
  (doctest). Cargo metadata completed.

## 0.2.0

- Broadcasts and emergencies (`to = 0`) now reach every other agent; read state is kept per agent (`mark_read_by`).
- The trust threshold is applied by `receive`, `receive_priority` and `inbox_count`.
- `Message` is public with accessors.
- Unused `rand` dependency removed.
