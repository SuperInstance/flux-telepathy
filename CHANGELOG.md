# Changelog

## 0.2.0

- Broadcasts and emergencies (`to = 0`) now reach every other agent; read state is kept per agent (`mark_read_by`).
- The trust threshold is applied by `receive`, `receive_priority` and `inbox_count`.
- `Message` is public with accessors.
- Unused `rand` dependency removed.
