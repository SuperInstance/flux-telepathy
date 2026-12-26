# flux-telepathy

Agent-to-agent messaging with priority and a trust threshold. It lives in one process's memory: it does not send anything over a network, and trust is whatever the sender states.

```rust
use flux_telepathy::{MsgKind, Telepathy};

let mut t = Telepathy::new();
t.send(1, 2, MsgKind::Tell, "hello", 0.8);
t.broadcast(1, "all hands", 0.9);
t.deliver(); // nothing arrives before this
assert_eq!(t.receive(2).len(), 2);
assert_eq!(t.receive(2)[0].payload(), "hello");
```


## Install

```bash
cargo add flux-telepathy
```

## Version history

| Version | Released | Changes |
|---|---|---|
| 0.2.0 | see crates.io | See CHANGELOG.md |
| 0.1.0 | see crates.io | First release |

## License

MIT
