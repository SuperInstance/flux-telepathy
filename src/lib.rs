//! In-memory messages between agents. `send` queues, `deliver` moves the
//! queue to the inbox. Agent 0 means everyone.

#[derive(Clone, Debug, PartialEq)]
pub enum MsgKind {
    Tell,
    Ask,
    Delegate,
    Broadcast,
    Report,
    Emergency,
}
#[derive(Clone)]
pub struct Message {
    id: u64,
    from: u32,
    to: u32,
    kind: MsgKind,
    payload: String,
    trust: f64,
    priority: u8,
    read: bool,
    read_by: std::collections::HashSet<u32>,
}

impl Message {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn from(&self) -> u32 {
        self.from
    }
    /// The recipient; 0 means everyone.
    pub fn to(&self) -> u32 {
        self.to
    }
    pub fn kind(&self) -> MsgKind {
        self.kind.clone()
    }
    pub fn payload(&self) -> &str {
        &self.payload
    }
    pub fn trust(&self) -> f64 {
        self.trust
    }
    pub fn priority(&self) -> u8 {
        self.priority
    }

    fn unread_for(&self, agent: u32) -> bool {
        let addressed = self.to == agent || (self.to == 0 && self.from != agent);
        addressed && !self.read && !self.read_by.contains(&agent)
    }
}

pub struct Telepathy {
    inbox: Vec<Message>,
    outbox: Vec<Message>,
    next_id: u64,
    trust_threshold: f64,
}

impl Default for Telepathy {
    fn default() -> Self {
        Self::new()
    }
}

impl Telepathy {
    pub fn new() -> Self {
        Self {
            inbox: Vec::new(),
            outbox: Vec::new(),
            next_id: 1,
            trust_threshold: 0.3,
        }
    }
    pub fn send(&mut self, from: u32, to: u32, kind: MsgKind, payload: &str, trust: f64) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let pri = match kind {
            MsgKind::Emergency => 10,
            MsgKind::Report => 5,
            _ => 3,
        };
        let msg = Message {
            id,
            from,
            to,
            kind,
            payload: payload.to_string(),
            trust,
            priority: pri,
            read: false,
            read_by: Default::default(),
        };
        self.outbox.push(msg.clone());
        id
    }
    pub fn broadcast(&mut self, from: u32, payload: &str, trust: f64) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let msg = Message {
            id,
            from,
            to: 0,
            kind: MsgKind::Broadcast,
            payload: payload.to_string(),
            trust,
            priority: 2,
            read: false,
            read_by: Default::default(),
        };
        self.outbox.push(msg);
        id
    }
    /// Unread messages for `agent`, broadcasts from others included, whose
    /// trust reaches the threshold (default 0.3).
    pub fn receive(&mut self, agent: u32) -> Vec<&Message> {
        self.pending(agent).collect()
    }
    pub fn receive_priority(&mut self, agent: u32, min_priority: u8) -> Vec<&Message> {
        self.pending(agent)
            .filter(|m| m.priority >= min_priority)
            .collect()
    }
    fn pending(&self, agent: u32) -> impl Iterator<Item = &Message> {
        let threshold = self.trust_threshold;
        self.inbox
            .iter()
            .filter(move |m| m.unread_for(agent) && m.trust >= threshold)
    }
    /// Mark a direct message read. A broadcast is read per agent: this returns
    /// false for one, use `mark_read_by`.
    pub fn mark_read(&mut self, id: u64) -> bool {
        match self.inbox.iter_mut().find(|m| m.id == id && m.to != 0) {
            Some(m) => {
                m.read = true;
                true
            }
            None => false,
        }
    }
    /// Mark a message read by one agent.
    pub fn mark_read_by(&mut self, agent: u32, id: u64) -> bool {
        match self
            .inbox
            .iter_mut()
            .find(|m| m.id == id && m.unread_for(agent))
        {
            Some(m) => {
                m.read_by.insert(agent);
                true
            }
            None => false,
        }
    }
    pub fn inbox_count(&self, agent: u32) -> usize {
        self.pending(agent).count()
    }
    pub fn outbox_count(&self) -> usize {
        self.outbox.len()
    }
    pub fn set_trust_threshold(&mut self, t: f64) {
        self.trust_threshold = t;
    }
    pub fn filter_trust(&self, min: f64) -> Vec<&Message> {
        self.inbox.iter().filter(|m| m.trust >= min).collect()
    }
    pub fn emergency(&mut self, from: u32, payload: &str) -> u64 {
        self.send(from, 0, MsgKind::Emergency, payload, 1.0)
    }
    pub fn deliver(&mut self) {
        self.inbox.extend(self.outbox.drain(..));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_new() {
        let t = Telepathy::new();
        assert_eq!(t.outbox_count(), 0);
    }
    #[test]
    fn test_send() {
        let mut t = Telepathy::new();
        let id = t.send(1, 2, MsgKind::Tell, "hello", 0.8);
        assert!(id > 0);
        assert_eq!(t.outbox_count(), 1);
    }
    #[test]
    fn test_broadcast() {
        let mut t = Telepathy::new();
        t.broadcast(1, "alert", 0.9);
        assert_eq!(t.outbox_count(), 1);
    }
    #[test]
    fn test_deliver() {
        let mut t = Telepathy::new();
        t.send(1, 2, MsgKind::Tell, "hi", 0.5);
        t.deliver();
        assert!(t.inbox_count(2) >= 1);
    }
    #[test]
    fn test_receive() {
        let mut t = Telepathy::new();
        t.send(1, 2, MsgKind::Tell, "hi", 0.5);
        t.deliver();
        assert_eq!(t.receive(2).len(), 1);
    }
    #[test]
    fn test_mark_read() {
        let mut t = Telepathy::new();
        let id = t.send(1, 2, MsgKind::Tell, "hi", 0.5);
        t.deliver();
        t.mark_read(id);
        assert_eq!(t.inbox_count(2), 0);
    }
    #[test]
    fn test_emergency_priority() {
        let mut t = Telepathy::new();
        t.emergency(1, "fire!");
        let msg = &t.outbox[0];
        assert_eq!(msg.priority, 10);
        assert_eq!(msg.kind, MsgKind::Emergency);
    }
    #[test]
    fn test_filter_trust() {
        let mut t = Telepathy::new();
        t.send(1, 2, MsgKind::Tell, "hi", 0.9);
        t.send(3, 2, MsgKind::Tell, "lo", 0.1);
        t.deliver();
        assert_eq!(t.filter_trust(0.5).len(), 1);
    }
    #[test]
    fn test_trust_threshold() {
        let mut t = Telepathy::new();
        t.set_trust_threshold(0.7);
        assert!((t.trust_threshold - 0.7).abs() < 1e-6);
    }
    #[test]
    fn test_receive_priority() {
        let mut t = Telepathy::new();
        t.emergency(1, "fire!");
        t.send(1, 2, MsgKind::Tell, "hi", 0.5);
        t.deliver();
        assert_eq!(t.receive_priority(2, 5).len(), 1);
    }
    #[test]
    fn everyone_gets_broadcasts() {
        let mut t = Telepathy::new();
        let b = t.broadcast(1, "a", 0.9);
        t.emergency(1, "b");
        t.deliver();
        assert_eq!(t.receive(2).len(), 2);
        assert!(t.receive(1).is_empty());
        assert!(!t.mark_read(b));
        assert!(t.mark_read_by(2, b));
        assert_eq!(t.inbox_count(2), 1);
        assert_eq!(t.inbox_count(3), 2);
    }
    #[test]
    fn threshold_filters() {
        let mut t = Telepathy::new();
        t.set_trust_threshold(0.9);
        t.send(1, 2, MsgKind::Tell, "lo", 0.1);
        t.send(1, 2, MsgKind::Tell, "nan", f64::NAN);
        t.deliver();
        assert!(t.receive(2).is_empty());
        assert_eq!(t.inbox_count(2), 0);
    }
}
