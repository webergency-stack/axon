use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;

pub type SubscriberSlot = u32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowPolicy {
    RejectPublish,
    DropOldest,
    DropNewest,
}

impl ToJson for OverflowPolicy {
    fn to_json(&self) -> Value {
        let s = match self {
            Self::RejectPublish => "RejectPublish",
            Self::DropOldest => "DropOldest",
            Self::DropNewest => "DropNewest",
        };
        Value::String(s.to_string())
    }
}

impl FromJson for OverflowPolicy {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        let s = String::from_json(val)?;
        match s.as_str() {
            "RejectPublish" => Ok(Self::RejectPublish),
            "DropOldest" => Ok(Self::DropOldest),
            "DropNewest" => Ok(Self::DropNewest),
            other => Err(CodecError::message(format!(
                "Unknown OverflowPolicy: {other}"
            ))),
        }
    }
}

/// Zero-allocation (in exact / single-branch wildcard cases) snapshot of matched subscriber session IDs.
#[derive(Debug, Clone, Default)]
pub enum MatchedSubscribers {
    #[default]
    Empty,
    Shared(Arc<[Arc<str>]>),
    Owned(Vec<Arc<str>>),
}

impl MatchedSubscribers {
    #[inline]
    pub fn as_slice(&self) -> &[Arc<str>] {
        match self {
            Self::Empty => &[],
            Self::Shared(s) => s,
            Self::Owned(v) => v.as_slice(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    #[inline]
    pub fn contains(&self, session_id: &str) -> bool {
        self.as_slice().iter().any(|s| s.as_ref() == session_id)
    }

    #[inline]
    pub fn iter(&self) -> std::slice::Iter<'_, Arc<str>> {
        self.as_slice().iter()
    }

    pub fn to_hash_set(&self) -> HashSet<String> {
        self.as_slice().iter().map(|s| s.to_string()).collect()
    }
}

pub enum MatchedSubscribersIntoIter {
    Empty,
    Shared(Arc<[Arc<str>]>, usize),
    Owned(std::vec::IntoIter<Arc<str>>),
}

impl Iterator for MatchedSubscribersIntoIter {
    type Item = Arc<str>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Shared(slice, idx) => {
                if *idx < slice.len() {
                    let item = Arc::clone(&slice[*idx]);
                    *idx += 1;
                    Some(item)
                } else {
                    None
                }
            }
            Self::Owned(iter) => iter.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let rem = match self {
            Self::Empty => 0,
            Self::Shared(slice, idx) => slice.len().saturating_sub(*idx),
            Self::Owned(iter) => iter.len(),
        };
        (rem, Some(rem))
    }
}

impl ExactSizeIterator for MatchedSubscribersIntoIter {}

impl IntoIterator for MatchedSubscribers {
    type Item = Arc<str>;
    type IntoIter = MatchedSubscribersIntoIter;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Empty => MatchedSubscribersIntoIter::Empty,
            Self::Shared(s) => {
                if s.is_empty() {
                    MatchedSubscribersIntoIter::Empty
                } else {
                    MatchedSubscribersIntoIter::Shared(s, 0)
                }
            }
            Self::Owned(v) => MatchedSubscribersIntoIter::Owned(v.into_iter()),
        }
    }
}

impl<'a> IntoIterator for &'a MatchedSubscribers {
    type Item = &'a Arc<str>;
    type IntoIter = std::slice::Iter<'a, Arc<str>>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

type SlotEntry = (SubscriberSlot, Arc<str>);

struct DedupScratch {
    seen_gen: Vec<u32>,
    generation: u32,
}

impl DedupScratch {
    const fn new() -> Self {
        Self {
            seen_gen: Vec::new(),
            generation: 0,
        }
    }

    #[inline]
    fn next_generation(&mut self, min_slots: usize) -> (&mut [u32], u32) {
        self.generation = self.generation.wrapping_add(1);
        if self.generation == 0 {
            self.seen_gen.fill(0);
            self.generation = 1;
        }
        if self.seen_gen.len() < min_slots {
            self.seen_gen
                .resize(min_slots.next_power_of_two().max(64), 0);
        }
        (&mut self.seen_gen, self.generation)
    }
}

thread_local! {
    static DEDUP_SCRATCH: RefCell<DedupScratch> = const { RefCell::new(DedupScratch::new()) };
}

fn empty_slot_entries() -> Arc<[SlotEntry]> {
    Arc::from(&[][..])
}

fn empty_sessions() -> Arc<[Arc<str>]> {
    Arc::from(&[][..])
}

#[derive(Debug)]
struct TopicNode {
    exact_map: HashMap<SubscriberSlot, Arc<str>>,
    exact_entries: Arc<[SlotEntry]>,
    exact_sessions: Arc<[Arc<str>]>,
    children: HashMap<String, TopicNode>,
    plus_child: Option<Box<TopicNode>>,
    hash_map: HashMap<SubscriberSlot, Arc<str>>,
    hash_entries: Arc<[SlotEntry]>,
    hash_sessions: Arc<[Arc<str>]>,
}

impl Default for TopicNode {
    fn default() -> Self {
        Self {
            exact_map: HashMap::new(),
            exact_entries: empty_slot_entries(),
            exact_sessions: empty_sessions(),
            children: HashMap::new(),
            plus_child: None,
            hash_map: HashMap::new(),
            hash_entries: empty_slot_entries(),
            hash_sessions: empty_sessions(),
        }
    }
}

fn rebuild_snapshots(
    map: &HashMap<SubscriberSlot, Arc<str>>,
) -> (Arc<[SlotEntry]>, Arc<[Arc<str>]>) {
    if map.is_empty() {
        return (empty_slot_entries(), empty_sessions());
    }
    let mut entries: Vec<SlotEntry> = map.iter().map(|(&slot, s)| (slot, Arc::clone(s))).collect();
    entries.sort_unstable_by_key(|(slot, _)| *slot);
    let sessions: Vec<Arc<str>> = entries.iter().map(|(_, s)| Arc::clone(s)).collect();
    (Arc::from(entries), Arc::from(sessions))
}

type BranchRef<'a> = (&'a [SlotEntry], &'a Arc<[Arc<str>]>);

struct BranchCollector<'a> {
    inline: [Option<BranchRef<'a>>; 16],
    inline_len: usize,
    spill: Vec<BranchRef<'a>>,
    total_candidates: usize,
}

impl<'a> BranchCollector<'a> {
    #[inline]
    fn new() -> Self {
        Self {
            inline: [None; 16],
            inline_len: 0,
            spill: Vec::new(),
            total_candidates: 0,
        }
    }

    #[inline]
    fn push(&mut self, entries: &'a [SlotEntry], sessions: &'a Arc<[Arc<str>]>) {
        if entries.is_empty() {
            return;
        }
        self.total_candidates += entries.len();
        if self.inline_len < self.inline.len() {
            self.inline[self.inline_len] = Some((entries, sessions));
            self.inline_len += 1;
        } else {
            self.spill.push((entries, sessions));
        }
    }

    #[inline]
    fn branch_count(&self) -> usize {
        self.inline_len + self.spill.len()
    }
}

impl TopicNode {
    fn insert(&mut self, segments: &[&str], slot: SubscriberSlot, session: &Arc<str>) -> bool {
        if segments.is_empty() {
            if self.exact_map.contains_key(&slot) {
                return false;
            }
            self.exact_map.insert(slot, Arc::clone(session));
            let (entries, sessions) = rebuild_snapshots(&self.exact_map);
            self.exact_entries = entries;
            self.exact_sessions = sessions;
            return true;
        }

        let first = segments[0];
        if first == "#" {
            if self.hash_map.contains_key(&slot) {
                return false;
            }
            self.hash_map.insert(slot, Arc::clone(session));
            let (entries, sessions) = rebuild_snapshots(&self.hash_map);
            self.hash_entries = entries;
            self.hash_sessions = sessions;
            true
        } else if first == "+" {
            let child = self
                .plus_child
                .get_or_insert_with(|| Box::new(TopicNode::default()));
            child.insert(&segments[1..], slot, session)
        } else {
            let child = self.children.entry(first.to_string()).or_default();
            child.insert(&segments[1..], slot, session)
        }
    }

    /// Returns `(removed_subscription, node_is_now_empty)`.
    fn remove(&mut self, segments: &[&str], slot: SubscriberSlot) -> (bool, bool) {
        if segments.is_empty() {
            let removed = self.exact_map.remove(&slot).is_some();
            if removed {
                let (entries, sessions) = rebuild_snapshots(&self.exact_map);
                self.exact_entries = entries;
                self.exact_sessions = sessions;
            }
            return (removed, self.is_empty());
        }

        let first = segments[0];
        let mut removed = false;
        if first == "#" {
            removed = self.hash_map.remove(&slot).is_some();
            if removed {
                let (entries, sessions) = rebuild_snapshots(&self.hash_map);
                self.hash_entries = entries;
                self.hash_sessions = sessions;
            }
        } else if first == "+" {
            if let Some(child) = self.plus_child.as_mut() {
                let (rem, empty) = child.remove(&segments[1..], slot);
                removed = rem;
                if empty {
                    self.plus_child = None;
                }
            }
        } else if let Some(child) = self.children.get_mut(first) {
            let (rem, empty) = child.remove(&segments[1..], slot);
            removed = rem;
            if empty {
                self.children.remove(first);
            }
        }

        (removed, self.is_empty())
    }

    fn is_empty(&self) -> bool {
        self.exact_map.is_empty()
            && self.hash_map.is_empty()
            && self.children.is_empty()
            && self.plus_child.is_none()
    }

    #[inline]
    fn collect_branches<'a, 'b>(
        &'a self,
        mut segments: std::str::Split<'b, char>,
        collector: &mut BranchCollector<'a>,
    ) {
        if !self.hash_entries.is_empty() {
            collector.push(&self.hash_entries, &self.hash_sessions);
        }

        let Some(first) = segments.next() else {
            if !self.exact_entries.is_empty() {
                collector.push(&self.exact_entries, &self.exact_sessions);
            }
            return;
        };

        if let Some(child) = self.children.get(first) {
            child.collect_branches(segments.clone(), collector);
        }

        if let Some(child) = self.plus_child.as_ref() {
            child.collect_branches(segments, collector);
        }
    }
}

pub fn matches_topic(pattern: &str, topic: &str) -> bool {
    if pattern == "#" || pattern == topic {
        return true;
    }

    let mut p_iter = pattern.split('/');
    let mut t_iter = topic.split('/');

    loop {
        match (p_iter.next(), t_iter.next()) {
            (None, None) => return true,
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => continue,
            (Some(p), Some(t)) if p == t => continue,
            _ => return false,
        }
    }
}

#[inline]
fn pattern_is_wildcard(segments: &[&str]) -> bool {
    segments.iter().any(|&s| s == "+" || s == "#")
}

#[derive(Debug, Default)]
pub struct PubSubProcessor {
    root: TopicNode,
    retained_messages: HashMap<String, Bytes>,
    slot_to_session: Vec<Option<Arc<str>>>,
    slot_refcounts: Vec<u32>,
    free_slots: Vec<SubscriberSlot>,
    session_to_slot: HashMap<Arc<str>, SubscriberSlot>,
    wildcard_sub_count: usize,
    ephemeral_seq: AtomicU64,
}

impl PubSubProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    fn get_or_intern_slot(&mut self, session_id: &str) -> (SubscriberSlot, Arc<str>) {
        if let Some((interned, &slot)) = self.session_to_slot.get_key_value(session_id) {
            return (slot, Arc::clone(interned));
        }

        let interned: Arc<str> = Arc::from(session_id);
        let slot = if let Some(free) = self.free_slots.pop() {
            let idx = free as usize;
            self.slot_to_session[idx] = Some(Arc::clone(&interned));
            self.slot_refcounts[idx] = 0;
            free
        } else {
            let idx = self.slot_to_session.len();
            let slot = u32::try_from(idx).expect("SubscriberSlot overflow (> 4B sessions)");
            self.slot_to_session.push(Some(Arc::clone(&interned)));
            self.slot_refcounts.push(0);
            slot
        };

        self.session_to_slot.insert(Arc::clone(&interned), slot);
        (slot, interned)
    }

    pub fn subscribe(&mut self, session_id: &str, pattern: &str) -> Vec<(String, Bytes)> {
        let segments: Vec<&str> = pattern.split('/').collect();
        let is_wildcard = pattern_is_wildcard(&segments);
        let (slot, interned) = self.get_or_intern_slot(session_id);

        if self.root.insert(&segments, slot, &interned) {
            self.slot_refcounts[slot as usize] += 1;
            if is_wildcard {
                self.wildcard_sub_count += 1;
            }
        } else if self.slot_refcounts[slot as usize] == 0 {
            // Reclaim freshly allocated slot if insert was somehow a no-op
            self.session_to_slot.remove(session_id);
            self.slot_to_session[slot as usize] = None;
            self.free_slots.push(slot);
        }

        // Return all existing retained messages matching this new subscription
        let mut matched_retained = Vec::new();
        for (topic, payload) in &self.retained_messages {
            if matches_topic(pattern, topic) {
                matched_retained.push((topic.clone(), payload.clone()));
            }
        }
        matched_retained
    }

    pub fn unsubscribe(&mut self, session_id: &str, pattern: &str) {
        let Some(&slot) = self.session_to_slot.get(session_id) else {
            return;
        };
        let segments: Vec<&str> = pattern.split('/').collect();
        let is_wildcard = pattern_is_wildcard(&segments);

        let (removed, _) = self.root.remove(&segments, slot);
        if removed {
            if is_wildcard {
                self.wildcard_sub_count = self.wildcard_sub_count.saturating_sub(1);
            }
            let rc = &mut self.slot_refcounts[slot as usize];
            *rc = rc.saturating_sub(1);
            if *rc == 0 {
                self.session_to_slot.remove(session_id);
                self.slot_to_session[slot as usize] = None;
                self.free_slots.push(slot);
            }
        }
    }

    /// Read-only zero-allocation (in exact / single-branch cases) topic matching.
    #[inline]
    pub fn match_subscribers(&self, topic: &str) -> MatchedSubscribers {
        if self.wildcard_sub_count == 0 {
            let mut node = &self.root;
            for seg in topic.split('/') {
                match node.children.get(seg) {
                    Some(child) => node = child,
                    None => return MatchedSubscribers::Empty,
                }
            }
            if node.exact_sessions.is_empty() {
                return MatchedSubscribers::Empty;
            }
            return MatchedSubscribers::Shared(Arc::clone(&node.exact_sessions));
        }

        let mut collector = BranchCollector::new();
        self.root.collect_branches(topic.split('/'), &mut collector);

        match collector.branch_count() {
            0 => MatchedSubscribers::Empty,
            1 => {
                let (_, sessions) = collector.inline[0].unwrap();
                MatchedSubscribers::Shared(Arc::clone(sessions))
            }
            _ => {
                let slot_cap = self.slot_to_session.len();
                let mut out = Vec::with_capacity(collector.total_candidates);
                DEDUP_SCRATCH.with(|cell| {
                    let mut scratch = cell.borrow_mut();
                    let (seen, cur_gen) = scratch.next_generation(slot_cap);
                    for i in 0..collector.inline_len {
                        let (entries, _) = collector.inline[i].unwrap();
                        for (slot, sess) in entries {
                            let idx = *slot as usize;
                            if seen[idx] != cur_gen {
                                seen[idx] = cur_gen;
                                out.push(Arc::clone(sess));
                            }
                        }
                    }
                    for (entries, _) in &collector.spill {
                        for (slot, sess) in *entries {
                            let idx = *slot as usize;
                            if seen[idx] != cur_gen {
                                seen[idx] = cur_gen;
                                out.push(Arc::clone(sess));
                            }
                        }
                    }
                });
                MatchedSubscribers::Owned(out)
            }
        }
    }

    #[inline]
    pub fn publish(&mut self, topic: &str, payload: Bytes, retain: bool) -> MatchedSubscribers {
        if retain {
            if payload.is_empty() {
                self.retained_messages.remove(topic);
            } else {
                self.retained_messages.insert(topic.to_string(), payload);
            }
        }
        self.match_subscribers(topic)
    }

    #[inline]
    pub fn next_ephemeral_id(&self) -> u64 {
        self.ephemeral_seq.fetch_add(1, Ordering::Relaxed)
    }

    #[inline]
    pub fn resolve_slot(&self, slot: SubscriberSlot) -> Option<&Arc<str>> {
        self.slot_to_session
            .get(slot as usize)
            .and_then(|opt| opt.as_ref())
    }

    #[inline]
    pub fn active_subscriber_slots(&self) -> usize {
        self.session_to_slot.len()
    }

    #[inline]
    pub fn wildcard_subscription_count(&self) -> usize {
        self.wildcard_sub_count
    }

    pub fn get_retained(&self, topic: &str) -> Option<Bytes> {
        self.retained_messages.get(topic).cloned()
    }

    pub fn export_retained(&self) -> HashMap<String, Bytes> {
        self.retained_messages.clone()
    }

    pub fn import_retained(&mut self, retained: HashMap<String, Bytes>) {
        self.retained_messages = retained;
    }
}
