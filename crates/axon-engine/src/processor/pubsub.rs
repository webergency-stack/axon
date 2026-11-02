use bytes::Bytes;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowPolicy {
    RejectPublish,
    DropOldest,
    DropNewest,
}

#[derive(Debug, Default)]
struct TopicNode {
    subscribers: HashSet<String>,
    children: HashMap<String, TopicNode>,
    plus_child: Option<Box<TopicNode>>,
    hash_subscribers: HashSet<String>,
}

impl TopicNode {
    fn insert(&mut self, segments: &[&str], session_id: &str) {
        if segments.is_empty() {
            self.subscribers.insert(session_id.to_string());
            return;
        }

        let first = segments[0];
        if first == "#" {
            self.hash_subscribers.insert(session_id.to_string());
        } else if first == "+" {
            let child = self
                .plus_child
                .get_or_insert_with(|| Box::new(TopicNode::default()));
            child.insert(&segments[1..], session_id);
        } else {
            let child = self.children.entry(first.to_string()).or_default();
            child.insert(&segments[1..], session_id);
        }
    }

    fn remove(&mut self, segments: &[&str], session_id: &str) -> bool {
        if segments.is_empty() {
            self.subscribers.remove(session_id);
            return self.is_empty();
        }

        let first = segments[0];
        if first == "#" {
            self.hash_subscribers.remove(session_id);
        } else if first == "+" {
            if let Some(child) = self.plus_child.as_mut()
                && child.remove(&segments[1..], session_id)
            {
                self.plus_child = None;
            }
        } else if let Some(child) = self.children.get_mut(first)
            && child.remove(&segments[1..], session_id)
        {
            self.children.remove(first);
        }

        self.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
            && self.hash_subscribers.is_empty()
            && self.children.is_empty()
            && self.plus_child.is_none()
    }

    fn match_topic(&self, segments: &[&str], matched: &mut HashSet<String>) {
        // Multi-level wildcard '#' matches current level and any sub-levels
        for sub in &self.hash_subscribers {
            matched.insert(sub.clone());
        }

        if segments.is_empty() {
            for sub in &self.subscribers {
                matched.insert(sub.clone());
            }
            return;
        }

        let first = segments[0];
        let rest = &segments[1..];

        // Exact match child
        if let Some(child) = self.children.get(first) {
            child.match_topic(rest, matched);
        }

        // Single-level wildcard '+' child
        if let Some(child) = self.plus_child.as_ref() {
            child.match_topic(rest, matched);
        }
    }
}

pub fn matches_topic(pattern: &str, topic: &str) -> bool {
    let pattern_segments: Vec<&str> = pattern.split('/').collect();
    let topic_segments: Vec<&str> = topic.split('/').collect();

    fn check(p: &[&str], t: &[&str]) -> bool {
        if p.is_empty() {
            return t.is_empty();
        }
        if p[0] == "#" {
            return true;
        }
        if t.is_empty() {
            return false;
        }
        if p[0] == "+" || p[0] == t[0] {
            return check(&p[1..], &t[1..]);
        }
        false
    }

    check(&pattern_segments, &topic_segments)
}

#[derive(Debug, Default)]
pub struct PubSubProcessor {
    root: TopicNode,
    retained_messages: HashMap<String, Bytes>,
}

impl PubSubProcessor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&mut self, session_id: &str, pattern: &str) -> Vec<(String, Bytes)> {
        let segments: Vec<&str> = pattern.split('/').collect();
        self.root.insert(&segments, session_id);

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
        let segments: Vec<&str> = pattern.split('/').collect();
        self.root.remove(&segments, session_id);
    }

    pub fn publish(&mut self, topic: &str, payload: Bytes, retain: bool) -> HashSet<String> {
        if retain {
            if payload.is_empty() {
                self.retained_messages.remove(topic);
            } else {
                self.retained_messages
                    .insert(topic.to_string(), payload.clone());
            }
        }

        let segments: Vec<&str> = topic.split('/').collect();
        let mut matched_subscribers = HashSet::new();
        self.root.match_topic(&segments, &mut matched_subscribers);
        matched_subscribers
    }

    pub fn get_retained(&self, topic: &str) -> Option<Bytes> {
        self.retained_messages.get(topic).cloned()
    }
}
