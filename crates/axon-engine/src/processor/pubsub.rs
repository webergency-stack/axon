use std::collections::{HashMap, HashSet};
use webergency_stack_core::codec::{Bytes, ConfigValue as Value, FromJson, ToJson};
use webergency_stack_core::error::CodecError;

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

    fn match_topic<'a>(
        &self,
        mut segments: std::str::Split<'a, char>,
        matched: &mut HashSet<String>,
    ) {
        // Multi-level wildcard '#' matches current level and any sub-levels
        for sub in &self.hash_subscribers {
            matched.insert(sub.clone());
        }

        let Some(first) = segments.next() else {
            for sub in &self.subscribers {
                matched.insert(sub.clone());
            }
            return;
        };

        // Exact match child
        if let Some(child) = self.children.get(first) {
            child.match_topic(segments.clone(), matched);
        }

        // Single-level wildcard '+' child
        if let Some(child) = self.plus_child.as_ref() {
            child.match_topic(segments, matched);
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
                self.retained_messages.insert(topic.to_string(), payload);
            }
        }

        let mut matched_subscribers = HashSet::new();
        self.root
            .match_topic(topic.split('/'), &mut matched_subscribers);
        matched_subscribers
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
