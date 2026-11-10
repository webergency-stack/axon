use axon_protocol::json::{CodecError, FromJson, ToJson, Value, json};
use webergency_stack_core::codec::crc32::Hasher;

pub const DEFAULT_CLUSTER_SHARDS: usize = 360;
pub const DEFAULT_STREAM_PARTITIONS: usize = 12;

/// Represents the placement and replication assignment of a single consensus shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardPlacement {
    pub shard_id: usize,
    pub leader_node_id: u64,
    pub replica_node_ids: Vec<u64>,
}

impl ToJson for ShardPlacement {
    fn to_json(&self) -> Value {
        json!({
            "shard_id": self.shard_id,
            "leader_node_id": self.leader_node_id,
            "replica_node_ids": self.replica_node_ids,
        })
    }
}

impl FromJson for ShardPlacement {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            shard_id: val.get_as("shard_id")?,
            leader_node_id: val.get_as("leader_node_id")?,
            replica_node_ids: val.get_as("replica_node_ids")?,
        })
    }
}

/// Shard topology managing the partition shards across cluster membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardTopology {
    pub total_shards: usize,
    pub shards: Vec<ShardPlacement>,
}

impl ToJson for ShardTopology {
    fn to_json(&self) -> Value {
        json!({
            "total_shards": self.total_shards,
            "shards": self.shards,
        })
    }
}

impl FromJson for ShardTopology {
    fn from_json(val: &Value) -> Result<Self, CodecError> {
        Ok(Self {
            total_shards: val.get_as("total_shards")?,
            shards: val.get_as("shards")?,
        })
    }
}

impl ShardTopology {
    /// Builds a deterministic, evenly-balanced shard topology across the given node IDs.
    /// Uses replication factor min(3, nodes.len()).
    pub fn build(node_ids: &[u64], total_shards: usize) -> Self {
        if node_ids.is_empty() {
            return Self {
                total_shards,
                shards: Vec::new(),
            };
        }

        let mut sorted_nodes = node_ids.to_vec();
        sorted_nodes.sort_unstable();

        let num_nodes = sorted_nodes.len();
        let rf = 3.min(num_nodes);

        let mut shards = Vec::with_capacity(total_shards);
        for shard_id in 0..total_shards {
            let leader_idx = shard_id % num_nodes;
            let leader_node_id = sorted_nodes[leader_idx];

            let mut replica_node_ids = Vec::with_capacity(rf);
            for r in 0..rf {
                let replica_idx = (leader_idx + r) % num_nodes;
                replica_node_ids.push(sorted_nodes[replica_idx]);
            }

            shards.push(ShardPlacement {
                shard_id,
                leader_node_id,
                replica_node_ids,
            });
        }

        Self {
            total_shards,
            shards,
        }
    }

    /// Returns all shards where the given node ID is the primary/leader replica.
    pub fn shards_for_node(&self, node_id: u64) -> Vec<&ShardPlacement> {
        self.shards
            .iter()
            .filter(|s| s.leader_node_id == node_id)
            .collect()
    }

    /// Computes the deterministic shard ID for a given key (queue name, partition key, etc.)
    /// using IEEE 802.3 CRC32 modulo total_shards.
    pub fn shard_id_for_key(&self, key: &str) -> usize {
        shard_id_for_key(key, self.total_shards)
    }

    /// Returns the placement for a given shard ID.
    pub fn get_placement(&self, shard_id: usize) -> Option<&ShardPlacement> {
        self.shards.get(shard_id)
    }

    /// Returns the assigned leader node ID for a given routing key.
    pub fn leader_for_key(&self, key: &str) -> Option<u64> {
        let sid = self.shard_id_for_key(key);
        self.get_placement(sid).map(|p| p.leader_node_id)
    }

    /// Returns all shard IDs where the given node ID is the leader.
    pub fn shards_led_by(&self, node_id: u64) -> Vec<usize> {
        self.shards
            .iter()
            .filter(|s| s.leader_node_id == node_id)
            .map(|s| s.shard_id)
            .collect()
    }
}

/// Standalone helper to hash any string key to a shard ID.
pub fn shard_id_for_key(key: &str, total_shards: usize) -> usize {
    if total_shards == 0 {
        return 0;
    }
    let mut hasher = Hasher::new();
    hasher.update(key.as_bytes());
    let hash = hasher.finalize();
    (hash as usize) % total_shards
}

/// Computes the deterministic shard ID for a specific stream partition.
/// Uses CRC32 of "<stream_name>:p<partition_id>" modulo total_shards.
pub fn shard_id_for_partition(
    stream_name: &str,
    partition_id: usize,
    total_shards: usize,
) -> usize {
    let key = format!("{}:p{}", stream_name, partition_id);
    shard_id_for_key(&key, total_shards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_360_shards_across_3_nodes_perfect_balance() {
        let nodes = vec![1, 2, 3];
        let topology = ShardTopology::build(&nodes, DEFAULT_CLUSTER_SHARDS);

        assert_eq!(topology.total_shards, 360);
        assert_eq!(topology.shards.len(), 360);

        let n1_shards = topology.shards_led_by(1);
        let n2_shards = topology.shards_led_by(2);
        let n3_shards = topology.shards_led_by(3);

        // Exactly 120 shards led by each node!
        assert_eq!(n1_shards.len(), 120);
        assert_eq!(n2_shards.len(), 120);
        assert_eq!(n3_shards.len(), 120);

        // All shards have RF = 3
        for s in &topology.shards {
            assert_eq!(s.replica_node_ids.len(), 3);
            assert!(s.replica_node_ids.contains(&1));
            assert!(s.replica_node_ids.contains(&2));
            assert!(s.replica_node_ids.contains(&3));
        }
    }

    #[test]
    fn test_360_shards_across_5_nodes_expansion() {
        let nodes = vec![1, 2, 3, 4, 5];
        let topology = ShardTopology::build(&nodes, 360);

        // Exactly 72 shards led by each node!
        for node_id in 1..=5 {
            let led = topology.shards_led_by(node_id);
            assert_eq!(led.len(), 72);
        }

        // Each shard has RF = 3
        for s in &topology.shards {
            assert_eq!(s.replica_node_ids.len(), 3);
        }
    }

    #[test]
    fn test_360_shards_across_9_nodes_hardware_scale() {
        let nodes = vec![1, 2, 3, 4, 5, 6, 7, 8, 9];
        let topology = ShardTopology::build(&nodes, 360);

        // Exactly 40 shards led by each node!
        for node_id in 1..=9 {
            let led = topology.shards_led_by(node_id);
            assert_eq!(led.len(), 40);
        }

        // Each shard has RF = 3
        for s in &topology.shards {
            assert_eq!(s.replica_node_ids.len(), 3);
        }
    }

    #[test]
    fn test_deterministic_key_hashing() {
        let sid1 = shard_id_for_key("orders.checkout", 360);
        let sid2 = shard_id_for_key("orders.checkout", 360);
        assert_eq!(sid1, sid2);
        assert!(sid1 < 360);
    }

    #[test]
    fn test_stream_12_partitions_hash_across_360_shards() {
        let stream = "events.orders";
        let mut shards = std::collections::HashSet::new();

        for p in 0..DEFAULT_STREAM_PARTITIONS {
            let sid = shard_id_for_partition(stream, p, DEFAULT_CLUSTER_SHARDS);
            assert!(sid < DEFAULT_CLUSTER_SHARDS);
            shards.insert(sid);
        }

        // 12 distinct partitions hash into distinct shards with low collision
        assert!(shards.len() >= 10);
    }
}
