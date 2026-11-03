use openraft::Raft;
use serde::{Deserialize, Serialize};

use axon_mesh::types::{MeshCommand, MeshResponse, MeshTypeConfig};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum AdminRequest {
    CreateQueue {
        name: String,
        queue_type: String,
        #[serde(default = "default_admin_max_messages")]
        max_messages: usize,
        #[serde(default = "default_admin_max_bytes")]
        max_bytes: usize,
        #[serde(default = "default_admin_overflow")]
        overflow_policy: String,
        dlq: Option<String>,
        storage_tier: Option<String>,
        #[serde(default)]
        partitions: Option<usize>,
    },
    DeleteQueue {
        name: String,
    },
    ReplayDlq {
        dlq_name: String,
        target_queue: String,
        #[serde(default)]
        limit: Option<usize>,
    },
    PurgeQueue {
        name: String,
    },
    AddNode {
        node_id: u64,
        addr: String,
    },
    RemoveNode {
        node_id: u64,
    },
    SetAcl {
        #[serde(default = "default_all_tenants")]
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
        pattern: String,
    },
    DeleteAcl {
        role: String,
    },
    DeleteTenantAcl {
        tenant_id: String,
    },
    SetTenantQuotas {
        tenant_id: String,
        quotas: axon_engine::quotas::TenantQuotas,
    },
    ClusterStatus,
}

fn default_all_tenants() -> String {
    "*".to_string()
}

fn default_admin_max_messages() -> usize {
    50000
}

fn default_admin_max_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_admin_overflow() -> String {
    "reject-publish".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminResponse {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_info: Option<ClusterInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterInfo {
    pub node_id: u64,
    pub leader: Option<u64>,
    pub membership: Vec<u64>,
    #[serde(default = "default_total_shards")]
    pub total_shards: usize,
    #[serde(default)]
    pub shards: Vec<axon_mesh::ShardPlacement>,
}

fn default_total_shards() -> usize {
    axon_mesh::DEFAULT_CLUSTER_SHARDS
}

pub async fn handle_admin_request(
    raft: &Raft<MeshTypeConfig>,
    req: AdminRequest,
) -> Result<AdminResponse, String> {
    match req {
        AdminRequest::CreateQueue {
            name,
            queue_type,
            max_messages,
            max_bytes,
            overflow_policy,
            dlq,
            partitions,
            ..
        } => {
            let cmd = MeshCommand::UpsertQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                partitions,
            };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Queue created/updated successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::DeleteQueue { name } => {
            let cmd = MeshCommand::DeleteQueue { name };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Queue deleted successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::ReplayDlq {
            dlq_name,
            target_queue,
            limit,
        } => {
            let cmd = MeshCommand::ReplayDlq {
                dlq_name: dlq_name.clone(),
                target_queue: target_queue.clone(),
                limit: limit.unwrap_or(usize::MAX),
            };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Replayed { count } => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!(
                        "Replayed {} messages from {} to {}",
                        count, dlq_name, target_queue
                    )),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::PurgeQueue { name } => {
            let cmd = MeshCommand::PurgeQueue {
                queue_name: name.clone(),
            };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Purged { count } => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("Purged {} messages from queue {}", count, name)),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::AddNode { node_id, addr } => {
            let node = openraft::BasicNode { addr: addr.clone() };
            let _ = raft
                .add_learner(node_id, node, true)
                .await
                .map_err(|e| e.to_string())?;
            let metrics = raft.metrics().borrow().clone();
            let mut voters: std::collections::BTreeSet<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();
            voters.insert(node_id);
            raft.change_membership(voters, true)
                .await
                .map_err(|e| e.to_string())?;

            let metrics = raft.metrics().borrow().clone();
            let membership: Vec<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();
            let topology =
                axon_mesh::ShardTopology::build(&membership, axon_mesh::DEFAULT_CLUSTER_SHARDS);

            Ok(AdminResponse {
                status: "ok".to_string(),
                message: Some(format!(
                    "Node {} ({}) joined cluster. Shards rebalanced.",
                    node_id, addr
                )),
                cluster_info: Some(ClusterInfo {
                    node_id: metrics.id,
                    leader: metrics.current_leader,
                    membership,
                    total_shards: topology.total_shards,
                    shards: topology.shards,
                }),
            })
        }
        AdminRequest::RemoveNode { node_id } => {
            let metrics = raft.metrics().borrow().clone();
            let mut voters: std::collections::BTreeSet<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();
            voters.remove(&node_id);
            raft.change_membership(voters, false)
                .await
                .map_err(|e| e.to_string())?;

            let metrics = raft.metrics().borrow().clone();
            let membership: Vec<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();
            let topology =
                axon_mesh::ShardTopology::build(&membership, axon_mesh::DEFAULT_CLUSTER_SHARDS);

            Ok(AdminResponse {
                status: "ok".to_string(),
                message: Some(format!(
                    "Node {} removed from cluster. Shards rebalanced.",
                    node_id
                )),
                cluster_info: Some(ClusterInfo {
                    node_id: metrics.id,
                    leader: metrics.current_leader,
                    membership,
                    total_shards: topology.total_shards,
                    shards: topology.shards,
                }),
            })
        }
        AdminRequest::SetAcl {
            tenant_id,
            role,
            permissions,
            pattern,
        } => {
            let cmd = MeshCommand::UpsertAcl {
                tenant_id,
                role,
                permissions,
                pattern,
            };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("ACL updated successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::DeleteAcl { role } => {
            let cmd = MeshCommand::DeleteAcl { role };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("ACL deleted successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::DeleteTenantAcl { tenant_id } => {
            let cmd = MeshCommand::DeleteTenantAcl { tenant_id };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Tenant ACL deleted successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::SetTenantQuotas { tenant_id, quotas } => {
            let cmd = MeshCommand::UpsertTenantQuotas { tenant_id, quotas };
            let resp = raft.client_write(cmd).await.map_err(|e| e.to_string())?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Tenant quotas updated successfully".to_string()),
                    cluster_info: None,
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: None,
                    cluster_info: None,
                }),
            }
        }
        AdminRequest::ClusterStatus => {
            let metrics = raft.metrics().borrow().clone();
            let leader = metrics.current_leader;
            let node_id = metrics.id;
            let membership: Vec<u64> = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();
            let topology =
                axon_mesh::ShardTopology::build(&membership, axon_mesh::DEFAULT_CLUSTER_SHARDS);

            Ok(AdminResponse {
                status: "ok".to_string(),
                message: None,
                cluster_info: Some(ClusterInfo {
                    node_id,
                    leader,
                    membership,
                    total_shards: topology.total_shards,
                    shards: topology.shards,
                }),
            })
        }
    }
}
