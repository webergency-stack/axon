use std::collections::BTreeMap;
use webergency_stack_core::codec::{ConfigValue, FromJson, ToJson};
use webergency_stack_core::consensus::Raft;
use webergency_stack_core::error::CodecError;

use axon_mesh::types::{MeshCommand, MeshResponse, MeshTypeConfig};

#[derive(Debug, Clone)]
pub enum AdminRequest {
    CreateQueue {
        name: String,
        queue_type: String,
        max_messages: usize,
        max_bytes: usize,
        overflow_policy: String,
        dlq: Option<String>,
        storage_tier: Option<String>,
        partitions: Option<usize>,
    },
    DeleteQueue {
        name: String,
    },
    ReplayDlq {
        dlq_name: String,
        target_queue: String,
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
    CreateApiKey {
        name: String,
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
    },
    RevokeApiKey {
        id_or_name: String,
        tenant_id: Option<String>,
    },
    CreateUser {
        name: String,
        password: String,
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
    },
    RemoveUser {
        name: String,
        tenant_id: Option<String>,
    },
    ClusterStatus,
}

fn default_all_tenants() -> String {
    "*".to_string()
}

fn default_readonly_role() -> String {
    "readonly".to_string()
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

impl ToJson for AdminRequest {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        match self {
            AdminRequest::CreateQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
                storage_tier,
                partitions,
            } => {
                map.insert("action".to_string(), "create_queue".to_json());
                map.insert("name".to_string(), name.to_json());
                map.insert("queue_type".to_string(), queue_type.to_json());
                map.insert("max_messages".to_string(), max_messages.to_json());
                map.insert("max_bytes".to_string(), max_bytes.to_json());
                map.insert("overflow_policy".to_string(), overflow_policy.to_json());
                map.insert("dlq".to_string(), dlq.to_json());
                map.insert("storage_tier".to_string(), storage_tier.to_json());
                map.insert("partitions".to_string(), partitions.to_json());
            }
            AdminRequest::DeleteQueue { name } => {
                map.insert("action".to_string(), "delete_queue".to_json());
                map.insert("name".to_string(), name.to_json());
            }
            AdminRequest::ReplayDlq {
                dlq_name,
                target_queue,
                limit,
            } => {
                map.insert("action".to_string(), "replay_dlq".to_json());
                map.insert("dlq_name".to_string(), dlq_name.to_json());
                map.insert("target_queue".to_string(), target_queue.to_json());
                map.insert("limit".to_string(), limit.to_json());
            }
            AdminRequest::PurgeQueue { name } => {
                map.insert("action".to_string(), "purge_queue".to_json());
                map.insert("name".to_string(), name.to_json());
            }
            AdminRequest::AddNode { node_id, addr } => {
                map.insert("action".to_string(), "add_node".to_json());
                map.insert("node_id".to_string(), node_id.to_json());
                map.insert("addr".to_string(), addr.to_json());
            }
            AdminRequest::RemoveNode { node_id } => {
                map.insert("action".to_string(), "remove_node".to_json());
                map.insert("node_id".to_string(), node_id.to_json());
            }
            AdminRequest::SetAcl {
                tenant_id,
                role,
                permissions,
                pattern,
            } => {
                map.insert("action".to_string(), "set_acl".to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
                map.insert("role".to_string(), role.to_json());
                map.insert("permissions".to_string(), permissions.to_json());
                map.insert("pattern".to_string(), pattern.to_json());
            }
            AdminRequest::DeleteAcl { role } => {
                map.insert("action".to_string(), "delete_acl".to_json());
                map.insert("role".to_string(), role.to_json());
            }
            AdminRequest::DeleteTenantAcl { tenant_id } => {
                map.insert("action".to_string(), "delete_tenant_acl".to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
            }
            AdminRequest::SetTenantQuotas { tenant_id, quotas } => {
                map.insert("action".to_string(), "set_tenant_quotas".to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
                map.insert("quotas".to_string(), quotas.to_json());
            }
            AdminRequest::CreateApiKey {
                name,
                tenant_id,
                role,
                permissions,
            } => {
                map.insert("action".to_string(), "create_api_key".to_json());
                map.insert("name".to_string(), name.to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
                map.insert("role".to_string(), role.to_json());
                map.insert("permissions".to_string(), permissions.to_json());
            }
            AdminRequest::RevokeApiKey {
                id_or_name,
                tenant_id,
            } => {
                map.insert("action".to_string(), "revoke_api_key".to_json());
                map.insert("id_or_name".to_string(), id_or_name.to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
            }
            AdminRequest::CreateUser {
                name,
                password,
                tenant_id,
                role,
                permissions,
            } => {
                map.insert("action".to_string(), "create_user".to_json());
                map.insert("name".to_string(), name.to_json());
                map.insert("password".to_string(), password.to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
                map.insert("role".to_string(), role.to_json());
                map.insert("permissions".to_string(), permissions.to_json());
            }
            AdminRequest::RemoveUser { name, tenant_id } => {
                map.insert("action".to_string(), "remove_user".to_json());
                map.insert("name".to_string(), name.to_json());
                map.insert("tenant_id".to_string(), tenant_id.to_json());
            }
            AdminRequest::ClusterStatus => {
                map.insert("action".to_string(), "cluster_status".to_json());
            }
        }
        ConfigValue::Object(map)
    }
}

impl FromJson for AdminRequest {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for AdminRequest"))?;
        let action = obj
            .get("action")
            .and_then(|v| v.as_str())
            .ok_or_else(|| CodecError::message("Missing action in AdminRequest"))?;
        match action {
            "create_queue" => Ok(AdminRequest::CreateQueue {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
                queue_type: obj
                    .get("queue_type")
                    .ok_or_else(|| CodecError::message("Missing queue_type"))
                    .and_then(String::from_json)?,
                max_messages: match obj.get("max_messages") {
                    Some(v) if !v.is_null() => usize::from_json(v)?,
                    _ => default_admin_max_messages(),
                },
                max_bytes: match obj.get("max_bytes") {
                    Some(v) if !v.is_null() => usize::from_json(v)?,
                    _ => default_admin_max_bytes(),
                },
                overflow_policy: match obj.get("overflow_policy") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_admin_overflow(),
                },
                dlq: match obj.get("dlq") {
                    Some(v) => Option::<String>::from_json(v)?,
                    None => None,
                },
                storage_tier: match obj.get("storage_tier") {
                    Some(v) => Option::<String>::from_json(v)?,
                    None => None,
                },
                partitions: match obj.get("partitions") {
                    Some(v) => Option::<usize>::from_json(v)?,
                    None => None,
                },
            }),
            "delete_queue" => Ok(AdminRequest::DeleteQueue {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
            }),
            "replay_dlq" => Ok(AdminRequest::ReplayDlq {
                dlq_name: obj
                    .get("dlq_name")
                    .ok_or_else(|| CodecError::message("Missing dlq_name"))
                    .and_then(String::from_json)?,
                target_queue: obj
                    .get("target_queue")
                    .ok_or_else(|| CodecError::message("Missing target_queue"))
                    .and_then(String::from_json)?,
                limit: match obj.get("limit") {
                    Some(v) => Option::<usize>::from_json(v)?,
                    None => None,
                },
            }),
            "purge_queue" => Ok(AdminRequest::PurgeQueue {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
            }),
            "add_node" => Ok(AdminRequest::AddNode {
                node_id: obj
                    .get("node_id")
                    .ok_or_else(|| CodecError::message("Missing node_id"))
                    .and_then(u64::from_json)?,
                addr: obj
                    .get("addr")
                    .ok_or_else(|| CodecError::message("Missing addr"))
                    .and_then(String::from_json)?,
            }),
            "remove_node" => Ok(AdminRequest::RemoveNode {
                node_id: obj
                    .get("node_id")
                    .ok_or_else(|| CodecError::message("Missing node_id"))
                    .and_then(u64::from_json)?,
            }),
            "set_acl" => Ok(AdminRequest::SetAcl {
                tenant_id: match obj.get("tenant_id") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_all_tenants(),
                },
                role: obj
                    .get("role")
                    .ok_or_else(|| CodecError::message("Missing role"))
                    .and_then(String::from_json)?,
                permissions: obj
                    .get("permissions")
                    .ok_or_else(|| CodecError::message("Missing permissions"))
                    .and_then(Vec::<String>::from_json)?,
                pattern: obj
                    .get("pattern")
                    .ok_or_else(|| CodecError::message("Missing pattern"))
                    .and_then(String::from_json)?,
            }),
            "delete_acl" => Ok(AdminRequest::DeleteAcl {
                role: obj
                    .get("role")
                    .ok_or_else(|| CodecError::message("Missing role"))
                    .and_then(String::from_json)?,
            }),
            "delete_tenant_acl" => Ok(AdminRequest::DeleteTenantAcl {
                tenant_id: obj
                    .get("tenant_id")
                    .ok_or_else(|| CodecError::message("Missing tenant_id"))
                    .and_then(String::from_json)?,
            }),
            "set_tenant_quotas" => Ok(AdminRequest::SetTenantQuotas {
                tenant_id: obj
                    .get("tenant_id")
                    .ok_or_else(|| CodecError::message("Missing tenant_id"))
                    .and_then(String::from_json)?,
                quotas: obj
                    .get("quotas")
                    .ok_or_else(|| CodecError::message("Missing quotas"))
                    .and_then(axon_engine::quotas::TenantQuotas::from_json)?,
            }),
            "create_api_key" => Ok(AdminRequest::CreateApiKey {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
                tenant_id: match obj.get("tenant_id") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_all_tenants(),
                },
                role: match obj.get("role") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_readonly_role(),
                },
                permissions: match obj.get("permissions") {
                    Some(v) if !v.is_null() => Vec::<String>::from_json(v)?,
                    _ => Vec::new(),
                },
            }),
            "revoke_api_key" => Ok(AdminRequest::RevokeApiKey {
                id_or_name: obj
                    .get("id_or_name")
                    .ok_or_else(|| CodecError::message("Missing id_or_name"))
                    .and_then(String::from_json)?,
                tenant_id: match obj.get("tenant_id") {
                    Some(v) => Option::<String>::from_json(v)?,
                    None => None,
                },
            }),
            "create_user" => Ok(AdminRequest::CreateUser {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
                password: obj
                    .get("password")
                    .ok_or_else(|| CodecError::message("Missing password"))
                    .and_then(String::from_json)?,
                tenant_id: match obj.get("tenant_id") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_all_tenants(),
                },
                role: match obj.get("role") {
                    Some(v) if !v.is_null() => String::from_json(v)?,
                    _ => default_readonly_role(),
                },
                permissions: match obj.get("permissions") {
                    Some(v) if !v.is_null() => Vec::<String>::from_json(v)?,
                    _ => Vec::new(),
                },
            }),
            "remove_user" => Ok(AdminRequest::RemoveUser {
                name: obj
                    .get("name")
                    .ok_or_else(|| CodecError::message("Missing name"))
                    .and_then(String::from_json)?,
                tenant_id: match obj.get("tenant_id") {
                    Some(v) => Option::<String>::from_json(v)?,
                    None => None,
                },
            }),
            "cluster_status" => Ok(AdminRequest::ClusterStatus),
            other => Err(CodecError::message(format!(
                "Unknown AdminRequest action: {}",
                other
            ))),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct AdminResponse {
    pub status: String,
    pub message: Option<String>,
    pub cluster_info: Option<ClusterInfo>,
    pub api_key: Option<String>,
    pub key_id: Option<String>,
}

impl ToJson for AdminResponse {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("status".to_string(), self.status.to_json());
        if let Some(ref msg) = self.message {
            map.insert("message".to_string(), msg.to_json());
        }
        if let Some(ref info) = self.cluster_info {
            map.insert("cluster_info".to_string(), info.to_json());
        }
        if let Some(ref key) = self.api_key {
            map.insert("api_key".to_string(), key.to_json());
        }
        if let Some(ref kid) = self.key_id {
            map.insert("key_id".to_string(), kid.to_json());
        }
        ConfigValue::Object(map)
    }
}

impl FromJson for AdminResponse {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for AdminResponse"))?;
        Ok(Self {
            status: obj
                .get("status")
                .ok_or_else(|| CodecError::message("Missing status"))
                .and_then(String::from_json)?,
            message: match obj.get("message") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            cluster_info: match obj.get("cluster_info") {
                Some(v) => Option::<ClusterInfo>::from_json(v)?,
                None => None,
            },
            api_key: match obj.get("api_key") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
            key_id: match obj.get("key_id") {
                Some(v) => Option::<String>::from_json(v)?,
                None => None,
            },
        })
    }
}

#[derive(Debug, Clone)]
pub struct ClusterInfo {
    pub node_id: u64,
    pub leader: Option<u64>,
    pub membership: Vec<u64>,
    pub total_shards: usize,
    pub shards: Vec<axon_mesh::ShardPlacement>,
}

fn default_total_shards() -> usize {
    axon_mesh::DEFAULT_CLUSTER_SHARDS
}

impl ToJson for ClusterInfo {
    fn to_json(&self) -> ConfigValue {
        let mut map = BTreeMap::new();
        map.insert("node_id".to_string(), self.node_id.to_json());
        map.insert("leader".to_string(), self.leader.to_json());
        map.insert("membership".to_string(), self.membership.to_json());
        map.insert("total_shards".to_string(), self.total_shards.to_json());
        map.insert("shards".to_string(), self.shards.to_json());
        ConfigValue::Object(map)
    }
}

impl FromJson for ClusterInfo {
    fn from_json(val: &ConfigValue) -> Result<Self, CodecError> {
        let obj = val
            .as_object()
            .ok_or_else(|| CodecError::message("Expected object for ClusterInfo"))?;
        Ok(Self {
            node_id: obj
                .get("node_id")
                .ok_or_else(|| CodecError::message("Missing node_id"))
                .and_then(u64::from_json)?,
            leader: match obj.get("leader") {
                Some(v) => Option::<u64>::from_json(v)?,
                None => None,
            },
            membership: obj
                .get("membership")
                .ok_or_else(|| CodecError::message("Missing membership"))
                .and_then(Vec::<u64>::from_json)?,
            total_shards: match obj.get("total_shards") {
                Some(v) if !v.is_null() => usize::from_json(v)?,
                _ => default_total_shards(),
            },
            shards: match obj.get("shards") {
                Some(v) if !v.is_null() => Vec::<axon_mesh::ShardPlacement>::from_json(v)?,
                _ => Vec::new(),
            },
        })
    }
}

struct AdminWriteResp(MeshResponse);

impl AdminWriteResp {
    fn response(&self) -> &MeshResponse {
        &self.0
    }
}

async fn admin_raft_write(
    raft: &Raft<MeshTypeConfig>,
    cmd: MeshCommand,
) -> Result<AdminWriteResp, String> {
    for attempt in 0..15 {
        match raft.client_write(cmd.clone()).await {
            Ok(resp) => return Ok(AdminWriteResp(resp.response().clone())),
            Err(webergency_stack_core::consensus::error::RaftError::APIError(
                webergency_stack_core::consensus::error::ClientWriteError::ForwardToLeader(f),
            )) => {
                if let Some(ref leader_node) = f.leader_node
                    && let Ok(res) = axon_mesh::network::forward_raft_client_write_tcp(
                        &leader_node.addr,
                        "",
                        cmd.clone(),
                    )
                    .await
                {
                    return Ok(AdminWriteResp(res));
                }
                if attempt < 14 {
                    webergency_stack_core::rt::sleep(std::time::Duration::from_millis(35)).await;
                    continue;
                }
                return Err(format!("ForwardToLeader(leader_id={:?})", f.leader_id));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("Leader unavailable".to_string())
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
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Queue created/updated successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::DeleteQueue { name } => {
            let cmd = MeshCommand::DeleteQueue { name };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Queue deleted successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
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
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Replayed { count } => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!(
                        "Replayed {} messages from {} to {}",
                        count, dlq_name, target_queue
                    )),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::PurgeQueue { name } => {
            let cmd = MeshCommand::PurgeQueue {
                queue_name: name.clone(),
            };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Purged { count } => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("Purged {} messages from queue {}", count, name)),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::AddNode { node_id, addr } => {
            let node = webergency_stack_core::consensus::BasicNode { addr: addr.clone() };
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
                ..Default::default()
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
                ..Default::default()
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
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("ACL updated successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::DeleteAcl { role } => {
            let cmd = MeshCommand::DeleteAcl { role };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("ACL deleted successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::DeleteTenantAcl { tenant_id } => {
            let cmd = MeshCommand::DeleteTenantAcl { tenant_id };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Tenant ACL deleted successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::SetTenantQuotas { tenant_id, quotas } => {
            let cmd = MeshCommand::UpsertTenantQuotas { tenant_id, quotas };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some("Tenant quotas updated successfully".to_string()),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::CreateApiKey {
            name,
            tenant_id,
            role,
            permissions,
        } => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let (raw_token, record) =
                webergency_stack_core::security::auth::rbac::ApiKeyRecord::generate(
                    &name,
                    &tenant_id,
                    &role,
                    Vec::new(),
                    "axon-admin",
                    now_ms,
                    None,
                )
                .map_err(|e| e.to_string())?;
            let token_hash = axon_engine::hash_secret_hex(&raw_token);
            let cmd = MeshCommand::UpsertApiKey {
                id: record.id.clone(),
                name: name.clone(),
                tenant_id,
                role,
                permissions,
                token_hash,
                created_at_ms: now_ms,
            };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("API key '{}' created successfully", name)),
                    api_key: Some(raw_token),
                    key_id: Some(record.id),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    api_key: Some(raw_token),
                    key_id: Some(record.id),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::RevokeApiKey {
            id_or_name,
            tenant_id,
        } => {
            let cmd = MeshCommand::RevokeApiKey {
                id_or_name: id_or_name.clone(),
                tenant_id,
            };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("API key '{}' revoked", id_or_name)),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::CreateUser {
            name,
            password,
            tenant_id,
            role,
            permissions,
        } => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let password_hash = axon_engine::hash_secret_hex(&password);
            let cmd = MeshCommand::UpsertUser {
                name: name.clone(),
                tenant_id,
                role,
                permissions,
                password_hash,
                created_at_ms: now_ms,
            };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("User '{}' created/updated successfully", name)),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
                }),
            }
        }
        AdminRequest::RemoveUser { name, tenant_id } => {
            let cmd = MeshCommand::RemoveUser {
                name: name.clone(),
                tenant_id,
            };
            let resp = admin_raft_write(raft, cmd).await?;
            match resp.response() {
                MeshResponse::Ok => Ok(AdminResponse {
                    status: "ok".to_string(),
                    message: Some(format!("User '{}' removed", name)),
                    ..Default::default()
                }),
                MeshResponse::Error(err) => Err(err.clone()),
                _ => Ok(AdminResponse {
                    status: "ok".to_string(),
                    ..Default::default()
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
                ..Default::default()
            })
        }
    }
}
