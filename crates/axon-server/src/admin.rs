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
    },
    DeleteQueue {
        name: String,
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
            ..
        } => {
            let cmd = MeshCommand::UpsertQueue {
                name,
                queue_type,
                max_messages,
                max_bytes,
                overflow_policy,
                dlq,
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
            let membership = metrics
                .membership_config
                .membership()
                .nodes()
                .map(|(&nid, _)| nid)
                .collect();

            Ok(AdminResponse {
                status: "ok".to_string(),
                message: None,
                cluster_info: Some(ClusterInfo {
                    node_id,
                    leader,
                    membership,
                }),
            })
        }
    }
}
