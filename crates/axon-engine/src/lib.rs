pub mod acl;
pub mod auth;
pub mod processor;
pub mod quotas;
pub mod router;
pub mod session;

pub use acl::{
    AclEngine, AclRule, AclSnapshot, AxonApiKeyEntry, AxonUserEntry, Permission,
    build_aegis_resource_candidates, hash_secret_hex, is_cross_tenant_aegis_queue,
    normalize_mqtt_filter_to_aegis, permission_to_aegis_action,
};
pub use auth::{AuthError, AuthIdentity, AuthProvider, identity_from_aegis};
pub use processor::{
    AssignedWorkItem, CompetingConsumer, LeaseExpiryOutcome, MultiConsumerProcessor, NackOutcome,
    PubSubProcessor, QueueAssignedWorkItem, SingleConsumerProcessor, StorageTier, StreamPartition,
    StreamRecord, WorkItem,
};
pub use quotas::{QuotaError, QuotaManager, QuotaSnapshot, TenantQuotas};
pub use router::{
    LeaseExpiryBatchResult, QueueConfig, QueueInstance, QueueRouter, QueueRouterError,
    QueueRouterSnapshot, QueueType,
};
pub use session::{Session, SessionError, SessionRegistry, SessionRegistrySnapshot, SessionState};
