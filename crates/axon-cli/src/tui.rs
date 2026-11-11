use std::rc::Rc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use webergency_stack_core::cli::tui::{
    ColumnAlign, ColumnDef, CommandPalette, CommandPaletteModalSpec, ConfirmModalSpec,
    ConfirmResult, ContextMenu, ContextMenuOption, ContextMenuSpec, DataTableRow, DataTableSpec,
    Event, FooterBinding, Form, FormItem, FormKeyResult, FormModel, HelpModalSpec, HelpSection,
    InteractiveHeader, InteractiveLine, KeyCode, KeyModifiers, MenuColor, MenuResult, MouseButton,
    MouseEventKind, PaginatorStyle, PaletteAction, PaletteItem, ScreenSpec, SectionActionButton,
    SectionHeaderSpec, SizeSpec, SortDirection, SplitPaneSpec, TableViewport, ToastLevel,
    ToastMessage, TopTabBarSpec, TouchHit, TouchManager, TuiApplication, TuiTab, UiCanvas, UiNode,
    compute_layout, finalize_row_line, format_bytes, format_first_column,
    handle_click_field_generic, handle_confirm_key, handle_key_form_generic, visible_len,
};
use webergency_stack_core::codec::{ConfigValue, json as json_codec};
use webergency_stack_core::json;

use crate::{
    HttpAttemptError, SimpleClient, StandardOpcode, build_control_plane_client, try_http_json,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AxonView {
    QueuesStreams = 0,
    WorkQueueDlq = 1,
    TenantsQuotas = 2,
    UsersApiKeys = 3,
    ClusterRaft = 4,
}

impl AxonView {
    pub const ALL: [AxonView; 5] = [
        AxonView::QueuesStreams,
        AxonView::WorkQueueDlq,
        AxonView::TenantsQuotas,
        AxonView::UsersApiKeys,
        AxonView::ClusterRaft,
    ];

    pub fn label(self) -> &'static str {
        match self {
            AxonView::QueuesStreams => "1:Queues & Streams",
            AxonView::WorkQueueDlq => "2:Work Queue & DLQ",
            AxonView::TenantsQuotas => "3:Tenants & Quotas",
            AxonView::UsersApiKeys => "4:Users & API Keys",
            AxonView::ClusterRaft => "5:Cluster & Raft",
        }
    }

    pub fn color(self) -> &'static str {
        match self {
            AxonView::QueuesStreams => "\x1b[1;96m",
            AxonView::WorkQueueDlq => "\x1b[1;93m",
            AxonView::TenantsQuotas => "\x1b[1;92m",
            AxonView::UsersApiKeys => "\x1b[1;95m",
            AxonView::ClusterRaft => "\x1b[1;94m",
        }
    }

    pub fn next(self) -> Self {
        match self {
            AxonView::QueuesStreams => AxonView::WorkQueueDlq,
            AxonView::WorkQueueDlq => AxonView::TenantsQuotas,
            AxonView::TenantsQuotas => AxonView::UsersApiKeys,
            AxonView::UsersApiKeys => AxonView::ClusterRaft,
            AxonView::ClusterRaft => AxonView::QueuesStreams,
        }
    }

    pub fn prev(self) -> Self {
        match self {
            AxonView::QueuesStreams => AxonView::ClusterRaft,
            AxonView::WorkQueueDlq => AxonView::QueuesStreams,
            AxonView::TenantsQuotas => AxonView::WorkQueueDlq,
            AxonView::UsersApiKeys => AxonView::TenantsQuotas,
            AxonView::ClusterRaft => AxonView::UsersApiKeys,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AxonAction {
    SwitchView(AxonView),
    Refresh,
    Quit,
    OpenHelp,
    CloseModal,
    OpenCommandPalette,
    StartSearch,
    ClearSearch,
    SelectRow(usize),
    SortColumn(usize),
    OpenCreateQueueForm,
    OpenPublishForm,
    ConfirmDeleteQueue,
    OpenReplayDlqForm,
    ClaimWorkQueueTask,
    OpenSetQuotaForm,
    OpenAddAclForm,
    ConfirmDeleteTenantAcl,
    OpenCreateApiKeyForm,
    OpenCreateUserForm,
    ConfirmRevokeSelectedIdentity,
    OpenBrokerSettingsForm,
    ConfirmYes,
    ConfirmNo,
    FormFieldClick(usize, usize),
    FormDropdownSelect(usize),
    FormSubmit,
    FormCancel,
    ContextMenuSelect(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActiveFormKind {
    CreateQueue,
    PublishMessage,
    ReplayDlq,
    SetQuota,
    AddAclRule,
    CreateApiKey,
    CreateUser,
    BrokerSettings,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmKind {
    DeleteQueue(String),
    DeleteTenantAcl(String),
    RevokeApiKey(String),
    RemoveUser(String),
}

#[derive(Clone)]
pub enum ActiveModal {
    Help,
    CommandPalette(CommandPalette<AxonAction>),
    Confirm {
        kind: ConfirmKind,
        title: String,
        target: String,
        prompt: String,
        yes_selected: bool,
    },
    Form {
        kind: ActiveFormKind,
        form: Form,
    },
}

#[derive(Debug, Clone, Default)]
pub struct QueueSummary {
    pub name: String,
    pub queue_type: String,
    pub messages: usize,
    pub partitions: Option<usize>,
    pub dlq: Option<String>,
    pub overflow: String,
}

#[derive(Debug, Clone, Default)]
pub struct TenantSummary {
    pub tenant_id: String,
    pub max_queues: usize,
    pub max_connections: usize,
    pub max_publish_rate_bps: u64,
    pub max_storage_bytes: usize,
    pub storage_used_bytes: usize,
    pub max_inflight_leases: usize,
}

#[derive(Debug, Clone, Default)]
pub struct AclRuleSummary {
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<String>,
    pub pattern: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentityKind {
    User,
    ApiKey,
}

impl IdentityKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            IdentityKind::User => "USER",
            IdentityKind::ApiKey => "API_KEY",
        }
    }
}

#[derive(Debug, Clone)]
pub struct IdentityEntry {
    pub kind: IdentityKind,
    pub id: String,
    pub name: String,
    pub tenant_id: String,
    pub role: String,
    pub permissions: Vec<String>,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ShardSummary {
    pub shard_id: usize,
    pub leader_node_id: u64,
    pub replica_node_ids: Vec<u64>,
}

#[derive(Debug, Clone)]
pub struct BrokerSnapshot {
    pub connected: bool,
    pub status_message: String,
    pub healthz: String,
    pub readyz: String,
    pub node_id: u64,
    pub leader_id: Option<u64>,
    pub membership: Vec<u64>,
    pub total_shards: usize,
    pub shards: Vec<ShardSummary>,
    pub queues: Vec<QueueSummary>,
    pub tenants: Vec<TenantSummary>,
    pub acl_rules: Vec<AclRuleSummary>,
    pub identities: Vec<IdentityEntry>,
}

impl Default for BrokerSnapshot {
    fn default() -> Self {
        Self {
            connected: false,
            status_message: "Connecting to broker...".to_string(),
            healthz: "PENDING".to_string(),
            readyz: "PENDING".to_string(),
            node_id: 1,
            leader_id: None,
            membership: Vec::new(),
            total_shards: 360,
            shards: Vec::new(),
            queues: Vec::new(),
            tenants: Vec::new(),
            acl_rules: Vec::new(),
            identities: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum WorkerCommand {
    Refresh,
    UpdateConfig {
        server: String,
        http_server: String,
        token: String,
        tenant: Option<String>,
    },
    CreateQueue {
        name: String,
        queue_type: String,
        max_messages: usize,
        overflow_policy: String,
        dlq: Option<String>,
        partitions: Option<usize>,
    },
    DeleteQueue {
        name: String,
    },
    PublishMessage {
        queue: String,
        topic: String,
        payload: String,
        retain: bool,
    },
    ReplayDlq {
        dlq_queue: String,
        target_queue: String,
    },
    ClaimTask {
        queue: String,
        auto_ack: bool,
    },
    SetTenantQuota {
        tenant_id: String,
        max_queues: usize,
        max_connections: usize,
        max_rate_bps: u64,
    },
    AddAclRule {
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
        pattern: String,
    },
    DeleteTenantAcl {
        tenant_id: String,
    },
    CreateApiKey {
        name: String,
        tenant_id: String,
        role: String,
        permissions: Vec<String>,
    },
    RevokeApiKey {
        id_or_name: String,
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
    },
}

#[derive(Debug, Clone)]
pub enum WorkerEvent {
    Snapshot(Box<BrokerSnapshot>),
    ActionResult {
        success: bool,
        message: String,
        created_token: Option<String>,
        claimed_task: Option<String>,
    },
}

pub struct AxonTuiApp {
    pub server: String,
    pub http_server: String,
    pub token: String,
    pub tenant: Option<String>,
    pub tls_insecure: bool,
    pub ca_cert: Option<String>,
    pub view: AxonView,
    pub snapshot: BrokerSnapshot,
    pub queues_vp: TableViewport,
    pub work_dlq_vp: TableViewport,
    pub tenants_vp: TableViewport,
    pub identities_vp: TableViewport,
    pub shards_vp: TableViewport,
    pub search_active: bool,
    pub search_query: String,
    pub modal: Option<ActiveModal>,
    pub context_menu: Option<ContextMenu<usize>>,
    pub context_menu_actions: Vec<AxonAction>,
    pub toast: Option<ToastMessage>,
    pub last_created_api_key: Option<String>,
    pub recent_work_events: Vec<String>,
    pub touch_mgr: TouchManager<AxonAction>,
    pub cmd_tx: Option<mpsc::Sender<WorkerCommand>>,
    pub width: u16,
    pub height: u16,
    pub force_redraw: bool,
    pub tick_count: u64,
    last_poll: Instant,
}

impl AxonTuiApp {
    pub fn new(
        server: String,
        http_server: String,
        token: String,
        tenant: Option<String>,
        cmd_tx: Option<mpsc::Sender<WorkerCommand>>,
    ) -> Self {
        Self {
            server,
            http_server,
            token,
            tenant,
            tls_insecure: false,
            ca_cert: None,
            view: AxonView::QueuesStreams,
            snapshot: BrokerSnapshot::default(),
            queues_vp: TableViewport::new(),
            work_dlq_vp: TableViewport::new(),
            tenants_vp: TableViewport::new(),
            identities_vp: TableViewport::new(),
            shards_vp: TableViewport::new(),
            search_active: false,
            search_query: String::new(),
            modal: None,
            context_menu: None,
            context_menu_actions: Vec::new(),
            toast: Some(ToastMessage::new(
                "Press ? for shortcuts or Ctrl+P for Command Palette",
                ToastLevel::Info,
                Duration::from_secs(6),
            )),
            last_created_api_key: None,
            recent_work_events: Vec::new(),
            touch_mgr: TouchManager::new(),
            cmd_tx,
            width: 120,
            height: 36,
            force_redraw: true,
            tick_count: 0,
            last_poll: Instant::now(),
        }
    }

    pub fn spawn(
        server: String,
        http_server: String,
        token: String,
        tenant: Option<String>,
        tls_insecure: bool,
        ca_cert: Option<String>,
    ) -> (Self, mpsc::Receiver<WorkerEvent>) {
        let (cmd_tx, cmd_rx) = mpsc::channel::<WorkerCommand>();
        let (ev_tx, ev_rx) = mpsc::channel::<WorkerEvent>();

        let worker_cfg = WorkerEndpointConfig {
            server: server.clone(),
            http_server: http_server.clone(),
            token: token.clone(),
            tenant: tenant.clone(),
            tls_insecure,
            ca_cert: ca_cert.clone(),
        };

        thread::spawn(move || {
            worker_loop(worker_cfg, cmd_rx, ev_tx);
        });

        let _ = cmd_tx.send(WorkerCommand::Refresh);
        let mut app = Self::new(server, http_server, token, tenant, Some(cmd_tx));
        app.tls_insecure = tls_insecure;
        app.ca_cert = ca_cert;
        (app, ev_rx)
    }

    fn send_worker(&self, cmd: WorkerCommand) {
        if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(cmd);
        }
    }

    pub fn set_toast(&mut self, text: impl Into<String>, level: ToastLevel) {
        self.toast = Some(ToastMessage::new(text, level, Duration::from_secs(5)));
    }

    fn visible_table_rows(&self) -> usize {
        (self.height as usize).saturating_sub(6).max(3)
    }

    fn active_viewport_mut(&mut self) -> &mut TableViewport {
        match self.view {
            AxonView::QueuesStreams => &mut self.queues_vp,
            AxonView::WorkQueueDlq => &mut self.work_dlq_vp,
            AxonView::TenantsQuotas => &mut self.tenants_vp,
            AxonView::UsersApiKeys => &mut self.identities_vp,
            AxonView::ClusterRaft => &mut self.shards_vp,
        }
    }

    fn active_item_count(&self) -> usize {
        match self.view {
            AxonView::QueuesStreams => self.filtered_queues().len(),
            AxonView::WorkQueueDlq => self.filtered_work_dlq_queues().len(),
            AxonView::TenantsQuotas => self.filtered_tenants().len(),
            AxonView::UsersApiKeys => self.filtered_identities().len(),
            AxonView::ClusterRaft => self.filtered_shards().len(),
        }
    }

    pub fn filtered_queues(&self) -> Vec<QueueSummary> {
        let q = self.search_query.trim().to_ascii_lowercase();
        let mut items: Vec<QueueSummary> = self
            .snapshot
            .queues
            .iter()
            .filter(|item| {
                q.is_empty()
                    || item.name.to_ascii_lowercase().contains(&q)
                    || item.queue_type.to_ascii_lowercase().contains(&q)
                    || item
                        .dlq
                        .as_deref()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .contains(&q)
            })
            .cloned()
            .collect();

        if let Some(col) = self.queues_vp.sort_col {
            items.sort_by(|a, b| {
                let ord = match col {
                    0 => a.name.cmp(&b.name),
                    1 => a.queue_type.cmp(&b.queue_type),
                    2 => a.messages.cmp(&b.messages),
                    3 => a.partitions.unwrap_or(0).cmp(&b.partitions.unwrap_or(0)),
                    4 => a
                        .dlq
                        .as_deref()
                        .unwrap_or("")
                        .cmp(b.dlq.as_deref().unwrap_or("")),
                    _ => a.overflow.cmp(&b.overflow),
                };
                if self.queues_vp.sort_dir == SortDirection::Desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        items
    }

    pub fn filtered_work_dlq_queues(&self) -> Vec<QueueSummary> {
        let q = self.search_query.trim().to_ascii_lowercase();
        let mut items: Vec<QueueSummary> = self
            .snapshot
            .queues
            .iter()
            .filter(|item| {
                let is_work_or_dlq = item.queue_type.contains("work")
                    || item.name.to_ascii_lowercase().contains("dlq")
                    || item.dlq.is_some();
                let matches_query = q.is_empty()
                    || item.name.to_ascii_lowercase().contains(&q)
                    || item.queue_type.to_ascii_lowercase().contains(&q);
                (is_work_or_dlq || self.snapshot.queues.len() <= 8) && matches_query
            })
            .cloned()
            .collect();

        if let Some(col) = self.work_dlq_vp.sort_col {
            items.sort_by(|a, b| {
                let ord = match col {
                    0 => a.name.cmp(&b.name),
                    1 => a.queue_type.cmp(&b.queue_type),
                    2 => a.messages.cmp(&b.messages),
                    _ => a
                        .dlq
                        .as_deref()
                        .unwrap_or("")
                        .cmp(b.dlq.as_deref().unwrap_or("")),
                };
                if self.work_dlq_vp.sort_dir == SortDirection::Desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        items
    }

    pub fn filtered_tenants(&self) -> Vec<TenantSummary> {
        let q = self.search_query.trim().to_ascii_lowercase();
        let mut items: Vec<TenantSummary> = self
            .snapshot
            .tenants
            .iter()
            .filter(|t| q.is_empty() || t.tenant_id.to_ascii_lowercase().contains(&q))
            .cloned()
            .collect();

        if let Some(col) = self.tenants_vp.sort_col {
            items.sort_by(|a, b| {
                let ord = match col {
                    0 => a.tenant_id.cmp(&b.tenant_id),
                    1 => a.max_queues.cmp(&b.max_queues),
                    2 => a.max_connections.cmp(&b.max_connections),
                    3 => a.max_publish_rate_bps.cmp(&b.max_publish_rate_bps),
                    _ => a.storage_used_bytes.cmp(&b.storage_used_bytes),
                };
                if self.tenants_vp.sort_dir == SortDirection::Desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        items
    }

    pub fn filtered_identities(&self) -> Vec<IdentityEntry> {
        let q = self.search_query.trim().to_ascii_lowercase();
        let mut items: Vec<IdentityEntry> = self
            .snapshot
            .identities
            .iter()
            .filter(|id| {
                q.is_empty()
                    || id.name.to_ascii_lowercase().contains(&q)
                    || id.tenant_id.to_ascii_lowercase().contains(&q)
                    || id.role.to_ascii_lowercase().contains(&q)
            })
            .cloned()
            .collect();

        if let Some(col) = self.identities_vp.sort_col {
            items.sort_by(|a, b| {
                let ord = match col {
                    0 => a.kind.as_str().cmp(b.kind.as_str()),
                    1 => a.name.cmp(&b.name),
                    2 => a.tenant_id.cmp(&b.tenant_id),
                    _ => a.role.cmp(&b.role),
                };
                if self.identities_vp.sort_dir == SortDirection::Desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        items
    }

    pub fn filtered_shards(&self) -> Vec<ShardSummary> {
        let q = self.search_query.trim().to_ascii_lowercase();
        let mut items: Vec<ShardSummary> = self
            .snapshot
            .shards
            .iter()
            .filter(|s| {
                q.is_empty()
                    || s.shard_id.to_string().contains(&q)
                    || s.leader_node_id.to_string().contains(&q)
            })
            .cloned()
            .collect();

        if let Some(col) = self.shards_vp.sort_col {
            items.sort_by(|a, b| {
                let ord = match col {
                    0 => a.shard_id.cmp(&b.shard_id),
                    1 => a.leader_node_id.cmp(&b.leader_node_id),
                    _ => a.replica_node_ids.len().cmp(&b.replica_node_ids.len()),
                };
                if self.shards_vp.sort_dir == SortDirection::Desc {
                    ord.reverse()
                } else {
                    ord
                }
            });
        }
        items
    }

    pub fn build_command_palette(&self) -> CommandPalette<AxonAction> {
        let items = vec![
            PaletteItem::new(
                "View",
                "Switch to Queues & Streams",
                Some("1"),
                AxonAction::SwitchView(AxonView::QueuesStreams),
            ),
            PaletteItem::new(
                "View",
                "Switch to Work Queue & DLQ",
                Some("2"),
                AxonAction::SwitchView(AxonView::WorkQueueDlq),
            ),
            PaletteItem::new(
                "View",
                "Switch to Tenants & Quotas",
                Some("3"),
                AxonAction::SwitchView(AxonView::TenantsQuotas),
            ),
            PaletteItem::new(
                "View",
                "Switch to Users & API Keys",
                Some("4"),
                AxonAction::SwitchView(AxonView::UsersApiKeys),
            ),
            PaletteItem::new(
                "View",
                "Switch to Cluster & Raft",
                Some("5"),
                AxonAction::SwitchView(AxonView::ClusterRaft),
            ),
            PaletteItem::new(
                "Queue",
                "Create Queue / Stream",
                Some("n"),
                AxonAction::OpenCreateQueueForm,
            ),
            PaletteItem::new(
                "Queue",
                "Publish Message to Queue",
                Some("p"),
                AxonAction::OpenPublishForm,
            ),
            PaletteItem::new(
                "Queue",
                "Delete Selected Queue",
                Some("d"),
                AxonAction::ConfirmDeleteQueue,
            ),
            PaletteItem::new(
                "DLQ",
                "Replay Dead-Letter Queue",
                Some("r"),
                AxonAction::OpenReplayDlqForm,
            ),
            PaletteItem::new(
                "WorkQueue",
                "Claim Task from Work Queue",
                Some("c"),
                AxonAction::ClaimWorkQueueTask,
            ),
            PaletteItem::new(
                "Tenant",
                "Set Tenant Quotas",
                Some("q"),
                AxonAction::OpenSetQuotaForm,
            ),
            PaletteItem::new(
                "Tenant",
                "Add Tenant ACL Rule",
                Some("a"),
                AxonAction::OpenAddAclForm,
            ),
            PaletteItem::new(
                "Identity",
                "Create Scoped API Key",
                Some("k"),
                AxonAction::OpenCreateApiKeyForm,
            ),
            PaletteItem::new(
                "Identity",
                "Create Broker User",
                Some("u"),
                AxonAction::OpenCreateUserForm,
            ),
            PaletteItem::new(
                "Cluster",
                "Configure Broker Connection Settings",
                Some("s"),
                AxonAction::OpenBrokerSettingsForm,
            ),
            PaletteItem::new(
                "System",
                "Refresh Broker State",
                Some("R"),
                AxonAction::Refresh,
            ),
            PaletteItem::new(
                "System",
                "Keyboard Shortcuts Help",
                Some("?"),
                AxonAction::OpenHelp,
            ),
        ];
        CommandPalette::new("Axon Command Palette", items)
    }

    pub fn execute_action(&mut self, action: AxonAction) -> bool {
        self.context_menu = None;
        match action {
            AxonAction::Quit => return true,
            AxonAction::SwitchView(v) => {
                self.view = v;
                self.force_redraw = true;
            }
            AxonAction::Refresh => {
                self.set_toast("Refreshing broker state...", ToastLevel::Info);
                self.send_worker(WorkerCommand::Refresh);
            }
            AxonAction::OpenHelp => {
                self.modal = Some(ActiveModal::Help);
            }
            AxonAction::CloseModal | AxonAction::FormCancel | AxonAction::ConfirmNo => {
                self.modal = None;
            }
            AxonAction::OpenCommandPalette => {
                self.modal = Some(ActiveModal::CommandPalette(self.build_command_palette()));
            }
            AxonAction::StartSearch => {
                self.search_active = true;
            }
            AxonAction::ClearSearch => {
                self.search_active = false;
                self.search_query.clear();
            }
            AxonAction::SelectRow(idx) => {
                let total = self.active_item_count();
                let vis = self.visible_table_rows();
                let vp = self.active_viewport_mut();
                vp.selected_idx = idx;
                vp.clamp(total, vis);
            }
            AxonAction::SortColumn(col) => {
                let vp = self.active_viewport_mut();
                vp.toggle_sort(col);
            }
            AxonAction::OpenCreateQueueForm => {
                let form = Form::new(
                    "Create Queue or Stream",
                    vec![
                        FormItem::input("name", "Queue Name", "orders.events", true),
                        FormItem::select(
                            "queue_type",
                            "Queue Type",
                            vec![
                                "pubsub".to_string(),
                                "work_queue".to_string(),
                                "multi_consumer".to_string(),
                            ],
                            "pubsub",
                        ),
                        FormItem::input("max_messages", "Max Messages", "100000", true)
                            .with_validator(validate_positive_usize),
                        FormItem::select(
                            "overflow_policy",
                            "Overflow Policy",
                            vec!["drop-oldest".to_string(), "reject-publish".to_string()],
                            "drop-oldest",
                        ),
                        FormItem::input("dlq", "Dead-Letter Queue", "", false),
                        FormItem::input("partitions", "Partitions", "4", false),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::CreateQueue,
                    form,
                });
            }
            AxonAction::OpenPublishForm => {
                let default_q = self
                    .filtered_queues()
                    .get(self.queues_vp.selected_idx)
                    .map(|q| q.name.clone())
                    .unwrap_or_else(|| "default.queue".to_string());
                let form = Form::new(
                    "Publish Message / Enqueue Job",
                    vec![
                        FormItem::input("queue", "Target Queue", default_q, true),
                        FormItem::input("topic", "Topic / Key", "events.created", false),
                        FormItem::input("payload", "Payload", "{\"hello\":\"axon\"}", true),
                        FormItem::select(
                            "retain",
                            "Retain on Topic",
                            vec!["false".to_string(), "true".to_string()],
                            "false",
                        ),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::PublishMessage,
                    form,
                });
            }
            AxonAction::ConfirmDeleteQueue => {
                let target = match self.view {
                    AxonView::WorkQueueDlq => self
                        .filtered_work_dlq_queues()
                        .get(self.work_dlq_vp.selected_idx)
                        .map(|q| q.name.clone()),
                    _ => self
                        .filtered_queues()
                        .get(self.queues_vp.selected_idx)
                        .map(|q| q.name.clone()),
                };
                if let Some(q_name) = target {
                    self.modal = Some(ActiveModal::Confirm {
                        kind: ConfirmKind::DeleteQueue(q_name.clone()),
                        title: "Delete Queue".to_string(),
                        target: q_name,
                        prompt: "Permanently delete this queue and all buffered messages?"
                            .to_string(),
                        yes_selected: false,
                    });
                } else {
                    self.set_toast("No queue selected to delete", ToastLevel::Warning);
                }
            }
            AxonAction::OpenReplayDlqForm => {
                let selected_q = self
                    .filtered_work_dlq_queues()
                    .get(self.work_dlq_vp.selected_idx)
                    .cloned()
                    .or_else(|| {
                        self.filtered_queues()
                            .get(self.queues_vp.selected_idx)
                            .cloned()
                    });
                let default_dlq = selected_q
                    .as_ref()
                    .and_then(|q| q.dlq.clone())
                    .or_else(|| selected_q.as_ref().map(|q| q.name.clone()))
                    .unwrap_or_else(|| "orders.dlq".to_string());
                let default_target = selected_q
                    .as_ref()
                    .map(|q| q.name.clone())
                    .unwrap_or_else(|| "orders.jobs".to_string());
                let form = Form::new(
                    "Replay Dead-Letter Queue",
                    vec![
                        FormItem::input("dlq_queue", "DLQ Source", default_dlq, true),
                        FormItem::input("target_queue", "Target Queue", default_target, true),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::ReplayDlq,
                    form,
                });
            }
            AxonAction::ClaimWorkQueueTask => {
                let queue = self
                    .filtered_work_dlq_queues()
                    .get(self.work_dlq_vp.selected_idx)
                    .map(|q| q.name.clone())
                    .or_else(|| {
                        self.filtered_queues()
                            .get(self.queues_vp.selected_idx)
                            .map(|q| q.name.clone())
                    })
                    .unwrap_or_else(|| "jobs".to_string());
                self.set_toast(
                    format!("Claiming next task from '{}'...", queue),
                    ToastLevel::Info,
                );
                self.send_worker(WorkerCommand::ClaimTask {
                    queue,
                    auto_ack: true,
                });
            }
            AxonAction::OpenSetQuotaForm => {
                let selected_t = self
                    .filtered_tenants()
                    .get(self.tenants_vp.selected_idx)
                    .cloned();
                let tenant_id = selected_t
                    .as_ref()
                    .map(|t| t.tenant_id.clone())
                    .unwrap_or_else(|| "default".to_string());
                let max_q = selected_t
                    .as_ref()
                    .map(|t| t.max_queues.to_string())
                    .unwrap_or_else(|| "1000".to_string());
                let max_conn = selected_t
                    .as_ref()
                    .map(|t| t.max_connections.to_string())
                    .unwrap_or_else(|| "100".to_string());
                let max_rate = selected_t
                    .as_ref()
                    .map(|t| t.max_publish_rate_bps.to_string())
                    .unwrap_or_else(|| "10485760".to_string());

                let form = Form::new(
                    "Set Tenant Quotas",
                    vec![
                        FormItem::input("tenant_id", "Tenant ID", tenant_id, true),
                        FormItem::input("max_queues", "Max Queues", max_q, true)
                            .with_validator(validate_positive_usize),
                        FormItem::input("max_connections", "Max Connections", max_conn, true)
                            .with_validator(validate_positive_usize),
                        FormItem::input("max_rate", "Max Rate (B/s)", max_rate, true)
                            .with_validator(validate_positive_usize),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::SetQuota,
                    form,
                });
            }
            AxonAction::OpenAddAclForm => {
                let default_tenant = self
                    .filtered_tenants()
                    .get(self.tenants_vp.selected_idx)
                    .map(|t| t.tenant_id.clone())
                    .unwrap_or_else(|| "default".to_string());
                let form = Form::new(
                    "Add Tenant ACL Rule",
                    vec![
                        FormItem::input("tenant_id", "Tenant ID", default_tenant, true),
                        FormItem::input("role", "Role Name", "developer", true),
                        FormItem::input(
                            "permissions",
                            "Permissions",
                            "publish,consume,state:read",
                            true,
                        ),
                        FormItem::input("pattern", "Queue Pattern", "*", true),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::AddAclRule,
                    form,
                });
            }
            AxonAction::ConfirmDeleteTenantAcl => {
                if let Some(t) = self.filtered_tenants().get(self.tenants_vp.selected_idx) {
                    self.modal = Some(ActiveModal::Confirm {
                        kind: ConfirmKind::DeleteTenantAcl(t.tenant_id.clone()),
                        title: "Delete Tenant ACLs".to_string(),
                        target: t.tenant_id.clone(),
                        prompt: "Delete all ACL rules scoped to this tenant?".to_string(),
                        yes_selected: false,
                    });
                } else {
                    self.set_toast("No tenant selected", ToastLevel::Warning);
                }
            }
            AxonAction::OpenCreateApiKeyForm => {
                let form = Form::new(
                    "Create Scoped API Key",
                    vec![
                        FormItem::input("name", "Key Name", "ci-publisher", true),
                        FormItem::input(
                            "tenant_id",
                            "Tenant ID",
                            self.tenant.clone().unwrap_or_else(|| "default".to_string()),
                            true,
                        ),
                        FormItem::select(
                            "role",
                            "Role",
                            vec![
                                "readonly".to_string(),
                                "publisher".to_string(),
                                "consumer".to_string(),
                                "admin".to_string(),
                            ],
                            "readonly",
                        ),
                        FormItem::input(
                            "permissions",
                            "Permissions",
                            "publish,consume,state:read",
                            false,
                        ),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::CreateApiKey,
                    form,
                });
            }
            AxonAction::OpenCreateUserForm => {
                let form = Form::new(
                    "Create Broker User",
                    vec![
                        FormItem::input("username", "Username", "alice", true),
                        FormItem::password("password", "Password", "", true),
                        FormItem::input(
                            "tenant_id",
                            "Tenant ID",
                            self.tenant.clone().unwrap_or_else(|| "default".to_string()),
                            true,
                        ),
                        FormItem::select(
                            "role",
                            "Role",
                            vec![
                                "readonly".to_string(),
                                "developer".to_string(),
                                "admin".to_string(),
                            ],
                            "readonly",
                        ),
                        FormItem::input(
                            "permissions",
                            "Permissions",
                            "publish,consume,state:read",
                            false,
                        ),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::CreateUser,
                    form,
                });
            }
            AxonAction::ConfirmRevokeSelectedIdentity => {
                if let Some(entry) = self
                    .filtered_identities()
                    .get(self.identities_vp.selected_idx)
                {
                    match entry.kind {
                        IdentityKind::ApiKey => {
                            let target = if entry.id.is_empty() {
                                entry.name.clone()
                            } else {
                                entry.id.clone()
                            };
                            self.modal = Some(ActiveModal::Confirm {
                                kind: ConfirmKind::RevokeApiKey(target.clone()),
                                title: "Revoke API Key".to_string(),
                                target: format!("{} ({})", entry.name, target),
                                prompt: "Immediately revoke this API key?".to_string(),
                                yes_selected: false,
                            });
                        }
                        IdentityKind::User => {
                            self.modal = Some(ActiveModal::Confirm {
                                kind: ConfirmKind::RemoveUser(entry.name.clone()),
                                title: "Remove User".to_string(),
                                target: entry.name.clone(),
                                prompt: "Permanently remove this broker user?".to_string(),
                                yes_selected: false,
                            });
                        }
                    }
                } else {
                    self.set_toast("No user or API key selected", ToastLevel::Warning);
                }
            }
            AxonAction::OpenBrokerSettingsForm => {
                let form = Form::new(
                    "Broker Connection Settings",
                    vec![
                        FormItem::input("server", "TCP Address", self.server.clone(), true),
                        FormItem::input(
                            "http_server",
                            "HTTP Address",
                            self.http_server.clone(),
                            true,
                        ),
                        FormItem::password("token", "Auth Token", self.token.clone(), true),
                        FormItem::input(
                            "tenant",
                            "Tenant Scope",
                            self.tenant.clone().unwrap_or_default(),
                            false,
                        ),
                    ],
                );
                self.modal = Some(ActiveModal::Form {
                    kind: ActiveFormKind::BrokerSettings,
                    form,
                });
            }
            AxonAction::ConfirmYes => {
                if let Some(ActiveModal::Confirm { kind, .. }) = self.modal.take() {
                    match kind {
                        ConfirmKind::DeleteQueue(name) => {
                            self.send_worker(WorkerCommand::DeleteQueue { name });
                        }
                        ConfirmKind::DeleteTenantAcl(tenant_id) => {
                            self.send_worker(WorkerCommand::DeleteTenantAcl { tenant_id });
                        }
                        ConfirmKind::RevokeApiKey(id_or_name) => {
                            self.send_worker(WorkerCommand::RevokeApiKey { id_or_name });
                        }
                        ConfirmKind::RemoveUser(name) => {
                            self.send_worker(WorkerCommand::RemoveUser { name });
                        }
                    }
                }
            }
            AxonAction::FormFieldClick(field_idx, start_x) => {
                if let Some(ActiveModal::Form { ref mut form, .. }) = self.modal {
                    handle_click_field_generic(form, field_idx, 38, start_x + 2, start_x);
                }
            }
            AxonAction::FormDropdownSelect(opt_idx) => {
                if let Some(ActiveModal::Form { ref mut form, .. }) = self.modal
                    && let Some(select) = form.open_dropdown()
                {
                    select.selected_idx = opt_idx.min(select.options.len().saturating_sub(1));
                    select.active_idx = select.selected_idx;
                    select.is_open = false;
                }
            }
            AxonAction::FormSubmit => {
                self.submit_active_form();
            }
            AxonAction::ContextMenuSelect(idx) => {
                if let Some(act) = self.context_menu_actions.get(idx).cloned() {
                    return self.execute_action(act);
                }
            }
        }
        false
    }

    fn submit_active_form(&mut self) {
        let Some(ActiveModal::Form {
            ref kind,
            ref mut form,
        }) = self.modal
        else {
            return;
        };

        if !form.validate() {
            return;
        }

        let kind = kind.clone();
        let form = form.clone();
        self.modal = None;

        match kind {
            ActiveFormKind::CreateQueue => {
                let name = form.get_value("name").unwrap_or_default();
                let queue_type = form
                    .get_value("queue_type")
                    .unwrap_or_else(|| "pubsub".to_string());
                let max_messages = form
                    .get_value("max_messages")
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    .unwrap_or(100_000);
                let overflow_policy = form
                    .get_value("overflow_policy")
                    .unwrap_or_else(|| "drop-oldest".to_string());
                let dlq = form
                    .get_value("dlq")
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let partitions = form
                    .get_value("partitions")
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    .filter(|&n| n > 0);

                self.send_worker(WorkerCommand::CreateQueue {
                    name,
                    queue_type,
                    max_messages,
                    overflow_policy,
                    dlq,
                    partitions,
                });
            }
            ActiveFormKind::PublishMessage => {
                let queue = form.get_value("queue").unwrap_or_default();
                let topic = form.get_value("topic").unwrap_or_default();
                let payload = form.get_value("payload").unwrap_or_default();
                let retain = form.get_value("retain").as_deref() == Some("true");
                self.send_worker(WorkerCommand::PublishMessage {
                    queue,
                    topic,
                    payload,
                    retain,
                });
            }
            ActiveFormKind::ReplayDlq => {
                let dlq_queue = form.get_value("dlq_queue").unwrap_or_default();
                let target_queue = form.get_value("target_queue").unwrap_or_default();
                self.send_worker(WorkerCommand::ReplayDlq {
                    dlq_queue,
                    target_queue,
                });
            }
            ActiveFormKind::SetQuota => {
                let tenant_id = form.get_value("tenant_id").unwrap_or_default();
                let max_queues = form
                    .get_value("max_queues")
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    .unwrap_or(1000);
                let max_connections = form
                    .get_value("max_connections")
                    .and_then(|s| s.trim().parse::<usize>().ok())
                    .unwrap_or(100);
                let max_rate_bps = form
                    .get_value("max_rate")
                    .and_then(|s| s.trim().parse::<u64>().ok())
                    .unwrap_or(10_485_760);
                self.send_worker(WorkerCommand::SetTenantQuota {
                    tenant_id,
                    max_queues,
                    max_connections,
                    max_rate_bps,
                });
            }
            ActiveFormKind::AddAclRule => {
                let tenant_id = form.get_value("tenant_id").unwrap_or_default();
                let role = form.get_value("role").unwrap_or_default();
                let permissions = split_csv(&form.get_value("permissions").unwrap_or_default());
                let pattern = form.get_value("pattern").unwrap_or_else(|| "*".to_string());
                self.send_worker(WorkerCommand::AddAclRule {
                    tenant_id,
                    role,
                    permissions,
                    pattern,
                });
            }
            ActiveFormKind::CreateApiKey => {
                let name = form.get_value("name").unwrap_or_default();
                let tenant_id = form
                    .get_value("tenant_id")
                    .unwrap_or_else(|| "default".to_string());
                let role = form
                    .get_value("role")
                    .unwrap_or_else(|| "readonly".to_string());
                let permissions = split_csv(&form.get_value("permissions").unwrap_or_default());
                self.send_worker(WorkerCommand::CreateApiKey {
                    name,
                    tenant_id,
                    role,
                    permissions,
                });
            }
            ActiveFormKind::CreateUser => {
                let name = form.get_value("username").unwrap_or_default();
                let password = form.get_value("password").unwrap_or_default();
                let tenant_id = form
                    .get_value("tenant_id")
                    .unwrap_or_else(|| "default".to_string());
                let role = form
                    .get_value("role")
                    .unwrap_or_else(|| "readonly".to_string());
                let permissions = split_csv(&form.get_value("permissions").unwrap_or_default());
                self.send_worker(WorkerCommand::CreateUser {
                    name,
                    password,
                    tenant_id,
                    role,
                    permissions,
                });
            }
            ActiveFormKind::BrokerSettings => {
                self.server = form
                    .get_value("server")
                    .unwrap_or_else(|| self.server.clone());
                self.http_server = form
                    .get_value("http_server")
                    .unwrap_or_else(|| self.http_server.clone());
                self.token = form
                    .get_value("token")
                    .unwrap_or_else(|| self.token.clone());
                self.tenant = form
                    .get_value("tenant")
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                self.send_worker(WorkerCommand::UpdateConfig {
                    server: self.server.clone(),
                    http_server: self.http_server.clone(),
                    token: self.token.clone(),
                    tenant: self.tenant.clone(),
                });
                self.set_toast("Updated broker connection settings", ToastLevel::Success);
            }
        }
    }

    fn open_context_menu_at(&mut self, x: usize, y: usize) {
        let (labels, actions): (Vec<(&str, MenuColor)>, Vec<AxonAction>) = match self.view {
            AxonView::QueuesStreams => (
                vec![
                    ("Create Queue / Stream [n]", MenuColor::Normal),
                    ("Publish Message       [p]", MenuColor::Normal),
                    ("Refresh Broker        [R]", MenuColor::Normal),
                    ("Delete Selected Queue [d]", MenuColor::Red),
                ],
                vec![
                    AxonAction::OpenCreateQueueForm,
                    AxonAction::OpenPublishForm,
                    AxonAction::Refresh,
                    AxonAction::ConfirmDeleteQueue,
                ],
            ),
            AxonView::WorkQueueDlq => (
                vec![
                    ("Claim Task from Queue [c]", MenuColor::Normal),
                    ("Replay DLQ            [r]", MenuColor::Yellow),
                    ("Enqueue Job           [p]", MenuColor::Normal),
                ],
                vec![
                    AxonAction::ClaimWorkQueueTask,
                    AxonAction::OpenReplayDlqForm,
                    AxonAction::OpenPublishForm,
                ],
            ),
            AxonView::TenantsQuotas => (
                vec![
                    ("Set Tenant Quotas     [q]", MenuColor::Normal),
                    ("Add ACL Rule          [a]", MenuColor::Normal),
                    ("Delete Tenant ACLs    [x]", MenuColor::Red),
                ],
                vec![
                    AxonAction::OpenSetQuotaForm,
                    AxonAction::OpenAddAclForm,
                    AxonAction::ConfirmDeleteTenantAcl,
                ],
            ),
            AxonView::UsersApiKeys => (
                vec![
                    ("Create API Key        [k]", MenuColor::Normal),
                    ("Create User           [u]", MenuColor::Normal),
                    ("Revoke / Remove       [d]", MenuColor::Red),
                ],
                vec![
                    AxonAction::OpenCreateApiKeyForm,
                    AxonAction::OpenCreateUserForm,
                    AxonAction::ConfirmRevokeSelectedIdentity,
                ],
            ),
            AxonView::ClusterRaft => (
                vec![
                    ("Broker Settings       [s]", MenuColor::Normal),
                    ("Refresh Cluster State [R]", MenuColor::Normal),
                ],
                vec![AxonAction::OpenBrokerSettingsForm, AxonAction::Refresh],
            ),
        };

        let opts = labels
            .into_iter()
            .enumerate()
            .map(|(idx, (label, color))| ContextMenuOption {
                label: label.to_string(),
                color,
                action: idx,
            })
            .collect();
        self.context_menu_actions = actions;
        self.context_menu = Some(ContextMenu::new(x, y, opts));
    }

    fn build_top_bar(&self) -> UiNode<AxonAction> {
        let tabs = AxonView::ALL
            .iter()
            .map(|&v| TuiTab {
                label: v.label().to_string(),
                active_ansi_color: v.color(),
                is_active: self.view == v,
                on_click: AxonAction::SwitchView(v),
            })
            .collect();

        let status_badge = if self.snapshot.connected {
            format!("\x1b[1;32m● ONLINE\x1b[0m \x1b[90m({})\x1b[0m", self.server)
        } else {
            format!(
                "\x1b[1;31m○ OFFLINE\x1b[0m \x1b[90m({})\x1b[0m",
                self.server
            )
        };

        UiNode::TopTabBar(TopTabBarSpec {
            app_title: "\x1b[1;96mAXON BROKER\x1b[0m".to_string(),
            tabs,
            middle_label: None,
            right_status: Some(status_badge),
        })
    }

    fn build_status_strip(&self) -> UiNode<AxonAction> {
        let leader_str = self
            .snapshot
            .leader_id
            .map(|id| format!("Node {}", id))
            .unwrap_or_else(|| "electing".to_string());

        let search_badge = if self.search_active {
            format!(
                "  \x1b[48;5;236m\x1b[1;96m / Filter: {}█ \x1b[0m",
                self.search_query
            )
        } else if !self.search_query.is_empty() {
            format!(
                "  \x1b[1;33m[Filter: {} (Esc to clear)]\x1b[0m",
                self.search_query
            )
        } else {
            String::new()
        };

        let line = format!(
            " \x1b[90mNode:\x1b[0m \x1b[1;37m#{}\x1b[0m  \x1b[90mLeader:\x1b[0m \x1b[1;36m{}\x1b[0m  \x1b[90mQueues:\x1b[0m \x1b[1;32m{}\x1b[0m  \x1b[90mTenants:\x1b[0m \x1b[1;35m{}\x1b[0m  \x1b[90mShards:\x1b[0m \x1b[1;34m{}\x1b[0m  \x1b[90mHealth:\x1b[0m {}{}",
            self.snapshot.node_id,
            leader_str,
            self.snapshot.queues.len(),
            self.snapshot.tenants.len(),
            self.snapshot.total_shards,
            if self.snapshot.healthz.eq_ignore_ascii_case("ok") {
                "\x1b[1;32mOK\x1b[0m"
            } else {
                "\x1b[1;33mDEGRADED\x1b[0m"
            },
            search_badge
        );
        UiNode::Lines(vec![line])
    }

    fn build_queues_view(&self, width: usize, height: usize) -> UiNode<AxonAction> {
        let show_right = width >= 76;
        let left_width = if show_right {
            (width * 58 / 100).max(40)
        } else {
            width
        };

        let cols = [
            ColumnDef {
                header: "QUEUE / STREAM",
                align: ColumnAlign::Left,
                min_width: 16,
                max_width: 34,
                priority: 5,
                flexible: true,
            },
            ColumnDef {
                header: "TYPE",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 14,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "MESSAGES",
                align: ColumnAlign::Right,
                min_width: 8,
                max_width: 12,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "PARTS",
                align: ColumnAlign::Right,
                min_width: 5,
                max_width: 8,
                priority: 2,
                flexible: false,
            },
            ColumnDef {
                header: "DLQ",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 20,
                priority: 3,
                flexible: true,
            },
            ColumnDef {
                header: "OVERFLOW",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 14,
                priority: 1,
                flexible: false,
            },
        ];

        let layout = compute_layout(&cols, left_width.saturating_sub(2));
        let left_header = layout.build_interactive_header(
            &cols,
            2,
            self.queues_vp.sort_col,
            self.queues_vp.sort_dir,
            |c| Some(AxonAction::SortColumn(c)),
        );

        let items = self.filtered_queues();
        let body_h = height.saturating_sub(1).max(1);
        let start = self.queues_vp.scroll_offset.min(items.len());
        let rows: Vec<DataTableRow<AxonAction>> = items
            .iter()
            .enumerate()
            .skip(start)
            .take(body_h)
            .map(|(idx, q)| {
                let is_sel = idx == self.queues_vp.selected_idx;
                let vals = vec![
                    format_first_column(&q.name, is_sel),
                    q.queue_type.clone(),
                    q.messages.to_string(),
                    q.partitions
                        .map(|p| p.to_string())
                        .unwrap_or_else(|| "-".to_string()),
                    q.dlq.clone().unwrap_or_else(|| "-".to_string()),
                    q.overflow.clone(),
                ];
                let raw = layout.build_row(&cols, &vals);
                DataTableRow::new(
                    finalize_row_line(&raw, is_sel, left_width),
                    Some(AxonAction::SelectRow(idx)),
                )
            })
            .collect();

        let left_node = UiNode::DataTable(DataTableSpec {
            rows,
            scroll_offset: self.queues_vp.scroll_offset,
            total_items: items.len(),
            paginator_style: PaginatorStyle::MoreAboveBelow,
            empty_lines: vec![
                "".to_string(),
                "  \x1b[90mNo queues or streams matched. Press [n] to create a queue.\x1b[0m"
                    .to_string(),
            ],
            z_index: 1,
        });

        let selected = items.get(self.queues_vp.selected_idx);
        let mut inspector_lines = Vec::new();
        if let Some(q) = selected {
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mQueue:\x1b[0m          \x1b[1;37m{}\x1b[0m",
                q.name
            )));
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mEngine Mode:\x1b[0m    {}",
                q.queue_type
            )));
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mBuffered Msgs:\x1b[0m  {}",
                q.messages
            )));
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mPartitions:\x1b[0m     {}",
                q.partitions
                    .map(|p| p.to_string())
                    .unwrap_or_else(|| "1 (Single)".to_string())
            )));
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mDead-Letter Q:\x1b[0m  {}",
                q.dlq.as_deref().unwrap_or("none")
            )));
            inspector_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;36mOverflow:\x1b[0m       {}",
                q.overflow
            )));
        } else {
            inspector_lines.push(InteractiveLine::plain(
                " \x1b[90mSelect a queue to inspect details.\x1b[0m",
            ));
        }

        inspector_lines.push(InteractiveLine::plain(""));
        inspector_lines.push(build_action_buttons_line(&[
            (
                "[n] Create Queue",
                "\x1b[1;32m",
                AxonAction::OpenCreateQueueForm,
            ),
            ("[p] Publish", "\x1b[1;36m", AxonAction::OpenPublishForm),
            ("[d] Delete", "\x1b[1;31m", AxonAction::ConfirmDeleteQueue),
        ]));

        let right_node = UiNode::VStack(vec![
            (
                SizeSpec::Fixed(1),
                UiNode::SectionHeader(SectionHeaderSpec {
                    title: " Queue & Stream Inspector".to_string(),
                    button: Some(SectionActionButton {
                        label: "[+ Create Queue]".to_string(),
                        focused: true,
                        z_index: 2,
                        on_click: AxonAction::OpenCreateQueueForm,
                    }),
                }),
            ),
            (SizeSpec::Fill(1), UiNode::InteractiveLines(inspector_lines)),
        ]);

        UiNode::SplitPane(SplitPaneSpec {
            show_right,
            left_width,
            gap: 3,
            left_header,
            right_header: InteractiveHeader::plain(" INSPECTOR & ACTIONS"),
            left: Box::new(left_node),
            right: Box::new(right_node),
        })
    }

    fn build_work_dlq_view(&self, width: usize, height: usize) -> UiNode<AxonAction> {
        let show_right = width >= 76;
        let left_width = if show_right {
            (width * 55 / 100).max(38)
        } else {
            width
        };

        let cols = [
            ColumnDef {
                header: "WORK QUEUE / DLQ",
                align: ColumnAlign::Left,
                min_width: 16,
                max_width: 32,
                priority: 5,
                flexible: true,
            },
            ColumnDef {
                header: "TYPE",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 14,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "DEPTH",
                align: ColumnAlign::Right,
                min_width: 7,
                max_width: 10,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "DLQ TARGET",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 22,
                priority: 3,
                flexible: true,
            },
        ];

        let layout = compute_layout(&cols, left_width.saturating_sub(2));
        let left_header = layout.build_interactive_header(
            &cols,
            2,
            self.work_dlq_vp.sort_col,
            self.work_dlq_vp.sort_dir,
            |c| Some(AxonAction::SortColumn(c)),
        );

        let items = self.filtered_work_dlq_queues();
        let body_h = height.saturating_sub(1).max(1);
        let start = self.work_dlq_vp.scroll_offset.min(items.len());
        let rows: Vec<DataTableRow<AxonAction>> = items
            .iter()
            .enumerate()
            .skip(start)
            .take(body_h)
            .map(|(idx, q)| {
                let is_sel = idx == self.work_dlq_vp.selected_idx;
                let vals = vec![
                    format_first_column(&q.name, is_sel),
                    q.queue_type.clone(),
                    q.messages.to_string(),
                    q.dlq.clone().unwrap_or_else(|| "-".to_string()),
                ];
                let raw = layout.build_row(&cols, &vals);
                DataTableRow::new(
                    finalize_row_line(&raw, is_sel, left_width),
                    Some(AxonAction::SelectRow(idx)),
                )
            })
            .collect();

        let left_node = UiNode::DataTable(DataTableSpec {
            rows,
            scroll_offset: self.work_dlq_vp.scroll_offset,
            total_items: items.len(),
            paginator_style: PaginatorStyle::MoreAboveBelow,
            empty_lines: vec![
                "".to_string(),
                "  \x1b[90mNo work queues or DLQs configured.\x1b[0m".to_string(),
            ],
            z_index: 1,
        });

        let mut right_lines = Vec::new();
        if let Some(q) = items.get(self.work_dlq_vp.selected_idx) {
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;33mSelected Queue:\x1b[0m \x1b[1;37m{}\x1b[0m",
                q.name
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;33mPending Depth:\x1b[0m  {} message(s)",
                q.messages
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;33mLinked DLQ:\x1b[0m     {}",
                q.dlq.as_deref().unwrap_or("none")
            )));
        } else {
            right_lines.push(InteractiveLine::plain(
                " \x1b[90mSelect a work queue or DLQ to operate on.\x1b[0m",
            ));
        }

        right_lines.push(InteractiveLine::plain(""));
        right_lines.push(build_action_buttons_line(&[
            (
                "[r] Replay DLQ",
                "\x1b[1;33m",
                AxonAction::OpenReplayDlqForm,
            ),
            (
                "[c] Claim Task",
                "\x1b[1;32m",
                AxonAction::ClaimWorkQueueTask,
            ),
            ("[p] Enqueue Job", "\x1b[1;36m", AxonAction::OpenPublishForm),
        ]));
        right_lines.push(InteractiveLine::plain(""));
        right_lines.push(InteractiveLine::plain(
            " \x1b[1;36mRecent Work Queue & DLQ Activity:\x1b[0m",
        ));

        if self.recent_work_events.is_empty() {
            right_lines.push(InteractiveLine::plain(
                "  \x1b[90mNo tasks claimed or DLQs replayed in this session.\x1b[0m",
            ));
        } else {
            for ev in self.recent_work_events.iter().rev().take(8) {
                right_lines.push(InteractiveLine::plain(format!("  • {}", ev)));
            }
        }

        let right_node = UiNode::VStack(vec![
            (
                SizeSpec::Fixed(1),
                UiNode::SectionHeader(SectionHeaderSpec {
                    title: " Work Queue & DLQ Operations".to_string(),
                    button: Some(SectionActionButton {
                        label: "[Replay DLQ]".to_string(),
                        focused: true,
                        z_index: 2,
                        on_click: AxonAction::OpenReplayDlqForm,
                    }),
                }),
            ),
            (SizeSpec::Fill(1), UiNode::InteractiveLines(right_lines)),
        ]);

        UiNode::SplitPane(SplitPaneSpec {
            show_right,
            left_width,
            gap: 3,
            left_header,
            right_header: InteractiveHeader::plain(" DLQ REPLAY & TASK LEASE INSPECTOR"),
            left: Box::new(left_node),
            right: Box::new(right_node),
        })
    }

    fn build_tenants_view(&self, width: usize, height: usize) -> UiNode<AxonAction> {
        let show_right = width >= 76;
        let left_width = if show_right {
            (width * 56 / 100).max(40)
        } else {
            width
        };

        let cols = [
            ColumnDef {
                header: "TENANT ID",
                align: ColumnAlign::Left,
                min_width: 12,
                max_width: 24,
                priority: 5,
                flexible: true,
            },
            ColumnDef {
                header: "MAX QUEUES",
                align: ColumnAlign::Right,
                min_width: 10,
                max_width: 12,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "MAX CONNS",
                align: ColumnAlign::Right,
                min_width: 9,
                max_width: 12,
                priority: 3,
                flexible: false,
            },
            ColumnDef {
                header: "RATE LIMIT",
                align: ColumnAlign::Right,
                min_width: 10,
                max_width: 14,
                priority: 2,
                flexible: false,
            },
            ColumnDef {
                header: "STORAGE",
                align: ColumnAlign::Right,
                min_width: 9,
                max_width: 14,
                priority: 1,
                flexible: false,
            },
        ];

        let layout = compute_layout(&cols, left_width.saturating_sub(2));
        let left_header = layout.build_interactive_header(
            &cols,
            2,
            self.tenants_vp.sort_col,
            self.tenants_vp.sort_dir,
            |c| Some(AxonAction::SortColumn(c)),
        );

        let items = self.filtered_tenants();
        let body_h = height.saturating_sub(1).max(1);
        let start = self.tenants_vp.scroll_offset.min(items.len());
        let rows: Vec<DataTableRow<AxonAction>> = items
            .iter()
            .enumerate()
            .skip(start)
            .take(body_h)
            .map(|(idx, t)| {
                let is_sel = idx == self.tenants_vp.selected_idx;
                let vals = vec![
                    format_first_column(&t.tenant_id, is_sel),
                    t.max_queues.to_string(),
                    t.max_connections.to_string(),
                    format!("{}/s", format_bytes(t.max_publish_rate_bps)),
                    format_bytes(t.storage_used_bytes as u64),
                ];
                let raw = layout.build_row(&cols, &vals);
                DataTableRow::new(
                    finalize_row_line(&raw, is_sel, left_width),
                    Some(AxonAction::SelectRow(idx)),
                )
            })
            .collect();

        let left_node = UiNode::DataTable(DataTableSpec {
            rows,
            scroll_offset: self.tenants_vp.scroll_offset,
            total_items: items.len(),
            paginator_style: PaginatorStyle::MoreAboveBelow,
            empty_lines: vec![
                "".to_string(),
                "  \x1b[90mNo tenant quotas configured. Press [q] to set quotas.\x1b[0m"
                    .to_string(),
            ],
            z_index: 1,
        });

        let mut right_lines = Vec::new();
        if let Some(t) = items.get(self.tenants_vp.selected_idx) {
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mTenant ID:\x1b[0m       \x1b[1;37m{}\x1b[0m",
                t.tenant_id
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mMax Queues:\x1b[0m      {}",
                t.max_queues
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mMax Connections:\x1b[0m {}",
                t.max_connections
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mMax Rate:\x1b[0m        {}/s",
                format_bytes(t.max_publish_rate_bps)
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mStorage Quota:\x1b[0m   {} / {}",
                format_bytes(t.storage_used_bytes as u64),
                format_bytes(t.max_storage_bytes as u64)
            )));
        }

        right_lines.push(InteractiveLine::plain(""));
        right_lines.push(build_action_buttons_line(&[
            ("[q] Set Quota", "\x1b[1;32m", AxonAction::OpenSetQuotaForm),
            ("[a] Add ACL Rule", "\x1b[1;36m", AxonAction::OpenAddAclForm),
            (
                "[x] Delete ACLs",
                "\x1b[1;31m",
                AxonAction::ConfirmDeleteTenantAcl,
            ),
        ]));
        right_lines.push(InteractiveLine::plain(""));
        right_lines.push(InteractiveLine::plain(
            " \x1b[1;36mActive ACL Rules & Role Bindings:\x1b[0m",
        ));

        for rule in self.snapshot.acl_rules.iter().take(10) {
            right_lines.push(InteractiveLine::plain(format!(
                "  \x1b[1;37m{}\x1b[0m/\x1b[36m{}\x1b[0m -> [{}] @ \x1b[33m{}\x1b[0m",
                rule.tenant_id,
                rule.role,
                rule.permissions.join(", "),
                rule.pattern
            )));
        }

        let right_node = UiNode::VStack(vec![
            (
                SizeSpec::Fixed(1),
                UiNode::SectionHeader(SectionHeaderSpec {
                    title: " Quotas & ACL Rules".to_string(),
                    button: Some(SectionActionButton {
                        label: "[+ Set Quota]".to_string(),
                        focused: true,
                        z_index: 2,
                        on_click: AxonAction::OpenSetQuotaForm,
                    }),
                }),
            ),
            (SizeSpec::Fill(1), UiNode::InteractiveLines(right_lines)),
        ]);

        UiNode::SplitPane(SplitPaneSpec {
            show_right,
            left_width,
            gap: 3,
            left_header,
            right_header: InteractiveHeader::plain(" TENANT QUOTAS & ACL RULES"),
            left: Box::new(left_node),
            right: Box::new(right_node),
        })
    }

    fn build_identities_view(&self, width: usize, height: usize) -> UiNode<AxonAction> {
        let show_right = width >= 76;
        let left_width = if show_right {
            (width * 58 / 100).max(40)
        } else {
            width
        };

        let cols = [
            ColumnDef {
                header: "KIND",
                align: ColumnAlign::Left,
                min_width: 9,
                max_width: 11,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "NAME / SUBJECT",
                align: ColumnAlign::Left,
                min_width: 14,
                max_width: 28,
                priority: 5,
                flexible: true,
            },
            ColumnDef {
                header: "TENANT",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 18,
                priority: 3,
                flexible: true,
            },
            ColumnDef {
                header: "ROLE",
                align: ColumnAlign::Left,
                min_width: 10,
                max_width: 16,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "PERMISSIONS",
                align: ColumnAlign::Left,
                min_width: 12,
                max_width: 30,
                priority: 2,
                flexible: true,
            },
        ];

        let layout = compute_layout(&cols, left_width.saturating_sub(2));
        let left_header = layout.build_interactive_header(
            &cols,
            2,
            self.identities_vp.sort_col,
            self.identities_vp.sort_dir,
            |c| Some(AxonAction::SortColumn(c)),
        );

        let items = self.filtered_identities();
        let body_h = height.saturating_sub(1).max(1);
        let start = self.identities_vp.scroll_offset.min(items.len());
        let rows: Vec<DataTableRow<AxonAction>> = items
            .iter()
            .enumerate()
            .skip(start)
            .take(body_h)
            .map(|(idx, item)| {
                let is_sel = idx == self.identities_vp.selected_idx;
                let vals = vec![
                    format_first_column(item.kind.as_str(), is_sel),
                    item.name.clone(),
                    item.tenant_id.clone(),
                    item.role.clone(),
                    if item.permissions.is_empty() {
                        "(role default)".to_string()
                    } else {
                        item.permissions.join(",")
                    },
                ];
                let raw = layout.build_row(&cols, &vals);
                DataTableRow::new(
                    finalize_row_line(&raw, is_sel, left_width),
                    Some(AxonAction::SelectRow(idx)),
                )
            })
            .collect();

        let left_node = UiNode::DataTable(DataTableSpec {
            rows,
            scroll_offset: self.identities_vp.scroll_offset,
            total_items: items.len(),
            paginator_style: PaginatorStyle::MoreAboveBelow,
            empty_lines: vec![
                "".to_string(),
                "  \x1b[90mNo users or API keys found. Press [k] or [u] to create one.\x1b[0m"
                    .to_string(),
            ],
            z_index: 1,
        });

        let mut right_lines = Vec::new();
        if let Some(item) = items.get(self.identities_vp.selected_idx) {
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;35mIdentity Kind:\x1b[0m  {}",
                item.kind.as_str()
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;35mName / Subject:\x1b[0m \x1b[1;37m{}\x1b[0m",
                item.name
            )));
            if !item.id.is_empty() {
                right_lines.push(InteractiveLine::plain(format!(
                    " \x1b[1;35mKey ID:\x1b[0m         {}",
                    item.id
                )));
            }
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;35mTenant Scope:\x1b[0m   {}",
                item.tenant_id
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;35mAssigned Role:\x1b[0m  {}",
                item.role
            )));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;35mPermissions:\x1b[0m    {}",
                if item.permissions.is_empty() {
                    "(inherited from role)".to_string()
                } else {
                    item.permissions.join(", ")
                }
            )));
        } else {
            right_lines.push(InteractiveLine::plain(
                " \x1b[90mSelect a user or API key to inspect.\x1b[0m",
            ));
        }

        if let Some(ref token_secret) = self.last_created_api_key {
            right_lines.push(InteractiveLine::plain(""));
            right_lines.push(InteractiveLine::plain(format!(
                " \x1b[1;32mLast Created API Key Token:\x1b[0m \x1b[1;33m{}\x1b[0m",
                token_secret
            )));
        }

        right_lines.push(InteractiveLine::plain(""));
        right_lines.push(build_action_buttons_line(&[
            (
                "[k] Create API Key",
                "\x1b[1;35m",
                AxonAction::OpenCreateApiKeyForm,
            ),
            (
                "[u] Create User",
                "\x1b[1;36m",
                AxonAction::OpenCreateUserForm,
            ),
            (
                "[d] Revoke / Remove",
                "\x1b[1;31m",
                AxonAction::ConfirmRevokeSelectedIdentity,
            ),
        ]));

        let right_node = UiNode::VStack(vec![
            (
                SizeSpec::Fixed(1),
                UiNode::SectionHeader(SectionHeaderSpec {
                    title: " Identity & Scoped Credentials".to_string(),
                    button: Some(SectionActionButton {
                        label: "[+ API Key]".to_string(),
                        focused: true,
                        z_index: 2,
                        on_click: AxonAction::OpenCreateApiKeyForm,
                    }),
                }),
            ),
            (SizeSpec::Fill(1), UiNode::InteractiveLines(right_lines)),
        ]);

        UiNode::SplitPane(SplitPaneSpec {
            show_right,
            left_width,
            gap: 3,
            left_header,
            right_header: InteractiveHeader::plain(" USERS & SCOPED API KEYS"),
            left: Box::new(left_node),
            right: Box::new(right_node),
        })
    }

    fn build_cluster_view(&self, width: usize, height: usize) -> UiNode<AxonAction> {
        let show_right = width >= 76;
        let left_width = if show_right {
            (width * 54 / 100).max(38)
        } else {
            width
        };

        let cols = [
            ColumnDef {
                header: "SHARD ID",
                align: ColumnAlign::Left,
                min_width: 12,
                max_width: 16,
                priority: 5,
                flexible: false,
            },
            ColumnDef {
                header: "LEADER NODE",
                align: ColumnAlign::Left,
                min_width: 12,
                max_width: 16,
                priority: 4,
                flexible: false,
            },
            ColumnDef {
                header: "REPLICA NODES",
                align: ColumnAlign::Left,
                min_width: 14,
                max_width: 30,
                priority: 3,
                flexible: true,
            },
        ];

        let layout = compute_layout(&cols, left_width.saturating_sub(2));
        let left_header = layout.build_interactive_header(
            &cols,
            2,
            self.shards_vp.sort_col,
            self.shards_vp.sort_dir,
            |c| Some(AxonAction::SortColumn(c)),
        );

        let items = self.filtered_shards();
        let body_h = height.saturating_sub(1).max(1);
        let start = self.shards_vp.scroll_offset.min(items.len());
        let rows: Vec<DataTableRow<AxonAction>> = items
            .iter()
            .enumerate()
            .skip(start)
            .take(body_h)
            .map(|(idx, s)| {
                let is_sel = idx == self.shards_vp.selected_idx;
                let replicas = s
                    .replica_node_ids
                    .iter()
                    .map(|n| format!("node-{}", n))
                    .collect::<Vec<_>>()
                    .join(", ");
                let vals = vec![
                    format_first_column(&format!("shard-{:03}", s.shard_id), is_sel),
                    format!("node-{}", s.leader_node_id),
                    replicas,
                ];
                let raw = layout.build_row(&cols, &vals);
                DataTableRow::new(
                    finalize_row_line(&raw, is_sel, left_width),
                    Some(AxonAction::SelectRow(idx)),
                )
            })
            .collect();

        let left_node = UiNode::DataTable(DataTableSpec {
            rows,
            scroll_offset: self.shards_vp.scroll_offset,
            total_items: items.len(),
            paginator_style: PaginatorStyle::MoreAboveBelow,
            empty_lines: vec![
                "".to_string(),
                "  \x1b[90mNo shard placements reported yet.\x1b[0m".to_string(),
            ],
            z_index: 1,
        });

        let members_str = if self.snapshot.membership.is_empty() {
            "none".to_string()
        } else {
            self.snapshot
                .membership
                .iter()
                .map(|id| format!("node-{}", id))
                .collect::<Vec<_>>()
                .join(", ")
        };

        let right_lines = vec![
            InteractiveLine::plain(format!(
                " \x1b[1;34mLocal Node ID:\x1b[0m    #{}",
                self.snapshot.node_id
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mRaft Leader:\x1b[0m      {}",
                self.snapshot
                    .leader_id
                    .map(|id| format!("node-{}", id))
                    .unwrap_or_else(|| "Unavailable".to_string())
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mVoter Members:\x1b[0m    {}",
                members_str
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mTotal Shards:\x1b[0m     {}",
                self.snapshot.total_shards
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34m/healthz Probe:\x1b[0m   {}",
                self.snapshot.healthz
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34m/readyz Probe:\x1b[0m    {}",
                self.snapshot.readyz
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mTCP Endpoint:\x1b[0m     {}",
                self.server
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mHTTP Endpoint:\x1b[0m    {}",
                self.http_server
            )),
            InteractiveLine::plain(format!(
                " \x1b[1;34mTenant Scope:\x1b[0m     {}",
                self.tenant.as_deref().unwrap_or("* (all)")
            )),
            InteractiveLine::plain(""),
            build_action_buttons_line(&[
                (
                    "[s] Broker Settings",
                    "\x1b[1;34m",
                    AxonAction::OpenBrokerSettingsForm,
                ),
                ("[R] Refresh Status", "\x1b[1;36m", AxonAction::Refresh),
            ]),
        ];

        let right_node = UiNode::VStack(vec![
            (
                SizeSpec::Fixed(1),
                UiNode::SectionHeader(SectionHeaderSpec {
                    title: " Raft Consensus & Health Probes".to_string(),
                    button: Some(SectionActionButton {
                        label: "[Settings]".to_string(),
                        focused: true,
                        z_index: 2,
                        on_click: AxonAction::OpenBrokerSettingsForm,
                    }),
                }),
            ),
            (SizeSpec::Fill(1), UiNode::InteractiveLines(right_lines)),
        ]);

        UiNode::SplitPane(SplitPaneSpec {
            show_right,
            left_width,
            gap: 3,
            left_header,
            right_header: InteractiveHeader::plain(" CLUSTER TOPOLOGY & HEALTH"),
            left: Box::new(left_node),
            right: Box::new(right_node),
        })
    }

    fn build_footer(&self) -> UiNode<AxonAction> {
        let mut bindings = vec![
            FooterBinding {
                key: "1-5/Tab",
                label: "Views",
                on_click: AxonAction::SwitchView(self.view.next()),
            },
            FooterBinding {
                key: "/",
                label: "Filter",
                on_click: AxonAction::StartSearch,
            },
            FooterBinding {
                key: "Ctrl+P",
                label: "Palette",
                on_click: AxonAction::OpenCommandPalette,
            },
        ];

        match self.view {
            AxonView::QueuesStreams => {
                bindings.push(FooterBinding {
                    key: "n",
                    label: "Create Queue",
                    on_click: AxonAction::OpenCreateQueueForm,
                });
                bindings.push(FooterBinding {
                    key: "p",
                    label: "Publish",
                    on_click: AxonAction::OpenPublishForm,
                });
                bindings.push(FooterBinding {
                    key: "d",
                    label: "Delete",
                    on_click: AxonAction::ConfirmDeleteQueue,
                });
            }
            AxonView::WorkQueueDlq => {
                bindings.push(FooterBinding {
                    key: "r",
                    label: "Replay DLQ",
                    on_click: AxonAction::OpenReplayDlqForm,
                });
                bindings.push(FooterBinding {
                    key: "c",
                    label: "Claim Task",
                    on_click: AxonAction::ClaimWorkQueueTask,
                });
            }
            AxonView::TenantsQuotas => {
                bindings.push(FooterBinding {
                    key: "q",
                    label: "Set Quota",
                    on_click: AxonAction::OpenSetQuotaForm,
                });
                bindings.push(FooterBinding {
                    key: "a",
                    label: "Add ACL",
                    on_click: AxonAction::OpenAddAclForm,
                });
            }
            AxonView::UsersApiKeys => {
                bindings.push(FooterBinding {
                    key: "k",
                    label: "Create Key",
                    on_click: AxonAction::OpenCreateApiKeyForm,
                });
                bindings.push(FooterBinding {
                    key: "u",
                    label: "Create User",
                    on_click: AxonAction::OpenCreateUserForm,
                });
            }
            AxonView::ClusterRaft => {
                bindings.push(FooterBinding {
                    key: "s",
                    label: "Broker Settings",
                    on_click: AxonAction::OpenBrokerSettingsForm,
                });
            }
        }

        bindings.push(FooterBinding {
            key: "?",
            label: "Help",
            on_click: AxonAction::OpenHelp,
        });
        bindings.push(FooterBinding {
            key: "Q",
            label: "Quit",
            on_click: AxonAction::Quit,
        });

        UiNode::FooterBar {
            bindings,
            toast: self.toast.clone(),
        }
    }

    fn build_modal_node(&self) -> Option<Box<UiNode<AxonAction>>> {
        let modal = self.modal.as_ref()?;
        match modal {
            ActiveModal::Help => Some(Box::new(UiNode::HelpModal(HelpModalSpec {
                title: "Axon Interactive TUI — Keyboard & Mouse Shortcuts".to_string(),
                min_width: 66,
                sections: vec![
                    HelpSection::new(
                        "Navigation & Global",
                        vec![
                            ("1 - 5 / Tab", "Switch between the 5 Axon TUI views"),
                            ("↑ / ↓ / PgUp / PgDn", "Navigate table rows"),
                            ("/", "Filter rows in current view"),
                            ("Ctrl+P / :", "Open fuzzy Command Palette"),
                            ("R", "Refresh broker state now"),
                            ("? / F1", "Open this shortcut cheat-sheet"),
                            ("Q / Ctrl+C", "Exit Axon TUI"),
                        ],
                    ),
                    HelpSection::new(
                        "Broker Operations",
                        vec![
                            ("n", "Create a new Queue or Stream"),
                            ("p", "Publish message / enqueue work-queue job"),
                            ("d", "Delete selected Queue or revoke Identity"),
                            ("r / c", "Replay DLQ / Claim task from Work Queue"),
                            ("q / a", "Set Tenant Quotas / Add ACL Rule"),
                            ("k / u", "Create scoped API Key / Create User"),
                            ("s", "Edit Broker TCP/HTTP address & token"),
                        ],
                    ),
                ],
                on_close: AxonAction::CloseModal,
            }))),
            ActiveModal::CommandPalette(palette) => Some(Box::new(UiNode::CommandPaletteModal(
                CommandPaletteModalSpec {
                    palette: Rc::new(palette.clone()),
                    max_visible: 10,
                    z_index: 20,
                },
            ))),
            ActiveModal::Confirm {
                title,
                target,
                prompt,
                yes_selected,
                ..
            } => Some(Box::new(UiNode::ConfirmModal(ConfirmModalSpec {
                min_width: 54,
                title: title.clone(),
                target_name: target.clone(),
                prompt: prompt.clone(),
                yes_selected: *yes_selected,
                on_yes: AxonAction::ConfirmYes,
                on_no: AxonAction::ConfirmNo,
            }))),
            ActiveModal::Form { form, .. } => {
                let spec = form.to_modal_spec(
                    62,
                    true,
                    Rc::new(AxonAction::FormFieldClick),
                    Rc::new(AxonAction::FormDropdownSelect),
                    AxonAction::FormSubmit,
                    AxonAction::FormCancel,
                );
                Some(Box::new(UiNode::FormModal(spec)))
            }
        }
    }
}

impl TuiApplication for AxonTuiApp {
    type Message = WorkerEvent;

    fn on_resize(&mut self, width: u16, height: u16) {
        self.width = width;
        self.height = height;
        self.force_redraw = true;
    }

    fn on_event(&mut self, event: Event) -> bool {
        match event {
            Event::None => false,
            Event::Resize(w, h) => {
                self.on_resize(w, h);
                false
            }
            Event::Mouse(me) => {
                let x = me.column as usize;
                let y = me.row as usize;
                match me.kind {
                    MouseEventKind::Scroll(MouseButton::WheelDown) => {
                        let total = self.active_item_count();
                        let vis = self.visible_table_rows();
                        self.active_viewport_mut().select_next(total, vis);
                    }
                    MouseEventKind::Scroll(MouseButton::WheelUp) => {
                        let total = self.active_item_count();
                        let vis = self.visible_table_rows();
                        self.active_viewport_mut().select_prev(total, vis);
                    }
                    MouseEventKind::Down(MouseButton::Right) => {
                        if self.modal.is_none() {
                            self.open_context_menu_at(x, y);
                        }
                    }
                    MouseEventKind::Down(MouseButton::Left) => {
                        match self.touch_mgr.handle_left_click(x, y) {
                            TouchHit::SingleClick(act) | TouchHit::DoubleClick(act) => {
                                return self.execute_action(act);
                            }
                            _ => {
                                self.context_menu = None;
                            }
                        }
                    }
                    _ => {}
                }
                false
            }
            Event::Key(ke) => {
                if ke.modifiers.contains(KeyModifiers::CONTROL)
                    && matches!(ke.code, KeyCode::Char('c') | KeyCode::Char('q'))
                {
                    return true;
                }

                if let Some(ref mut menu) = self.context_menu {
                    match menu.handle_key(ke.code) {
                        MenuResult::Selected(idx) => {
                            self.context_menu = None;
                            if let Some(act) = self.context_menu_actions.get(idx).cloned() {
                                return self.execute_action(act);
                            }
                        }
                        MenuResult::Cancelled => {
                            self.context_menu = None;
                        }
                        _ => {}
                    }
                    return false;
                }

                if let Some(modal) = self.modal.take() {
                    match modal {
                        ActiveModal::Help => {
                            if !matches!(
                                ke.code,
                                KeyCode::Esc
                                    | KeyCode::Enter
                                    | KeyCode::Char('?')
                                    | KeyCode::Char('q')
                            ) {
                                self.modal = Some(ActiveModal::Help);
                            }
                        }
                        ActiveModal::CommandPalette(mut palette) => {
                            match palette.handle_key(ke.code, 10) {
                                PaletteAction::Execute(act) => {
                                    return self.execute_action(act);
                                }
                                PaletteAction::Cancel => {}
                                _ => {
                                    self.modal = Some(ActiveModal::CommandPalette(palette));
                                }
                            }
                        }
                        ActiveModal::Confirm {
                            kind,
                            title,
                            target,
                            prompt,
                            mut yes_selected,
                        } => match handle_confirm_key(ke.code, &mut yes_selected) {
                            ConfirmResult::Yes => {
                                self.modal = Some(ActiveModal::Confirm {
                                    kind,
                                    title,
                                    target,
                                    prompt,
                                    yes_selected,
                                });
                                return self.execute_action(AxonAction::ConfirmYes);
                            }
                            ConfirmResult::Dismiss => {}
                            ConfirmResult::None => {
                                self.modal = Some(ActiveModal::Confirm {
                                    kind,
                                    title,
                                    target,
                                    prompt,
                                    yes_selected,
                                });
                            }
                        },
                        ActiveModal::Form { kind, mut form } => {
                            let res = handle_key_form_generic(&mut form, ke.code, |f| {
                                if f.validate() {
                                    FormKeyResult::Submit(())
                                } else {
                                    FormKeyResult::Consumed
                                }
                            });
                            match res {
                                FormKeyResult::Cancel => {}
                                FormKeyResult::Submit(()) => {
                                    self.modal = Some(ActiveModal::Form { kind, form });
                                    self.submit_active_form();
                                }
                                FormKeyResult::Consumed => {
                                    self.modal = Some(ActiveModal::Form { kind, form });
                                }
                            }
                        }
                    }
                    return false;
                }

                if self.search_active {
                    match ke.code {
                        KeyCode::Esc => {
                            self.search_active = false;
                            self.search_query.clear();
                        }
                        KeyCode::Enter => {
                            self.search_active = false;
                        }
                        KeyCode::Backspace => {
                            self.search_query.pop();
                        }
                        KeyCode::Char(c) => {
                            self.search_query.push(c);
                        }
                        _ => {}
                    }
                    return false;
                }

                if ke.modifiers.contains(KeyModifiers::CONTROL)
                    && matches!(ke.code, KeyCode::Char('p') | KeyCode::Char('P'))
                {
                    return self.execute_action(AxonAction::OpenCommandPalette);
                }

                let total = self.active_item_count();
                let vis = self.visible_table_rows();

                match ke.code {
                    KeyCode::Char('Q') => return true,
                    KeyCode::Char('q') if self.view != AxonView::TenantsQuotas => return true,
                    KeyCode::Char('q') if self.view == AxonView::TenantsQuotas => {
                        return self.execute_action(AxonAction::OpenSetQuotaForm);
                    }
                    KeyCode::Esc => {
                        if !self.search_query.is_empty() {
                            self.search_query.clear();
                        }
                    }
                    KeyCode::Tab => {
                        self.view = self.view.next();
                    }
                    KeyCode::BackTab => {
                        self.view = self.view.prev();
                    }
                    KeyCode::Char('1') => self.view = AxonView::QueuesStreams,
                    KeyCode::Char('2') => self.view = AxonView::WorkQueueDlq,
                    KeyCode::Char('3') => self.view = AxonView::TenantsQuotas,
                    KeyCode::Char('4') => self.view = AxonView::UsersApiKeys,
                    KeyCode::Char('5') => self.view = AxonView::ClusterRaft,
                    KeyCode::Up | KeyCode::Char('k') if self.view != AxonView::UsersApiKeys => {
                        self.active_viewport_mut().select_prev(total, vis);
                    }
                    KeyCode::Up => {
                        self.active_viewport_mut().select_prev(total, vis);
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        self.active_viewport_mut().select_next(total, vis);
                    }
                    KeyCode::PageUp => {
                        self.active_viewport_mut().page_up(total, vis);
                    }
                    KeyCode::PageDown => {
                        self.active_viewport_mut().page_down(total, vis);
                    }
                    KeyCode::Home => {
                        self.active_viewport_mut().select_home(total, vis);
                    }
                    KeyCode::End => {
                        self.active_viewport_mut().select_end(total, vis);
                    }
                    KeyCode::Char('/') => {
                        self.search_active = true;
                    }
                    KeyCode::Char(':') => {
                        return self.execute_action(AxonAction::OpenCommandPalette);
                    }
                    KeyCode::Char('?') => {
                        return self.execute_action(AxonAction::OpenHelp);
                    }
                    KeyCode::Char('R') => {
                        return self.execute_action(AxonAction::Refresh);
                    }
                    KeyCode::Char('n') => {
                        return self.execute_action(AxonAction::OpenCreateQueueForm);
                    }
                    KeyCode::Char('p') => {
                        return self.execute_action(AxonAction::OpenPublishForm);
                    }
                    KeyCode::Char('d') => {
                        if self.view == AxonView::UsersApiKeys {
                            return self.execute_action(AxonAction::ConfirmRevokeSelectedIdentity);
                        } else {
                            return self.execute_action(AxonAction::ConfirmDeleteQueue);
                        }
                    }
                    KeyCode::Char('r') => {
                        if self.view == AxonView::WorkQueueDlq {
                            return self.execute_action(AxonAction::OpenReplayDlqForm);
                        } else {
                            return self.execute_action(AxonAction::Refresh);
                        }
                    }
                    KeyCode::Char('c') => {
                        return self.execute_action(AxonAction::ClaimWorkQueueTask);
                    }
                    KeyCode::Char('a') => {
                        return self.execute_action(AxonAction::OpenAddAclForm);
                    }
                    KeyCode::Char('x') => {
                        return self.execute_action(AxonAction::ConfirmDeleteTenantAcl);
                    }
                    KeyCode::Char('k') => {
                        return self.execute_action(AxonAction::OpenCreateApiKeyForm);
                    }
                    KeyCode::Char('u') => {
                        return self.execute_action(AxonAction::OpenCreateUserForm);
                    }
                    KeyCode::Char('s') => {
                        return self.execute_action(AxonAction::OpenBrokerSettingsForm);
                    }
                    _ => {}
                }
                false
            }
        }
    }

    fn on_message(&mut self, msg: Self::Message) {
        match msg {
            WorkerEvent::Snapshot(snap) => {
                self.snapshot = *snap;
                let vis = self.visible_table_rows();
                let q_len = self.filtered_queues().len();
                let w_len = self.filtered_work_dlq_queues().len();
                let t_len = self.filtered_tenants().len();
                let i_len = self.filtered_identities().len();
                let s_len = self.filtered_shards().len();
                self.queues_vp.clamp(q_len, vis);
                self.work_dlq_vp.clamp(w_len, vis);
                self.tenants_vp.clamp(t_len, vis);
                self.identities_vp.clamp(i_len, vis);
                self.shards_vp.clamp(s_len, vis);
            }
            WorkerEvent::ActionResult {
                success,
                message,
                created_token,
                claimed_task,
            } => {
                if let Some(tok) = created_token {
                    self.last_created_api_key = Some(tok);
                }
                if let Some(task_info) = claimed_task {
                    self.recent_work_events.push(task_info);
                }
                self.set_toast(
                    message,
                    if success {
                        ToastLevel::Success
                    } else {
                        ToastLevel::Error
                    },
                );
            }
        }
    }

    fn on_tick(&mut self) {
        self.tick_count = self.tick_count.wrapping_add(1);
        if self.last_poll.elapsed() >= Duration::from_secs(2) {
            self.last_poll = Instant::now();
            self.send_worker(WorkerCommand::Refresh);
        }
    }

    fn tick_interval(&self) -> Duration {
        Duration::from_millis(500)
    }

    fn take_force_redraw(&mut self) -> bool {
        let f = self.force_redraw;
        self.force_redraw = false;
        f
    }

    fn render(&mut self, width: u16, height: u16) -> String {
        self.width = width;
        self.height = height;
        let w = width as usize;
        let h = height as usize;
        let body_h = h.saturating_sub(3).max(1);

        let main_view = match self.view {
            AxonView::QueuesStreams => self.build_queues_view(w, body_h),
            AxonView::WorkQueueDlq => self.build_work_dlq_view(w, body_h),
            AxonView::TenantsQuotas => self.build_tenants_view(w, body_h),
            AxonView::UsersApiKeys => self.build_identities_view(w, body_h),
            AxonView::ClusterRaft => self.build_cluster_view(w, body_h),
        };

        let root = UiNode::VStack(vec![
            (SizeSpec::Fixed(1), self.build_top_bar()),
            (SizeSpec::Fixed(1), self.build_status_strip()),
            (SizeSpec::Fill(1), main_view),
            (SizeSpec::Fixed(1), self.build_footer()),
        ]);

        let context_menu = self.context_menu.as_ref().map(|menu| ContextMenuSpec {
            menu: Rc::new(ContextMenu::new(menu.x, menu.y, menu.options.clone())),
            z_index: 30,
            on_select: Rc::new(AxonAction::ContextMenuSelect),
        });

        let screen = UiNode::Screen(ScreenSpec {
            root: Box::new(root),
            modal: self.build_modal_node(),
            context_menu,
            preserve_top_bar_on_modal: true,
        });

        let mut canvas = UiCanvas::new(w, h);
        canvas.render_root(&screen);
        let (frame, regions) = canvas.into_frame(true);
        self.touch_mgr.regions = regions;
        frame
    }
}

fn validate_positive_usize(val: &str) -> Result<(), String> {
    match val.trim().parse::<u64>() {
        Ok(n) if n > 0 => Ok(()),
        _ => Err("Must be a positive integer".to_string()),
    }
}

fn split_csv(input: &str) -> Vec<String> {
    input
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn build_action_buttons_line(buttons: &[(&str, &str, AxonAction)]) -> InteractiveLine<AxonAction> {
    let mut text = String::from(" ");
    let mut cursor_x = 1usize;
    let mut spans = Vec::new();

    for (label, color, action) in buttons {
        let vis = visible_len(label);
        spans.push((cursor_x..(cursor_x + vis), 3, action.clone()));
        text.push_str(&format!("{}{}\x1b[0m  ", color, label));
        cursor_x += vis + 2;
    }

    InteractiveLine { text, spans }
}

struct WorkerEndpointConfig {
    server: String,
    http_server: String,
    token: String,
    tenant: Option<String>,
    tls_insecure: bool,
    ca_cert: Option<String>,
}

fn worker_loop(
    cfg: WorkerEndpointConfig,
    cmd_rx: mpsc::Receiver<WorkerCommand>,
    ev_tx: mpsc::Sender<WorkerEvent>,
) {
    let WorkerEndpointConfig {
        mut server,
        mut http_server,
        mut token,
        mut tenant,
        tls_insecure,
        ca_cert,
    } = cfg;
    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            WorkerCommand::Refresh => {
                let snap = fetch_broker_snapshot(
                    &server,
                    &http_server,
                    &token,
                    tenant.as_deref(),
                    tls_insecure,
                    ca_cert.as_deref(),
                );
                let _ = ev_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
            }
            WorkerCommand::UpdateConfig {
                server: s,
                http_server: h,
                token: t,
                tenant: tn,
            } => {
                server = s;
                http_server = h;
                token = t;
                tenant = tn;
                let snap = fetch_broker_snapshot(
                    &server,
                    &http_server,
                    &token,
                    tenant.as_deref(),
                    tls_insecure,
                    ca_cert.as_deref(),
                );
                let _ = ev_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
            }
            other => {
                let ev = execute_worker_command(
                    &server,
                    &http_server,
                    &token,
                    tenant.as_deref(),
                    tls_insecure,
                    ca_cert.as_deref(),
                    other,
                );
                let _ = ev_tx.send(ev);
                let snap = fetch_broker_snapshot(
                    &server,
                    &http_server,
                    &token,
                    tenant.as_deref(),
                    tls_insecure,
                    ca_cert.as_deref(),
                );
                let _ = ev_tx.send(WorkerEvent::Snapshot(Box::new(snap)));
            }
        }
    }
}

fn execute_worker_command(
    server: &str,
    http_server: &str,
    token: &str,
    tenant: Option<&str>,
    tls_insecure: bool,
    ca_cert: Option<&str>,
    cmd: WorkerCommand,
) -> WorkerEvent {
    let cp = build_control_plane_client(http_server, Some(token), tenant, tls_insecure, ca_cert);
    let tcp_admin = |req_val: &ConfigValue| -> Result<Vec<u8>, String> {
        let mut client = SimpleClient::connect(server, token, tenant).map_err(|e| e.to_string())?;
        let resp = client
            .request(StandardOpcode::Admin, json_codec::to_vec(req_val))
            .map_err(|e| e.to_string())?;
        Ok(resp.payload)
    };
    let run_admin_mutation = |is_delete: bool,
                              path: &str,
                              req_val: &ConfigValue,
                              ok_msg: String,
                              err_prefix: &str|
     -> WorkerEvent {
        let method = if is_delete { "DELETE" } else { "POST" };
        let res = match try_http_json(&cp, method, path, Some(req_val)) {
            Ok(_) => Ok(()),
            Err(HttpAttemptError::Authoritative(msg)) => Err(msg),
            Err(HttpAttemptError::Transport(_)) => tcp_admin(req_val).map(|_| ()),
        };

        match res {
            Ok(()) => WorkerEvent::ActionResult {
                success: true,
                message: ok_msg,
                created_token: None,
                claimed_task: None,
            },
            Err(e) => WorkerEvent::ActionResult {
                success: false,
                message: format!("{err_prefix}: {e}"),
                created_token: None,
                claimed_task: None,
            },
        }
    };

    match cmd {
        WorkerCommand::CreateQueue {
            name,
            queue_type,
            max_messages,
            overflow_policy,
            dlq,
            partitions,
        } => {
            let mut req_val = json!({
                "action": "create_queue",
                "name": name.clone(),
                "queue_type": queue_type,
                "max_messages": max_messages as i64,
                "overflow_policy": overflow_policy
            });
            if let Some(d) = dlq {
                req_val["dlq"] = ConfigValue::String(d);
            }
            if let Some(p) = partitions {
                req_val["partitions"] = ConfigValue::Integer(p as i64);
            }
            run_admin_mutation(
                false,
                "/api/queues",
                &req_val,
                format!("Created queue '{}'", name),
                "Failed to create queue",
            )
        }
        WorkerCommand::DeleteQueue { name } => {
            let req_val = json!({
                "action": "delete_queue",
                "name": name.clone()
            });
            run_admin_mutation(
                true,
                "/api/queues",
                &req_val,
                format!("Deleted queue '{}'", name),
                "Failed to delete queue",
            )
        }
        WorkerCommand::PublishMessage {
            queue,
            topic,
            payload,
            retain,
        } => {
            let mut client = match SimpleClient::connect(server, token, tenant) {
                Ok(c) => c,
                Err(e) => {
                    return WorkerEvent::ActionResult {
                        success: false,
                        message: format!("Connection error: {}", e),
                        created_token: None,
                        claimed_task: None,
                    };
                }
            };
            let req_val = json!({
                "queue": queue.clone(),
                "topic": topic,
                "payload": payload,
                "retain": retain
            });
            match client.request(StandardOpcode::Publish, json_codec::to_vec(&req_val)) {
                Ok(_) => WorkerEvent::ActionResult {
                    success: true,
                    message: format!("Published message to '{}'", queue),
                    created_token: None,
                    claimed_task: None,
                },
                Err(e) => WorkerEvent::ActionResult {
                    success: false,
                    message: format!("Publish failed: {}", e),
                    created_token: None,
                    claimed_task: None,
                },
            }
        }
        WorkerCommand::ReplayDlq {
            dlq_queue,
            target_queue,
        } => {
            let req_val = json!({
                "action": "replay_dlq",
                "dlq_name": dlq_queue.clone(),
                "target_queue": target_queue.clone()
            });
            let res = match try_http_json(&cp, "POST", "/admin/dlq/replay", Some(&req_val)) {
                Ok(v) => Ok(json_codec::to_string(&v)),
                Err(HttpAttemptError::Authoritative(msg)) => Err(msg),
                Err(HttpAttemptError::Transport(_)) => {
                    tcp_admin(&req_val).map(|b| String::from_utf8_lossy(&b).to_string())
                }
            };
            match res {
                Ok(detail) => {
                    let summary = format!("Replayed '{}' -> '{}'", dlq_queue, target_queue);
                    WorkerEvent::ActionResult {
                        success: true,
                        message: summary.clone(),
                        created_token: None,
                        claimed_task: Some(format!("{} ({})", summary, detail)),
                    }
                }
                Err(e) => WorkerEvent::ActionResult {
                    success: false,
                    message: format!("DLQ replay failed: {}", e),
                    created_token: None,
                    claimed_task: None,
                },
            }
        }
        WorkerCommand::ClaimTask { queue, auto_ack } => {
            let mut client = match SimpleClient::connect(server, token, tenant) {
                Ok(c) => c,
                Err(e) => {
                    return WorkerEvent::ActionResult {
                        success: false,
                        message: format!("Connection error: {}", e),
                        created_token: None,
                        claimed_task: None,
                    };
                }
            };
            let sub_val = json!({
                "queue": queue.clone(),
                "pattern": ""
            });
            if let Err(e) = client.request(StandardOpcode::Subscribe, json_codec::to_vec(&sub_val))
            {
                return WorkerEvent::ActionResult {
                    success: false,
                    message: format!("Subscribe failed: {}", e),
                    created_token: None,
                    claimed_task: None,
                };
            }
            match client.read_frame_timeout(Duration::from_millis(800)) {
                Ok(f) if f.opcode == StandardOpcode::Deliver && f.payload.len() >= 10 => {
                    let q_len = u16::from_be_bytes([f.payload[0], f.payload[1]]) as usize;
                    let m_start = 2 + q_len;
                    if f.payload.len() >= m_start + 8 {
                        let msg_id = u64::from_be_bytes(
                            f.payload[m_start..m_start + 8].try_into().unwrap_or([0; 8]),
                        );
                        let body = String::from_utf8_lossy(&f.payload[m_start + 8..]).to_string();
                        if auto_ack {
                            let ack_val = json!({
                                "queue": queue.clone(),
                                "message_id": msg_id as i64
                            });
                            let _ =
                                client.request(StandardOpcode::Ack, json_codec::to_vec(&ack_val));
                        }
                        let summary = format!("Job #{} from '{}': {}", msg_id, queue, body);
                        WorkerEvent::ActionResult {
                            success: true,
                            message: format!("Claimed & ACKed Job #{}", msg_id),
                            created_token: None,
                            claimed_task: Some(summary),
                        }
                    } else {
                        WorkerEvent::ActionResult {
                            success: false,
                            message: "Malformed delivery frame".to_string(),
                            created_token: None,
                            claimed_task: None,
                        }
                    }
                }
                _ => WorkerEvent::ActionResult {
                    success: false,
                    message: format!("No task available in '{}'", queue),
                    created_token: None,
                    claimed_task: None,
                },
            }
        }
        WorkerCommand::SetTenantQuota {
            tenant_id,
            max_queues,
            max_connections,
            max_rate_bps,
        } => {
            let req_val = json!({
                "action": "set_tenant_quotas",
                "tenant_id": tenant_id.clone(),
                "quotas": {
                    "max_queues": max_queues as i64,
                    "max_storage_bytes": 1_073_741_824i64,
                    "max_publish_rate_bytes_per_sec": max_rate_bps as i64,
                    "max_connections": max_connections as i64,
                    "max_inflight_leases": 500i64
                }
            });
            run_admin_mutation(
                false,
                "/api/tenants",
                &req_val,
                format!("Updated quotas for tenant '{}'", tenant_id),
                "Set quota failed",
            )
        }
        WorkerCommand::AddAclRule {
            tenant_id,
            role,
            permissions,
            pattern,
        } => {
            let req_val = json!({
                "action": "set_acl",
                "tenant_id": tenant_id.clone(),
                "role": role.clone(),
                "permissions": permissions,
                "pattern": pattern
            });
            run_admin_mutation(
                false,
                "/api/roles",
                &req_val,
                format!("Added ACL rule for {}/{}", tenant_id, role),
                "Set ACL failed",
            )
        }
        WorkerCommand::DeleteTenantAcl { tenant_id } => {
            let req_val = json!({
                "action": "delete_tenant_acl",
                "tenant_id": tenant_id.clone()
            });
            run_admin_mutation(
                true,
                "/api/roles",
                &req_val,
                format!("Deleted ACLs for tenant '{}'", tenant_id),
                "Delete ACL failed",
            )
        }
        WorkerCommand::CreateApiKey {
            name,
            tenant_id,
            role,
            permissions,
        } => {
            let req_val = json!({
                "action": "create_api_key",
                "name": name.clone(),
                "tenant_id": tenant_id,
                "role": role,
                "permissions": permissions
            });
            let res = match try_http_json(&cp, "POST", "/api/apikeys", Some(&req_val)) {
                Ok(v) => Ok(v),
                Err(HttpAttemptError::Authoritative(msg)) => Err(msg),
                Err(HttpAttemptError::Transport(_)) => tcp_admin(&req_val).and_then(|b| {
                    json_codec::from_slice::<ConfigValue>(&b).map_err(|e| e.to_string())
                }),
            };
            match res {
                Ok(parsed) => {
                    let tok = parsed["api_key"].as_str().map(|s| s.to_string());
                    WorkerEvent::ActionResult {
                        success: true,
                        message: format!("Created API key '{}'", name),
                        created_token: tok,
                        claimed_task: None,
                    }
                }
                Err(e) => WorkerEvent::ActionResult {
                    success: false,
                    message: format!("Create API key failed: {}", e),
                    created_token: None,
                    claimed_task: None,
                },
            }
        }
        WorkerCommand::RevokeApiKey { id_or_name } => {
            let req_val = json!({
                "action": "revoke_api_key",
                "id_or_name": id_or_name.clone()
            });
            run_admin_mutation(
                true,
                "/api/apikeys",
                &req_val,
                format!("Revoked API key '{}'", id_or_name),
                "Revoke API key failed",
            )
        }
        WorkerCommand::CreateUser {
            name,
            password,
            tenant_id,
            role,
            permissions,
        } => {
            let req_val = json!({
                "action": "create_user",
                "name": name.clone(),
                "password": password,
                "tenant_id": tenant_id,
                "role": role,
                "permissions": permissions
            });
            run_admin_mutation(
                false,
                "/api/users",
                &req_val,
                format!("Created user '{}'", name),
                "Create user failed",
            )
        }
        WorkerCommand::RemoveUser { name } => {
            let req_val = json!({
                "action": "remove_user",
                "name": name.clone()
            });
            run_admin_mutation(
                true,
                "/api/users",
                &req_val,
                format!("Removed user '{}'", name),
                "Remove user failed",
            )
        }
        WorkerCommand::Refresh | WorkerCommand::UpdateConfig { .. } => WorkerEvent::ActionResult {
            success: true,
            message: "Refreshed".to_string(),
            created_token: None,
            claimed_task: None,
        },
    }
}

pub fn fetch_broker_snapshot(
    server: &str,
    http_server: &str,
    token: &str,
    tenant: Option<&str>,
    tls_insecure: bool,
    ca_cert: Option<&str>,
) -> BrokerSnapshot {
    let probe_cp = build_control_plane_client(http_server, None, None, tls_insecure, ca_cert);
    let cp = build_control_plane_client(http_server, Some(token), tenant, tls_insecure, ca_cert);

    let mut snap = BrokerSnapshot {
        healthz: probe_cp
            .request_raw("GET", "/healthz", None)
            .map(|r| String::from_utf8_lossy(&r.body).trim().to_string())
            .unwrap_or_else(|_| "UNREACHABLE".to_string()),
        readyz: probe_cp
            .request_raw("GET", "/readyz", None)
            .map(|r| String::from_utf8_lossy(&r.body).trim().to_string())
            .unwrap_or_else(|_| "UNREACHABLE".to_string()),
        ..Default::default()
    };

    if let Ok(ConfigValue::Array(arr)) = cp.get_json::<ConfigValue>("/api/queues") {
        snap.connected = true;
        for item in arr {
            snap.queues.push(QueueSummary {
                name: item["name"].as_str().unwrap_or_default().to_string(),
                queue_type: item["type"]
                    .as_str()
                    .or_else(|| item["queue_type"].as_str())
                    .unwrap_or("pubsub")
                    .to_string(),
                messages: item["messages"].as_usize().unwrap_or(0),
                partitions: item["partitions"].as_usize(),
                dlq: item["dlq"].as_str().map(|s| s.to_string()),
                overflow: item["overflow"]
                    .as_str()
                    .unwrap_or("DropOldest")
                    .to_string(),
            });
        }
    }

    if let Ok(val) = cp.get_json::<ConfigValue>("/api/tenants") {
        snap.connected = true;
        let mut usage_map = std::collections::BTreeMap::new();
        if let Some(arr) = val["storage_usage"].as_array() {
            for pair in arr {
                if let Some(t_id) = pair[0].as_str() {
                    let bytes = pair[1].as_usize().unwrap_or(0);
                    usage_map.insert(t_id.to_string(), bytes);
                }
            }
        }
        if let Some(arr) = val["quotas"].as_array() {
            for pair in arr {
                if let Some(t_id) = pair[0].as_str() {
                    let q_obj = &pair[1];
                    snap.tenants.push(TenantSummary {
                        tenant_id: t_id.to_string(),
                        max_queues: q_obj["max_queues"].as_usize().unwrap_or(1000),
                        max_connections: q_obj["max_connections"].as_usize().unwrap_or(1000),
                        max_publish_rate_bps: q_obj["max_publish_rate_bytes_per_sec"]
                            .as_u64()
                            .unwrap_or(52_428_800),
                        max_storage_bytes: q_obj["max_storage_bytes"]
                            .as_usize()
                            .unwrap_or(1_073_741_824),
                        storage_used_bytes: usage_map.get(t_id).copied().unwrap_or(0),
                        max_inflight_leases: q_obj["max_inflight_leases"].as_usize().unwrap_or(500),
                    });
                }
            }
        }
    }

    if snap.tenants.is_empty() {
        snap.tenants.push(TenantSummary {
            tenant_id: tenant.unwrap_or("default").to_string(),
            max_queues: 1000,
            max_connections: 1000,
            max_publish_rate_bps: 52_428_800,
            max_storage_bytes: 1_073_741_824,
            storage_used_bytes: 0,
            max_inflight_leases: 500,
        });
    }

    if let Ok(val) = cp.get_json::<ConfigValue>("/api/roles")
        && let Some(rules) = val["rules"].as_array()
    {
        for r in rules {
            let perms = r["permissions"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            snap.acl_rules.push(AclRuleSummary {
                tenant_id: r["tenant_id"].as_str().unwrap_or("*").to_string(),
                role: r["role"].as_str().unwrap_or_default().to_string(),
                permissions: perms,
                pattern: r["pattern"].as_str().unwrap_or("*").to_string(),
            });
        }
    }

    if let Ok(ConfigValue::Array(arr)) = cp.get_json::<ConfigValue>("/api/apikeys") {
        for k in arr {
            let perms = k["permissions"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            snap.identities.push(IdentityEntry {
                kind: IdentityKind::ApiKey,
                id: k["id"].as_str().unwrap_or_default().to_string(),
                name: k["name"].as_str().unwrap_or_default().to_string(),
                tenant_id: k["tenant_id"].as_str().unwrap_or("*").to_string(),
                role: k["role"].as_str().unwrap_or("readonly").to_string(),
                permissions: perms,
                created_at_ms: k["created_at_ms"].as_u64().unwrap_or(0),
            });
        }
    }

    if let Ok(ConfigValue::Array(arr)) = cp.get_json::<ConfigValue>("/api/users") {
        for u in arr {
            let perms = u["permissions"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            snap.identities.push(IdentityEntry {
                kind: IdentityKind::User,
                id: String::new(),
                name: u["name"].as_str().unwrap_or_default().to_string(),
                tenant_id: u["tenant_id"].as_str().unwrap_or("*").to_string(),
                role: u["role"].as_str().unwrap_or("readonly").to_string(),
                permissions: perms,
                created_at_ms: u["created_at_ms"].as_u64().unwrap_or(0),
            });
        }
    }

    let cluster_val = match try_http_json(&cp, "GET", "/api/cluster", None) {
        Ok(v) => Some(v),
        Err(HttpAttemptError::Authoritative(_)) => None,
        Err(HttpAttemptError::Transport(_)) => (|| {
            let mut client = SimpleClient::connect(server, token, tenant).ok()?;
            let req = json_codec::to_vec(&json!({ "action": "cluster_status" }));
            let resp = client.request(StandardOpcode::Admin, req).ok()?;
            json_codec::from_slice::<ConfigValue>(&resp.payload).ok()
        })(),
    };
    if let Some(val) = cluster_val {
        snap.connected = true;
        let info = if val.get("cluster_info").is_some() {
            &val["cluster_info"]
        } else {
            &val
        };
        snap.node_id = info["node_id"].as_u64().unwrap_or(1);
        snap.leader_id = info["leader"].as_u64();
        if let Some(mem) = info["membership"].as_array() {
            snap.membership = mem.iter().filter_map(|v| v.as_u64()).collect();
        }
        if let Some(ts) = info["total_shards"].as_usize() {
            snap.total_shards = ts;
        }
        if let Some(shards) = info["shards"].as_array() {
            for s in shards {
                let reps = s["replica_node_ids"]
                    .as_array()
                    .map(|a| a.iter().filter_map(|v| v.as_u64()).collect())
                    .unwrap_or_default();
                snap.shards.push(ShardSummary {
                    shard_id: s["shard_id"].as_usize().unwrap_or(0),
                    leader_node_id: s["leader_node_id"].as_u64().unwrap_or(1),
                    replica_node_ids: reps,
                });
            }
        }
    }

    snap.status_message = if snap.connected {
        "Connected".to_string()
    } else {
        "Offline".to_string()
    };
    snap
}

#[cfg(test)]
mod tests {
    use super::*;
    use webergency_stack_core::cli::tui::{KeyEvent, MouseEvent, strip_ansi};

    fn sample_app() -> AxonTuiApp {
        let mut app = AxonTuiApp::new(
            "127.0.0.1:8884".to_string(),
            "127.0.0.1:8886".to_string(),
            "dev-admin-token-12345".to_string(),
            None,
            None,
        );
        app.on_message(WorkerEvent::Snapshot(Box::new(BrokerSnapshot {
            connected: true,
            status_message: "Connected".to_string(),
            healthz: "OK".to_string(),
            readyz: "OK".to_string(),
            node_id: 1,
            leader_id: Some(1),
            membership: vec![1, 2, 3],
            total_shards: 360,
            shards: vec![
                ShardSummary {
                    shard_id: 0,
                    leader_node_id: 1,
                    replica_node_ids: vec![1, 2, 3],
                },
                ShardSummary {
                    shard_id: 1,
                    leader_node_id: 2,
                    replica_node_ids: vec![2, 3, 1],
                },
            ],
            queues: vec![
                QueueSummary {
                    name: "orders.stream".to_string(),
                    queue_type: "stream".to_string(),
                    messages: 420,
                    partitions: Some(8),
                    dlq: None,
                    overflow: "DropOldest".to_string(),
                },
                QueueSummary {
                    name: "billing.jobs".to_string(),
                    queue_type: "work_queue".to_string(),
                    messages: 17,
                    partitions: None,
                    dlq: Some("billing.dlq".to_string()),
                    overflow: "RejectPublish".to_string(),
                },
            ],
            tenants: vec![TenantSummary {
                tenant_id: "acme-corp".to_string(),
                max_queues: 500,
                max_connections: 250,
                max_publish_rate_bps: 10_485_760,
                max_storage_bytes: 1_073_741_824,
                storage_used_bytes: 2_097_152,
                max_inflight_leases: 500,
            }],
            acl_rules: vec![AclRuleSummary {
                tenant_id: "acme-corp".to_string(),
                role: "developer".to_string(),
                permissions: vec!["publish".to_string(), "consume".to_string()],
                pattern: "orders.*".to_string(),
            }],
            identities: vec![
                IdentityEntry {
                    kind: IdentityKind::User,
                    id: String::new(),
                    name: "alice".to_string(),
                    tenant_id: "acme-corp".to_string(),
                    role: "developer".to_string(),
                    permissions: vec!["publish".to_string(), "consume".to_string()],
                    created_at_ms: 1700000000000,
                },
                IdentityEntry {
                    kind: IdentityKind::ApiKey,
                    id: "key-01".to_string(),
                    name: "ci-worker".to_string(),
                    tenant_id: "acme-corp".to_string(),
                    role: "readonly".to_string(),
                    permissions: vec!["state:read".to_string()],
                    created_at_ms: 1700000000000,
                },
            ],
        })));
        app
    }

    #[test]
    fn test_axon_tui_all_five_views_render() {
        let mut app = sample_app();

        for view in AxonView::ALL {
            app.execute_action(AxonAction::SwitchView(view));
            let frame = app.render(120, 34);
            let clean = strip_ansi(&frame);
            assert!(clean.contains("AXON BROKER"));
            assert!(!app.touch_mgr.regions.is_empty());
            match view {
                AxonView::QueuesStreams => {
                    assert!(clean.contains("orders.stream"));
                    assert!(clean.contains("Queue & Stream Inspector"));
                }
                AxonView::WorkQueueDlq => {
                    assert!(clean.contains("billing.jobs"));
                    assert!(clean.contains("Replay DLQ"));
                }
                AxonView::TenantsQuotas => {
                    assert!(clean.contains("acme-corp"));
                    assert!(clean.contains("Quotas & ACL Rules"));
                }
                AxonView::UsersApiKeys => {
                    assert!(clean.contains("alice"));
                    assert!(clean.contains("ci-worker"));
                }
                AxonView::ClusterRaft => {
                    assert!(clean.contains("shard-000"));
                    assert!(clean.contains("Raft Consensus & Health Probes"));
                }
            }
        }
    }

    #[test]
    fn test_axon_tui_modals_forms_palette_help_and_mouse_hit_testing() {
        let mut app = sample_app();
        let _ = app.render(120, 34);

        // 1. Open Help modal via '?'
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char('?'),
            KeyModifiers::NONE,
        )));
        let help_frame = strip_ansi(&app.render(120, 34));
        assert!(help_frame.contains("Keyboard & Mouse Shortcuts"));
        app.on_event(Event::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)));
        assert!(app.modal.is_none());

        // 2. Open Command Palette via ':' and filter for "Raft"
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char(':'),
            KeyModifiers::NONE,
        )));
        let pal_frame = strip_ansi(&app.render(120, 34));
        assert!(pal_frame.contains("Axon Command Palette"));
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char('R'),
            KeyModifiers::NONE,
        )));
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char('a'),
            KeyModifiers::NONE,
        )));
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char('f'),
            KeyModifiers::NONE,
        )));
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Char('t'),
            KeyModifiers::NONE,
        )));
        app.on_event(Event::Key(KeyEvent::new(
            KeyCode::Enter,
            KeyModifiers::NONE,
        )));
        assert_eq!(app.view, AxonView::ClusterRaft);

        // 3. Open Create Queue form, test validation & submission
        app.execute_action(AxonAction::OpenCreateQueueForm);
        let form_frame = strip_ansi(&app.render(120, 34));
        assert!(form_frame.contains("Create Queue or Stream"));
        app.execute_action(AxonAction::FormSubmit);
        assert!(app.modal.is_none());

        // 4. Open Delete Queue confirmation modal
        app.execute_action(AxonAction::SwitchView(AxonView::QueuesStreams));
        app.execute_action(AxonAction::ConfirmDeleteQueue);
        let confirm_frame = strip_ansi(&app.render(120, 34));
        assert!(confirm_frame.contains("Delete Queue"));
        app.execute_action(AxonAction::ConfirmNo);
        assert!(app.modal.is_none());

        // 5. Right-click context menu & left-click hit testing on top tab bar
        app.on_event(Event::Mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Right),
            column: 20,
            row: 8,
        }));
        let menu_frame = strip_ansi(&app.render(120, 34));
        assert!(menu_frame.contains("Create Queue"));

        // Click on a registered top-bar tab region
        let tab_region = app
            .touch_mgr
            .regions
            .iter()
            .find(|r| matches!(r.action, AxonAction::SwitchView(AxonView::TenantsQuotas)))
            .cloned()
            .expect("TenantsQuotas tab region registered");
        app.context_menu = None;
        let _ = app.render(120, 34);
        app.on_event(Event::Mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: tab_region.bounds_x.start as u16 + 1,
            row: tab_region.bounds_y.start as u16,
        }));
        assert_eq!(app.view, AxonView::TenantsQuotas);
    }

    #[test]
    fn test_axon_tui_spawn_threads_tls_flags_and_propagates_http_4xx_without_tcp_fallback() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;

        let closed_listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        let closed_addr = closed_listener
            .local_addr()
            .expect("closed addr")
            .to_string();
        drop(closed_listener);

        let (app, _rx) = AxonTuiApp::spawn(
            closed_addr.clone(),
            closed_addr,
            "tok".to_string(),
            Some("acme".to_string()),
            true,
            Some("/tmp/axon-custom-ca.pem".to_string()),
        );
        assert!(app.tls_insecure);
        assert_eq!(app.ca_cert.as_deref(), Some("/tmp/axon-custom-ca.pem"));
        drop(app);

        let http_listener = TcpListener::bind("127.0.0.1:0").expect("bind mock http");
        let http_addr = http_listener.local_addr().expect("http addr").to_string();

        let tcp_listener = TcpListener::bind("127.0.0.1:0").expect("bind mock tcp");
        tcp_listener
            .set_nonblocking(true)
            .expect("set_nonblocking on mock tcp");
        let tcp_addr = tcp_listener.local_addr().expect("tcp addr").to_string();

        let http_thread = std::thread::spawn(move || {
            let (mut stream, _) = http_listener.accept().expect("accept http");
            let mut reader = BufReader::new(&mut stream);
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if line == "\r\n" || line == "\n" {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':')
                            && k.trim().eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse::<usize>().unwrap_or(0);
                        }
                    }
                }
            }
            if content_len > 0 {
                let mut body = vec![0u8; content_len];
                let _ = reader.read_exact(&mut body);
            }
            let body = r#"{"error":"invalid bearer token"}"#;
            let resp = format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).expect("write 401");
            let _ = stream.flush();
        });

        let ev = execute_worker_command(
            &tcp_addr,
            &http_addr,
            "expired-token",
            Some("acme"),
            true,
            Some("/tmp/axon-custom-ca.pem"),
            WorkerCommand::CreateQueue {
                name: "events".to_string(),
                queue_type: "pubsub".to_string(),
                max_messages: 1000,
                overflow_policy: "drop-oldest".to_string(),
                dlq: None,
                partitions: None,
            },
        );

        match ev {
            WorkerEvent::ActionResult {
                success, message, ..
            } => {
                assert!(!success);
                assert!(
                    message.contains("invalid bearer token"),
                    "expected 401 error message, got: {message}"
                );
            }
            other => panic!("expected ActionResult, got {other:?}"),
        }
        assert!(
            tcp_listener.accept().is_err(),
            "TCP fallback listener must not receive any connection on authoritative HTTP 4xx"
        );

        http_thread.join().expect("join http thread");
    }
}
