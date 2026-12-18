use std::collections::VecDeque;
use std::env;
use std::fs;
use std::future::Future;
use std::io::ErrorKind;
use std::io::Write as _;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::{symlink, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{anyhow, bail, Context, Result};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::config::{Config, RecoveryConfig, RecoveryDaemonInstanceConfig};
use pool_runtime::node::{NodeStatus, WalletAddressResponse, WalletBalance};
use pool_runtime::pgdb::{
    connect_payout_inspection_client, load_inflight_payout_sends, release_payout_sweep_lock,
    try_acquire_payout_sweep_lock, InflightPayoutSends,
};

const MAX_OPERATIONS: usize = 32;
const SYSTEMD_SOCKET_FD: i32 = 3;
const STATUS_WAIT_RETRY: Duration = Duration::from_secs(2);
const STATUS_WAIT_TIMEOUT: Duration = Duration::from_secs(120);
const STATUS_CACHE_TTL: Duration = Duration::from_secs(5);
// Finish refreshing before the five-second freshness limit expires. Matching
// the TTL left a gap where status requests paid the full daemon-probe latency.
const STATUS_REFRESH_INTERVAL: Duration = Duration::from_secs(2);
const WALLET_AUTOLOAD_RETRY_INTERVAL: Duration = Duration::from_secs(60);
const MANAGED_PATH_ROOTS: &[&str] = &[
    "/var/lib/blocknet",
    "/var/lib/blocknet-primary",
    "/var/lib/blocknet-standby",
];

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryInstanceId {
    Primary,
    Standby,
}

#[derive(Deserialize)]
struct WalletOutputsSummary {
    chain_height: u64,
    synced_height: u64,
    total: u64,
    unspent: u64,
    pending: u64,
}

impl RecoveryInstanceId {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Standby => "standby",
        }
    }

    pub(crate) fn other(self) -> Self {
        match self {
            Self::Primary => Self::Standby,
            Self::Standby => Self::Primary,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryInstanceState {
    Stopped,
    Starting,
    Syncing,
    Ready,
    Degraded,
    Failed,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryOperationState {
    Running,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryOperationKind {
    PausePayouts,
    ResumePayouts,
    StartStandbySync,
    RebuildStandbyWallet,
    Cutover,
    PurgeInactiveDaemon,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryWalletStatus {
    pub loaded: bool,
    pub address: Option<String>,
    pub synced_height: Option<u64>,
    pub chain_height: Option<u64>,
    pub outputs_total: Option<u64>,
    pub outputs_unspent: Option<u64>,
    pub outputs_pending: Option<u64>,
    pub spendable: Option<u64>,
    pub pending_unconfirmed: Option<u64>,
    pub pending_unconfirmed_eta: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryInstanceStatus {
    pub instance: RecoveryInstanceId,
    pub service: String,
    pub api: String,
    pub wallet_path: String,
    pub data_dir: String,
    pub service_state: String,
    pub state: RecoveryInstanceState,
    pub reachable: bool,
    pub cookie_present: bool,
    pub chain_height: Option<u64>,
    pub peers: Option<i64>,
    pub syncing: Option<bool>,
    pub wallet: RecoveryWalletStatus,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryOperation {
    pub id: u64,
    pub kind: RecoveryOperationKind,
    pub target: Option<RecoveryInstanceId>,
    pub state: RecoveryOperationState,
    pub started_at: Option<SystemTime>,
    pub finished_at: Option<SystemTime>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryStatus {
    pub enabled: bool,
    pub payouts_paused: bool,
    pub payout_pause_file: String,
    pub secret_configured: bool,
    pub proxy_target: Option<RecoveryInstanceId>,
    pub active_cookie_target: Option<RecoveryInstanceId>,
    pub active_instance: Option<RecoveryInstanceId>,
    pub warning: Option<String>,
    pub instances: Vec<RecoveryInstanceStatus>,
    pub operations: Vec<RecoveryOperation>,
}

impl RecoveryStatus {
    pub fn disabled(payout_pause_file: &str) -> Self {
        Self {
            enabled: false,
            payouts_paused: Path::new(payout_pause_file.trim()).exists(),
            payout_pause_file: payout_pause_file.to_string(),
            secret_configured: false,
            proxy_target: None,
            active_cookie_target: None,
            active_instance: None,
            warning: Some("recovery controls are disabled in config".to_string()),
            instances: Vec::new(),
            operations: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
struct RecoverySecret {
    mnemonic: String,
    password: String,
}

#[derive(Deserialize)]
struct DaemonWalletLoadResponse {
    loaded: bool,
    address: String,
}

#[derive(Serialize, Deserialize)]
#[serde(default)]
struct PersistedRecoveryState {
    next_operation_id: u64,
    operations: VecDeque<RecoveryOperation>,
}

impl Default for PersistedRecoveryState {
    fn default() -> Self {
        Self {
            next_operation_id: 1,
            operations: VecDeque::new(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum RecoveryAgentRequest {
    Status,
    PayoutsPause,
    PayoutsResume,
    StandbyStartSync,
    StandbyRebuildWallet,
    Cutover { target: RecoveryInstanceId },
    InactivePurgeResync,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
enum RecoveryAgentResult {
    Status { status: RecoveryStatus },
    Operation { operation: RecoveryOperation },
}

#[derive(Serialize, Deserialize)]
struct RecoveryAgentEnvelope {
    ok: bool,
    #[serde(default)]
    result: Option<RecoveryAgentResult>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Clone)]
pub struct RecoveryAgentClient {
    socket_path: PathBuf,
}

impl RecoveryAgentClient {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: path.into(),
        }
    }

    pub async fn status(&self) -> Result<RecoveryStatus> {
        match self.send(RecoveryAgentRequest::Status).await? {
            RecoveryAgentResult::Status { status } => Ok(status),
            _ => bail!("recovery agent returned unexpected response"),
        }
    }

    pub async fn pause_payouts(&self) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::PayoutsPause)
            .await
    }

    pub async fn resume_payouts(&self) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::PayoutsResume)
            .await
    }

    pub async fn start_inactive_sync(&self) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::StandbyStartSync)
            .await
    }

    pub async fn rebuild_inactive_wallet(&self) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::StandbyRebuildWallet)
            .await
    }

    pub async fn cutover(&self, target: RecoveryInstanceId) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::Cutover { target })
            .await
    }

    pub async fn purge_inactive_daemon(&self) -> Result<RecoveryOperation> {
        self.expect_operation(RecoveryAgentRequest::InactivePurgeResync)
            .await
    }

    async fn expect_operation(&self, request: RecoveryAgentRequest) -> Result<RecoveryOperation> {
        match self.send(request).await? {
            RecoveryAgentResult::Operation { operation } => Ok(operation),
            _ => bail!("recovery agent returned unexpected response"),
        }
    }

    async fn send(&self, request: RecoveryAgentRequest) -> Result<RecoveryAgentResult> {
        if self.socket_path.as_os_str().is_empty() {
            bail!("recovery agent socket path is not configured");
        }
        let mut stream = UnixStream::connect(&self.socket_path)
            .await
            .with_context(|| format!("connect {}", self.socket_path.display()))?;
        let payload = serde_json::to_vec(&request).context("serialize recovery agent request")?;
        stream
            .write_all(&payload)
            .await
            .context("write recovery request")?;
        stream
            .write_all(b"\n")
            .await
            .context("write recovery request newline")?;

        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .context("read recovery response")?;
        if read == 0 {
            bail!("recovery agent closed connection without a response");
        }
        let envelope: RecoveryAgentEnvelope =
            serde_json::from_str(line.trim_end()).context("decode recovery response")?;
        if !envelope.ok {
            bail!(
                "{}",
                envelope
                    .error
                    .unwrap_or_else(|| "recovery agent request failed".to_string())
            );
        }
        envelope
            .result
            .ok_or_else(|| anyhow!("recovery agent returned an empty response"))
    }
}

pub struct RecoveryAgent {
    cfg: Config,
    http: reqwest::Client,
    state: Mutex<PersistedRecoveryState>,
    status_cache: Mutex<Option<CachedRecoveryStatus>>,
    wallet_autoload_retry_after: Mutex<[Option<Instant>; 2]>,
}

struct CachedRecoveryStatus {
    status: RecoveryStatus,
    captured_at: Instant,
}

impl RecoveryAgent {
    pub async fn new(cfg: Config) -> Result<Arc<Self>> {
        let mut persisted = load_persisted_state(Path::new(cfg.recovery.state_path.trim()))?;
        let now = SystemTime::now();
        for operation in persisted.operations.iter_mut() {
            if operation.state == RecoveryOperationState::Running {
                operation.state = RecoveryOperationState::Failed;
                operation.finished_at = Some(now);
                operation.message =
                    Some("recovery agent restarted before operation completed".to_string());
            }
        }

        Ok(Arc::new(Self {
            cfg,
            http: reqwest::Client::builder()
                .build()
                .context("build recovery daemon http client")?,
            state: Mutex::new(persisted),
            status_cache: Mutex::new(None),
            wallet_autoload_retry_after: Mutex::new([None, None]),
        }))
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        let listener = bind_recovery_listener(self.cfg.recovery.socket_path.trim())?;
        tracing::info!(
            socket = self.cfg.recovery.socket_path.trim(),
            "recovery agent listening"
        );

        let refresh_agent = Arc::clone(&self);
        tokio::spawn(async move {
            refresh_agent.status_refresh_loop().await;
        });

        loop {
            let (stream, _) = listener
                .accept()
                .await
                .context("accept recovery connection")?;
            let agent = Arc::clone(&self);
            tokio::spawn(async move {
                if let Err(err) = agent.handle_connection(stream).await {
                    tracing::warn!(error = %err, "recovery agent request failed");
                }
            });
        }
    }

    async fn handle_connection(self: Arc<Self>, stream: UnixStream) -> Result<()> {
        let (reader_half, mut writer_half) = stream.into_split();
        let mut reader = BufReader::new(reader_half);
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .context("read recovery request")?;
        if read == 0 {
            return Ok(());
        }

        let request: RecoveryAgentRequest =
            serde_json::from_str(line.trim_end()).context("decode recovery request")?;
        let response = match self.handle_request(request).await {
            Ok(result) => RecoveryAgentEnvelope {
                ok: true,
                result: Some(result),
                error: None,
            },
            Err(err) => RecoveryAgentEnvelope {
                ok: false,
                result: None,
                error: Some(err.to_string()),
            },
        };
        let payload = serde_json::to_vec(&response).context("encode recovery response")?;
        writer_half
            .write_all(&payload)
            .await
            .context("write recovery response")?;
        writer_half
            .write_all(b"\n")
            .await
            .context("write recovery response newline")?;
        Ok(())
    }

    async fn handle_request(
        self: &Arc<Self>,
        request: RecoveryAgentRequest,
    ) -> Result<RecoveryAgentResult> {
        match request {
            RecoveryAgentRequest::Status => Ok(RecoveryAgentResult::Status {
                status: self.current_status().await?,
            }),
            RecoveryAgentRequest::PayoutsPause => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(RecoveryOperationKind::PausePayouts, None, async move {
                            agent.pause_payouts_now().await?;
                            Ok("payouts paused".to_string())
                        })
                        .await?,
                })
            }
            RecoveryAgentRequest::PayoutsResume => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(RecoveryOperationKind::ResumePayouts, None, async move {
                            agent.resume_payouts_now().await?;
                            Ok("payouts resumed".to_string())
                        })
                        .await?,
                })
            }
            RecoveryAgentRequest::StandbyStartSync => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(
                            RecoveryOperationKind::StartStandbySync,
                            Some(self.inactive_instance()?),
                            async move {
                                let inactive = agent.inactive_instance().context(
                                    "cannot start the inactive daemon before daemon cutover plumbing is provisioned",
                                )?;
                                agent.start_instance(inactive).await?;
                                agent.wait_for_daemon_api(inactive).await?;
                                Ok(format!("started inactive {} daemon", inactive.as_str()))
                            },
                        )
                        .await?,
                })
            }
            RecoveryAgentRequest::StandbyRebuildWallet => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(
                            RecoveryOperationKind::RebuildStandbyWallet,
                            Some(self.inactive_instance()?),
                            async move { agent.rebuild_inactive_wallet().await },
                        )
                        .await?,
                })
            }
            RecoveryAgentRequest::Cutover { target } => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(RecoveryOperationKind::Cutover, Some(target), async move {
                            agent.cutover_to(target).await
                        })
                        .await?,
                })
            }
            RecoveryAgentRequest::InactivePurgeResync => {
                let agent = Arc::clone(self);
                Ok(RecoveryAgentResult::Operation {
                    operation: self
                        .spawn_operation(
                            RecoveryOperationKind::PurgeInactiveDaemon,
                            None,
                            async move { agent.purge_inactive_daemon().await },
                        )
                        .await?,
                })
            }
        }
    }

    async fn spawn_operation<Fut>(
        self: &Arc<Self>,
        kind: RecoveryOperationKind,
        target: Option<RecoveryInstanceId>,
        work: Fut,
    ) -> Result<RecoveryOperation>
    where
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        let mut state = self.state.lock().await;
        if state
            .operations
            .iter()
            .any(|op| op.state == RecoveryOperationState::Running)
        {
            bail!("another recovery operation is already running");
        }

        let operation = RecoveryOperation {
            id: state.next_operation_id.max(1),
            kind,
            target,
            state: RecoveryOperationState::Running,
            started_at: Some(SystemTime::now()),
            finished_at: None,
            message: None,
        };
        state.next_operation_id = operation.id.saturating_add(1);
        state.operations.push_front(operation.clone());
        while state.operations.len() > MAX_OPERATIONS {
            state.operations.pop_back();
        }
        persist_state(Path::new(self.cfg.recovery.state_path.trim()), &state)?;
        drop(state);
        self.invalidate_status_cache().await;

        let agent = Arc::clone(self);
        tokio::spawn(async move {
            let result = work.await;
            agent.finish_operation(operation.id, result).await;
        });

        Ok(operation)
    }

    async fn finish_operation(&self, operation_id: u64, result: Result<String>) {
        let mut state = self.state.lock().await;
        if let Some(operation) = state.operations.iter_mut().find(|op| op.id == operation_id) {
            operation.finished_at = Some(SystemTime::now());
            match result {
                Ok(message) => {
                    operation.state = RecoveryOperationState::Succeeded;
                    operation.message = Some(message);
                }
                Err(err) => {
                    operation.state = RecoveryOperationState::Failed;
                    operation.message = Some(err.to_string());
                }
            }
        }
        if let Err(err) = persist_state(Path::new(self.cfg.recovery.state_path.trim()), &state) {
            tracing::warn!(error = %err, "failed persisting recovery state");
        }
        drop(state);
        if let Err(err) = self.refresh_status_cache().await {
            tracing::warn!(error = %err, "failed refreshing cached recovery status");
        }
    }

    async fn current_status(&self) -> Result<RecoveryStatus> {
        if let Some(status) = self.cached_status().await {
            return Ok(status);
        }
        self.refresh_status_cache().await
    }

    async fn cached_status(&self) -> Option<RecoveryStatus> {
        let cache = self.status_cache.lock().await;
        let cached = cache.as_ref()?;
        if cached.captured_at.elapsed() <= STATUS_CACHE_TTL {
            Some(cached.status.clone())
        } else {
            None
        }
    }

    async fn invalidate_status_cache(&self) {
        let mut cache = self.status_cache.lock().await;
        *cache = None;
    }

    async fn refresh_status_cache(&self) -> Result<RecoveryStatus> {
        let status = self.build_status_snapshot().await?;
        let mut cache = self.status_cache.lock().await;
        *cache = Some(CachedRecoveryStatus {
            status: status.clone(),
            captured_at: Instant::now(),
        });
        Ok(status)
    }

    async fn status_refresh_loop(self: Arc<Self>) {
        if let Err(err) = self.refresh_status_cache().await {
            tracing::warn!(error = %err, "failed warming recovery status cache");
        } else if let Some(status) = self.cached_status().await {
            self.maybe_autoload_wallets(&status).await;
        }
        let mut interval = tokio::time::interval(STATUS_REFRESH_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            match self.refresh_status_cache().await {
                Ok(status) => self.maybe_autoload_wallets(&status).await,
                Err(err) => {
                    tracing::warn!(error = %err, "failed refreshing recovery status cache");
                }
            }
        }
    }

    async fn maybe_autoload_wallets(&self, status: &RecoveryStatus) {
        for instance in &status.instances {
            let should_attempt = should_attempt_wallet_autoload(
                &instance.service_state,
                instance.reachable,
                instance.wallet.loaded,
                status.secret_configured,
                Path::new(instance.wallet_path.trim()).exists(),
            );

            if !should_attempt {
                self.clear_wallet_autoload_retry(instance.instance).await;
                continue;
            }
            if !self.wallet_autoload_retry_elapsed(instance.instance).await {
                continue;
            }

            match self.autoload_instance_wallet(instance).await {
                Ok(true) => {
                    self.clear_wallet_autoload_retry(instance.instance).await;
                    self.invalidate_status_cache().await;
                }
                Ok(false) => {
                    self.clear_wallet_autoload_retry(instance.instance).await;
                }
                Err(err) => {
                    self.defer_wallet_autoload_retry(instance.instance).await;
                    tracing::warn!(
                        instance = instance.instance.as_str(),
                        error = %err,
                        "failed auto-loading daemon wallet"
                    );
                }
            }
        }
    }

    async fn autoload_instance_wallet(&self, instance: &RecoveryInstanceStatus) -> Result<bool> {
        let secret = self.load_secret()?;
        let cfg = self.cfg.recovery.instance(instance.instance);
        match self.daemon_load_wallet(cfg, &secret.password).await {
            Ok(response) => {
                tracing::info!(
                    instance = instance.instance.as_str(),
                    address = %response.address,
                    "auto-loaded daemon wallet"
                );
                Ok(response.loaded)
            }
            Err(err) if is_conflict_wallet_loaded_error(&err) => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn wallet_autoload_retry_elapsed(&self, instance: RecoveryInstanceId) -> bool {
        let retry_after = self.wallet_autoload_retry_after.lock().await;
        match retry_after[instance_index(instance)] {
            Some(next) => next <= Instant::now(),
            None => true,
        }
    }

    async fn defer_wallet_autoload_retry(&self, instance: RecoveryInstanceId) {
        let mut retry_after = self.wallet_autoload_retry_after.lock().await;
        retry_after[instance_index(instance)] =
            Some(Instant::now() + WALLET_AUTOLOAD_RETRY_INTERVAL);
    }

    async fn clear_wallet_autoload_retry(&self, instance: RecoveryInstanceId) {
        let mut retry_after = self.wallet_autoload_retry_after.lock().await;
        retry_after[instance_index(instance)] = None;
    }

    async fn build_status_snapshot(&self) -> Result<RecoveryStatus> {
        let proxy_target = self.cfg.recovery.detect_proxy_target();
        let active_cookie_target = self.cfg.recovery.detect_active_cookie_target();
        let active_instance = RecoveryConfig::effective_active_instance_from_targets(
            proxy_target,
            active_cookie_target,
        );

        let (primary, standby) = tokio::join!(
            self.inspect_instance(RecoveryInstanceId::Primary),
            self.inspect_instance(RecoveryInstanceId::Standby)
        );
        let instances = vec![primary, standby];
        let warning = build_recovery_warning(
            proxy_target,
            active_cookie_target,
            active_instance,
            &instances,
        );

        let state = self.state.lock().await;
        let operations = state.operations.iter().cloned().collect();

        Ok(RecoveryStatus {
            enabled: self.cfg.recovery.enabled,
            payouts_paused: self.payouts_paused(),
            payout_pause_file: self.cfg.payout_pause_file.clone(),
            secret_configured: self.secret_is_configured(),
            proxy_target,
            active_cookie_target,
            active_instance,
            warning,
            instances,
            operations,
        })
    }

    async fn inspect_instance(&self, instance: RecoveryInstanceId) -> RecoveryInstanceStatus {
        let cfg = self.cfg.recovery.instance(instance);
        let service_state = match systemctl_state(cfg.service.trim()).await {
            Ok(state) => state,
            Err(err) => format!("unknown ({err})"),
        };
        let cookie_present = Path::new(cfg.cookie_path.trim()).exists();

        let mut reachable = false;
        let mut chain_height = None;
        let mut peers = None;
        let mut syncing = None;
        let mut wallet = RecoveryWalletStatus {
            loaded: false,
            address: None,
            synced_height: None,
            chain_height: None,
            outputs_total: None,
            outputs_unspent: None,
            outputs_pending: None,
            spendable: None,
            pending_unconfirmed: None,
            pending_unconfirmed_eta: None,
        };
        let mut error = None;

        if matches!(
            service_state.as_str(),
            "active" | "activating" | "reloading"
        ) {
            match self.daemon_get_status(cfg).await {
                Ok(status) => {
                    reachable = true;
                    chain_height = Some(status.chain_height);
                    peers = Some(status.peers);
                    syncing = Some(status.syncing);
                    match self.daemon_get_wallet_address(cfg).await {
                        Ok(address) => {
                            wallet.loaded = true;
                            wallet.address = Some(address.address);
                            match self.daemon_get_wallet_balance(cfg).await {
                                Ok(balance) => {
                                    wallet.spendable = Some(balance.spendable);
                                    wallet.pending_unconfirmed = Some(balance.pending_unconfirmed);
                                    wallet.pending_unconfirmed_eta =
                                        Some(balance.pending_unconfirmed_eta);
                                }
                                Err(err) => {
                                    error = Some(format!(
                                        "wallet loaded but balance probe failed: {err}"
                                    ));
                                }
                            }
                            match self.daemon_get_wallet_outputs_summary(cfg).await {
                                Ok(outputs) => {
                                    wallet.synced_height = Some(outputs.synced_height);
                                    wallet.chain_height = Some(outputs.chain_height);
                                    wallet.outputs_total = Some(outputs.total);
                                    wallet.outputs_unspent = Some(outputs.unspent);
                                    wallet.outputs_pending = Some(outputs.pending);
                                }
                                Err(err) => {
                                    let detail =
                                        format!("wallet loaded but outputs probe failed: {err}");
                                    match error.as_mut() {
                                        Some(existing) => {
                                            existing.push_str(" | ");
                                            existing.push_str(&detail);
                                        }
                                        None => error = Some(detail),
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            if !is_service_unavailable_wallet_error(&err) {
                                error = Some(err.to_string());
                            }
                        }
                    }
                }
                Err(err) => {
                    error = Some(err.to_string());
                }
            }
        }

        let state = match service_state.as_str() {
            "inactive" | "deactivating" => RecoveryInstanceState::Stopped,
            "activating" | "reloading" => RecoveryInstanceState::Starting,
            "failed" => RecoveryInstanceState::Failed,
            "active" => {
                if reachable {
                    if syncing.unwrap_or(false) {
                        RecoveryInstanceState::Syncing
                    } else if wallet.loaded {
                        RecoveryInstanceState::Ready
                    } else {
                        RecoveryInstanceState::Degraded
                    }
                } else {
                    RecoveryInstanceState::Degraded
                }
            }
            _ => RecoveryInstanceState::Degraded,
        };

        RecoveryInstanceStatus {
            instance,
            service: cfg.service.clone(),
            api: cfg.api.clone(),
            wallet_path: cfg.wallet_path.clone(),
            data_dir: cfg.data_dir.clone(),
            service_state,
            state,
            reachable,
            cookie_present,
            chain_height,
            peers,
            syncing,
            wallet,
            error,
        }
    }

    async fn pause_payouts_now(&self) -> Result<()> {
        create_pause_marker(Path::new(self.cfg.payout_pause_file.trim()))
    }

    async fn resume_payouts_now(&self) -> Result<()> {
        // Unlinking never follows a symlink; directories are refused.
        remove_path_if_exists(Path::new(self.cfg.payout_pause_file.trim()))
    }

    async fn rebuild_inactive_wallet(&self) -> Result<String> {
        let inactive = self.inactive_instance().context(
            "cannot rebuild the inactive wallet before daemon cutover plumbing is provisioned",
        )?;
        let inactive_cfg = self.cfg.recovery.instance(inactive);
        let daemon_status = self.daemon_get_status(inactive_cfg).await?;
        if daemon_status.syncing {
            bail!(
                "{} daemon is still syncing; wait for it to finish before rebuilding the wallet",
                inactive.as_str()
            );
        }

        let secret = self.load_secret()?;
        validate_managed_path(inactive_cfg.wallet_path.trim())?;
        self.stop_instance(inactive).await?;

        let wallet_path = Path::new(inactive_cfg.wallet_path.trim());
        // unlink(2) never follows the final component; refuse symlinked parents.
        if let Some(parent) = wallet_path.parent() {
            ensure_no_symlinks_below_managed_root(parent)?;
        }
        remove_path_if_exists(wallet_path)?;

        self.start_instance(inactive).await?;
        self.wait_for_daemon_api(inactive).await?;
        let imported = self
            .daemon_import_wallet(inactive_cfg, &secret.mnemonic, &secret.password)
            .await?;
        Ok(format!(
            "reimported inactive {} wallet for {}",
            inactive.as_str(),
            imported
        ))
    }

    async fn cutover_to(&self, target: RecoveryInstanceId) -> Result<String> {
        self.require_payouts_paused()?;
        let current = self
            .cfg
            .recovery
            .effective_active_instance()
            .context("cannot cut over before daemon routing is provisioned")?;
        if current == target {
            return Ok(format!("{} is already active", target.as_str()));
        }

        let target_cfg = self.cfg.recovery.instance(target);
        let status = self.inspect_instance(target).await;
        if !status.reachable {
            bail!("target daemon is not reachable");
        }
        if status.syncing.unwrap_or(false) {
            bail!("target daemon is still syncing");
        }
        if !status.wallet.loaded {
            bail!("target wallet is not loaded");
        }
        if !Path::new(target_cfg.cookie_path.trim()).exists() {
            bail!("target daemon cookie does not exist yet");
        }
        self.ensure_target_on_active_chain(current, target, &status)
            .await?;

        // Hold the payout sweep lock across the switch so no payout tick can
        // freeze or send a batch mid-cutover, and refuse while any earlier
        // send is unresolved: its status, history and journal only exist on
        // the daemon being switched away from.
        let (guard, inflight) = PayoutCutoverGuard::acquire(self.cfg.database_url.trim()).await?;
        let result = async {
            let mut missing_on_target = Vec::new();
            for tx_hash in &inflight.broadcast_tx_hashes {
                if !self.daemon_knows_tx(target_cfg, tx_hash).await? {
                    missing_on_target.push(tx_hash.clone());
                }
            }
            ensure_no_inflight_payout_sends_for_cutover(target, &inflight, &missing_on_target)?;
            apply_cutover_path_transition(
                Path::new(self.cfg.recovery.proxy_include_path.trim()),
                Path::new(self.cfg.recovery.active_cookie_path.trim()),
                target_cfg.api.trim(),
                Path::new(target_cfg.cookie_path.trim()),
                validate_nginx_config,
                reload_nginx,
            )
            .await
        }
        .await;
        guard.release().await;
        result?;
        Ok(format!("cut over active daemon to {}", target.as_str()))
    }

    /// Compares the target with the serving daemon before a cutover. A
    /// serving daemon that is down cannot be compared, and switching away
    /// from it is the emergency this cutover exists for, so that is allowed.
    async fn ensure_target_on_active_chain(
        &self,
        current: RecoveryInstanceId,
        target: RecoveryInstanceId,
        target_status: &RecoveryInstanceStatus,
    ) -> Result<()> {
        #[derive(Deserialize)]
        struct BlockHash {
            hash: String,
        }
        let current_cfg = self.cfg.recovery.instance(current);
        let target_cfg = self.cfg.recovery.instance(target);
        let active = match self.daemon_get_status(current_cfg).await {
            Ok(status) => status,
            Err(err) => {
                tracing::warn!(
                    active = current.as_str(),
                    error = %err,
                    "active daemon unreachable; cutting over without a chain comparison"
                );
                return Ok(());
            }
        };
        let active_hash = self
            .daemon_get_json::<BlockHash>(
                current_cfg,
                &format!("/api/block/{}", active.chain_height),
            )
            .await
            .context("read the active daemon's tip block")?
            .hash;
        let target_hash_at_active_height = match self
            .daemon_get_json::<BlockHash>(
                target_cfg,
                &format!("/api/block/{}", active.chain_height),
            )
            .await
        {
            Ok(block) => Some(block.hash),
            Err(_) => None,
        };
        ensure_cutover_target_caught_up(
            target,
            &CutoverChainCheck {
                active_height: active.chain_height,
                active_hash,
                target_height: target_status.chain_height.unwrap_or(0),
                target_hash_at_active_height,
            },
        )
    }

    /// Whether `cfg`'s daemon has `tx_hash` in its mempool or chain.
    async fn daemon_knows_tx(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
        tx_hash: &str,
    ) -> Result<bool> {
        let token = read_token_from_cookie(Path::new(cfg.cookie_path.trim()))?;
        let path = format!("/api/tx/{}", tx_hash.trim());
        let url = format!("{}{}", cfg.api.trim_end_matches('/'), path);
        let response = self
            .http
            .get(&url)
            .bearer_auth(token)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        let _: serde_json::Value = decode_daemon_response(response, &format!("GET {path}")).await?;
        Ok(true)
    }

    async fn purge_inactive_daemon(&self) -> Result<String> {
        let active = self
            .cfg
            .recovery
            .effective_active_instance()
            .context("cannot purge the inactive daemon before daemon routing is provisioned")?;
        let inactive = active.other();
        let inactive_cfg = self.cfg.recovery.instance(inactive);
        validate_managed_path(inactive_cfg.data_dir.trim())?;

        self.stop_instance(inactive).await?;
        clear_directory(Path::new(inactive_cfg.data_dir.trim()))?;
        self.start_instance(inactive).await?;
        Ok(format!("purged and restarted {} daemon", inactive.as_str()))
    }

    async fn start_instance(&self, instance: RecoveryInstanceId) -> Result<()> {
        let service = self.cfg.recovery.instance(instance).service.trim();
        run_command("systemctl", &["start", service]).await?;
        Ok(())
    }

    async fn stop_instance(&self, instance: RecoveryInstanceId) -> Result<()> {
        let service = self.cfg.recovery.instance(instance).service.trim();
        run_command("systemctl", &["stop", service]).await?;
        Ok(())
    }

    async fn wait_for_daemon_api(&self, instance: RecoveryInstanceId) -> Result<()> {
        let cfg = self.cfg.recovery.instance(instance);
        let started = tokio::time::Instant::now();
        loop {
            match self.daemon_get_status(cfg).await {
                Ok(_) => return Ok(()),
                Err(err) => {
                    if started.elapsed() >= STATUS_WAIT_TIMEOUT {
                        return Err(err.context("timed out waiting for daemon api"));
                    }
                    tracing::info!(
                        instance = instance.as_str(),
                        error = %err,
                        "waiting for daemon api"
                    );
                }
            }
            tokio::time::sleep(STATUS_WAIT_RETRY).await;
        }
    }

    fn load_secret(&self) -> Result<RecoverySecret> {
        let path = Path::new(self.cfg.recovery.secret_path.trim());
        let data = fs::read(path).with_context(|| format!("read {}", path.display()))?;
        let secret: RecoverySecret =
            serde_json::from_slice(&data).with_context(|| format!("parse {}", path.display()))?;
        if secret.mnemonic.trim().is_empty() {
            bail!("recovery mnemonic is empty");
        }
        if secret.password.len() < 3 {
            bail!("recovery wallet password must be at least 3 characters");
        }
        Ok(secret)
    }

    fn secret_is_configured(&self) -> bool {
        self.load_secret().is_ok()
    }

    fn inactive_instance(&self) -> Result<RecoveryInstanceId> {
        self.cfg
            .recovery
            .effective_active_instance()
            .map(RecoveryInstanceId::other)
            .ok_or_else(|| anyhow!("active daemon routing is not provisioned yet"))
    }

    fn payouts_paused(&self) -> bool {
        let path = self.cfg.payout_pause_file.trim();
        !path.is_empty() && Path::new(path).exists()
    }

    fn require_payouts_paused(&self) -> Result<()> {
        if !self.payouts_paused() {
            bail!("pause payouts before running recovery actions");
        }
        Ok(())
    }

    async fn daemon_get_status(&self, cfg: &RecoveryDaemonInstanceConfig) -> Result<NodeStatus> {
        self.daemon_get_json(cfg, "/api/status").await
    }

    async fn daemon_get_wallet_address(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
    ) -> Result<WalletAddressResponse> {
        self.daemon_get_json(cfg, "/api/wallet/address").await
    }

    async fn daemon_get_wallet_balance(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
    ) -> Result<WalletBalance> {
        self.daemon_get_json(cfg, "/api/wallet/balance").await
    }

    async fn daemon_get_wallet_outputs_summary(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
    ) -> Result<WalletOutputsSummary> {
        self.daemon_get_json(cfg, "/api/wallet/outputs").await
    }

    async fn daemon_load_wallet(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
        password: &str,
    ) -> Result<DaemonWalletLoadResponse> {
        self.daemon_post_json(
            cfg,
            "/api/wallet/load",
            &serde_json::json!({ "password": password }),
        )
        .await
    }

    async fn daemon_import_wallet(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
        mnemonic: &str,
        password: &str,
    ) -> Result<String> {
        #[derive(Deserialize)]
        struct ImportResponse {
            address: String,
        }

        let response: ImportResponse = self
            .daemon_post_json(
                cfg,
                "/api/wallet/import",
                &serde_json::json!({
                    "mnemonic": mnemonic,
                    "password": password,
                }),
            )
            .await?;
        Ok(response.address)
    }

    async fn daemon_get_json<T>(&self, cfg: &RecoveryDaemonInstanceConfig, path: &str) -> Result<T>
    where
        T: for<'de> Deserialize<'de>,
    {
        let token = read_token_from_cookie(Path::new(cfg.cookie_path.trim()))?;
        let url = format!("{}{}", cfg.api.trim_end_matches('/'), path);
        let response = self
            .http
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .with_context(|| format!("GET {url}"))?;
        decode_daemon_response(response, &format!("GET {path}")).await
    }

    async fn daemon_post_json<T, R>(
        &self,
        cfg: &RecoveryDaemonInstanceConfig,
        path: &str,
        payload: &T,
    ) -> Result<R>
    where
        T: Serialize,
        R: for<'de> Deserialize<'de>,
    {
        let token = read_token_from_cookie(Path::new(cfg.cookie_path.trim()))?;
        let url = format!("{}{}", cfg.api.trim_end_matches('/'), path);
        let response = self
            .http
            .post(&url)
            .bearer_auth(token)
            .json(payload)
            .send()
            .await
            .with_context(|| format!("POST {url}"))?;
        decode_daemon_response(response, &format!("POST {path}")).await
    }
}

const PAYOUT_LOCK_WAIT: Duration = Duration::from_secs(60);
const PAYOUT_LOCK_RETRY: Duration = Duration::from_millis(500);

/// Holds the pool's payout sweep advisory lock on a dedicated blocking
/// thread (the sync Postgres client must not run or drop on a Tokio worker)
/// until released; dropping the guard without `release` also unlocks.
struct PayoutCutoverGuard {
    release: Option<std::sync::mpsc::Sender<()>>,
    holder: Option<tokio::task::JoinHandle<()>>,
}

impl PayoutCutoverGuard {
    async fn acquire(database_url: &str) -> Result<(Self, InflightPayoutSends)> {
        Self::acquire_with_wait(database_url, PAYOUT_LOCK_WAIT).await
    }

    async fn acquire_with_wait(
        database_url: &str,
        wait: Duration,
    ) -> Result<(Self, InflightPayoutSends)> {
        if database_url.is_empty() {
            bail!(
                "database_url is not configured for recoveryd; refusing cutover because in-flight payout sends cannot be checked"
            );
        }
        let url = database_url.to_string();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<InflightPayoutSends>>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = tokio::task::spawn_blocking(move || {
            let mut client = match lock_payout_sweeps_for_cutover(&url, wait) {
                Ok(client) => client,
                Err(err) => {
                    let _ = ready_tx.send(Err(err));
                    return;
                }
            };
            match load_inflight_payout_sends(&mut client) {
                Ok(inflight) => {
                    if ready_tx.send(Ok(inflight)).is_err() {
                        return;
                    }
                }
                Err(err) => {
                    let _ = ready_tx.send(Err(err));
                    return;
                }
            }
            // Wait for release (or the guard being dropped).
            let _ = release_rx.recv();
            if let Err(err) = release_payout_sweep_lock(&mut client) {
                tracing::warn!(error = %err, "failed releasing payout sweep lock after cutover; closing session");
            }
        });
        let guard = Self {
            release: Some(release_tx),
            holder: Some(holder),
        };
        match ready_rx.await {
            Ok(Ok(inflight)) => Ok((guard, inflight)),
            Ok(Err(err)) => {
                guard.release().await;
                Err(err)
            }
            Err(_) => {
                guard.release().await;
                bail!("payout sweep lock holder exited unexpectedly")
            }
        }
    }

    async fn release(mut self) {
        drop(self.release.take());
        if let Some(holder) = self.holder.take() {
            if let Err(err) = holder.await {
                tracing::warn!(error = %err, "payout sweep lock holder task failed");
            }
        }
    }
}

fn lock_payout_sweeps_for_cutover(url: &str, wait: Duration) -> Result<postgres::Client> {
    let mut client = connect_payout_inspection_client(url, "recoveryd cutover")
        .context("connect pool database to check in-flight payouts before cutover")?;
    client
        .batch_execute("SET statement_timeout = '10s'")
        .context("set cutover statement timeout")?;
    let deadline = Instant::now() + wait;
    loop {
        if try_acquire_payout_sweep_lock(&mut client)? {
            return Ok(client);
        }
        if Instant::now() >= deadline {
            bail!(
                "a payout sweep is still running after {}s; refusing cutover, retry once it finishes",
                wait.as_secs()
            );
        }
        std::thread::sleep(PAYOUT_LOCK_RETRY);
    }
}

/// Where the serving daemon's tip is, and the target daemon's view of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CutoverChainCheck {
    active_height: u64,
    active_hash: String,
    target_height: u64,
    /// The target's canonical block hash at `active_height`, if it has one.
    target_hash_at_active_height: Option<String>,
}

/// Refuse to switch the pool to a daemon that is behind the serving one or
/// on another branch: miners would get older work, and the payout
/// reconciliation would judge found blocks against the wrong chain.
fn ensure_cutover_target_caught_up(
    target: RecoveryInstanceId,
    check: &CutoverChainCheck,
) -> Result<()> {
    if check.target_height < check.active_height {
        bail!(
            "refusing cutover to {}: it is at height {} but the active daemon is at {}; wait for it to catch up",
            target.as_str(),
            check.target_height,
            check.active_height,
        );
    }
    let agrees = check
        .target_hash_at_active_height
        .as_deref()
        .is_some_and(|hash| hash.eq_ignore_ascii_case(check.active_hash.trim()));
    if !agrees {
        bail!(
            "refusing cutover to {}: its block at height {} differs from the active daemon's; it is on another branch",
            target.as_str(),
            check.active_height,
        );
    }
    Ok(())
}

/// Refuse a cutover while a payout send's outcome depends on the daemon
/// being switched away from.
fn ensure_no_inflight_payout_sends_for_cutover(
    target: RecoveryInstanceId,
    inflight: &InflightPayoutSends,
    broadcast_missing_on_target: &[String],
) -> Result<()> {
    if inflight.unresolved_rows > 0 {
        bail!(
            "refusing cutover to {}: {} pending payout row(s) in {} batch(es) have a wallet send with an unresolved outcome ({}); let the payout processor resolve them against the current daemon (or reconcile them manually) before cutting over",
            target.as_str(),
            inflight.unresolved_rows,
            inflight.unresolved_batches.len(),
            summarize_ids(&inflight.unresolved_batches),
        );
    }
    if !broadcast_missing_on_target.is_empty() {
        bail!(
            "refusing cutover to {}: broadcast payout transaction(s) not yet known to the target daemon ({}); wait for them to confirm or propagate before cutting over",
            target.as_str(),
            summarize_ids(broadcast_missing_on_target),
        );
    }
    Ok(())
}

fn summarize_ids(ids: &[String]) -> String {
    const SHOWN: usize = 5;
    let mut summary = ids
        .iter()
        .take(SHOWN)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if ids.len() > SHOWN {
        summary.push_str(&format!(", and {} more", ids.len() - SHOWN));
    }
    summary
}

fn build_recovery_warning(
    proxy_target: Option<RecoveryInstanceId>,
    active_cookie_target: Option<RecoveryInstanceId>,
    active_instance: Option<RecoveryInstanceId>,
    instances: &[RecoveryInstanceStatus],
) -> Option<String> {
    let mut warnings = Vec::new();

    match (proxy_target, active_cookie_target) {
        (Some(a), Some(b)) if a != b => warnings.push(format!(
            "proxy points to {} while active cookie points to {}",
            a.as_str(),
            b.as_str()
        )),
        (None, None) => warnings.push("active daemon routing is not provisioned yet".to_string()),
        _ => {}
    }

    if let Some(note) = unconfirmed_wallet_delta_note(active_instance, instances) {
        warnings.push(note);
    }

    if warnings.is_empty() {
        None
    } else {
        Some(warnings.join(" | "))
    }
}

fn unconfirmed_wallet_delta_note(
    active_instance: Option<RecoveryInstanceId>,
    instances: &[RecoveryInstanceStatus],
) -> Option<String> {
    let active_instance = active_instance?;
    let active = instances
        .iter()
        .find(|item| item.instance == active_instance)?;
    let inactive = instances
        .iter()
        .find(|item| item.instance == active_instance.other())?;

    let active_address = active.wallet.address.as_deref()?;
    let inactive_address = inactive.wallet.address.as_deref()?;
    if active_address != inactive_address {
        return None;
    }

    if active.wallet.pending_unconfirmed.unwrap_or(0) == 0 {
        return None;
    }

    Some(format!(
        "{} and {} share the same wallet seed, but unconfirmed sends only exist on the active daemon until they confirm; temporary spendable deltas are expected",
        active_instance.as_str(),
        active_instance.other().as_str()
    ))
}

fn load_persisted_state(path: &Path) -> Result<PersistedRecoveryState> {
    let data = match read_regular_file_nofollow(path) {
        Ok(data) => data,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok(PersistedRecoveryState::default())
        }
        Err(err) => return Err(err).with_context(|| format!("read {}", path.display())),
    };
    let mut state: PersistedRecoveryState =
        serde_json::from_slice(&data).with_context(|| format!("parse {}", path.display()))?;
    while state.operations.len() > MAX_OPERATIONS {
        state.operations.pop_back();
    }
    Ok(state)
}

fn persist_state(path: &Path, state: &PersistedRecoveryState) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
    }
    let data = serde_json::to_vec_pretty(state).context("serialize recovery state")?;
    // Only recoveryd (root) reads its state file.
    write_atomic(path, &data, 0o600)
}

fn bind_recovery_listener(socket_path: &str) -> Result<UnixListener> {
    if let Some(listener) = systemd_listener()? {
        return Ok(listener);
    }

    let path = Path::new(socket_path);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
    }
    match fs::remove_file(path) {
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("remove {}", path.display())),
    }

    let listener = UnixListener::bind(path).with_context(|| format!("bind {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o660))
        .with_context(|| format!("chmod {}", path.display()))?;
    Ok(listener)
}

fn systemd_listener() -> Result<Option<UnixListener>> {
    let listen_pid = env::var("LISTEN_PID")
        .ok()
        .and_then(|raw| raw.parse::<u32>().ok());
    let listen_fds = env::var("LISTEN_FDS")
        .ok()
        .and_then(|raw| raw.parse::<i32>().ok())
        .unwrap_or(0);
    if listen_pid != Some(std::process::id()) || listen_fds < 1 {
        return Ok(None);
    }

    let std_listener = unsafe { std::os::unix::net::UnixListener::from_raw_fd(SYSTEMD_SOCKET_FD) };
    std_listener
        .set_nonblocking(true)
        .context("set recovery socket nonblocking")?;
    Ok(Some(
        UnixListener::from_std(std_listener).context("adopt systemd recovery socket")?,
    ))
}

async fn decode_daemon_response<T>(response: reqwest::Response, action: &str) -> Result<T>
where
    T: for<'de> Deserialize<'de>,
{
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!(
            "{action} failed with HTTP {}: {}",
            status.as_u16(),
            body.trim()
        );
    }
    serde_json::from_str(&body).with_context(|| format!("decode response for {action}"))
}

async fn run_command(program: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .await
        .with_context(|| format!("run {program} {}", args.join(" ")))?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !output.status.success() {
        let detail = if !stderr.is_empty() {
            stderr
        } else if !stdout.is_empty() {
            stdout
        } else {
            format!("exit {}", output.status)
        };
        bail!("{program} {} failed: {detail}", args.join(" "));
    }
    Ok(stdout)
}

async fn systemctl_state(service: &str) -> Result<String> {
    let output = Command::new("systemctl")
        .arg("is-active")
        .arg(service)
        .output()
        .await
        .with_context(|| format!("run systemctl is-active {service}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if !stdout.is_empty() {
        return Ok(stdout);
    }
    if !stderr.is_empty() {
        return Ok(stderr);
    }
    if output.status.success() {
        Ok("active".to_string())
    } else {
        Ok("inactive".to_string())
    }
}

async fn validate_nginx_config() -> Result<()> {
    run_command("nginx", &["-t"]).await.map(|_| ())
}

async fn reload_nginx() -> Result<()> {
    run_command("systemctl", &["reload", "nginx.service"])
        .await
        .map(|_| ())
}

fn write_proxy_include(path: &Path, upstream: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
        }
    }
    let content = format!("proxy_pass {};\n", upstream.trim());
    write_atomic(path, content.as_bytes(), PUBLIC_FILE_MODE)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum StoredPathState {
    Missing,
    File(Vec<u8>),
    Symlink(PathBuf),
}

async fn apply_cutover_path_transition<Validate, ValidateFut, Reload, ReloadFut>(
    proxy_include_path: &Path,
    active_cookie_path: &Path,
    upstream: &str,
    target_cookie_path: &Path,
    mut validate: Validate,
    mut reload: Reload,
) -> Result<()>
where
    Validate: FnMut() -> ValidateFut,
    ValidateFut: Future<Output = Result<()>>,
    Reload: FnMut() -> ReloadFut,
    ReloadFut: Future<Output = Result<()>>,
{
    let proxy_backup = capture_path_state(proxy_include_path)?;
    let cookie_backup = capture_path_state(active_cookie_path)?;

    write_proxy_include(proxy_include_path, upstream)?;
    if let Err(err) = validate().await {
        let rollback = restore_path_state(proxy_include_path, &proxy_backup)
            .err()
            .into_iter()
            .collect::<Vec<_>>();
        return Err(cutover_transition_error(
            "failed validating nginx config after staging cutover",
            err,
            rollback,
        ));
    }

    if let Err(err) = swap_symlink(active_cookie_path, target_cookie_path) {
        let rollback = restore_path_state(proxy_include_path, &proxy_backup)
            .err()
            .into_iter()
            .collect::<Vec<_>>();
        return Err(cutover_transition_error(
            "failed switching active daemon cookie",
            err,
            rollback,
        ));
    }

    if let Err(err) = reload().await {
        let mut rollback_errors = Vec::new();
        if let Err(rollback_err) = restore_path_state(active_cookie_path, &cookie_backup) {
            rollback_errors.push(rollback_err);
        }
        if let Err(rollback_err) = restore_path_state(proxy_include_path, &proxy_backup) {
            rollback_errors.push(rollback_err);
        }
        return Err(cutover_transition_error(
            "failed reloading nginx after cutover",
            err,
            rollback_errors,
        ));
    }

    Ok(())
}

/// Mode for files that non-root services or tools read (nginx include,
/// payout pause marker).
const PUBLIC_FILE_MODE: u32 = 0o644;
const NOFOLLOW_CREATE_FLAGS: i32 = libc::O_NOFOLLOW | libc::O_CLOEXEC;

/// Atomically replace `path` with `bytes` without ever following a symlink.
///
/// recoveryd runs as root while some of its directories are writable by the
/// unprivileged daemon user, so the temp file gets an unpredictable name and
/// is created with O_CREAT|O_EXCL|O_NOFOLLOW (a planted file or symlink makes
/// the write fail instead of redirecting it), fsynced, then renamed over the
/// target. A symlinked or non-regular target is refused.
fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_file() => bail!(
            "refusing to replace {}: it is not a regular file (symlink or other type)",
            path.display()
        ),
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("stat {}", path.display())),
    }

    let (tmp, mut file) = create_unique_temp_file(parent, path, mode)?;
    let written = (|| -> Result<()> {
        file.write_all(bytes)
            .with_context(|| format!("write {}", tmp.display()))?;
        // The process umask may have narrowed the creation mode.
        file.set_permissions(fs::Permissions::from_mode(mode))
            .with_context(|| format!("chmod {}", tmp.display()))?;
        file.sync_all()
            .with_context(|| format!("fsync {}", tmp.display()))?;
        drop(file);
        fs::rename(&tmp, path)
            .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))
    })();
    if let Err(err) = written {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    sync_directory(parent);
    Ok(())
}

fn create_unique_temp_file(parent: &Path, path: &Path, mode: u32) -> Result<(PathBuf, fs::File)> {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "recoveryd".to_string());
    for _ in 0..16 {
        let tmp = parent.join(format!(
            ".{name}.tmp.{}.{:016x}",
            std::process::id(),
            random_u64()
        ));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .custom_flags(NOFOLLOW_CREATE_FLAGS)
            .open(&tmp)
        {
            Ok(file) => return Ok((tmp, file)),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err).with_context(|| format!("create {}", tmp.display())),
        }
    }
    bail!(
        "could not create a unique temp file next to {}",
        path.display()
    )
}

fn random_u64() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.write_u128(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    hasher.finish()
}

fn sync_directory(dir: &Path) {
    if let Ok(handle) = fs::File::open(dir) {
        let _ = handle.sync_all();
    }
}

/// Read a regular file without following a symlink at `path`.
fn read_regular_file_nofollow(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW_CREATE_FLAGS)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            format!("{} is not a regular file", path.display()),
        ));
    }
    let mut data = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut data)?;
    Ok(data)
}

/// Create the payout pause marker as a regular file, never through a
/// symlink. Stratum and the API only test for its existence.
fn create_pause_marker(path: &Path) -> Result<()> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => return Ok(()),
        Ok(metadata) if metadata.file_type().is_symlink() => {
            // Replace a planted (possibly dangling) link with a real marker.
            fs::remove_file(path).with_context(|| format!("remove {}", path.display()))?;
        }
        Ok(_) => bail!(
            "refusing to use {} as the payout pause marker",
            path.display()
        ),
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err).with_context(|| format!("stat {}", path.display())),
    }
    let mut file = match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(PUBLIC_FILE_MODE)
        .custom_flags(NOFOLLOW_CREATE_FLAGS)
        .open(path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            let metadata =
                fs::symlink_metadata(path).with_context(|| format!("stat {}", path.display()))?;
            if metadata.file_type().is_file() {
                return Ok(());
            }
            bail!(
                "refusing to use {} as the payout pause marker",
                path.display()
            );
        }
        Err(err) => return Err(err).with_context(|| format!("create {}", path.display())),
    };
    file.write_all(b"paused\n")
        .with_context(|| format!("write {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("fsync {}", path.display()))?;
    Ok(())
}

fn swap_symlink(link: &Path, target: &Path) -> Result<()> {
    let parent = link
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    let name = link
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "link".to_string());
    // symlink(2) never follows an existing path and fails if it exists.
    for _ in 0..16 {
        let tmp = parent.join(format!(
            ".{name}.tmp.{}.{:016x}",
            std::process::id(),
            random_u64()
        ));
        match symlink(target, &tmp) {
            Ok(()) => {
                return fs::rename(&tmp, link).with_context(|| {
                    let _ = fs::remove_file(&tmp);
                    format!("rename {} -> {}", tmp.display(), link.display())
                });
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("symlink {} -> {}", tmp.display(), target.display()))
            }
        }
    }
    bail!(
        "could not create a unique temp symlink next to {}",
        link.display()
    )
}

fn capture_path_state(path: &Path) -> Result<StoredPathState> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(value) => value,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(StoredPathState::Missing),
        Err(err) => return Err(err).with_context(|| format!("stat {}", path.display())),
    };

    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return fs::read_link(path)
            .map(StoredPathState::Symlink)
            .with_context(|| format!("readlink {}", path.display()));
    }
    if file_type.is_file() {
        return fs::read(path)
            .map(StoredPathState::File)
            .with_context(|| format!("read {}", path.display()));
    }

    bail!("unsupported managed path type {}", path.display());
}

fn restore_path_state(path: &Path, state: &StoredPathState) -> Result<()> {
    match state {
        StoredPathState::Missing => remove_path_if_exists(path),
        StoredPathState::File(bytes) => write_atomic(path, bytes, PUBLIC_FILE_MODE),
        StoredPathState::Symlink(target) => swap_symlink(path, target),
    }
}

fn remove_path_if_exists(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_dir() {
                bail!("refusing to remove directory {}", path.display());
            }
            fs::remove_file(path).with_context(|| format!("remove {}", path.display()))
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("stat {}", path.display())),
    }
}

fn clear_directory(path: &Path) -> Result<()> {
    validate_managed_path(path)?;
    ensure_no_symlinks_below_managed_root(path)?;
    if fs::symlink_metadata(path).is_err_and(|err| err.kind() == ErrorKind::NotFound) {
        fs::create_dir_all(path).with_context(|| format!("create {}", path.display()))?;
        return Ok(());
    }
    clear_directory_pinned(path)
}

/// Delete everything inside `path`, which must be a real directory.
fn clear_directory_pinned(path: &Path) -> Result<()> {
    // Pin the directory with O_NOFOLLOW and work through its descriptor so a
    // swap of `path` for a symlink after the checks cannot redirect deletes.
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_CLOEXEC)
        .open(path)
        .with_context(|| format!("open directory {} without following links", path.display()))?;
    let pinned = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
    for entry in fs::read_dir(&pinned).with_context(|| format!("read {}", path.display()))? {
        let entry = entry.with_context(|| format!("read {}", path.display()))?;
        let entry_path = pinned.join(entry.file_name());
        let metadata = entry
            .metadata()
            .with_context(|| format!("stat {}", entry_path.display()))?;
        if metadata.is_dir() {
            fs::remove_dir_all(&entry_path)
                .with_context(|| format!("remove {}", entry_path.display()))?;
        } else {
            fs::remove_file(&entry_path)
                .with_context(|| format!("remove {}", entry_path.display()))?;
        }
    }
    Ok(())
}

fn validate_managed_path(path: impl AsRef<Path>) -> Result<()> {
    let normalized = normalize_absolute_path(path.as_ref())?;
    for root in MANAGED_PATH_ROOTS.iter().map(Path::new) {
        if normalized == root {
            bail!(
                "refusing to modify top-level daemon storage path {}",
                normalized.display()
            );
        }
        if path_is_within_root(&normalized, root) {
            return Ok(());
        }
    }
    bail!("refusing to modify unmanaged path {}", normalized.display());
}

/// Refuse `path` if any existing component strictly below its managed root
/// is a symlink. The managed roots themselves are root-owned entries (and
/// may legitimately be symlinks to bigger disks); everything below them is
/// writable by the unprivileged daemon user.
fn ensure_no_symlinks_below_managed_root(path: &Path) -> Result<()> {
    let normalized = normalize_absolute_path(path)?;
    let root = MANAGED_PATH_ROOTS
        .iter()
        .map(Path::new)
        .find(|root| normalized == *root || path_is_within_root(&normalized, root))
        .ok_or_else(|| anyhow!("refusing to modify unmanaged path {}", normalized.display()))?;
    ensure_no_symlinks_below(root, &normalized)
}

fn ensure_no_symlinks_below(root: &Path, path: &Path) -> Result<()> {
    let remainder = path
        .strip_prefix(root)
        .with_context(|| format!("{} is not below {}", path.display(), root.display()))?;
    let mut current = root.to_path_buf();
    for component in remainder.components() {
        current.push(component);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() => bail!(
                "refusing to follow symlink {} inside managed daemon storage",
                current.display()
            ),
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err).with_context(|| format!("stat {}", current.display())),
        }
    }
    Ok(())
}

fn normalize_absolute_path(path: &Path) -> Result<PathBuf> {
    let mut normalized = PathBuf::new();
    let mut saw_root = false;

    for component in path.components() {
        match component {
            Component::RootDir => {
                normalized.push(Path::new("/"));
                saw_root = true;
            }
            Component::CurDir => {}
            Component::Normal(segment) => normalized.push(segment),
            Component::ParentDir => {
                if !normalized.pop() {
                    bail!("managed path escapes filesystem root {}", path.display());
                }
            }
            Component::Prefix(_) => bail!("managed path must be unix-style: {}", path.display()),
        }
    }

    if !saw_root {
        bail!("managed path must be absolute: {}", path.display());
    }
    Ok(normalized)
}

fn path_is_within_root(path: &Path, root: &Path) -> bool {
    path.strip_prefix(root)
        .ok()
        .is_some_and(|remainder| !remainder.as_os_str().is_empty())
}

fn cutover_transition_error(
    context: &str,
    err: anyhow::Error,
    rollback_errors: Vec<anyhow::Error>,
) -> anyhow::Error {
    if rollback_errors.is_empty() {
        anyhow!("{context}: {err}")
    } else {
        let detail = rollback_errors
            .into_iter()
            .map(|rollback_err| rollback_err.to_string())
            .collect::<Vec<_>>()
            .join("; ");
        anyhow!("{context}: {err}; rollback failed: {detail}")
    }
}

fn read_token_from_cookie(path: &Path) -> Result<String> {
    let raw = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let token = raw.trim();
    if token.is_empty() {
        bail!("daemon cookie {} is empty", path.display());
    }
    Ok(token.to_string())
}

fn is_service_unavailable_wallet_error(err: &anyhow::Error) -> bool {
    daemon_http_error_contains(err, StatusCode::SERVICE_UNAVAILABLE, "no wallet loaded")
}

fn is_conflict_wallet_loaded_error(err: &anyhow::Error) -> bool {
    daemon_http_error_contains(err, StatusCode::CONFLICT, "wallet already loaded")
}

fn daemon_http_error_contains(err: &anyhow::Error, status: StatusCode, needle: &str) -> bool {
    let message = err.to_string();
    message.contains(&format!("HTTP {}", status.as_u16()))
        && message.to_ascii_lowercase().contains(needle)
}

fn should_attempt_wallet_autoload(
    service_state: &str,
    reachable: bool,
    wallet_loaded: bool,
    secret_configured: bool,
    wallet_path_exists: bool,
) -> bool {
    matches!(service_state, "active" | "activating" | "reloading")
        && reachable
        && !wallet_loaded
        && secret_configured
        && wallet_path_exists
}

fn instance_index(instance: RecoveryInstanceId) -> usize {
    match instance {
        RecoveryInstanceId::Primary => 0,
        RecoveryInstanceId::Standby => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RecoveryConfig;
    use tempfile::tempdir;

    #[test]
    fn recovery_defaults_are_stable() {
        let cfg = RecoveryConfig::default();
        assert_eq!(cfg.socket_path, "/run/blocknet-recoveryd.sock");
        assert_eq!(cfg.primary.api, "http://127.0.0.1:18331");
        assert_eq!(cfg.standby.api, "http://127.0.0.1:18332");
    }

    #[test]
    fn wallet_autoload_only_runs_for_live_unloaded_instances_with_wallets() {
        assert!(should_attempt_wallet_autoload(
            "active", true, false, true, true
        ));
        assert!(!should_attempt_wallet_autoload(
            "active", true, true, true, true
        ));
        assert!(!should_attempt_wallet_autoload(
            "active", false, false, true, true
        ));
        assert!(!should_attempt_wallet_autoload(
            "failed", true, false, true, true
        ));
        assert!(!should_attempt_wallet_autoload(
            "active", true, false, false, true
        ));
        assert!(!should_attempt_wallet_autoload(
            "active", true, false, true, false
        ));
    }

    #[test]
    fn conflict_wallet_loaded_error_is_detected() {
        let err = anyhow!("POST /api/wallet/load failed with HTTP 409: wallet already loaded");
        assert!(is_conflict_wallet_loaded_error(&err));
        assert!(!is_service_unavailable_wallet_error(&err));
    }

    #[test]
    fn managed_path_guard_rejects_root_path() {
        let err = validate_managed_path(Path::new("/var/lib/blocknet"))
            .expect_err("guard should reject root");
        assert!(err.to_string().contains("top-level"));
    }

    #[test]
    fn managed_path_guard_accepts_instance_path() {
        validate_managed_path(Path::new("/var/lib/blocknet-standby/data")).expect("managed path");
    }

    #[test]
    fn managed_path_guard_rejects_sibling_prefix_path() {
        let err = validate_managed_path(Path::new("/var/lib/blocknet-backup/data"))
            .expect_err("guard should reject sibling path");
        assert!(err.to_string().contains("unmanaged"));
    }

    #[test]
    fn managed_path_guard_rejects_traversal_outside_managed_root() {
        let err = validate_managed_path(Path::new("/var/lib/blocknet/../../etc"))
            .expect_err("guard should reject traversal");
        assert!(err.to_string().contains("unmanaged"));
    }

    #[test]
    fn managed_path_guard_accepts_primary_alias_path() {
        validate_managed_path(Path::new("/var/lib/blocknet-primary/data")).expect("managed path");
    }

    #[tokio::test]
    async fn cutover_path_transition_rolls_back_on_validation_failure() {
        let dir = tempdir().expect("tempdir");
        let proxy_include = dir.path().join("upstream.inc");
        fs::write(&proxy_include, "proxy_pass http://127.0.0.1:18331;\n").expect("write include");
        let old_cookie = dir.path().join("old.api.cookie");
        let new_cookie = dir.path().join("new.api.cookie");
        fs::write(&old_cookie, "old").expect("write old cookie");
        fs::write(&new_cookie, "new").expect("write new cookie");
        let active_cookie = dir.path().join("active.api.cookie");
        symlink(&old_cookie, &active_cookie).expect("seed active cookie");

        let err = apply_cutover_path_transition(
            &proxy_include,
            &active_cookie,
            "http://127.0.0.1:18332",
            &new_cookie,
            || async { Err(anyhow!("nginx config invalid")) },
            || async { Ok(()) },
        )
        .await
        .expect_err("validation should fail");

        assert!(err.to_string().contains("validating nginx config"));
        assert_eq!(
            fs::read_to_string(&proxy_include).expect("read include"),
            "proxy_pass http://127.0.0.1:18331;\n"
        );
        assert_eq!(
            fs::read_link(&active_cookie).expect("read active cookie"),
            old_cookie
        );
    }

    #[tokio::test]
    async fn cutover_path_transition_rolls_back_on_reload_failure() {
        let dir = tempdir().expect("tempdir");
        let proxy_include = dir.path().join("upstream.inc");
        fs::write(&proxy_include, "proxy_pass http://127.0.0.1:18331;\n").expect("write include");
        let old_cookie = dir.path().join("old.api.cookie");
        let new_cookie = dir.path().join("new.api.cookie");
        fs::write(&old_cookie, "old").expect("write old cookie");
        fs::write(&new_cookie, "new").expect("write new cookie");
        let active_cookie = dir.path().join("active.api.cookie");
        symlink(&old_cookie, &active_cookie).expect("seed active cookie");

        let err = apply_cutover_path_transition(
            &proxy_include,
            &active_cookie,
            "http://127.0.0.1:18332",
            &new_cookie,
            || async { Ok(()) },
            || async { Err(anyhow!("reload failed")) },
        )
        .await
        .expect_err("reload should fail");

        assert!(err.to_string().contains("reloading nginx"));
        assert_eq!(
            fs::read_to_string(&proxy_include).expect("read include"),
            "proxy_pass http://127.0.0.1:18331;\n"
        );
        assert_eq!(
            fs::read_link(&active_cookie).expect("read active cookie"),
            old_cookie
        );
    }

    #[tokio::test]
    async fn cutover_path_transition_updates_include_and_cookie_on_success() {
        let dir = tempdir().expect("tempdir");
        let proxy_include = dir.path().join("upstream.inc");
        fs::write(&proxy_include, "proxy_pass http://127.0.0.1:18331;\n").expect("write include");
        let old_cookie = dir.path().join("old.api.cookie");
        let new_cookie = dir.path().join("new.api.cookie");
        fs::write(&old_cookie, "old").expect("write old cookie");
        fs::write(&new_cookie, "new").expect("write new cookie");
        let active_cookie = dir.path().join("active.api.cookie");
        symlink(&old_cookie, &active_cookie).expect("seed active cookie");

        apply_cutover_path_transition(
            &proxy_include,
            &active_cookie,
            "http://127.0.0.1:18332",
            &new_cookie,
            || async { Ok(()) },
            || async { Ok(()) },
        )
        .await
        .expect("cutover should succeed");

        assert_eq!(
            fs::read_to_string(&proxy_include).expect("read include"),
            "proxy_pass http://127.0.0.1:18332;\n"
        );
        assert_eq!(
            fs::read_link(&active_cookie).expect("read active cookie"),
            new_cookie
        );
    }

    #[test]
    fn cutover_requires_the_target_to_be_caught_up_on_the_active_chain() {
        let check = CutoverChainCheck {
            active_height: 100,
            active_hash: "AA11".to_string(),
            target_height: 101,
            target_hash_at_active_height: Some("aa11".to_string()),
        };
        ensure_cutover_target_caught_up(RecoveryInstanceId::Standby, &check)
            .expect("a target at or past the active tip on the same chain is fine");

        let behind = CutoverChainCheck {
            target_height: 97,
            ..check.clone()
        };
        let message = ensure_cutover_target_caught_up(RecoveryInstanceId::Standby, &behind)
            .expect_err("a lagging target must be refused")
            .to_string();
        assert!(message.contains("height 97"), "{message}");

        let forked = CutoverChainCheck {
            target_hash_at_active_height: Some("bb22".to_string()),
            ..check.clone()
        };
        let message = ensure_cutover_target_caught_up(RecoveryInstanceId::Standby, &forked)
            .expect_err("a target on another branch must be refused")
            .to_string();
        assert!(message.contains("another branch"), "{message}");

        let unknown = CutoverChainCheck {
            target_hash_at_active_height: None,
            ..check
        };
        ensure_cutover_target_caught_up(RecoveryInstanceId::Standby, &unknown)
            .expect_err("a target that cannot show the active tip must be refused");
    }

    #[test]
    fn cutover_is_refused_while_payout_sends_are_unresolved() {
        let inflight = InflightPayoutSends {
            unresolved_rows: 3,
            unresolved_batches: vec!["batch-a".to_string(), "batch-b".to_string()],
            ..InflightPayoutSends::default()
        };
        let err = ensure_no_inflight_payout_sends_for_cutover(
            RecoveryInstanceId::Standby,
            &inflight,
            &[],
        )
        .expect_err("unresolved sends must block cutover");
        let message = err.to_string();
        assert!(message.contains("refusing cutover to standby"), "{message}");
        assert!(message.contains("batch-a, batch-b"), "{message}");
    }

    #[test]
    fn cutover_is_refused_while_broadcast_payouts_are_unknown_to_the_target() {
        let inflight = InflightPayoutSends {
            broadcast_rows: 2,
            broadcast_tx_hashes: vec!["tx-a".to_string(), "tx-b".to_string()],
            ..InflightPayoutSends::default()
        };
        let err = ensure_no_inflight_payout_sends_for_cutover(
            RecoveryInstanceId::Primary,
            &inflight,
            &["tx-b".to_string()],
        )
        .expect_err("broadcast tx unknown to target must block cutover");
        assert!(err.to_string().contains("tx-b"));

        ensure_no_inflight_payout_sends_for_cutover(RecoveryInstanceId::Primary, &inflight, &[])
            .expect("broadcast txs the target already knows do not block cutover");
        ensure_no_inflight_payout_sends_for_cutover(
            RecoveryInstanceId::Primary,
            &InflightPayoutSends::default(),
            &[],
        )
        .expect("no in-flight sends");
    }

    #[tokio::test]
    async fn cutover_guard_requires_database_url() {
        let err = match PayoutCutoverGuard::acquire("").await {
            Ok(_) => panic!("empty database_url must refuse"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("database_url"));
    }

    fn isolated_payout_schema_url() -> Option<String> {
        let url = std::env::var("BLOCKNET_POOL_TEST_POSTGRES_URL")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())?;
        let schema = format!(
            "blocknet_recovery_test_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).expect("connect admin");
        admin
            .batch_execute(&format!(
                "CREATE SCHEMA {schema};
                 CREATE TABLE {schema}.pending_payouts (
                     address TEXT PRIMARY KEY,
                     amount BIGINT NOT NULL,
                     initiated_at BIGINT NOT NULL,
                     send_started_at BIGINT,
                     tx_hash TEXT,
                     fee BIGINT,
                     sent_at BIGINT,
                     batch_id TEXT
                 );"
            ))
            .expect("create isolated payout schema");
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            let separator = if url.contains('?') { '&' } else { '?' };
            Some(format!(
                "{url}{separator}options=-c%20search_path%3D{schema}"
            ))
        } else {
            Some(format!("{url} options='-c search_path={schema}'"))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cutover_guard_holds_payout_sweep_lock_and_reports_inflight_sends() {
        let Some(url) = tokio::task::spawn_blocking(isolated_payout_schema_url)
            .await
            .unwrap()
        else {
            eprintln!("skipping postgres test: set BLOCKNET_POOL_TEST_POSTGRES_URL");
            return;
        };
        let other_url = url.clone();
        let mut other = tokio::task::spawn_blocking(move || {
            let mut client = connect_payout_inspection_client(&other_url, "test").unwrap();
            client
                .batch_execute(
                    "INSERT INTO pending_payouts VALUES
                        ('queued', 1, 1, NULL, NULL, NULL, NULL, NULL),
                        ('frozen', 2, 1, 5, NULL, NULL, NULL, 'batch-frozen'),
                        ('sent', 3, 1, 5, 'tx-sent', 1, 6, 'batch-sent')",
                )
                .unwrap();
            client
        })
        .await
        .unwrap();

        let (guard, inflight) = PayoutCutoverGuard::acquire(&url).await.expect("take lock");
        assert_eq!(
            inflight.unresolved_batches,
            vec!["batch-frozen".to_string()]
        );
        assert_eq!(inflight.broadcast_tx_hashes, vec!["tx-sent".to_string()]);

        // A payout tick in the pool cannot start while the cutover holds it.
        other = tokio::task::spawn_blocking(move || {
            assert!(!try_acquire_payout_sweep_lock(&mut other).unwrap());
            other
        })
        .await
        .unwrap();
        guard.release().await;

        // While a payout tick holds the lock, the cutover gives up.
        other = tokio::task::spawn_blocking(move || {
            assert!(try_acquire_payout_sweep_lock(&mut other).unwrap());
            other
        })
        .await
        .unwrap();
        let err =
            match PayoutCutoverGuard::acquire_with_wait(&url, Duration::from_millis(600)).await {
                Ok(_) => panic!("cutover must not take the lock during a payout sweep"),
                Err(err) => err,
            };
        assert!(
            err.to_string().contains("payout sweep is still running"),
            "{err:#}"
        );
        tokio::task::spawn_blocking(move || {
            assert!(release_payout_sweep_lock(&mut other).unwrap());
            drop(other);
        })
        .await
        .unwrap();
    }

    fn file_mode(path: &Path) -> u32 {
        fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn write_atomic_replaces_regular_files_with_requested_mode() {
        let dir = tempdir().unwrap();
        let state = dir.path().join("state.json");
        fs::write(&state, "old").unwrap();
        write_atomic(&state, b"new", 0o600).unwrap();
        assert_eq!(fs::read_to_string(&state).unwrap(), "new");
        assert_eq!(file_mode(&state), 0o600);

        let include = dir.path().join("upstream.inc");
        write_atomic(&include, b"proxy_pass x;\n", PUBLIC_FILE_MODE).unwrap();
        assert_eq!(file_mode(&include), 0o644);
        // No temp files are left behind.
        let leftovers = fs::read_dir(dir.path())
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".tmp.")
            })
            .count();
        assert_eq!(leftovers, 0);
    }

    #[test]
    fn write_atomic_refuses_symlinked_target_and_ignores_planted_temp_links() {
        let dir = tempdir().unwrap();
        let victim = dir.path().join("victim");
        fs::write(&victim, "precious").unwrap();

        let state = dir.path().join("state.json");
        symlink(&victim, &state).unwrap();
        let err = write_atomic(&state, b"attacker", 0o600).expect_err("symlink target");
        assert!(err.to_string().contains("not a regular file"), "{err:#}");
        assert_eq!(fs::read_to_string(&victim).unwrap(), "precious");

        // The old predictable temp name no longer redirects the write.
        fs::remove_file(&state).unwrap();
        let legacy_tmp = state.with_extension(format!("tmp.{}", std::process::id()));
        symlink(&victim, &legacy_tmp).unwrap();
        write_atomic(&state, b"state", 0o600).unwrap();
        assert_eq!(fs::read_to_string(&victim).unwrap(), "precious");
        assert_eq!(fs::read_to_string(&state).unwrap(), "state");
        assert!(fs::symlink_metadata(&state).unwrap().file_type().is_file());
    }

    #[test]
    fn persisted_state_is_not_read_through_a_symlink() {
        let dir = tempdir().unwrap();
        let elsewhere = dir.path().join("elsewhere.json");
        fs::write(&elsewhere, r#"{"next_operation_id":7,"operations":[]}"#).unwrap();
        let state = dir.path().join("state.json");
        symlink(&elsewhere, &state).unwrap();
        assert!(load_persisted_state(&state).is_err());

        fs::remove_file(&state).unwrap();
        assert_eq!(load_persisted_state(&state).unwrap().next_operation_id, 1);
        persist_state(&state, &PersistedRecoveryState::default()).unwrap();
        assert_eq!(file_mode(&state), 0o600);
        assert_eq!(load_persisted_state(&state).unwrap().next_operation_id, 1);
    }

    #[test]
    fn pause_marker_never_writes_through_a_symlink() {
        let dir = tempdir().unwrap();
        let victim = dir.path().join("created-by-root");
        let marker = dir.path().join("payouts.pause");

        // Dangling link: must not create the link target.
        symlink(&victim, &marker).unwrap();
        create_pause_marker(&marker).unwrap();
        assert!(!victim.exists());
        assert!(fs::symlink_metadata(&marker).unwrap().file_type().is_file());
        assert_eq!(file_mode(&marker), 0o644);
        create_pause_marker(&marker).unwrap();

        // Link to an existing file: must not touch it.
        fs::remove_file(&marker).unwrap();
        fs::write(&victim, "precious").unwrap();
        symlink(&victim, &marker).unwrap();
        create_pause_marker(&marker).unwrap();
        assert_eq!(fs::read_to_string(&victim).unwrap(), "precious");
        assert_eq!(fs::read_to_string(&marker).unwrap(), "paused\n");

        remove_path_if_exists(&marker).unwrap();
        assert!(fs::symlink_metadata(&marker).is_err());
        assert!(victim.exists());
    }

    #[test]
    fn clear_directory_never_deletes_through_symlinks() {
        let dir = tempdir().unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("nested")).unwrap();
        fs::write(outside.join("keep"), "keep").unwrap();
        fs::write(outside.join("nested").join("keep"), "keep").unwrap();

        let data = dir.path().join("data");
        fs::create_dir_all(data.join("chain").join("deep")).unwrap();
        fs::write(data.join("chain").join("deep").join("block"), "x").unwrap();
        fs::write(data.join("api.cookie"), "token").unwrap();
        symlink(&outside, data.join("link-to-outside")).unwrap();
        symlink(outside.join("keep"), data.join("link-to-file")).unwrap();

        clear_directory_pinned(&data).unwrap();
        assert_eq!(fs::read_dir(&data).unwrap().count(), 0);
        assert!(outside.join("keep").exists());
        assert!(outside.join("nested").join("keep").exists());

        // The data dir itself replaced by a symlink: refuse.
        let swapped = dir.path().join("swapped");
        symlink(&outside, &swapped).unwrap();
        assert!(clear_directory_pinned(&swapped).is_err());
        assert!(outside.join("keep").exists());
    }

    #[test]
    fn symlinks_below_managed_root_are_refused() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("root");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&outside).unwrap();
        symlink(&outside, root.join("data")).unwrap();

        let err = ensure_no_symlinks_below(&root, &root.join("data").join("blocks"))
            .expect_err("symlinked data dir");
        assert!(err.to_string().contains("refusing to follow symlink"));
        ensure_no_symlinks_below(&root, &root.join("missing").join("x")).unwrap();
        ensure_no_symlinks_below(&root, &root).unwrap();
    }

    #[test]
    fn secret_is_not_configured_for_placeholder_file() {
        let dir = tempdir().expect("tempdir");
        let secret_path = dir.path().join("pool-wallet.json");
        fs::write(&secret_path, r#"{"mnemonic":"","password":""}"#).expect("write secret");

        let mut cfg = Config::default();
        cfg.recovery.secret_path = secret_path.display().to_string();

        let agent = RecoveryAgent {
            cfg,
            http: reqwest::Client::new(),
            state: Mutex::new(PersistedRecoveryState::default()),
            status_cache: Mutex::new(None),
            wallet_autoload_retry_after: Mutex::new([None, None]),
        };
        assert!(!agent.secret_is_configured());
    }

    #[test]
    fn secret_is_configured_for_valid_secret_file() {
        let dir = tempdir().expect("tempdir");
        let secret_path = dir.path().join("pool-wallet.json");
        fs::write(
            &secret_path,
            r#"{"mnemonic":"alpha beta gamma","password":"hunter2"}"#,
        )
        .expect("write secret");

        let mut cfg = Config::default();
        cfg.recovery.secret_path = secret_path.display().to_string();

        let agent = RecoveryAgent {
            cfg,
            http: reqwest::Client::new(),
            state: Mutex::new(PersistedRecoveryState::default()),
            status_cache: Mutex::new(None),
            wallet_autoload_retry_after: Mutex::new([None, None]),
        };
        assert!(agent.secret_is_configured());
    }
}
