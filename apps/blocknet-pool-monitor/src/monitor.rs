use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use parking_lot::{Mutex, RwLock};
use reqwest::blocking::Client as BlockingClient;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;

use crate::config::Config;
use pool_common::db::{MonitorHeartbeatUpsert, MonitorIncidentUpsert};
use pool_runtime::admission::UnprocessedSubmitSnapshot;
use pool_runtime::config::CANDIDATE_VALIDATION_QUEUE_SIZE;
use pool_runtime::node::{NodeClient, NodeCurrentProcessBlock, NodeLastProcessBlock, NodeStatus};
use pool_runtime::pgdb::BlockShareTailCounts;
use pool_runtime::pool_activity::{assess_pool_activity, POOL_ACTIVITY_SNAPSHOT_STALE_AFTER};
use pool_runtime::runtime::load_dotenv;
use pool_runtime::service_state::{
    ConnectionSnapshot, HeapSnapshot, PersistedRuntimeSnapshot, ValidationSnapshot,
    LIVE_RUNTIME_SNAPSHOT_META_KEY,
};
use pool_runtime::store::PoolStore;
use pool_runtime::telemetry::{
    ApiPerformanceSnapshot, LatencyHistogramSnapshot, TimedOperationSummary,
};
use pool_runtime::validation::OverloadMode;

const LOCAL_MONITOR_SOURCE: &str = "local";
const MONITOR_LISTEN_ADDR: &str = "127.0.0.1:24784";
const MONITOR_INTERVAL: Duration = Duration::from_secs(10);
const MONITOR_SPOOL_PATH: &str = "/var/lib/blocknet-pool/monitor-spool.jsonl";
const LOCAL_API_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const LOCAL_DAEMON_PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const LOCAL_STRATUM_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const LOCAL_WALLET_PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const EXTERNAL_REFERENCE_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
// Matches BlocknetPoolDaemonSyncing's hold time: brief sync runs are not incidents.
const DAEMON_SYNCING_INCIDENT_AFTER: Duration = Duration::from_secs(5 * 60);
const HEIGHT_DIVERGENCE_THRESHOLD: u64 = 2;
const SEED_STATUS_URLS: &[&str] = &[
    "http://bnt-0.blocknetcrypto.com:28081/status",
    "http://bnt-1.blocknetcrypto.com:28081/status",
    "http://bnt-2.blocknetcrypto.com:28081/status",
    "http://bnt-3.blocknetcrypto.com:28081/status",
    "http://bnt-4.blocknetcrypto.com:28081/status",
];
const POOL_STATUS_URL: &str = "https://bntpool.com/api/status";
const EXPLORER_STATUS_URL: &str = "https://explorer.blocknetcrypto.com/status.json";
const DEFAULT_HEARTBEAT_RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const DEFAULT_INCIDENT_RETENTION: Duration = Duration::from_secs(180 * 24 * 60 * 60);
const HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(60 * 60);
/// Pool shares are compared over this trailing window: hashes under the
/// network target against hashes one to four times above it.
const BLOCK_SHARE_TAIL_WINDOW: Duration = Duration::from_secs(6 * 60 * 60);
const BLOCK_SHARE_TAIL_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Shares newer than this may not be persisted yet, so the window ends here.
const BLOCK_SHARE_TAIL_SETTLE: Duration = Duration::from_secs(2 * 60);
/// With hashes uniform below each target, a hash that reaches four times the
/// network target is under it with this probability.
const BLOCK_SHARE_TAIL_BLOCK_FRACTION: f64 = 0.25;
const STRATUM_SNAPSHOT_STALE_AFTER: Duration = POOL_ACTIVITY_SNAPSHOT_STALE_AFTER;
const TEMPLATE_REFRESH_WARN_AFTER: Duration = Duration::from_secs(45);
const TEMPLATE_REFRESH_CRITICAL_AFTER: Duration = Duration::from_secs(120);
const DAEMON_SLOW_BLOCK_WARN_AFTER: Duration = Duration::from_secs(5);
const DAEMON_SLOW_BLOCK_CRITICAL_AFTER: Duration = Duration::from_secs(15);
const DAEMON_SLOW_BLOCK_RECENT_AFTER: Duration = Duration::from_secs(60);
const POOL_ACTIVITY_LOSS_MIN_THRESHOLD: Duration = Duration::from_secs(60);
// Longer than the API's degraded pending-estimate wait, shorter than the
// nginx proxy timeout, so the probe fails before users see 504s.
const MINER_BALANCE_PROBE_TIMEOUT: Duration = Duration::from_secs(45);
const MINER_BALANCE_PROBE_MAX_AGE: Duration = Duration::from_secs(65);
const POOL_ACTIVITY_LOSS_THRESHOLD_SAMPLES: u32 = 6;

#[derive(Clone, Default)]
struct MonitorSnapshot {
    updated_at: Option<SystemTime>,
    summary_state: String,
    api_up: Option<bool>,
    stratum_up: Option<bool>,
    db_up: Option<bool>,
    daemon_up: Option<bool>,
    daemon_syncing: Option<bool>,
    daemon_current_process_block: Option<NodeCurrentProcessBlock>,
    daemon_last_process_block: Option<NodeLastProcessBlock>,
    chain_height: Option<u64>,
    template_age_seconds: Option<u64>,
    last_refresh_millis: Option<u64>,
    last_refresh_attempt_millis: Option<u64>,
    last_refresh_success_millis: Option<u64>,
    last_status_poll_attempt_millis: Option<u64>,
    last_status_poll_success_millis: Option<u64>,
    template_renewal_failures_total: Option<u64>,
    template_renewal_expired_responses_total: Option<u64>,
    template_submit_expired_responses_total: Option<u64>,
    block_submit_attempts_total: Option<u64>,
    block_submit_full_fallback_attempts_total: Option<u64>,
    block_submit_full_fallback_accepted_total: Option<u64>,
    block_submit_full_fallback_stale_total: Option<u64>,
    block_submit_retries_total: Option<u64>,
    block_submit_recovered_total: Option<u64>,
    block_submit_full_fallback_errors_total: Option<u64>,
    last_block_submit_template_age_seconds: Option<u64>,
    max_accepted_block_template_age_seconds: Option<u64>,
    accepted_blocks_after_ten_minutes_total: Option<u64>,
    stratum_submits_received_total: Option<u64>,
    candidate_classified_total: Option<u64>,
    candidate_permit_acquired_total: Option<u64>,
    candidate_permit_rejected_total: Option<u64>,
    candidate_enqueued_total: Option<u64>,
    candidate_enqueue_rejected_total: Option<u64>,
    candidate_worker_started_total: Option<u64>,
    candidate_persisted_total: Option<u64>,
    candidate_rejected_total: Option<u64>,
    candidate_stale_block_total: Option<u64>,
    candidate_invalid_nonce_total: Option<u64>,
    candidate_disproven_claims_total: Option<u64>,
    candidate_block_accepted_total: Option<u64>,
    candidate_worker_failure_total: Option<u64>,
    candidate_submit_queue_depth: Option<u64>,
    regular_submit_queue_depth: Option<u64>,
    submit_unprocessed: Option<UnprocessedSubmitSnapshot>,
    stratum_connections: Option<ConnectionSnapshot>,
    stratum_heap: Option<HeapSnapshot>,
    stratum_snapshot_age_seconds: Option<u64>,
    connected_miners: Option<u64>,
    connected_workers: Option<u64>,
    estimated_hashrate: Option<f64>,
    wallet_up: Option<bool>,
    miner_balance_probe_up: Option<bool>,
    miner_balance_probe_millis: Option<u64>,
    block_share_tail: Option<BlockShareTailMetrics>,
    last_accepted_share_age_seconds: Option<u64>,
    payout_pending_count: Option<u64>,
    payout_pending_amount: Option<u64>,
    oldest_pending_payout_age_seconds: Option<u64>,
    oldest_pending_send_age_seconds: Option<u64>,
    validation_candidate_queue_depth: Option<u64>,
    validation_regular_queue_depth: Option<u64>,
    reference_height_spread: Option<u64>,
    reference_height_min: Option<u64>,
    reference_height_max: Option<u64>,
    reference_heights: BTreeMap<String, u64>,
    reference_source_up: BTreeMap<String, bool>,
    daemon_instance_heights: BTreeMap<String, u64>,
    daemon_height_spread: Option<u64>,
    api_performance: ApiPerformanceSnapshot,
    stratum_runtime_tasks: BTreeMap<String, TimedOperationSummary>,
    stratum_latency: BTreeMap<String, BTreeMap<String, LatencyHistogramSnapshot>>,
    /// Daemon block-path histograms (families are already `daemon_*`).
    daemon_latency: BTreeMap<String, BTreeMap<String, LatencyHistogramSnapshot>>,
    validation: Option<ValidationSnapshot>,
    growth_mode_active: Option<bool>,
    growth_level: Option<u8>,
    growth_normal_size_submits_per_s: Option<f64>,
    process_metrics: BTreeMap<String, ProcessMetrics>,
    open_public_incidents: u64,
    open_private_incidents: u64,
}

#[derive(Clone, Default)]
struct ProcessMetrics {
    user_cpu_seconds: Option<f64>,
    system_cpu_seconds: Option<f64>,
    rss_bytes: Option<u64>,
    thread_count: Option<u64>,
}

/// A daemon the pool can cut over to, from the recovery section of the config.
#[derive(Clone)]
struct DaemonInstance {
    name: &'static str,
    api: String,
    cookie_path: String,
}

#[derive(Deserialize)]
struct RecoveryInstancesFile {
    recovery: Option<RecoveryInstances>,
}

#[derive(Deserialize)]
struct RecoveryInstances {
    primary: RecoveryInstanceEndpoint,
    standby: RecoveryInstanceEndpoint,
}

#[derive(Deserialize)]
struct RecoveryInstanceEndpoint {
    api: String,
    cookie_path: String,
}

#[derive(Clone)]
struct ReferenceHeightSample {
    source: String,
    height: Option<u64>,
    error: Option<String>,
}

impl ReferenceHeightSample {
    fn ok(source: String, height: u64) -> Self {
        Self {
            source,
            height: Some(height),
            error: None,
        }
    }

    fn err(source: String, error: impl Into<String>) -> Self {
        Self {
            source,
            height: None,
            error: Some(error.into()),
        }
    }
}

#[derive(Deserialize)]
struct PublicChainStatusResponse {
    chain_height: u64,
}

#[derive(Deserialize)]
struct PoolStatusResponse {
    daemon: PoolStatusDaemon,
}

#[derive(Deserialize)]
struct PoolStatusDaemon {
    chain_height: Option<u64>,
}

#[derive(Clone)]
struct DiscordNotifier {
    bot_token: String,
    channel_id: String,
    mention_user_id: Option<String>,
}

impl DiscordNotifier {
    fn from_env() -> Option<Self> {
        let bot_token = std::env::var("DISCORD_BOT_TOKEN").ok()?.trim().to_string();
        let channel_id = std::env::var("DISCORD_CHAIN_DIVERGENCE_CHANNEL_ID")
            .ok()
            .or_else(|| std::env::var("DISCORD_ALERT_CHANNEL_ID").ok())?
            .trim()
            .to_string();
        if bot_token.is_empty() || channel_id.is_empty() {
            return None;
        }
        let mention_user_id = std::env::var("DISCORD_CHAIN_DIVERGENCE_MENTION_USER_ID")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        Some(Self {
            bot_token,
            channel_id,
            mention_user_id,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChainDivergenceTransition {
    Opened,
    Resolved,
}

#[derive(Clone)]
struct ProbeOutcome<T> {
    value: Option<T>,
    error: Option<String>,
}

impl<T> Default for ProbeOutcome<T> {
    fn default() -> Self {
        Self {
            value: None,
            error: None,
        }
    }
}

impl<T> ProbeOutcome<T> {
    fn ok(value: T) -> Self {
        Self {
            value: Some(value),
            error: None,
        }
    }

    fn err(err: impl Into<String>) -> Self {
        Self {
            value: None,
            error: Some(err.into()),
        }
    }
}

// The slow end-to-end probe must never delay the ten-second health sample.
#[derive(Default)]
struct BalanceProbeCache {
    completed: Option<(std::time::Instant, ProbeOutcome<u64>)>,
}

impl BalanceProbeCache {
    fn snapshot(&self, now: std::time::Instant) -> ProbeOutcome<u64> {
        match &self.completed {
            Some((completed_at, result))
                if now.saturating_duration_since(*completed_at) <= MINER_BALANCE_PROBE_MAX_AGE =>
            {
                result.clone()
            }
            _ => ProbeOutcome::err("balance probe has no recent completed result"),
        }
    }
}

async fn run_balance_probe_loop<F, Fut>(cache: Arc<RwLock<BalanceProbeCache>>, mut probe: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<ProbeOutcome<u64>>>,
{
    let mut ticker = tokio::time::interval(MONITOR_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        let Some(result) = probe().await else { return };
        cache.write().completed = Some((std::time::Instant::now(), result));
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct BlockShareTailMetrics {
    window_seconds: u64,
    counts: BlockShareTailCounts,
    /// Chance of this few blocks or fewer among `blocks + near_misses`
    /// hashes, if every block-level hash reached the pool.
    shortfall_pvalue: f64,
    updated_unix: u64,
}

/// Rolling sum of per-slice tail counts over the trailing window.
#[derive(Default)]
struct BlockShareTailWindow {
    /// `(since, until, counts)` per queried slice, oldest first.
    slices: VecDeque<(i64, i64, BlockShareTailCounts)>,
}

impl BlockShareTailWindow {
    /// Where the next query should start, if any slice has been recorded.
    fn covered_until(&self) -> Option<i64> {
        self.slices.back().map(|(_, until, _)| *until)
    }

    fn push(&mut self, since: i64, until: i64, counts: BlockShareTailCounts, window: i64) {
        self.slices.push_back((since, until, counts));
        while self
            .slices
            .front()
            .is_some_and(|(_, slice_until, _)| *slice_until <= until - window)
        {
            self.slices.pop_front();
        }
    }

    fn metrics(&self, updated_unix: u64) -> Option<BlockShareTailMetrics> {
        let (first_since, _, _) = self.slices.front()?;
        let (_, last_until, _) = self.slices.back()?;
        let mut counts = BlockShareTailCounts::default();
        for (_, _, slice) in &self.slices {
            counts.shares += slice.shares;
            counts.expected_blocks += slice.expected_blocks;
            counts.blocks += slice.blocks;
            counts.near_misses += slice.near_misses;
        }
        Some(BlockShareTailMetrics {
            window_seconds: (last_until - first_since).max(0) as u64,
            counts,
            shortfall_pvalue: binomial_lower_tail(
                counts.blocks,
                counts.blocks + counts.near_misses,
                BLOCK_SHARE_TAIL_BLOCK_FRACTION,
            ),
            updated_unix,
        })
    }
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// P(X <= k) for X ~ Binomial(n, p), summed in log space.
fn binomial_lower_tail(k: u64, n: u64, p: f64) -> f64 {
    if k >= n {
        return 1.0;
    }
    let (ln_p, ln_q) = (p.ln(), (1.0 - p).ln());
    let mut ln_pmf = n as f64 * ln_q;
    let mut total = ln_pmf.exp();
    for i in 0..k {
        ln_pmf += ((n - i) as f64).ln() - ((i + 1) as f64).ln() + ln_p - ln_q;
        total += ln_pmf.exp();
    }
    total.min(1.0)
}

#[derive(Clone, Default)]
struct ConditionState {
    last_failure: Option<MonitorIncidentUpsert>,
}

impl ConditionState {
    fn observe(
        &mut self,
        condition: IncidentCondition,
        now: SystemTime,
        actions: &mut Vec<IncidentStoreAction>,
    ) {
        if condition.active {
            let started_at = self
                .last_failure
                .as_ref()
                .map_or(now, |failure| failure.started_at);
            let failure = MonitorIncidentUpsert {
                dedupe_key: condition.dedupe_key.to_string(),
                kind: condition.kind.to_string(),
                severity: condition.severity.to_string(),
                visibility: condition.visibility.to_string(),
                source: LOCAL_MONITOR_SOURCE.to_string(),
                summary: condition
                    .detail
                    .clone()
                    .unwrap_or_else(|| condition.kind.replace('_', " ")),
                detail: condition.detail,
                started_at,
                updated_at: now,
            };
            if now.duration_since(started_at).unwrap_or_default() >= condition.threshold {
                actions.push(IncidentStoreAction::Upsert(failure.clone()));
            }
            self.last_failure = Some(failure);
            return;
        }

        // The threshold may first be reached on recovery. Keep the failure's
        // detail and severity even when the healthy sample has its own detail.
        if let Some(failure) = self.last_failure.take() {
            if now.duration_since(failure.started_at).unwrap_or_default() >= condition.threshold {
                actions.push(IncidentStoreAction::Upsert(failure));
            }
        }
        // Also close any incident still open across a monitor restart.
        actions.push(IncidentStoreAction::Resolve {
            dedupe_key: condition.dedupe_key.to_string(),
            ended_at: now,
        });
    }
}

impl IncidentState {
    fn record_template_lag(
        &mut self,
        lag: Option<u64>,
        now: SystemTime,
        actions: &mut Vec<IncidentStoreAction>,
    ) {
        let lag = lag.unwrap_or_default();
        let active = lag >= TEMPLATE_REFRESH_WARN_AFTER.as_millis() as u64;
        self.peak_template_lag = if active {
            self.peak_template_lag.max(lag)
        } else {
            0
        };
        self.template_stale.observe(
            IncidentCondition {
                dedupe_key: "local_template_stale",
                kind: "template_stale",
                severity: if self.peak_template_lag
                    >= TEMPLATE_REFRESH_CRITICAL_AFTER.as_millis() as u64
                {
                    "critical"
                } else {
                    "warn"
                },
                visibility: "public",
                active,
                threshold: Duration::ZERO,
                detail: active.then(|| {
                    format!(
                        "peak template refresh lag was {}s",
                        self.peak_template_lag / 1000
                    )
                }),
            },
            now,
            actions,
        );
    }
}

struct IncidentCondition {
    dedupe_key: &'static str,
    kind: &'static str,
    severity: &'static str,
    visibility: &'static str,
    active: bool,
    threshold: Duration,
    detail: Option<String>,
}

#[derive(Clone, Copy)]
struct SummaryStateInput {
    api_up: bool,
    stratum_up: bool,
    snapshot_fresh: bool,
    db_up: bool,
    daemon_ready: bool,
    template_refresh_millis: Option<u64>,
    daemon_slow_block_severity: Option<&'static str>,
    pool_activity_loss_severity: Option<&'static str>,
    validation_backlog_severity: Option<&'static str>,
    payout_queue_severity: Option<&'static str>,
    share_ingest_severity: Option<&'static str>,
    reference_height_divergence_severity: Option<&'static str>,
    wallet_ready: bool,
}

#[derive(Clone, Default)]
struct IncidentState {
    api_down: ConditionState,
    db_down: ConditionState,
    stratum_down: ConditionState,
    snapshot_stale: ConditionState,
    peak_template_lag: u64,
    pool_activity_lost: ConditionState,
    daemon_down: ConditionState,
    daemon_syncing: ConditionState,
    daemon_slow_block_processing: ConditionState,
    template_stale: ConditionState,
    validation_backlog: ConditionState,
    payout_queue_stalled: ConditionState,
    wallet_unavailable: ConditionState,
    share_ingest_stalled: ConditionState,
    reference_height_divergence: ConditionState,
}

#[derive(Clone, Default)]
struct PendingPayoutSummary {
    count: u64,
    amount: u64,
    oldest_pending_at: Option<SystemTime>,
    oldest_send_started_at: Option<SystemTime>,
}

#[derive(Clone)]
struct MonitorSample {
    sampled_at: SystemTime,
    api_probe: ProbeOutcome<()>,
    stratum_probe: ProbeOutcome<()>,
    db_probe: ProbeOutcome<()>,
    daemon_status: ProbeOutcome<NodeStatus>,
    daemon_latency: Option<BTreeMap<String, BTreeMap<String, LatencyHistogramSnapshot>>>,
    wallet_probe: ProbeOutcome<()>,
    miner_balance_probe: Option<ProbeOutcome<u64>>,
    runtime_snapshot: Option<PersistedRuntimeSnapshot>,
    api_performance: Option<ApiPerformanceSnapshot>,
    process_metrics: BTreeMap<String, ProcessMetrics>,
    payout_summary: Option<PendingPayoutSummary>,
    reference_heights: Vec<ReferenceHeightSample>,
    daemon_instance_heights: BTreeMap<String, u64>,
    summary_state: String,
}

enum IncidentStoreAction {
    Upsert(MonitorIncidentUpsert),
    Resolve {
        dedupe_key: String,
        ended_at: SystemTime,
    },
}

#[derive(Clone)]
struct MonitorHttpState {
    snapshot: Arc<RwLock<MonitorSnapshot>>,
    interval: Duration,
}

pub(crate) async fn run_monitor(config_path: &Path) -> Result<()> {
    load_dotenv(config_path);
    let cfg = Config::load(config_path)?;
    let cfg_for_store = cfg.clone();
    let store = tokio::task::spawn_blocking(move || {
        PoolStore::open(
            &cfg_for_store.runtime.database_url,
            cfg_for_store.runtime.database_pool_size,
        )
    })
    .await
    .context("join monitor store initialization task")??;
    let daemon_api = cfg.runtime.daemon_api.clone();
    let daemon_cookie_path = cfg.runtime.daemon_cookie_path.clone();
    let node =
        tokio::task::spawn_blocking(move || NodeClient::new(&daemon_api, &daemon_cookie_path))
            .await
            .context("join monitor node initialization task")??;
    let node = Arc::new(node);
    let api_client = build_http_client(LOCAL_API_PROBE_TIMEOUT, true)?;
    let external_client = build_http_client(EXTERNAL_REFERENCE_PROBE_TIMEOUT, false)?;
    let daemon_instances = load_daemon_instances(config_path)?;
    let monitor = Arc::new(MonitorRuntime {
        cfg: cfg.clone(),
        store,
        node,
        api_client,
        external_client,
        daemon_instances,
        discord_notifier: DiscordNotifier::from_env(),
        metrics: Arc::new(RwLock::new(MonitorSnapshot {
            summary_state: "starting".to_string(),
            ..MonitorSnapshot::default()
        })),
        incidents: Arc::new(Mutex::new(IncidentState::default())),
        spool_path: PathBuf::from(MONITOR_SPOOL_PATH),
        interval: MONITOR_INTERVAL,
        last_housekeeping_at: Arc::new(Mutex::new(None)),
        balance_probe: Arc::new(RwLock::new(BalanceProbeCache::default())),
    });

    let balance_monitor = Arc::clone(&monitor);
    let balance_cache = Arc::clone(&monitor.balance_probe);
    tokio::spawn(async move {
        run_balance_probe_loop(balance_cache, || balance_monitor.probe_miner_balance()).await;
    });

    let tail_monitor = Arc::clone(&monitor);
    tokio::spawn(async move {
        tail_monitor.block_share_tail_loop().await;
    });

    let loop_monitor = Arc::clone(&monitor);
    tokio::spawn(async move {
        if let Err(err) = loop_monitor.monitor_loop().await {
            tracing::error!(error = %err, "monitor loop exited");
        }
    });

    let state = MonitorHttpState {
        snapshot: Arc::clone(&monitor.metrics),
        interval: monitor.interval,
    };
    let addr = monitor.listen_addr();
    let app = Router::new()
        .route("/metrics", get(handle_metrics))
        .route("/healthz", get(handle_healthz))
        .with_state(state);

    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind monitor listen address {addr}"))?;
    axum::serve(listener, app)
        .await
        .context("serve monitor http endpoint")
}

struct MonitorRuntime {
    cfg: Config,
    store: Arc<PoolStore>,
    node: Arc<NodeClient>,
    api_client: BlockingClient,
    external_client: BlockingClient,
    daemon_instances: Vec<DaemonInstance>,
    discord_notifier: Option<DiscordNotifier>,
    metrics: Arc<RwLock<MonitorSnapshot>>,
    incidents: Arc<Mutex<IncidentState>>,
    spool_path: PathBuf,
    interval: Duration,
    last_housekeeping_at: Arc<Mutex<Option<SystemTime>>>,
    balance_probe: Arc<RwLock<BalanceProbeCache>>,
}

impl MonitorRuntime {
    fn listen_addr(&self) -> SocketAddr {
        MONITOR_LISTEN_ADDR
            .parse()
            .expect("monitor listen address constant should parse")
    }

    async fn run_store_task<R, F>(&self, label: &'static str, op: F) -> Result<R>
    where
        R: Send + 'static,
        F: FnOnce(Arc<PoolStore>) -> Result<R> + Send + 'static,
    {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || op(store))
            .await
            .with_context(|| format!("join {label}"))?
    }

    async fn monitor_loop(self: Arc<Self>) -> Result<()> {
        let mut ticker = tokio::time::interval(self.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let sampled_at = SystemTime::now();
            let sample = self.collect_sample(sampled_at).await;
            if let Err(err) = self.persist_sample(&sample).await {
                tracing::warn!(error = %err, "failed persisting monitor sample");
                self.update_metrics(&sample).await;
            } else if let Err(err) = self.sync_incidents(&sample).await {
                tracing::warn!(error = %err, "failed syncing monitor incidents");
                self.update_metrics(&sample).await;
            } else {
                self.update_metrics(&sample).await;
            }
        }
    }

    async fn collect_sample(&self, sampled_at: SystemTime) -> MonitorSample {
        // Probes are independent; each follow-up read runs only after the
        // probe it depends on has succeeded.
        let api_branch = async {
            let api = self.probe_api().await;
            let api_performance = if api.error.is_none() {
                self.load_api_performance().await
            } else {
                None
            };
            (api, api_performance)
        };
        let db_branch = async {
            let db = self.probe_database().await;
            let (runtime_snapshot, payout_summary) = if db.error.is_none() {
                tokio::join!(self.load_runtime_snapshot(), self.load_pending_payouts())
            } else {
                (None, None)
            };
            (db, runtime_snapshot, payout_summary)
        };
        let daemon_branch = async {
            let daemon = self.probe_daemon().await;
            let (wallet, daemon_latency) = if daemon.error.is_none() {
                tokio::join!(self.probe_wallet(), self.probe_daemon_latency())
            } else {
                (ProbeOutcome::default(), None)
            };
            (daemon, wallet, daemon_latency)
        };
        let (
            (api, api_performance),
            stratum,
            (db, runtime_snapshot, payout_summary),
            (daemon, wallet, daemon_latency),
            reference_heights,
            daemon_instance_heights,
            process_metrics,
        ) = tokio::join!(
            api_branch,
            self.probe_stratum(),
            db_branch,
            daemon_branch,
            self.probe_reference_heights(),
            self.probe_daemon_instance_heights(),
            self.load_process_metrics(),
        );
        let miner_balance = if self.cfg.balance_probe_address.trim().is_empty() {
            None
        } else {
            Some(
                self.balance_probe
                    .read()
                    .snapshot(std::time::Instant::now()),
            )
        };

        let template_refresh_millis = runtime_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.jobs.last_refresh_millis);
        let stratum_snapshot_fresh = runtime_snapshot_age(sampled_at, runtime_snapshot.as_ref())
            .is_some_and(|age| age <= STRATUM_SNAPSHOT_STALE_AFTER);
        let validation_backlog = validation_backlog_state(
            runtime_snapshot.as_ref(),
            validation_queue_capacity(&self.cfg),
        );
        let payout_queue_stalled =
            payout_queue_state(&self.cfg, sampled_at, payout_summary.as_ref());
        let share_ingest_stalled = share_progress_state(sampled_at, runtime_snapshot.as_ref());
        let pool_activity_lost = pool_activity_loss_state(
            sampled_at,
            runtime_snapshot.as_ref(),
            STRATUM_SNAPSHOT_STALE_AFTER,
        );
        let daemon_slow_block = daemon_slow_block_state(sampled_at, daemon.value.as_ref());
        let reference_height_divergence =
            reference_height_divergence_state(&reference_heights, HEIGHT_DIVERGENCE_THRESHOLD);
        let summary_state = summarize_state(SummaryStateInput {
            api_up: api.error.is_none(),
            stratum_up: stratum.error.is_none(),
            snapshot_fresh: stratum_snapshot_fresh,
            db_up: db.error.is_none(),
            daemon_ready: daemon.value.as_ref().is_some_and(|status| !status.syncing),
            template_refresh_millis,
            daemon_slow_block_severity: daemon_slow_block.as_ref().map(|(severity, _)| *severity),
            pool_activity_loss_severity: pool_activity_lost.as_ref().map(|(severity, _)| *severity),
            validation_backlog_severity: validation_backlog.as_ref().map(|(severity, _)| *severity),
            payout_queue_severity: payout_queue_stalled.as_ref().map(|(severity, _)| *severity),
            share_ingest_severity: share_ingest_stalled.as_ref().map(|(severity, _)| *severity),
            reference_height_divergence_severity: reference_height_divergence
                .as_ref()
                .map(|(severity, _, _)| *severity),
            wallet_ready: wallet.error.is_none(),
        })
        .to_string();

        MonitorSample {
            sampled_at,
            api_probe: api,
            stratum_probe: stratum,
            db_probe: db,
            daemon_status: daemon,
            daemon_latency,
            wallet_probe: wallet,
            miner_balance_probe: miner_balance,
            runtime_snapshot,
            api_performance,
            process_metrics,
            payout_summary,
            reference_heights,
            daemon_instance_heights,
            summary_state,
        }
    }

    async fn persist_sample(&self, sample: &MonitorSample) -> Result<()> {
        if sample.db_probe.error.is_some() {
            append_spool_entry(&self.spool_path, &self.sample_to_heartbeat(sample, false)?)?;
            return Ok(());
        }

        self.flush_spool().await?;
        self.backfill_local_gap(sample.sampled_at).await?;
        let heartbeat = self.sample_to_heartbeat(sample, false)?;
        self.run_store_task("monitor heartbeat upsert task", move |store| {
            store.upsert_monitor_heartbeat(&heartbeat)
        })
        .await?;
        self.prune_old_heartbeats(sample.sampled_at).await?;
        Ok(())
    }

    async fn sync_incidents(&self, sample: &MonitorSample) -> Result<()> {
        if sample.db_probe.error.is_some() {
            return Ok(());
        }

        let mut incidents = { self.incidents.lock().clone() };
        let mut actions = Vec::new();
        let now = sample.sampled_at;
        let daemon_syncing = sample
            .daemon_status
            .value
            .as_ref()
            .is_some_and(|status| status.syncing);
        let template_refresh_millis = sample
            .runtime_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.jobs.last_refresh_millis);
        let snapshot_age = runtime_snapshot_age(now, sample.runtime_snapshot.as_ref());
        let validation_backlog = validation_backlog_state(
            sample.runtime_snapshot.as_ref(),
            validation_queue_capacity(&self.cfg),
        );
        let payout_queue_stalled =
            payout_queue_state(&self.cfg, now, sample.payout_summary.as_ref());
        let share_ingest_stalled = share_progress_state(now, sample.runtime_snapshot.as_ref());
        let pool_activity_lost = pool_activity_loss_state(
            now,
            sample.runtime_snapshot.as_ref(),
            STRATUM_SNAPSHOT_STALE_AFTER,
        );
        let daemon_slow_block = daemon_slow_block_state(now, sample.daemon_status.value.as_ref());
        let reference_height_divergence = reference_height_divergence_state(
            &sample.reference_heights,
            HEIGHT_DIVERGENCE_THRESHOLD,
        );
        let reference_height_divergence_was_active =
            incidents.reference_height_divergence.last_failure.is_some();

        incidents.api_down.observe(
            IncidentCondition {
                dedupe_key: "local_api_down",
                kind: "api_down",
                severity: "critical",
                visibility: "public",
                active: sample.api_probe.error.is_some(),
                threshold: Duration::from_secs(20),
                detail: sample.api_probe.error.clone(),
            },
            now,
            &mut actions,
        );
        incidents.db_down.observe(
            IncidentCondition {
                dedupe_key: "local_database_down",
                kind: "pool_database_down",
                severity: "critical",
                visibility: "public",
                active: sample.db_probe.error.is_some(),
                threshold: Duration::from_secs(20),
                detail: sample.db_probe.error.clone(),
            },
            now,
            &mut actions,
        );
        incidents.stratum_down.observe(
            IncidentCondition {
                dedupe_key: "local_stratum_down",
                kind: "stratum_down",
                severity: "critical",
                visibility: "public",
                active: sample.stratum_probe.error.is_some(),
                threshold: Duration::from_secs(30),
                detail: sample.stratum_probe.error.clone(),
            },
            now,
            &mut actions,
        );
        incidents.snapshot_stale.observe(
            IncidentCondition {
                dedupe_key: "local_stratum_snapshot_stale",
                kind: "stratum_snapshot_stale",
                severity: "warn",
                visibility: "private",
                active: snapshot_age.is_none_or(|age| age > STRATUM_SNAPSHOT_STALE_AFTER),
                threshold: STRATUM_SNAPSHOT_STALE_AFTER,
                detail: Some(match snapshot_age {
                    Some(age) => format!("Stratum runtime snapshot is {}s old", age.as_secs()),
                    None => "Stratum runtime snapshot is unavailable".into(),
                }),
            },
            now,
            &mut actions,
        );
        incidents.pool_activity_lost.observe(
            IncidentCondition {
                dedupe_key: "local_pool_activity_lost",
                kind: "pool_activity_lost",
                severity: pool_activity_lost
                    .as_ref()
                    .map(|(severity, _)| *severity)
                    .unwrap_or("critical"),
                visibility: "private",
                active: pool_activity_lost.is_some(),
                threshold: self
                    .interval
                    .saturating_mul(POOL_ACTIVITY_LOSS_THRESHOLD_SAMPLES)
                    .max(POOL_ACTIVITY_LOSS_MIN_THRESHOLD),
                detail: pool_activity_lost.map(|(_, detail)| detail),
            },
            now,
            &mut actions,
        );
        incidents.daemon_down.observe(
            IncidentCondition {
                dedupe_key: "local_daemon_down",
                kind: "daemon_down",
                severity: "critical",
                visibility: "public",
                active: sample.daemon_status.error.is_some(),
                threshold: Duration::from_secs(30),
                detail: sample.daemon_status.error.clone(),
            },
            now,
            &mut actions,
        );
        incidents.daemon_syncing.observe(
            IncidentCondition {
                dedupe_key: "local_daemon_syncing",
                kind: "daemon_syncing",
                severity: "warn",
                visibility: "public",
                active: daemon_syncing,
                threshold: DAEMON_SYNCING_INCIDENT_AFTER,
                detail: Some("daemon reported syncing".to_string()),
            },
            now,
            &mut actions,
        );
        incidents.daemon_slow_block_processing.observe(
            IncidentCondition {
                dedupe_key: "local_daemon_slow_block_processing",
                kind: "daemon_slow_block_processing",
                severity: daemon_slow_block
                    .as_ref()
                    .map(|(severity, _)| *severity)
                    .unwrap_or("warn"),
                visibility: "public",
                active: daemon_slow_block.is_some(),
                threshold: Duration::from_secs(0),
                detail: daemon_slow_block.map(|(_, detail)| detail),
            },
            now,
            &mut actions,
        );
        incidents.record_template_lag(template_refresh_millis, now, &mut actions);
        incidents.validation_backlog.observe(
            IncidentCondition {
                dedupe_key: "local_validation_backlog",
                kind: "validation_backlog",
                severity: validation_backlog
                    .as_ref()
                    .map(|(severity, _)| *severity)
                    .unwrap_or("warn"),
                visibility: "private",
                active: validation_backlog.is_some(),
                threshold: Duration::from_secs(60),
                detail: validation_backlog.map(|(_, detail)| detail),
            },
            now,
            &mut actions,
        );
        incidents.payout_queue_stalled.observe(
            IncidentCondition {
                dedupe_key: "local_payout_queue_stalled",
                kind: "payout_queue_stalled",
                severity: payout_queue_stalled
                    .as_ref()
                    .map(|(severity, _)| *severity)
                    .unwrap_or("warn"),
                visibility: "private",
                active: payout_queue_stalled.is_some(),
                threshold: Duration::from_secs(0),
                detail: payout_queue_stalled.map(|(_, detail)| detail),
            },
            now,
            &mut actions,
        );
        incidents.wallet_unavailable.observe(
            IncidentCondition {
                dedupe_key: "local_wallet_unavailable",
                kind: "wallet_unavailable",
                severity: "warn",
                visibility: "private",
                active: sample.wallet_probe.error.is_some(),
                threshold: Duration::from_secs(10 * 60),
                detail: sample.wallet_probe.error.clone(),
            },
            now,
            &mut actions,
        );
        incidents.share_ingest_stalled.observe(
            IncidentCondition {
                dedupe_key: "local_share_ingest_stalled",
                kind: "share_ingest_stalled",
                severity: share_ingest_stalled
                    .as_ref()
                    .map(|(severity, _)| *severity)
                    .unwrap_or("warn"),
                visibility: "private",
                active: share_ingest_stalled.is_some(),
                threshold: Duration::from_secs(0),
                detail: share_ingest_stalled.map(|(_, detail)| detail),
            },
            now,
            &mut actions,
        );
        incidents.reference_height_divergence.observe(
            IncidentCondition {
                dedupe_key: "external_chain_height_divergence",
                kind: "chain_height_divergence",
                severity: "critical",
                visibility: "public",
                active: reference_height_divergence.is_some(),
                threshold: Duration::from_secs(0),
                detail: reference_height_divergence
                    .as_ref()
                    .map(|(_, _, detail)| detail.clone()),
            },
            now,
            &mut actions,
        );
        let reference_height_divergence_is_active =
            incidents.reference_height_divergence.last_failure.is_some();
        let reference_height_divergence_transition = match (
            reference_height_divergence_was_active,
            reference_height_divergence_is_active,
        ) {
            (false, true) => Some(ChainDivergenceTransition::Opened),
            (true, false) => Some(ChainDivergenceTransition::Resolved),
            _ => None,
        };

        *self.incidents.lock() = incidents;
        if !actions.is_empty() {
            self.run_store_task("apply monitor incident updates", move |store| {
                for action in actions {
                    match action {
                        IncidentStoreAction::Upsert(incident) => {
                            store.upsert_monitor_incident(&incident)?;
                        }
                        IncidentStoreAction::Resolve {
                            dedupe_key,
                            ended_at,
                        } => {
                            store.resolve_monitor_incident(&dedupe_key, ended_at)?;
                        }
                    }
                }
                Ok(())
            })
            .await?;
        }
        if let Some(transition) = reference_height_divergence_transition {
            let detail = reference_height_divergence
                .as_ref()
                .map(|(_, _, detail)| detail.clone())
                .unwrap_or_else(|| {
                    format!(
                        "height spread returned within {} blocks",
                        HEIGHT_DIVERGENCE_THRESHOLD
                    )
                });
            self.notify_chain_divergence(transition, detail).await;
        }

        Ok(())
    }

    async fn update_metrics(&self, sample: &MonitorSample) {
        let (open_public, open_private) = if sample.db_probe.error.is_none() {
            tokio::join!(
                self.open_monitor_incident_count("public"),
                self.open_monitor_incident_count("private"),
            )
        } else {
            (0, 0)
        };
        let daemon = sample.daemon_status.value.as_ref();
        let runtime = sample.runtime_snapshot.as_ref();
        let mut metrics = self.metrics.write();
        metrics.updated_at = Some(sample.sampled_at);
        metrics.summary_state = sample.summary_state.clone();
        metrics.api_up = Some(sample.api_probe.error.is_none());
        metrics.stratum_up = Some(sample.stratum_probe.error.is_none());
        metrics.db_up = Some(sample.db_probe.error.is_none());
        metrics.daemon_up = Some(sample.daemon_status.error.is_none());
        metrics.daemon_syncing = daemon.map(|status| status.syncing);
        metrics.daemon_current_process_block =
            daemon.and_then(|status| status.current_process_block.clone());
        metrics.daemon_last_process_block =
            daemon.and_then(|status| status.last_process_block.clone());
        metrics.chain_height = daemon.map(|status| status.chain_height);
        metrics.miner_balance_probe_up = sample
            .miner_balance_probe
            .as_ref()
            .map(|probe| probe.error.is_none());
        metrics.miner_balance_probe_millis = sample
            .miner_balance_probe
            .as_ref()
            .and_then(|probe| probe.value);
        metrics.template_age_seconds =
            runtime.and_then(|snapshot| snapshot.jobs.template_age_seconds);
        metrics.last_refresh_millis =
            runtime.and_then(|snapshot| snapshot.jobs.last_refresh_millis);
        metrics.last_refresh_attempt_millis =
            runtime.and_then(|snapshot| snapshot.jobs.last_refresh_attempt_millis);
        metrics.last_refresh_success_millis =
            runtime.and_then(|snapshot| snapshot.jobs.last_refresh_success_millis);
        metrics.last_status_poll_attempt_millis =
            runtime.and_then(|snapshot| snapshot.jobs.last_status_poll_attempt_millis);
        metrics.last_status_poll_success_millis =
            runtime.and_then(|snapshot| snapshot.jobs.last_status_poll_success_millis);
        metrics.template_renewal_failures_total =
            runtime.map(|snapshot| snapshot.jobs.template_renewal_failures_total);
        metrics.template_renewal_expired_responses_total =
            runtime.map(|snapshot| snapshot.jobs.template_renewal_expired_responses_total);
        metrics.template_submit_expired_responses_total =
            runtime.map(|snapshot| snapshot.jobs.template_submit_expired_responses_total);
        metrics.block_submit_attempts_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_attempts_total);
        metrics.block_submit_full_fallback_attempts_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_full_fallback_attempts_total);
        metrics.block_submit_full_fallback_accepted_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_full_fallback_accepted_total);
        metrics.block_submit_retries_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_retries_total);
        metrics.block_submit_recovered_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_recovered_total);
        metrics.block_submit_full_fallback_stale_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_full_fallback_stale_total);
        metrics.block_submit_full_fallback_errors_total =
            runtime.map(|snapshot| snapshot.jobs.block_submit_full_fallback_errors_total);
        metrics.last_block_submit_template_age_seconds =
            runtime.map(|snapshot| snapshot.jobs.last_block_submit_template_age_seconds);
        metrics.max_accepted_block_template_age_seconds =
            runtime.map(|snapshot| snapshot.jobs.max_accepted_block_template_age_seconds);
        metrics.accepted_blocks_after_ten_minutes_total =
            runtime.map(|snapshot| snapshot.jobs.accepted_blocks_after_ten_minutes_total);
        metrics.stratum_submits_received_total =
            runtime.map(|snapshot| snapshot.submit.submits_received_total);
        metrics.candidate_classified_total =
            runtime.map(|snapshot| snapshot.submit.candidate_classified_total);
        metrics.candidate_permit_acquired_total =
            runtime.map(|snapshot| snapshot.submit.candidate_permit_acquired_total);
        metrics.candidate_permit_rejected_total =
            runtime.map(|snapshot| snapshot.submit.candidate_permit_rejected_total);
        metrics.candidate_enqueued_total =
            runtime.map(|snapshot| snapshot.submit.candidate_enqueued_total);
        metrics.candidate_enqueue_rejected_total =
            runtime.map(|snapshot| snapshot.submit.candidate_enqueue_rejected_total);
        metrics.candidate_worker_started_total =
            runtime.map(|snapshot| snapshot.submit.candidate_worker_started_total);
        metrics.candidate_persisted_total =
            runtime.map(|snapshot| snapshot.submit.candidate_persisted_total);
        metrics.candidate_rejected_total =
            runtime.map(|snapshot| snapshot.submit.candidate_rejected_total);
        metrics.candidate_stale_block_total =
            runtime.map(|snapshot| snapshot.submit.candidate_stale_block_total);
        metrics.candidate_invalid_nonce_total =
            runtime.map(|snapshot| snapshot.submit.candidate_invalid_nonce_total);
        metrics.candidate_disproven_claims_total =
            runtime.map(|snapshot| snapshot.validation.candidate_false_claims);
        metrics.candidate_block_accepted_total =
            runtime.map(|snapshot| snapshot.submit.candidate_block_accepted_total);
        metrics.candidate_worker_failure_total =
            runtime.map(|snapshot| snapshot.submit.candidate_worker_failure_total);
        metrics.candidate_submit_queue_depth =
            runtime.map(|snapshot| snapshot.submit.candidate_queue_depth as u64);
        metrics.regular_submit_queue_depth =
            runtime.map(|snapshot| snapshot.submit.regular_queue_depth as u64);
        metrics.submit_unprocessed = runtime.map(|snapshot| snapshot.submit.unprocessed);
        metrics.stratum_connections = runtime.and_then(|snapshot| snapshot.submit.connections);
        metrics.stratum_heap = runtime.and_then(|snapshot| snapshot.submit.heap);
        metrics.stratum_snapshot_age_seconds =
            runtime_snapshot_age(sample.sampled_at, runtime).map(|age| age.as_secs());
        metrics.connected_miners = runtime.map(|snapshot| snapshot.connected_miners as u64);
        metrics.connected_workers = runtime.map(|snapshot| snapshot.connected_workers as u64);
        metrics.estimated_hashrate = runtime.map(|snapshot| snapshot.estimated_hashrate);
        metrics.wallet_up = Some(sample.wallet_probe.error.is_none());
        metrics.last_accepted_share_age_seconds = age_seconds_since(
            sample.sampled_at,
            runtime.and_then(|snapshot| snapshot.last_share_at),
        );
        metrics.payout_pending_count = sample.payout_summary.as_ref().map(|summary| summary.count);
        metrics.payout_pending_amount =
            sample.payout_summary.as_ref().map(|summary| summary.amount);
        metrics.oldest_pending_payout_age_seconds = age_seconds_since(
            sample.sampled_at,
            sample
                .payout_summary
                .as_ref()
                .and_then(|summary| summary.oldest_pending_at),
        );
        metrics.oldest_pending_send_age_seconds = age_seconds_since(
            sample.sampled_at,
            sample
                .payout_summary
                .as_ref()
                .and_then(|summary| summary.oldest_send_started_at),
        );
        metrics.validation_candidate_queue_depth =
            runtime.map(|snapshot| snapshot.validation.candidate_queue_depth as u64);
        metrics.validation_regular_queue_depth =
            runtime.map(|snapshot| snapshot.validation.regular_queue_depth as u64);
        let observed_reference_heights = sample
            .reference_heights
            .iter()
            .filter_map(|item| item.height)
            .collect::<Vec<_>>();
        metrics.reference_height_spread = match (
            observed_reference_heights.iter().min(),
            observed_reference_heights.iter().max(),
        ) {
            (Some(min_height), Some(max_height)) => Some(max_height.saturating_sub(*min_height)),
            _ => None,
        };
        metrics.reference_height_min = observed_reference_heights.iter().min().copied();
        metrics.reference_height_max = observed_reference_heights.iter().max().copied();
        metrics.reference_heights = sample
            .reference_heights
            .iter()
            .filter_map(|item| item.height.map(|height| (item.source.clone(), height)))
            .collect();
        metrics.reference_source_up = sample
            .reference_heights
            .iter()
            .map(|item| (item.source.clone(), item.error.is_none()))
            .collect();
        metrics.daemon_height_spread = daemon_height_spread(&sample.daemon_instance_heights);
        metrics.daemon_instance_heights = sample.daemon_instance_heights.clone();
        metrics.api_performance = sample.api_performance.clone().unwrap_or_default();
        metrics.stratum_runtime_tasks = runtime
            .map(|snapshot| snapshot.runtime_tasks.clone())
            .unwrap_or_default();
        metrics.stratum_latency = runtime
            .map(|snapshot| snapshot.latency.clone())
            .unwrap_or_default();
        if let Some(daemon_latency) = sample.daemon_latency.as_ref() {
            metrics.daemon_latency = daemon_latency.clone();
        }
        metrics.validation = runtime.map(|snapshot| snapshot.validation);
        metrics.growth_mode_active = runtime.map(|snapshot| snapshot.submit.growth_mode_active);
        // Engines from before level 2 report only the flag.
        metrics.growth_level = runtime.map(|snapshot| {
            snapshot
                .submit
                .growth_level
                .max(u8::from(snapshot.submit.growth_mode_active))
        });
        metrics.growth_normal_size_submits_per_s =
            runtime.and_then(|snapshot| snapshot.submit.growth_normal_size_submits_per_s);
        metrics.process_metrics = sample.process_metrics.clone();
        metrics.open_public_incidents = open_public;
        metrics.open_private_incidents = open_private;
    }

    async fn open_monitor_incident_count(&self, scope: &'static str) -> u64 {
        self.run_store_task("load open monitor incidents", move |store| {
            store.get_open_monitor_incidents(Some(scope))
        })
        .await
        .map(|items| items.len() as u64)
        .unwrap_or(0)
    }

    fn sample_to_heartbeat(
        &self,
        sample: &MonitorSample,
        synthetic: bool,
    ) -> Result<MonitorHeartbeatUpsert> {
        let daemon = sample.daemon_status.value.as_ref();
        let runtime = sample.runtime_snapshot.as_ref();
        let details = json!({
            "daemon_error": sample.daemon_status.error,
        });
        Ok(MonitorHeartbeatUpsert {
            sampled_at: sample.sampled_at,
            source: LOCAL_MONITOR_SOURCE.to_string(),
            synthetic,
            api_up: Some(sample.api_probe.error.is_none()),
            stratum_up: Some(sample.stratum_probe.error.is_none()),
            db_up: sample.db_probe.error.is_none(),
            daemon_up: Some(sample.daemon_status.error.is_none()),
            public_http_up: None,
            daemon_syncing: daemon.map(|status| status.syncing),
            chain_height: daemon.map(|status| status.chain_height),
            template_age_seconds: runtime.and_then(|snapshot| snapshot.jobs.template_age_seconds),
            last_refresh_millis: runtime.and_then(|snapshot| snapshot.jobs.last_refresh_millis),
            stratum_snapshot_age_seconds: runtime_snapshot_age(sample.sampled_at, runtime)
                .map(|age| age.as_secs()),
            connected_miners: runtime.map(|snapshot| snapshot.connected_miners as u64),
            connected_workers: runtime.map(|snapshot| snapshot.connected_workers as u64),
            estimated_hashrate: runtime.map(|snapshot| snapshot.estimated_hashrate),
            wallet_up: Some(sample.wallet_probe.error.is_none()),
            last_accepted_share_at: runtime.and_then(|snapshot| snapshot.last_share_at),
            last_accepted_share_age_seconds: age_seconds_since(
                sample.sampled_at,
                runtime.and_then(|snapshot| snapshot.last_share_at),
            ),
            payout_pending_count: sample.payout_summary.as_ref().map(|summary| summary.count),
            payout_pending_amount: sample.payout_summary.as_ref().map(|summary| summary.amount),
            oldest_pending_payout_at: sample
                .payout_summary
                .as_ref()
                .and_then(|summary| summary.oldest_pending_at),
            oldest_pending_payout_age_seconds: age_seconds_since(
                sample.sampled_at,
                sample
                    .payout_summary
                    .as_ref()
                    .and_then(|summary| summary.oldest_pending_at),
            ),
            oldest_pending_send_started_at: sample
                .payout_summary
                .as_ref()
                .and_then(|summary| summary.oldest_send_started_at),
            oldest_pending_send_age_seconds: age_seconds_since(
                sample.sampled_at,
                sample
                    .payout_summary
                    .as_ref()
                    .and_then(|summary| summary.oldest_send_started_at),
            ),
            validation_candidate_queue_depth: runtime
                .map(|snapshot| snapshot.validation.candidate_queue_depth as u64),
            validation_regular_queue_depth: runtime
                .map(|snapshot| snapshot.validation.regular_queue_depth as u64),
            summary_state: sample.summary_state.clone(),
            details_json: Some(details.to_string()),
        })
    }

    async fn backfill_local_gap(&self, sampled_at: SystemTime) -> Result<()> {
        let Some(previous) = self
            .run_store_task("load latest local monitor heartbeat", move |store| {
                store.get_latest_monitor_heartbeat(Some(LOCAL_MONITOR_SOURCE))
            })
            .await?
        else {
            return Ok(());
        };
        let gap = sampled_at
            .duration_since(previous.sampled_at)
            .unwrap_or_default();
        if gap <= self.interval.saturating_mul(2) {
            return Ok(());
        }

        let mut ts = previous
            .sampled_at
            .checked_add(self.interval)
            .unwrap_or(sampled_at);
        let max_rows = 10_000usize;
        let mut written = 0usize;
        let mut heartbeats = Vec::new();
        while ts < sampled_at && written < max_rows {
            heartbeats.push(MonitorHeartbeatUpsert {
                sampled_at: ts,
                source: LOCAL_MONITOR_SOURCE.to_string(),
                synthetic: true,
                api_up: Some(false),
                stratum_up: Some(false),
                db_up: false,
                daemon_up: Some(false),
                public_http_up: None,
                daemon_syncing: None,
                chain_height: None,
                template_age_seconds: None,
                last_refresh_millis: None,
                stratum_snapshot_age_seconds: None,
                connected_miners: None,
                connected_workers: None,
                estimated_hashrate: None,
                wallet_up: None,
                last_accepted_share_at: None,
                last_accepted_share_age_seconds: None,
                payout_pending_count: None,
                payout_pending_amount: None,
                oldest_pending_payout_at: None,
                oldest_pending_payout_age_seconds: None,
                oldest_pending_send_started_at: None,
                oldest_pending_send_age_seconds: None,
                validation_candidate_queue_depth: None,
                validation_regular_queue_depth: None,
                summary_state: "down".to_string(),
                details_json: Some(
                    json!({"reason":"inferred_missing_heartbeat","synthetic":true}).to_string(),
                ),
            });
            ts = ts.checked_add(self.interval).unwrap_or(sampled_at);
            written = written.saturating_add(1);
        }
        if heartbeats.is_empty() {
            return Ok(());
        }
        self.run_store_task("backfill local monitor heartbeat gap", move |store| {
            for heartbeat in &heartbeats {
                store.upsert_monitor_heartbeat(heartbeat)?;
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    async fn flush_spool(&self) -> Result<()> {
        let path = self.spool_path.clone();
        if !path.exists() {
            return Ok(());
        }

        let file = fs::File::open(&path)
            .with_context(|| format!("open monitor spool {}", path.display()))?;
        let reader = BufReader::new(file);
        let mut heartbeats = Vec::new();
        for line in reader.lines() {
            let line = line.with_context(|| format!("read monitor spool {}", path.display()))?;
            if line.trim().is_empty() {
                continue;
            }
            let heartbeat: MonitorHeartbeatUpsert =
                serde_json::from_str(&line).context("decode monitor spool entry")?;
            heartbeats.push(heartbeat);
        }
        if !heartbeats.is_empty() {
            self.run_store_task("flush monitor spool heartbeats", move |store| {
                for heartbeat in &heartbeats {
                    store.upsert_monitor_heartbeat(heartbeat)?;
                }
                Ok(())
            })
            .await?;
        }
        fs::remove_file(&path)
            .with_context(|| format!("remove monitor spool {}", path.display()))?;
        Ok(())
    }

    async fn prune_old_heartbeats(&self, now: SystemTime) -> Result<()> {
        {
            let mut last = self.last_housekeeping_at.lock();
            if last.as_ref().is_some_and(|prev| {
                now.duration_since(*prev).unwrap_or_default() < HOUSEKEEPING_INTERVAL
            }) {
                return Ok(());
            }
            *last = Some(now);
        }
        let cutoff = now
            .checked_sub(DEFAULT_HEARTBEAT_RETENTION)
            .unwrap_or(UNIX_EPOCH);
        let incident_cutoff = now
            .checked_sub(DEFAULT_INCIDENT_RETENTION)
            .unwrap_or(UNIX_EPOCH);
        self.run_store_task("prune old monitor heartbeats and incidents", move |store| {
            store.delete_monitor_heartbeats_before(cutoff)?;
            store.delete_resolved_monitor_incidents_before(incident_cutoff)?;
            Ok(())
        })
        .await?;
        Ok(())
    }

    async fn probe_api(&self) -> ProbeOutcome<()> {
        let url = self.local_api_url("/api/info");
        let client = self.api_client.clone();
        match tokio::task::spawn_blocking(move || -> Result<()> {
            let response = client
                .get(&url)
                .send()
                .with_context(|| format!("GET {url}"))?;
            if !response.status().is_success() {
                return Err(anyhow!("GET {url} returned HTTP {}", response.status()));
            }
            Ok(())
        })
        .await
        {
            Ok(Ok(())) => ProbeOutcome::ok(()),
            Ok(Err(err)) => ProbeOutcome::err(err.to_string()),
            Err(err) => ProbeOutcome::err(format!("join error: {err}")),
        }
    }

    // End-to-end probe of the miner-facing balance endpoint, including the
    // pending-estimate path. The cheap /api/info probe stayed green through a
    // six-hour balance outage on 2026-07-02; this one is meant to catch that.
    async fn probe_miner_balance(&self) -> Option<ProbeOutcome<u64>> {
        let address = self.cfg.balance_probe_address.trim().to_string();
        if address.is_empty() {
            return None;
        }
        let url = self.local_api_url(&format!(
            "/api/miner/{address}/balance?include_pending_estimate=true"
        ));
        let client = self.api_client.clone();
        let outcome = match tokio::task::spawn_blocking(move || -> Result<u64> {
            let started = std::time::Instant::now();
            let response = client
                .get(&url)
                .timeout(MINER_BALANCE_PROBE_TIMEOUT)
                .send()
                .with_context(|| format!("GET {url}"))?;
            if !response.status().is_success() {
                return Err(anyhow!("GET {url} returned HTTP {}", response.status()));
            }
            Ok(started.elapsed().as_millis() as u64)
        })
        .await
        {
            Ok(Ok(millis)) => ProbeOutcome::ok(millis),
            Ok(Err(err)) => ProbeOutcome::err(err.to_string()),
            Err(err) => ProbeOutcome::err(format!("join error: {err}")),
        };
        Some(outcome)
    }

    async fn load_api_performance(&self) -> Option<ApiPerformanceSnapshot> {
        let url = self.local_api_url("/api/admin/perf");
        let api_key = self.cfg.api_key.trim().to_string();
        let client = self.api_client.clone();
        match tokio::task::spawn_blocking(move || -> Result<Option<ApiPerformanceSnapshot>> {
            let response = client
                .get(&url)
                .header("x-api-key", api_key)
                .send()
                .with_context(|| format!("GET {url}"))?;
            let status = response.status();
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                || status == reqwest::StatusCode::UNAUTHORIZED
            {
                return Ok(None);
            }
            if !status.is_success() {
                return Err(anyhow!("GET {url} returned HTTP {status}"));
            }
            Ok(Some(response.json()?))
        })
        .await
        {
            Ok(Ok(snapshot)) => snapshot,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "failed loading api performance snapshot");
                None
            }
            Err(err) => {
                tracing::warn!(error = %err, "api performance snapshot task join failed");
                None
            }
        }
    }

    async fn probe_stratum(&self) -> ProbeOutcome<()> {
        let target = format!(
            "{}:{}",
            self.cfg.runtime.stratum_host, self.cfg.runtime.stratum_port
        );
        match tokio::time::timeout(
            LOCAL_STRATUM_PROBE_TIMEOUT,
            tokio::net::TcpStream::connect(&target),
        )
        .await
        {
            Ok(Ok(_)) => ProbeOutcome::ok(()),
            Ok(Err(err)) => ProbeOutcome::err(format!("{target}: {err}")),
            Err(_) => ProbeOutcome::err(format!("{target}: timed out")),
        }
    }

    async fn probe_database(&self) -> ProbeOutcome<()> {
        let store = Arc::clone(&self.store);
        match tokio::task::spawn_blocking(move || store.get_meta(LIVE_RUNTIME_SNAPSHOT_META_KEY))
            .await
        {
            Ok(Ok(_)) => ProbeOutcome::ok(()),
            Ok(Err(err)) => ProbeOutcome::err(err.to_string()),
            Err(err) => ProbeOutcome::err(format!("join error: {err}")),
        }
    }

    async fn probe_daemon(&self) -> ProbeOutcome<NodeStatus> {
        let node = Arc::clone(&self.node);
        match tokio::time::timeout(
            LOCAL_DAEMON_PROBE_TIMEOUT,
            tokio::task::spawn_blocking(move || node.get_status()),
        )
        .await
        {
            Ok(Ok(Ok(status))) => ProbeOutcome::ok(status),
            Ok(Ok(Err(err))) => ProbeOutcome::err(err.to_string()),
            Ok(Err(err)) => ProbeOutcome::err(format!("join error: {err}")),
            Err(_) => ProbeOutcome::err("daemon probe timed out"),
        }
    }

    /// Best effort: a daemon without `/api/perf/latency` just exports none.
    async fn probe_daemon_latency(
        &self,
    ) -> Option<BTreeMap<String, BTreeMap<String, LatencyHistogramSnapshot>>> {
        let node = Arc::clone(&self.node);
        match tokio::time::timeout(
            LOCAL_DAEMON_PROBE_TIMEOUT,
            tokio::task::spawn_blocking(move || node.get_perf_latency()),
        )
        .await
        {
            Ok(Ok(Ok(families))) => Some(families),
            _ => None,
        }
    }

    async fn probe_wallet(&self) -> ProbeOutcome<()> {
        let node = Arc::clone(&self.node);
        match tokio::time::timeout(
            LOCAL_WALLET_PROBE_TIMEOUT,
            tokio::task::spawn_blocking(move || node.get_wallet_balance()),
        )
        .await
        {
            Ok(Ok(Ok(_))) => ProbeOutcome::ok(()),
            Ok(Ok(Err(err))) => ProbeOutcome::err(err.to_string()),
            Ok(Err(err)) => ProbeOutcome::err(format!("join error: {err}")),
            Err(_) => ProbeOutcome::err("wallet probe timed out"),
        }
    }

    async fn probe_reference_heights(&self) -> Vec<ReferenceHeightSample> {
        let mut tasks = Vec::new();
        for url in SEED_STATUS_URLS {
            let client = self.external_client.clone();
            let url = (*url).to_string();
            tasks.push(tokio::task::spawn_blocking(move || {
                fetch_public_chain_height(client, format!("seed:{}", source_host_label(&url)), url)
            }));
        }

        {
            let client = self.external_client.clone();
            let url = POOL_STATUS_URL.to_string();
            tasks.push(tokio::task::spawn_blocking(move || {
                fetch_pool_chain_height(client, format!("pool:{}", source_host_label(&url)), url)
            }));
        }
        {
            let client = self.external_client.clone();
            let url = EXPLORER_STATUS_URL.to_string();
            tasks.push(tokio::task::spawn_blocking(move || {
                fetch_public_chain_height(
                    client,
                    format!("explorer:{}", source_host_label(&url)),
                    url,
                )
            }));
        }

        let mut out = Vec::with_capacity(tasks.len());
        for task in tasks {
            match task.await {
                Ok(sample) => out.push(sample),
                Err(err) => out.push(ReferenceHeightSample::err(
                    "reference:join".to_string(),
                    format!("join error: {err}"),
                )),
            }
        }
        out.sort_by(|a, b| a.source.cmp(&b.source));
        out
    }

    /// Heights of the reachable daemon instances, read directly rather than through
    /// the proxy. A daemon that is restarting is simply absent.
    async fn probe_daemon_instance_heights(&self) -> BTreeMap<String, u64> {
        let mut tasks = Vec::with_capacity(self.daemon_instances.len());
        for instance in &self.daemon_instances {
            let client = self.api_client.clone();
            let instance = instance.clone();
            tasks.push(tokio::task::spawn_blocking(move || {
                let height = fetch_daemon_instance_height(&client, &instance);
                (instance.name, height)
            }));
        }
        let mut heights = BTreeMap::new();
        for task in tasks {
            if let Ok((name, Ok(height))) = task.await {
                heights.insert(name.to_string(), height);
            }
        }
        heights
    }

    async fn notify_chain_divergence(&self, transition: ChainDivergenceTransition, detail: String) {
        let Some(notifier) = self.discord_notifier.clone() else {
            return;
        };
        let client = self.external_client.clone();
        let threshold = HEIGHT_DIVERGENCE_THRESHOLD;
        let send_result = tokio::task::spawn_blocking(move || {
            post_chain_divergence_discord(client, notifier, transition, threshold, &detail)
        })
        .await;
        match send_result {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(error = %err, "failed sending discord divergence alert"),
            Err(err) => tracing::warn!(error = %err, "discord divergence alert task join failed"),
        }
    }

    async fn load_runtime_snapshot(&self) -> Option<PersistedRuntimeSnapshot> {
        let store = Arc::clone(&self.store);
        match tokio::task::spawn_blocking(move || -> Result<Option<PersistedRuntimeSnapshot>> {
            let Some(raw) = store.get_meta(LIVE_RUNTIME_SNAPSHOT_META_KEY)? else {
                return Ok(None);
            };
            Ok(Some(serde_json::from_slice(&raw)?))
        })
        .await
        {
            Ok(Ok(value)) => value,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "failed loading persisted runtime snapshot in monitor");
                None
            }
            Err(err) => {
                tracing::warn!(error = %err, "runtime snapshot monitor task join failed");
                None
            }
        }
    }

    async fn load_process_metrics(&self) -> BTreeMap<String, ProcessMetrics> {
        tokio::task::spawn_blocking(collect_process_metrics)
            .await
            .unwrap_or_default()
    }

    async fn load_pending_payouts(&self) -> Option<PendingPayoutSummary> {
        let store = Arc::clone(&self.store);
        match tokio::task::spawn_blocking(move || -> Result<PendingPayoutSummary> {
            let pending = store.get_pending_payouts()?;
            let oldest_pending_at = pending.iter().map(|payout| payout.initiated_at).min();
            let oldest_send_started_at = pending
                .iter()
                .filter_map(|payout| payout.send_started_at)
                .min();
            Ok(PendingPayoutSummary {
                count: pending.len() as u64,
                amount: pending
                    .iter()
                    .fold(0u64, |acc, payout| acc.saturating_add(payout.amount)),
                oldest_pending_at,
                oldest_send_started_at,
            })
        })
        .await
        {
            Ok(Ok(value)) => Some(value),
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "failed loading pending payouts in monitor");
                None
            }
            Err(err) => {
                tracing::warn!(error = %err, "pending payout monitor task join failed");
                None
            }
        }
    }

    /// Queries each new slice of settled shares and publishes the rolling
    /// block and near-miss counts.
    async fn block_share_tail_loop(self: Arc<Self>) {
        let window = BLOCK_SHARE_TAIL_WINDOW.as_secs() as i64;
        let settle = BLOCK_SHARE_TAIL_SETTLE.as_secs() as i64;
        let mut tail = BlockShareTailWindow::default();
        let mut ticker = tokio::time::interval(BLOCK_SHARE_TAIL_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let now = unix_now_secs();
            let until = now - settle;
            let since = tail
                .covered_until()
                .filter(|covered| *covered > until - window)
                .unwrap_or(until - window);
            if until <= since {
                continue;
            }
            let result = self
                .run_store_task("block share tail task", move |store| {
                    store.block_share_tail_counts(since, until)
                })
                .await;
            match result {
                Ok(counts) => {
                    tail.push(since, until, counts, window);
                    self.metrics.write().block_share_tail = tail.metrics(now.max(0) as u64);
                }
                Err(err) => {
                    tracing::warn!(error = %err, "failed loading block share tail counts");
                }
            }
        }
    }

    fn local_api_url(&self, path: &str) -> String {
        format!("http://{}:{}{path}", self.cfg.api_host, self.cfg.api_port)
    }
}

async fn handle_metrics(State(state): State<MonitorHttpState>) -> impl IntoResponse {
    let snapshot = state.snapshot.read().clone();
    let body = render_metrics(&snapshot);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn handle_healthz(State(state): State<MonitorHttpState>) -> impl IntoResponse {
    let snapshot = state.snapshot.read().clone();
    let is_fresh = snapshot.updated_at.is_some_and(|updated| {
        SystemTime::now()
            .duration_since(updated)
            .unwrap_or_default()
            <= state.interval.saturating_mul(2)
    });
    let status = if is_fresh {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "updated_at": snapshot.updated_at,
            "summary_state": snapshot.summary_state,
            "fresh": is_fresh,
        })),
    )
}

fn build_http_client(timeout: Duration, accept_invalid_certs: bool) -> Result<BlockingClient> {
    BlockingClient::builder()
        .timeout(timeout)
        .danger_accept_invalid_certs(accept_invalid_certs)
        .build()
        .context("build monitor http client")
}

fn load_daemon_instances(config_path: &Path) -> Result<Vec<DaemonInstance>> {
    let raw =
        fs::read(config_path).with_context(|| format!("read config {}", config_path.display()))?;
    let file: RecoveryInstancesFile = serde_json::from_slice(&raw)
        .with_context(|| format!("parse config {}", config_path.display()))?;
    Ok(file
        .recovery
        .map(|recovery| {
            vec![
                DaemonInstance {
                    name: "primary",
                    api: recovery.primary.api,
                    cookie_path: recovery.primary.cookie_path,
                },
                DaemonInstance {
                    name: "standby",
                    api: recovery.standby.api,
                    cookie_path: recovery.standby.cookie_path,
                },
            ]
        })
        .unwrap_or_default())
}

/// Reads the cookie each time because a daemon writes a new one when it restarts.
fn fetch_daemon_instance_height(client: &BlockingClient, instance: &DaemonInstance) -> Result<u64> {
    let cookie = fs::read_to_string(&instance.cookie_path)
        .with_context(|| format!("read {} daemon cookie", instance.name))?;
    let url = format!("{}/api/status", instance.api.trim_end_matches('/'));
    let status: PublicChainStatusResponse = client
        .get(&url)
        .bearer_auth(cookie.trim())
        .send()
        .with_context(|| format!("GET {url}"))?
        .error_for_status()
        .with_context(|| format!("GET {url}"))?
        .json()
        .with_context(|| format!("parse {url}"))?;
    Ok(status.chain_height)
}

/// None unless at least two daemons answered, so a restart can't look like a gap.
fn daemon_height_spread(heights: &BTreeMap<String, u64>) -> Option<u64> {
    if heights.len() < 2 {
        return None;
    }
    let min = heights.values().min()?;
    let max = heights.values().max()?;
    Some(max - min)
}

fn fetch_public_chain_height(
    client: BlockingClient,
    source: String,
    url: String,
) -> ReferenceHeightSample {
    match fetch_json::<PublicChainStatusResponse>(client, &url) {
        Ok(payload) => ReferenceHeightSample::ok(source, payload.chain_height),
        Err(err) => ReferenceHeightSample::err(source, err.to_string()),
    }
}

fn fetch_pool_chain_height(
    client: BlockingClient,
    source: String,
    url: String,
) -> ReferenceHeightSample {
    let response = fetch_json::<PoolStatusResponse>(client, &url).and_then(|payload| {
        payload
            .daemon
            .chain_height
            .ok_or_else(|| anyhow!("GET {url} returned no daemon chain height"))
    });
    match response {
        Ok(height) => ReferenceHeightSample::ok(source, height),
        Err(err) => ReferenceHeightSample::err(source, err.to_string()),
    }
}

fn fetch_json<T>(client: BlockingClient, url: &str) -> Result<T>
where
    T: DeserializeOwned,
{
    let response = client
        .get(url)
        .send()
        .with_context(|| format!("GET {url}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(anyhow!("GET {url} returned HTTP {status}"));
    }
    Ok(response.json()?)
}

fn source_host_label(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_string))
        .unwrap_or_else(|| url.to_string())
}

fn reference_height_divergence_state(
    samples: &[ReferenceHeightSample],
    threshold: u64,
) -> Option<(&'static str, u64, String)> {
    let min_height = samples.iter().filter_map(|item| item.height).min()?;
    let max_height = samples.iter().filter_map(|item| item.height).max()?;
    let spread = max_height.saturating_sub(min_height);
    if spread <= threshold {
        return None;
    }
    let mut observed = samples
        .iter()
        .filter_map(|item| {
            item.height
                .map(|height| format!("{}={height}", item.source))
        })
        .collect::<Vec<_>>();
    observed.sort();
    let mut detail = format!(
        "height spread is {spread} blocks (threshold {threshold}): {}",
        observed.join(", ")
    );
    let unavailable = samples
        .iter()
        .filter_map(|item| {
            item.error
                .as_ref()
                .map(|error| format!("{} ({error})", item.source))
        })
        .collect::<Vec<_>>();
    if !unavailable.is_empty() {
        detail.push_str("; unavailable: ");
        detail.push_str(&unavailable.join(", "));
    }
    Some(("critical", spread, detail))
}

fn post_chain_divergence_discord(
    client: BlockingClient,
    notifier: DiscordNotifier,
    transition: ChainDivergenceTransition,
    threshold: u64,
    detail: &str,
) -> Result<()> {
    let mention = if matches!(transition, ChainDivergenceTransition::Opened) {
        notifier
            .mention_user_id
            .as_ref()
            .map(|user_id| format!("<@{user_id}> "))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let headline = match transition {
        ChainDivergenceTransition::Opened => {
            format!("{mention}chain height divergence exceeded {threshold} blocks")
        }
        ChainDivergenceTransition::Resolved => {
            format!("chain height divergence recovered within {threshold} blocks")
        }
    };
    let content = format!("{headline}\n{detail}");
    let mut allowed_mentions = json!({ "parse": [] });
    if matches!(transition, ChainDivergenceTransition::Opened) {
        if let Some(user_id) = notifier.mention_user_id.as_ref() {
            allowed_mentions = json!({ "users": [user_id] });
        }
    }
    let response = client
        .post(format!(
            "https://discord.com/api/v10/channels/{}/messages",
            notifier.channel_id
        ))
        .header("Authorization", format!("Bot {}", notifier.bot_token))
        .header(
            reqwest::header::USER_AGENT,
            "blocknet-pool-monitor-chain-divergence/1",
        )
        .json(&json!({
            "content": content,
            "allowed_mentions": allowed_mentions,
        }))
        .send()
        .context("POST discord message")?;
    if !response.status().is_success() {
        return Err(anyhow!(
            "POST discord message returned HTTP {}",
            response.status()
        ));
    }
    Ok(())
}

fn collect_process_metrics() -> BTreeMap<String, ProcessMetrics> {
    let clock_ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if clock_ticks <= 0 || page_size <= 0 {
        return BTreeMap::new();
    }

    [
        ("api", "blocknet-pool-api"),
        ("stratum", "blocknet-pool-stratum"),
        ("gateway", "blocknet-pool-gateway"),
        ("monitor", "blocknet-pool-monitor"),
        ("recoveryd", "blocknet-pool-recoveryd"),
    ]
    .into_iter()
    .filter_map(|(service, needle)| {
        read_process_metrics(needle, clock_ticks as f64, page_size as u64)
            .map(|metrics| (service.to_string(), metrics))
    })
    .collect()
}

fn read_process_metrics(
    command_needle: &str,
    clock_ticks_per_second: f64,
    page_size: u64,
) -> Option<ProcessMetrics> {
    let entries = fs::read_dir("/proc").ok()?;
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        if file_name
            .to_str()
            .is_none_or(|name| !name.bytes().all(|ch| ch.is_ascii_digit()))
        {
            continue;
        }

        let proc_path = entry.path();
        let cmdline_raw = fs::read(proc_path.join("cmdline")).ok()?;
        if cmdline_raw.is_empty() {
            continue;
        }
        let cmdline = cmdline_raw
            .split(|byte| *byte == 0)
            .filter(|segment| !segment.is_empty())
            .map(String::from_utf8_lossy)
            .collect::<Vec<_>>()
            .join(" ");
        if !cmdline.contains(command_needle) {
            continue;
        }

        let stat_raw = fs::read_to_string(proc_path.join("stat")).ok()?;
        let (user_cpu_seconds, system_cpu_seconds, thread_count, rss_bytes) =
            parse_proc_stat_metrics(&stat_raw, clock_ticks_per_second, page_size)?;
        return Some(ProcessMetrics {
            user_cpu_seconds: Some(user_cpu_seconds),
            system_cpu_seconds: Some(system_cpu_seconds),
            rss_bytes: Some(rss_bytes),
            thread_count: Some(thread_count),
        });
    }
    None
}

fn parse_proc_stat_metrics(
    stat_raw: &str,
    clock_ticks_per_second: f64,
    page_size: u64,
) -> Option<(f64, f64, u64, u64)> {
    let close_paren = stat_raw.rfind(')')?;
    let fields = stat_raw
        .get(close_paren + 2..)?
        .split_whitespace()
        .collect::<Vec<_>>();
    if fields.len() <= 21 {
        return None;
    }

    let user_ticks = fields.get(11)?.parse::<u64>().ok()?;
    let system_ticks = fields.get(12)?.parse::<u64>().ok()?;
    let thread_count = fields.get(17)?.parse::<u64>().ok()?;
    let rss_pages = fields.get(21)?.parse::<i64>().ok()?.max(0) as u64;
    Some((
        user_ticks as f64 / clock_ticks_per_second,
        system_ticks as f64 / clock_ticks_per_second,
        thread_count,
        rss_pages.saturating_mul(page_size),
    ))
}

fn summarize_state(input: SummaryStateInput) -> &'static str {
    if !input.api_up || !input.stratum_up || !input.db_up || !input.daemon_ready {
        return "down";
    }
    if !input.wallet_ready || !input.snapshot_fresh {
        return "degraded";
    }
    if input
        .template_refresh_millis
        .is_some_and(|lag| lag >= TEMPLATE_REFRESH_WARN_AFTER.as_millis() as u64)
        || input.daemon_slow_block_severity.is_some()
        || input.pool_activity_loss_severity.is_some()
        || input.validation_backlog_severity.is_some()
        || input.payout_queue_severity.is_some()
        || input.share_ingest_severity.is_some()
        || input.reference_height_divergence_severity.is_some()
    {
        return "degraded";
    }
    "healthy"
}

fn format_millis(ms: u64) -> String {
    if ms < 1_000 {
        format!("{ms}ms")
    } else {
        format!("{:.1}s", ms as f64 / 1_000.0)
    }
}

fn daemon_slow_block_state(
    now: SystemTime,
    status: Option<&NodeStatus>,
) -> Option<(&'static str, String)> {
    let status = status?;

    if let Some(current) = status.current_process_block.as_ref() {
        if current.elapsed_millis >= DAEMON_SLOW_BLOCK_WARN_AFTER.as_millis() as u64 {
            let severity =
                if current.elapsed_millis >= DAEMON_SLOW_BLOCK_CRITICAL_AFTER.as_millis() as u64 {
                    "critical"
                } else {
                    "warn"
                };
            return Some((
                severity,
                format!(
                    "daemon processing block height={} stage={} txs={} elapsed={} stage_elapsed={}",
                    current.height,
                    current.stage,
                    current.tx_count,
                    format_millis(current.elapsed_millis),
                    format_millis(current.stage_elapsed_millis),
                ),
            ));
        }
    }

    let last = status.last_process_block.as_ref()?;
    if last.total_millis < DAEMON_SLOW_BLOCK_WARN_AFTER.as_millis() as u64 {
        return None;
    }
    if last.completed_at_unix_millis <= 0 {
        return None;
    }
    let completed_at =
        UNIX_EPOCH.checked_add(Duration::from_millis(last.completed_at_unix_millis as u64))?;
    if now.duration_since(completed_at).unwrap_or_default() > DAEMON_SLOW_BLOCK_RECENT_AFTER {
        return None;
    }

    let severity = if last.total_millis >= DAEMON_SLOW_BLOCK_CRITICAL_AFTER.as_millis() as u64 {
        "critical"
    } else {
        "warn"
    };
    let mut detail = format!(
        "daemon processed block height={} txs={} total={} validate={} commit={} reorg={}",
        last.height,
        last.tx_count,
        format_millis(last.total_millis),
        format_millis(last.validate_millis),
        format_millis(last.commit_millis),
        format_millis(last.reorg_millis),
    );
    if !last.error.trim().is_empty() {
        detail.push_str(&format!(" error={}", last.error.trim()));
    }
    Some((severity, detail))
}

fn runtime_snapshot_age(
    sampled_at: SystemTime,
    snapshot: Option<&PersistedRuntimeSnapshot>,
) -> Option<Duration> {
    snapshot.map(|snapshot| {
        sampled_at
            .duration_since(snapshot.sampled_at)
            .unwrap_or_default()
    })
}

fn age_seconds_since(sampled_at: SystemTime, timestamp: Option<SystemTime>) -> Option<u64> {
    timestamp
        .and_then(|ts| sampled_at.duration_since(ts).ok())
        .map(|age| age.as_secs())
}

fn validation_backlog_state(
    snapshot: Option<&PersistedRuntimeSnapshot>,
    max_queue: u64,
) -> Option<(&'static str, String)> {
    let snapshot = snapshot?;
    let candidate = snapshot.validation.candidate_queue_depth as u64;
    let regular = snapshot.validation.regular_queue_depth as u64;
    let audit = snapshot.validation.audit_queue_depth as u64;
    let cap = max_queue.max(1);
    let max_depth = candidate.max(regular).max(audit);
    let combined = candidate.saturating_add(regular).saturating_add(audit);
    if max_depth < (cap * 7) / 10 && combined < cap {
        return None;
    }
    let severity = if max_depth >= (cap * 9) / 10 || combined >= cap.saturating_mul(3) / 2 {
        "critical"
    } else {
        "warn"
    };
    Some((
        severity,
        format!(
            "validation backlog candidate={} regular={} audit={} cap={}",
            candidate, regular, audit, cap
        ),
    ))
}

fn validation_queue_capacity(cfg: &Config) -> u64 {
    CANDIDATE_VALIDATION_QUEUE_SIZE
        .saturating_add(cfg.runtime.regular_validation_queue_size())
        .saturating_add(cfg.runtime.audit_validation_queue_size())
        .max(1) as u64
}

fn payout_queue_state(
    cfg: &Config,
    now: SystemTime,
    summary: Option<&PendingPayoutSummary>,
) -> Option<(&'static str, String)> {
    let summary = summary?;
    if summary.count == 0 {
        return None;
    }

    let queue_warn = cfg
        .runtime
        .payout_interval_duration()
        .saturating_mul(2)
        .max(Duration::from_secs(2 * 60 * 60));
    let queue_critical = cfg
        .runtime
        .payout_interval_duration()
        .saturating_mul(6)
        .max(Duration::from_secs(6 * 60 * 60));
    let send_warn = Duration::from_secs(60 * 60);
    let send_critical = Duration::from_secs(2 * 60 * 60);

    let oldest_pending_age = summary
        .oldest_pending_at
        .and_then(|ts| now.duration_since(ts).ok());
    let oldest_send_age = summary
        .oldest_send_started_at
        .and_then(|ts| now.duration_since(ts).ok());
    let active = oldest_pending_age.is_some_and(|age| age >= queue_warn)
        || oldest_send_age.is_some_and(|age| age >= send_warn);
    if !active {
        return None;
    }

    let severity = if oldest_pending_age.is_some_and(|age| age >= queue_critical)
        || oldest_send_age.is_some_and(|age| age >= send_critical)
    {
        "critical"
    } else {
        "warn"
    };
    Some((
        severity,
        format!(
            "payout queue pending_count={} pending_amount={} oldest_pending_age_seconds={} oldest_send_age_seconds={}",
            summary.count,
            summary.amount,
            oldest_pending_age.map(|age| age.as_secs()).unwrap_or_default(),
            oldest_send_age.map(|age| age.as_secs()).unwrap_or_default(),
        ),
    ))
}

fn share_progress_state(
    now: SystemTime,
    snapshot: Option<&PersistedRuntimeSnapshot>,
) -> Option<(&'static str, String)> {
    let snapshot = snapshot?;
    if snapshot.connected_miners == 0 || snapshot.estimated_hashrate <= 0.0 {
        return None;
    }
    let last_share_age = snapshot
        .last_share_at
        .and_then(|last| now.duration_since(last).ok())?;
    let warn_after = Duration::from_secs(15 * 60);
    let critical_after = Duration::from_secs(30 * 60);
    if last_share_age < warn_after {
        return None;
    }
    let severity = if last_share_age >= critical_after {
        "critical"
    } else {
        "warn"
    };
    Some((
        severity,
        format!(
            "miners connected but no accepted share progress for {}s (miners={}, workers={})",
            last_share_age.as_secs(),
            snapshot.connected_miners,
            snapshot.connected_workers,
        ),
    ))
}

fn pool_activity_loss_state(
    now: SystemTime,
    snapshot: Option<&PersistedRuntimeSnapshot>,
    snapshot_stale_after: Duration,
) -> Option<(&'static str, String)> {
    let assessment = assess_pool_activity(now, snapshot, snapshot_stale_after);
    if assessment.state != "collapsed" {
        return None;
    }
    Some(("critical", assessment.detail))
}

fn append_spool_entry(path: &Path, heartbeat: &MonitorHeartbeatUpsert) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create monitor spool dir {}", parent.display()))?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open monitor spool {}", path.display()))?;
    serde_json::to_writer(&mut file, heartbeat).context("encode monitor spool entry")?;
    file.write_all(b"\n")
        .with_context(|| format!("write monitor spool {}", path.display()))?;
    Ok(())
}

fn render_metrics(snapshot: &MonitorSnapshot) -> String {
    let mut out = String::new();
    for (name, value) in [
        ("blocknet_pool_monitor_api_up", snapshot.api_up),
        ("blocknet_pool_monitor_stratum_up", snapshot.stratum_up),
        ("blocknet_pool_monitor_db_up", snapshot.db_up),
        ("blocknet_pool_monitor_daemon_up", snapshot.daemon_up),
        (
            "blocknet_pool_monitor_daemon_syncing",
            snapshot.daemon_syncing,
        ),
        ("blocknet_pool_monitor_wallet_up", snapshot.wallet_up),
    ] {
        metric_line(&mut out, name, u8::from(value.unwrap_or(false)));
    }

    // Absent (not zero) when the balance probe is unconfigured so alerts on
    // == 0 cannot fire on hosts that opted out.
    if let Some(up) = snapshot.miner_balance_probe_up {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_miner_balance_probe_up",
            u8::from(up),
        );
    }
    if let Some(millis) = snapshot.miner_balance_probe_millis {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_miner_balance_probe_millis",
            millis,
        );
    }
    if let Some(tail) = snapshot.block_share_tail.as_ref() {
        for (name, value) in [
            (
                "blocknet_pool_monitor_block_share_window_seconds",
                tail.window_seconds as f64,
            ),
            (
                "blocknet_pool_monitor_block_share_expected_blocks",
                tail.counts.expected_blocks,
            ),
            (
                "blocknet_pool_monitor_block_share_blocks",
                tail.counts.blocks as f64,
            ),
            (
                "blocknet_pool_monitor_block_share_near_misses",
                tail.counts.near_misses as f64,
            ),
            (
                "blocknet_pool_monitor_block_share_shortfall_pvalue",
                tail.shortfall_pvalue,
            ),
            (
                "blocknet_pool_monitor_block_share_updated_timestamp_seconds",
                tail.updated_unix as f64,
            ),
        ] {
            metric_line(&mut out, name, value);
        }
    }

    metric_line(
        &mut out,
        "blocknet_pool_monitor_daemon_process_block_active",
        u8::from(snapshot.daemon_current_process_block.is_some()),
    );
    let current_block = snapshot.daemon_current_process_block.as_ref();
    let last_block = snapshot.daemon_last_process_block.as_ref();
    for (name, value) in [
        (
            "blocknet_pool_monitor_daemon_process_block_elapsed_millis",
            current_block.map(|block| block.elapsed_millis),
        ),
        (
            "blocknet_pool_monitor_daemon_process_block_stage_elapsed_millis",
            current_block.map(|block| block.stage_elapsed_millis),
        ),
        (
            "blocknet_pool_monitor_daemon_last_process_block_total_millis",
            last_block.map(|block| block.total_millis),
        ),
        (
            "blocknet_pool_monitor_daemon_last_process_block_validate_millis",
            last_block.map(|block| block.validate_millis),
        ),
        (
            "blocknet_pool_monitor_daemon_last_process_block_commit_millis",
            last_block.map(|block| block.commit_millis),
        ),
        (
            "blocknet_pool_monitor_daemon_last_process_block_reorg_millis",
            last_block.map(|block| block.reorg_millis),
        ),
    ] {
        metric_option_line(&mut out, name, value);
    }

    metric_line(
        &mut out,
        "blocknet_pool_monitor_open_public_incidents",
        snapshot.open_public_incidents,
    );
    metric_line(
        &mut out,
        "blocknet_pool_monitor_open_private_incidents",
        snapshot.open_private_incidents,
    );
    for (name, value) in [
        ("blocknet_pool_monitor_chain_height", snapshot.chain_height),
        (
            "blocknet_pool_monitor_reference_height_spread_blocks",
            snapshot.reference_height_spread,
        ),
        (
            "blocknet_pool_monitor_daemon_height_spread_blocks",
            snapshot.daemon_height_spread,
        ),
        (
            "blocknet_pool_monitor_reference_height_min",
            snapshot.reference_height_min,
        ),
        (
            "blocknet_pool_monitor_reference_height_max",
            snapshot.reference_height_max,
        ),
        (
            "blocknet_pool_monitor_template_age_seconds",
            snapshot.template_age_seconds,
        ),
        (
            "blocknet_pool_monitor_last_refresh_millis",
            snapshot.last_refresh_millis,
        ),
        (
            "blocknet_pool_monitor_last_refresh_attempt_millis",
            snapshot.last_refresh_attempt_millis,
        ),
        (
            "blocknet_pool_monitor_last_refresh_success_millis",
            snapshot.last_refresh_success_millis,
        ),
        (
            "blocknet_pool_monitor_last_status_poll_attempt_millis",
            snapshot.last_status_poll_attempt_millis,
        ),
        (
            "blocknet_pool_monitor_last_status_poll_success_millis",
            snapshot.last_status_poll_success_millis,
        ),
        (
            "blocknet_pool_monitor_template_renewal_failures_total",
            snapshot.template_renewal_failures_total,
        ),
        (
            "blocknet_pool_monitor_template_renewal_expired_responses_total",
            snapshot.template_renewal_expired_responses_total,
        ),
        (
            "blocknet_pool_monitor_template_submit_expired_responses_total",
            snapshot.template_submit_expired_responses_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_attempts_total",
            snapshot.block_submit_attempts_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_full_fallback_attempts_total",
            snapshot.block_submit_full_fallback_attempts_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_retries_total",
            snapshot.block_submit_retries_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_recovered_total",
            snapshot.block_submit_recovered_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_full_fallback_accepted_total",
            snapshot.block_submit_full_fallback_accepted_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_full_fallback_stale_total",
            snapshot.block_submit_full_fallback_stale_total,
        ),
        (
            "blocknet_pool_monitor_block_submit_full_fallback_errors_total",
            snapshot.block_submit_full_fallback_errors_total,
        ),
        (
            "blocknet_pool_monitor_last_block_submit_template_age_seconds",
            snapshot.last_block_submit_template_age_seconds,
        ),
        (
            "blocknet_pool_monitor_max_accepted_block_template_age_seconds",
            snapshot.max_accepted_block_template_age_seconds,
        ),
        (
            "blocknet_pool_monitor_accepted_blocks_after_ten_minutes_total",
            snapshot.accepted_blocks_after_ten_minutes_total,
        ),
        (
            "blocknet_pool_monitor_stratum_submits_received_total",
            snapshot.stratum_submits_received_total,
        ),
        (
            "blocknet_pool_monitor_candidate_classified_total",
            snapshot.candidate_classified_total,
        ),
        (
            "blocknet_pool_monitor_candidate_permit_acquired_total",
            snapshot.candidate_permit_acquired_total,
        ),
        (
            "blocknet_pool_monitor_candidate_permit_rejected_total",
            snapshot.candidate_permit_rejected_total,
        ),
        (
            "blocknet_pool_monitor_candidate_enqueued_total",
            snapshot.candidate_enqueued_total,
        ),
        (
            "blocknet_pool_monitor_candidate_enqueue_rejected_total",
            snapshot.candidate_enqueue_rejected_total,
        ),
        (
            "blocknet_pool_monitor_candidate_worker_started_total",
            snapshot.candidate_worker_started_total,
        ),
        (
            "blocknet_pool_monitor_candidate_persisted_total",
            snapshot.candidate_persisted_total,
        ),
        (
            "blocknet_pool_monitor_candidate_rejected_total",
            snapshot.candidate_rejected_total,
        ),
        (
            "blocknet_pool_monitor_candidate_stale_block_total",
            snapshot.candidate_stale_block_total,
        ),
        (
            "blocknet_pool_monitor_candidate_invalid_nonce_total",
            snapshot.candidate_invalid_nonce_total,
        ),
        (
            "blocknet_pool_monitor_candidate_disproven_claims_total",
            snapshot.candidate_disproven_claims_total,
        ),
        (
            "blocknet_pool_monitor_candidate_block_accepted_total",
            snapshot.candidate_block_accepted_total,
        ),
        (
            "blocknet_pool_monitor_candidate_worker_failure_total",
            snapshot.candidate_worker_failure_total,
        ),
        (
            "blocknet_pool_monitor_candidate_submit_queue_depth",
            snapshot.candidate_submit_queue_depth,
        ),
        (
            "blocknet_pool_monitor_regular_submit_queue_depth",
            snapshot.regular_submit_queue_depth,
        ),
        (
            "blocknet_pool_monitor_vardiff_unprocessed_raises_total",
            snapshot
                .submit_unprocessed
                .map(|unprocessed| unprocessed.vardiff_busy_raises_total),
        ),
        (
            "blocknet_pool_monitor_vardiff_downward_held_total",
            snapshot
                .submit_unprocessed
                .map(|unprocessed| unprocessed.vardiff_downward_held_total),
        ),
        (
            "blocknet_pool_monitor_stratum_snapshot_age_seconds",
            snapshot.stratum_snapshot_age_seconds,
        ),
        (
            "blocknet_pool_monitor_connected_miners",
            snapshot.connected_miners,
        ),
        (
            "blocknet_pool_monitor_connected_workers",
            snapshot.connected_workers,
        ),
        (
            "blocknet_pool_monitor_last_accepted_share_age_seconds",
            snapshot.last_accepted_share_age_seconds,
        ),
        (
            "blocknet_pool_monitor_payout_pending_count",
            snapshot.payout_pending_count,
        ),
        (
            "blocknet_pool_monitor_payout_pending_amount",
            snapshot.payout_pending_amount,
        ),
        (
            "blocknet_pool_monitor_oldest_pending_payout_age_seconds",
            snapshot.oldest_pending_payout_age_seconds,
        ),
        (
            "blocknet_pool_monitor_oldest_pending_send_age_seconds",
            snapshot.oldest_pending_send_age_seconds,
        ),
        (
            "blocknet_pool_monitor_validation_candidate_queue_depth",
            snapshot.validation_candidate_queue_depth,
        ),
        (
            "blocknet_pool_monitor_validation_regular_queue_depth",
            snapshot.validation_regular_queue_depth,
        ),
    ] {
        metric_option_line(&mut out, name, value);
    }
    // Submits answered "busy/retry" without being judged (queue full, fair
    // shed, rate limited, no verification capacity, verify timeout).
    if let Some(unprocessed) = snapshot.submit_unprocessed {
        for (reason, total) in unprocessed.by_reason() {
            metric_line_labeled(
                &mut out,
                "blocknet_pool_monitor_submit_unprocessed_total",
                &[("reason", reason)],
                total,
            );
        }
    }
    // Miner connections against Stratum's caps; refused connections never
    // reach a session, so they show nowhere else.
    if let Some(connections) = snapshot.stratum_connections {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_stratum_connections",
            connections.open,
        );
        metric_line(
            &mut out,
            "blocknet_pool_monitor_stratum_connection_cap",
            connections.max,
        );
        metric_line(
            &mut out,
            "blocknet_pool_monitor_stratum_connection_cap_per_ip",
            connections.max_per_ip,
        );
        for (reason, total) in [
            ("cap", connections.rejected_at_cap_total),
            ("per_ip", connections.rejected_per_ip_total),
        ] {
            metric_line_labeled(
                &mut out,
                "blocknet_pool_monitor_stratum_connections_rejected_total",
                &[("reason", reason)],
                total,
            );
        }
    }
    if let Some(heap) = snapshot.stratum_heap {
        for (kind, bytes) in [
            ("arena", heap.arena_bytes),
            ("in_use", heap.in_use_bytes),
            ("free_held", heap.free_held_bytes),
            ("mmapped", heap.mmapped_bytes),
        ] {
            metric_line_labeled(
                &mut out,
                "blocknet_pool_monitor_stratum_heap_bytes",
                &[("kind", kind)],
                bytes,
            );
        }
    }
    for (service, metrics) in &snapshot.process_metrics {
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_process_user_cpu_seconds",
            &[("service", service)],
            metrics.user_cpu_seconds.unwrap_or(0.0),
        );
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_process_system_cpu_seconds",
            &[("service", service)],
            metrics.system_cpu_seconds.unwrap_or(0.0),
        );
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_process_rss_bytes",
            &[("service", service)],
            metrics.rss_bytes.unwrap_or(0),
        );
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_process_threads",
            &[("service", service)],
            metrics.thread_count.unwrap_or(0),
        );
    }
    for (source, height) in &snapshot.reference_heights {
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_reference_height",
            &[("source", source)],
            height,
        );
    }
    for (daemon, height) in &snapshot.daemon_instance_heights {
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_daemon_instance_height",
            &[("daemon", daemon)],
            *height,
        );
    }
    for (source, up) in &snapshot.reference_source_up {
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_reference_source_up",
            &[("source", source)],
            u8::from(*up),
        );
    }
    render_timed_operation_metrics(
        &mut out,
        "blocknet_pool_monitor_api_route",
        "route",
        &snapshot.api_performance.routes,
    );
    render_timed_operation_metrics(
        &mut out,
        "blocknet_pool_monitor_api_operation",
        "operation",
        &snapshot.api_performance.operations,
    );
    render_timed_operation_metrics(
        &mut out,
        "blocknet_pool_monitor_api_task",
        "task",
        &snapshot.api_performance.tasks,
    );
    for (cache, stats) in &snapshot.api_performance.caches {
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_api_cache_hits",
            &[("cache", cache)],
            stats.hits,
        );
        metric_line_labeled(
            &mut out,
            "blocknet_pool_monitor_api_cache_misses",
            &[("cache", cache)],
            stats.misses,
        );
    }
    render_timed_operation_metrics(
        &mut out,
        "blocknet_pool_monitor_stratum_task",
        "task",
        &snapshot.stratum_runtime_tasks,
    );
    for (family, by_lane) in snapshot
        .stratum_latency
        .iter()
        .chain(&snapshot.daemon_latency)
    {
        render_latency_histograms(
            &mut out,
            &format!("blocknet_pool_monitor_{family}_millis"),
            by_lane,
        );
    }
    if let Some(validation) = snapshot.validation.as_ref() {
        render_validation_metrics(&mut out, validation);
    }
    if let Some(active) = snapshot.growth_mode_active {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_growth_mode_active",
            u8::from(active),
        );
    }
    if let Some(level) = snapshot.growth_level {
        metric_line(&mut out, "blocknet_pool_monitor_growth_level", level);
    }
    if let Some(rate) = snapshot.growth_normal_size_submits_per_s {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_growth_normal_size_submits_per_s",
            rate,
        );
    }
    if let Some(hashrate) = snapshot.estimated_hashrate {
        metric_line(
            &mut out,
            "blocknet_pool_monitor_estimated_hashrate",
            hashrate,
        );
    }
    if let Some(updated_at) = snapshot.updated_at {
        let updated = updated_at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        metric_line(
            &mut out,
            "blocknet_pool_monitor_last_sample_timestamp_seconds",
            updated,
        );
    }
    let state_value = match snapshot.summary_state.as_str() {
        "healthy" => 0,
        "degraded" => 1,
        "down" => 2,
        _ => 3,
    };
    metric_line(&mut out, "blocknet_pool_monitor_summary_state", state_value);
    out
}

fn metric_line<T>(buf: &mut String, name: &str, value: T)
where
    T: std::fmt::Display,
{
    buf.push_str(name);
    buf.push(' ');
    buf.push_str(&value.to_string());
    buf.push('\n');
}

fn metric_option_line<T>(buf: &mut String, name: &str, value: Option<T>)
where
    T: std::fmt::Display + Default,
{
    metric_line(buf, name, value.unwrap_or_default());
}

fn metric_line_labeled<T>(buf: &mut String, name: &str, labels: &[(&str, &str)], value: T)
where
    T: std::fmt::Display,
{
    buf.push_str(name);
    if !labels.is_empty() {
        buf.push('{');
        for (idx, (key, value)) in labels.iter().enumerate() {
            if idx > 0 {
                buf.push(',');
            }
            buf.push_str(key);
            buf.push_str("=\"");
            buf.push_str(&escape_metric_label_value(value));
            buf.push('"');
        }
        buf.push('}');
    }
    buf.push(' ');
    buf.push_str(&value.to_string());
    buf.push('\n');
}

/// Prometheus histogram series (`_bucket` cumulative with `le`, `_sum`,
/// `_count`), one set per lane.
fn render_latency_histograms(
    out: &mut String,
    name: &str,
    by_lane: &BTreeMap<String, LatencyHistogramSnapshot>,
) {
    let bucket_name = format!("{name}_bucket");
    for (lane, histogram) in by_lane {
        let mut cumulative = 0u64;
        for (idx, count) in histogram.counts.iter().enumerate() {
            cumulative = cumulative.saturating_add(*count);
            let le = histogram
                .bounds_millis
                .get(idx)
                .map(u64::to_string)
                .unwrap_or_else(|| "+Inf".to_string());
            metric_line_labeled(
                out,
                &bucket_name,
                &[("lane", lane.as_str()), ("le", le.as_str())],
                cumulative,
            );
        }
        let labels = [("lane", lane.as_str())];
        metric_line_labeled(
            out,
            &format!("{name}_sum"),
            &labels,
            histogram.sum_micros as f64 / 1_000.0,
        );
        metric_line_labeled(out, &format!("{name}_count"), &labels, cumulative);
    }
}

fn render_validation_metrics(out: &mut String, validation: &ValidationSnapshot) {
    let mode = match validation.overload_mode {
        OverloadMode::Normal => 0,
        OverloadMode::Shed => 1,
        OverloadMode::Emergency => 2,
    };
    metric_line(out, "blocknet_pool_monitor_validation_overload_mode", mode);
    for (mode, millis) in [
        ("normal", validation.overload_normal_millis_total),
        ("shed", validation.overload_shed_millis_total),
        ("emergency", validation.overload_emergency_millis_total),
    ] {
        metric_line_labeled(
            out,
            "blocknet_pool_monitor_validation_overload_seconds_total",
            &[("mode", mode)],
            millis as f64 / 1_000.0,
        );
    }
    metric_line(
        out,
        "blocknet_pool_monitor_validation_effective_sample_rate",
        validation.effective_sample_rate,
    );
    for (name, value) in [
        (
            "blocknet_pool_monitor_validation_overload_transitions_total",
            validation.overload_transitions_total,
        ),
        (
            "blocknet_pool_monitor_validation_in_flight",
            validation.in_flight.max(0) as u64,
        ),
        (
            "blocknet_pool_monitor_validation_audit_queue_depth",
            validation.audit_queue_depth as u64,
        ),
        (
            "blocknet_pool_monitor_validation_probation_queue_depth",
            validation.probation_queue_depth as u64,
        ),
        (
            "blocknet_pool_monitor_validation_sync_queue_depth",
            validation.sync_queue_depth as u64,
        ),
        (
            "blocknet_pool_monitor_validation_regular_oldest_age_millis",
            validation.regular_oldest_age_millis.unwrap_or(0),
        ),
        (
            "blocknet_pool_monitor_validation_forced_verify_addresses",
            validation.forced_verify_addresses as u64,
        ),
        (
            "blocknet_pool_monitor_validation_pending_provisional",
            validation.pending_provisional,
        ),
        (
            "blocknet_pool_monitor_validation_hot_accepts_total",
            validation.hot_accepts,
        ),
        (
            "blocknet_pool_monitor_validation_sync_full_verifies_total",
            validation.sync_full_verifies,
        ),
        (
            "blocknet_pool_monitor_validation_audit_enqueued_total",
            validation.audit_enqueued,
        ),
        (
            "blocknet_pool_monitor_validation_audit_verified_total",
            validation.audit_verified,
        ),
        (
            "blocknet_pool_monitor_validation_audit_rejected_total",
            validation.audit_rejected,
        ),
        (
            "blocknet_pool_monitor_validation_audit_deferred_total",
            validation.audit_deferred,
        ),
        (
            "blocknet_pool_monitor_validation_probation_enqueued_total",
            validation.probation_enqueued,
        ),
        (
            "blocknet_pool_monitor_validation_probation_rejected_total",
            validation.probation_rejected,
        ),
        (
            "blocknet_pool_monitor_validation_fraud_detections_total",
            validation.fraud_detections,
        ),
    ] {
        metric_line(out, name, value);
    }
    if let Some(arena) = validation.arena {
        for (backing, value) in [
            ("hugetlb", arena.hugetlb_allocations),
            ("thp_hint", arena.thp_hint_allocations),
            ("heap", arena.heap_allocations),
        ] {
            metric_line_labeled(
                out,
                "blocknet_pool_monitor_pow_arena_allocations_total",
                &[("backing", backing)],
                value,
            );
        }
        for (name, value) in [
            (
                "blocknet_pool_monitor_pow_arena_cache_hits_total",
                arena.cache_hits,
            ),
            (
                "blocknet_pool_monitor_pow_arena_discarded_total",
                arena.discarded,
            ),
            (
                "blocknet_pool_monitor_pow_arena_cached",
                arena.cached_arenas as u64,
            ),
            (
                "blocknet_pool_monitor_pow_arena_retained_limit",
                arena.retained_limit as u64,
            ),
        ] {
            metric_line(out, name, value);
        }
    }
}

fn render_timed_operation_metrics(
    out: &mut String,
    prefix: &str,
    label_name: &str,
    stats_by_name: &BTreeMap<String, TimedOperationSummary>,
) {
    for (name, stats) in stats_by_name {
        let labels: [(&str, &str); 1] = [(label_name, name.as_str())];
        metric_line_labeled(out, &format!("{prefix}_count"), &labels, stats.count);
        metric_line_labeled(
            out,
            &format!("{prefix}_error_count"),
            &labels,
            stats.error_count,
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_slow_count"),
            &labels,
            stats.slow_count,
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_total_millis"),
            &labels,
            stats.total_millis,
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_max_millis"),
            &labels,
            stats.max_millis,
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_p50_millis"),
            &labels,
            stats.duration.p50_millis.unwrap_or(0),
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_p95_millis"),
            &labels,
            stats.duration.p95_millis.unwrap_or(0),
        );
        metric_line_labeled(
            out,
            &format!("{prefix}_p99_millis"),
            &labels,
            stats.duration.p99_millis.unwrap_or(0),
        );
        if let Some(p99) = stats.success_duration.p99_millis {
            metric_line_labeled(out, &format!("{prefix}_success_p99_millis"), &labels, p99);
        }
    }
}

fn escape_metric_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn pending_balance_probe_does_not_block_reading_health_sample() {
        let cache = std::sync::Arc::new(super::RwLock::new(super::BalanceProbeCache::default()));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let mut channels = Some((started_tx, finish_rx));
        let worker_cache = cache.clone();
        let worker = tokio::spawn(super::run_balance_probe_loop(worker_cache, move || {
            let channels = channels.take();
            async move {
                let (started, finish) = channels?;
                started.send(()).unwrap();
                finish.await.unwrap();
                Some(super::ProbeOutcome::ok(123))
            }
        }));
        started_rx.await.unwrap();
        assert!(cache
            .read()
            .snapshot(std::time::Instant::now())
            .error
            .is_some());
        finish_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if cache.read().snapshot(std::time::Instant::now()).value == Some(123) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let stale_at =
            std::time::Instant::now() + super::MINER_BALANCE_PROBE_MAX_AGE + Duration::from_secs(1);
        assert!(cache.read().snapshot(stale_at).error.is_some());
        worker.abort();
        let _ = worker.await;
    }

    use std::fs;

    use super::{
        daemon_height_spread, daemon_slow_block_state, load_daemon_instances,
        parse_proc_stat_metrics, payout_queue_state, pool_activity_loss_state,
        reference_height_divergence_state, render_metrics, runtime_snapshot_age,
        share_progress_state, summarize_state, validation_backlog_state, MonitorSnapshot,
        PendingPayoutSummary, ProcessMetrics, ReferenceHeightSample, SummaryStateInput,
        STRATUM_SNAPSHOT_STALE_AFTER,
    };
    use crate::config::Config;
    use pool_runtime::admission::UnprocessedSubmitSnapshot;
    use pool_runtime::jobs::JobRuntimeSnapshot;
    use pool_runtime::node::{NodeCurrentProcessBlock, NodeLastProcessBlock, NodeStatus};
    use pool_runtime::pool_activity::assess_pool_activity;
    use pool_runtime::service_state::{
        ConnectionSnapshot, HeapSnapshot, PersistedRuntimeSnapshot, SubmitRuntimeSnapshot,
    };
    use pool_runtime::telemetry::{
        ApiPerformanceSnapshot, CacheCounterSummary, TimedOperationSummary,
    };
    use pool_runtime::validation::ValidationSnapshot;
    use std::collections::BTreeMap;
    use std::time::{Duration, SystemTime};

    fn sample_runtime_snapshot() -> PersistedRuntimeSnapshot {
        PersistedRuntimeSnapshot {
            sampled_at: SystemTime::now(),
            connected_miners: 2,
            connected_workers: 3,
            estimated_hashrate: 12.5,
            last_share_at: Some(SystemTime::now()),
            jobs: JobRuntimeSnapshot::default(),
            payouts: Default::default(),
            submit: SubmitRuntimeSnapshot::default(),
            validation: ValidationSnapshot::default(),
            runtime_tasks: BTreeMap::new(),
            latency: BTreeMap::new(),
            farm_proxy_candidates: BTreeMap::new(),
        }
    }

    fn healthy_summary_input() -> SummaryStateInput {
        SummaryStateInput {
            api_up: true,
            stratum_up: true,
            snapshot_fresh: true,
            db_up: true,
            daemon_ready: true,
            template_refresh_millis: None,
            daemon_slow_block_severity: None,
            pool_activity_loss_severity: None,
            validation_backlog_severity: None,
            payout_queue_severity: None,
            share_ingest_severity: None,
            reference_height_divergence_severity: None,
            wallet_ready: true,
        }
    }

    #[test]
    fn binomial_lower_tail_matches_known_values() {
        use super::binomial_lower_tail;
        assert!((binomial_lower_tail(0, 1, 0.25) - 0.75).abs() < 1e-12);
        assert!((binomial_lower_tail(1, 2, 0.5) - 0.75).abs() < 1e-12);
        assert_eq!(binomial_lower_tail(5, 5, 0.25), 1.0);
        assert_eq!(binomial_lower_tail(7, 3, 0.25), 1.0);
        // 2026-11-16 07:59-12:02 EST: 4 blocks among 79 tail hashes.
        let p = binomial_lower_tail(4, 79, 0.25);
        assert!(p > 1e-6 && p < 1e-5, "{p}");
        // A normal 6 h window: 32 blocks among 131.
        assert!(binomial_lower_tail(32, 131, 0.25) > 0.3);
        // Large windows stay finite.
        let big = binomial_lower_tail(1_000, 10_000, 0.25);
        assert!(big.is_finite() && big < 1e-100);
    }

    #[test]
    fn block_share_tail_window_sums_slices_inside_the_window() {
        use super::{BlockShareTailCounts, BlockShareTailWindow};
        let slice = |blocks, near_misses| BlockShareTailCounts {
            shares: 10,
            expected_blocks: 1.5,
            blocks,
            near_misses,
        };
        let mut tail = BlockShareTailWindow::default();
        assert!(tail.metrics(0).is_none());
        tail.push(0, 3_600, slice(2, 6), 7_200);
        tail.push(3_600, 7_200, slice(1, 3), 7_200);
        let metrics = tail.metrics(7_300).unwrap();
        assert_eq!(metrics.window_seconds, 7_200);
        assert_eq!(metrics.counts.blocks, 3);
        assert_eq!(metrics.counts.near_misses, 9);
        assert_eq!(metrics.counts.shares, 20);
        assert!((metrics.counts.expected_blocks - 3.0).abs() < 1e-12);
        // The first slice ends at the new window start and drops out.
        tail.push(7_200, 10_800, slice(0, 4), 7_200);
        let metrics = tail.metrics(10_900).unwrap();
        assert_eq!(metrics.window_seconds, 7_200);
        assert_eq!(metrics.counts.blocks, 1);
        assert_eq!(metrics.counts.near_misses, 7);
        assert_eq!(tail.covered_until(), Some(10_800));
    }

    #[test]
    fn render_metrics_outputs_block_share_tail() {
        let snapshot = super::MonitorSnapshot {
            block_share_tail: Some(super::BlockShareTailMetrics {
                window_seconds: 21_600,
                counts: super::BlockShareTailCounts {
                    shares: 100,
                    expected_blocks: 22.5,
                    blocks: 4,
                    near_misses: 75,
                },
                shortfall_pvalue: 0.000002,
                updated_unix: 1_794_848_520,
            }),
            ..super::MonitorSnapshot::default()
        };
        let out = super::render_metrics(&snapshot);
        assert!(out.contains("blocknet_pool_monitor_block_share_blocks 4\n"));
        assert!(out.contains("blocknet_pool_monitor_block_share_near_misses 75\n"));
        assert!(out.contains("blocknet_pool_monitor_block_share_expected_blocks 22.5\n"));
        assert!(out.contains("blocknet_pool_monitor_block_share_window_seconds 21600\n"));
        assert!(out.contains("blocknet_pool_monitor_block_share_shortfall_pvalue 0.000002\n"));
        let empty = super::render_metrics(&super::MonitorSnapshot::default());
        assert!(!empty.contains("blocknet_pool_monitor_block_share_"));
    }

    #[test]
    fn render_metrics_outputs_numeric_booleans() {
        let snapshot = MonitorSnapshot {
            summary_state: "healthy".to_string(),
            api_up: Some(true),
            wallet_up: Some(false),
            last_refresh_attempt_millis: Some(125),
            last_refresh_success_millis: Some(250),
            last_status_poll_attempt_millis: Some(375),
            last_status_poll_success_millis: Some(500),
            template_renewal_failures_total: Some(2),
            template_renewal_expired_responses_total: Some(1),
            template_submit_expired_responses_total: Some(3),
            block_submit_attempts_total: Some(4),
            block_submit_full_fallback_attempts_total: Some(2),
            block_submit_full_fallback_accepted_total: Some(1),
            block_submit_full_fallback_stale_total: Some(1),
            block_submit_full_fallback_errors_total: Some(0),
            last_block_submit_template_age_seconds: Some(605),
            max_accepted_block_template_age_seconds: Some(605),
            accepted_blocks_after_ten_minutes_total: Some(1),
            stratum_submits_received_total: Some(100),
            candidate_classified_total: Some(11),
            candidate_permit_acquired_total: Some(10),
            candidate_permit_rejected_total: Some(1),
            candidate_enqueued_total: Some(9),
            candidate_enqueue_rejected_total: Some(1),
            candidate_worker_started_total: Some(9),
            candidate_persisted_total: Some(7),
            candidate_rejected_total: Some(2),
            candidate_stale_block_total: Some(1),
            candidate_invalid_nonce_total: Some(1),
            candidate_disproven_claims_total: Some(1),
            candidate_block_accepted_total: Some(6),
            candidate_worker_failure_total: Some(0),
            candidate_submit_queue_depth: Some(1),
            regular_submit_queue_depth: Some(3),
            submit_unprocessed: Some(UnprocessedSubmitSnapshot {
                submit_queue_full_total: 5,
                fair_shed_total: 4,
                vardiff_busy_raises_total: 2,
                ..UnprocessedSubmitSnapshot::default()
            }),
            stratum_connections: Some(ConnectionSnapshot {
                open: 4096,
                max: 16384,
                max_per_ip: 256,
                rejected_at_cap_total: 12,
                rejected_per_ip_total: 3,
            }),
            stratum_heap: Some(HeapSnapshot {
                arena_bytes: 300,
                in_use_bytes: 200,
                free_held_bytes: 100,
                mmapped_bytes: 4096,
            }),
            daemon_current_process_block: Some(NodeCurrentProcessBlock {
                height: 5,
                tx_count: 1,
                stage: "validate".to_string(),
                started_at_unix_millis: 1,
                stage_started_at_unix_millis: 1,
                elapsed_millis: 6_000,
                stage_elapsed_millis: 6_000,
            }),
            daemon_last_process_block: Some(NodeLastProcessBlock {
                height: 4,
                tx_count: 1,
                completed_at_unix_millis: 1,
                validate_millis: 4_000,
                commit_millis: 500,
                reorg_millis: 250,
                total_millis: 4_750,
                accepted: true,
                main_chain: true,
                error: String::new(),
            }),
            ..MonitorSnapshot::default()
        };
        let rendered = render_metrics(&snapshot);
        assert!(rendered.contains("blocknet_pool_monitor_api_up 1"));
        assert!(rendered.contains("blocknet_pool_monitor_wallet_up 0"));
        assert!(rendered.contains("blocknet_pool_monitor_daemon_process_block_active 1"));
        assert!(rendered.contains("blocknet_pool_monitor_last_refresh_attempt_millis 125"));
        assert!(rendered.contains("blocknet_pool_monitor_last_refresh_success_millis 250"));
        assert!(rendered.contains("blocknet_pool_monitor_last_status_poll_attempt_millis 375"));
        assert!(rendered.contains("blocknet_pool_monitor_last_status_poll_success_millis 500"));
        assert!(rendered.contains("blocknet_pool_monitor_template_renewal_failures_total 2"));
        assert!(
            rendered.contains("blocknet_pool_monitor_template_renewal_expired_responses_total 1")
        );
        assert!(
            rendered.contains("blocknet_pool_monitor_template_submit_expired_responses_total 3")
        );
        assert!(rendered.contains("blocknet_pool_monitor_block_submit_attempts_total 4"));
        assert!(
            rendered.contains("blocknet_pool_monitor_block_submit_full_fallback_attempts_total 2")
        );
        assert!(
            rendered.contains("blocknet_pool_monitor_block_submit_full_fallback_accepted_total 1")
        );
        assert!(rendered.contains("blocknet_pool_monitor_block_submit_full_fallback_stale_total 1"));
        assert!(
            rendered.contains("blocknet_pool_monitor_block_submit_full_fallback_errors_total 0")
        );
        assert!(
            rendered.contains("blocknet_pool_monitor_last_block_submit_template_age_seconds 605")
        );
        assert!(
            rendered.contains("blocknet_pool_monitor_max_accepted_block_template_age_seconds 605")
        );
        assert!(
            rendered.contains("blocknet_pool_monitor_accepted_blocks_after_ten_minutes_total 1")
        );
        assert!(rendered.contains("blocknet_pool_monitor_stratum_submits_received_total 100"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_classified_total 11"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_permit_acquired_total 10"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_permit_rejected_total 1"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_enqueued_total 9"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_enqueue_rejected_total 1"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_worker_started_total 9"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_persisted_total 7"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_rejected_total 2"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_stale_block_total 1"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_invalid_nonce_total 1"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_disproven_claims_total 1"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_block_accepted_total 6"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_worker_failure_total 0"));
        assert!(rendered.contains("blocknet_pool_monitor_candidate_submit_queue_depth 1"));
        assert!(rendered.contains("blocknet_pool_monitor_regular_submit_queue_depth 3"));
        assert!(rendered.contains(
            "blocknet_pool_monitor_submit_unprocessed_total{reason=\"submit_queue_full\"} 5"
        ));
        assert!(rendered
            .contains("blocknet_pool_monitor_submit_unprocessed_total{reason=\"fair_shed\"} 4"));
        assert!(rendered.contains(
            "blocknet_pool_monitor_submit_unprocessed_total{reason=\"sync_verify_busy\"} 0"
        ));
        assert!(rendered.contains("blocknet_pool_monitor_vardiff_unprocessed_raises_total 2"));
        assert!(rendered.contains("blocknet_pool_monitor_stratum_connections 4096"));
        assert!(
            rendered.contains("blocknet_pool_monitor_stratum_heap_bytes{kind=\"free_held\"} 100")
        );
        assert!(rendered.contains("blocknet_pool_monitor_stratum_connection_cap 16384"));
        assert!(rendered.contains(
            "blocknet_pool_monitor_stratum_connections_rejected_total{reason=\"cap\"} 12"
        ));
        assert!(rendered.contains(
            "blocknet_pool_monitor_stratum_connections_rejected_total{reason=\"per_ip\"} 3"
        ));
        assert!(
            rendered.contains("blocknet_pool_monitor_daemon_last_process_block_total_millis 4750")
        );
        assert!(!rendered.contains("true"));
        assert!(!rendered.contains("false"));
    }

    #[test]
    fn render_metrics_outputs_labeled_perf_metrics() {
        let mut snapshot = MonitorSnapshot {
            summary_state: "healthy".to_string(),
            ..MonitorSnapshot::default()
        };
        snapshot.process_metrics.insert(
            "api".to_string(),
            ProcessMetrics {
                user_cpu_seconds: Some(12.5),
                system_cpu_seconds: Some(4.25),
                rss_bytes: Some(9_000),
                thread_count: Some(16),
            },
        );
        snapshot.api_performance = ApiPerformanceSnapshot {
            sampled_at: None,
            routes: BTreeMap::from([(
                "stats".to_string(),
                TimedOperationSummary {
                    count: 5,
                    error_count: 1,
                    slow_count: 2,
                    total_millis: 600,
                    max_millis: 250,
                    duration: pool_runtime::telemetry::PercentileSummary {
                        p99_millis: Some(250),
                        ..Default::default()
                    },
                    success_duration: pool_runtime::telemetry::PercentileSummary {
                        p99_millis: Some(200),
                        ..Default::default()
                    },
                },
            )]),
            operations: BTreeMap::new(),
            database_reads: BTreeMap::new(),
            tasks: BTreeMap::new(),
            caches: BTreeMap::from([(
                "stats_response".to_string(),
                CacheCounterSummary { hits: 7, misses: 3 },
            )]),
        };
        snapshot.stratum_runtime_tasks.insert(
            "runtime_snapshot_persist".to_string(),
            TimedOperationSummary {
                count: 4,
                error_count: 0,
                slow_count: 1,
                total_millis: 240,
                max_millis: 120,
                duration: Default::default(),
                success_duration: Default::default(),
            },
        );

        let rendered = render_metrics(&snapshot);
        assert!(rendered
            .contains("blocknet_pool_monitor_process_user_cpu_seconds{service=\"api\"} 12.5"));
        assert!(rendered.contains("blocknet_pool_monitor_api_route_count{route=\"stats\"} 5"));
        assert!(
            rendered.contains("blocknet_pool_monitor_api_route_p99_millis{route=\"stats\"} 250")
        );
        assert!(rendered
            .contains("blocknet_pool_monitor_api_route_success_p99_millis{route=\"stats\"} 200"));
        assert!(
            rendered.contains("blocknet_pool_monitor_api_cache_hits{cache=\"stats_response\"} 7")
        );
        assert!(rendered.contains(
            "blocknet_pool_monitor_stratum_task_count{task=\"runtime_snapshot_persist\"} 4"
        ));
    }

    #[test]
    fn render_metrics_outputs_latency_histograms_and_validation_counters() {
        let mut snapshot = MonitorSnapshot {
            summary_state: "healthy".to_string(),
            ..MonitorSnapshot::default()
        };
        snapshot.stratum_latency = BTreeMap::from([(
            "validation_hash".to_string(),
            BTreeMap::from([(
                "sync".to_string(),
                pool_runtime::telemetry::LatencyHistogramSnapshot {
                    bounds_millis: vec![1_000, 2_000],
                    counts: vec![1, 3, 2],
                    sum_micros: 9_500_000,
                },
            )]),
        )]);
        snapshot.daemon_latency = BTreeMap::from([(
            "daemon_submit_block".to_string(),
            BTreeMap::from([(
                "total".to_string(),
                pool_runtime::telemetry::LatencyHistogramSnapshot {
                    bounds_millis: vec![100, 250],
                    counts: vec![0, 1, 0],
                    sum_micros: 185_000,
                },
            )]),
        )]);
        snapshot.validation = Some(ValidationSnapshot {
            overload_mode: pool_runtime::validation::OverloadMode::Emergency,
            overload_emergency_millis_total: 90_500,
            overload_transitions_total: 7,
            audit_deferred: 11,
            arena: Some(pool_common::pow::PowArenaPoolStats {
                hugetlb_allocations: 5,
                heap_allocations: 2,
                ..Default::default()
            }),
            ..ValidationSnapshot::default()
        });

        let rendered = render_metrics(&snapshot);
        for line in [
            "blocknet_pool_monitor_validation_hash_millis_bucket{lane=\"sync\",le=\"1000\"} 1",
            "blocknet_pool_monitor_validation_hash_millis_bucket{lane=\"sync\",le=\"2000\"} 4",
            "blocknet_pool_monitor_validation_hash_millis_bucket{lane=\"sync\",le=\"+Inf\"} 6",
            "blocknet_pool_monitor_validation_hash_millis_sum{lane=\"sync\"} 9500",
            "blocknet_pool_monitor_validation_hash_millis_count{lane=\"sync\"} 6",
            "blocknet_pool_monitor_daemon_submit_block_millis_bucket{lane=\"total\",le=\"250\"} 1",
            "blocknet_pool_monitor_daemon_submit_block_millis_sum{lane=\"total\"} 185",
            "blocknet_pool_monitor_validation_overload_mode 2",
            "blocknet_pool_monitor_validation_overload_seconds_total{mode=\"emergency\"} 90.5",
            "blocknet_pool_monitor_validation_overload_transitions_total 7",
            "blocknet_pool_monitor_validation_audit_deferred_total 11",
            "blocknet_pool_monitor_pow_arena_allocations_total{backing=\"hugetlb\"} 5",
            "blocknet_pool_monitor_pow_arena_allocations_total{backing=\"heap\"} 2",
        ] {
            assert!(rendered.contains(line), "missing {line}");
        }
    }

    #[test]
    fn render_metrics_outputs_reference_height_metrics() {
        let mut snapshot = MonitorSnapshot {
            summary_state: "degraded".to_string(),
            reference_height_spread: Some(3),
            reference_height_min: Some(14050),
            reference_height_max: Some(14053),
            ..MonitorSnapshot::default()
        };
        snapshot
            .reference_heights
            .insert("seed:bnt-0.blocknetcrypto.com".to_string(), 14050);
        snapshot
            .reference_source_up
            .insert("seed:bnt-0.blocknetcrypto.com".to_string(), true);

        let rendered = render_metrics(&snapshot);
        assert!(rendered.contains("blocknet_pool_monitor_reference_height_spread_blocks 3"));
        assert!(rendered.contains(
            "blocknet_pool_monitor_reference_height{source=\"seed:bnt-0.blocknetcrypto.com\"} 14050"
        ));
        assert!(rendered.contains(
            "blocknet_pool_monitor_reference_source_up{source=\"seed:bnt-0.blocknetcrypto.com\"} 1"
        ));
    }

    #[test]
    fn daemon_height_spread_needs_two_daemons() {
        let mut heights = BTreeMap::new();
        assert_eq!(daemon_height_spread(&heights), None);
        heights.insert("primary".to_string(), 100);
        assert_eq!(daemon_height_spread(&heights), None);
        heights.insert("standby".to_string(), 104);
        assert_eq!(daemon_height_spread(&heights), Some(4));
    }

    #[test]
    fn daemon_heights_render_as_metrics() {
        let mut snapshot = MonitorSnapshot::default();
        snapshot
            .daemon_instance_heights
            .insert("standby".to_string(), 104);
        snapshot.daemon_height_spread = Some(4);

        let rendered = render_metrics(&snapshot);
        assert!(rendered.contains("blocknet_pool_monitor_daemon_height_spread_blocks 4"));
        assert!(rendered
            .contains("blocknet_pool_monitor_daemon_instance_height{daemon=\"standby\"} 104"));
    }

    #[test]
    fn daemon_instances_come_from_the_recovery_config() {
        let dir = std::env::temp_dir().join(format!("monitor-instances-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("config.json");

        fs::write(
            &path,
            r#"{"recovery":{"enabled":true,
            "primary":{"api":"http://127.0.0.1:1","cookie_path":"/p","service":"a"},
            "standby":{"api":"http://127.0.0.1:2","cookie_path":"/s","service":"b"}}}"#,
        )
        .expect("write config");
        let instances = load_daemon_instances(&path).expect("load");
        assert_eq!(instances.len(), 2);
        assert_eq!(instances[1].name, "standby");
        assert_eq!(instances[1].api, "http://127.0.0.1:2");
        assert_eq!(instances[1].cookie_path, "/s");

        fs::write(&path, r#"{"payout_pause_file":"/x"}"#).expect("write config");
        assert!(load_daemon_instances(&path).expect("load").is_empty());
        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn reference_height_divergence_detects_spread_above_threshold() {
        let samples = vec![
            ReferenceHeightSample::ok("seed:bnt-0".to_string(), 14050),
            ReferenceHeightSample::ok("pool:bntpool.com".to_string(), 14053),
            ReferenceHeightSample::ok("explorer:explorer.blocknetcrypto.com".to_string(), 14051),
        ];

        let state = reference_height_divergence_state(&samples, 2).expect("divergence");
        assert_eq!(state.0, "critical");
        assert_eq!(state.1, 3);
        assert!(state.2.contains("seed:bnt-0=14050"));
        assert!(state.2.contains("pool:bntpool.com=14053"));
    }

    #[test]
    fn parse_proc_stat_metrics_reads_expected_fields() {
        let stat_raw =
            "4321 (blocknet-pool-api) S 1 2 3 4 5 6 7 8 9 10 200 50 0 0 20 0 4 0 100 4096 32";
        let metrics = parse_proc_stat_metrics(stat_raw, 100.0, 4096).expect("proc stat parse");
        assert_eq!(metrics.0, 2.0);
        assert_eq!(metrics.1, 0.5);
        assert_eq!(metrics.2, 4);
        assert_eq!(metrics.3, 32 * 4096);
    }

    #[test]
    fn validation_backlog_detects_high_depths() {
        let mut snapshot = sample_runtime_snapshot();
        snapshot.validation.candidate_queue_depth = 1_600;
        let state = validation_backlog_state(Some(&snapshot), 2_048).expect("backlog");
        assert_eq!(state.0, "warn");

        snapshot.validation.candidate_queue_depth = 1_900;
        let state = validation_backlog_state(Some(&snapshot), 2_048).expect("critical backlog");
        assert_eq!(state.0, "critical");
    }

    #[test]
    fn share_progress_detects_stalled_shares() {
        let mut snapshot = sample_runtime_snapshot();
        snapshot.last_share_at = Some(SystemTime::now() - Duration::from_secs(20 * 60));
        let state = share_progress_state(SystemTime::now(), Some(&snapshot)).expect("share stall");
        assert_eq!(state.0, "warn");
    }

    #[test]
    fn pool_activity_loss_detects_recent_zeroed_pool() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.connected_miners = 0;
        snapshot.connected_workers = 0;
        snapshot.estimated_hashrate = 0.0;
        snapshot.last_share_at = Some(now - Duration::from_secs(30));
        let state = pool_activity_loss_state(now, Some(&snapshot), STRATUM_SNAPSHOT_STALE_AFTER)
            .expect("pool activity loss");
        assert_eq!(state.0, "critical");
        assert!(state.1.contains("miners=0"));
        assert!(state.1.contains("hashrate=0.00"));
    }

    #[test]
    fn pool_activity_loss_ignores_long_idle_pool() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.connected_miners = 0;
        snapshot.connected_workers = 0;
        snapshot.estimated_hashrate = 0.0;
        snapshot.last_share_at = Some(now - Duration::from_secs(20 * 60));
        assert!(
            pool_activity_loss_state(now, Some(&snapshot), STRATUM_SNAPSHOT_STALE_AFTER).is_none()
        );
    }

    #[test]
    fn pool_activity_loss_ignores_partial_drop() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.connected_miners = 0;
        snapshot.connected_workers = 3;
        snapshot.estimated_hashrate = 12.5;
        snapshot.last_share_at = Some(now - Duration::from_secs(30));
        assert!(
            pool_activity_loss_state(now, Some(&snapshot), STRATUM_SNAPSHOT_STALE_AFTER).is_none()
        );
    }

    #[test]
    fn pool_activity_loss_ignores_stale_snapshot() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.sampled_at = now - Duration::from_secs(45);
        snapshot.connected_miners = 0;
        snapshot.connected_workers = 0;
        snapshot.estimated_hashrate = 0.0;
        snapshot.last_share_at = Some(now - Duration::from_secs(10));
        assert!(
            pool_activity_loss_state(now, Some(&snapshot), STRATUM_SNAPSHOT_STALE_AFTER).is_none()
        );
    }

    #[test]
    fn runtime_snapshot_age_treats_future_snapshot_as_fresh() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.sampled_at = now + Duration::from_secs(2);

        assert_eq!(
            runtime_snapshot_age(now, Some(&snapshot)),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn payout_queue_stall_degrades_summary_state() {
        let state = summarize_state(SummaryStateInput {
            payout_queue_severity: Some("critical"),
            ..healthy_summary_input()
        });
        assert_eq!(state, "degraded");
    }

    #[test]
    fn pool_activity_loss_marks_summary_degraded() {
        let state = summarize_state(SummaryStateInput {
            pool_activity_loss_severity: Some("critical"),
            ..healthy_summary_input()
        });
        assert_eq!(state, "degraded");
    }

    #[test]
    fn assess_pool_activity_reports_stale_snapshot() {
        let now = SystemTime::now();
        let mut snapshot = sample_runtime_snapshot();
        snapshot.sampled_at = now - Duration::from_secs(45);
        let assessment = assess_pool_activity(now, Some(&snapshot), STRATUM_SNAPSHOT_STALE_AFTER);
        assert_eq!(assessment.state, "stale");
        assert_eq!(assessment.snapshot_age_seconds, Some(45));
    }

    #[test]
    fn daemon_slow_block_state_prefers_active_block() {
        let now = SystemTime::now();
        let status = NodeStatus {
            peers: 2,
            chain_height: 42,
            best_hash: String::new(),
            mempool_size: 0,
            mempool_generation: None,
            syncing: false,
            current_process_block: Some(NodeCurrentProcessBlock {
                height: 43,
                tx_count: 1,
                stage: "validate".to_string(),
                started_at_unix_millis: 1,
                stage_started_at_unix_millis: 1,
                elapsed_millis: 18_000,
                stage_elapsed_millis: 18_000,
            }),
            last_process_block: None,
        };

        let state = daemon_slow_block_state(now, Some(&status)).expect("slow block");
        assert_eq!(state.0, "critical");
        assert!(state.1.contains("stage=validate"));
        assert!(state.1.contains("height=43"));
    }

    #[test]
    fn daemon_slow_block_state_reports_recent_completed_block() {
        let now = SystemTime::now();
        let completed_at = now
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let status = NodeStatus {
            peers: 2,
            chain_height: 42,
            best_hash: String::new(),
            mempool_size: 0,
            mempool_generation: None,
            syncing: false,
            current_process_block: None,
            last_process_block: Some(NodeLastProcessBlock {
                height: 43,
                tx_count: 2,
                completed_at_unix_millis: completed_at,
                validate_millis: 8_000,
                commit_millis: 900,
                reorg_millis: 100,
                total_millis: 9_000,
                accepted: true,
                main_chain: true,
                error: String::new(),
            }),
        };

        let state = daemon_slow_block_state(now, Some(&status)).expect("recent slow completion");
        assert_eq!(state.0, "warn");
        assert!(state.1.contains("validate=8.0s"));
        assert!(state.1.contains("commit=900ms"));
    }

    #[test]
    fn payout_queue_state_activates_after_cadence_threshold() {
        let cfg = Config::default();
        let now = SystemTime::now();
        let summary = PendingPayoutSummary {
            count: 2,
            amount: 123,
            oldest_pending_at: Some(now - Duration::from_secs(3 * 60 * 60)),
            oldest_send_started_at: None,
        };
        let state = payout_queue_state(&cfg, now, Some(&summary)).expect("queue stall");
        assert_eq!(state.0, "warn");
    }

    #[test]
    fn recovery_preserves_failure_even_when_first_confirmed_at_recovery() {
        use super::{ConditionState, IncidentCondition, IncidentStoreAction};
        let now = SystemTime::now();
        for seconds in [20, 30, 40] {
            let mut state = ConditionState::default();
            let mut actions = vec![];
            for step in (0..=seconds).step_by(10) {
                let active = step < seconds;
                state.observe(
                    IncidentCondition {
                        dedupe_key: "tcp",
                        kind: "stratum_down",
                        severity: if active { "critical" } else { "warn" },
                        visibility: "public",
                        threshold: Duration::from_secs(30),
                        active,
                        detail: Some(if active {
                            format!("timeout {step}")
                        } else {
                            "healthy".into()
                        }),
                    },
                    now + Duration::from_secs(step),
                    &mut actions,
                );
            }
            assert!(matches!(
                actions.last(),
                Some(IncidentStoreAction::Resolve { .. })
            ));
            if seconds < 30 {
                assert_eq!(actions.len(), 1);
            } else {
                let IncidentStoreAction::Upsert(row) = &actions[actions.len() - 2] else {
                    panic!("missing failure")
                };
                assert_eq!(row.summary, format!("timeout {}", seconds - 10));
                assert_eq!(row.severity, "critical");
                assert_eq!(row.started_at, now);
            }
        }
    }

    #[test]
    fn stale_snapshot_degrades_health_without_reporting_a_listener_outage() {
        let mut input = healthy_summary_input();
        input.snapshot_fresh = false;
        assert_eq!(summarize_state(input), "degraded");
        input.stratum_up = false;
        assert_eq!(summarize_state(input), "down");
    }

    #[test]
    fn template_history_keeps_peak_until_recovery() {
        let mut state = super::IncidentState::default();
        let mut actions = vec![];
        let peak = super::TEMPLATE_REFRESH_CRITICAL_AFTER.as_millis() as u64;
        for lag in [
            peak,
            super::TEMPLATE_REFRESH_WARN_AFTER.as_millis() as u64,
            0,
        ] {
            state.record_template_lag(Some(lag), SystemTime::now(), &mut actions);
        }
        let super::IncidentStoreAction::Upsert(row) = &actions[actions.len() - 2] else {
            panic!("missing peak")
        };
        assert_eq!(
            row.summary,
            format!("peak template refresh lag was {}s", peak / 1000)
        );
        assert_eq!(row.severity, "critical");
        assert_eq!(state.peak_template_lag, 0);
    }

    #[test]
    fn mid_send_warning_waits_an_hour() {
        let now = SystemTime::now();
        for seconds in [1800, 3599, 3600, 7200] {
            let summary = PendingPayoutSummary {
                count: 1,
                oldest_send_started_at: Some(now - Duration::from_secs(seconds)),
                ..Default::default()
            };
            let severity = payout_queue_state(&Config::default(), now, Some(&summary)).map(|v| v.0);
            assert_eq!(
                severity,
                match seconds {
                    3600 => Some("warn"),
                    7200 => Some("critical"),
                    _ => None,
                }
            );
        }
    }
}
