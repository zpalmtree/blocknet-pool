use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::Config;
use crate::node::{
    http_error_body_contains, is_http_status, NodeClient, NodeStatus, TxStatus,
    WalletAddressResponse, WalletOutput, WalletOutputRef, WalletRecipient, WalletSendHistoryEntry,
};
use crate::pgdb::UnreconciledCompletedPayoutRow;
use crate::service_state::EngineRole;
use crate::store::PoolStore;
use crate::telemetry::NamedTimedOperationTracker;
#[cfg(test)]
use crate::validation::SHARE_STATUS_PROVISIONAL;
use crate::validation::{
    is_provisional_share_status, is_verified_share_status, SHARE_STATUS_REJECTED,
    SHARE_STATUS_VERIFIED,
};
use crate::wallet_send_journal::{
    aggregate_wallet_send_recipients, decode_wallet_send_body, WalletSendIdempotencyJournal,
};
use pool_common::db::{
    allocate_proportional_fees, Balance, DbBlock, DbShare, Payout, PendingPayout,
    PendingPayoutBatchMember, PoolFeeRecord, ShareReplayUpdate,
};
use pool_common::pow::{check_target, difficulty_to_target, ConsensusPowHasher, PowHasher};
use pool_common::protocol::{address_network, validate_miner_address_for_network, AddressNetwork};

const MIN_PAYOUT_INTERVAL: Duration = Duration::from_secs(1);
const MAX_PAYOUT_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(30);
/// How long the daemon must keep showing a different block at one of our
/// heights before that block is orphaned. A daemon briefly on another branch
/// (just switched to, or mid-reorg) must not cost miners a real block.
const DIVERGENCE_CONFIRM_AFTER: Duration = Duration::from_secs(90);
const MIN_PAYOUT_FEE_BUFFER: u64 = 1_000;
const PENDING_PAYOUT_RETRY_GRACE: Duration = Duration::from_secs(15 * 60);
const WALLET_SEND_HISTORY_PAGE_SIZE: usize = 500;
const WALLET_SEND_MATCH_TIME_SLACK: Duration = Duration::from_secs(5 * 60);
const PAYOUT_CONFIRMATIONS_REQUIRED: u64 = 1;
const MIN_WALLET_SEND_SPACING: Duration = Duration::from_millis(2_100);
const PAYOUT_TASK_SLOW_LOG_AFTER: Duration = Duration::from_millis(250);
const DEFAULT_TARGET_RECIPIENTS_PER_TX: usize = 15;
const MAX_RECIPIENTS_PER_TX: usize = 48;
const MAX_TXS_PER_SWEEP: usize = 64;
const MAX_PAYOUT_SWEEP_DURATION: Duration = Duration::from_secs(3 * 60);
const PAYOUT_CONTINUATION_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MAX_CONSOLIDATION_INPUTS: usize = 4;
// Inputs below this floor are left for explicit dust handling (0.01 BNT).
const MIN_CONSOLIDATION_AMOUNT: u64 = 1_000_000;
const FRAGMENTED_OUTPUT_COUNT: usize = 128;
const PAYOUT_WAIT_PRIORITY_THRESHOLD: Duration = Duration::from_secs(6 * 60 * 60);
const CHAIN_RECOVERY_LOOKBACK_BLOCKS: i64 = 1024;
const RECOVERY_PAYOUT_RECONCILIATION_BATCH_SIZE: i64 = 16;
const MAX_CHANGE_SPLIT: u32 = 4;
const REBALANCE_SPENDABLE_SHARE_NUMERATOR: u64 = 1;
const REBALANCE_SPENDABLE_SHARE_DENOMINATOR: u64 = 4;

struct PayoutSchedule {
    regular: Instant,
    retry: Option<Instant>,
    interval: Duration,
}

impl PayoutSchedule {
    fn new(now: Instant, interval: Duration) -> Self {
        Self {
            regular: now,
            retry: None,
            interval,
        }
    }

    fn next_due(&self) -> Instant {
        self.retry
            .map_or(self.regular, |retry| retry.min(self.regular))
    }

    fn completed(&mut self, now: Instant, completed: bool, continuation: bool) {
        // Skip missed regular slots; never replay them as a burst.
        if self.regular <= now {
            let slots = now.duration_since(self.regular).as_nanos() / self.interval.as_nanos() + 1;
            self.regular += self
                .interval
                .saturating_mul(slots.min(u32::MAX as u128) as u32);
        }
        self.retry = if !completed {
            Some(now + MAX_PAYOUT_MAINTENANCE_INTERVAL.min(self.interval))
        } else if continuation {
            Some(now + PAYOUT_CONTINUATION_INTERVAL.min(self.interval))
        } else {
            None
        };
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct MissingCompletedPayoutSummary {
    issue_count: u64,
    row_count: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BlockedBalances {
    pub count: usize,
    pub amount: u64,
}

impl BlockedBalances {
    fn record(&mut self, pending: u64) {
        if pending > 0 {
            self.count += 1;
            self.amount = self.amount.saturating_add(pending);
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PayoutRuntimeSnapshot {
    #[serde(default)]
    pub payout_interval_seconds: u64,
    #[serde(default)]
    pub maintenance_interval_seconds: u64,
    pub next_sweep_at: Option<SystemTime>,
    pub last_tick_at: Option<SystemTime>,
    #[serde(default)]
    pub reserve_target_amount: u64,
    #[serde(default)]
    pub safe_spend_budget: u64,
    #[serde(default)]
    pub spendable_output_count: usize,
    #[serde(default)]
    pub small_output_count: usize,
    #[serde(default)]
    pub medium_output_count: usize,
    #[serde(default)]
    pub large_output_count: usize,
    #[serde(default)]
    pub planned_batch_count: usize,
    #[serde(default)]
    pub planned_recipient_count: usize,
    #[serde(default)]
    pub rebalance_required: bool,
    #[serde(default)]
    pub rebalance_active: bool,
    #[serde(default)]
    pub inventory_health: String,
    #[serde(default)]
    pub blocked_address_count: usize,
    #[serde(default)]
    pub blocked_address_amount: u64,
    #[serde(default)]
    pub blocked_by_reason: BTreeMap<String, BlockedBalances>,
    #[serde(default)]
    pub queued_recipient_count: usize,
    #[serde(default)]
    pub continuation_required: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct PayoutTrustPolicy {
    pub min_verified_shares: u64,
    pub provisional_cap_multiplier: f64,
    /// Count verification policy (VERIFY_COUNT_SAMPLING.md): provisional
    /// credit may also be earned by clean-sample count and spread, on top of
    /// (never instead of) the ratio cap.
    pub count: Option<CountPayoutRule>,
}

/// Count policy payout rule: payout-eligible provisional shares with a clean
/// verified sample of the same address within `sample_radius` are credited,
/// scaled by `min(1, samples / min_samples)` for the window's clean samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CountPayoutRule {
    pub min_samples: u64,
    pub sample_radius: Duration,
}

impl PayoutTrustPolicy {
    pub fn from_config(cfg: &Config) -> Self {
        Self {
            count: cfg.count_verification_policy().then(|| CountPayoutRule {
                min_samples: cfg.count_payout_min_samples.max(1) as u64,
                sample_radius: cfg.count_sample_radius_duration(),
            }),
            ..Self::from_values(
                cfg.payout_min_verified_shares,
                cfg.payout_provisional_cap_multiplier,
            )
        }
    }

    pub fn from_values(
        payout_min_verified_shares: i32,
        payout_provisional_cap_multiplier: f64,
    ) -> Self {
        Self {
            min_verified_shares: payout_min_verified_shares.max(0) as u64,
            provisional_cap_multiplier: payout_provisional_cap_multiplier.max(0.0),
            count: None,
        }
    }
}

/// Count policy: provisional difficulty an address earns by clean-sample
/// count and spread. `sampled_at` holds the times of its verified shares in
/// the window (any order), `eligible` the time and difficulty of each
/// payout-eligible provisional share.
pub fn count_policy_provisional_credit(
    sampled_at: &mut [SystemTime],
    eligible: &[(SystemTime, u64)],
    rule: CountPayoutRule,
) -> u64 {
    sampled_at.sort_unstable();
    let covered = eligible
        .iter()
        .filter(|(at, _)| crate::validation::sample_within(sampled_at, *at, rule.sample_radius))
        .fold(0u64, |sum, (_, difficulty)| sum.saturating_add(*difficulty));
    let need = rule.min_samples.max(1);
    let have = (sampled_at.len() as u64).min(need);
    ((covered as u128 * have as u128) / need as u128) as u64
}

#[derive(Debug, Clone, Copy, Default)]
struct AddressShareWeights {
    verified_shares: u64,
    verified_difficulty: u64,
    provisional_difficulty: u64,
}

#[derive(Debug, Clone)]
struct PayoutCandidate {
    destination: pool_common::destination::PayoutDestination,
    minimum: u64,
    balance: Balance,
    pending: PendingPayout,
}

impl PayoutCandidate {
    fn wallet_recipient(&self) -> WalletRecipient {
        WalletRecipient {
            address: self.destination.address.clone(),
            memo_hex: self
                .destination
                .memo
                .as_ref()
                .map(|memo| hex::encode(memo.as_bytes())),
            amount: self.pending.amount,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct RecentPayoutStats {
    median_batch_total: u64,
    p90_batch_total: u64,
    p50_recipient_count: usize,
    p90_recipient_count: usize,
    median_recipient_amount: u64,
    p90_recipient_amount: u64,
}

#[derive(Debug, Clone, Default)]
struct OutputInventory {
    spendable_count: usize,
    economical_output_count: usize,
    small_count: usize,
    medium_count: usize,
    large_count: usize,
    small_target_amount: u64,
    medium_target_amount: u64,
    large_target_amount: u64,
    small_target_count: usize,
    medium_target_count: usize,
    large_target_count: usize,
}

struct LiquidityRuntimeSnapshot<'a> {
    reserve_target_amount: u64,
    safe_spend_budget: u64,
    inventory: &'a OutputInventory,
    planned_batch_count: usize,
    planned_recipient_count: usize,
    rebalance_required: bool,
    rebalance_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecoveredWalletSend {
    txid: String,
    fee: u64,
    recipients: Vec<(String, u64)>,
}

#[derive(Debug)]
enum UnknownBroadcastRecovery {
    Broadcast(Vec<PendingPayout>),
    ResetForRetry,
    Unresolved,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SendDaemonCheck {
    Same,
    NotSame { recorded: String, current: String },
}

/// The daemon instance every member of a batch was sent through, if known
/// and consistent.
fn batch_send_daemon(entries: &[PendingPayout]) -> Option<String> {
    let first = entries.first()?.send_daemon.clone()?;
    entries
        .iter()
        .all(|entry| entry.send_daemon.as_deref() == Some(first.as_str()))
        .then_some(first)
}

#[derive(Debug, Clone)]
struct PlannedPayoutBatch {
    batch_id: String,
    idempotency_key: String,
    recipients: Vec<PayoutCandidate>,
    recipient_total: u64,
    inputs: Vec<WalletOutput>,
    locked_amount: u64,
    change_split: u32,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ShareReplayRecovery {
    pub attempted: bool,
    pub verified: u64,
    pub rejected: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileWindow {
    None,
    Start(u64),
    NeedsOlderBlocks(u64),
}

#[derive(Debug, Clone, Copy, Default)]
struct RecoveryPayoutReconciliationState {
    active: bool,
    after_payout_id: i64,
}

pub(crate) struct PayoutProcessor {
    cfg: Config,
    configured_address_network: Option<AddressNetwork>,
    store: Arc<PoolStore>,
    node: Arc<NodeClient>,
    runtime: RwLock<PayoutRuntimeSnapshot>,
    recovery_payout_reconciliation: RwLock<RecoveryPayoutReconciliationState>,
    task_metrics: Option<Arc<NamedTimedOperationTracker>>,
    /// Set while a payout pass runs, so a retiring Stratum can wait for it
    /// instead of exiting mid-send.
    tick_running: std::sync::atomic::AtomicBool,
    /// Pool block height → (daemon's differing hash, first seen), so a
    /// divergence only orphans once it persists.
    divergence_observations: parking_lot::Mutex<HashMap<u64, (String, Instant)>>,
    divergence_confirm_after: Duration,
}

impl PayoutProcessor {
    /// Test processor that orphans a diverged block as soon as it is seen.
    #[cfg(test)]
    pub(crate) fn new(cfg: Config, store: Arc<PoolStore>, node: Arc<NodeClient>) -> Arc<Self> {
        Self::new_with_divergence_confirm_after(cfg, store, node, Duration::ZERO)
    }

    #[cfg(test)]
    fn new_with_divergence_confirm_after(
        cfg: Config,
        store: Arc<PoolStore>,
        node: Arc<NodeClient>,
        divergence_confirm_after: Duration,
    ) -> Arc<Self> {
        let processor = Self::new_with_task_metrics(cfg, store, node, None);
        let mut processor = Arc::try_unwrap(processor)
            .unwrap_or_else(|_| unreachable!("freshly built processor is not shared"));
        processor.divergence_confirm_after = divergence_confirm_after;
        Arc::new(processor)
    }

    pub(crate) fn new_with_task_metrics(
        cfg: Config,
        store: Arc<PoolStore>,
        node: Arc<NodeClient>,
        task_metrics: Option<Arc<NamedTimedOperationTracker>>,
    ) -> Arc<Self> {
        let configured_address_network = match cfg.pool_fee_wallet_address_network() {
            Ok(network) => network,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "configured pool_fee_wallet_address is not a valid payout network anchor; falling back to daemon wallet validation"
                );
                None
            }
        };
        Arc::new(Self {
            cfg,
            configured_address_network,
            store,
            node,
            runtime: RwLock::new(PayoutRuntimeSnapshot::default()),
            recovery_payout_reconciliation: RwLock::new(
                RecoveryPayoutReconciliationState::default(),
            ),
            task_metrics,
            tick_running: std::sync::atomic::AtomicBool::new(false),
            divergence_observations: parking_lot::Mutex::new(HashMap::new()),
            divergence_confirm_after: DIVERGENCE_CONFIRM_AFTER,
        })
    }

    pub(crate) fn runtime_snapshot(&self) -> PayoutRuntimeSnapshot {
        self.runtime.read().clone()
    }

    /// Whether a payout pass is running right now.
    pub(crate) fn tick_running(&self) -> bool {
        self.tick_running.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Runs payout passes while `role` is primary; the first pass waits for
    /// it, and passes are skipped while another engine owns payouts.
    pub(crate) fn start(self: &Arc<Self>, role: Arc<EngineRole>) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let payout_interval = bounded_payout_interval(this.cfg.payout_interval_duration());
            let maintenance_interval = bounded_payout_maintenance_interval(payout_interval);
            role.wait_primary().await;
            let mut schedule = PayoutSchedule::new(Instant::now(), payout_interval);
            let startup_completed = {
                let this = Arc::clone(&this);
                let task_metrics = this.task_metrics.clone();
                let started_at = Instant::now();
                let startup = tokio::task::spawn_blocking(move || {
                    let _running = TickRunning::start(&this.tick_running);
                    this.recover_pending_payouts();
                    this.tick(true)
                })
                .await;
                record_payout_task_observation(
                    task_metrics.as_ref(),
                    "payout_startup",
                    started_at.elapsed(),
                    startup.is_err(),
                );
                startup.unwrap_or(false)
            };

            schedule.completed(
                Instant::now(),
                startup_completed,
                this.runtime.read().continuation_required,
            );
            let now = SystemTime::now();
            this.update_runtime_snapshot(
                payout_interval,
                maintenance_interval,
                now.checked_add(
                    schedule
                        .next_due()
                        .saturating_duration_since(Instant::now()),
                ),
                Some(now),
            );
            let mut ticker = tokio::time::interval(maintenance_interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                if !role.is_primary() {
                    continue;
                }
                let should_send = Instant::now() >= schedule.next_due();
                let worker = Arc::clone(&this);
                let started_at = Instant::now();
                let send_completed = tokio::task::spawn_blocking(move || {
                    let _running = TickRunning::start(&worker.tick_running);
                    worker.tick(should_send)
                })
                .await;
                let (send_completed, failed) = match send_completed {
                    Ok(value) => (value, false),
                    Err(err) => {
                        tracing::warn!(error = %err, "payout tick task join failed");
                        (false, true)
                    }
                };
                let now = SystemTime::now();
                if should_send {
                    schedule.completed(
                        Instant::now(),
                        send_completed,
                        this.runtime.read().continuation_required,
                    );
                }
                let next_send_due_at = now.checked_add(
                    schedule
                        .next_due()
                        .saturating_duration_since(Instant::now()),
                );
                this.update_runtime_snapshot(
                    payout_interval,
                    maintenance_interval,
                    next_send_due_at,
                    Some(now),
                );
                record_payout_task_observation(
                    this.task_metrics.as_ref(),
                    if should_send {
                        "payout_tick_send"
                    } else {
                        "payout_tick_maintenance"
                    },
                    started_at.elapsed(),
                    failed,
                );
            }
        });
    }

    fn update_runtime_snapshot(
        &self,
        payout_interval: Duration,
        maintenance_interval: Duration,
        next_sweep_at: Option<SystemTime>,
        last_tick_at: Option<SystemTime>,
    ) {
        let mut runtime = self.runtime.write();
        runtime.payout_interval_seconds = payout_interval.as_secs();
        runtime.maintenance_interval_seconds = maintenance_interval.as_secs();
        runtime.next_sweep_at = next_sweep_at;
        runtime.last_tick_at = last_tick_at;
    }

    /// One payout pass, serialized across processes by a Postgres advisory
    /// lock so a second payout process (or a daemon cutover in recoveryd)
    /// can never reconcile, freeze or send the same batches concurrently.
    fn tick(&self, send_payouts: bool) -> bool {
        match self
            .store
            .with_payout_sweep_lock(|| self.tick_locked(send_payouts))
        {
            Ok(Some(send_completed)) => send_completed,
            Ok(None) => {
                tracing::warn!(
                    "payout sweep lock is held by another session (second payout process or daemon cutover); skipping payout tick"
                );
                false
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to acquire payout sweep lock; skipping payout tick"
                );
                false
            }
        }
    }

    fn tick_locked(&self, send_payouts: bool) -> bool {
        self.reconcile_existing_orphaned_block_credits();

        let status = match self.node.get_status() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "cannot reach node for payouts");
                return false;
            }
        };
        if !daemon_ready_for_payouts(&status) {
            tracing::warn!(
                chain_height = status.chain_height,
                "daemon is syncing; skipping payout tick"
            );
            return false;
        }

        self.restore_canonical_orphans(&status);
        let recovery_detected = self.reconcile_chain_recovery(&status);
        if recovery_detected {
            self.activate_recovery_payout_reconciliation();
        }
        self.confirm_blocks();
        self.distribute_rewards();
        self.reconcile_pending_payouts();
        if recovery_detected || self.recovery_payout_reconciliation_active() {
            self.reconcile_completed_payouts_after_recovery();
        }
        if send_payouts {
            self.send_payouts();
        }
        send_payouts
    }

    fn activate_recovery_payout_reconciliation(&self) {
        let mut state = self.recovery_payout_reconciliation.write();
        if state.active {
            return;
        }
        state.active = true;
        state.after_payout_id = 0;
    }

    fn recovery_payout_reconciliation_active(&self) -> bool {
        self.recovery_payout_reconciliation.read().active
    }

    /// Un-orphans recent blocks the daemon shows as canonical again, e.g.
    /// after a daemon on another branch rejoined the main chain.
    fn restore_canonical_orphans(&self, status: &NodeStatus) {
        let from = status
            .chain_height
            .saturating_sub(CHAIN_RECOVERY_LOOKBACK_BLOCKS as u64);
        let orphaned = match self.store.get_orphaned_blocks_from_height(from) {
            Ok(blocks) => blocks,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load recent orphaned blocks");
                return;
            }
        };
        for block in orphaned {
            if block.height > status.chain_height {
                continue;
            }
            match self.node.get_block_by_height_optional(block.height) {
                Ok(Some(node_block)) if node_block.hash == block.hash => {}
                Ok(_) => continue,
                Err(err) => {
                    tracing::warn!(height = block.height, error = %err, "failed to check orphaned block");
                    return;
                }
            }
            match self
                .store
                .restore_canonical_orphaned_block(block.height, &block.hash)
            {
                Ok(true) => tracing::warn!(
                    height = block.height,
                    hash = %block.hash,
                    "orphaned block is canonical again; restored for confirmation and payout"
                ),
                Ok(false) => tracing::warn!(
                    height = block.height,
                    hash = %block.hash,
                    "orphaned block is canonical again but its credits were not fully reversed; needs manual reconciliation"
                ),
                Err(err) => {
                    tracing::warn!(height = block.height, error = %err, "failed to restore orphaned block")
                }
            }
        }
    }

    fn reconcile_chain_recovery(&self, status: &NodeStatus) -> bool {
        // A daemon below our newest found block is behind us (a lagging
        // standby, a restart still syncing), not evidence of a reorg.
        match self
            .store
            .get_latest_non_orphan_block_up_to(i64::MAX as u64)
        {
            Ok(Some(newest)) if newest.height > status.chain_height => {
                self.divergence_observations.lock().clear();
                return false;
            }
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(error = %err, "failed to load newest pool block");
                return false;
            }
        }
        let latest_block = match self
            .store
            .get_latest_non_orphan_block_up_to(status.chain_height)
        {
            Ok(block) => block,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load latest non-orphan pool block");
                return false;
            }
        };
        let Some(latest_block) = latest_block else {
            return false;
        };

        let reconcile_from = match self.find_reconcile_start_height(status.chain_height) {
            Ok(Some(height)) => height,
            Ok(None) => return false,
            Err(err) => {
                tracing::warn!(error = %err, "failed to locate block reconciliation start");
                return false;
            }
        };
        let blocks = match self.store.get_non_orphan_blocks_from_height(reconcile_from) {
            Ok(blocks) => blocks,
            Err(err) => {
                tracing::warn!(
                    start_height = reconcile_from,
                    error = %err,
                    "failed to load pool blocks for reconciliation"
                );
                return false;
            }
        };
        if blocks.is_empty() {
            return true;
        }

        let mut mismatched_blocks = Vec::<(DbBlock, String)>::new();
        for block in blocks {
            let node_block = match self.node.get_block_by_height_optional(block.height) {
                Ok(block) => block,
                Err(err) => {
                    tracing::warn!(
                        height = block.height,
                        error = %err,
                        "failed to fetch daemon block during reconciliation"
                    );
                    return true;
                }
            };
            let Some(node_block) = node_block else {
                return true;
            };
            if node_block.hash == block.hash {
                continue;
            }
            mismatched_blocks.push((block, node_block.hash));
        }

        let now = Instant::now();
        let mismatched_blocks = {
            let mut observations = self.divergence_observations.lock();
            observations.retain(|height, _| {
                mismatched_blocks
                    .iter()
                    .any(|(block, _)| block.height == *height)
            });
            mismatched_blocks
                .into_iter()
                .filter(|(block, daemon_hash)| {
                    let first_seen = match observations.get(&block.height) {
                        Some((hash, seen)) if hash == daemon_hash => *seen,
                        _ => {
                            observations.insert(block.height, (daemon_hash.clone(), now));
                            now
                        }
                    };
                    now.saturating_duration_since(first_seen) >= self.divergence_confirm_after
                })
                .collect::<Vec<_>>()
        };
        if mismatched_blocks.is_empty() {
            return !self.divergence_observations.lock().is_empty();
        }

        tracing::warn!(
            start_height = mismatched_blocks
                .first()
                .map(|(block, _)| block.height)
                .unwrap_or(reconcile_from),
            latest_height = latest_block.height,
            latest_pool_hash = %latest_block.hash,
            "detected daemon chain divergence window; reconciling pool blocks"
        );

        for (block, daemon_hash) in mismatched_blocks {
            match self
                .store
                .orphan_block_and_reverse_unpaid_credits(block.height)
            {
                Ok(result) => {
                    if !result.orphaned {
                        continue;
                    }
                    if result.manual_reconciliation_required {
                        tracing::warn!(
                            height = block.height,
                            pool_hash = %block.hash,
                            daemon_hash = %daemon_hash,
                            "marked block orphaned, but credited payouts require manual reconciliation"
                        );
                    } else {
                        tracing::info!(
                            height = block.height,
                            pool_hash = %block.hash,
                            daemon_hash = %daemon_hash,
                            reversed_credit_events = result.reversed_credit_events,
                            reversed_credit_amount = result.reversed_credit_amount,
                            reversed_fee_amount = result.reversed_fee_amount,
                            canceled_pending_payouts = result.canceled_pending_payouts,
                            "orphaned diverged block and reversed unpaid credits"
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        height = block.height,
                        error = %err,
                        "failed to orphan diverged block during reconciliation"
                    );
                    return true;
                }
            }
        }

        true
    }

    fn find_reconcile_start_height(&self, current_height: u64) -> anyhow::Result<Option<u64>> {
        let recent_blocks = self
            .store
            .get_recent_blocks_up_to(CHAIN_RECOVERY_LOOKBACK_BLOCKS, current_height)?;
        match self.find_reconcile_start_height_in_blocks(&recent_blocks)? {
            ReconcileWindow::None => return Ok(None),
            ReconcileWindow::Start(height) => return Ok(Some(height)),
            ReconcileWindow::NeedsOlderBlocks(_) => {}
        }

        let blocks = self.store.get_non_orphan_blocks_up_to(current_height)?;
        match self.find_reconcile_start_height_in_blocks(&blocks)? {
            ReconcileWindow::None => Ok(None),
            ReconcileWindow::Start(height) | ReconcileWindow::NeedsOlderBlocks(height) => {
                Ok(Some(height))
            }
        }
    }

    fn find_reconcile_start_height_in_blocks(
        &self,
        blocks: &[DbBlock],
    ) -> anyhow::Result<ReconcileWindow> {
        if blocks.is_empty() {
            return Ok(ReconcileWindow::None);
        }

        let mut first_mismatch = None;
        for block in blocks {
            if block.orphaned {
                continue;
            }
            let Some(node_block) = self.node.get_block_by_height_optional(block.height)? else {
                continue;
            };
            if node_block.hash == block.hash {
                if first_mismatch.is_some() {
                    return Ok(ReconcileWindow::Start(block.height.saturating_add(1)));
                }
                continue;
            }
            first_mismatch = Some(block.height);
        }

        Ok(match first_mismatch {
            Some(height) if blocks.len() >= CHAIN_RECOVERY_LOOKBACK_BLOCKS as usize => {
                ReconcileWindow::NeedsOlderBlocks(height)
            }
            Some(height) => ReconcileWindow::Start(height),
            None => ReconcileWindow::None,
        })
    }

    fn confirm_blocks(&self) {
        let blocks = match self.store.get_unconfirmed_blocks() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to read unconfirmed blocks");
                return;
            }
        };

        let current_height = self.node.chain_height();
        let configured_confirmations = self.cfg.blocks_before_payout.max(0) as u64;

        for mut block in blocks {
            if current_height < block.height {
                continue;
            }
            let required_confirmations = pool_common::faraday::required_coinbase_depth(
                block.height,
                configured_confirmations,
            );
            let depth = current_height.saturating_sub(block.height);

            let node_block = match self.node.get_block(&block.height.to_string()) {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(height = block.height, error = %err, "failed to verify block");
                    continue;
                }
            };

            if node_block.hash != block.hash {
                let grace = 6u64;
                if depth < required_confirmations + grace {
                    continue;
                }

                block.orphaned = true;
                if let Err(err) = self.store.update_block(&block) {
                    tracing::warn!(height = block.height, error = %err, "failed to mark orphan block");
                }
                continue;
            }

            let mut changed = false;
            if block.reward != node_block.reward {
                block.reward = node_block.reward;
                changed = true;
            }
            if depth >= required_confirmations && !block.confirmed {
                block.confirmed = true;
                changed = true;
            }
            if changed {
                if let Err(err) = self.store.update_block(&block) {
                    tracing::warn!(height = block.height, error = %err, "failed to update block confirmation state");
                }
            }
        }
    }

    fn distribute_rewards(&self) {
        let blocks = match self.store.get_unpaid_blocks() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to read unpaid blocks");
                return;
            }
        };

        for block in blocks {
            if block.reward == 0 {
                continue;
            }

            let fee = self.cfg.pool_fee(block.reward);
            let fee_record = if fee > 0 {
                match resolve_pool_fee_destination(&self.cfg, &block) {
                    Some(fee_address) => Some(PoolFeeRecord {
                        amount: fee,
                        fee_address,
                        timestamp: block.timestamp,
                    }),
                    None => {
                        tracing::error!(
                            height = block.height,
                            fee,
                            "pool fee is configured without a payout destination; refusing to mark block paid"
                        );
                        continue;
                    }
                }
            } else {
                None
            };
            let distributable = block
                .reward
                .saturating_sub(fee_record.as_ref().map(|record| record.amount).unwrap_or(0));

            let credits = if block.solo {
                solo_block_credits(&block, distributable)
            } else {
                self.build_pplns_credits(&block, distributable)
            };
            let credits = match credits {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(height = block.height, error = %err, "failed reward distribution");
                    continue;
                }
            };
            let mut credits_vec = Vec::with_capacity(credits.len());
            for (address, amount) in credits {
                if amount > 0 {
                    credits_vec.push((address, amount));
                }
            }

            let applied = match self.store.apply_block_credits_and_mark_paid_with_fee(
                block.height,
                &credits_vec,
                fee_record.as_ref(),
            ) {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(
                        height = block.height,
                        error = %err,
                        "failed reward distribution transaction"
                    );
                    continue;
                }
            };
            if !applied {
                continue;
            }
        }
    }

    fn build_pplns_credits(
        &self,
        block: &DbBlock,
        reward: u64,
    ) -> anyhow::Result<HashMap<String, u64>> {
        let now = SystemTime::now();
        let provisional_delay = self.cfg.provisional_share_delay_duration();
        let window_end = reward_window_end(self.store.as_ref(), block)?;
        let since = window_end
            .checked_sub(self.cfg.pplns_window_duration())
            .unwrap_or(UNIX_EPOCH);
        let shares = self.store.get_shares_between(since, window_end)?;

        let mut credits = HashMap::<String, u64>::new();
        if shares.is_empty() {
            add_credit(&mut credits, &block.finder, reward)?;
            return Ok(credits);
        }

        let mut shares = shares;
        let mut weight_result = self.weight_shares_for_payout(&shares)?;
        if weight_result.1 == 0 {
            let recovery = recover_share_window_by_replay(
                self.store.as_ref(),
                &mut shares,
                now,
                provisional_delay,
                true,
            )?;
            if recovery.attempted {
                tracing::info!(
                    height = block.height,
                    replay_verified = recovery.verified,
                    replay_rejected = recovery.rejected,
                    "replayed payout window shares before PPLNS allocation"
                );
                weight_result = self.weight_shares_for_payout(&shares)?;
            }
        }
        if weight_result.1 == 0 {
            anyhow::bail!(
                "block {} payout window has shares but no payout-eligible verified weight after replay",
                block.height
            );
        }
        let (weights, total_weight) = weight_result;

        self.allocate_weighted_credits(weights, total_weight, reward, &mut credits)?;
        Ok(credits)
    }

    fn weight_shares_for_payout(
        &self,
        shares: &[DbShare],
    ) -> anyhow::Result<(HashMap<String, u64>, u64)> {
        let now = SystemTime::now();
        let provisional_delay = self.cfg.provisional_share_delay_duration();
        let trust_policy = PayoutTrustPolicy::from_config(&self.cfg);
        let mut risk_cache = HashMap::<String, bool>::new();

        weight_shares(shares, now, provisional_delay, trust_policy, |address| {
            if let Some(risky) = risk_cache.get(address) {
                return Ok(*risky);
            }
            let risky = self
                .store
                .should_force_verify_address(address)
                .map(|(force_verify, _)| force_verify)
                .map_err(|err| {
                    anyhow::anyhow!(
                        "risk check failed during payout weighting for {address}: {err}"
                    )
                })?;
            risk_cache.insert(address.to_string(), risky);
            Ok(risky)
        })
    }

    fn allocate_weighted_credits(
        &self,
        weights: HashMap<String, u64>,
        total_weight: u64,
        amount: u64,
        credits: &mut HashMap<String, u64>,
    ) -> anyhow::Result<()> {
        let mut weighted = weights.into_iter().collect::<Vec<(String, u64)>>();
        weighted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut distributed = 0u64;
        for (address, weight) in weighted.iter() {
            let share = ((amount as u128) * (*weight as u128) / (total_weight as u128)) as u64;
            if share == 0 {
                continue;
            }
            add_credit(credits, address, share)?;
            distributed = distributed.saturating_add(share);
        }

        let remainder = amount.saturating_sub(distributed);
        if remainder > 0 {
            if let Some((address, _)) = weighted.first() {
                add_credit(credits, address, remainder)?;
            }
        }
        Ok(())
    }

    fn recover_pending_payouts(&self) {
        let pending = match self.store.get_pending_payouts() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to read pending payouts");
                return;
            }
        };

        let now = SystemTime::now();
        let mut warned_batches = HashSet::<String>::new();
        for entry in pending {
            let queued_age = now.duration_since(entry.initiated_at).unwrap_or_default();
            if has_stale_unknown_broadcast_outcome(&entry, now) {
                let send_age = pending_send_age(&entry, now);
                if let Some(batch_id) = entry
                    .batch_id
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                {
                    if warned_batches.insert(batch_id.to_string()) {
                        tracing::warn!(
                            batch_id = %batch_id,
                            queued_age_secs = queued_age.as_secs(),
                            send_age_secs = send_age.as_secs(),
                            "payout batch has unknown broadcast outcome on startup; leaving queued for reconciliation"
                        );
                    }
                } else {
                    tracing::warn!(
                        address = %entry.address,
                        amount = entry.amount,
                        queued_age_secs = queued_age.as_secs(),
                        send_age_secs = send_age.as_secs(),
                        "pending payout has unknown broadcast outcome on startup; leaving queued for reconciliation"
                    );
                }
                continue;
            }

            if queued_age > Duration::from_secs(60 * 60) {
                if entry.send_started_at.is_some() {
                    tracing::warn!(
                        address = %entry.address,
                        amount = entry.amount,
                        age_secs = queued_age.as_secs(),
                        "stale pending payout retained for idempotent retry"
                    );
                } else {
                    tracing::warn!(
                        address = %entry.address,
                        amount = entry.amount,
                        age_secs = queued_age.as_secs(),
                        "stale queued payout has not reached its first send attempt yet"
                    );
                }
            }
        }
    }

    fn reconcile_completed_payouts_after_recovery(&self) {
        let after_payout_id = {
            let state = self.recovery_payout_reconciliation.read();
            if !state.active {
                return;
            }
            state.after_payout_id
        };

        let tx_hashes = match self.store.get_active_payout_tx_hash_batch(
            after_payout_id,
            RECOVERY_PAYOUT_RECONCILIATION_BATCH_SIZE,
        ) {
            Ok(payouts) => payouts,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load completed payouts for recovery reconciliation");
                return;
            }
        };
        if tx_hashes.is_empty() {
            let mut state = self.recovery_payout_reconciliation.write();
            *state = RecoveryPayoutReconciliationState::default();
            return;
        }

        let mut last_scanned_payout_id = after_payout_id;
        for (payout_id, tx_hash) in &tx_hashes {
            last_scanned_payout_id = last_scanned_payout_id.max(*payout_id);
            let status = match self.node.get_tx_status_optional(tx_hash) {
                Ok(status) => status,
                Err(err) => {
                    tracing::warn!(
                        tx = %tx_hash,
                        error = %err,
                        "failed to reconcile completed payout against daemon"
                    );
                    continue;
                }
            };
            if status.as_ref().is_some_and(|status| {
                status.in_mempool || status.confirmations >= PAYOUT_CONFIRMATIONS_REQUIRED
            }) {
                continue;
            }
            if status.is_some() {
                continue;
            }

            match self
                .store
                .revert_completed_payout_tx(tx_hash, "missing from daemon chain after recovery")
            {
                Ok(result) => {
                    if result.manual_reconciliation_required {
                        tracing::warn!(
                            tx = %tx_hash,
                            "completed payout disappeared from the daemon chain but requires manual reconciliation"
                        );
                    } else if result.reverted_payout_rows > 0 {
                        tracing::warn!(
                            tx = %tx_hash,
                            reverted_payout_rows = result.reverted_payout_rows,
                            restored_pending_amount = result.restored_pending_amount,
                            dropped_orphaned_amount = result.dropped_orphaned_amount,
                            "reverted completed payout rows that disappeared from the daemon chain"
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        tx = %tx_hash,
                        error = %err,
                        "failed to revert completed payout missing from daemon chain"
                    );
                }
            }
        }

        let mut state = self.recovery_payout_reconciliation.write();
        if tx_hashes.len() < RECOVERY_PAYOUT_RECONCILIATION_BATCH_SIZE as usize {
            *state = RecoveryPayoutReconciliationState::default();
        } else {
            state.active = true;
            state.after_payout_id = last_scanned_payout_id;
        }
    }

    fn reconcile_existing_orphaned_block_credits(&self) {
        match self.store.reconcile_all_existing_orphaned_block_credits() {
            Ok(report) => {
                if report.blocks_scanned == 0 {
                    return;
                }
                if report.blocks_requiring_manual_reconciliation > 0 {
                    tracing::warn!(
                        blocks_scanned = report.blocks_scanned,
                        blocks_reconciled = report.blocks_reconciled,
                        blocks_requiring_manual_reconciliation =
                            report.blocks_requiring_manual_reconciliation,
                        reversed_credit_events = report.reversed_credit_events,
                        reversed_credit_amount = report.reversed_credit_amount,
                        reversed_fee_amount = report.reversed_fee_amount,
                        canceled_pending_payouts = report.canceled_pending_payouts,
                        "reconciled existing orphaned block credits with unresolved leftovers"
                    );
                } else {
                    tracing::info!(
                        blocks_scanned = report.blocks_scanned,
                        blocks_reconciled = report.blocks_reconciled,
                        reversed_credit_events = report.reversed_credit_events,
                        reversed_credit_amount = report.reversed_credit_amount,
                        reversed_fee_amount = report.reversed_fee_amount,
                        canceled_pending_payouts = report.canceled_pending_payouts,
                        "reconciled existing orphaned block credits"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    error_chain = %format!("{err:#}"),
                    "failed reconciling existing orphaned block credits"
                );
            }
        }
    }

    fn send_payouts(&self) {
        let sweep_started = Instant::now();
        {
            let mut runtime = self.runtime.write();
            runtime.continuation_required = false;
            runtime.queued_recipient_count = 0;
        }
        if !self.cfg.payouts_enabled {
            tracing::warn!("payouts are disabled by config; skipping payout tick");
            return;
        }
        let pause_file = self.cfg.payout_pause_file.trim();
        if !pause_file.is_empty() && Path::new(pause_file).exists() {
            tracing::warn!(path = pause_file, "payouts paused by marker file");
            return;
        }
        if !self.ensure_wallet_ready() {
            self.runtime.write().continuation_required = true;
            return;
        }
        let reconciliation_blockers = match self.store.live_reconciliation_blockers() {
            Ok(blockers) => blockers,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to load live reconciliation blockers; skipping payout tick"
                );
                return;
            }
        };
        let missing_completed_payouts = if reconciliation_blockers.unresolved_completed_payout_rows
            > 0
        {
            let rows = match self.store.list_unreconciled_completed_payout_rows() {
                Ok(rows) => rows,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed to load unreconciled completed payouts; skipping payout tick"
                    );
                    return;
                }
            };
            match summarize_missing_completed_payout_rows(&rows, |tx_hash| {
                self.node.get_tx_status_optional(tx_hash)
            }) {
                Ok(summary) => summary,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed to verify unreconciled completed payouts against daemon; skipping payout tick"
                    );
                    return;
                }
            }
        } else {
            MissingCompletedPayoutSummary::default()
        };
        if reconciliation_blockers.orphaned_block_issue_count > 0
            || missing_completed_payouts.row_count > 0
        {
            tracing::warn!(
                orphaned_block_issue_count = reconciliation_blockers.orphaned_block_issue_count,
                orphaned_unpaid_amount = reconciliation_blockers.orphaned_unpaid_amount,
                unresolved_completed_payout_issue_count = missing_completed_payouts.issue_count,
                unresolved_completed_payout_rows = missing_completed_payouts.row_count,
                "payouts blocked by unresolved live reconciliation issues"
            );
            return;
        }

        let now = SystemTime::now();
        let payout_interval = bounded_payout_interval(self.cfg.payout_interval_duration());
        let min_amount = atomic_amount_from_coins(self.cfg.min_payout_amount);
        let max_recipients_per_tick = if self.cfg.payout_max_recipients_per_tick <= 0 {
            usize::MAX
        } else {
            self.cfg.payout_max_recipients_per_tick as usize
        };
        let max_total_per_tick = {
            let value = atomic_amount_from_coins(self.cfg.payout_max_total_per_tick);
            if value == 0 {
                u64::MAX
            } else {
                value
            }
        };
        // No single payout may exceed a full sweep's budget, even when
        // the operator leaves the per-recipient cap unset.
        let max_per_recipient = match atomic_amount_from_coins(self.cfg.payout_max_per_recipient) {
            0 => max_total_per_tick,
            cap => cap.min(max_total_per_tick),
        };
        let expected_address_network = self.expected_payout_address_network();
        let balances = match self.store.get_all_balances() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to list balances");
                return;
            }
        };
        // Minimums miners chose on My Stats; never below the account's own
        // minimum (the higher memo minimum for exchange accounts).
        let chosen_minimums = match self.store.miner_min_payouts() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load miner payout minimums");
                return;
            }
        };
        let mut candidates = Vec::with_capacity(balances.len());
        let mut blocked = BTreeMap::<String, BlockedBalances>::new();

        for bal in balances {
            let destination = match self.store.payout_destination(&bal.address) {
                Ok(destination) => destination,
                Err(err) => {
                    blocked
                        .entry("unresolved_destination".into())
                        .or_default()
                        .record(bal.pending);
                    tracing::warn!(account = %bal.address, error = %err, "cannot resolve payout destination");
                    continue;
                }
            };
            // Shared address balances earned without a memo need operator reconciliation.
            if destination.memo.is_none() && self.cfg.requires_payout_memo(&destination.address) {
                blocked
                    .entry("missing_memo".into())
                    .or_default()
                    .record(bal.pending);
                continue;
            }
            let account_minimum = crate::miner_settings::effective_min_payout(
                atomic_amount_from_coins(self.cfg.payout_minimum(&bal.address)),
                chosen_minimums.get(&bal.address).copied(),
            );
            let existing_pending = match self.store.get_pending_payout(&bal.address) {
                Ok(v) => v,
                Err(err) => {
                    tracing::warn!(address = %bal.address, error = %err, "failed pending payout query");
                    continue;
                }
            };

            if let Err(reason) =
                validate_miner_address_for_network(&destination.address, expected_address_network)
            {
                blocked
                    .entry("invalid_address".into())
                    .or_default()
                    .record(bal.pending);
                // Preserve in-flight sends for reconciliation.
                if existing_pending
                    .is_some_and(|p| p.send_started_at.is_none() && p.tx_hash.is_none())
                {
                    if let Err(err) = self.store.cancel_pending_payout(&bal.address) {
                        tracing::warn!(
                            address = %bal.address,
                            error = %err,
                            "failed to drop pending payout for invalid address"
                        );
                    } else {
                        tracing::warn!(
                            address = %bal.address,
                            reason = %reason,
                            "dropped pending payout for invalid address; skipping payout retries"
                        );
                    }
                }
                continue;
            }

            let desired_pending_amount = bal.pending.min(max_per_recipient);

            let pending = match existing_pending {
                Some(v) if v.send_started_at.is_some() || v.tx_hash.is_some() => continue,
                refreshable_pending => {
                    if desired_pending_amount < account_minimum.max(1) {
                        if bal.pending >= account_minimum && max_per_recipient < account_minimum {
                            blocked
                                .entry("minimum_above_cap".into())
                                .or_default()
                                .record(bal.pending);
                        }
                        if refreshable_pending.is_some() {
                            if let Err(err) = self.store.cancel_pending_payout(&bal.address) {
                                tracing::warn!(
                                    address = %bal.address,
                                    error = %err,
                                    "failed to drop refreshable pending payout below threshold"
                                );
                            }
                        }
                        continue;
                    }
                    if let Err(err) = self
                        .store
                        .create_pending_payout(&bal.address, desired_pending_amount)
                    {
                        tracing::warn!(address = %bal.address, error = %err, "failed to queue pending payout");
                        continue;
                    }
                    match self.store.get_pending_payout(&bal.address) {
                        Ok(Some(v)) => v,
                        Ok(None) => continue,
                        Err(err) => {
                            tracing::warn!(
                                address = %bal.address,
                                error = %err,
                                "failed to reload pending payout after refresh"
                            );
                            continue;
                        }
                    }
                }
            };

            let pending_amount = pending.amount;
            if pending_amount == 0 {
                continue;
            }

            candidates.push(PayoutCandidate {
                minimum: account_minimum.max(1),
                destination,
                balance: bal,
                pending,
            });
        }

        sort_payout_candidates(&mut candidates, now, PAYOUT_WAIT_PRIORITY_THRESHOLD);

        let mut queued = candidates
            .into_iter()
            .filter(|candidate| {
                candidate.pending.tx_hash.is_none() && candidate.pending.send_started_at.is_none()
            })
            .collect::<Vec<_>>();

        {
            let mut runtime = self.runtime.write();
            // Publish one complete scan, retaining the previous result
            // while paused or if the wallet or balance lookup failed.
            runtime.blocked_address_count = blocked.values().map(|b| b.count).sum();
            runtime.blocked_address_amount = blocked
                .values()
                .fold(0u64, |sum, b| sum.saturating_add(b.amount));
            runtime.blocked_by_reason = blocked;
            runtime.queued_recipient_count = queued.len();
            runtime.continuation_required = !queued.is_empty();
        }
        let wallet_balance = match self.node.get_wallet_balance() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed wallet balance check");
                return;
            }
        };
        let wallet_outputs = match self.node.get_wallet_outputs() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed wallet outputs check");
                return;
            }
        };
        let recent_stats = self.load_recent_payout_stats();
        let mut spendable_outputs = wallet_outputs
            .outputs
            .into_iter()
            .filter(|output| output.status.eq_ignore_ascii_case("unspent"))
            .collect::<Vec<_>>();
        let mut inventory = build_output_inventory(&spendable_outputs, min_amount, &recent_stats);
        let min_reserve_floor = min_amount
            .saturating_mul(4)
            .max(inventory.medium_target_amount)
            .max(MIN_PAYOUT_FEE_BUFFER.saturating_mul(16));
        let reserve_target = recent_stats
            .median_batch_total
            .max(min_reserve_floor)
            .max(recent_stats.p90_recipient_amount);
        let oldest_age = queued
            .first()
            .map(|candidate| payout_wait_age(&candidate.pending, now))
            .unwrap_or_default();
        let initial_spendable = sum_output_amounts(&spendable_outputs);
        let mut safe_spend_budget = compute_safe_spend_budget(
            initial_spendable,
            reserve_target,
            oldest_age,
            payout_interval,
        );
        let mut planned_batch_count = 0usize;
        let mut planned_recipient_count = 0usize;
        let mut rebalance_active = false;
        let rebalance_required = !inventory_is_healthy(&inventory);
        self.update_liquidity_runtime_snapshot(LiquidityRuntimeSnapshot {
            reserve_target_amount: reserve_target,
            safe_spend_budget,
            inventory: &inventory,
            planned_batch_count,
            planned_recipient_count,
            rebalance_required,
            rebalance_active,
        });

        if queued.is_empty() {
            if rebalance_required {
                rebalance_active = self.maybe_rebalance_outputs(
                    &wallet_balance,
                    &spendable_outputs,
                    &inventory,
                    reserve_target,
                );
            }
            self.update_liquidity_runtime_snapshot(LiquidityRuntimeSnapshot {
                reserve_target_amount: reserve_target,
                safe_spend_budget,
                inventory: &inventory,
                planned_batch_count,
                planned_recipient_count,
                rebalance_required,
                rebalance_active,
            });
            return;
        }

        let target_recipients_per_tx = recent_stats
            .p90_recipient_count
            .max(DEFAULT_TARGET_RECIPIENTS_PER_TX)
            .clamp(8, MAX_RECIPIENTS_PER_TX)
            .min(max_recipients_per_tick.max(1));
        let target_recipients = target_recipients_per_tx.max(1);
        let max_txs_per_sweep = (max_recipients_per_tick
            .max(1)
            .saturating_add(target_recipients - 1)
            / target_recipients)
            .clamp(1, MAX_TXS_PER_SWEEP);
        let mut sent_recipients = 0usize;
        let mut sent_total = 0u64;
        let mut sent_txs = 0usize;
        let mut liquidity_backoff_budget = None::<u64>;
        let mut last_wallet_send_attempt = None::<Instant>;
        let mut send_outcome_unknown = false;
        let mut deferred_recipients = 0usize;
        let mut operator_cap_reached = false;

        while !queued.is_empty()
            && sent_txs < max_txs_per_sweep
            && sent_recipients < max_recipients_per_tick
            && sent_total < max_total_per_tick
            && sweep_started.elapsed() < MAX_PAYOUT_SWEEP_DURATION
        {
            let remaining_recipient_cap = max_recipients_per_tick.saturating_sub(sent_recipients);
            if remaining_recipient_cap == 0 || spendable_outputs.is_empty() {
                break;
            }

            // Preserve the queue order across sweeps. If the remainder
            // cannot cover the head, try the oldest payout that fits.
            let total_cap = max_total_per_tick.saturating_sub(sent_total);
            if queued[0].pending.amount > total_cap {
                let Some(index) = queued.iter().position(|c| c.pending.amount <= total_cap) else {
                    operator_cap_reached = true;
                    break;
                };
                queued[..=index].rotate_right(1);
            }

            let current_spendable = sum_output_amounts(&spendable_outputs);
            let oldest_age = payout_wait_age(&queued[0].pending, now);
            safe_spend_budget = compute_safe_spend_budget(
                current_spendable,
                reserve_target,
                oldest_age,
                payout_interval,
            );
            if let Some(backoff_budget) = liquidity_backoff_budget {
                safe_spend_budget = safe_spend_budget.min(backoff_budget);
            }
            if safe_spend_budget <= MIN_PAYOUT_FEE_BUFFER {
                break;
            }

            let mut batch_candidates = queued
                .iter()
                .take(target_recipients_per_tx.min(remaining_recipient_cap))
                .cloned()
                .collect::<Vec<_>>();
            while total_cap != u64::MAX
                && batch_candidates.iter().fold(0u64, |acc, candidate| {
                    acc.saturating_add(candidate.pending.amount)
                }) > total_cap
            {
                if batch_candidates.pop().is_none() {
                    break;
                }
            }
            if batch_candidates.is_empty() {
                operator_cap_reached = true;
                break;
            }

            let plan = loop {
                let queue_light = queued.len() <= (target_recipients_per_tx.max(2) / 2);
                match self.plan_payout_batch(
                    &batch_candidates,
                    &spendable_outputs,
                    &inventory,
                    safe_spend_budget,
                    queue_light,
                ) {
                    Some(plan) => break Some(plan),
                    None if batch_candidates.len() > 1 => {
                        batch_candidates.pop();
                    }
                    None => {
                        let Some(candidate) = batch_candidates.first().cloned() else {
                            break None;
                        };
                        if let Some(resized) = self.try_reduce_pending_candidate_for_liquidity(
                            &candidate,
                            &spendable_outputs,
                            &inventory,
                            safe_spend_budget,
                            min_amount,
                            queue_light,
                        ) {
                            if let Some(front) = queued.first_mut() {
                                *front = resized.clone();
                            }
                            batch_candidates = vec![resized];
                            continue;
                        }
                        tracing::warn!(
                            address = %candidate.balance.address,
                            amount = candidate.pending.amount,
                            "payout batch planning failed for oldest queued payout; skipping it this tick"
                        );
                        queued.remove(0);
                        deferred_recipients += 1;
                        break None;
                    }
                }
            };
            let Some(plan) = plan else {
                continue;
            };

            planned_batch_count = planned_batch_count.saturating_add(1);
            planned_recipient_count = planned_recipient_count.saturating_add(plan.recipients.len());

            let members = plan
                .recipients
                .iter()
                .map(|candidate| (candidate.balance.address.clone(), candidate.pending.amount))
                .collect::<Vec<_>>();
            // Record which daemon instance receives this send: idempotency
            // status, send history and the journal only exist on that daemon.
            let send_daemon = self.node.daemon_instance_identity();
            if let Err(err) = self.store.mark_pending_payouts_send_started_batch(
                &members,
                &plan.batch_id,
                send_daemon.as_deref(),
            ) {
                tracing::warn!(
                    batch_id = %plan.batch_id,
                    error = %err,
                    "failed to freeze payout batch before send"
                );
                break;
            }

            if let Some(last_attempt) = last_wallet_send_attempt {
                let elapsed = last_attempt.elapsed();
                if elapsed < MIN_WALLET_SEND_SPACING {
                    std::thread::sleep(MIN_WALLET_SEND_SPACING - elapsed);
                }
            }
            last_wallet_send_attempt = Some(Instant::now());

            let recipients = plan
                .recipients
                .iter()
                .map(PayoutCandidate::wallet_recipient)
                .collect::<Vec<_>>();
            let inputs = plan
                .inputs
                .iter()
                .map(WalletOutputRef::from)
                .collect::<Vec<_>>();

            let send_result = self.node.wallet_send_advanced(
                &recipients,
                &inputs,
                plan.change_split,
                &plan.idempotency_key,
                false,
            );
            self.forget_send_daemon_if_routing_changed(&plan.batch_id, send_daemon.as_deref());
            let sent = match send_result {
                Ok(sent) => sent,
                Err(err) => match classify_wallet_send_error(&err) {
                    WalletSendFailure::Permanent => {
                        for candidate in &plan.recipients {
                            if let Err(cancel_err) =
                                self.store.cancel_pending_payout(&candidate.balance.address)
                            {
                                tracing::warn!(
                                    address = %candidate.balance.address,
                                    error = %cancel_err,
                                    "wallet send failed permanently and pending payout cancel failed"
                                );
                            }
                        }
                        tracing::warn!(
                            batch_id = %plan.batch_id,
                            recipients = plan.recipients.len(),
                            error = %err,
                            "wallet send failed permanently; dropped payout batch"
                        );
                        queued.drain(..plan.recipients.len());
                        continue;
                    }
                    WalletSendFailure::StaleInputs => {
                        // The daemon rejected this request, but the "spent" inputs
                        // may have been consumed by an earlier attempt for these same
                        // recipients whose outcome was never recorded. Never retry
                        // with alternate inputs until the wallet's send history shows
                        // no unrecorded send already paying this exact batch.
                        match self.find_prior_unrecorded_wallet_send_for_plan(&plan) {
                            Ok(None) => {}
                            Ok(Some(prior)) => {
                                let entries = plan
                                    .recipients
                                    .iter()
                                    .map(|candidate| candidate.pending.clone())
                                    .collect::<Vec<_>>();
                                match self.record_recovered_wallet_send(
                                    &plan.batch_id,
                                    &entries,
                                    &prior.txid,
                                    prior.fee,
                                ) {
                                    Ok(_) => tracing::warn!(
                                        batch_id = %plan.batch_id,
                                        tx = %prior.txid,
                                        recipients = plan.recipients.len(),
                                        error = %err,
                                        "wallet rejected payout inputs as spent by an earlier unrecorded send to the same recipients; adopted that send instead of retrying"
                                    ),
                                    Err(record_err) => tracing::error!(
                                        batch_id = %plan.batch_id,
                                        tx = %prior.txid,
                                        error = %record_err,
                                        "wallet rejected payout inputs as spent by an earlier unrecorded send to the same recipients and recording it failed; holding batch for operator reconciliation"
                                    ),
                                }
                                remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
                                queued.drain(..plan.recipients.len());
                                break;
                            }
                            Err(lookup_err) => {
                                tracing::warn!(
                                    batch_id = %plan.batch_id,
                                    recipients = plan.recipients.len(),
                                    error = %err,
                                    lookup_error = %lookup_err,
                                    "wallet rejected stale payout inputs and send history could not rule out an earlier payment; holding batch for idempotent reconciliation"
                                );
                                send_outcome_unknown = true;
                                remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
                                queued.drain(..plan.recipients.len());
                                break;
                            }
                        }
                        if let Err(reset_err) = self
                            .store
                            .reset_pending_payout_batch_send_state(&plan.batch_id)
                        {
                            tracing::warn!(
                                batch_id = %plan.batch_id,
                                error = %reset_err,
                                "wallet stale-input retry could not reset payout batch"
                            );
                            send_outcome_unknown = true;
                            queued.drain(..plan.recipients.len());
                            break;
                        }
                        remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
                        inventory =
                            build_output_inventory(&spendable_outputs, min_amount, &recent_stats);
                        tracing::info!(
                            batch_id = %plan.batch_id,
                            recipients = plan.recipients.len(),
                            recipient_total = plan.recipient_total,
                            rejected_inputs = plan.inputs.len(),
                            error = %err,
                            "wallet rejected stale payout inputs; retrying with alternate inputs"
                        );
                        continue;
                    }
                    WalletSendFailure::NotProcessed => {
                        if let Err(reset_err) = self
                            .store
                            .reset_pending_payout_batch_send_state(&plan.batch_id)
                        {
                            tracing::warn!(
                                batch_id = %plan.batch_id,
                                error = %reset_err,
                                "wallet send retry could not reset payout batch"
                            );
                            send_outcome_unknown = true;
                        }
                        tracing::info!(
                            batch_id = %plan.batch_id,
                            recipients = plan.recipients.len(),
                            recipient_total = plan.recipient_total,
                            error = %err,
                            "wallet send was not processed by the daemon; deferring payout batch retry until next tick"
                        );
                        break;
                    }
                    WalletSendFailure::Liquidity => {
                        if let Err(reset_err) = self
                            .store
                            .reset_pending_payout_batch_send_state(&plan.batch_id)
                        {
                            tracing::warn!(
                                batch_id = %plan.batch_id,
                                error = %reset_err,
                                "wallet liquidity failure could not reset payout batch"
                            );
                            send_outcome_unknown = true;
                            queued.drain(..plan.recipients.len());
                            break;
                        }
                        let next_backoff_budget = plan.locked_amount.saturating_sub(1);
                        if next_backoff_budget > 0 {
                            liquidity_backoff_budget = Some(
                                liquidity_backoff_budget
                                    .map(|existing| existing.min(next_backoff_budget))
                                    .unwrap_or(next_backoff_budget),
                            );
                        }
                        tracing::info!(
                            batch_id = %plan.batch_id,
                            locked_amount = plan.locked_amount,
                            recipient_total = plan.recipient_total,
                            retry_budget = liquidity_backoff_budget.unwrap_or_default(),
                            error = %err,
                            "wallet liquidity insufficient for planned batch; backing off to a smaller retry"
                        );
                        continue;
                    }
                    WalletSendFailure::Unknown => {
                        // The daemon may have broadcast this batch. Keep its batch id
                        // and idempotency key so reconciliation resolves it through
                        // the daemon's send status/history instead of paying again.
                        // Stop the sweep: the inputs may be spent and the daemon may
                        // be wedged, so further sends this tick are unsafe.
                        tracing::warn!(
                            batch_id = %plan.batch_id,
                            idempotency_key = %plan.idempotency_key,
                            recipients = plan.recipients.len(),
                            error = %err,
                            "advanced wallet send outcome unknown; retaining idempotent retry state and stopping this payout sweep"
                        );
                        send_outcome_unknown = true;
                        remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
                        queued.drain(..plan.recipients.len());
                        break;
                    }
                },
            };

            let fee_members = allocate_batch_fees(&plan.recipients, sent.fee);
            if let Err(err) = self.store.record_pending_payout_batch_broadcast(
                &fee_members,
                &plan.batch_id,
                &sent.txid,
            ) {
                tracing::error!(
                    batch_id = %plan.batch_id,
                    tx = %sent.txid,
                    error = %err,
                    "critical payout batch broadcast persistence failure"
                );
                send_outcome_unknown = true;
                remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
                queued.drain(..plan.recipients.len());
                break;
            }

            sent_txs = sent_txs.saturating_add(1);
            sent_recipients = sent_recipients.saturating_add(plan.recipients.len());
            sent_total = sent_total.saturating_add(plan.recipient_total);
            liquidity_backoff_budget = None;
            remove_spent_outputs(&mut spendable_outputs, &plan.inputs);
            inventory = build_output_inventory(&spendable_outputs, min_amount, &recent_stats);

            tracing::info!(
                batch_id = %plan.batch_id,
                recipients = plan.recipients.len(),
                amount = plan.recipient_total,
                fee = sent.fee,
                change_split = plan.change_split,
                locked_amount = plan.locked_amount,
                tx = %sent.txid,
                idempotency_key = %plan.idempotency_key,
                "payout batch broadcast"
            );
            queued.drain(..plan.recipients.len());
        }

        {
            let mut runtime = self.runtime.write();
            runtime.queued_recipient_count = queued.len() + deferred_recipients;
            // Operator amount/recipient caps apply to the regular cadence. Only
            // continue work stopped by time, internal capacity, or retryable failures.
            runtime.continuation_required = runtime.queued_recipient_count > 0
                && !operator_cap_reached
                && !send_outcome_unknown
                && sent_recipients < max_recipients_per_tick
                && sent_total < max_total_per_tick;
        }
        if queued.is_empty()
            && deferred_recipients == 0
            && !send_outcome_unknown
            && !inventory_is_healthy(&inventory)
        {
            rebalance_active = self.maybe_rebalance_outputs(
                &wallet_balance,
                &spendable_outputs,
                &inventory,
                reserve_target,
            );
        }

        safe_spend_budget = compute_safe_spend_budget(
            sum_output_amounts(&spendable_outputs),
            reserve_target,
            oldest_age,
            payout_interval,
        );
        self.update_liquidity_runtime_snapshot(LiquidityRuntimeSnapshot {
            reserve_target_amount: reserve_target,
            safe_spend_budget,
            inventory: &inventory,
            planned_batch_count,
            planned_recipient_count,
            rebalance_required: !inventory_is_healthy(&inventory),
            rebalance_active,
        });
    }

    fn reconcile_pending_payouts(&self) {
        let pending = match self.store.get_pending_payouts() {
            Ok(v) => v,
            Err(err) => {
                tracing::warn!(error = %err, "failed to read pending payouts for reconciliation");
                return;
            }
        };

        let pending_by_batch = pending
            .iter()
            .filter_map(|entry| {
                entry
                    .batch_id
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .map(|batch_id| (batch_id.to_string(), entry.clone()))
            })
            .fold(
                HashMap::<String, Vec<PendingPayout>>::new(),
                |mut batches, (batch_id, entry)| {
                    batches.entry(batch_id).or_default().push(entry);
                    batches
                },
            );

        let now = SystemTime::now();
        let mut grouped = HashMap::<String, Vec<PendingPayout>>::new();
        let mut warned_batches = HashSet::<String>::new();
        for entry in pending {
            if let Some(tx_hash) = entry
                .tx_hash
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                if let Some(batch_id) = entry
                    .batch_id
                    .clone()
                    .filter(|value| !value.trim().is_empty())
                {
                    grouped.entry(batch_id).or_default().push(entry);
                } else {
                    tracing::warn!(
                        address = %entry.address,
                        tx = %tx_hash,
                        "broadcast pending payout is missing batch_id; leaving queued for reconciliation"
                    );
                }
                continue;
            }

            if !has_stale_unknown_broadcast_outcome(&entry, now) {
                continue;
            }

            let send_age = pending_send_age(&entry, now);
            if let Some(batch_id) = entry
                .batch_id
                .as_deref()
                .filter(|value| !value.trim().is_empty())
            {
                if warned_batches.insert(batch_id.to_string()) {
                    if let Some(batch_entries) = pending_by_batch.get(batch_id) {
                        match self
                            .recover_pending_batch_from_daemon_idempotency(batch_id, batch_entries)
                        {
                            Ok(UnknownBroadcastRecovery::Broadcast(recorded)) => {
                                tracing::info!(
                                    batch_id = %batch_id,
                                    recipients = recorded.len(),
                                    send_age_secs = send_age.as_secs(),
                                    "recovered unknown payout batch from daemon send history"
                                );
                                grouped.insert(batch_id.to_string(), recorded);
                                continue;
                            }
                            Ok(UnknownBroadcastRecovery::ResetForRetry) => {
                                tracing::warn!(
                                    batch_id = %batch_id,
                                    send_age_secs = send_age.as_secs(),
                                    "reset stale unknown payout batch for retry after daemon recovery check"
                                );
                                continue;
                            }
                            Ok(UnknownBroadcastRecovery::Unresolved) => {}
                            Err(err) => {
                                tracing::warn!(
                                    batch_id = %batch_id,
                                    send_age_secs = send_age.as_secs(),
                                    error = %err,
                                    "failed recovering unknown payout batch from daemon idempotency journal"
                                );
                            }
                        }
                    }
                    tracing::warn!(
                        batch_id = %batch_id,
                        send_age_secs = send_age.as_secs(),
                        "stale pre-broadcast payout batch has unknown broadcast outcome; leaving queued for reconciliation"
                    );
                }
            } else {
                tracing::warn!(
                    address = %entry.address,
                    amount = entry.amount,
                    send_age_secs = send_age.as_secs(),
                    "stale pre-broadcast pending payout has unknown broadcast outcome; leaving queued for reconciliation"
                );
            }
        }

        for (batch_id, entries) in grouped {
            if let Err(err) = self.reconcile_pending_batch(&entries) {
                tracing::warn!(
                    batch_id = %batch_id,
                    error = %err,
                    "failed to reconcile pending payout batch"
                );
            }
        }
    }

    /// If the daemon routing changed while a send was in flight we cannot
    /// tell which instance received it, so drop the recorded instance; the
    /// batch is then only resolved by positive evidence or an operator.
    fn forget_send_daemon_if_routing_changed(&self, batch_id: &str, send_daemon: Option<&str>) {
        let after = self.node.daemon_instance_identity();
        if after.as_deref() == send_daemon {
            return;
        }
        tracing::warn!(
            batch_id = %batch_id,
            before = send_daemon.unwrap_or("unknown"),
            after = after.as_deref().unwrap_or("unknown"),
            "daemon routing changed during a payout send; batch recovery will require positive evidence"
        );
        if let Err(err) = self.store.clear_pending_payout_batch_send_daemon(batch_id) {
            tracing::warn!(
                batch_id = %batch_id,
                error = %err,
                "failed to clear send daemon after a routing change during payout send"
            );
        }
    }

    /// Whether negative evidence about this batch ("not found", "no such tx")
    /// comes from the same daemon instance that received its send.
    fn batch_send_daemon_check(&self, entries: &[PendingPayout]) -> SendDaemonCheck {
        let recorded = batch_send_daemon(entries);
        let current = self.node.daemon_instance_identity();
        match (recorded, current) {
            (Some(recorded), Some(current)) if recorded == current => SendDaemonCheck::Same,
            (recorded, current) => SendDaemonCheck::NotSame {
                recorded: recorded.unwrap_or_else(|| "unknown".to_string()),
                current: current.unwrap_or_else(|| "unknown".to_string()),
            },
        }
    }

    fn recover_pending_batch_from_daemon_idempotency(
        &self,
        batch_id: &str,
        entries: &[PendingPayout],
    ) -> anyhow::Result<UnknownBroadcastRecovery> {
        let idempotency_key = payout_batch_idempotency_key(batch_id);
        match self.node.get_wallet_send_advanced_status(&idempotency_key) {
            Ok(status) => match status.state.as_str() {
                "completed" => {
                    let Some(result) = status.result else {
                        anyhow::bail!("daemon send status completed without result payload");
                    };
                    let txid = result.txid.trim();
                    if txid.is_empty() {
                        anyhow::bail!("daemon send status completed without txid");
                    }
                    return self
                        .record_recovered_wallet_send(batch_id, entries, txid, result.fee)
                        .map(UnknownBroadcastRecovery::Broadcast);
                }
                "failed" => {
                    self.store.reset_pending_payout_batch_send_state(batch_id)?;
                    tracing::warn!(
                        batch_id = %batch_id,
                        original_status = status.original_status,
                        error = %status.error,
                        "daemon reported terminal payout send failure; reset batch for retry"
                    );
                    return Ok(UnknownBroadcastRecovery::ResetForRetry);
                }
                "accepted" | "in_progress" | "not_found" => {
                    let matching_send = match self
                        .find_matching_wallet_send_for_pending_batch(entries)
                    {
                        Ok(send) => send,
                        Err(err) if is_http_status(&err, 404) => {
                            tracing::warn!(
                                batch_id = %batch_id,
                                state = %status.state,
                                error = %err,
                                "daemon send history endpoint unavailable; falling back to local idempotency journal"
                            );
                            return self.recover_pending_batch_from_local_daemon_idempotency(
                                batch_id, entries,
                            );
                        }
                        Err(err) => return Err(err),
                    };
                    if let Some(send) = matching_send {
                        return self
                            .record_recovered_wallet_send(batch_id, entries, &send.txid, send.fee)
                            .map(UnknownBroadcastRecovery::Broadcast);
                    }
                    if status.state != "not_found" {
                        // The daemon accepted this key (and may have broadcast) but
                        // never recorded an outcome, e.g. it restarted mid-send.
                        tracing::warn!(
                            batch_id = %batch_id,
                            state = %status.state,
                            "daemon accepted the payout send but reports no outcome and no matching wallet send; holding batch for operator reconciliation"
                        );
                        return Ok(UnknownBroadcastRecovery::Unresolved);
                    }
                    match self.batch_send_daemon_check(entries) {
                        SendDaemonCheck::Same => {
                            self.store.reset_pending_payout_batch_send_state(batch_id)?;
                            tracing::warn!(
                                batch_id = %batch_id,
                                state = %status.state,
                                "daemon that received the send has no record of it and no matching wallet send; reset batch for retry"
                            );
                            return Ok(UnknownBroadcastRecovery::ResetForRetry);
                        }
                        SendDaemonCheck::NotSame { recorded, current } => {
                            tracing::warn!(
                                batch_id = %batch_id,
                                send_daemon = %recorded,
                                current_daemon = %current,
                                "payout send was made via a different or unknown daemon instance, so its absence here proves nothing; checking that instance's journal, otherwise holding batch for operator reconciliation"
                            );
                            return self.recover_pending_batch_from_local_daemon_idempotency(
                                batch_id, entries,
                            );
                        }
                    }
                }
                other => {
                    tracing::warn!(
                        batch_id = %batch_id,
                        state = %other,
                        "unknown daemon send status state; falling back to local idempotency journal"
                    );
                }
            },
            Err(err) if is_http_status(&err, 404) => {
                tracing::warn!(
                    batch_id = %batch_id,
                    error = %err,
                    "daemon send status endpoint unavailable; falling back to local idempotency journal"
                );
            }
            Err(err) => return Err(err),
        }

        self.recover_pending_batch_from_local_daemon_idempotency(batch_id, entries)
    }

    fn recover_pending_batch_from_local_daemon_idempotency(
        &self,
        batch_id: &str,
        entries: &[PendingPayout],
    ) -> anyhow::Result<UnknownBroadcastRecovery> {
        // The journal lives in the data directory of the daemon that received
        // the send; fall back to the active daemon, then the configured dir.
        let daemon_data_dir = batch_send_daemon(entries)
            .or_else(|| self.node.daemon_instance_identity())
            .unwrap_or_else(|| {
                let configured = self.cfg.daemon_data_dir.trim();
                if configured.is_empty() {
                    "data".to_string()
                } else {
                    configured.to_string()
                }
            });
        let idempotency_path = PathBuf::from(daemon_data_dir).join("send-idempotency.json");
        let Some(recovered) = load_recovered_wallet_send_for_batch(&idempotency_path, batch_id)?
        else {
            return Ok(UnknownBroadcastRecovery::Unresolved);
        };
        validate_recovered_wallet_send_matches_pending(&recovered, entries)?;
        self.record_recovered_wallet_send(batch_id, entries, &recovered.txid, recovered.fee)
            .map(UnknownBroadcastRecovery::Broadcast)
    }

    fn record_recovered_wallet_send(
        &self,
        batch_id: &str,
        entries: &[PendingPayout],
        txid: &str,
        fee: u64,
    ) -> anyhow::Result<Vec<PendingPayout>> {
        let members = entries
            .iter()
            .zip(allocate_proportional_fees(
                entries.iter().map(|entry| entry.amount),
                fee,
            ))
            .map(|(entry, fee)| PendingPayoutBatchMember {
                address: entry.address.clone(),
                amount: entry.amount,
                fee,
            })
            .collect::<Vec<_>>();
        self.store
            .record_pending_payout_batch_broadcast(&members, batch_id, txid)
    }

    fn find_matching_wallet_send_for_pending_batch(
        &self,
        entries: &[PendingPayout],
    ) -> anyhow::Result<Option<WalletSendHistoryEntry>> {
        let (earliest_timestamp, latest_timestamp) = pending_batch_send_time_window(entries);
        self.find_unrecorded_wallet_send_matching(entries, earliest_timestamp, latest_timestamp)
    }

    /// Look for a wallet send that already paid exactly this planned batch at
    /// any point since its payouts were queued, ignoring sends the ledger
    /// already attributes to a payout.
    fn find_prior_unrecorded_wallet_send_for_plan(
        &self,
        plan: &PlannedPayoutBatch,
    ) -> anyhow::Result<Option<WalletSendHistoryEntry>> {
        let entries = plan
            .recipients
            .iter()
            .map(|candidate| candidate.pending.clone())
            .collect::<Vec<_>>();
        let (earliest_timestamp, latest_timestamp) = pending_batch_queue_time_window(&entries);
        self.find_unrecorded_wallet_send_matching(&entries, earliest_timestamp, latest_timestamp)
    }

    fn find_unrecorded_wallet_send_matching(
        &self,
        entries: &[PendingPayout],
        earliest_timestamp: i64,
        latest_timestamp: i64,
    ) -> anyhow::Result<Option<WalletSendHistoryEntry>> {
        let expected_total = pending_batch_total_amount(entries);
        let expected_recipients = pending_batch_recipient_signature(entries);
        if expected_total == 0 || expected_recipients.is_empty() {
            return Ok(None);
        }

        let mut offset = 0usize;
        loop {
            let page = self
                .node
                .get_wallet_sends(WALLET_SEND_HISTORY_PAGE_SIZE, offset)?;
            let page_len = page.sends.len();
            if page_len == 0 {
                return Ok(None);
            }

            let mut reached_older_than_attempt = false;
            for send in page.sends {
                if send.timestamp < earliest_timestamp {
                    reached_older_than_attempt = true;
                    break;
                }
                if wallet_send_matches_pending_batch(
                    &send,
                    expected_total,
                    &expected_recipients,
                    earliest_timestamp,
                    latest_timestamp,
                ) && !self.store.is_payout_tx_hash_recorded(send.txid.trim())?
                {
                    return Ok(Some(send));
                }
            }

            if reached_older_than_attempt {
                return Ok(None);
            }

            offset = offset.saturating_add(page_len);
            if offset >= page.total {
                return Ok(None);
            }
        }
    }

    fn reconcile_pending_batch(&self, entries: &[PendingPayout]) -> anyhow::Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        let Some(tx_hash) = first
            .tx_hash
            .as_deref()
            .filter(|value| !value.trim().is_empty())
        else {
            return Ok(());
        };
        let batch_id = first
            .batch_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("pending payout batch is missing batch_id"))?;
        let status = self.node.get_tx_status_optional(tx_hash)?;
        match status {
            Some(status) if status.in_mempool => Ok(()),
            Some(status) if status.confirmations >= PAYOUT_CONFIRMATIONS_REQUIRED => {
                self.store
                    .complete_pending_payout_batch(batch_id, tx_hash)?;
                let total_amount = entries
                    .iter()
                    .fold(0u64, |acc, entry| acc.saturating_add(entry.amount));
                let total_fee = entries.iter().fold(0u64, |acc, entry| {
                    acc.saturating_add(entry.fee.unwrap_or(0))
                });
                tracing::info!(
                    batch_id = %batch_id,
                    recipients = entries.len(),
                    amount = total_amount,
                    fee = total_fee,
                    tx = %tx_hash,
                    confirmations = status.confirmations,
                    "payout batch confirmed"
                );
                Ok(())
            }
            Some(_) => Ok(()),
            None => {
                let age = entries
                    .iter()
                    .filter_map(|pending| pending.sent_at.or(pending.send_started_at))
                    .filter_map(|sent_at| SystemTime::now().duration_since(sent_at).ok())
                    .max()
                    .unwrap_or_default();
                if age < PENDING_PAYOUT_RETRY_GRACE {
                    return Ok(());
                }
                if let SendDaemonCheck::NotSame { recorded, current } =
                    self.batch_send_daemon_check(entries)
                {
                    tracing::warn!(
                        batch_id = %batch_id,
                        tx = %tx_hash,
                        send_daemon = %recorded,
                        current_daemon = %current,
                        age_secs = age.as_secs(),
                        "broadcast payout batch is unknown to this daemon but was sent via a different or unknown instance; holding instead of resetting"
                    );
                    return Ok(());
                }
                self.store.reset_pending_payout_batch_send_state(batch_id)?;
                tracing::warn!(
                    batch_id = %batch_id,
                    recipients = entries.len(),
                    tx = %tx_hash,
                    age_secs = age.as_secs(),
                    "broadcast payout batch disappeared from mempool/chain; reset for retry"
                );
                Ok(())
            }
        }
    }

    fn update_liquidity_runtime_snapshot(&self, snapshot: LiquidityRuntimeSnapshot<'_>) {
        let mut runtime = self.runtime.write();
        runtime.reserve_target_amount = snapshot.reserve_target_amount;
        runtime.safe_spend_budget = snapshot.safe_spend_budget;
        runtime.spendable_output_count = snapshot.inventory.spendable_count;
        runtime.small_output_count = snapshot.inventory.small_count;
        runtime.medium_output_count = snapshot.inventory.medium_count;
        runtime.large_output_count = snapshot.inventory.large_count;
        runtime.planned_batch_count = snapshot.planned_batch_count;
        runtime.planned_recipient_count = snapshot.planned_recipient_count;
        runtime.rebalance_required = snapshot.rebalance_required;
        runtime.rebalance_active = snapshot.rebalance_active;
        runtime.inventory_health = inventory_health_label(snapshot.inventory).to_string();
    }

    fn load_recent_payout_stats(&self) -> RecentPayoutStats {
        let payouts = match self.store.get_recent_payout_batches(64) {
            Ok(payouts) => payouts,
            Err(err) => {
                tracing::warn!(error = %err, "failed to load recent payouts for adaptive planning");
                return RecentPayoutStats::default();
            }
        };
        derive_recent_payout_stats(&payouts)
    }

    fn plan_payout_batch(
        &self,
        candidates: &[PayoutCandidate],
        spendable_outputs: &[WalletOutput],
        inventory: &OutputInventory,
        safe_spend_budget: u64,
        queue_light: bool,
    ) -> Option<PlannedPayoutBatch> {
        plan_payout_batch_with_node(
            self.node.as_ref(),
            candidates,
            spendable_outputs,
            inventory,
            safe_spend_budget,
            queue_light,
        )
    }

    fn try_reduce_pending_candidate_for_liquidity(
        &self,
        candidate: &PayoutCandidate,
        spendable_outputs: &[WalletOutput],
        inventory: &OutputInventory,
        safe_spend_budget: u64,
        min_amount: u64,
        queue_light: bool,
    ) -> Option<PayoutCandidate> {
        if candidate.pending.send_started_at.is_some()
            || candidate.pending.amount <= min_amount.max(1)
            || safe_spend_budget <= MIN_PAYOUT_FEE_BUFFER
        {
            return None;
        }

        let best_amount = find_reduced_payout_amount_for_liquidity(
            self.node.as_ref(),
            candidate,
            spendable_outputs,
            inventory,
            safe_spend_budget,
            min_amount,
            queue_light,
        )?;
        if best_amount >= candidate.pending.amount {
            return None;
        }

        if let Err(err) = self
            .store
            .create_pending_payout(&candidate.balance.address, best_amount)
        {
            tracing::warn!(
                address = %candidate.balance.address,
                original_amount = candidate.pending.amount,
                reduced_amount = best_amount,
                error = %err,
                "failed to resize pending payout for constrained wallet liquidity"
            );
            return None;
        }

        let pending = match self.store.get_pending_payout(&candidate.balance.address) {
            Ok(Some(pending)) => pending,
            Ok(None) => return None,
            Err(err) => {
                tracing::warn!(
                    address = %candidate.balance.address,
                    original_amount = candidate.pending.amount,
                    reduced_amount = best_amount,
                    error = %err,
                    "failed to reload resized pending payout"
                );
                return None;
            }
        };

        tracing::info!(
            address = %candidate.balance.address,
            original_amount = candidate.pending.amount,
            reduced_amount = best_amount,
            safe_spend_budget,
            "reduced queued payout amount to fit current wallet liquidity"
        );

        Some(PayoutCandidate {
            destination: candidate.destination.clone(),
            minimum: candidate.minimum,
            balance: candidate.balance.clone(),
            pending,
        })
    }

    fn maybe_rebalance_outputs(
        &self,
        wallet_balance: &crate::node::WalletBalance,
        spendable_outputs: &[WalletOutput],
        inventory: &OutputInventory,
        reserve_target: u64,
    ) -> bool {
        if inventory_is_healthy(inventory)
            || spendable_outputs.is_empty()
            || inventory.economical_output_count >= FRAGMENTED_OUTPUT_COUNT
            || (inventory.small_count >= inventory.small_target_count
                && inventory.medium_count >= inventory.medium_target_count)
        {
            return false;
        }
        let destination = match self.rebalance_destination() {
            Some(destination) => destination,
            None => return false,
        };

        // Sends earlier in this sweep have already locked their entire inputs.
        let spendable = wallet_balance
            .spendable
            .min(sum_output_amounts(spendable_outputs));
        let safe_spend_budget = compute_safe_spend_budget(
            spendable,
            reserve_target,
            Duration::ZERO,
            Duration::from_secs(1),
        );
        let rebalance_cap = (spendable / REBALANCE_SPENDABLE_SHARE_DENOMINATOR)
            .saturating_mul(REBALANCE_SPENDABLE_SHARE_NUMERATOR);
        let max_locked_amount = safe_spend_budget.min(rebalance_cap);
        if max_locked_amount
            <= inventory
                .small_target_amount
                .saturating_add(MIN_PAYOUT_FEE_BUFFER)
        {
            return false;
        }

        let input = spendable_outputs
            .iter()
            .filter(|output| {
                output.amount >= inventory.small_target_amount.saturating_mul(2)
                    && output.amount <= max_locked_amount
            })
            .min_by_key(|output| output.amount)
            .cloned()
            .or_else(|| {
                spendable_outputs
                    .iter()
                    .filter(|output| output.amount <= max_locked_amount)
                    .max_by_key(|output| output.amount)
                    .cloned()
            });
        let Some(input) = input else {
            return false;
        };

        let change_split = choose_change_split(inventory, input.amount, true).max(2);
        let recipient_amount = input
            .amount
            .saturating_mul(3)
            .checked_div(5)
            .unwrap_or_default()
            .max(inventory.small_target_amount);
        if recipient_amount <= MIN_PAYOUT_FEE_BUFFER {
            return false;
        }

        let idempotency_key = sha256_hex(format!(
            "blocknet-pool:rebalance:{}:{}:{}",
            input.txid, input.output_index, input.amount
        ));
        let recipients = vec![WalletRecipient {
            memo_hex: None,
            address: destination.clone(),
            amount: recipient_amount,
        }];
        let inputs = vec![WalletOutputRef::from(&input)];
        let preview = match self.node.wallet_send_advanced(
            &recipients,
            &inputs,
            change_split,
            &idempotency_key,
            true,
        ) {
            Ok(preview) => preview,
            Err(err) => {
                if classify_wallet_send_error(&err) == WalletSendFailure::NotProcessed {
                    tracing::info!(
                        error = %err,
                        "wallet send temporarily unavailable; skipping wallet rebalance this tick"
                    );
                } else {
                    tracing::warn!(error = %err, "failed to preview wallet rebalance");
                }
                return false;
            }
        };
        if input.amount <= recipient_amount.saturating_add(preview.fee) {
            return false;
        }

        match self.node.wallet_send_advanced(
            &recipients,
            &inputs,
            change_split,
            &idempotency_key,
            false,
        ) {
            Ok(sent) => {
                tracing::info!(
                    tx = %sent.txid,
                    input_amount = input.amount,
                    recipient_amount,
                    fee = sent.fee,
                    change_split,
                    "broadcast idle wallet rebalance to daemon wallet"
                );
                true
            }
            Err(err) => {
                tracing::warn!(error = %err, "wallet rebalance send failed");
                false
            }
        }
    }

    fn rebalance_destination(&self) -> Option<String> {
        let wallet = match self.node.get_wallet_address() {
            Ok(wallet) => wallet,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to resolve daemon wallet address for wallet rebalance"
                );
                return None;
            }
        };

        resolve_wallet_rebalance_destination(&wallet, &self.cfg.pool_fee_wallet_address)
            .map(str::to_string)
    }

    fn ensure_wallet_ready(&self) -> bool {
        if self.node.get_wallet_balance().is_ok() {
            return self.validate_daemon_wallet_address();
        }

        let password = std::env::var("BLOCKNET_WALLET_PASSWORD")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let Some(password) = password else {
            return false;
        };

        let probe = match self.node.get_wallet_balance() {
            Ok(_) => return self.validate_daemon_wallet_address(),
            Err(e) => e,
        };

        if is_http_status(&probe, 403) {
            if self.node.wallet_unlock(&password).is_err() {
                return false;
            }
        } else if is_http_status(&probe, 503) {
            if self.node.wallet_load(&password).is_err() {
                return false;
            }
            if self.node.wallet_unlock(&password).is_err() {
                return false;
            }
        } else {
            return false;
        }

        self.node.get_wallet_balance().is_ok() && self.validate_daemon_wallet_address()
    }

    fn validate_daemon_wallet_address(&self) -> bool {
        match self.node.get_wallet_address() {
            Ok(addr) => !addr.address.trim().is_empty() && !addr.view_only,
            Err(_) => false,
        }
    }

    fn expected_payout_address_network(&self) -> Option<AddressNetwork> {
        if let Some(network) = self.configured_address_network {
            return Some(network);
        }

        let wallet = match self.node.get_wallet_address() {
            Ok(wallet) => wallet,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to resolve daemon wallet address for payout validation"
                );
                return None;
            }
        };

        match address_network(wallet.address.trim()) {
            Ok(network) => network,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "daemon wallet address is not a valid payout network anchor; falling back to generic validation"
                );
                None
            }
        }
    }
}

fn record_payout_task_observation(
    task_metrics: Option<&Arc<NamedTimedOperationTracker>>,
    task: &str,
    duration: Duration,
    failed: bool,
) {
    if let Some(task_metrics) = task_metrics {
        task_metrics.record(
            task,
            duration,
            failed,
            duration >= PAYOUT_TASK_SLOW_LOG_AFTER,
        );
    }
    if failed {
        tracing::warn!(
            component = "runtime_perf",
            operation = task,
            duration_ms = duration.as_millis() as u64,
            "payout runtime task failed"
        );
    } else if duration >= PAYOUT_TASK_SLOW_LOG_AFTER {
        tracing::info!(
            component = "runtime_perf",
            operation = task,
            duration_ms = duration.as_millis() as u64,
            "payout runtime task observed"
        );
    }
}

fn resolve_wallet_rebalance_destination<'a>(
    wallet: &'a WalletAddressResponse,
    pool_fee_wallet_address: &str,
) -> Option<&'a str> {
    let destination = wallet.address.trim();
    if destination.is_empty() {
        tracing::warn!("daemon wallet address is empty; skipping wallet rebalance");
        return None;
    }
    if wallet.view_only {
        tracing::warn!("daemon wallet is view-only; skipping wallet rebalance");
        return None;
    }

    let fee_wallet = pool_fee_wallet_address.trim();
    if !fee_wallet.is_empty() && destination == fee_wallet {
        tracing::warn!(
            "daemon wallet address matches pool fee wallet address; skipping wallet rebalance"
        );
        return None;
    }

    Some(destination)
}

pub(crate) fn resolve_pool_fee_destination(cfg: &Config, _block: &DbBlock) -> Option<String> {
    let configured = cfg.pool_fee_wallet_address.trim();
    if !configured.is_empty() {
        return Some(configured.to_string());
    }
    None
}

pub fn reward_window_end(store: &PoolStore, block: &DbBlock) -> anyhow::Result<SystemTime> {
    Ok(store
        .latest_share_timestamp_for_block_hash(&block.hash)?
        .map(|share_time| share_time.max(block.timestamp))
        .unwrap_or(block.timestamp))
}

pub fn recover_share_window_by_replay(
    store: &PoolStore,
    shares: &mut [DbShare],
    now: SystemTime,
    provisional_delay: Duration,
    persist: bool,
) -> anyhow::Result<ShareReplayRecovery> {
    let replay_share_indexes = shares
        .iter()
        .enumerate()
        .filter_map(|(idx, share)| {
            (share.status != SHARE_STATUS_REJECTED
                && !share.was_sampled
                && is_share_payout_eligible(share, now, provisional_delay))
            .then_some(idx)
        })
        .collect::<Vec<_>>();
    if replay_share_indexes.is_empty() {
        return Ok(ShareReplayRecovery::default());
    }

    let job_ids = replay_share_indexes
        .iter()
        .map(|idx| shares[*idx].job_id.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let replays = store.get_share_replays_for_job_ids(&job_ids)?;
    let missing = job_ids
        .iter()
        .filter(|job_id| !replays.contains_key(*job_id))
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        anyhow::bail!(
            "missing replay data for {} assignment(s): {}",
            missing.len(),
            missing.join(", ")
        );
    }

    let hasher = ConsensusPowHasher::default();
    let mut recovery = ShareReplayRecovery {
        attempted: true,
        ..ShareReplayRecovery::default()
    };
    let mut updates = Vec::<ShareReplayUpdate>::with_capacity(replay_share_indexes.len());
    for idx in replay_share_indexes {
        let share = &shares[idx];
        let replay = replays.get(&share.job_id).ok_or_else(|| {
            anyhow::anyhow!("missing replay data for assignment {}", share.job_id)
        })?;
        let hash = hasher
            .hash(&replay.header_base, share.nonce)
            .map_err(|err| {
                anyhow::anyhow!(
                    "replay hash failed for share {} (assignment {}): {err}",
                    share.id,
                    share.job_id
                )
            })?;
        let accepted = check_target(hash, difficulty_to_target(share.difficulty));
        let candidate_valid = check_target(hash, replay.network_target);
        if share.block_hash.is_some() && !candidate_valid {
            anyhow::bail!(
                "candidate share {} failed replay verification for assignment {}",
                share.id,
                share.job_id
            );
        }
        if let Some(expected_hash) = share.block_hash.as_deref() {
            let computed_hash = hex::encode(hash);
            if !expected_hash.eq_ignore_ascii_case(&computed_hash) {
                anyhow::bail!(
                    "candidate share {} replay hash mismatch for assignment {}",
                    share.id,
                    share.job_id
                );
            }
        }

        if accepted {
            updates.push(ShareReplayUpdate {
                share_id: share.id,
                created_at: share.created_at,
                status: SHARE_STATUS_VERIFIED.to_string(),
                was_sampled: true,
                reject_reason: None,
            });
            shares[idx].status = SHARE_STATUS_VERIFIED.to_string();
            shares[idx].was_sampled = true;
            recovery.verified = recovery.verified.saturating_add(1);
        } else {
            updates.push(ShareReplayUpdate {
                share_id: share.id,
                created_at: share.created_at,
                status: SHARE_STATUS_REJECTED.to_string(),
                was_sampled: true,
                reject_reason: Some("low difficulty share".to_string()),
            });
            shares[idx].status = SHARE_STATUS_REJECTED.to_string();
            shares[idx].was_sampled = true;
            recovery.rejected = recovery.rejected.saturating_add(1);
        }
    }

    if persist {
        store.apply_share_replay_updates(&updates)?;
    }

    Ok(recovery)
}

fn sort_payout_candidates(
    candidates: &mut [PayoutCandidate],
    now: SystemTime,
    wait_priority_threshold: Duration,
) {
    candidates.sort_by(|a, b| compare_payout_candidates(a, b, now, wait_priority_threshold));
}

fn compare_payout_candidates(
    a: &PayoutCandidate,
    b: &PayoutCandidate,
    now: SystemTime,
    wait_priority_threshold: Duration,
) -> Ordering {
    let a_age = payout_wait_age(&a.pending, now);
    let b_age = payout_wait_age(&b.pending, now);
    let a_promoted = wait_priority_threshold.is_zero() || a_age >= wait_priority_threshold;
    let b_promoted = wait_priority_threshold.is_zero() || b_age >= wait_priority_threshold;

    match (a_promoted, b_promoted) {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        _ => b_age
            .cmp(&a_age)
            .then_with(|| b.pending.amount.cmp(&a.pending.amount))
            .then_with(|| a.balance.address.cmp(&b.balance.address)),
    }
}

fn payout_wait_age(p: &PendingPayout, now: SystemTime) -> Duration {
    now.duration_since(p.initiated_at).unwrap_or_default()
}

fn pending_send_age(p: &PendingPayout, now: SystemTime) -> Duration {
    p.send_started_at
        .and_then(|ts| now.duration_since(ts).ok())
        .unwrap_or_default()
}

fn has_stale_unknown_broadcast_outcome(pending: &PendingPayout, now: SystemTime) -> bool {
    pending
        .tx_hash
        .as_deref()
        .is_none_or(|tx| tx.trim().is_empty())
        && pending.send_started_at.is_some()
        && pending_send_age(pending, now) >= PENDING_PAYOUT_RETRY_GRACE
}

fn pending_batch_total_amount(entries: &[PendingPayout]) -> u64 {
    entries
        .iter()
        .fold(0u64, |acc, entry| acc.saturating_add(entry.amount))
}

fn pending_batch_recipient_signature(entries: &[PendingPayout]) -> Vec<(String, u64)> {
    let mut recipients = entries
        .iter()
        .map(|entry| (entry.address.trim().to_string(), entry.amount))
        .collect::<Vec<_>>();
    recipients.sort_unstable();
    recipients
}

fn wallet_send_recipient_signature(
    send: &WalletSendHistoryEntry,
) -> anyhow::Result<Vec<(String, u64)>> {
    let mut recipients = send
        .recipients
        .iter()
        .map(|recipient| {
            let destination = pool_common::destination::PayoutDestination::from_wallet(
                &recipient.address,
                &recipient.memo_hex,
            )
            .map_err(anyhow::Error::msg)?;
            Ok((destination.account_id(), recipient.amount))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    recipients.sort_unstable();
    Ok(recipients)
}

fn wallet_send_matches_pending_batch(
    send: &WalletSendHistoryEntry,
    expected_total: u64,
    expected_recipients: &[(String, u64)],
    earliest_timestamp: i64,
    latest_timestamp: i64,
) -> bool {
    !send.txid.trim().is_empty()
        && send.total_amount == expected_total
        && send.timestamp >= earliest_timestamp
        && send.timestamp <= latest_timestamp
        && wallet_send_recipient_signature(send).is_ok_and(|actual| actual == expected_recipients)
}

fn pending_batch_send_time_window(entries: &[PendingPayout]) -> (i64, i64) {
    let now_timestamp = system_time_unix_seconds(SystemTime::now());
    let earliest_send_started_at = entries
        .iter()
        .map(|entry| system_time_unix_seconds(entry.send_started_at.unwrap_or(entry.initiated_at)))
        .min()
        .unwrap_or(now_timestamp);
    let slack = WALLET_SEND_MATCH_TIME_SLACK.as_secs().min(i64::MAX as u64) as i64;
    (
        earliest_send_started_at.saturating_sub(slack),
        now_timestamp.saturating_add(slack),
    )
}

/// Window covering every send attempt since these payouts were first queued.
fn pending_batch_queue_time_window(entries: &[PendingPayout]) -> (i64, i64) {
    let now_timestamp = system_time_unix_seconds(SystemTime::now());
    let earliest_initiated_at = entries
        .iter()
        .map(|entry| system_time_unix_seconds(entry.initiated_at))
        .min()
        .unwrap_or(now_timestamp);
    let slack = WALLET_SEND_MATCH_TIME_SLACK.as_secs().min(i64::MAX as u64) as i64;
    (
        earliest_initiated_at.saturating_sub(slack),
        now_timestamp.saturating_add(slack),
    )
}

fn system_time_unix_seconds(ts: SystemTime) -> i64 {
    ts.duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs().min(i64::MAX as u64) as i64)
        .unwrap_or_default()
}

fn sum_output_amounts(outputs: &[WalletOutput]) -> u64 {
    outputs
        .iter()
        .fold(0u64, |acc, output| acc.saturating_add(output.amount))
}

fn remove_spent_outputs(spendable_outputs: &mut Vec<WalletOutput>, spent: &[WalletOutput]) {
    let spent_keys = spent
        .iter()
        .map(|output| (output.txid.as_str(), output.output_index))
        .collect::<HashSet<_>>();
    spendable_outputs
        .retain(|output| !spent_keys.contains(&(output.txid.as_str(), output.output_index)));
}

fn derive_recent_payout_stats(payouts: &[Payout]) -> RecentPayoutStats {
    if payouts.is_empty() {
        return RecentPayoutStats::default();
    }

    let mut grouped = HashMap::<String, (u64, usize)>::new();
    let mut recipient_amounts = payouts
        .iter()
        .map(|payout| payout.amount)
        .filter(|amount| *amount > 0)
        .collect::<Vec<_>>();
    for payout in payouts {
        let Some(batch_id) = &payout.batch_id else {
            continue;
        };
        let entry = grouped.entry(batch_id.clone()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(payout.amount);
        entry.1 = entry.1.saturating_add(1);
    }

    let mut batch_totals = grouped
        .values()
        .map(|(total, _)| *total)
        .collect::<Vec<_>>();
    let mut recipient_counts = grouped
        .values()
        .map(|(_, recipients)| *recipients)
        .collect::<Vec<_>>();
    batch_totals.sort_unstable();
    recipient_counts.sort_unstable();
    recipient_amounts.sort_unstable();

    RecentPayoutStats {
        median_batch_total: quantile(&batch_totals, 1, 2),
        p90_batch_total: quantile(&batch_totals, 9, 10),
        p50_recipient_count: quantile(&recipient_counts, 1, 2),
        p90_recipient_count: quantile(&recipient_counts, 9, 10),
        median_recipient_amount: quantile(&recipient_amounts, 1, 2),
        p90_recipient_amount: quantile(&recipient_amounts, 9, 10),
    }
}

fn quantile<T: Copy + Default>(values: &[T], numerator: usize, denominator: usize) -> T {
    if values.is_empty() {
        return T::default();
    }
    let idx = ((values.len() - 1) * numerator) / denominator.max(1);
    values[idx]
}

fn compute_safe_spend_budget(
    spendable: u64,
    reserve_target: u64,
    oldest_age: Duration,
    payout_interval: Duration,
) -> u64 {
    let mut reserve_floor = reserve_target;
    if oldest_age >= payout_interval.saturating_mul(4) {
        reserve_floor = 0;
    } else if oldest_age >= payout_interval.saturating_mul(2) {
        reserve_floor /= 2;
    }
    spendable
        .saturating_sub(reserve_floor)
        .saturating_sub(MIN_PAYOUT_FEE_BUFFER.saturating_mul(4))
}

fn payout_candidate_with_amount(candidate: &PayoutCandidate, amount: u64) -> PayoutCandidate {
    let mut pending = candidate.pending.clone();
    pending.amount = amount;
    PayoutCandidate {
        destination: candidate.destination.clone(),
        minimum: candidate.minimum,
        balance: candidate.balance.clone(),
        pending,
    }
}

fn find_reduced_payout_amount_for_liquidity(
    node: &NodeClient,
    candidate: &PayoutCandidate,
    spendable_outputs: &[WalletOutput],
    inventory: &OutputInventory,
    safe_spend_budget: u64,
    min_amount: u64,
    queue_light: bool,
) -> Option<u64> {
    let mut low = min_amount.max(candidate.minimum).max(1);
    let mut high = candidate.pending.amount.saturating_sub(1);
    let mut best_amount = None::<u64>;

    while low <= high {
        let mid = low + (high - low) / 2;
        let probe = payout_candidate_with_amount(candidate, mid);
        if plan_payout_batch_with_node(
            node,
            std::slice::from_ref(&probe),
            spendable_outputs,
            inventory,
            safe_spend_budget,
            queue_light,
        )
        .is_some()
        {
            best_amount = Some(mid);
            low = mid.saturating_add(1);
        } else {
            high = mid.saturating_sub(1);
        }
    }

    best_amount
}

fn plan_payout_batch_with_node(
    node: &NodeClient,
    candidates: &[PayoutCandidate],
    spendable_outputs: &[WalletOutput],
    inventory: &OutputInventory,
    safe_spend_budget: u64,
    queue_light: bool,
) -> Option<PlannedPayoutBatch> {
    if candidates
        .iter()
        .any(|candidate| candidate.pending.amount < candidate.minimum)
        || candidates.is_empty()
        || spendable_outputs.is_empty()
        || safe_spend_budget <= MIN_PAYOUT_FEE_BUFFER
    {
        return None;
    }

    let recipient_total = candidates.iter().fold(0u64, |acc, candidate| {
        acc.saturating_add(candidate.pending.amount)
    });
    if recipient_total == 0 {
        return None;
    }

    let batch_id = payout_batch_id(candidates);
    let idempotency_key = payout_batch_idempotency_key(&batch_id);
    let recipients = candidates
        .iter()
        .map(PayoutCandidate::wallet_recipient)
        .collect::<Vec<_>>();

    let mut required_amount = recipient_total.saturating_add(MIN_PAYOUT_FEE_BUFFER);
    let mut inputs = select_inputs_for_target(
        spendable_outputs,
        required_amount,
        inventory.large_target_amount,
        safe_spend_budget,
    )?;

    for _ in 0..4 {
        let locked_amount = sum_output_amounts(&inputs);
        if locked_amount > safe_spend_budget {
            return None;
        }

        let input_refs = inputs.iter().map(WalletOutputRef::from).collect::<Vec<_>>();
        let preview = node
            .wallet_send_advanced(&recipients, &input_refs, 1, &idempotency_key, true)
            .ok()?;
        let required_with_fee = recipient_total
            .saturating_add(preview.fee)
            .saturating_add(MIN_PAYOUT_FEE_BUFFER);
        if locked_amount < required_with_fee {
            if required_with_fee <= required_amount {
                return None;
            }
            required_amount = required_with_fee;
            inputs = select_inputs_for_target(
                spendable_outputs,
                required_amount,
                inventory.large_target_amount,
                safe_spend_budget,
            )?;
            continue;
        }

        let change_amount = locked_amount
            .saturating_sub(recipient_total)
            .saturating_sub(preview.fee);
        let change_split = choose_change_split(inventory, change_amount, queue_light);
        let final_preview = if change_split > 1 {
            node.wallet_send_advanced(
                &recipients,
                &input_refs,
                change_split,
                &idempotency_key,
                true,
            )
            .ok()?
        } else {
            preview
        };
        if locked_amount < recipient_total.saturating_add(final_preview.fee) {
            let retry_required = recipient_total
                .saturating_add(final_preview.fee)
                .saturating_add(MIN_PAYOUT_FEE_BUFFER);
            if retry_required <= required_amount {
                return None;
            }
            required_amount = retry_required;
            inputs = select_inputs_for_target(
                spendable_outputs,
                required_amount,
                inventory.large_target_amount,
                safe_spend_budget,
            )?;
            continue;
        }

        return Some(PlannedPayoutBatch {
            batch_id,
            idempotency_key,
            recipients: candidates.to_vec(),
            recipient_total,
            inputs,
            locked_amount,
            change_split,
        });
    }

    None
}

fn build_output_inventory(
    outputs: &[WalletOutput],
    min_amount: u64,
    recent_stats: &RecentPayoutStats,
) -> OutputInventory {
    let small_target_amount = recent_stats
        .median_recipient_amount
        .max(min_amount)
        .max(min_amount.saturating_mul(4));
    let medium_target_amount = recent_stats
        .p90_recipient_amount
        .max(small_target_amount.saturating_mul(2));
    let large_target_amount = recent_stats
        .p90_batch_total
        .max(medium_target_amount.saturating_mul(2));
    let spendable_total = sum_output_amounts(outputs);
    let mut inventory = OutputInventory {
        spendable_count: outputs.len(),
        economical_output_count: outputs
            .iter()
            .filter(|output| output.amount >= MIN_CONSOLIDATION_AMOUNT)
            .count(),
        small_target_amount,
        medium_target_amount,
        large_target_amount,
        small_target_count: recent_stats.p50_recipient_count.div_ceil(2).clamp(2, 6),
        medium_target_count: recent_stats.p90_recipient_count.div_ceil(6).clamp(2, 4),
        large_target_count: if spendable_total < large_target_amount {
            1
        } else {
            2
        },
        ..OutputInventory::default()
    };

    for output in outputs {
        if output.amount < medium_target_amount {
            inventory.small_count = inventory.small_count.saturating_add(1);
        } else if output.amount < large_target_amount {
            inventory.medium_count = inventory.medium_count.saturating_add(1);
        } else {
            inventory.large_count = inventory.large_count.saturating_add(1);
        }
    }

    inventory
}

fn inventory_is_healthy(inventory: &OutputInventory) -> bool {
    inventory.economical_output_count < FRAGMENTED_OUTPUT_COUNT
        && inventory.small_count >= inventory.small_target_count
        && inventory.medium_count >= inventory.medium_target_count
        && inventory.large_count >= inventory.large_target_count
}

fn inventory_health_label(inventory: &OutputInventory) -> &'static str {
    if inventory.economical_output_count >= FRAGMENTED_OUTPUT_COUNT {
        "fragmented"
    } else if inventory_is_healthy(inventory) {
        "healthy"
    } else if inventory.large_count < inventory.large_target_count {
        "large_deficit"
    } else if inventory.medium_count < inventory.medium_target_count {
        "medium_deficit"
    } else {
        "small_deficit"
    }
}

fn choose_change_split(inventory: &OutputInventory, change_amount: u64, queue_light: bool) -> u32 {
    if inventory.economical_output_count >= FRAGMENTED_OUTPUT_COUNT
        || !queue_light
        || change_amount <= inventory.small_target_amount.saturating_mul(2)
    {
        return 1;
    }
    let missing_small = inventory
        .small_target_count
        .saturating_sub(inventory.small_count);
    let missing_medium = inventory
        .medium_target_count
        .saturating_sub(inventory.medium_count);
    let desired = missing_small
        .saturating_add(missing_medium)
        .clamp(0, MAX_CHANGE_SPLIT as usize) as u32;
    if desired <= 1 {
        return 1;
    }
    let min_piece = change_amount / u64::from(desired);
    if min_piece < inventory.small_target_amount / 2 {
        1
    } else {
        desired
    }
}

fn select_inputs_for_target(
    outputs: &[WalletOutput],
    target_amount: u64,
    _large_target_amount: u64,
    max_locked_amount: u64,
) -> Option<Vec<WalletOutput>> {
    let mut available = outputs
        .iter()
        .filter(|output| output.amount <= max_locked_amount)
        .cloned()
        .collect::<Vec<_>>();
    if available.is_empty() {
        return None;
    }

    available.sort_by_key(|output| output.amount);

    if let Some(single) = available
        .iter()
        .filter(|output| output.amount >= target_amount)
        .min_by_key(|output| output.amount)
    {
        let mut picked = vec![single.clone()];
        if outputs
            .iter()
            .filter(|output| output.amount >= MIN_CONSOLIDATION_AMOUNT)
            .count()
            >= FRAGMENTED_OUTPUT_COUNT
        {
            let mut total = single.amount;
            for extra in &available {
                if picked.len() >= MAX_CONSOLIDATION_INPUTS {
                    break;
                }
                if extra.txid == single.txid && extra.output_index == single.output_index
                    || extra.amount < MIN_CONSOLIDATION_AMOUNT
                    || extra.amount >= target_amount
                    || total.saturating_add(extra.amount) > max_locked_amount
                {
                    continue;
                }
                total = total.saturating_add(extra.amount);
                picked.push(extra.clone());
            }
        }
        return Some(picked);
    }

    let mut picked = Vec::<WalletOutput>::new();
    let mut total = 0u64;
    for output in available.iter().rev() {
        if total >= target_amount || picked.len() >= 256 {
            break;
        }
        if total.saturating_add(output.amount) > max_locked_amount {
            continue;
        }
        picked.push(output.clone());
        total = total.saturating_add(output.amount);
    }
    if total >= target_amount {
        return Some(picked);
    }

    let mut ascending_pick = Vec::<WalletOutput>::new();
    total = 0;
    for output in &available {
        if total >= target_amount || ascending_pick.len() >= 256 {
            break;
        }
        if total.saturating_add(output.amount) > max_locked_amount {
            continue;
        }
        ascending_pick.push(output.clone());
        total = total.saturating_add(output.amount);
    }
    (total >= target_amount).then_some(ascending_pick)
}

fn payout_batch_id(candidates: &[PayoutCandidate]) -> String {
    let mut input = format!(
        "blocknet-pool:payout-batch:{}:",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    for candidate in candidates {
        input.push_str(&candidate.balance.address);
        input.push(':');
        input.push_str(&candidate.pending.amount.to_string());
        input.push('|');
    }
    sha256_hex(input)
}

fn payout_batch_idempotency_key(batch_id: &str) -> String {
    sha256_hex(format!("blocknet-pool:payout-batch:{batch_id}"))
}

fn load_recovered_wallet_send_for_batch(
    path: &Path,
    batch_id: &str,
) -> anyhow::Result<Option<RecoveredWalletSend>> {
    let idempotency_key = payout_batch_idempotency_key(batch_id);
    let journal_key = format!("send-advanced:{idempotency_key}");
    let raw = match fs::read(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(anyhow::anyhow!(
                "failed reading daemon idempotency journal {}: {err}",
                path.display()
            ));
        }
    };
    let journal: WalletSendIdempotencyJournal = serde_json::from_slice(&raw).map_err(|err| {
        anyhow::anyhow!(
            "failed parsing daemon idempotency journal {}: {err}",
            path.display()
        )
    })?;
    let Some(entry) = journal.entries.get(&journal_key) else {
        return Ok(None);
    };
    if entry.status != 200 {
        return Ok(None);
    }
    let Some(body) = decode_wallet_send_body(entry).map_err(|err| {
        anyhow::anyhow!(
            "failed decoding daemon idempotency journal entry {} from {}: {err}",
            journal_key,
            path.display()
        )
    })?
    else {
        return Ok(None);
    };
    if body.dry_run {
        return Ok(None);
    }
    let txid = body.txid.trim();
    if txid.is_empty() {
        return Ok(None);
    }
    let recipients = aggregate_wallet_send_recipients(&body.recipients)?;
    if recipients.is_empty() {
        return Err(anyhow::anyhow!(
            "daemon idempotency journal entry {} has no recipients",
            journal_key
        ));
    }
    Ok(Some(RecoveredWalletSend {
        txid: txid.to_string(),
        fee: body.fee,
        recipients,
    }))
}

fn validate_recovered_wallet_send_matches_pending(
    recovered: &RecoveredWalletSend,
    pending: &[PendingPayout],
) -> anyhow::Result<()> {
    let mut pending_recipients = pending
        .iter()
        .map(|entry| (entry.address.clone(), entry.amount))
        .collect::<Vec<_>>();
    pending_recipients.sort_by(|a, b| a.0.cmp(&b.0));
    if recovered.recipients != pending_recipients {
        return Err(anyhow::anyhow!(
            "daemon idempotency recipients do not match pending batch: recovered={:?} pending={:?}",
            recovered.recipients,
            pending_recipients
        ));
    }
    Ok(())
}

fn allocate_batch_fees(
    candidates: &[PayoutCandidate],
    total_fee: u64,
) -> Vec<PendingPayoutBatchMember> {
    candidates
        .iter()
        .zip(allocate_proportional_fees(
            candidates.iter().map(|candidate| candidate.pending.amount),
            total_fee,
        ))
        .map(|(candidate, fee)| PendingPayoutBatchMember {
            address: candidate.balance.address.clone(),
            amount: candidate.pending.amount,
            fee,
        })
        .collect()
}

pub fn weight_shares<F>(
    shares: &[DbShare],
    now: SystemTime,
    provisional_delay: Duration,
    trust_policy: PayoutTrustPolicy,
    mut force_verify_active: F,
) -> anyhow::Result<(HashMap<String, u64>, u64)>
where
    F: FnMut(&str) -> anyhow::Result<bool>,
{
    let mut by_address = HashMap::<String, AddressShareWeights>::new();
    // Count policy only: (verified share times, eligible provisional shares).
    let mut timelines = HashMap::<String, (Vec<SystemTime>, Vec<(SystemTime, u64)>)>::new();
    for share in shares {
        let entry = by_address.entry(share.miner.clone()).or_default();
        if is_verified_share_status(&share.status) {
            entry.verified_shares = entry.verified_shares.saturating_add(1);
            entry.verified_difficulty = entry.verified_difficulty.saturating_add(share.difficulty);
            if trust_policy.count.is_some() {
                timelines
                    .entry(share.miner.clone())
                    .or_default()
                    .0
                    .push(share.created_at);
            }
        } else if is_share_payout_eligible(share, now, provisional_delay) {
            entry.provisional_difficulty = entry
                .provisional_difficulty
                .saturating_add(share.difficulty);
            if trust_policy.count.is_some() {
                timelines
                    .entry(share.miner.clone())
                    .or_default()
                    .1
                    .push((share.created_at, share.difficulty));
            }
        }
    }

    let mut weights = HashMap::<String, u64>::new();
    let mut total = 0u64;

    for (address, stats) in by_address {
        let provisional_difficulty = if force_verify_active(&address)? {
            0
        } else {
            stats.provisional_difficulty
        };
        if stats.verified_shares < trust_policy.min_verified_shares {
            continue;
        }
        let total_uncapped = stats
            .verified_difficulty
            .saturating_add(provisional_difficulty);
        if total_uncapped == 0 {
            continue;
        }

        let counted_provisional = if trust_policy.provisional_cap_multiplier <= 0.0 {
            provisional_difficulty
        } else {
            let provisional_cap = ((stats.verified_difficulty as f64)
                * trust_policy.provisional_cap_multiplier)
                .clamp(0.0, u64::MAX as f64) as u64;
            provisional_difficulty.min(provisional_cap)
        };
        let counted_provisional = match (trust_policy.count, timelines.get_mut(&address)) {
            (Some(rule), Some((sampled_at, eligible))) => counted_provisional.max(
                count_policy_provisional_credit(sampled_at, eligible, rule)
                    .min(provisional_difficulty),
            ),
            _ => counted_provisional,
        };
        let weight = stats
            .verified_difficulty
            .saturating_add(counted_provisional);
        if weight == 0 {
            continue;
        }

        weights.insert(address, weight);
        total = total.saturating_add(weight);
    }

    Ok((weights, total))
}

pub fn is_share_payout_eligible(
    share: &DbShare,
    now: SystemTime,
    provisional_delay: Duration,
) -> bool {
    is_verified_share_status(&share.status)
        || (is_provisional_share_status(&share.status)
            && now.duration_since(share.created_at).unwrap_or_default() >= provisional_delay)
}

#[cfg(test)]
fn payout_idempotency_key(p: &PendingPayout) -> String {
    let attempt_started_at = p.send_started_at.or(p.sent_at).unwrap_or(p.initiated_at);
    let ts = attempt_started_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let input = format!("blocknet-pool:payout:{}:{}:{}", p.address, p.amount, ts);
    sha256_hex(input)
}

fn sha256_hex(input: impl AsRef<str>) -> String {
    hex::encode(Sha256::digest(input.as_ref().as_bytes()))
}

/// Marks a payout pass as running until dropped.
struct TickRunning<'a>(&'a std::sync::atomic::AtomicBool);

impl<'a> TickRunning<'a> {
    fn start(flag: &'a std::sync::atomic::AtomicBool) -> Self {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        Self(flag)
    }
}

impl Drop for TickRunning<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn bounded_payout_interval(configured: Duration) -> Duration {
    configured.max(MIN_PAYOUT_INTERVAL)
}

fn bounded_payout_maintenance_interval(payout_interval: Duration) -> Duration {
    bounded_payout_interval(payout_interval).min(MAX_PAYOUT_MAINTENANCE_INTERVAL)
}

fn daemon_ready_for_payouts(status: &NodeStatus) -> bool {
    !status.syncing
}

fn should_drop_pending_payout(err: &anyhow::Error) -> bool {
    http_error_body_contains(err, 400, "invalid address")
        || http_error_body_contains(err, 400, "self-sends are temporarily disabled")
}

/// How a failed live wallet send must be handled. Only outcomes where the
/// daemon provably did not broadcast may release the batch for a fresh send
/// (which gets a new batch id and therefore a new idempotency key).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalletSendFailure {
    /// The daemon rejected a recipient permanently; drop the payouts.
    Permanent,
    /// The daemon rejected the selected inputs as already spent.
    StaleInputs,
    /// The daemon rejected the batch for insufficient input liquidity.
    Liquidity,
    /// The request never reached the daemon, or the daemon refused it before
    /// doing any work (and released the idempotency key).
    NotProcessed,
    /// The daemon may have broadcast the transaction (timeouts, resets, body
    /// errors after the request was written, proxy 5xx, unexpected statuses).
    Unknown,
}

fn classify_wallet_send_error(err: &anyhow::Error) -> WalletSendFailure {
    if should_drop_pending_payout(err) {
        WalletSendFailure::Permanent
    } else if is_wallet_stale_input_error(err) {
        WalletSendFailure::StaleInputs
    } else if is_wallet_liquidity_error(err) {
        WalletSendFailure::Liquidity
    } else if is_wallet_send_not_processed_error(err) {
        WalletSendFailure::NotProcessed
    } else {
        WalletSendFailure::Unknown
    }
}

fn is_wallet_send_not_processed_error(err: &anyhow::Error) -> bool {
    // The daemon abandons the idempotency key for 429s and only reports the
    // canonical-output failure after mempool rejection, so neither broadcast.
    http_error_body_contains(err, 422, "not a canonical on-chain output")
        || http_error_body_contains(err, 429, "send busy, retry later")
        || http_error_body_contains(err, 429, "send rate limit exceeded")
        || is_request_never_sent_error(err)
}

/// True only for transport failures that happen before any request bytes can
/// reach the daemon. Timeouts, connection resets and body errors are excluded:
/// the daemon keeps processing a send after the client disconnects.
fn is_request_never_sent_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|err| err.is_builder() || (err.is_connect() && !err.is_timeout()))
    })
}

fn is_wallet_stale_input_error(err: &anyhow::Error) -> bool {
    http_error_body_contains(err, 409, "key image already spent")
        || http_error_body_contains(err, 409, "double-spend")
        || http_error_body_contains(err, 400, "output already spent")
}

fn is_wallet_liquidity_error(err: &anyhow::Error) -> bool {
    http_error_body_contains(err, 400, "insufficient spendable balance")
        || http_error_body_contains(err, 400, "insufficient funds")
        || http_error_body_contains(err, 400, "no spendable outputs")
}

/// A solo block pays its finder alone. Solo shares never enter a PPLNS
/// window, and PPLNS shares never earn from a solo block.
pub fn solo_block_credits(block: &DbBlock, reward: u64) -> anyhow::Result<HashMap<String, u64>> {
    if block.finder.trim().is_empty() {
        anyhow::bail!("solo block {} has no finder", block.height);
    }
    let mut credits = HashMap::new();
    add_credit(&mut credits, &block.finder, reward)?;
    Ok(credits)
}

fn add_credit(
    credits: &mut HashMap<String, u64>,
    address: &str,
    amount: u64,
) -> anyhow::Result<()> {
    if amount == 0 {
        return Ok(());
    }
    let destination = address.trim();
    if destination.is_empty() {
        return Ok(());
    }
    let entry = credits.entry(destination.to_string()).or_default();
    *entry = entry
        .checked_add(amount)
        .ok_or_else(|| anyhow::anyhow!("credit overflow"))?;
    Ok(())
}

fn atomic_amount_from_coins(coins: f64) -> u64 {
    if !coins.is_finite() || coins <= 0.0 {
        return 0;
    }
    let max_coins = (u64::MAX as f64) / 100_000_000.0;
    (coins.clamp(0.0, max_coins) * 100_000_000.0).round() as u64
}

fn summarize_missing_completed_payout_rows<F>(
    rows: &[UnreconciledCompletedPayoutRow],
    mut tx_status_lookup: F,
) -> anyhow::Result<MissingCompletedPayoutSummary>
where
    F: FnMut(&str) -> anyhow::Result<Option<TxStatus>>,
{
    let mut tx_row_counts = HashMap::<&str, u64>::new();
    for row in rows {
        let tx_hash = row.tx_hash.trim();
        if tx_hash.is_empty() {
            continue;
        }
        *tx_row_counts.entry(tx_hash).or_default() += 1;
    }

    let mut summary = MissingCompletedPayoutSummary::default();
    for (tx_hash, row_count) in tx_row_counts {
        if tx_status_lookup(tx_hash)?.is_some() {
            continue;
        }
        summary.issue_count = summary.issue_count.saturating_add(1);
        summary.row_count = summary.row_count.saturating_add(row_count);
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::HttpError;
    use crate::store::PoolStore;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;
    use pool_common::db::{DbShare, ShareReplayData};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::thread;

    fn sample_share(miner: &str, difficulty: u64, status: &str, created_at: SystemTime) -> DbShare {
        DbShare {
            id: 1,
            job_id: "j".into(),
            miner: miner.into(),
            worker: "w".into(),
            difficulty,
            nonce: 1,
            status: status.into(),
            was_sampled: true,
            block_hash: None,
            claimed_hash: None,
            created_at,
        }
    }

    fn sample_unreconciled_completed_payout_row(
        payout_id: i64,
        tx_hash: &str,
    ) -> UnreconciledCompletedPayoutRow {
        UnreconciledCompletedPayoutRow {
            payout_id,
            address: format!("addr-{payout_id}"),
            amount: 100,
            fee: 1,
            tx_hash: tx_hash.to_string(),
            timestamp: UNIX_EPOCH + Duration::from_secs(1_000 + payout_id.max(0) as u64),
            linked_amount: 0,
            orphaned_linked_amount: 0,
        }
    }

    fn test_store() -> Option<Arc<PoolStore>> {
        PoolStore::test_store()
    }

    macro_rules! require_test_store {
        () => {
            match test_store() {
                Some(store) => store,
                None => {
                    eprintln!(
                        "skipping postgres test: set {} to run postgres integration checks",
                        PoolStore::TEST_POSTGRES_URL_ENV
                    );
                    return;
                }
            }
        };
    }

    fn candidate(address: &str, amount: u64, age: Duration) -> PayoutCandidate {
        let now = SystemTime::now();
        PayoutCandidate {
            destination: pool_common::destination::PayoutDestination::new(address, None).unwrap(),
            minimum: 1,
            balance: Balance {
                address: address.to_string(),
                pending: amount,
                paid: 0,
            },
            pending: PendingPayout {
                address: address.to_string(),
                amount,
                initiated_at: now - age,
                send_started_at: None,
                tx_hash: None,
                fee: None,
                sent_at: None,
                batch_id: None,
                send_daemon: None,
            },
        }
    }

    fn trust_policy(
        min_verified_shares: u64,
        provisional_cap_multiplier: f64,
    ) -> PayoutTrustPolicy {
        PayoutTrustPolicy {
            min_verified_shares,
            provisional_cap_multiplier,
            count: None,
        }
    }

    fn spawn_json_server(body: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let addr = listener.local_addr().expect("server addr");
        let response_body = body.to_string();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept request");
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write response");
        });
        format!("http://{}", addr)
    }

    fn spawn_json_router_server(routes: HashMap<String, String>, max_requests: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind router server");
        let addr = listener.local_addr().expect("router addr");
        thread::spawn(move || {
            for _ in 0..max_requests {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let read = stream.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..read]);
                let path = request
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/");
                let (status, body) = match routes.get(path) {
                    Some(body) => ("HTTP/1.1 200 OK", body.clone()),
                    None => (
                        "HTTP/1.1 404 Not Found",
                        r#"{"error":"not found"}"#.to_string(),
                    ),
                };
                let response = format!(
                    "{status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream
                    .write_all(response.as_bytes())
                    .expect("write router response");
            }
        });
        format!("http://{}", addr)
    }

    #[derive(Debug, Clone, Default)]
    struct MockAdvancedSendPolicy {
        expected_memo_hex: Option<&'static str>,
        live_recipient_totals: Option<Arc<parking_lot::Mutex<Vec<u64>>>>,
        preview_recipient_cap: Option<u64>,
        live_recipient_cap: Option<u64>,
        fee: u64,
        live_busy: bool,
        /// Status line and body returned for every live (non dry-run) send.
        live_failure: Option<(&'static str, &'static str)>,
        /// Close the connection without answering live sends, like a timeout
        /// or reset after the daemon received the request.
        live_drop_connection: bool,
        /// Body for `GET /api/wallet/sends`; 404 when unset.
        wallet_sends_body: Option<&'static str>,
    }

    /// A checksummed mainnet address with canonical Ristretto keys, so payout
    /// address validation accepts it.
    fn test_address(seed: u8) -> String {
        use curve25519_dalek::{RistrettoPoint, Scalar};
        use sha3::{Digest as _, Sha3_256};

        let spend = RistrettoPoint::mul_base(&Scalar::from(u64::from(seed) * 2 + 1));
        let view = RistrettoPoint::mul_base(&Scalar::from(u64::from(seed) * 2 + 2));
        let mut encoded = Vec::with_capacity(68);
        encoded.extend_from_slice(spend.compress().as_bytes());
        encoded.extend_from_slice(view.compress().as_bytes());
        let mut hasher = Sha3_256::new();
        hasher.update(b"blocknet_stealth_address_checksum");
        hasher.update(b"blocknet_mainnet");
        hasher.update(&encoded);
        let checksum = hasher.finalize();
        encoded.extend_from_slice(&checksum[..4]);
        bs58::encode(encoded).into_string()
    }

    fn wallet_output(txid: &str, output_index: u32, amount: u64) -> WalletOutput {
        WalletOutput {
            txid: txid.to_string(),
            output_index,
            amount,
            status: "unspent".to_string(),
        }
    }

    fn spawn_wallet_send_server(
        wallet_address: &str,
        outputs: Vec<WalletOutput>,
        policy: MockAdvancedSendPolicy,
        max_requests: usize,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind wallet send server");
        let addr = listener.local_addr().expect("wallet send server addr");
        let wallet_address = wallet_address.to_string();
        thread::spawn(move || {
            for _ in 0..max_requests {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0u8; 16384];
                let read = stream.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..read]);
                let mut parts = request
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let path = parts.next().unwrap_or("/");
                let body = request.split("\r\n\r\n").nth(1).unwrap_or_default();
                let spendable = outputs
                    .iter()
                    .fold(0u64, |acc, output| acc.saturating_add(output.amount));
                let (status, response_body) = match (method, path) {
                    ("GET", "/api/wallet/address") => (
                        "HTTP/1.1 200 OK",
                        serde_json::json!({
                            "address": wallet_address,
                            "view_only": false,
                        })
                        .to_string(),
                    ),
                    ("GET", "/api/wallet/balance") => (
                        "HTTP/1.1 200 OK",
                        serde_json::json!({
                            "spendable": spendable,
                            "pending": 0u64,
                            "pending_unconfirmed": 0u64,
                            "pending_unconfirmed_eta": 0u64,
                            "total": spendable,
                        })
                        .to_string(),
                    ),
                    ("GET", "/api/wallet/outputs?status=unspent") => (
                        "HTTP/1.1 200 OK",
                        serde_json::json!({
                            "chain_height": 1u64,
                            "synced_height": 1u64,
                            "outputs": outputs,
                        })
                        .to_string(),
                    ),
                    ("GET", path)
                        if path.starts_with("/api/wallet/sends?")
                            && policy.wallet_sends_body.is_some() =>
                    {
                        (
                            "HTTP/1.1 200 OK",
                            policy.wallet_sends_body.unwrap_or_default().to_string(),
                        )
                    }
                    ("POST", "/api/wallet/send/advanced") => {
                        let payload = serde_json::from_str::<serde_json::Value>(body)
                            .expect("decode advanced send payload");
                        if let Some(expected) = policy.expected_memo_hex {
                            assert_eq!(payload["recipients"][0]["memo_hex"], expected);
                            assert!(!payload["recipients"][0]["address"]
                                .as_str()
                                .unwrap()
                                .starts_with("memo:"));
                        }
                        let dry_run = payload
                            .get("dry_run")
                            .and_then(serde_json::Value::as_bool)
                            .unwrap_or(false);
                        let recipient_total = payload
                            .get("recipients")
                            .and_then(serde_json::Value::as_array)
                            .map(|recipients| {
                                recipients.iter().fold(0u64, |acc, recipient| {
                                    acc.saturating_add(
                                        recipient
                                            .get("amount")
                                            .and_then(serde_json::Value::as_u64)
                                            .unwrap_or_default(),
                                    )
                                })
                            })
                            .unwrap_or_default();
                        let input_total = payload
                            .get("inputs")
                            .and_then(serde_json::Value::as_array)
                            .map(|inputs| {
                                inputs.iter().fold(0u64, |acc, input| {
                                    let txid = input
                                        .get("txid")
                                        .and_then(serde_json::Value::as_str)
                                        .unwrap_or_default();
                                    let output_index = input
                                        .get("output_index")
                                        .and_then(serde_json::Value::as_u64)
                                        .unwrap_or_default()
                                        as u32;
                                    let amount = outputs
                                        .iter()
                                        .find(|output| {
                                            output.txid == txid
                                                && output.output_index == output_index
                                        })
                                        .map(|output| output.amount)
                                        .unwrap_or_default();
                                    acc.saturating_add(amount)
                                })
                            })
                            .unwrap_or_default();
                        if !dry_run {
                            if let Some(totals) = &policy.live_recipient_totals {
                                totals.lock().push(recipient_total);
                            }
                        }
                        let recipient_cap = if dry_run {
                            policy.preview_recipient_cap
                        } else {
                            policy.live_recipient_cap
                        };
                        if !dry_run && policy.live_drop_connection {
                            drop(stream);
                            continue;
                        }
                        if let Some((status, body)) = policy.live_failure.filter(|_| !dry_run) {
                            (status, body.to_string())
                        } else if !dry_run && policy.live_busy {
                            (
                                "HTTP/1.1 429 Too Many Requests",
                                r#"{"error":"send busy, retry later"}"#.to_string(),
                            )
                        } else if recipient_cap.is_some_and(|cap| recipient_total > cap)
                            || recipient_total.saturating_add(policy.fee) > input_total
                        {
                            (
                                "HTTP/1.1 400 Bad Request",
                                r#"{"error":"insufficient funds"}"#.to_string(),
                            )
                        } else {
                            (
                                "HTTP/1.1 200 OK",
                                serde_json::json!({
                                    "txid": if dry_run { "" } else { "mock-live-send" },
                                    "fee": policy.fee,
                                    "change": input_total
                                        .saturating_sub(recipient_total)
                                        .saturating_sub(policy.fee),
                                })
                                .to_string(),
                            )
                        }
                    }
                    _ => (
                        "HTTP/1.1 404 Not Found",
                        r#"{"error":"not found"}"#.to_string(),
                    ),
                };
                let response = format!(
                    "{status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                stream
                    .write_all(response.as_bytes())
                    .expect("write wallet send response");
            }
        });
        format!("http://{}", addr)
    }

    fn sample_status(chain_height: u64) -> NodeStatus {
        NodeStatus {
            peers: 3,
            chain_height,
            best_hash: String::new(),
            mempool_size: 0,
            mempool_generation: None,
            syncing: false,
            current_process_block: None,
            last_process_block: None,
        }
    }

    fn seed_completed_reversible_payout(
        store: &Arc<PoolStore>,
        height: u64,
        address: &str,
        tx_hash: &str,
    ) {
        store
            .add_block(&DbBlock {
                height,
                hash: format!("completed-block-{height}"),
                difficulty: 1,
                finder: address.to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert completed payout block");
        assert!(store
            .apply_block_credits_and_mark_paid(height, &[(address.to_string(), 100)])
            .expect("apply completed payout credits"));
        store
            .create_pending_payout(address, 100)
            .expect("create pending payout");
        store
            .record_pending_payout_broadcast(address, 100, 2, tx_hash)
            .expect("record payout broadcast");
        store
            .complete_pending_payout(address, 100, 2, tx_hash)
            .expect("complete payout");
    }

    #[test]
    fn rebalance_budget_uses_only_inputs_remaining_after_payouts() {
        let store = require_test_store!();
        let outputs = vec![wallet_output("remaining", 0, 1_000_000_000)];
        let totals = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let url = spawn_wallet_send_server(
            &test_address(200),
            outputs.clone(),
            MockAdvancedSendPolicy {
                live_recipient_totals: Some(Arc::clone(&totals)),
                fee: 1000,
                ..Default::default()
            },
            16,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            store,
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        let inventory = build_output_inventory(&outputs, 1_000_000, &RecentPayoutStats::default());
        let balance_before_sweep = crate::node::WalletBalance {
            spendable: 10_000_000_000,
            pending: 0,
            pending_unconfirmed: 0,
            pending_unconfirmed_eta: 0,
            total: 10_000_000_000,
        };
        assert!(!processor.maybe_rebalance_outputs(
            &balance_before_sweep,
            &outputs,
            &inventory,
            4_000_000
        ));
        assert!(totals.lock().is_empty());
    }

    #[test]
    fn missing_memo_counts_toward_blocked_balances() {
        let store = require_test_store!();
        let cfg = Config {
            enforce_shared_exchange_memos: true,
            min_payout_amount: 1.0,
            ..Config::default()
        };
        let shared = cfg.shared_exchange_addresses[0].address.clone();
        store
            .update_balance(&Balance {
                address: shared.clone(),
                pending: 200_000_000,
                paid: 0,
            })
            .unwrap();
        let url = spawn_wallet_send_server(
            &test_address(99),
            vec![wallet_output("reserve", 0, 2_000_000_000)],
            MockAdvancedSendPolicy {
                fee: 1_000,
                ..Default::default()
            },
            32,
        );
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        assert!(store.get_pending_payout(&shared).unwrap().is_none());
        assert_eq!(store.get_balance(&shared).unwrap().pending, 200_000_000);
        let runtime = processor.runtime_snapshot();
        assert_eq!(runtime.blocked_address_count, 1);
        assert_eq!(runtime.blocked_address_amount, 200_000_000);
        assert_eq!(runtime.blocked_by_reason["missing_memo"].count, 1);
        assert_eq!(
            runtime.blocked_by_reason["missing_memo"].amount,
            200_000_000
        );
    }

    #[test]
    fn liquidity_reduction_honors_an_ordinary_wallet_minimum() {
        let store = require_test_store!();
        let miner = test_address(11);
        store
            .update_balance(&Balance {
                address: miner.clone(),
                pending: 1_200_000_000,
                paid: 0,
            })
            .unwrap();
        let now = SystemTime::now();
        assert!(store
            .claim_miner_settings(&miner, "hash", "203.0.113.1", now)
            .unwrap());
        assert!(store
            .update_miner_settings(
                &miner,
                (Some("hash"), "203.0.113.1"),
                &crate::miner_settings::MinerSettings {
                    min_payout: Some(1_000_000_000),
                    ..Default::default()
                },
                now
            )
            .unwrap());
        let url = spawn_wallet_send_server(
            &test_address(99),
            vec![
                wallet_output("out1", 0, 500_000_000),
                wallet_output("out2", 0, 900_000_000),
            ],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            128,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        let p = store.get_pending_payout(&miner).unwrap().unwrap();
        assert!(p.tx_hash.is_none());
        assert!(p.send_started_at.is_none());
        assert_eq!(p.amount, 1_200_000_000);
        assert_eq!(store.get_balance(&miner).unwrap().pending, 1_200_000_000);
        assert!(processor.runtime_snapshot().continuation_required);
    }

    #[test]
    fn oversized_first_payout_is_capped_and_later_recipients_still_progress() {
        let store = require_test_store!();
        for (seed, pending) in [(1, 300_000_000), (2, 100_000_000)] {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending,
                    paid: 0,
                })
                .unwrap();
        }
        store
            .create_pending_payout(&test_address(1), 300_000_000)
            .unwrap();
        let url = spawn_wallet_send_server(
            &test_address(99),
            vec![
                wallet_output("out1", 0, 500_000_000),
                wallet_output("out2", 0, 2_000_000_000),
            ],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            64,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                payout_max_total_per_tick: 2.0,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        let first = store.get_pending_payout(&test_address(1)).unwrap().unwrap();
        assert_eq!(first.amount, 200_000_000);
        assert!(first.tx_hash.is_some());
        assert!(!processor.runtime_snapshot().continuation_required);
        assert!(store
            .get_pending_payout(&test_address(2))
            .unwrap()
            .unwrap()
            .tx_hash
            .is_none());
        processor.send_payouts();
        let second = store.get_pending_payout(&test_address(2)).unwrap().unwrap();
        assert_eq!(second.amount, 100_000_000);
        assert!(second.tx_hash.is_some());
    }

    #[test]
    fn a_minimum_chosen_on_my_stats_holds_back_smaller_payouts() {
        let store = require_test_store!();
        for seed in 1..=2 {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending: 200_000_000,
                    paid: 0,
                })
                .unwrap();
        }
        let now = SystemTime::now();
        assert!(store
            .claim_miner_settings(&test_address(1), "hash", "203.0.113.1", now)
            .unwrap());
        assert!(store
            .update_miner_settings(
                &test_address(1),
                (Some("hash"), "203.0.113.1"),
                &crate::miner_settings::MinerSettings {
                    min_payout: Some(500_000_000),
                    ..Default::default()
                },
                now,
            )
            .unwrap());
        let url = spawn_wallet_send_server(
            &test_address(200),
            vec![wallet_output("funds", 0, 10_000_000_000)],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            32,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        let pending = store.get_pending_payouts().unwrap();
        assert!(
            pending.iter().all(|p| p.address != test_address(1)),
            "2 BNT is below the chosen 5 BNT minimum"
        );
        assert!(pending.iter().any(|p| p.address == test_address(2)));
    }

    #[test]
    fn sweep_pays_smaller_recipients_around_caps_without_lowering_minimums() {
        let store = require_test_store!();
        for (seed, coins) in [(1, 6), (2, 3), (3, 2), (4, 1)] {
            let address = test_address(seed);
            let pending = coins * 100_000_000;
            store
                .update_balance(&Balance {
                    address: address.clone(),
                    pending,
                    paid: 0,
                })
                .unwrap();
            store.create_pending_payout(&address, pending).unwrap();
        }
        let now = SystemTime::now();
        let first = test_address(1);
        assert!(store
            .claim_miner_settings(&first, "hash", "203.0.113.1", now)
            .unwrap());
        assert!(store
            .update_miner_settings(
                &first,
                (Some("hash"), "203.0.113.1"),
                &crate::miner_settings::MinerSettings {
                    min_payout: Some(500_000_000),
                    ..Default::default()
                },
                now,
            )
            .unwrap());
        let url = spawn_wallet_send_server(
            &test_address(200),
            vec![
                wallet_output("large", 0, 400_000_000),
                wallet_output("small", 0, 200_000_000),
                wallet_output("reserve", 0, 1_000_000_000),
            ],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            64,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                payout_max_total_per_tick: 4.0,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        assert!(store.get_pending_payout(&first).unwrap().is_none());
        assert_eq!(store.get_balance(&first).unwrap().pending, 600_000_000);
        // Sending 3 leaves room for 1, skipping the intervening 2.
        for (seed, amount, sent) in [
            (2, 300_000_000, true),
            (3, 200_000_000, false),
            (4, 100_000_000, true),
        ] {
            let p = store
                .get_pending_payout(&test_address(seed))
                .unwrap()
                .unwrap();
            assert_eq!(p.amount, amount);
            assert_eq!(p.tx_hash.is_some(), sent);
        }
        let runtime = processor.runtime_snapshot();
        let blocked = &runtime.blocked_by_reason["minimum_above_cap"];
        assert_eq!((blocked.count, blocked.amount), (1, 600_000_000));
        assert_eq!(runtime.queued_recipient_count, 1);
        assert!(!runtime.continuation_required);
    }

    #[test]
    fn operator_amount_cap_with_unused_remainder_does_not_trigger_retry() {
        let store = require_test_store!();
        for seed in 1..=3 {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending: 100_000_000,
                    paid: 0,
                })
                .unwrap();
        }
        let url = spawn_wallet_send_server(
            &test_address(200),
            vec![
                wallet_output("funds", 0, 200_000_000),
                wallet_output("reserve", 0, 1_000_000_000),
            ],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            32,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                payout_max_total_per_tick: 1.5,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        let pending = store.get_pending_payouts().unwrap();
        assert_eq!(pending.iter().filter(|p| p.tx_hash.is_some()).count(), 1);
        let runtime = processor.runtime_snapshot();
        assert_eq!(runtime.queued_recipient_count, 2);
        assert!(!runtime.continuation_required);
    }

    #[test]
    fn operator_recipient_cap_does_not_schedule_a_continuation() {
        let store = require_test_store!();
        for seed in 1..=3 {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending: 1_000_000,
                    paid: 0,
                })
                .unwrap();
        }
        let url = spawn_wallet_send_server(
            &test_address(200),
            vec![
                wallet_output("funds", 0, 100_000_000),
                wallet_output("reserve", 0, 100_000_000),
            ],
            MockAdvancedSendPolicy {
                fee: 1000,
                ..Default::default()
            },
            32,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 0.01,
                payout_max_recipients_per_tick: 2,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        let pending = store.get_pending_payouts().unwrap();
        assert_eq!(pending.iter().filter(|p| p.tx_hash.is_some()).count(), 2);
        let runtime = processor.runtime_snapshot();
        assert_eq!(runtime.queued_recipient_count, 1);
        assert!(!runtime.continuation_required);
    }

    #[test]
    fn payout_schedule_preserves_cadence_across_sends_and_retries() {
        let start = Instant::now();
        let mut schedule = PayoutSchedule::new(start, Duration::from_secs(3600));
        schedule.completed(start + Duration::from_secs(60), true, false);
        assert_eq!(schedule.next_due(), start + Duration::from_secs(3600));
        schedule.completed(start + Duration::from_secs(3660), true, true);
        assert_eq!(schedule.next_due(), start + Duration::from_secs(3960));
        schedule.completed(start + Duration::from_secs(3990), true, false);
        assert_eq!(schedule.next_due(), start + Duration::from_secs(7200));
        schedule.completed(start + Duration::from_secs(11000), false, false);
        assert_eq!(schedule.next_due(), start + Duration::from_secs(11030));
    }

    #[test]
    fn fragmented_inventory_consolidates_without_dust_or_reserve_spending() {
        let mut outputs = (0..128)
            .map(|i| wallet_output(&format!("small-{i}"), 0, 100_000_000))
            .collect::<Vec<_>>();
        outputs.push(wallet_output("funding", 0, 10_000_000_000));
        outputs.push(wallet_output("dust", 0, 10));
        let picked = select_inputs_for_target(&outputs, 5_000_000_000, 0, 10_200_000_000).unwrap();
        assert_eq!(picked.len(), 3);
        assert_eq!(sum_output_amounts(&picked), 10_200_000_000);
        assert!(picked.iter().all(|o| o.txid != "dust"));
        let inventory =
            build_output_inventory(&outputs, 100_000_000, &RecentPayoutStats::default());
        assert_eq!(inventory_health_label(&inventory), "fragmented");
        assert_eq!(choose_change_split(&inventory, 10_000_000_000, true), 1);
        let small_wallet = vec![
            wallet_output("one", 0, 10_000_000_000),
            wallet_output("two", 0, 100_000_000),
        ];
        assert_eq!(
            select_inputs_for_target(&small_wallet, 5_000_000_000, 0, 20_000_000_000)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn dust_alone_does_not_trigger_consolidation() {
        let mut outputs = (0..200)
            .map(|i| wallet_output(&format!("dust-{i}"), 0, 100))
            .collect::<Vec<_>>();
        outputs.push(wallet_output("funding", 0, 10_000_000_000));
        let inventory =
            build_output_inventory(&outputs, 100_000_000, &RecentPayoutStats::default());
        assert_ne!(inventory_health_label(&inventory), "fragmented");
        assert_eq!(
            select_inputs_for_target(&outputs, 5_000_000_000, 0, 20_000_000_000)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn payout_sweep_serves_more_than_eight_batches_and_reports_blocked_balances() {
        let store = require_test_store!();
        for seed in 1..=135u8 {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending: 1_000_000,
                    paid: 0,
                })
                .unwrap();
        }
        store
            .update_balance(&Balance {
                address: "invalid-address".into(),
                pending: 123_456_789,
                paid: 0,
            })
            .unwrap();
        let totals = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let outputs = (0..20)
            .map(|i| wallet_output(&format!("funds-{i}"), 0, 100_000_000))
            .collect();
        let url = spawn_wallet_send_server(
            &test_address(200),
            outputs,
            MockAdvancedSendPolicy {
                live_recipient_totals: Some(Arc::clone(&totals)),
                fee: 1_000,
                ..Default::default()
            },
            100,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 0.01,
                payout_max_recipients_per_tick: 300,
                ..Default::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&url, "").unwrap()),
        );
        processor.send_payouts();
        // An optional self-rebalance is separate from the nine payout batches.
        assert_eq!(
            totals
                .lock()
                .iter()
                .filter(|amount| **amount == 15_000_000)
                .count(),
            9
        );
        assert_eq!(store.get_pending_payouts().unwrap().len(), 135);
        assert_eq!(
            store.get_balance("invalid-address").unwrap().pending,
            123_456_789
        );
        let runtime = processor.runtime_snapshot();
        assert_eq!(runtime.blocked_address_count, 1);
        assert_eq!(runtime.blocked_address_amount, 123_456_789);
        assert_eq!(
            runtime.blocked_by_reason["invalid_address"].amount,
            123_456_789
        );
        assert_eq!(runtime.queued_recipient_count, 0);
        assert!(!runtime.continuation_required);
    }

    #[test]
    fn provisional_shares_mature_after_delay() {
        let now = SystemTime::now();
        let mature = sample_share(
            "a1",
            10,
            SHARE_STATUS_PROVISIONAL,
            now - Duration::from_secs(20 * 60),
        );
        let fresh = sample_share(
            "a1",
            10,
            SHARE_STATUS_PROVISIONAL,
            now - Duration::from_secs(30),
        );

        assert!(is_share_payout_eligible(
            &mature,
            now,
            Duration::from_secs(15 * 60)
        ));
        assert!(!is_share_payout_eligible(
            &fresh,
            now,
            Duration::from_secs(15 * 60)
        ));
    }

    #[test]
    fn payout_weighting_includes_mature_provisional() {
        let now = SystemTime::now();
        let shares = vec![
            sample_share("a1", 10, SHARE_STATUS_VERIFIED, now),
            sample_share("a2", 10, SHARE_STATUS_VERIFIED, now),
            sample_share(
                "a2",
                100,
                SHARE_STATUS_PROVISIONAL,
                now - Duration::from_secs(20 * 60),
            ),
        ];

        let (weights, total) = weight_shares(
            &shares,
            now,
            Duration::from_secs(15 * 60),
            trust_policy(1, 3.0),
            |_| Ok(false),
        )
        .expect("weight shares");
        assert_eq!(total, 50);
        assert_eq!(weights.get("a1").copied(), Some(10));
        assert_eq!(weights.get("a2").copied(), Some(40));
    }

    /// `hours` of one address's shares ending 20 minutes ago (so all are
    /// payout-eligible), one per `spacing`, every `verified_every`-th
    /// verified, minus any verified share inside `gap` (seconds before the
    /// newest share).
    fn timeline_shares(
        miner: &str,
        now: SystemTime,
        count: u64,
        spacing: Duration,
        verified_every: u64,
        gap: Option<(u64, u64)>,
    ) -> Vec<DbShare> {
        let newest = now - Duration::from_secs(20 * 60);
        (0..count)
            .map(|i| {
                let age = spacing * (i as u32);
                let in_gap = gap.is_some_and(|(from, to)| {
                    age >= Duration::from_secs(from) && age < Duration::from_secs(to)
                });
                let status = if i % verified_every == 0 && !in_gap {
                    SHARE_STATUS_VERIFIED
                } else {
                    SHARE_STATUS_PROVISIONAL
                };
                DbShare {
                    id: i as i64 + 1,
                    ..sample_share(miner, 1, status, newest - age)
                }
            })
            .collect()
    }

    fn count_trust_policy(min_samples: u64) -> PayoutTrustPolicy {
        PayoutTrustPolicy {
            count: Some(CountPayoutRule {
                min_samples,
                sample_radius: Duration::from_secs(10 * 60),
            }),
            ..trust_policy(1, 19.0)
        }
    }

    #[test]
    fn count_policy_gives_a_well_sampled_farm_full_credit() {
        let now = SystemTime::now();
        // 6 h at ~7,100 shares/h with 1% verified: 426 samples, ~51 s apart.
        let shares = timeline_shares("farm", now, 42_600, Duration::from_millis(507), 100, None);
        let delay = Duration::from_secs(15 * 60);
        let weigh = |policy| {
            weight_shares(&shares, now, delay, policy, |_| Ok(false))
                .expect("weight shares")
                .0["farm"]
        };
        // Ratio: provisional capped at 19x verified, about 20% of the work.
        assert_eq!(weigh(trust_policy(1, 19.0)), 426 * 20);
        // Count: every provisional share has a sample within 10 minutes.
        assert_eq!(weigh(count_trust_policy(30)), 42_600);
        // Too few samples for the window: credit ramps with the sample count.
        assert_eq!(weigh(count_trust_policy(852)), 426 + (42_600 - 426) / 2);
    }

    #[test]
    fn count_policy_withholds_credit_for_unsampled_stretches() {
        let now = SystemTime::now();
        // No clean sample for 40 minutes (seconds 3,600-6,000 before the
        // newest share): shares more than 10 minutes from any sample there
        // are not covered.
        let shares = timeline_shares(
            "farm",
            now,
            42_600,
            Duration::from_millis(507),
            100,
            Some((3_600, 6_000)),
        );
        let delay = Duration::from_secs(15 * 60);
        let (weights, _) =
            weight_shares(&shares, now, delay, count_trust_policy(30), |_| Ok(false))
                .expect("weight shares");
        let weight = weights["farm"];
        let verified = shares
            .iter()
            .filter(|share| share.status == SHARE_STATUS_VERIFIED)
            .count() as u64;
        // The samples either side of the gap are 3,599.7 s and 6,033.3 s old,
        // so shares aged 4,199.7-5,433.3 s are uncovered: 2,433 of them.
        assert_eq!(42_600 - weight, 2_433);
        assert!(
            weight > verified * 20,
            "count credit still beats the ratio cap"
        );

        // A forced-verification address gets no provisional credit at all.
        let (weights, _) = weight_shares(&shares, now, delay, count_trust_policy(30), |_| Ok(true))
            .expect("weight shares");
        assert_eq!(weights["farm"], verified);
    }

    #[test]
    fn count_policy_never_pays_less_than_the_ratio_cap() {
        let now = SystemTime::now();
        // A small miner: 68 shares/h for 2 h, every 8th verified (12.5%),
        // so 17 samples, fewer than the 30 the count rule wants.
        let shares = timeline_shares("small", now, 136, Duration::from_secs(53), 8, None);
        let delay = Duration::from_secs(15 * 60);
        let ratio = weight_shares(&shares, now, delay, trust_policy(1, 19.0), |_| Ok(false))
            .expect("weight shares")
            .0["small"];
        let count = weight_shares(&shares, now, delay, count_trust_policy(30), |_| Ok(false))
            .expect("weight shares")
            .0["small"];
        assert_eq!(ratio, 136, "12.5% coverage clears the 5% ratio cap");
        assert_eq!(count, ratio);
    }

    #[test]
    fn payout_weighting_requires_verified_anchor() {
        let now = SystemTime::now();
        let shares = vec![
            sample_share("a1", 10, SHARE_STATUS_VERIFIED, now),
            sample_share(
                "a2",
                100,
                SHARE_STATUS_PROVISIONAL,
                now - Duration::from_secs(20 * 60),
            ),
        ];

        let (weights, total) = weight_shares(
            &shares,
            now,
            Duration::from_secs(15 * 60),
            trust_policy(1, 3.0),
            |_| Ok(false),
        )
        .expect("weight shares");
        assert_eq!(total, 10);
        assert_eq!(weights.get("a1").copied(), Some(10));
        assert!(!weights.contains_key("a2"));
    }

    #[test]
    fn payout_weighting_caps_provisional_share_weight() {
        let now = SystemTime::now();
        let shares = vec![
            sample_share("a2", 20, SHARE_STATUS_VERIFIED, now),
            sample_share(
                "a2",
                100,
                SHARE_STATUS_PROVISIONAL,
                now - Duration::from_secs(20 * 60),
            ),
        ];

        let (weights, total) = weight_shares(
            &shares,
            now,
            Duration::from_secs(15 * 60),
            trust_policy(1, 1.0),
            |_| Ok(false),
        )
        .expect("weight shares");
        assert_eq!(total, 40);
        assert_eq!(weights.get("a2").copied(), Some(40));
    }

    #[test]
    fn payout_weighting_zero_multiplier_counts_all_eligible_provisional_weight() {
        let now = SystemTime::now();
        let shares = vec![
            sample_share("a2", 20, SHARE_STATUS_VERIFIED, now),
            sample_share(
                "a2",
                100,
                SHARE_STATUS_PROVISIONAL,
                now - Duration::from_secs(20 * 60),
            ),
        ];

        let (weights, total) = weight_shares(
            &shares,
            now,
            Duration::from_secs(15 * 60),
            trust_policy(1, 0.0),
            |_| Ok(false),
        )
        .expect("weight shares");
        assert_eq!(total, 120);
        assert_eq!(weights.get("a2").copied(), Some(120));
    }

    #[test]
    fn payout_weighting_propagates_risk_lookup_failures() {
        let now = SystemTime::now();
        let shares = vec![sample_share("a1", 10, SHARE_STATUS_VERIFIED, now)];

        let err = weight_shares(
            &shares,
            now,
            Duration::from_secs(0),
            trust_policy(1, 0.0),
            |_| Err(anyhow::anyhow!("boom")),
        )
        .expect_err("risk lookup failure should abort weighting");
        assert!(err.to_string().contains("boom"));
    }

    #[test]
    fn payout_weighting_counts_verified_shares_but_ignores_provisional_for_force_verify() {
        let now = SystemTime::now();
        let shares = vec![
            sample_share("a1", 10, SHARE_STATUS_VERIFIED, now),
            sample_share("a2", 10, SHARE_STATUS_VERIFIED, now),
            sample_share(
                "a2",
                100,
                SHARE_STATUS_PROVISIONAL,
                now - Duration::from_secs(60 * 60),
            ),
        ];

        let (weights, total) = weight_shares(
            &shares,
            now,
            Duration::from_secs(0),
            trust_policy(1, 19.0),
            |address| Ok(address == "a2"),
        )
        .expect("weight shares");
        assert_eq!(total, 20);
        assert_eq!(weights.get("a1").copied(), Some(10));
        assert_eq!(weights.get("a2").copied(), Some(10));
    }

    #[test]
    fn weighted_allocation_distributes_full_amount() {
        let store = require_test_store!();
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new("http://127.0.0.1:1", "").expect("node")),
        );

        let mut credits = HashMap::<String, u64>::new();
        processor
            .allocate_weighted_credits(
                HashMap::from([("a1".to_string(), 1), ("a2".to_string(), 1)]),
                2,
                3,
                &mut credits,
            )
            .expect("allocate");

        let total = credits.values().copied().sum::<u64>();
        assert_eq!(total, 3);
    }

    #[test]
    fn solo_blocks_pay_only_their_finder_and_solo_shares_stay_out_of_pplns() {
        let store = require_test_store!();
        let cfg = Config {
            pplns_window_duration: "24h".to_string(),
            provisional_share_delay: "0s".to_string(),
            payout_min_verified_shares: 0,
            pool_fee_pct: 1.0,
            pool_fee_wallet_address: "pool-fee".to_string(),
            ..Config::default()
        };
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new("http://127.0.0.1:1", "").expect("node")),
        );

        let share_time = UNIX_EPOCH + Duration::from_secs(6_000_000);
        for (nonce, miner, solo) in [(1u64, "pplns-miner", false), (2, "solo-miner", true)] {
            store
                .add_share(crate::engine::ShareRecord {
                    job_id: format!("solo-test-{nonce}"),
                    miner: miner.to_string(),
                    worker: "rig".to_string(),
                    difficulty: 5,
                    nonce,
                    status: SHARE_STATUS_VERIFIED,
                    was_sampled: true,
                    block_hash: None,
                    claimed_hash: None,
                    reject_reason: None,
                    created_at: share_time,
                    solo,
                })
                .expect("add share");
        }
        let block = |height: u64, finder: &str, solo: bool| DbBlock {
            height,
            hash: format!("solo-test-block-{height}"),
            difficulty: 1,
            finder: finder.to_string(),
            finder_worker: "rig".to_string(),
            reward: 10_000,
            timestamp: share_time + Duration::from_secs(30),
            confirmed: true,
            orphaned: false,
            paid_out: false,
            effort_pct: None,
            solo,
        };
        // A PPLNS block found by the solo miner's address still pays PPLNS.
        store
            .add_block(&block(700, "solo-miner", false))
            .expect("add pplns block");
        store
            .add_block(&block(701, "solo-miner", true))
            .expect("add solo block");
        assert!(store.get_block(701).expect("read").expect("block").solo);
        assert!(!store.get_block(700).expect("read").expect("block").solo);

        processor.distribute_rewards();

        // PPLNS block: all 9,900 to the PPLNS share; the solo share earns nothing.
        // Solo block: 9,900 to its finder.
        assert_eq!(
            store.get_balance("pplns-miner").expect("balance").pending,
            9_900
        );
        assert_eq!(
            store.get_balance("solo-miner").expect("balance").pending,
            9_900
        );
        assert_eq!(store.get_balance("pool-fee").expect("balance").pending, 200);
        for height in [700, 701] {
            assert!(
                store
                    .get_block(height)
                    .expect("read")
                    .expect("block")
                    .paid_out
            );
        }
    }

    #[test]
    fn build_pplns_credits_replays_zero_weight_window_and_persists_verification() {
        let store = require_test_store!();
        let cfg = Config {
            pplns_window_duration: "24h".to_string(),
            provisional_share_delay: "0s".to_string(),
            payout_min_verified_shares: 1,
            ..Config::default()
        };

        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new("http://127.0.0.1:1", "").expect("node")),
        );

        let share_time = UNIX_EPOCH + Duration::from_secs(5_000_000);
        store
            .add_share_with_replay(
                crate::engine::ShareRecord {
                    job_id: "replay-job".to_string(),
                    miner: "miner-a".to_string(),
                    worker: "wa".to_string(),
                    difficulty: 1,
                    nonce: 7,
                    status: SHARE_STATUS_PROVISIONAL,
                    was_sampled: false,
                    block_hash: None,
                    claimed_hash: None,
                    reject_reason: None,
                    created_at: share_time,
                    solo: false,
                },
                Some(ShareReplayData {
                    job_id: "replay-job".to_string(),
                    header_base: vec![0; 92],
                    network_target: [0xff; 32],
                    created_at: share_time,
                }),
            )
            .expect("add replayable share");

        let credits = processor
            .build_pplns_credits(
                &DbBlock {
                    height: 500,
                    hash: "blk-replay".to_string(),
                    difficulty: 1,
                    finder: "miner-a".to_string(),
                    finder_worker: "wa".to_string(),
                    reward: 1_000,
                    timestamp: share_time + Duration::from_secs(30),
                    confirmed: true,
                    orphaned: false,
                    paid_out: false,
                    effort_pct: None,
                    solo: false,
                },
                1_000,
            )
            .expect("build credits");
        assert_eq!(credits.get("miner-a").copied(), Some(1_000));

        let persisted = store
            .get_recent_shares(10)
            .expect("recent shares")
            .into_iter()
            .find(|share| share.job_id == "replay-job")
            .expect("persisted replay share");
        assert_eq!(persisted.status, SHARE_STATUS_VERIFIED);
        assert!(persisted.was_sampled);
    }

    #[test]
    fn build_pplns_credits_errors_when_zero_weight_window_has_no_replay_data() {
        let store = require_test_store!();
        let cfg = Config {
            pplns_window_duration: "24h".to_string(),
            provisional_share_delay: "0s".to_string(),
            payout_min_verified_shares: 1,
            ..Config::default()
        };

        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new("http://127.0.0.1:1", "").expect("node")),
        );

        let share_time = UNIX_EPOCH + Duration::from_secs(5_100_000);
        store
            .add_share(crate::engine::ShareRecord {
                job_id: "missing-replay-job".to_string(),
                miner: "miner-a".to_string(),
                worker: "wa".to_string(),
                difficulty: 1,
                nonce: 8,
                status: SHARE_STATUS_PROVISIONAL,
                was_sampled: false,
                block_hash: None,
                claimed_hash: None,
                reject_reason: None,
                created_at: share_time,
                solo: false,
            })
            .expect("add provisional share");

        let err = processor
            .build_pplns_credits(
                &DbBlock {
                    height: 501,
                    hash: "blk-missing-replay".to_string(),
                    difficulty: 1,
                    finder: "miner-a".to_string(),
                    finder_worker: "wa".to_string(),
                    reward: 1_000,
                    timestamp: share_time + Duration::from_secs(30),
                    confirmed: true,
                    orphaned: false,
                    paid_out: false,
                    effort_pct: None,
                    solo: false,
                },
                1_000,
            )
            .expect_err("missing replay data should block payout");
        assert!(err.to_string().contains("missing replay data"));
    }

    #[test]
    fn replay_rejects_candidate_share_that_fails_network_target() {
        let store = require_test_store!();
        let share_time = UNIX_EPOCH + Duration::from_secs(5_200_000);
        store
            .add_share_with_replay(
                crate::engine::ShareRecord {
                    job_id: "candidate-replay-job".to_string(),
                    miner: "miner-a".to_string(),
                    worker: "wa".to_string(),
                    difficulty: 1,
                    nonce: 9,
                    status: SHARE_STATUS_PROVISIONAL,
                    was_sampled: false,
                    block_hash: Some("candidate-hash".to_string()),
                    claimed_hash: None,
                    reject_reason: None,
                    created_at: share_time,
                    solo: false,
                },
                Some(ShareReplayData {
                    job_id: "candidate-replay-job".to_string(),
                    header_base: vec![0; 92],
                    network_target: [0u8; 32],
                    created_at: share_time,
                }),
            )
            .expect("add candidate share");

        let mut shares = store.get_recent_shares(10).expect("recent shares");
        let err = recover_share_window_by_replay(
            &store,
            &mut shares,
            share_time + Duration::from_secs(30),
            Duration::ZERO,
            false,
        )
        .expect_err("candidate replay mismatch should abort");
        assert!(err.to_string().contains("candidate share"));
    }

    #[test]
    fn payout_candidates_promote_longest_waiting_after_threshold() {
        let now = SystemTime::now();
        let mut candidates = vec![
            candidate("a-fast", 500, Duration::from_secs(30 * 60)),
            candidate("a-old", 100, Duration::from_secs(2 * 60 * 60)),
            candidate("a-older", 200, Duration::from_secs(90 * 60)),
        ];

        sort_payout_candidates(&mut candidates, now, Duration::from_secs(60 * 60));

        let ordered = candidates
            .into_iter()
            .map(|candidate| candidate.balance.address)
            .collect::<Vec<_>>();
        assert_eq!(ordered, vec!["a-old", "a-older", "a-fast"]);
    }

    #[test]
    fn payout_candidates_fall_back_to_amount_before_threshold() {
        let now = SystemTime::now();
        let mut candidates = vec![
            candidate("a-big", 500, Duration::from_secs(30 * 60)),
            candidate("a-small", 100, Duration::from_secs(50 * 60)),
        ];

        sort_payout_candidates(&mut candidates, now, Duration::from_secs(60 * 60));

        let ordered = candidates
            .into_iter()
            .map(|candidate| candidate.balance.address)
            .collect::<Vec<_>>();
        assert_eq!(ordered, vec!["a-small", "a-big"]);
    }

    #[test]
    fn payout_interval_is_bounded_to_safe_minimum() {
        assert_eq!(
            bounded_payout_interval(Duration::from_secs(0)),
            Duration::from_secs(1)
        );
        assert_eq!(
            bounded_payout_interval(Duration::from_millis(10)),
            Duration::from_secs(1)
        );
        assert_eq!(
            bounded_payout_interval(Duration::from_secs(30)),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn payout_maintenance_interval_stays_fast_even_with_slow_send_cadence() {
        assert_eq!(
            bounded_payout_maintenance_interval(Duration::from_secs(0)),
            Duration::from_secs(1)
        );
        assert_eq!(
            bounded_payout_maintenance_interval(Duration::from_secs(10)),
            Duration::from_secs(10)
        );
        assert_eq!(
            bounded_payout_maintenance_interval(Duration::from_secs(60 * 60)),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn on_chain_unreconciled_completed_payout_rows_do_not_block_new_sends() {
        let rows = vec![
            sample_unreconciled_completed_payout_row(1, "tx-on-chain"),
            sample_unreconciled_completed_payout_row(2, "tx-on-chain"),
            sample_unreconciled_completed_payout_row(3, "tx-also-on-chain"),
        ];

        let summary = summarize_missing_completed_payout_rows(&rows, |tx_hash| {
            Ok(Some(TxStatus {
                confirmations: if tx_hash == "tx-on-chain" { 3 } else { 1 },
                in_mempool: false,
            }))
        })
        .expect("summarize missing completed payouts");

        assert_eq!(summary.issue_count, 0);
        assert_eq!(summary.row_count, 0);
    }

    #[test]
    fn missing_completed_payout_rows_still_block_new_sends() {
        let rows = vec![
            sample_unreconciled_completed_payout_row(1, "tx-missing"),
            sample_unreconciled_completed_payout_row(2, "tx-missing"),
            sample_unreconciled_completed_payout_row(3, "tx-present"),
            sample_unreconciled_completed_payout_row(4, "tx-other-missing"),
        ];

        let summary = summarize_missing_completed_payout_rows(&rows, |tx_hash| {
            Ok(match tx_hash {
                "tx-present" => Some(TxStatus {
                    confirmations: 2,
                    in_mempool: false,
                }),
                _ => None,
            })
        })
        .expect("summarize missing completed payouts");

        assert_eq!(summary.issue_count, 2);
        assert_eq!(summary.row_count, 3);
    }

    #[test]
    fn payouts_are_skipped_while_syncing() {
        let status = NodeStatus {
            peers: 1,
            chain_height: 100,
            best_hash: String::new(),
            mempool_size: 0,
            mempool_generation: None,
            syncing: true,
            current_process_block: None,
            last_process_block: None,
        };
        assert!(!daemon_ready_for_payouts(&status));

        let status_ready = NodeStatus {
            syncing: false,
            ..status
        };
        assert!(daemon_ready_for_payouts(&status_ready));
    }

    #[test]
    fn permanent_wallet_send_errors_drop_pending_payout() {
        let invalid = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 400,
            body: r#"{"error":"invalid address"}"#.to_string(),
        });
        assert!(should_drop_pending_payout(&invalid));

        let self_send = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 400,
            body: r#"{"error":"self-sends are temporarily disabled"}"#.to_string(),
        });
        assert!(should_drop_pending_payout(&self_send));

        let transient = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 429,
            body: r#"{"error":"send rate limit exceeded"}"#.to_string(),
        });
        assert!(!should_drop_pending_payout(&transient));
    }

    #[test]
    fn wallet_liquidity_errors_are_treated_as_retryable() {
        let insufficient = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 400,
            body: r#"{"error":"insufficient funds after fee adjustment: have 100 need 110"}"#
                .to_string(),
        });
        assert!(is_wallet_liquidity_error(&insufficient));

        let no_outputs = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 400,
            body: r#"{"error":"insufficient funds: no spendable outputs"}"#.to_string(),
        });
        assert!(is_wallet_liquidity_error(&no_outputs));
    }

    #[test]
    fn wallet_send_busy_errors_are_treated_as_retryable() {
        let busy = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 429,
            body: r#"{"error":"send busy, retry later"}"#.to_string(),
        });
        assert_eq!(
            classify_wallet_send_error(&busy),
            WalletSendFailure::NotProcessed
        );

        let rate_limited = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send".to_string(),
            status_code: 429,
            body: r#"{"error":"send rate limit exceeded"}"#.to_string(),
        });
        assert_eq!(
            classify_wallet_send_error(&rate_limited),
            WalletSendFailure::NotProcessed
        );
    }

    #[test]
    fn wallet_double_spend_rejections_are_treated_as_retryable() {
        let key_image = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send/advanced".to_string(),
            status_code: 409,
            body: r#"{"error":"mempool rejected: validation failed: input 0: key image already spent (double-spend)"}"#.to_string(),
        });
        assert_eq!(
            classify_wallet_send_error(&key_image),
            WalletSendFailure::StaleInputs
        );

        let spent_output = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send/advanced".to_string(),
            status_code: 400,
            body: r#"{"error":"input 0: output already spent"}"#.to_string(),
        });
        assert_eq!(
            classify_wallet_send_error(&spent_output),
            WalletSendFailure::StaleInputs
        );
    }

    #[test]
    fn wallet_noncanonical_ring_member_rejections_are_treated_as_retryable() {
        let noncanonical = anyhow::anyhow!(HttpError {
            path: "/api/wallet/send/advanced".to_string(),
            status_code: 422,
            body: r#"{"error":"mempool rejected: validation failed: input 0 ring member 4: not a canonical on-chain output"}"#.to_string(),
        });
        assert_eq!(
            classify_wallet_send_error(&noncanonical),
            WalletSendFailure::NotProcessed
        );
    }

    #[test]
    fn wallet_send_connect_errors_are_treated_as_not_processed() {
        use anyhow::Context as _;

        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_millis(50))
            .build()
            .expect("build reqwest client");
        let err = client
            .post("http://127.0.0.1:1")
            .send()
            .context("POST /api/wallet/send/advanced")
            .expect_err("send to closed port should fail");

        assert_eq!(
            classify_wallet_send_error(&err),
            WalletSendFailure::NotProcessed
        );
    }

    #[test]
    fn wallet_send_timeouts_have_unknown_outcome() {
        use anyhow::Context as _;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind silent server");
        let addr = listener.local_addr().expect("silent server addr");
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept request");
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            thread::sleep(Duration::from_millis(500));
        });
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_millis(100))
            .build()
            .expect("build reqwest client");
        let err = client
            .post(format!("http://{addr}/api/wallet/send/advanced"))
            .body("{}")
            .send()
            .context("POST /api/wallet/send/advanced")
            .expect_err("silent daemon should time out");
        server.join().expect("join silent server");

        assert_eq!(classify_wallet_send_error(&err), WalletSendFailure::Unknown);
    }

    #[test]
    fn wallet_send_reset_after_request_has_unknown_outcome() {
        use anyhow::Context as _;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind reset server");
        let addr = listener.local_addr().expect("reset server addr");
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept request");
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            drop(stream);
        });
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("build reqwest client");
        let err = client
            .post(format!("http://{addr}/api/wallet/send/advanced"))
            .body("{}")
            .send()
            .context("POST /api/wallet/send/advanced")
            .expect_err("closed connection should fail");
        server.join().expect("join reset server");

        assert_eq!(classify_wallet_send_error(&err), WalletSendFailure::Unknown);
    }

    #[test]
    fn ambiguous_wallet_send_responses_have_unknown_outcome() {
        for (status_code, body) in [
            (502, "<html>502 Bad Gateway</html>"),
            (504, "<html>504 Gateway Time-out</html>"),
            (500, r#"{"error":"internal error"}"#),
            (409, r#"{"error":"idempotency key in progress"}"#),
            (
                409,
                r#"{"error":"idempotency key reuse with different request"}"#,
            ),
            (429, r#"{"error":"too many requests"}"#),
        ] {
            let err = anyhow::anyhow!(HttpError {
                path: "/api/wallet/send/advanced".to_string(),
                status_code,
                body: body.to_string(),
            });
            assert_eq!(
                classify_wallet_send_error(&err),
                WalletSendFailure::Unknown,
                "{status_code} {body}"
            );
        }

        let decode = serde_json::from_str::<serde_json::Value>("not json")
            .map_err(anyhow::Error::from)
            .map_err(|err| err.context("decode JSON response for POST /api/wallet/send/advanced"))
            .expect_err("garbage body should fail to decode");
        assert_eq!(
            classify_wallet_send_error(&decode),
            WalletSendFailure::Unknown
        );
    }

    #[test]
    fn stale_prebroadcast_pending_payouts_are_held_for_reconciliation_after_retry_grace() {
        let now = SystemTime::now();
        let stale = PendingPayout {
            address: "addr1".to_string(),
            amount: 100,
            initiated_at: now - Duration::from_secs(2 * 60 * 60),
            send_started_at: Some(now - Duration::from_secs(16 * 60)),
            tx_hash: None,
            fee: None,
            sent_at: None,
            batch_id: None,
            send_daemon: None,
        };
        assert!(has_stale_unknown_broadcast_outcome(&stale, now));

        let fresh = PendingPayout {
            send_started_at: Some(now - Duration::from_secs(5 * 60)),
            ..stale.clone()
        };
        assert!(!has_stale_unknown_broadcast_outcome(&fresh, now));

        let broadcast = PendingPayout {
            tx_hash: Some("tx-1".to_string()),
            ..stale
        };
        assert!(!has_stale_unknown_broadcast_outcome(&broadcast, now));
    }

    #[test]
    fn recovered_wallet_send_loads_batch_from_daemon_idempotency_journal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("send-idempotency.json");
        let batch_id = "batch-1";
        let journal_key = format!("send-advanced:{}", payout_batch_idempotency_key(batch_id));
        let body = serde_json::json!({
            "txid": "tx-recovered",
            "dry_run": false,
            "fee": 17u64,
            "recipients": [
                {"address": "addr-b", "amount": 200u64},
                {"address": "addr-a", "amount": 100u64},
                {"address": "addr-b", "amount": 50u64}
            ]
        });
        let journal = serde_json::json!({
            "entries": {
                journal_key: {
                    "status": 200,
                    "body_base64": BASE64_STANDARD.encode(body.to_string())
                }
            }
        });
        fs::write(&path, journal.to_string()).expect("write idempotency journal");

        let recovered = load_recovered_wallet_send_for_batch(&path, batch_id)
            .expect("load recovered send")
            .expect("recovered send");

        assert_eq!(
            recovered,
            RecoveredWalletSend {
                txid: "tx-recovered".to_string(),
                fee: 17,
                recipients: vec![("addr-a".to_string(), 100), ("addr-b".to_string(), 250)],
            }
        );
    }

    #[test]
    fn recovered_wallet_send_must_match_pending_batch() {
        let recovered = RecoveredWalletSend {
            txid: "tx-recovered".to_string(),
            fee: 17,
            recipients: vec![("addr-a".to_string(), 100), ("addr-b".to_string(), 200)],
        };
        let pending = vec![
            PendingPayout {
                address: "addr-b".to_string(),
                amount: 200,
                initiated_at: SystemTime::now(),
                send_started_at: None,
                tx_hash: None,
                fee: None,
                sent_at: None,
                batch_id: Some("batch-1".to_string()),
                send_daemon: None,
            },
            PendingPayout {
                address: "addr-a".to_string(),
                amount: 100,
                initiated_at: SystemTime::now(),
                send_started_at: None,
                tx_hash: None,
                fee: None,
                sent_at: None,
                batch_id: Some("batch-1".to_string()),
                send_daemon: None,
            },
        ];
        validate_recovered_wallet_send_matches_pending(&recovered, &pending)
            .expect("matching recovered send");

        let mismatched = RecoveredWalletSend {
            recipients: vec![("addr-a".to_string(), 101), ("addr-b".to_string(), 200)],
            ..recovered
        };
        assert!(validate_recovered_wallet_send_matches_pending(&mismatched, &pending).is_err());
    }

    #[test]
    fn completed_send_status_recovers_unknown_payout_batch() {
        let store = require_test_store!();
        store
            .update_balance(&Balance {
                address: "addr1".to_string(),
                pending: 100,
                paid: 0,
            })
            .expect("seed balance");
        store
            .create_pending_payout("addr1", 100)
            .expect("create pending payout");
        store
            .mark_pending_payouts_send_started_batch(&[("addr1".to_string(), 100)], "batch-1", None)
            .expect("freeze pending payout");
        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");

        let idem = payout_batch_idempotency_key("batch-1");
        let route = format!("/api/wallet/send/advanced/status?idempotency_key={idem}");
        let base_url = spawn_json_router_server(
            HashMap::from([(
                route,
                r#"{"state":"completed","original_status":200,"result":{"txid":"tx-status","fee":2}}"#
                    .to_string(),
            )]),
            1,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-1", &[pending])
            .expect("recover from send status");
        let UnknownBroadcastRecovery::Broadcast(recorded) = recovered else {
            panic!("expected broadcast recovery");
        };
        assert_eq!(recorded.len(), 1);

        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");
        assert_eq!(pending.tx_hash.as_deref(), Some("tx-status"));
        assert_eq!(pending.fee, Some(2));
        assert!(pending.sent_at.is_some());
    }

    #[test]
    fn accepted_send_status_recovers_unknown_batch_from_wallet_sends() {
        let store = require_test_store!();
        store
            .update_balance(&Balance {
                address: "addr1".to_string(),
                pending: 100,
                paid: 0,
            })
            .expect("seed balance");
        store
            .create_pending_payout("addr1", 100)
            .expect("create pending payout");
        store
            .mark_pending_payouts_send_started_batch(&[("addr1".to_string(), 100)], "batch-1", None)
            .expect("freeze pending payout");
        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");

        let idem = payout_batch_idempotency_key("batch-1");
        let status_route = format!("/api/wallet/send/advanced/status?idempotency_key={idem}");
        let sends_route = "/api/wallet/sends?limit=500&offset=0&order=desc".to_string();
        let send_timestamp = system_time_unix_seconds(SystemTime::now());
        let sends_body = format!(
            r#"{{"total":1,"sends":[{{"txid":"tx-history","timestamp":{send_timestamp},"chain_state":"mempool","confirmations":0,"in_mempool":true,"fee":4,"total_amount":100,"recipients":[{{"address":"addr1","amount":100}}]}}]}}"#
        );
        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    status_route,
                    r#"{"state":"accepted","original_status":202,"result":null}"#.to_string(),
                ),
                (sends_route, sends_body),
            ]),
            2,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-1", &[pending])
            .expect("recover from send history");
        let UnknownBroadcastRecovery::Broadcast(recorded) = recovered else {
            panic!("expected broadcast recovery");
        };
        assert_eq!(recorded.len(), 1);

        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");
        assert_eq!(pending.tx_hash.as_deref(), Some("tx-history"));
        assert_eq!(pending.fee, Some(4));
        assert!(pending.sent_at.is_some());
    }

    #[test]
    fn accepted_send_status_without_wallet_send_holds_unknown_batch() {
        let store = require_test_store!();
        store
            .update_balance(&Balance {
                address: "addr1".to_string(),
                pending: 100,
                paid: 0,
            })
            .expect("seed balance");
        store
            .create_pending_payout("addr1", 100)
            .expect("create pending payout");
        store
            .mark_pending_payouts_send_started_batch(&[("addr1".to_string(), 100)], "batch-1", None)
            .expect("freeze pending payout");
        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");

        let idem = payout_batch_idempotency_key("batch-1");
        let status_route = format!("/api/wallet/send/advanced/status?idempotency_key={idem}");
        let sends_route = "/api/wallet/sends?limit=500&offset=0&order=desc".to_string();
        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    status_route,
                    r#"{"state":"accepted","original_status":202,"result":null}"#.to_string(),
                ),
                (sends_route, r#"{"total":0,"sends":[]}"#.to_string()),
            ]),
            2,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-1", &[pending])
            .expect("recover unresolved send");
        assert!(matches!(recovered, UnknownBroadcastRecovery::Unresolved));

        let pending = store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .expect("pending payout exists");
        assert!(
            pending.send_started_at.is_some(),
            "accepted sends must not be resent"
        );
        assert_eq!(pending.batch_id.as_deref(), Some("batch-1"));
    }

    struct DaemonInstanceFixture {
        _dir: tempfile::TempDir,
        active_cookie: PathBuf,
        primary: PathBuf,
        standby: PathBuf,
    }

    impl DaemonInstanceFixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let primary = dir.path().join("primary");
            let standby = dir.path().join("standby");
            for instance in [&primary, &standby] {
                fs::create_dir_all(instance).expect("instance dir");
                fs::write(instance.join("api.cookie"), "token\n").expect("cookie");
            }
            let active_cookie = dir.path().join("daemon-active.api.cookie");
            std::os::unix::fs::symlink(primary.join("api.cookie"), &active_cookie)
                .expect("active cookie symlink");
            Self {
                _dir: dir,
                active_cookie,
                primary,
                standby,
            }
        }

        fn cut_over_to_standby(&self) {
            fs::remove_file(&self.active_cookie).expect("remove active cookie");
            std::os::unix::fs::symlink(self.standby.join("api.cookie"), &self.active_cookie)
                .expect("switch active cookie");
        }

        fn identity(path: &Path) -> String {
            fs::canonicalize(path)
                .expect("canonical instance")
                .to_string_lossy()
                .into_owned()
        }

        fn node(&self, base_url: &str) -> Arc<NodeClient> {
            Arc::new(
                NodeClient::new(base_url, self.active_cookie.to_str().expect("utf8 path"))
                    .expect("node"),
            )
        }
    }

    fn frozen_single_payout(
        store: &Arc<PoolStore>,
        address: &str,
        batch_id: &str,
        send_daemon: Option<&str>,
    ) -> PendingPayout {
        store
            .update_balance(&Balance {
                address: address.to_string(),
                pending: 100,
                paid: 0,
            })
            .expect("seed balance");
        store
            .create_pending_payout(address, 100)
            .expect("create pending payout");
        store
            .mark_pending_payouts_send_started_batch(
                &[(address.to_string(), 100)],
                batch_id,
                send_daemon,
            )
            .expect("freeze pending payout");
        store
            .get_pending_payout(address)
            .expect("lookup pending payout")
            .expect("pending payout exists")
    }

    fn not_found_status_server(batch_id: &str) -> String {
        let idem = payout_batch_idempotency_key(batch_id);
        spawn_json_router_server(
            HashMap::from([
                (
                    format!("/api/wallet/send/advanced/status?idempotency_key={idem}"),
                    r#"{"state":"not_found"}"#.to_string(),
                ),
                (
                    "/api/wallet/sends?limit=500&offset=0&order=desc".to_string(),
                    r#"{"total":0,"sends":[]}"#.to_string(),
                ),
            ]),
            4,
        )
    }

    #[test]
    fn not_found_send_status_resets_only_when_answered_by_the_sending_daemon() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let primary = DaemonInstanceFixture::identity(&daemons.primary);
        assert_eq!(
            daemons
                .node("http://127.0.0.1:1")
                .daemon_instance_identity(),
            Some(primary.clone())
        );

        let pending = frozen_single_payout(&store, "addr-same", "batch-same", Some(&primary));
        assert_eq!(pending.send_daemon.as_deref(), Some(primary.as_str()));
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&not_found_status_server("batch-same")),
        );
        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-same", &[pending])
            .expect("recover");
        assert!(matches!(recovered, UnknownBroadcastRecovery::ResetForRetry));
        let reset = store.get_pending_payout("addr-same").unwrap().unwrap();
        assert!(reset.send_started_at.is_none());
        assert!(reset.send_daemon.is_none());
    }

    #[test]
    fn not_found_send_status_after_cutover_holds_batch() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let primary = DaemonInstanceFixture::identity(&daemons.primary);
        let pending = frozen_single_payout(&store, "addr-moved", "batch-moved", Some(&primary));
        daemons.cut_over_to_standby();

        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&not_found_status_server("batch-moved")),
        );
        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-moved", &[pending])
            .expect("recover");
        assert!(matches!(recovered, UnknownBroadcastRecovery::Unresolved));
        let held = store.get_pending_payout("addr-moved").unwrap().unwrap();
        assert!(
            held.send_started_at.is_some(),
            "a standby's not_found must not resend"
        );
        assert_eq!(held.batch_id.as_deref(), Some("batch-moved"));
    }

    #[test]
    fn not_found_send_status_after_cutover_recovers_from_sending_daemon_journal() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let primary = DaemonInstanceFixture::identity(&daemons.primary);
        let pending = frozen_single_payout(&store, "addr-journal", "batch-journal", Some(&primary));
        let journal_key = format!(
            "send-advanced:{}",
            payout_batch_idempotency_key("batch-journal")
        );
        let body = serde_json::json!({
            "txid": "tx-from-primary-journal",
            "dry_run": false,
            "fee": 3u64,
            "recipients": [{"address": "addr-journal", "amount": 100u64}]
        });
        fs::write(
            daemons.primary.join("send-idempotency.json"),
            serde_json::json!({
                "entries": {
                    journal_key: {
                        "status": 200,
                        "body_base64": BASE64_STANDARD.encode(body.to_string())
                    }
                }
            })
            .to_string(),
        )
        .expect("write primary journal");
        daemons.cut_over_to_standby();

        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&not_found_status_server("batch-journal")),
        );
        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-journal", &[pending])
            .expect("recover");
        assert!(matches!(recovered, UnknownBroadcastRecovery::Broadcast(_)));
        let recorded = store.get_pending_payout("addr-journal").unwrap().unwrap();
        assert_eq!(recorded.tx_hash.as_deref(), Some("tx-from-primary-journal"));
    }

    #[test]
    fn not_found_send_status_for_legacy_batch_without_send_daemon_holds_batch() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let pending = frozen_single_payout(&store, "addr-legacy", "batch-legacy", None);
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&not_found_status_server("batch-legacy")),
        );
        let recovered = processor
            .recover_pending_batch_from_daemon_idempotency("batch-legacy", &[pending])
            .expect("recover");
        assert!(matches!(recovered, UnknownBroadcastRecovery::Unresolved));
        assert!(store
            .get_pending_payout("addr-legacy")
            .unwrap()
            .unwrap()
            .send_started_at
            .is_some());
    }

    #[test]
    fn broadcast_batch_unknown_to_a_different_daemon_is_not_reset() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let primary = DaemonInstanceFixture::identity(&daemons.primary);
        frozen_single_payout(&store, "addr-tx", "batch-tx", Some(&primary));
        store
            .record_pending_payout_batch_broadcast(
                &[PendingPayoutBatchMember {
                    address: "addr-tx".to_string(),
                    amount: 100,
                    fee: 1,
                }],
                "batch-tx",
                "tx-broadcast-by-primary",
            )
            .expect("record broadcast");
        let mut entries = vec![store.get_pending_payout("addr-tx").unwrap().unwrap()];
        entries[0].sent_at = Some(SystemTime::now() - Duration::from_secs(20 * 60));

        // Same daemon that broadcast it no longer knows the tx: reset (as before).
        // After a cutover the standby not knowing it proves nothing: hold.
        daemons.cut_over_to_standby();
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&spawn_json_router_server(HashMap::new(), 4)),
        );
        processor
            .reconcile_pending_batch(&entries)
            .expect("reconcile broadcast batch");
        let held = store.get_pending_payout("addr-tx").unwrap().unwrap();
        assert_eq!(held.tx_hash.as_deref(), Some("tx-broadcast-by-primary"));
        assert!(held.send_started_at.is_some());
    }

    #[test]
    fn broadcast_batch_missing_from_its_sending_daemon_is_reset_after_grace() {
        let store = require_test_store!();
        let daemons = DaemonInstanceFixture::new();
        let primary = DaemonInstanceFixture::identity(&daemons.primary);
        frozen_single_payout(&store, "addr-gone", "batch-gone", Some(&primary));
        store
            .record_pending_payout_batch_broadcast(
                &[PendingPayoutBatchMember {
                    address: "addr-gone".to_string(),
                    amount: 100,
                    fee: 1,
                }],
                "batch-gone",
                "tx-dropped",
            )
            .expect("record broadcast");
        let mut entries = vec![store.get_pending_payout("addr-gone").unwrap().unwrap()];
        entries[0].sent_at = Some(SystemTime::now() - Duration::from_secs(20 * 60));

        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            daemons.node(&spawn_json_router_server(HashMap::new(), 4)),
        );
        processor
            .reconcile_pending_batch(&entries)
            .expect("reconcile broadcast batch");
        let reset = store.get_pending_payout("addr-gone").unwrap().unwrap();
        assert!(reset.tx_hash.is_none());
        assert!(reset.send_started_at.is_none());
    }

    #[test]
    fn daemon_instance_identity_follows_the_active_cookie_symlink() {
        let daemons = DaemonInstanceFixture::new();
        let node = daemons.node("http://127.0.0.1:1");
        assert_eq!(
            node.daemon_instance_identity(),
            Some(DaemonInstanceFixture::identity(&daemons.primary))
        );
        daemons.cut_over_to_standby();
        assert_eq!(
            node.daemon_instance_identity(),
            Some(DaemonInstanceFixture::identity(&daemons.standby))
        );
        assert_eq!(
            NodeClient::new("http://127.0.0.1:1", "")
                .expect("node")
                .daemon_instance_identity(),
            None
        );
    }

    #[test]
    fn payout_idempotency_key_uses_send_attempt_timestamp() {
        let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let first = PendingPayout {
            address: "addr1".to_string(),
            amount: 100,
            initiated_at: base,
            send_started_at: Some(base + Duration::from_secs(5)),
            tx_hash: None,
            fee: None,
            sent_at: None,
            batch_id: None,
            send_daemon: None,
        };
        let second = PendingPayout {
            send_started_at: Some(base + Duration::from_secs(15)),
            ..first.clone()
        };

        assert_ne!(
            payout_idempotency_key(&first),
            payout_idempotency_key(&second)
        );
        assert_eq!(
            payout_idempotency_key(&first),
            payout_idempotency_key(&first.clone())
        );
    }

    #[test]
    fn allocate_batch_fees_preserves_total_fee() {
        let candidates = vec![
            candidate("addr1", 100, Duration::from_secs(60)),
            candidate("addr2", 200, Duration::from_secs(120)),
            candidate("addr3", 300, Duration::from_secs(180)),
        ];

        let allocated = allocate_batch_fees(&candidates, 17);
        let total_allocated = allocated
            .iter()
            .fold(0u64, |acc, member| acc.saturating_add(member.fee));

        assert_eq!(allocated.len(), 3);
        assert_eq!(total_allocated, 17);
        assert_eq!(allocated[0].fee, 2);
        assert_eq!(allocated[1].fee, 5);
        assert_eq!(allocated[2].fee, 10);
    }

    #[test]
    fn payout_memo_plan_serializes_exact_destination_and_respects_floor() {
        let outputs = vec![wallet_output("out-1", 0, 200_000_000)];
        let base_url = spawn_wallet_send_server(
            &test_address(98),
            outputs.clone(),
            MockAdvancedSendPolicy {
                expected_memo_hex: Some("4944303031"),
                ..MockAdvancedSendPolicy::default()
            },
            8,
        );
        let node = NodeClient::new(&base_url, "").unwrap();
        let inventory = build_output_inventory(&outputs, 1_000_000, &RecentPayoutStats::default());
        let destination =
            pool_common::destination::PayoutDestination::new(&test_address(99), Some("ID001"))
                .unwrap();
        let mut recipient = candidate(
            &destination.account_id(),
            100_000_000,
            Duration::from_secs(60),
        );
        recipient.destination = destination.clone();
        recipient.minimum = 100_000_000;
        let plan = plan_payout_batch_with_node(
            &node,
            &[recipient.clone()],
            &outputs,
            &inventory,
            200_000_000,
            true,
        )
        .unwrap();
        let wire = serde_json::to_value(
            plan.recipients
                .iter()
                .map(PayoutCandidate::wallet_recipient)
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(wire[0]["address"], destination.address);
        assert_eq!(wire[0]["memo_hex"], hex::encode("ID001"));
        assert_eq!(wire[0]["amount"], 100_000_000);
        assert!(find_reduced_payout_amount_for_liquidity(
            &node,
            &recipient,
            &outputs,
            &inventory,
            200_000_000,
            1_000_000,
            true
        )
        .is_none());
        recipient.pending.amount -= 1;
        assert!(plan_payout_batch_with_node(
            &node,
            &[recipient],
            &outputs,
            &inventory,
            200_000_000,
            true
        )
        .is_none());
    }

    #[test]
    fn reduced_payout_amount_fits_when_full_pending_amount_does_not() {
        let outputs = vec![
            wallet_output("out-1", 0, 100_000_000),
            wallet_output("out-2", 0, 50_000_000),
            wallet_output("out-3", 0, 50_000_000),
        ];
        let base_url = spawn_wallet_send_server(
            &test_address(98),
            outputs.clone(),
            MockAdvancedSendPolicy {
                preview_recipient_cap: None,
                live_recipient_cap: None,
                fee: 1_000,
                live_busy: false,
                ..MockAdvancedSendPolicy::default()
            },
            64,
        );
        let node = NodeClient::new(&base_url, "").expect("node");
        let min_amount = 1_000_000;
        let inventory = build_output_inventory(&outputs, min_amount, &RecentPayoutStats::default());
        let oversized = candidate("addr1", 300_000_000, Duration::from_secs(60));
        let safe_spend_budget = 196_000_000;

        assert!(plan_payout_batch_with_node(
            &node,
            std::slice::from_ref(&oversized),
            &outputs,
            &inventory,
            safe_spend_budget,
            true,
        )
        .is_none());

        let reduced = find_reduced_payout_amount_for_liquidity(
            &node,
            &oversized,
            &outputs,
            &inventory,
            safe_spend_budget,
            min_amount,
            true,
        )
        .expect("reduced payout amount should fit");
        assert!(reduced < oversized.pending.amount);
        assert!(reduced >= min_amount);
        assert!(plan_payout_batch_with_node(
            &node,
            std::slice::from_ref(&payout_candidate_with_amount(&oversized, reduced)),
            &outputs,
            &inventory,
            safe_spend_budget,
            true,
        )
        .is_some());
    }

    #[test]
    fn smaller_safe_spend_budget_forces_planner_to_reduce_batch_size() {
        let outputs = vec![
            wallet_output("out-a", 0, 100_000_000),
            wallet_output("out-b", 0, 40_000_000),
            wallet_output("out-c", 0, 40_000_000),
            wallet_output("out-d", 0, 20_000_000),
        ];
        let base_url = spawn_wallet_send_server(
            &test_address(97),
            outputs.clone(),
            MockAdvancedSendPolicy {
                preview_recipient_cap: None,
                live_recipient_cap: Some(120_000_000),
                fee: 1_000,
                live_busy: false,
                ..MockAdvancedSendPolicy::default()
            },
            64,
        );
        let node = NodeClient::new(&base_url, "").expect("node");
        let min_amount = 1_000_000;
        let inventory = build_output_inventory(&outputs, min_amount, &RecentPayoutStats::default());
        let candidates = vec![
            candidate("addr-big", 90_000_000, Duration::from_secs(60 * 60)),
            candidate("addr-small", 80_000_000, Duration::from_secs(30 * 60)),
        ];

        let full_plan = plan_payout_batch_with_node(
            &node,
            &candidates,
            &outputs,
            &inventory,
            196_000_000,
            true,
        )
        .expect("full batch should plan before liquidity backoff");
        assert_eq!(full_plan.recipients.len(), 2);

        let backed_off_budget = full_plan.locked_amount.saturating_sub(1);
        assert!(plan_payout_batch_with_node(
            &node,
            &candidates,
            &outputs,
            &inventory,
            backed_off_budget,
            true,
        )
        .is_none());

        let reduced_plan = plan_payout_batch_with_node(
            &node,
            std::slice::from_ref(&candidates[0]),
            &outputs,
            &inventory,
            backed_off_budget,
            true,
        )
        .expect("smaller retry budget should still fit the first queued recipient");
        assert_eq!(reduced_plan.recipients.len(), 1);
        assert!(reduced_plan.recipient_total < full_plan.recipient_total);
    }

    #[test]
    fn planner_can_spend_single_large_output_when_budget_allows() {
        let outputs = vec![wallet_output("large-topup", 0, 120_000_000_000)];
        let base_url = spawn_wallet_send_server(
            &test_address(96),
            outputs.clone(),
            MockAdvancedSendPolicy {
                preview_recipient_cap: None,
                live_recipient_cap: None,
                fee: 1_000,
                live_busy: false,
                ..MockAdvancedSendPolicy::default()
            },
            8,
        );
        let node = NodeClient::new(&base_url, "").expect("node");
        let inventory = OutputInventory {
            large_target_amount: 100_000_000_000,
            ..OutputInventory::default()
        };
        let candidates = vec![candidate(
            "addr-large",
            10_000_000_000,
            Duration::from_secs(60),
        )];

        let plan = plan_payout_batch_with_node(
            &node,
            &candidates,
            &outputs,
            &inventory,
            120_000_000_000,
            true,
        )
        .expect("large top-up output should be usable for payouts");

        assert_eq!(plan.inputs.len(), 1);
        assert_eq!(plan.inputs[0].txid, "large-topup");
    }

    #[test]
    fn exchange_rollout_holds_untagged_balance_only_after_opt_in() {
        for enforce in [false, true] {
            let store = require_test_store!();
            let cfg = Config {
                enforce_shared_exchange_memos: enforce,
                min_payout_amount: 1.0,
                ..Config::default()
            };
            let shared = cfg.shared_exchange_addresses[0].address.clone();
            let ordinary = test_address(11);
            for address in [&shared, &ordinary] {
                store
                    .update_balance(&Balance {
                        address: address.clone(),
                        pending: 200_000_000,
                        paid: 0,
                    })
                    .unwrap();
            }
            let base_url = spawn_wallet_send_server(
                &test_address(99),
                vec![
                    wallet_output("funds", 0, 2_000_000_000),
                    wallet_output("reserve", 0, 10_000_000_000),
                ],
                MockAdvancedSendPolicy {
                    fee: 1_000,
                    ..MockAdvancedSendPolicy::default()
                },
                64,
            );
            let processor = PayoutProcessor::new(
                cfg,
                Arc::clone(&store),
                Arc::new(NodeClient::new(&base_url, "").unwrap()),
            );
            processor.send_payouts();
            assert_eq!(
                store.get_pending_payout(&shared).unwrap().is_some(),
                !enforce
            );
            assert_eq!(
                store
                    .get_pending_payout(&ordinary)
                    .unwrap()
                    .unwrap()
                    .tx_hash
                    .as_deref(),
                Some("mock-live-send")
            );
            if !enforce {
                assert_eq!(
                    store
                        .get_pending_payout(&shared)
                        .unwrap()
                        .unwrap()
                        .tx_hash
                        .as_deref(),
                    Some("mock-live-send")
                );
            }
            assert_eq!(store.get_balance(&shared).unwrap().pending, 200_000_000);
        }
    }

    #[test]
    fn send_payouts_downsizes_single_pending_payout_to_fit_liquidity() {
        let store = require_test_store!();
        let miner = test_address(11);
        let wallet_address = test_address(99);
        store
            .update_balance(&Balance {
                address: miner.clone(),
                pending: 300_000_000,
                paid: 0,
            })
            .expect("seed miner balance");

        let base_url = spawn_wallet_send_server(
            &wallet_address,
            vec![
                wallet_output("out-1", 0, 100_000_000),
                wallet_output("out-2", 0, 50_000_000),
                wallet_output("out-3", 0, 50_000_000),
            ],
            MockAdvancedSendPolicy {
                preview_recipient_cap: None,
                live_recipient_cap: None,
                fee: 1_000,
                live_busy: false,
                ..MockAdvancedSendPolicy::default()
            },
            64,
        );
        let cfg = Config {
            min_payout_amount: 0.01,
            ..Config::default()
        };
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.send_payouts();

        let pending = store
            .get_pending_payout(&miner)
            .expect("lookup pending payout")
            .expect("pending payout should exist after broadcast");
        assert_eq!(pending.tx_hash.as_deref(), Some("mock-live-send"));
        assert_eq!(pending.fee, Some(1_000));
        assert!(pending.amount < 300_000_000);
        assert!(pending.amount >= 1_000_000);
        assert!(pending.amount <= 149_999_000);

        let balance = store
            .get_balance(&miner)
            .expect("miner balance after partial send");
        assert_eq!(balance.pending, 300_000_000);
        assert_eq!(balance.paid, 0);
    }

    #[test]
    fn send_payouts_batches_fifteen_recipients_without_waiting_for_more() {
        let store = require_test_store!();
        for seed in 1..=15 {
            store
                .update_balance(&Balance {
                    address: test_address(seed),
                    pending: 100_000_000,
                    paid: 0,
                })
                .expect("seed miner balance");
        }
        let below_minimum = test_address(16);
        store
            .update_balance(&Balance {
                address: below_minimum.clone(),
                pending: 99_999_999,
                paid: 0,
            })
            .expect("seed balance below minimum");
        let live_totals = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let base_url = spawn_wallet_send_server(
            &test_address(99),
            vec![
                wallet_output("funds", 0, 2_000_000_000),
                wallet_output("reserve", 0, 10_000_000_000),
            ],
            MockAdvancedSendPolicy {
                live_recipient_totals: Some(Arc::clone(&live_totals)),
                fee: 1_000,
                ..MockAdvancedSendPolicy::default()
            },
            64,
        );
        let processor = PayoutProcessor::new(
            Config {
                min_payout_amount: 1.0,
                ..Config::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.send_payouts();

        // A single broadcast pays all fifteen miners; no residual batch or
        // idle wallet rebalance should add another transaction to this sweep.
        assert_eq!(*live_totals.lock(), vec![1_500_000_000]);
        let pending = store.get_pending_payouts().expect("pending payouts");
        assert_eq!(pending.len(), 15);
        assert!(store.get_pending_payout(&below_minimum).unwrap().is_none());
        let held = store.get_balance(&below_minimum).unwrap();
        assert_eq!(held.pending, 99_999_999);
        assert_eq!(held.paid, 0);
        assert!(pending
            .iter()
            .all(|p| p.tx_hash.as_deref() == Some("mock-live-send")));
        assert_eq!(pending.iter().map(|p| p.fee.unwrap()).sum::<u64>(), 1_000);
        assert!(pending.iter().all(|p| p.amount == 100_000_000));
    }

    #[test]
    fn send_payouts_retries_liquidity_errors_with_smaller_batch() {
        let store = require_test_store!();
        let miner_a = test_address(21);
        let miner_b = test_address(22);
        let wallet_address = test_address(100);
        store
            .update_balance(&Balance {
                address: miner_a.clone(),
                pending: 90_000_000,
                paid: 0,
            })
            .expect("seed miner a balance");
        store
            .update_balance(&Balance {
                address: miner_b.clone(),
                pending: 80_000_000,
                paid: 0,
            })
            .expect("seed miner b balance");

        let live_totals = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let base_url = spawn_wallet_send_server(
            &wallet_address,
            vec![
                wallet_output("out-a", 0, 100_000_000),
                wallet_output("out-b", 0, 40_000_000),
                wallet_output("out-c", 0, 40_000_000),
                wallet_output("out-d", 0, 20_000_000),
            ],
            MockAdvancedSendPolicy {
                live_recipient_totals: Some(Arc::clone(&live_totals)),
                preview_recipient_cap: None,
                live_recipient_cap: Some(120_000_000),
                fee: 1_000,
                live_busy: false,
                ..MockAdvancedSendPolicy::default()
            },
            96,
        );
        let cfg = Config {
            min_payout_amount: 0.01,
            // Bound this sweep to one transaction after the liquidity retry.
            payout_max_recipients_per_tick: 2,
            ..Config::default()
        };
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.send_payouts();

        let attempts = live_totals.lock();
        assert!(attempts.len() >= 2, "must retry a rejected live send");
        assert_eq!(attempts[0], 170_000_000);
        assert!(*attempts.last().expect("successful retry") <= 120_000_000);

        let pending = store
            .get_pending_payouts()
            .expect("load pending payouts after send");
        let broadcast = pending
            .iter()
            .filter(|entry| entry.tx_hash.as_deref() == Some("mock-live-send"))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(broadcast.len(), 1);
        assert!(broadcast[0].amount <= 120_000_000);
        assert_eq!(broadcast[0].fee, Some(1_000));
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().any(|entry| entry
            .tx_hash
            .as_deref()
            .is_none_or(|tx| tx.trim().is_empty())));
    }

    #[test]
    fn send_payouts_resets_batch_state_when_wallet_send_is_busy() {
        let store = require_test_store!();
        let miner = test_address(31);
        let wallet_address = test_address(101);
        store
            .update_balance(&Balance {
                address: miner.clone(),
                pending: 90_000_000,
                paid: 0,
            })
            .expect("seed miner balance");

        let base_url = spawn_wallet_send_server(
            &wallet_address,
            vec![
                wallet_output("out-1", 0, 100_000_000),
                wallet_output("out-2", 0, 40_000_000),
            ],
            MockAdvancedSendPolicy {
                preview_recipient_cap: None,
                live_recipient_cap: None,
                fee: 1_000,
                live_busy: true,
                ..MockAdvancedSendPolicy::default()
            },
            32,
        );
        let cfg = Config {
            min_payout_amount: 0.01,
            ..Config::default()
        };
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.send_payouts();

        let pending = store
            .get_pending_payout(&miner)
            .expect("lookup pending payout")
            .expect("pending payout should remain queued");
        assert_eq!(pending.amount, 90_000_000);
        assert!(pending.send_started_at.is_none());
        assert!(pending.tx_hash.is_none());
        assert!(pending.fee.is_none());
        assert!(pending.sent_at.is_none());
        assert!(pending.batch_id.is_none());
    }

    fn run_single_miner_send_with_policy(
        seed: u8,
        policy: MockAdvancedSendPolicy,
    ) -> (Arc<PoolStore>, String) {
        let store = test_store().expect("postgres test store");
        let miner = test_address(seed);
        let wallet_address = test_address(seed.wrapping_add(70));
        store
            .update_balance(&Balance {
                address: miner.clone(),
                pending: 90_000_000,
                paid: 0,
            })
            .expect("seed miner balance");
        let base_url = spawn_wallet_send_server(
            &wallet_address,
            vec![
                wallet_output("out-1", 0, 100_000_000),
                wallet_output("out-2", 0, 140_000_000),
            ],
            policy,
            32,
        );
        let cfg = Config {
            min_payout_amount: 0.01,
            ..Config::default()
        };
        let processor = PayoutProcessor::new(
            cfg,
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );
        processor.send_payouts();
        let pending = store.get_pending_payout(&miner).unwrap().unwrap();
        assert_eq!(
            processor.runtime_snapshot().continuation_required,
            pending.send_started_at.is_none() && pending.tx_hash.is_none()
        );
        (store, miner)
    }

    #[test]
    fn send_payouts_retains_batch_when_wallet_send_outcome_is_unknown() {
        if test_store().is_none() {
            eprintln!("skipping postgres test: set BLOCKNET_POOL_TEST_POSTGRES_URL");
            return;
        }
        for policy in [
            MockAdvancedSendPolicy {
                fee: 1_000,
                live_drop_connection: true,
                ..MockAdvancedSendPolicy::default()
            },
            MockAdvancedSendPolicy {
                fee: 1_000,
                live_failure: Some((
                    "HTTP/1.1 504 Gateway Timeout",
                    "<html>504 Gateway Time-out</html>",
                )),
                ..MockAdvancedSendPolicy::default()
            },
        ] {
            let (store, miner) = run_single_miner_send_with_policy(41, policy);
            let pending = store
                .get_pending_payout(&miner)
                .expect("lookup pending payout")
                .expect("pending payout should remain queued");
            assert!(
                pending.send_started_at.is_some(),
                "unknown outcome must keep the batch frozen"
            );
            assert!(
                pending.batch_id.is_some(),
                "unknown outcome must keep the batch id and idempotency key"
            );
            assert!(pending.tx_hash.is_none());
        }
    }

    #[test]
    fn stale_input_rejection_adopts_earlier_unrecorded_send_instead_of_retrying() {
        if test_store().is_none() {
            eprintln!("skipping postgres test: set BLOCKNET_POOL_TEST_POSTGRES_URL");
            return;
        }
        let miner = test_address(43);
        let now = system_time_unix_seconds(SystemTime::now());
        let sends_body: &'static str = Box::leak(
            format!(
                r#"{{"total":1,"sends":[{{"txid":"tx-earlier-attempt","timestamp":{now},"chain_state":"mempool","confirmations":0,"in_mempool":true,"fee":7,"total_amount":90000000,"recipients":[{{"address":"{miner}","amount":90000000}}]}}]}}"#
            )
            .into_boxed_str(),
        );
        let (store, miner) = run_single_miner_send_with_policy(
            43,
            MockAdvancedSendPolicy {
                fee: 1_000,
                live_failure: Some((
                    "HTTP/1.1 409 Conflict",
                    r#"{"error":"mempool rejected: validation failed: input 0: key image already spent (double-spend)"}"#,
                )),
                wallet_sends_body: Some(sends_body),
                ..MockAdvancedSendPolicy::default()
            },
        );
        let pending = store
            .get_pending_payout(&miner)
            .expect("lookup pending payout")
            .expect("pending payout should remain queued");
        assert_eq!(pending.tx_hash.as_deref(), Some("tx-earlier-attempt"));
        assert_eq!(pending.fee, Some(7));
        assert!(pending.send_started_at.is_some());
    }

    #[test]
    fn stale_input_rejection_holds_batch_when_send_history_is_unavailable() {
        if test_store().is_none() {
            eprintln!("skipping postgres test: set BLOCKNET_POOL_TEST_POSTGRES_URL");
            return;
        }
        let (store, miner) = run_single_miner_send_with_policy(
            45,
            MockAdvancedSendPolicy {
                fee: 1_000,
                live_failure: Some((
                    "HTTP/1.1 409 Conflict",
                    r#"{"error":"mempool rejected: validation failed: input 0: key image already spent (double-spend)"}"#,
                )),
                ..MockAdvancedSendPolicy::default()
            },
        );
        let pending = store
            .get_pending_payout(&miner)
            .expect("lookup pending payout")
            .expect("pending payout should remain queued");
        assert!(pending.send_started_at.is_some());
        assert!(pending.batch_id.is_some());
        assert!(pending.tx_hash.is_none());
    }

    #[test]
    fn stale_input_rejection_without_prior_send_retries_with_alternate_inputs() {
        if test_store().is_none() {
            eprintln!("skipping postgres test: set BLOCKNET_POOL_TEST_POSTGRES_URL");
            return;
        }
        let (store, miner) = run_single_miner_send_with_policy(
            47,
            MockAdvancedSendPolicy {
                fee: 1_000,
                live_failure: Some((
                    "HTTP/1.1 409 Conflict",
                    r#"{"error":"mempool rejected: validation failed: input 0: key image already spent (double-spend)"}"#,
                )),
                wallet_sends_body: Some(r#"{"total":0,"sends":[]}"#),
                ..MockAdvancedSendPolicy::default()
            },
        );
        let pending = store
            .get_pending_payout(&miner)
            .expect("lookup pending payout")
            .expect("pending payout should remain queued");
        assert!(
            pending.send_started_at.is_none(),
            "a provable stale-input rejection releases the batch for a fresh attempt"
        );
        assert!(pending.batch_id.is_none());
    }

    #[test]
    fn pool_fee_destination_requires_explicit_wallet() {
        let block = DbBlock {
            height: 1,
            hash: "block-1".to_string(),
            difficulty: 1,
            finder: "miner-a".to_string(),
            finder_worker: "rig-a".to_string(),
            reward: 100,
            timestamp: SystemTime::UNIX_EPOCH,
            confirmed: true,
            orphaned: false,
            paid_out: false,
            effort_pct: None,
            solo: false,
        };

        assert_eq!(
            resolve_pool_fee_destination(&Config::default(), &block),
            None
        );

        let cfg = Config {
            pool_fee_wallet_address: "pool-wallet".to_string(),
            ..Config::default()
        };
        assert_eq!(
            resolve_pool_fee_destination(&cfg, &block),
            Some("pool-wallet".to_string())
        );
    }

    #[test]
    fn rebalance_destination_uses_daemon_wallet_not_fee_wallet() {
        let wallet = WalletAddressResponse {
            address: "daemon-hot-wallet".to_string(),
            view_only: false,
        };

        assert_eq!(
            resolve_wallet_rebalance_destination(&wallet, "pool-fee-wallet"),
            Some("daemon-hot-wallet")
        );
    }

    #[test]
    fn rebalance_destination_rejects_fee_wallet_match() {
        let wallet = WalletAddressResponse {
            address: "same-wallet".to_string(),
            view_only: false,
        };

        assert_eq!(
            resolve_wallet_rebalance_destination(&wallet, "same-wallet"),
            None
        );
    }

    #[test]
    fn rebalance_destination_rejects_view_only_wallet() {
        let wallet = WalletAddressResponse {
            address: "daemon-hot-wallet".to_string(),
            view_only: true,
        };

        assert_eq!(
            resolve_wallet_rebalance_destination(&wallet, "pool-fee-wallet"),
            None
        );
    }

    #[test]
    fn confirmed_broadcast_payouts_reconcile_without_waiting_for_next_send_tick() {
        let store = require_test_store!();
        store
            .update_balance(&Balance {
                address: "addr1".to_string(),
                pending: 100,
                paid: 0,
            })
            .expect("seed balance");
        store
            .create_pending_payout("addr1", 100)
            .expect("create pending payout");
        store
            .mark_pending_payout_send_started("addr1")
            .expect("freeze pending payout")
            .expect("pending payout exists");
        store
            .record_pending_payout_broadcast("addr1", 100, 2, "tx-1")
            .expect("record broadcast");

        let base_url = spawn_json_server(r#"{"confirmations":1,"in_mempool":false}"#);
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.reconcile_pending_payouts();

        assert!(store
            .get_pending_payout("addr1")
            .expect("lookup pending payout")
            .is_none());
        let balance = store.get_balance("addr1").expect("updated balance");
        assert_eq!(balance.pending, 0);
        assert_eq!(balance.paid, 100);

        let payouts = store
            .get_recent_payouts_for_address("addr1", 5)
            .expect("recent payouts");
        assert_eq!(payouts.len(), 1);
        assert_eq!(payouts[0].tx_hash, "tx-1");
    }

    #[test]
    fn chain_reconciliation_orphans_diverged_blocks_and_reverses_unpaid_credits() {
        let store = require_test_store!();
        let common_height = 9_100_000u64 + (rand::random::<u16>() as u64);
        let diverged_height = common_height + 1;

        store
            .add_block(&DbBlock {
                height: common_height,
                hash: format!("common-{common_height}"),
                difficulty: 1,
                finder: "finder-common".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert common block");
        store
            .add_block(&DbBlock {
                height: diverged_height,
                hash: format!("pool-diverged-{diverged_height}"),
                difficulty: 1,
                finder: "finder-diverged".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert diverged block");
        assert!(store
            .apply_block_credits_and_mark_paid(
                diverged_height,
                &[("miner-diverged".to_string(), 100)],
            )
            .expect("apply diverged credits"));
        store
            .create_pending_payout("miner-diverged", 100)
            .expect("create pending payout");

        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    format!("/api/block/{common_height}"),
                    format!(
                        r#"{{"height":{common_height},"hash":"common-{common_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
                (
                    format!("/api/block/{diverged_height}"),
                    format!(
                        r#"{{"height":{diverged_height},"hash":"daemon-diverged-{diverged_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
            ]),
            6,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.reconcile_chain_recovery(&sample_status(diverged_height));

        let common = store
            .get_block(common_height)
            .expect("load common block")
            .expect("common block exists");
        let diverged = store
            .get_block(diverged_height)
            .expect("load diverged block")
            .expect("diverged block exists");
        assert!(!common.orphaned);
        assert!(diverged.orphaned);
        assert!(!diverged.confirmed);
        assert!(!diverged.paid_out);
        assert_eq!(
            store
                .get_balance("miner-diverged")
                .expect("miner balance after reconcile")
                .pending,
            0
        );
        assert!(store
            .get_pending_payout("miner-diverged")
            .expect("pending payout lookup")
            .is_none());
        assert!(store
            .get_block_credit_events(diverged_height)
            .expect("credit events after reconcile")
            .is_empty());
    }

    fn insert_found_block(store: &PoolStore, height: u64, hash: String) {
        store
            .add_block(&DbBlock {
                height,
                hash,
                difficulty: 1,
                finder: "finder".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert block");
    }

    fn daemon_block_route(height: u64, hash: &str) -> (String, String) {
        (
            format!("/api/block/{height}"),
            format!(
                r#"{{"height":{height},"hash":"{hash}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
            ),
        )
    }

    #[test]
    fn chain_reconciliation_ignores_a_daemon_behind_our_newest_block() {
        // A lagging standby on another branch at an older height must not
        // orphan our block there while it is still below our newest block.
        let store = require_test_store!();
        let height = 9_170_000u64 + (rand::random::<u16>() as u64);
        insert_found_block(&store, height, format!("pool-{height}"));
        insert_found_block(&store, height + 5, format!("pool-{}", height + 5));
        let base_url = spawn_json_router_server(
            HashMap::from([daemon_block_route(height, "daemon-other-branch")]),
            20,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        assert!(!processor.reconcile_chain_recovery(&sample_status(height + 2)));
        assert!(
            !store
                .get_block(height)
                .expect("load")
                .expect("block")
                .orphaned
        );
    }

    #[test]
    fn chain_reconciliation_orphans_only_a_divergence_that_persists() {
        let store = require_test_store!();
        let height = 9_180_000u64 + (rand::random::<u16>() as u64);
        insert_found_block(&store, height, format!("pool-{height}"));
        let base_url = spawn_json_router_server(
            HashMap::from([daemon_block_route(height, "daemon-other-branch")]),
            20,
        );
        let processor = PayoutProcessor::new_with_divergence_confirm_after(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
            Duration::from_secs(60),
        );

        assert!(
            processor.reconcile_chain_recovery(&sample_status(height)),
            "a pending divergence still counts as recovery"
        );
        assert!(
            !store
                .get_block(height)
                .expect("load")
                .expect("block")
                .orphaned
        );

        processor
            .divergence_observations
            .lock()
            .get_mut(&height)
            .expect("divergence recorded")
            .1 -= Duration::from_secs(61);
        processor.reconcile_chain_recovery(&sample_status(height));
        assert!(
            store
                .get_block(height)
                .expect("load")
                .expect("block")
                .orphaned
        );
    }

    #[test]
    fn orphaned_block_that_is_canonical_again_is_restored() {
        let store = require_test_store!();
        let height = 9_190_000u64 + (rand::random::<u16>() as u64);
        let hash = format!("pool-{height}");
        insert_found_block(&store, height, hash.clone());
        assert!(store
            .apply_block_credits_and_mark_paid(height, &[("miner-restored".to_string(), 100)])
            .expect("apply credits"));
        let diverged_url = spawn_json_router_server(
            HashMap::from([daemon_block_route(height, "daemon-other-branch")]),
            20,
        );
        PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&diverged_url, "").expect("node")),
        )
        .reconcile_chain_recovery(&sample_status(height));
        assert!(
            store
                .get_block(height)
                .expect("load")
                .expect("block")
                .orphaned
        );

        let rejoined_url =
            spawn_json_router_server(HashMap::from([daemon_block_route(height, &hash)]), 20);
        PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&rejoined_url, "").expect("node")),
        )
        .restore_canonical_orphans(&sample_status(height));

        let block = store.get_block(height).expect("load").expect("block");
        assert!(!block.orphaned, "a canonical block must be un-orphaned");
        assert!(!block.confirmed, "it re-confirms through the normal path");
        assert!(!block.paid_out, "and is distributed again from scratch");
        assert!(store
            .get_block_credit_events(height)
            .expect("credit events")
            .is_empty());
    }

    #[test]
    fn chain_reconciliation_orphans_historical_diverged_window_below_matching_tip() {
        let store = require_test_store!();
        let common_height = 9_150_000u64 + (rand::random::<u16>() as u64);
        let diverged_height = common_height + 1;
        let matching_tip_height = diverged_height + 1;

        store
            .add_block(&DbBlock {
                height: common_height,
                hash: format!("common-{common_height}"),
                difficulty: 1,
                finder: "finder-common".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert common block");
        store
            .add_block(&DbBlock {
                height: diverged_height,
                hash: format!("pool-diverged-{diverged_height}"),
                difficulty: 1,
                finder: "finder-diverged".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert diverged block");
        store
            .add_block(&DbBlock {
                height: matching_tip_height,
                hash: format!("matching-tip-{matching_tip_height}"),
                difficulty: 1,
                finder: "finder-tip".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert matching tip");
        assert!(store
            .apply_block_credits_and_mark_paid(
                diverged_height,
                &[("miner-diverged".to_string(), 100)],
            )
            .expect("apply diverged credits"));
        store
            .create_pending_payout("miner-diverged", 100)
            .expect("create pending payout");

        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    format!("/api/block/{common_height}"),
                    format!(
                        r#"{{"height":{common_height},"hash":"common-{common_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
                (
                    format!("/api/block/{diverged_height}"),
                    format!(
                        r#"{{"height":{diverged_height},"hash":"daemon-diverged-{diverged_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
                (
                    format!("/api/block/{matching_tip_height}"),
                    format!(
                        r#"{{"height":{matching_tip_height},"hash":"matching-tip-{matching_tip_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
            ]),
            9,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        assert!(processor.reconcile_chain_recovery(&sample_status(matching_tip_height)));

        let common = store
            .get_block(common_height)
            .expect("load common block")
            .expect("common block exists");
        let diverged = store
            .get_block(diverged_height)
            .expect("load diverged block")
            .expect("diverged block exists");
        let matching_tip = store
            .get_block(matching_tip_height)
            .expect("load matching tip")
            .expect("matching tip exists");
        assert!(!common.orphaned);
        assert!(diverged.orphaned);
        assert!(!matching_tip.orphaned);
        assert_eq!(
            store
                .get_balance("miner-diverged")
                .expect("miner balance after reconcile")
                .pending,
            0
        );
        assert!(store
            .get_pending_payout("miner-diverged")
            .expect("pending payout lookup")
            .is_none());
    }

    #[test]
    fn reconcile_start_height_ignores_already_orphaned_blocks() {
        let store = require_test_store!();
        let common_height = 9_175_000u64 + (rand::random::<u16>() as u64);
        let orphaned_height = common_height + 1;
        let tip_height = orphaned_height + 1;

        let common = DbBlock {
            height: common_height,
            hash: format!("common-{common_height}"),
            difficulty: 1,
            finder: "finder-common".to_string(),
            finder_worker: "rig".to_string(),
            reward: 100,
            timestamp: SystemTime::now(),
            confirmed: true,
            orphaned: false,
            paid_out: false,
            effort_pct: None,
            solo: false,
        };
        let orphaned = DbBlock {
            height: orphaned_height,
            hash: format!("pool-orphaned-{orphaned_height}"),
            difficulty: 1,
            finder: "finder-orphaned".to_string(),
            finder_worker: "rig".to_string(),
            reward: 100,
            timestamp: SystemTime::now(),
            confirmed: false,
            orphaned: true,
            paid_out: false,
            effort_pct: None,
            solo: false,
        };
        let tip = DbBlock {
            height: tip_height,
            hash: format!("tip-{tip_height}"),
            difficulty: 1,
            finder: "finder-tip".to_string(),
            finder_worker: "rig".to_string(),
            reward: 100,
            timestamp: SystemTime::now(),
            confirmed: true,
            orphaned: false,
            paid_out: false,
            effort_pct: None,
            solo: false,
        };
        store.add_block(&common).expect("insert common block");
        store
            .add_block(&orphaned)
            .expect("insert orphaned historical block");
        store.add_block(&tip).expect("insert matching tip block");

        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    format!("/api/block/{common_height}"),
                    format!(
                        r#"{{"height":{common_height},"hash":"common-{common_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
                (
                    format!("/api/block/{tip_height}"),
                    format!(
                        r#"{{"height":{tip_height},"hash":"tip-{tip_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
            ]),
            4,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );
        let recent_blocks = vec![tip, orphaned, common];

        assert!(matches!(
            processor
                .find_reconcile_start_height_in_blocks(&recent_blocks)
                .expect("scan blocks"),
            ReconcileWindow::None
        ));
    }

    #[test]
    fn chain_recovery_reverts_completed_payouts_missing_from_daemon_chain() {
        let store = require_test_store!();
        let common_height = 9_200_000u64 + (rand::random::<u16>() as u64);
        let diverged_height = common_height + 1;
        let miner = "miner-paid-diverged";
        let tx_hash = "tx-diverged-missing";

        store
            .add_block(&DbBlock {
                height: common_height,
                hash: format!("common-{common_height}"),
                difficulty: 1,
                finder: "finder-common".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert common block");
        store
            .add_block(&DbBlock {
                height: diverged_height,
                hash: format!("pool-diverged-{diverged_height}"),
                difficulty: 1,
                finder: miner.to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: true,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert diverged block");
        assert!(store
            .apply_block_credits_and_mark_paid(diverged_height, &[(miner.to_string(), 100)])
            .expect("apply diverged credits"));
        store
            .create_pending_payout(miner, 100)
            .expect("create pending payout");
        store
            .record_pending_payout_broadcast(miner, 100, 2, tx_hash)
            .expect("record broadcast");
        store
            .complete_pending_payout(miner, 100, 2, tx_hash)
            .expect("complete payout");

        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    format!("/api/block/{common_height}"),
                    format!(
                        r#"{{"height":{common_height},"hash":"common-{common_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
                (
                    format!("/api/block/{diverged_height}"),
                    format!(
                        r#"{{"height":{diverged_height},"hash":"daemon-diverged-{diverged_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
            ]),
            8,
        );
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        assert!(processor.reconcile_chain_recovery(&sample_status(diverged_height)));
        // The normal payout tick activates reconciliation after detecting recovery.
        processor.activate_recovery_payout_reconciliation();
        processor.reconcile_completed_payouts_after_recovery();

        let balance = store.get_balance(miner).expect("balance after recovery");
        assert_eq!(balance.pending, 0);
        assert_eq!(balance.paid, 0);
        assert!(store
            .get_active_payouts()
            .expect("active payouts")
            .into_iter()
            .all(|payout| payout.tx_hash != tx_hash));
        assert!(store
            .get_recent_payouts_for_address(miner, 5)
            .expect("visible payouts after recovery")
            .is_empty());
    }

    #[test]
    fn recovery_reconciliation_processes_completed_payouts_in_batches() {
        let store = require_test_store!();
        let base_height = 9_300_000u64 + (rand::random::<u16>() as u64);
        let payout_count = RECOVERY_PAYOUT_RECONCILIATION_BATCH_SIZE as usize + 1;

        for index in 0..payout_count {
            seed_completed_reversible_payout(
                &store,
                base_height + index as u64,
                &format!("batched-miner-{index}"),
                &format!("batched-tx-{index}"),
            );
        }

        let base_url = spawn_json_router_server(HashMap::new(), payout_count + 4);
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.activate_recovery_payout_reconciliation();
        processor.reconcile_completed_payouts_after_recovery();

        let remaining = store
            .get_active_payouts()
            .expect("active payouts after first batch");
        assert_eq!(remaining.len(), 1);
        assert!(processor.recovery_payout_reconciliation_active());

        processor.reconcile_completed_payouts_after_recovery();

        assert!(store
            .get_active_payouts()
            .expect("active payouts after second batch")
            .is_empty());
        assert!(!processor.recovery_payout_reconciliation_active());
    }

    #[test]
    fn tick_skips_while_another_session_holds_payout_sweep_lock() {
        let store = require_test_store!();
        let status = r#"{"peers":3,"chain_height":10,"syncing":false}"#.to_string();
        let base_url =
            spawn_json_router_server(HashMap::from([("/api/status".to_string(), status)]), 32);
        let processor = PayoutProcessor::new(
            Config::default(),
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        let mut other = store.open_independent_session().expect("second session");
        assert!(crate::pgdb::try_acquire_payout_sweep_lock(&mut other).expect("lock"));
        assert!(
            !processor.tick(true),
            "tick must not run while another payout process holds the lock"
        );

        assert!(crate::pgdb::release_payout_sweep_lock(&mut other).expect("unlock"));
        assert!(processor.tick(true), "tick runs once the lock is free");
    }

    #[test]
    fn tick_confirms_blocks_while_recovery_reconciliation_is_active() {
        let store = require_test_store!();
        let mature_height = 9_400_000u64 + (rand::random::<u16>() as u64);
        let payout_count = RECOVERY_PAYOUT_RECONCILIATION_BATCH_SIZE as usize + 1;

        store
            .add_block(&DbBlock {
                height: mature_height,
                hash: format!("mature-{mature_height}"),
                difficulty: 1,
                finder: "mature-miner".to_string(),
                finder_worker: "rig".to_string(),
                reward: 100,
                timestamp: SystemTime::now(),
                confirmed: false,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("insert mature unconfirmed block");

        for index in 0..payout_count {
            seed_completed_reversible_payout(
                &store,
                mature_height + 100 + index as u64,
                &format!("active-miner-{index}"),
                &format!("active-tx-{index}"),
            );
        }

        let chain_height = mature_height + 100;
        let base_url = spawn_json_router_server(
            HashMap::from([
                (
                    "/api/status".to_string(),
                    format!(r#"{{"peers":3,"chain_height":{chain_height},"syncing":false}}"#),
                ),
                (
                    format!("/api/block/{mature_height}"),
                    format!(
                        r#"{{"height":{mature_height},"hash":"mature-{mature_height}","reward":100,"difficulty":1,"timestamp":0,"tx_count":1}}"#
                    ),
                ),
            ]),
            payout_count + 16,
        );
        let processor = PayoutProcessor::new(
            Config {
                blocks_before_payout: 60,
                ..Config::default()
            },
            Arc::clone(&store),
            Arc::new(NodeClient::new(&base_url, "").expect("node")),
        );

        processor.activate_recovery_payout_reconciliation();
        assert!(!processor.tick(false));

        let block = store
            .get_block(mature_height)
            .expect("load mature block")
            .expect("mature block exists");
        assert!(block.confirmed);
        assert!(block.paid_out);

        let balance = store
            .get_balance("mature-miner")
            .expect("mature miner balance");
        assert_eq!(balance.pending, 100);
        assert!(processor.recovery_payout_reconciliation_active());
    }
    #[test]
    fn payout_memo_recovery_matches_exact_recipient_and_rejects_other_memos() {
        let destination =
            pool_common::destination::PayoutDestination::new("shared-address", Some("ID001"))
                .unwrap();
        let mut pending = candidate(&destination.account_id(), 100, Duration::from_secs(1));
        pending.destination = destination;
        let send: WalletSendHistoryEntry = serde_json::from_value(serde_json::json!({
            "txid": "memo-tx", "total_amount": 100, "timestamp": 1000,
            "recipients": [{"address": "shared-address", "amount": 100, "memo_hex": hex::encode("ID001")}]
        })).unwrap();
        let expected = pending_batch_recipient_signature(&[pending.pending.clone()]);
        assert!(wallet_send_matches_pending_batch(
            &send, 100, &expected, 900, 1100
        ));
        let mut wrong = send.clone();
        wrong.recipients[0].memo_hex = hex::encode("ID002");
        assert!(!wallet_send_matches_pending_batch(
            &wrong, 100, &expected, 900, 1100
        ));
        wrong.recipients[0].memo_hex.clear();
        assert!(!wallet_send_matches_pending_batch(
            &wrong, 100, &expected, 900, 1100
        ));
        wrong.recipients[0].memo_hex = "zz".into();
        assert!(!wallet_send_matches_pending_batch(
            &wrong, 100, &expected, 900, 1100
        ));
    }
}
