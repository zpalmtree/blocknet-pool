use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};

use crate::config::{Config, LiveConfig, CANDIDATE_VALIDATION_QUEUE_SIZE};
use crate::telemetry::{
    default_latency_window, LatencyHistogramSnapshot, LatencyWindow, NamedLatencyHistograms,
    PercentileSummary, QueueTracker,
};
use pool_common::db::{PendingAuditShare, ShareKey, ShareReplayUpdate, ValidationHoldCause};
use pool_common::pow::{check_target, PowArenaPoolStats, PowHasher};

pub const SHARE_STATUS_VERIFIED: &str = "verified";
pub const SHARE_STATUS_PROVISIONAL: &str = "provisional";
pub(crate) const SHARE_STATUS_REJECTED: &str = "rejected";

pub fn is_verified_share_status(status: &str) -> bool {
    status.is_empty() || status == SHARE_STATUS_VERIFIED
}

pub fn is_provisional_share_status(status: &str) -> bool {
    status == SHARE_STATUS_PROVISIONAL
}

const VALIDATION_STATE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const VALIDATION_STATE_MAX_TRACKED: usize = 100_000;
const VALIDATION_PERSIST_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
const VALIDATION_CLEAR_SYNC_INTERVAL: Duration = Duration::from_secs(1);
const VALIDATION_AUDIT_SCHED_INTERVAL: Duration = Duration::from_secs(2);
const VALIDATION_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);
const VALIDATION_AUDIT_TARGET_QUEUE_MULTIPLIER: usize = 2;
const AUDIT_MAX_ADDRESSES_PER_TICK: usize = 4;
const AUDIT_MAX_SHARES_PER_ADDRESS: usize = 8;
const OVERLOAD_SHED_QUEUE_PCT: f64 = 0.50;
const OVERLOAD_EMERGENCY_QUEUE_PCT: f64 = 0.80;
const OVERLOAD_CLEAR_QUEUE_PCT: f64 = 0.30;
const OVERLOAD_CLEAR_HOLD: Duration = Duration::from_secs(30);
const OVERLOAD_SAMPLE_RATE_FLOOR: f64 = 0.01;
/// The submit queue's depth counts toward overload only once its oldest
/// share has waited this long, so a burst the submit workers drain at once
/// does not hold the verifiers in Shed for the full clear hold.
const OVERLOAD_SUBMIT_DEPTH_MIN_AGE: Duration = Duration::from_secs(2);
const INVALID_SAMPLE_COUNT_THRESHOLD: u64 = 5;
const FORCED_VALIDATION_QUARANTINE_THRESHOLD: f64 = 0.20;
const PROVISIONAL_BACKLOG_VERIFIED_MULTIPLIER: f64 = 8.0;
/// Count policy: while a backlog or coverage hold is active, an address
/// sampled below the ratio rate has at most this multiple of its count-policy
/// sampling probability audited (and never more than `hold_audit_rate`). Its
/// hold clears once a few samples arrive, so a quarter of a large farm's
/// shares would be far more than needed.
const COUNT_HOLD_AUDIT_BOOST: f64 = 4.0;
/// Count policy: the backlog hold is waived once the shares inside the
/// provisional delay hold this fraction of the samples the count target
/// would give over that span (at least one).
const COUNT_RECENT_SAMPLES_FRACTION: f64 = 0.25;
/// Two, so a block candidate never waits for another one's ~0.5 s hash.
pub(crate) const CANDIDATE_VALIDATION_WORKERS: usize = 2;
/// Probation audits verify addresses that have never passed a sample. They
/// run on the audit workers at the lowest priority, in their own bounded
/// queue that is excluded from overload detection, so a flood of brand-new
/// addresses can neither switch sampling off for everyone nor get credited
/// unverified: while the lane is full, such shares are rejected as busy.
const PROBATION_QUEUE_SIZE: usize = 32;
/// Probation audits one network (IP group) may hold at once, so a single
/// host cannot fill the lane and lock out honest newcomers elsewhere.
const PROBATION_MAX_PER_GROUP: usize = 4;
/// Probation work that has waited this long is served before background
/// audits, so a standing payout-coverage backlog cannot starve it.
const PROBATION_MAX_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub(crate) struct ValidationTask {
    pub address: String,
    pub nonce: u64,
    pub difficulty: u64,
    pub header_base: Vec<u8>,
    pub share_target: [u8; 32],
    pub network_target: [u8; 32],
    pub claimed_hash: Option<[u8; 32]>,
    pub candidate_claim: bool,
    pub force_full_verify: bool,
    /// The caller attributes failures of this task to a network source and
    /// penalizes that source directly, so a failure must not count toward
    /// address-level risk (addresses are public; see `source_risk`).
    pub attributed: bool,
    /// Whether a failure counts toward the address's persisted
    /// `invalid_samples` (the history used for strike leniency). False for
    /// sources without verified history on the address, so someone using a
    /// public address cannot inflate its invalid ratio.
    pub count_invalid_at_address: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ValidationResult {
    pub accepted: bool,
    pub reject_reason: Option<&'static str>,
    pub hash: [u8; 32],
    #[cfg(test)]
    pub verified: bool,
    pub is_block_candidate: bool,
    #[cfg(test)]
    pub suspected_fraud: bool,
    pub followup_action: ValidationFollowupAction,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ValidationComputeResult {
    #[cfg(test)]
    pub nonce: u64,
    pub accepted: bool,
    pub reject_reason: Option<&'static str>,
    pub hash: [u8; 32],
    pub verified: bool,
    pub is_block_candidate: bool,
    pub suspected_fraud: bool,
    pub candidate_false_claim: bool,
    pub overload_mode: OverloadMode,
}

#[derive(Debug, Clone, Copy)]
struct ValidationPlan {
    full_verify: bool,
    overload_mode: OverloadMode,
}

#[derive(Debug, Clone, Copy)]
struct AddressStateUpdate<'a> {
    address: &'a str,
    share_id: Option<i64>,
    created_at: SystemTime,
    difficulty: u64,
    accepted: bool,
    sampled: bool,
    invalid_sample: bool,
    provisional_accepted: bool,
    overload_mode: OverloadMode,
    attributed: bool,
    count_invalid_at_address: bool,
}

/// Engine-side hook for audit outcomes. Audits run on validation worker
/// threads, which may block on the store.
pub(crate) trait AuditFeedback: Send + Sync + 'static {
    /// Called once per completed audit of a still-provisional share.
    /// `proven_fake` means the recomputed hash differs from the claimed hash.
    /// `address_good` / `address_invalid` are the address's persisted sample
    /// counts before this audit, for strike proportionality.
    fn on_audit_result(
        &self,
        share_id: i64,
        address: &str,
        proven_fake: bool,
        address_good: u64,
        address_invalid: u64,
    ) -> AuditAttribution;

    /// Address-level escalation for evidence that could not be attributed to
    /// a source. Returns the quarantine end, if one is now active.
    fn quarantine_unattributed(&self, _address: &str, _reason: &str) -> Option<SystemTime> {
        None
    }

    /// An audit found its share already settled (e.g. revoked).
    fn audit_skipped(&self, _share_id: i64) {}

    /// Shares accepted while sampling was degraded that are due for review.
    fn degraded_review_batch(&self, _budget: usize) -> Vec<ShareKey> {
        Vec::new()
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct AuditAttribution {
    /// The share's source is known and was credited/penalized directly.
    pub attributed: bool,
    /// The failure counts toward the address's persisted invalid samples.
    pub count_invalid_at_address: bool,
    /// Shares revoked as a consequence, grouped by address.
    pub revoked: Vec<(String, Vec<ShareKey>)>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ValidationFollowupAction {
    #[default]
    None,
    Quarantine,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OverloadMode {
    #[default]
    Normal,
    Shed,
    Emergency,
}

#[derive(Debug, Clone)]
pub struct PersistedValidationAddressState {
    pub address: String,
    pub total_shares: u64,
    pub sampled_shares: u64,
    pub invalid_samples: u64,
    pub risk_sampled_shares: u64,
    pub risk_invalid_samples: u64,
    pub forced_started_at: Option<SystemTime>,
    pub forced_until: Option<SystemTime>,
    pub forced_sampled_shares: u64,
    pub forced_invalid_samples: u64,
    pub resume_forced_at: Option<SystemTime>,
    pub hold_cause: Option<ValidationHoldCause>,
    pub last_seen_at: SystemTime,
    /// Latest failed sample; under the count policy it keeps the address on
    /// the ratio sampler for the rest of the PPLNS window, across restarts.
    pub last_invalid_sample_at: Option<SystemTime>,
}

#[derive(Debug, Clone)]
pub(crate) struct PersistedValidationProvisional {
    pub address: String,
    pub share_id: Option<i64>,
    pub created_at: SystemTime,
}

#[derive(Debug, Clone)]
pub(crate) struct PersistedValidationAcceptedShare {
    pub address: String,
    pub share_id: i64,
    pub created_at: SystemTime,
    pub difficulty: u64,
    pub verified: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct ValidationClearEvent {
    pub id: i64,
    pub address: String,
    pub cleared_at: SystemTime,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct LoadedValidationState {
    pub states: Vec<PersistedValidationAddressState>,
    pub provisionals: Vec<PersistedValidationProvisional>,
    pub accepted_window: Vec<PersistedValidationAcceptedShare>,
}

pub(crate) trait ValidationStateStore: Send + Sync + 'static {
    fn load_validation_state(
        &self,
        state_cutoff: SystemTime,
        provisional_cutoff: SystemTime,
        accepted_window_cutoff: SystemTime,
        now: SystemTime,
    ) -> Result<LoadedValidationState>;

    fn upsert_validation_state(&self, state: &PersistedValidationAddressState) -> Result<()>;

    fn add_validation_provisional(
        &self,
        address: &str,
        share_id: Option<i64>,
        created_at: SystemTime,
    ) -> Result<()>;

    fn clean_validation_state(
        &self,
        state_cutoff: SystemTime,
        provisional_cutoff: SystemTime,
        now: SystemTime,
    ) -> Result<()>;

    fn latest_validation_clear_event_id(&self) -> Result<i64>;

    fn load_validation_clear_events_since(&self, cursor: i64) -> Result<Vec<ValidationClearEvent>>;

    /// Applies an audit verdict to a share that is still provisional. Returns
    /// false (and changes nothing) if the share was settled meanwhile, e.g.
    /// revoked by a source strike, so a passing audit cannot resurrect it.
    fn complete_validation_audit(&self, update: &ShareReplayUpdate) -> Result<bool>;

    fn load_recent_provisional_audit_shares(
        &self,
        address: &str,
        provisional_cutoff: SystemTime,
        limit: usize,
    ) -> Result<Vec<PendingAuditShare>>;

    fn load_pending_payout_audit_shares(
        &self,
        address: &str,
        config: &Config,
        now: SystemTime,
        limit: usize,
    ) -> Result<Vec<PendingAuditShare>>;

    /// Still-provisional shares by key, with replay data, for review audits.
    fn load_provisional_audit_shares_by_keys(
        &self,
        _keys: &[ShareKey],
    ) -> Result<Vec<PendingAuditShare>> {
        Ok(Vec::new())
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
struct NullValidationStateStore;

#[cfg(test)]
impl ValidationStateStore for NullValidationStateStore {
    fn load_validation_state(
        &self,
        _state_cutoff: SystemTime,
        _provisional_cutoff: SystemTime,
        _accepted_window_cutoff: SystemTime,
        _now: SystemTime,
    ) -> Result<LoadedValidationState> {
        Ok(LoadedValidationState::default())
    }

    fn upsert_validation_state(&self, _state: &PersistedValidationAddressState) -> Result<()> {
        Ok(())
    }

    fn add_validation_provisional(
        &self,
        _address: &str,
        _share_id: Option<i64>,
        _created_at: SystemTime,
    ) -> Result<()> {
        Ok(())
    }

    fn clean_validation_state(
        &self,
        _state_cutoff: SystemTime,
        _provisional_cutoff: SystemTime,
        _now: SystemTime,
    ) -> Result<()> {
        Ok(())
    }

    fn latest_validation_clear_event_id(&self) -> Result<i64> {
        Ok(0)
    }

    fn load_validation_clear_events_since(
        &self,
        _cursor: i64,
    ) -> Result<Vec<ValidationClearEvent>> {
        Ok(Vec::new())
    }

    fn complete_validation_audit(&self, _update: &ShareReplayUpdate) -> Result<bool> {
        Ok(true)
    }

    fn load_recent_provisional_audit_shares(
        &self,
        _address: &str,
        _provisional_cutoff: SystemTime,
        _limit: usize,
    ) -> Result<Vec<PendingAuditShare>> {
        Ok(Vec::new())
    }

    fn load_pending_payout_audit_shares(
        &self,
        _address: &str,
        _config: &Config,
        _now: SystemTime,
        _limit: usize,
    ) -> Result<Vec<PendingAuditShare>> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone)]
struct ValidationAddressState {
    total_shares: u64,
    sampled_shares: u64,
    invalid_samples: u64,
    risk_sampled_shares: u64,
    risk_invalid_samples: u64,
    forced_started_at: Option<SystemTime>,
    forced_until: Option<SystemTime>,
    forced_sampled_shares: u64,
    forced_invalid_samples: u64,
    resume_forced_at: Option<SystemTime>,
    hold_cause: Option<ValidationHoldCause>,
    provisional_at: VecDeque<TrackedProvisionalShare>,
    /// Copy on write: hot paths clone the state to evaluate holds without
    /// committing them, which must not copy the window.
    accepted_window: Arc<AcceptedWindow>,
    last_replay_backfill_at: Option<SystemTime>,
    /// Latest failed sample (persisted). Under the count policy an address
    /// with a failure inside the PPLNS window is sampled at the ratio rate
    /// again, so evidence of fakes restores today's detection power.
    last_invalid_sample_at: Option<SystemTime>,
    last_seen_at: SystemTime,
}

#[derive(Debug, Clone, Copy)]
struct TrackedProvisionalShare {
    share_id: Option<i64>,
    created_at: SystemTime,
}

#[derive(Debug, Clone, Copy)]
struct AcceptedWindowShare {
    share_id: i64,
    created_at: SystemTime,
    difficulty: u64,
    verified: bool,
}

/// An address's accepted shares inside the PPLNS window, kept sorted by
/// creation time, with running totals and the sorted creation times of its
/// verified shares. The hold checks run on every share under the state lock,
/// so they read these instead of rescanning the window: totals for the whole
/// window, a binary search plus the recent tail for the provisional delay,
/// and the gaps between samples for count coverage.
#[derive(Debug, Clone, Default)]
struct AcceptedWindow {
    shares: VecDeque<AcceptedWindowShare>,
    /// `created_at` of every verified share, ascending.
    sample_times: VecDeque<SystemTime>,
    verified_difficulty: u64,
    provisional_shares: u64,
    provisional_difficulty: u64,
}

impl AcceptedWindow {
    fn len(&self) -> usize {
        self.shares.len()
    }

    fn is_empty(&self) -> bool {
        self.shares.is_empty()
    }

    fn iter(&self) -> std::collections::vec_deque::Iter<'_, AcceptedWindowShare> {
        self.shares.iter()
    }

    fn verified_shares(&self) -> u64 {
        self.sample_times.len() as u64
    }

    fn front(&self) -> Option<&AcceptedWindowShare> {
        self.shares.front()
    }

    /// Inserts in creation order (after shares with the same time). Shares
    /// arrive almost in order, so this searches back from the end.
    fn push(&mut self, share: AcceptedWindowShare) {
        let pos = self
            .shares
            .iter()
            .rposition(|existing| existing.created_at <= share.created_at)
            .map_or(0, |idx| idx + 1);
        self.shares.insert(pos, share);
        self.add_totals(&share);
    }

    fn add_totals(&mut self, share: &AcceptedWindowShare) {
        if share.verified {
            self.verified_difficulty = self.verified_difficulty.saturating_add(share.difficulty);
            insert_sorted(&mut self.sample_times, share.created_at);
        } else {
            self.provisional_shares = self.provisional_shares.saturating_add(1);
            self.provisional_difficulty =
                self.provisional_difficulty.saturating_add(share.difficulty);
        }
    }

    fn remove_totals(&mut self, share: &AcceptedWindowShare) {
        if share.verified {
            self.verified_difficulty = self.verified_difficulty.saturating_sub(share.difficulty);
            remove_sorted(&mut self.sample_times, share.created_at);
        } else {
            self.provisional_shares = self.provisional_shares.saturating_sub(1);
            self.provisional_difficulty =
                self.provisional_difficulty.saturating_sub(share.difficulty);
        }
    }

    fn pop_front(&mut self) -> Option<AcceptedWindowShare> {
        let share = self.shares.pop_front()?;
        self.remove_totals(&share);
        Some(share)
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    /// Marks the share verified; false if it is not in the window.
    fn mark_verified(&mut self, share_id: i64) -> bool {
        let Some(pos) = self
            .shares
            .iter()
            .rposition(|share| share.share_id == share_id)
        else {
            return false;
        };
        let share = self.shares[pos];
        if !share.verified {
            self.remove_totals(&share);
            self.shares[pos].verified = true;
            let updated = self.shares[pos];
            self.add_totals(&updated);
        }
        true
    }

    fn remove_share(&mut self, share_id: i64) {
        if let Some(pos) = self
            .shares
            .iter()
            .rposition(|share| share.share_id == share_id)
        {
            if let Some(share) = self.shares.remove(pos) {
                self.remove_totals(&share);
            }
        }
    }

    fn retain(&mut self, keep: impl FnMut(&AcceptedWindowShare) -> bool) {
        let mut keep = keep;
        let before = self.shares.len();
        self.shares.retain(|share| keep(share));
        if self.shares.len() != before {
            self.rebuild_totals();
        }
    }

    fn rebuild_totals(&mut self) {
        let shares = std::mem::take(&mut self.shares);
        *self = Self::default();
        for share in &shares {
            self.add_totals(share);
        }
        self.shares = shares;
    }

    /// Index of the first share created after `at`.
    fn first_after(&self, at: SystemTime) -> usize {
        self.shares.partition_point(|share| share.created_at <= at)
    }

    /// Index of the first share created at or after `at`.
    fn first_at_or_after(&self, at: SystemTime) -> usize {
        self.shares.partition_point(|share| share.created_at < at)
    }

    /// Unverified shares and their difficulty from index `from` to the end.
    fn provisional_from(&self, from: usize) -> (u64, u64) {
        self.shares
            .range(from..)
            .filter(|share| !share.verified)
            .fold((0, 0), |(count, difficulty), share| {
                (count + 1, difficulty.saturating_add(share.difficulty))
            })
    }

    /// Test helper: edit shares in place, then restore order and totals.
    #[cfg(test)]
    fn edit(&mut self, edit: impl FnOnce(&mut VecDeque<AcceptedWindowShare>)) {
        edit(&mut self.shares);
        self.shares
            .make_contiguous()
            .sort_by_key(|share| share.created_at);
        self.rebuild_totals();
    }
}

fn insert_sorted(times: &mut VecDeque<SystemTime>, at: SystemTime) {
    let pos = times.partition_point(|existing| *existing <= at);
    times.insert(pos, at);
}

fn remove_sorted(times: &mut VecDeque<SystemTime>, at: SystemTime) {
    let pos = times.partition_point(|existing| *existing < at);
    if times.get(pos) == Some(&at) {
        times.remove(pos);
    }
}

impl Default for ValidationAddressState {
    fn default() -> Self {
        Self {
            total_shares: 0,
            sampled_shares: 0,
            invalid_samples: 0,
            risk_sampled_shares: 0,
            risk_invalid_samples: 0,
            forced_started_at: None,
            forced_until: None,
            forced_sampled_shares: 0,
            forced_invalid_samples: 0,
            resume_forced_at: None,
            hold_cause: None,
            provisional_at: VecDeque::new(),
            accepted_window: Arc::default(),
            last_replay_backfill_at: None,
            last_invalid_sample_at: None,
            last_seen_at: SystemTime::now(),
        }
    }
}

impl ValidationAddressState {
    fn window_mut(&mut self) -> &mut AcceptedWindow {
        Arc::make_mut(&mut self.accepted_window)
    }

    fn clear_risk_window(&mut self) {
        self.risk_sampled_shares = 0;
        self.risk_invalid_samples = 0;
    }

    fn clear_forced_review(&mut self) {
        self.forced_started_at = None;
        self.forced_until = None;
        self.forced_sampled_shares = 0;
        self.forced_invalid_samples = 0;
        self.resume_forced_at = None;
        self.hold_cause = None;
        self.last_replay_backfill_at = None;
    }

    fn start_forced_review(
        &mut self,
        start_at: SystemTime,
        duration: Duration,
        cause: ValidationHoldCause,
    ) {
        self.forced_started_at = Some(start_at);
        self.forced_until = Some(start_at + duration);
        self.forced_sampled_shares = 0;
        self.forced_invalid_samples = 0;
        self.resume_forced_at = None;
        self.hold_cause = Some(cause);
        self.last_replay_backfill_at = None;
        self.clear_risk_window();
    }

    fn start_temporary_hold(
        &mut self,
        start_at: SystemTime,
        duration: Duration,
        cause: ValidationHoldCause,
    ) {
        self.forced_started_at = None;
        self.forced_until = Some(start_at + duration);
        self.resume_forced_at = None;
        self.hold_cause = Some(cause);
        self.last_replay_backfill_at = None;
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ValidationSnapshot {
    pub in_flight: i64,
    pub candidate_queue_depth: usize,
    pub regular_queue_depth: usize,
    pub audit_queue_depth: usize,
    pub candidate_oldest_age_millis: Option<u64>,
    pub regular_oldest_age_millis: Option<u64>,
    pub audit_oldest_age_millis: Option<u64>,
    pub candidate_wait: PercentileSummary,
    pub regular_wait: PercentileSummary,
    pub audit_wait: PercentileSummary,
    pub validation_duration: PercentileSummary,
    pub audit_duration: PercentileSummary,
    pub tracked_addresses: usize,
    pub forced_verify_addresses: usize,
    pub total_shares: u64,
    pub sampled_shares: u64,
    pub invalid_samples: u64,
    pub pending_provisional: u64,
    pub fraud_detections: u64,
    pub candidate_false_claims: u64,
    pub hot_accepts: u64,
    pub sync_full_verifies: u64,
    pub audit_enqueued: u64,
    pub audit_verified: u64,
    pub audit_rejected: u64,
    pub audit_deferred: u64,
    pub overload_mode: OverloadMode,
    pub effective_sample_rate: f64,
    #[serde(default)]
    pub probation_queue_depth: usize,
    #[serde(default)]
    pub probation_enqueued: u64,
    #[serde(default)]
    pub probation_rejected: u64,
    /// Process-lifetime time spent in each overload mode.
    #[serde(default)]
    pub overload_normal_millis_total: u64,
    #[serde(default)]
    pub overload_shed_millis_total: u64,
    #[serde(default)]
    pub overload_emergency_millis_total: u64,
    #[serde(default)]
    pub overload_transitions_total: u64,
    #[serde(default)]
    pub sync_queue_depth: usize,
    #[serde(default)]
    pub arena: Option<PowArenaPoolStats>,
}

struct QueuedTask {
    task: ValidationTask,
    result_tx: flume::Sender<ValidationComputeResult>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ValidationAuditSource {
    Sampled,
    ForcedReview,
    PayoutCoverage,
    ProvisionalBacklog,
    Probation,
    DegradedReview,
}

#[derive(Debug, Clone)]
struct QueuedAuditTask {
    share: PendingAuditShare,
    source: ValidationAuditSource,
}

#[derive(Debug, Clone)]
struct QueuedProbationTask {
    task: QueuedAuditTask,
    group: String,
}

enum RegularWorkItem {
    Sync(QueuedTask),
    Audit(QueuedAuditTask),
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RegularSubmitPlan {
    pub sync_full_verify: bool,
    pub enqueue_audit: bool,
    pub audit_source: Option<ValidationAuditSource>,
    pub overload_mode: OverloadMode,
    /// The address has never passed a sample and needs a probation audit;
    /// the caller must reserve a probation slot or reject the share as busy.
    pub probation: bool,
}

#[derive(Debug, Clone, Copy)]
struct OverloadState {
    mode: OverloadMode,
    below_clear_started_at: Option<Instant>,
    accounted_until: Option<Instant>,
    /// Indexed by `overload_mode_index`.
    mode_millis: [u64; 3],
    transitions: u64,
}

impl Default for OverloadState {
    fn default() -> Self {
        Self {
            mode: OverloadMode::Normal,
            below_clear_started_at: None,
            accounted_until: None,
            mode_millis: [0; 3],
            transitions: 0,
        }
    }
}

impl OverloadState {
    /// Charges the time since the last evaluation to the mode that was active.
    fn account(&mut self, now: Instant) {
        if let Some(since) = self.accounted_until {
            let millis = now.saturating_duration_since(since).as_millis() as u64;
            let slot = &mut self.mode_millis[overload_mode_index(self.mode)];
            *slot = slot.saturating_add(millis);
        }
        if self.accounted_until.is_none_or(|since| now > since) {
            self.accounted_until = Some(now);
        }
    }
}

fn overload_mode_index(mode: OverloadMode) -> usize {
    match mode {
        OverloadMode::Normal => 0,
        OverloadMode::Shed => 1,
        OverloadMode::Emergency => 2,
    }
}

struct ValidationInner {
    live_config: Arc<LiveConfig>,
    hasher: Arc<dyn PowHasher>,
    state: Mutex<HashMap<String, ValidationAddressState>>,
    rng: Mutex<StdRng>,
    in_flight: AtomicI64,
    fraud: AtomicU64,
    candidate_false_claims: AtomicU64,
    hot_accepts: AtomicU64,
    sync_full_verifies: AtomicU64,
    audit_enqueued: AtomicU64,
    audit_verified: AtomicU64,
    audit_rejected: AtomicU64,
    audit_deferred: AtomicU64,
    state_store: Arc<dyn ValidationStateStore>,
    last_cleanup_at: Mutex<Option<Instant>>,
    last_clear_sync_at: Mutex<Option<Instant>>,
    last_clear_event_id: Mutex<i64>,
    candidate_queue: QueueTracker,
    sync_queue: QueueTracker,
    regular_queue: QueueTracker,
    audit_queue: QueueTracker,
    audit_pending_shares: Mutex<HashSet<i64>>,
    regular_tx: flume::Sender<RegularWorkItem>,
    audit_tx: flume::Sender<QueuedAuditTask>,
    submit_regular_queue: Mutex<Option<Arc<QueueTracker>>>,
    validation_duration: Mutex<LatencyWindow>,
    audit_duration: Mutex<LatencyWindow>,
    /// Pure hasher time per lane, excluding queueing and bookkeeping.
    hash_durations: NamedLatencyHistograms,
    overload: Mutex<OverloadState>,
    audit_feedback: Mutex<Option<Arc<dyn AuditFeedback>>>,
    probation_tx: flume::Sender<QueuedProbationTask>,
    probation_queue: QueueTracker,
    probation: Mutex<ProbationState>,
    probation_enqueued: AtomicU64,
    probation_rejected: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbationReservation {
    Reserved,
    /// Another share of this address already holds the probation slot.
    AlreadyPending,
    /// The lane, or this network's share of it, is full.
    Saturated,
}

#[derive(Debug, Default)]
struct ProbationState {
    /// Addresses with a reserved or queued probation audit.
    pending_addresses: HashSet<String>,
    reserved_by_group: HashMap<String, usize>,
    reserved_total: usize,
}

pub(crate) struct ValidationEngine {
    inner: Arc<ValidationInner>,
    candidate_tx: flume::Sender<QueuedTask>,
    /// Synchronous verifies hold a miner's answer, so regular verifiers take
    /// them ahead of queued live audits.
    sync_tx: flume::Sender<QueuedTask>,
    shutdown: Arc<AtomicBool>,
    maintenance_worker: Option<thread::JoinHandle<()>>,
    candidate_workers: Vec<thread::JoinHandle<()>>,
    regular_workers: Vec<thread::JoinHandle<()>>,
    audit_workers: Vec<thread::JoinHandle<()>>,
}

impl ValidationEngine {
    #[cfg(test)]
    pub(crate) fn new(config: Config, hasher: Arc<dyn PowHasher>) -> Self {
        Self::new_with_state_store(config, hasher, Arc::new(NullValidationStateStore))
    }

    pub(crate) fn new_with_state_store(
        config: Config,
        hasher: Arc<dyn PowHasher>,
        state_store: Arc<dyn ValidationStateStore>,
    ) -> Self {
        let candidate_workers = CANDIDATE_VALIDATION_WORKERS;
        let regular_workers = config.regular_verifier_count();
        let audit_workers = config.audit_verifier_count();
        let candidate_queue_size = CANDIDATE_VALIDATION_QUEUE_SIZE;
        let regular_queue_size = config.regular_validation_queue_size();
        let audit_queue_size = config.audit_validation_queue_size();

        let (candidate_tx, candidate_rx) = flume::bounded::<QueuedTask>(candidate_queue_size);
        let (regular_tx, regular_rx) = flume::bounded::<RegularWorkItem>(regular_queue_size);
        let (sync_tx, sync_rx) = flume::bounded::<QueuedTask>(regular_queue_size.max(1));
        let (audit_tx, audit_rx) = flume::bounded::<QueuedAuditTask>(audit_queue_size);
        let (probation_tx, probation_rx) =
            flume::bounded::<QueuedProbationTask>(PROBATION_QUEUE_SIZE);
        let shutdown = Arc::new(AtomicBool::new(false));
        let initial_clear_event_id = match state_store.latest_validation_clear_event_id() {
            Ok(value) => value.max(0),
            Err(err) => {
                tracing::warn!(error = %err, "failed loading validation clear cursor");
                0
            }
        };
        let initial_state = load_initial_validation_state(&config, state_store.as_ref());

        let inner = Arc::new(ValidationInner {
            live_config: Arc::new(LiveConfig::new(config)),
            hasher,
            state: Mutex::new(initial_state),
            rng: Mutex::new(StdRng::from_entropy()),
            in_flight: AtomicI64::new(0),
            fraud: AtomicU64::new(0),
            candidate_false_claims: AtomicU64::new(0),
            hot_accepts: AtomicU64::new(0),
            sync_full_verifies: AtomicU64::new(0),
            audit_enqueued: AtomicU64::new(0),
            audit_verified: AtomicU64::new(0),
            audit_rejected: AtomicU64::new(0),
            audit_deferred: AtomicU64::new(0),
            state_store,
            last_cleanup_at: Mutex::new(None),
            last_clear_sync_at: Mutex::new(None),
            last_clear_event_id: Mutex::new(initial_clear_event_id),
            candidate_queue: QueueTracker::new(512),
            sync_queue: QueueTracker::new(512),
            regular_queue: QueueTracker::new(512),
            audit_queue: QueueTracker::new(512),
            audit_pending_shares: Mutex::new(HashSet::new()),
            regular_tx: regular_tx.clone(),
            audit_tx: audit_tx.clone(),
            submit_regular_queue: Mutex::new(None),
            validation_duration: Mutex::new(default_latency_window()),
            audit_duration: Mutex::new(default_latency_window()),
            hash_durations: NamedLatencyHistograms::default(),
            overload: Mutex::new(OverloadState::default()),
            audit_feedback: Mutex::new(None),
            probation_tx,
            probation_queue: QueueTracker::new(512),
            probation: Mutex::new(ProbationState::default()),
            probation_enqueued: AtomicU64::new(0),
            probation_rejected: AtomicU64::new(0),
        });

        let mut candidate_handles = Vec::with_capacity(candidate_workers);
        for _ in 0..candidate_workers {
            let inner_cloned = Arc::clone(&inner);
            let candidate_rx = candidate_rx.clone();
            let shutdown = Arc::clone(&shutdown);
            candidate_handles.push(thread::spawn(move || {
                while !shutdown.load(Ordering::Relaxed) {
                    match candidate_rx.recv_timeout(Duration::from_millis(25)) {
                        Ok(queued) => inner_cloned.process(queued, true),
                        Err(flume::RecvTimeoutError::Timeout) => continue,
                        Err(flume::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }));
        }

        let mut regular_handles = Vec::with_capacity(regular_workers);
        for _ in 0..regular_workers {
            let inner_cloned = Arc::clone(&inner);
            let regular_rx = regular_rx.clone();
            let sync_rx = sync_rx.clone();
            let shutdown = Arc::clone(&shutdown);
            regular_handles.push(thread::spawn(move || {
                while !shutdown.load(Ordering::Relaxed) {
                    // A queued synchronous verify is a miner waiting for its
                    // answer (with a timeout); live audits are not.
                    if let Ok(queued) = sync_rx.try_recv() {
                        inner_cloned.process(queued, false);
                        continue;
                    }
                    let next = flume::Selector::new()
                        .recv(&sync_rx, |item| item.map(RegularWorkItem::Sync))
                        .recv(&regular_rx, |item| item)
                        .wait_timeout(Duration::from_millis(25));
                    match next {
                        Ok(Ok(queued)) => inner_cloned.process_regular_work(queued),
                        Ok(Err(_)) => break,
                        Err(_) => continue,
                    }
                }
            }));
        }

        let mut audit_handles = Vec::with_capacity(audit_workers);
        for _ in 0..audit_workers {
            let inner_cloned = Arc::clone(&inner);
            let audit_rx = audit_rx.clone();
            let probation_rx = probation_rx.clone();
            let shutdown = Arc::clone(&shutdown);
            audit_handles.push(thread::spawn(move || {
                while !shutdown.load(Ordering::Relaxed) {
                    // Background (payout coverage) audits protect existing
                    // credit; probation for never-verified addresses is last,
                    // unless it has waited too long.
                    if inner_cloned.probation_overdue() {
                        if let Ok(queued) = probation_rx.try_recv() {
                            inner_cloned.process_probation_audit(queued);
                            continue;
                        }
                    }
                    if let Ok(queued) = audit_rx.try_recv() {
                        inner_cloned.process_background_audit(queued);
                        continue;
                    }
                    if let Ok(queued) = probation_rx.try_recv() {
                        inner_cloned.process_probation_audit(queued);
                        continue;
                    }
                    let next = flume::Selector::new()
                        .recv(&audit_rx, |item| item.map(either_audit_left))
                        .recv(&probation_rx, |item| item.map(either_audit_right))
                        .wait_timeout(Duration::from_millis(25));
                    match next {
                        Ok(Ok(AuditWork::Background(queued))) => {
                            inner_cloned.process_background_audit(queued)
                        }
                        Ok(Ok(AuditWork::Probation(queued))) => {
                            inner_cloned.process_probation_audit(queued)
                        }
                        Ok(Err(_)) => break,
                        Err(_) => continue,
                    }
                }
            }));
        }

        let maintenance_inner = Arc::clone(&inner);
        let maintenance_shutdown = Arc::clone(&shutdown);
        let maintenance_worker = Some(thread::spawn(move || {
            while !maintenance_shutdown.load(Ordering::Relaxed) {
                maintenance_inner.maintenance_tick();
                thread::sleep(VALIDATION_MAINTENANCE_INTERVAL);
            }
        }));

        tracing::info!(
            candidate_validation_workers = candidate_workers,
            regular_validation_workers = regular_workers,
            audit_workers = audit_workers,
            candidate_queue = candidate_queue_size,
            regular_queue = regular_queue_size,
            audit_queue = audit_queue_size,
            "validation engine initialized"
        );

        Self {
            inner,
            candidate_tx,
            sync_tx,
            shutdown,
            maintenance_worker,
            candidate_workers: candidate_handles,
            regular_workers: regular_handles,
            audit_workers: audit_handles,
        }
    }

    pub(crate) fn submit(
        &self,
        task: ValidationTask,
        candidate: bool,
    ) -> Option<flume::Receiver<ValidationComputeResult>> {
        let (tx, rx) = flume::bounded(1);
        let queued = QueuedTask {
            task,
            result_tx: tx,
        };
        let queued_at = Instant::now();
        let tracker_id = if candidate {
            self.inner.candidate_queue.push(queued_at)
        } else {
            self.inner.sync_queue.push(queued_at)
        };

        if candidate {
            match self.candidate_tx.try_send(queued) {
                Ok(()) => {
                    self.inner.evaluate_overload(Instant::now());
                    Some(rx)
                }
                Err(flume::TrySendError::Full(_)) | Err(flume::TrySendError::Disconnected(_)) => {
                    self.inner.candidate_queue.remove(tracker_id);
                    None
                }
            }
        } else {
            match self.sync_tx.try_send(queued) {
                Ok(()) => {
                    self.inner.evaluate_overload(Instant::now());
                    Some(rx)
                }
                Err(flume::TrySendError::Full(_)) | Err(flume::TrySendError::Disconnected(_)) => {
                    self.inner.sync_queue.remove(tracker_id);
                    None
                }
            }
        }
    }

    pub(crate) fn process_inline(&self, task: ValidationTask) -> ValidationResult {
        let started_at = Instant::now();
        self.inner.in_flight.fetch_add(1, Ordering::Relaxed);
        let prepared = self.inner.prepare_task(&task.address);
        let computed = self.inner.compute_task(&task, prepared, "inline");
        if computed.verified {
            self.inner
                .sync_full_verifies
                .fetch_add(1, Ordering::Relaxed);
        }
        let result = self.inner.finalize_result(&task, computed);
        self.inner.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.inner
            .validation_duration
            .lock()
            .record(started_at.elapsed());
        self.inner.evaluate_overload(Instant::now());
        result
    }

    pub(crate) fn complete_result(
        &self,
        task: &ValidationTask,
        computed: ValidationComputeResult,
    ) -> ValidationResult {
        self.inner.finalize_result(task, computed)
    }

    /// Plans a regular share's verification. Treats the source as
    /// established; see `plan_regular_submit_for_source`.
    #[cfg(test)]
    pub(crate) fn plan_regular_submit(&self, address: &str) -> RegularSubmitPlan {
        self.inner.plan_regular_submit(address, true)
    }

    /// Plans a regular share's verification. Under the count policy only an
    /// established source (address and IP group with verified history) may
    /// be sampled below the ratio rate; others keep the ratio sampler.
    pub(crate) fn plan_regular_submit_for_source(
        &self,
        address: &str,
        source_established: bool,
    ) -> RegularSubmitPlan {
        self.inner.plan_regular_submit(address, source_established)
    }

    pub(crate) fn record_hot_accept(
        &self,
        address: &str,
        share_id: i64,
        difficulty: u64,
        created_at: SystemTime,
        live_audit: Option<PendingAuditShare>,
        plan: RegularSubmitPlan,
    ) {
        self.inner.record_hot_accept(
            address,
            share_id,
            difficulty,
            created_at,
            plan.overload_mode,
        );
        if let (true, Some(source), Some(share)) =
            (plan.enqueue_audit, plan.audit_source, live_audit)
        {
            self.inner.enqueue_live_audit(share, source);
        }
    }

    /// Reserves a probation audit slot for a never-verified address. False
    /// means the lane (or this network's share of it) is saturated and the
    /// share must be rejected as busy rather than accepted unverified.
    pub(crate) fn reserve_probation(&self, address: &str, group: &str) -> ProbationReservation {
        self.inner.reserve_probation(address, group)
    }

    /// Queues the probation audit for a share whose slot was reserved.
    pub(crate) fn enqueue_probation_audit(&self, share: PendingAuditShare, group: &str) {
        self.inner.enqueue_probation_audit(share, group);
    }

    /// Releases a reservation whose share was never persisted.
    pub(crate) fn cancel_probation(&self, address: &str, group: &str) {
        self.inner.release_probation(address, group);
    }

    /// (verified-good, invalid) samples persisted for the address.
    pub(crate) fn address_sample_counts(&self, address: &str) -> (u64, u64) {
        self.inner.address_sample_counts(address)
    }

    /// Audits a share on the audit lane (bounded, outside overload
    /// detection); dropped if the lane is full.
    pub(crate) fn enqueue_source_boost_audit(&self, share: PendingAuditShare) {
        self.inner
            .enqueue_background_audit(share, ValidationAuditSource::Sampled);
    }

    /// Test hook: schedule degraded-window reviews as the Normal-mode
    /// maintenance tick would.
    #[cfg(test)]
    pub(crate) fn run_degraded_reviews_now(&self) {
        self.inner.schedule_degraded_reviews();
    }

    pub(crate) fn attach_audit_feedback(&self, feedback: Arc<dyn AuditFeedback>) {
        *self.inner.audit_feedback.lock() = Some(feedback);
    }

    /// Drops revoked shares from in-memory coverage/backlog accounting.
    pub(crate) fn forget_revoked_shares(&self, address: &str, shares: &[ShareKey]) {
        self.inner.forget_revoked_shares(address, shares);
    }

    pub(crate) fn attach_submit_regular_queue(&self, queue: Arc<QueueTracker>) {
        *self.inner.submit_regular_queue.lock() = Some(queue);
        self.inner.evaluate_overload(Instant::now());
    }

    pub(crate) fn snapshot(&self) -> ValidationSnapshot {
        self.inner.snapshot()
    }

    /// Applies the hot settings of `next`; returns the names that changed.
    pub(crate) fn reload_hot_config(&self, next: &Config) -> Vec<&'static str> {
        self.inner.live_config.apply_hot(next)
    }

    /// Cumulative latency histograms by metric family, then lane.
    pub(crate) fn latency_histograms(
        &self,
    ) -> BTreeMap<String, BTreeMap<String, LatencyHistogramSnapshot>> {
        let inner = &self.inner;
        let queue_waits = [
            ("candidate", &inner.candidate_queue),
            ("sync", &inner.sync_queue),
            ("regular", &inner.regular_queue),
            ("audit", &inner.audit_queue),
            ("probation", &inner.probation_queue),
        ]
        .into_iter()
        .map(|(lane, queue)| (lane.to_string(), queue.wait_histogram()))
        .collect();
        BTreeMap::from([
            (
                "validation_hash".to_string(),
                inner.hash_durations.snapshot(),
            ),
            ("validation_queue_wait".to_string(), queue_waits),
        ])
    }

    pub(crate) fn schedule_forced_review_after(&self, address: &str, start_at: SystemTime) {
        self.inner.schedule_forced_review_after(address, start_at);
    }
}

enum AuditWork {
    Background(QueuedAuditTask),
    Probation(QueuedProbationTask),
}

fn either_audit_left(task: QueuedAuditTask) -> AuditWork {
    AuditWork::Background(task)
}

fn either_audit_right(task: QueuedProbationTask) -> AuditWork {
    AuditWork::Probation(task)
}

impl Drop for ValidationEngine {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.maintenance_worker.take() {
            let _ = handle.join();
        }
        while let Some(handle) = self.candidate_workers.pop() {
            let _ = handle.join();
        }
        while let Some(handle) = self.regular_workers.pop() {
            let _ = handle.join();
        }
        while let Some(handle) = self.audit_workers.pop() {
            let _ = handle.join();
        }
    }
}

impl ValidationInner {
    /// Snapshot of the current configuration; hot settings may change
    /// between calls (see `Config::with_hot_settings_from`).
    fn config(&self) -> Arc<Config> {
        self.live_config.get()
    }

    fn maintenance_tick(&self) {
        self.sync_external_clears(false);
        let now = SystemTime::now();
        self.refresh_dynamic_state(now);
        let overload_mode = self.evaluate_overload(Instant::now());
        if overload_mode == OverloadMode::Normal {
            self.schedule_background_audits(now);
            // Degraded-window reviews wait for capacity to return so they do
            // not compete for CPU with the regular verifiers during overload;
            // PPLNS credit only settles once a block matures.
            self.schedule_degraded_reviews();
        }
    }

    fn schedule_degraded_reviews(&self) {
        let Some(feedback) = self.audit_feedback() else {
            return;
        };
        let target_depth = self
            .config()
            .audit_verifier_count()
            .saturating_mul(VALIDATION_AUDIT_TARGET_QUEUE_MULTIPLIER)
            .max(1);
        let depth = self.audit_queue.snapshot(Instant::now()).depth;
        let budget = target_depth.saturating_sub(depth);
        if budget == 0 {
            return;
        }
        let keys = feedback.degraded_review_batch(budget);
        if keys.is_empty() {
            return;
        }
        let shares = match self
            .state_store
            .load_provisional_audit_shares_by_keys(&keys)
        {
            Ok(shares) => shares,
            Err(err) => {
                tracing::warn!(
                    shares = keys.len(),
                    error = %err,
                    "failed loading degraded-window review shares"
                );
                Vec::new()
            }
        };
        let loaded = shares
            .iter()
            .map(|share| share.share_id)
            .collect::<HashSet<_>>();
        for key in keys.iter().filter(|key| !loaded.contains(&key.id)) {
            // Already verified or revoked; nothing left to review.
            feedback.audit_skipped(key.id);
        }
        let scheduled = shares.len();
        for share in shares {
            self.enqueue_background_audit(share, ValidationAuditSource::DegradedReview);
        }
        if scheduled > 0 {
            tracing::debug!(scheduled, "scheduled degraded-window validation reviews");
        }
    }

    fn process(&self, queued: QueuedTask, candidate_lane: bool) {
        let started_at = Instant::now();
        if candidate_lane {
            self.candidate_queue.pop_and_record_wait(started_at);
        } else {
            self.sync_queue.pop_and_record_wait(started_at);
        }
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        let prepared = self.prepare_task(&queued.task.address);
        let lane = if candidate_lane { "candidate" } else { "sync" };
        let result = self.compute_task(&queued.task, prepared, lane);
        if result.verified {
            self.sync_full_verifies.fetch_add(1, Ordering::Relaxed);
        }
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.validation_duration.lock().record(started_at.elapsed());
        self.evaluate_overload(Instant::now());
        let _ = queued.result_tx.send(result);
    }

    fn process_regular_work(&self, queued: RegularWorkItem) {
        match queued {
            RegularWorkItem::Sync(task) => self.process(task, false),
            RegularWorkItem::Audit(task) => self.process_live_audit(task),
        }
    }

    fn prepare_task(&self, address: &str) -> ValidationPlan {
        self.sync_external_clears(self.address_has_live_hold(address));
        let overload_mode = self.evaluate_overload(Instant::now());
        let full_verify = self.should_fully_verify(address, overload_mode);
        ValidationPlan {
            full_verify,
            overload_mode,
        }
    }

    fn compute_task(
        &self,
        task: &ValidationTask,
        plan: ValidationPlan,
        lane: &'static str,
    ) -> ValidationComputeResult {
        let full_verify = task.force_full_verify || plan.full_verify;

        let mut result = ValidationComputeResult {
            #[cfg(test)]
            nonce: task.nonce,
            accepted: false,
            reject_reason: None,
            hash: [0u8; 32],
            verified: full_verify,
            is_block_candidate: false,
            suspected_fraud: false,
            candidate_false_claim: false,
            overload_mode: plan.overload_mode,
        };

        if full_verify {
            let hash_started_at = Instant::now();
            let hashed = self.hasher.hash(&task.header_base, task.nonce);
            self.hash_durations.record(lane, hash_started_at.elapsed());
            let hash = match hashed {
                Ok(hash) => hash,
                Err(err) => {
                    tracing::warn!(
                        address = %task.address,
                        nonce = task.nonce,
                        error = %err,
                        "share hash computation failed"
                    );
                    result.reject_reason = Some("hash computation failed");
                    return result;
                }
            };
            result.hash = hash;

            if let Some(claimed_hash) = task.claimed_hash {
                if claimed_hash != hash {
                    result.reject_reason = Some("invalid share proof");
                    result.suspected_fraud = true;
                    result.candidate_false_claim = task.candidate_claim;
                } else if !check_target(hash, task.share_target) {
                    result.reject_reason = Some("low difficulty share");
                } else {
                    result.accepted = true;
                    result.is_block_candidate = check_target(hash, task.network_target);
                }
            } else if !check_target(hash, task.share_target) {
                result.reject_reason = Some("low difficulty share");
            } else {
                result.accepted = true;
                result.is_block_candidate = check_target(hash, task.network_target);
            }
        } else {
            match task.claimed_hash {
                None => {
                    result.reject_reason = Some("claimed hash required");
                }
                Some(claimed_hash) if !check_target(claimed_hash, task.share_target) => {
                    result.reject_reason = Some("low difficulty share");
                }
                Some(claimed_hash) => {
                    result.accepted = true;
                    result.hash = claimed_hash;
                    result.is_block_candidate = check_target(claimed_hash, task.network_target);
                }
            }
        }

        result
    }

    fn should_fully_verify(&self, address: &str, overload_mode: OverloadMode) -> bool {
        if self.config().validation_mode == "full" {
            return true;
        }

        let now = SystemTime::now();
        let mut state = self.state.lock();
        self.prune_expired_locked(&mut state, address, now);
        let mut default_state = ValidationAddressState::default();
        prune_accepted_window(&mut default_state, &self.config(), now);
        let st = state.get(address).unwrap_or(&default_state);
        let mut effective = st.clone();
        self.prune_provisional_locked(&mut effective, now);
        prune_accepted_window(&mut effective, &self.config(), now);
        refresh_dynamic_validation_hold(&mut effective, &self.config(), now);

        if effective
            .resume_forced_at
            .is_some_and(|start_at| start_at <= now)
            || effective.forced_started_at.is_some()
            || effective
                .forced_until
                .is_some_and(|deadline| now < deadline)
        {
            return true;
        }

        if overload_mode == OverloadMode::Normal
            && should_force_for_provisional_backlog(&effective, &self.config(), now)
        {
            return true;
        }

        if overload_mode == OverloadMode::Normal
            && should_force_for_payout_coverage(&effective, &self.config(), now)
        {
            return true;
        }

        if overload_mode == OverloadMode::Emergency {
            return false;
        }

        if overload_mode == OverloadMode::Normal {
            let next_share_idx = effective.total_shares.saturating_add(1);
            if self.config().warmup_shares > 0
                && next_share_idx <= self.config().warmup_shares as u64
            {
                return true;
            }
            if self.config().min_sample_every > 0
                && next_share_idx.is_multiple_of(self.config().min_sample_every as u64)
            {
                return true;
            }
        }

        let rate = self.effective_sample_rate(overload_mode);
        if rate <= 0.0 {
            return false;
        }
        if rate >= 1.0 {
            return true;
        }

        self.rng.lock().gen::<f64>() < rate
    }

    fn plan_regular_submit(&self, address: &str, source_established: bool) -> RegularSubmitPlan {
        self.sync_external_clears(self.address_has_live_hold(address));
        let overload_mode = self.evaluate_overload(Instant::now());
        if self.config().validation_mode == "full" {
            return RegularSubmitPlan {
                sync_full_verify: true,
                enqueue_audit: false,
                audit_source: None,
                overload_mode,
                probation: false,
            };
        }

        let now = SystemTime::now();
        let mut state = self.state.lock();
        self.prune_expired_locked(&mut state, address, now);
        let mut default_state = ValidationAddressState::default();
        prune_accepted_window(&mut default_state, &self.config(), now);
        let st = state.get(address).unwrap_or(&default_state);
        let mut effective = st.clone();
        self.prune_provisional_locked(&mut effective, now);
        prune_accepted_window(&mut effective, &self.config(), now);
        refresh_dynamic_validation_hold(&mut effective, &self.config(), now);

        let forced_review = effective
            .resume_forced_at
            .is_some_and(|start_at| start_at <= now)
            || effective.forced_started_at.is_some();
        let active_temporary_hold = matches!(
            effective.hold_cause,
            Some(ValidationHoldCause::ProvisionalBacklog | ValidationHoldCause::PayoutCoverage)
        ) && effective
            .forced_until
            .is_some_and(|deadline| deadline > now);

        // An address stays on probation until it has as many verified-good
        // samples as warmup would have given it.
        let good_samples = effective
            .sampled_shares
            .saturating_sub(effective.invalid_samples);
        let never_verified = good_samples < self.config().warmup_shares.max(0) as u64;
        // Backlog/coverage holds would otherwise audit every share of a
        // never-verified address in the regular lane; it has no payout weight
        // before its first verified share, so probation alone is enough.
        let needs_probation = self.config().warmup_shares > 0 && never_verified && !forced_review;
        if needs_probation {
            drop(state);
            // One probation audit per address at a time is enough: payouts need
            // a verified share, and a failure revokes the source's shares.
            let pending = self.probation.lock().pending_addresses.contains(address);
            return RegularSubmitPlan {
                sync_full_verify: false,
                enqueue_audit: false,
                audit_source: (!pending).then_some(ValidationAuditSource::Probation),
                overload_mode,
                probation: !pending,
            };
        }

        // Count policy: an established, high-volume address with no failed
        // sample in the PPLNS window is sampled at a rate that gives it about
        // `count_target_samples` per count window. None keeps the ratio
        // sampler (and is all the ratio policy uses).
        let recent_failure = effective.last_invalid_sample_at.is_some_and(|at| {
            payout_coverage_window_start(&self.config(), now).is_none_or(|start| at >= start)
        });
        let count_rate =
            if self.config().count_verification_policy() && source_established && !recent_failure {
                count_sample_probability(
                    &self.config(),
                    count_window_shares(&effective, &self.config(), now),
                )
            } else {
                None
            };

        let audit_source = if forced_review {
            Some(ValidationAuditSource::ForcedReview)
        } else if active_temporary_hold {
            match effective.hold_cause {
                Some(ValidationHoldCause::ProvisionalBacklog) => {
                    Some(ValidationAuditSource::ProvisionalBacklog)
                }
                Some(ValidationHoldCause::PayoutCoverage) => {
                    Some(ValidationAuditSource::PayoutCoverage)
                }
                _ => None,
            }
        } else if overload_mode == OverloadMode::Normal
            && should_force_for_provisional_backlog(&effective, &self.config(), now)
        {
            Some(ValidationAuditSource::ProvisionalBacklog)
        } else if overload_mode == OverloadMode::Normal
            && should_force_for_payout_coverage(&effective, &self.config(), now)
        {
            Some(ValidationAuditSource::PayoutCoverage)
        } else if overload_mode == OverloadMode::Emergency {
            None
        } else if overload_mode == OverloadMode::Normal {
            let next_share_idx = effective.total_shares.saturating_add(1);
            let warmup = self.config().warmup_shares > 0
                && next_share_idx <= self.config().warmup_shares as u64;
            match count_rate {
                // A count-sampled address draws at its own rate alone: no
                // periodic every-Nth sample, which would otherwise set a
                // coverage floor of 1/min_sample_every.
                Some(rate) if !warmup => {
                    if self.rng.lock().gen::<f64>() < rate {
                        Some(ValidationAuditSource::Sampled)
                    } else {
                        None
                    }
                }
                _ => {
                    if warmup
                        || (self.config().min_sample_every > 0
                            && next_share_idx.is_multiple_of(self.config().min_sample_every as u64))
                    {
                        Some(ValidationAuditSource::Sampled)
                    } else {
                        let rate = self.effective_sample_rate(overload_mode);
                        if rate >= 1.0 || (rate > 0.0 && self.rng.lock().gen::<f64>() < rate) {
                            Some(ValidationAuditSource::Sampled)
                        } else {
                            None
                        }
                    }
                }
            }
        } else {
            let mut rate = self.effective_sample_rate(overload_mode);
            if let Some(count_rate) = count_rate {
                rate = rate.min(count_rate);
            }
            if rate >= 1.0 || (rate > 0.0 && self.rng.lock().gen::<f64>() < rate) {
                Some(ValidationAuditSource::Sampled)
            } else {
                None
            }
        };

        // Auditing every share of a held farm floods the regular lane in
        // bursts; a fixed fraction still restores coverage, more slowly.
        let hold_audit_rate = match count_rate {
            Some(rate) => self
                .config()
                .hold_audit_rate
                .min(rate * COUNT_HOLD_AUDIT_BOOST),
            None => self.config().hold_audit_rate,
        };
        let audit_source = match audit_source {
            Some(
                ValidationAuditSource::ProvisionalBacklog | ValidationAuditSource::PayoutCoverage,
            ) if hold_audit_rate < 1.0 && self.rng.lock().gen::<f64>() >= hold_audit_rate => None,
            source => source,
        };
        let sync_full_verify = matches!(audit_source, Some(ValidationAuditSource::ForcedReview));
        RegularSubmitPlan {
            sync_full_verify,
            enqueue_audit: !sync_full_verify && audit_source.is_some(),
            audit_source,
            overload_mode,
            probation: false,
        }
    }

    fn finalize_result(
        &self,
        task: &ValidationTask,
        computed: ValidationComputeResult,
    ) -> ValidationResult {
        if computed.suspected_fraud {
            self.fraud.fetch_add(1, Ordering::Relaxed);
            if computed.candidate_false_claim {
                self.candidate_false_claims.fetch_add(1, Ordering::Relaxed);
            }
        }

        let invalid_sample = computed.verified && !computed.accepted;
        let provisional_accepted = computed.accepted && !computed.verified;
        let followup_action = self.update_address_state(AddressStateUpdate {
            address: &task.address,
            share_id: None,
            created_at: SystemTime::now(),
            difficulty: task.difficulty,
            accepted: computed.accepted,
            sampled: computed.verified,
            invalid_sample,
            provisional_accepted,
            overload_mode: computed.overload_mode,
            attributed: task.attributed,
            count_invalid_at_address: task.count_invalid_at_address,
        });

        ValidationResult {
            accepted: computed.accepted,
            reject_reason: computed.reject_reason,
            hash: computed.hash,
            #[cfg(test)]
            verified: computed.verified,
            is_block_candidate: computed.is_block_candidate,
            #[cfg(test)]
            suspected_fraud: computed.suspected_fraud,
            followup_action,
        }
    }

    fn update_address_state(&self, update: AddressStateUpdate<'_>) -> ValidationFollowupAction {
        let now = SystemTime::now();
        let mut state = self.state.lock();
        let st = get_or_insert_state(&mut state, update.address);
        let forced_review_duration = self.config().forced_verify_duration();

        st.total_shares = st.total_shares.saturating_add(1);
        self.prune_provisional_locked(st, now);
        prune_accepted_window(st, &self.config(), now);
        refresh_dynamic_validation_hold(st, &self.config(), now);
        st.last_seen_at = now;
        if st.resume_forced_at.is_some_and(|start_at| start_at <= now) {
            st.start_forced_review(
                now,
                forced_review_duration,
                ValidationHoldCause::InvalidSamples,
            );
        }
        if update.accepted {
            st.window_mut().push(AcceptedWindowShare {
                share_id: update.share_id.unwrap_or_default(),
                created_at: update.created_at,
                difficulty: update.difficulty.max(1),
                verified: update.sampled,
            });
        }
        if update.provisional_accepted {
            st.provisional_at.push_back(TrackedProvisionalShare {
                share_id: update.share_id,
                created_at: update.created_at,
            });
        }
        // An attributed failure is penalized at its source; counting it here
        // would let anyone push a public address into forced review.
        let address_risk_sample = update.sampled && !(update.attributed && update.invalid_sample);
        if update.sampled {
            st.sampled_shares = st.sampled_shares.saturating_add(1);
            if update.invalid_sample {
                st.last_invalid_sample_at = Some(now);
            }
            if update.invalid_sample && update.count_invalid_at_address {
                st.invalid_samples = st.invalid_samples.saturating_add(1);
            }
        }
        if address_risk_sample {
            if st.forced_started_at.is_some() {
                st.forced_sampled_shares = st.forced_sampled_shares.saturating_add(1);
                if update.invalid_sample {
                    st.forced_invalid_samples = st.forced_invalid_samples.saturating_add(1);
                }
            } else {
                st.risk_sampled_shares = st.risk_sampled_shares.saturating_add(1);
                if update.invalid_sample {
                    st.risk_invalid_samples = st.risk_invalid_samples.saturating_add(1);
                }
            }
        }

        let followup = self.evaluate_post_sample_state(
            st,
            now,
            update.overload_mode,
            address_risk_sample,
            update.invalid_sample,
        );

        let persisted = persisted_validation_state(update.address, st);
        let provisional_to_persist =
            update
                .provisional_accepted
                .then_some(TrackedProvisionalShare {
                    share_id: update.share_id,
                    created_at: update.created_at,
                });
        if state.len() > VALIDATION_STATE_MAX_TRACKED {
            self.prune_stale_state_locked(&mut state, now);
        }
        drop(state);
        self.persist_validation_state(&persisted, provisional_to_persist, now);
        followup
    }

    fn evaluate_post_sample_state(
        &self,
        st: &mut ValidationAddressState,
        now: SystemTime,
        overload_mode: OverloadMode,
        sampled: bool,
        invalid_sample: bool,
    ) -> ValidationFollowupAction {
        let forced_review_duration = self.config().forced_verify_duration();
        let min_samples = self.config().invalid_sample_min.max(1) as u64;
        let min_invalids = INVALID_SAMPLE_COUNT_THRESHOLD;
        let forced_clear_threshold = self.config().invalid_sample_threshold;
        let forced_quarantine_threshold = FORCED_VALIDATION_QUARANTINE_THRESHOLD;

        let mut followup = ValidationFollowupAction::None;
        if st.forced_started_at.is_some() {
            let forced_ratio = ratio(st.forced_invalid_samples, st.forced_sampled_shares);
            let forced_elapsed = st.forced_until.is_some_and(|deadline| now >= deadline);
            let recovered = st.forced_sampled_shares >= min_samples
                && (st.forced_invalid_samples < min_invalids
                    || forced_ratio <= forced_clear_threshold);
            let should_quarantine = forced_elapsed
                && st.forced_sampled_shares >= min_samples
                && st.forced_invalid_samples >= min_invalids
                && forced_ratio > forced_quarantine_threshold;
            if recovered || forced_elapsed {
                st.clear_forced_review();
                st.clear_risk_window();
            }
            if should_quarantine {
                followup = ValidationFollowupAction::Quarantine;
            }
        } else {
            let risk_ratio = ratio(st.risk_invalid_samples, st.risk_sampled_shares);
            if st.risk_sampled_shares >= min_samples
                && st.risk_invalid_samples >= min_invalids
                && risk_ratio > self.config().invalid_sample_threshold
                && overload_mode == OverloadMode::Normal
            {
                st.start_forced_review(
                    now,
                    forced_review_duration,
                    ValidationHoldCause::InvalidSamples,
                );
                if sampled {
                    st.forced_sampled_shares = 1;
                    st.forced_invalid_samples = u64::from(invalid_sample);
                }
            }
        }

        if overload_mode == OverloadMode::Normal && st.forced_started_at.is_none() {
            if should_force_for_provisional_backlog(st, &self.config(), now) {
                st.start_temporary_hold(
                    now,
                    self.config().provisional_share_delay_duration(),
                    ValidationHoldCause::ProvisionalBacklog,
                );
            } else if should_force_for_payout_coverage(st, &self.config(), now) {
                st.start_temporary_hold(
                    now,
                    self.config().provisional_share_delay_duration(),
                    ValidationHoldCause::PayoutCoverage,
                );
            }
        }
        refresh_dynamic_validation_hold(st, &self.config(), now);
        followup
    }

    /// Drops the address's expired provisional and window entries in place,
    /// so the clone a hold check evaluates shares the window instead of
    /// copying it (pruning a clone would copy).
    fn prune_expired_locked(
        &self,
        state: &mut HashMap<String, ValidationAddressState>,
        address: &str,
        now: SystemTime,
    ) {
        if let Some(st) = state.get_mut(address) {
            self.prune_provisional_locked(st, now);
            prune_accepted_window(st, &self.config(), now);
        }
    }

    fn prune_provisional_locked(&self, st: &mut ValidationAddressState, now: SystemTime) {
        if st.provisional_at.is_empty() {
            return;
        }

        let delay = self.config().provisional_share_delay_duration();
        if delay.is_zero() {
            st.provisional_at.clear();
            return;
        }

        let cutoff = now.checked_sub(delay).unwrap_or(now);
        while st
            .provisional_at
            .front()
            .is_some_and(|share| share.created_at <= cutoff)
        {
            st.provisional_at.pop_front();
        }
    }

    fn snapshot(&self) -> ValidationSnapshot {
        let now = SystemTime::now();
        let now_instant = Instant::now();
        let candidate_queue = self.candidate_queue.snapshot(now_instant);
        let regular_queue = self.regular_queue.snapshot(now_instant);
        let audit_queue = self.audit_queue.snapshot(now_instant);
        let overload_mode = self.evaluate_overload(now_instant);
        let mut snap = ValidationSnapshot {
            in_flight: self.in_flight.load(Ordering::Relaxed),
            candidate_queue_depth: candidate_queue.depth,
            regular_queue_depth: regular_queue.depth,
            audit_queue_depth: audit_queue.depth,
            candidate_oldest_age_millis: candidate_queue.oldest_age_millis,
            regular_oldest_age_millis: regular_queue.oldest_age_millis,
            audit_oldest_age_millis: audit_queue.oldest_age_millis,
            candidate_wait: candidate_queue.wait,
            regular_wait: regular_queue.wait,
            audit_wait: audit_queue.wait,
            validation_duration: self.validation_duration.lock().snapshot(),
            audit_duration: self.audit_duration.lock().snapshot(),
            fraud_detections: self.fraud.load(Ordering::Relaxed),
            candidate_false_claims: self.candidate_false_claims.load(Ordering::Relaxed),
            hot_accepts: self.hot_accepts.load(Ordering::Relaxed),
            sync_full_verifies: self.sync_full_verifies.load(Ordering::Relaxed),
            audit_enqueued: self.audit_enqueued.load(Ordering::Relaxed),
            audit_verified: self.audit_verified.load(Ordering::Relaxed),
            audit_rejected: self.audit_rejected.load(Ordering::Relaxed),
            audit_deferred: self.audit_deferred.load(Ordering::Relaxed),
            overload_mode,
            effective_sample_rate: self.effective_sample_rate(overload_mode),
            probation_queue_depth: self.probation_queue.snapshot(now_instant).depth,
            probation_enqueued: self.probation_enqueued.load(Ordering::Relaxed),
            probation_rejected: self.probation_rejected.load(Ordering::Relaxed),
            arena: self.hasher.arena_pool_stats(),
            sync_queue_depth: self.sync_queue.snapshot(now_instant).depth,
            ..ValidationSnapshot::default()
        };
        {
            let overload = self.overload.lock();
            snap.overload_normal_millis_total = overload.mode_millis[0];
            snap.overload_shed_millis_total = overload.mode_millis[1];
            snap.overload_emergency_millis_total = overload.mode_millis[2];
            snap.overload_transitions_total = overload.transitions;
        }

        let mut state = self.state.lock();
        if state.len() > VALIDATION_STATE_MAX_TRACKED {
            self.prune_stale_state_locked(&mut state, now);
        }
        snap.tracked_addresses = state.len();
        for st in state.values_mut() {
            self.prune_provisional_locked(st, now);
            prune_accepted_window(st, &self.config(), now);
            refresh_dynamic_validation_hold(st, &self.config(), now);
            snap.total_shares = snap.total_shares.saturating_add(st.total_shares);
            snap.sampled_shares = snap.sampled_shares.saturating_add(st.sampled_shares);
            snap.invalid_samples = snap.invalid_samples.saturating_add(st.invalid_samples);
            snap.pending_provisional = snap
                .pending_provisional
                .saturating_add(st.provisional_at.len() as u64);
            if st.forced_started_at.is_some()
                || st.forced_until.is_some_and(|deadline| deadline > now)
            {
                snap.forced_verify_addresses += 1;
            }
        }
        drop(state);

        snap
    }

    fn refresh_dynamic_state(&self, now: SystemTime) {
        let mut state = self.state.lock();
        if state.len() > VALIDATION_STATE_MAX_TRACKED {
            self.prune_stale_state_locked(&mut state, now);
        }
        let mut changed = Vec::new();
        for (address, st) in state.iter_mut() {
            let before = (
                st.forced_started_at,
                st.forced_until,
                st.resume_forced_at,
                st.hold_cause,
            );
            self.prune_provisional_locked(st, now);
            prune_accepted_window(st, &self.config(), now);
            refresh_dynamic_validation_hold(st, &self.config(), now);
            let after = (
                st.forced_started_at,
                st.forced_until,
                st.resume_forced_at,
                st.hold_cause,
            );
            if before != after {
                changed.push(persisted_validation_state(address, st));
            }
        }
        drop(state);
        for persisted in changed {
            self.persist_validation_state(&persisted, None, now);
        }
    }

    fn enqueue_live_audit(&self, share: PendingAuditShare, source: ValidationAuditSource) {
        let queued_at = Instant::now();
        let tracker_id = self.regular_queue.push(queued_at);
        {
            let mut pending = self.audit_pending_shares.lock();
            if !pending.insert(share.share_id) {
                self.regular_queue.remove(tracker_id);
                return;
            }
        }
        let result = self
            .regular_tx
            .try_send(RegularWorkItem::Audit(QueuedAuditTask { share, source }));
        if result.is_ok() {
            self.audit_enqueued.fetch_add(1, Ordering::Relaxed);
            return;
        }

        self.regular_queue.remove(tracker_id);
        if let Err(flume::TrySendError::Full(RegularWorkItem::Audit(task)))
        | Err(flume::TrySendError::Disconnected(RegularWorkItem::Audit(task))) = result
        {
            self.audit_pending_shares
                .lock()
                .remove(&task.share.share_id);
            self.audit_deferred.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                address = %task.share.miner,
                share_id = task.share.share_id,
                source = ?task.source,
                "live validation audit deferred because the regular validation queue is full"
            );
        }
    }

    fn enqueue_background_audit(&self, share: PendingAuditShare, source: ValidationAuditSource) {
        let queued_at = Instant::now();
        let tracker_id = self.audit_queue.push(queued_at);
        {
            let mut pending = self.audit_pending_shares.lock();
            if !pending.insert(share.share_id) {
                self.audit_queue.remove(tracker_id);
                return;
            }
        }
        let result = self.audit_tx.try_send(QueuedAuditTask { share, source });
        match result {
            Ok(()) => {
                self.audit_enqueued.fetch_add(1, Ordering::Relaxed);
            }
            Err(flume::TrySendError::Full(task)) | Err(flume::TrySendError::Disconnected(task)) => {
                self.audit_queue.remove(tracker_id);
                self.audit_pending_shares
                    .lock()
                    .remove(&task.share.share_id);
                self.audit_deferred.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    address = %task.share.miner,
                    share_id = task.share.share_id,
                    source = ?task.source,
                    "background validation audit deferred because the audit queue is full"
                );
            }
        }
    }

    fn process_live_audit(&self, queued: QueuedAuditTask) {
        let started_at = Instant::now();
        self.regular_queue.pop_and_record_wait(started_at);
        self.process_audit_task(queued, started_at, "live_audit");
    }

    fn process_background_audit(&self, queued: QueuedAuditTask) {
        let started_at = Instant::now();
        self.audit_queue.pop_and_record_wait(started_at);
        self.process_audit_task(queued, started_at, "background_audit");
    }

    fn process_audit_task(&self, queued: QueuedAuditTask, started_at: Instant, lane: &'static str) {
        let task = ValidationTask {
            address: queued.share.miner.clone(),
            nonce: queued.share.nonce,
            difficulty: queued.share.difficulty.max(1),
            header_base: queued.share.header_base.clone(),
            share_target: pool_common::pow::difficulty_to_target(queued.share.difficulty.max(1)),
            network_target: queued.share.network_target,
            claimed_hash: queued.share.claimed_hash,
            candidate_claim: false,
            force_full_verify: true,
            attributed: false,
            count_invalid_at_address: true,
        };
        let computed = self.compute_task(
            &task,
            ValidationPlan {
                full_verify: true,
                overload_mode: self.evaluate_overload(Instant::now()),
            },
            lane,
        );
        self.audit_duration.lock().record(started_at.elapsed());
        self.audit_pending_shares
            .lock()
            .remove(&queued.share.share_id);

        let update = ShareReplayUpdate {
            share_id: queued.share.share_id,
            created_at: queued.share.created_at,
            status: if computed.accepted {
                SHARE_STATUS_VERIFIED.to_string()
            } else {
                SHARE_STATUS_REJECTED.to_string()
            },
            was_sampled: true,
            reject_reason: computed
                .reject_reason
                .map(canonical_audit_reject_reason)
                .map(str::to_string),
        };
        if computed.reject_reason == Some("hash computation failed") {
            // A pool-side failure says nothing about the share: leave it
            // provisional and count it neither as a pass nor as a failure.
            self.audit_deferred.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                address = %queued.share.miner,
                share_id = queued.share.share_id,
                source = ?queued.source,
                "validation audit could not hash the share; leaving it provisional"
            );
            return;
        }
        match self.state_store.complete_validation_audit(&update) {
            Ok(true) => {}
            Ok(false) => {
                // Settled meanwhile (typically revoked by a source strike).
                if let Some(feedback) = self.audit_feedback() {
                    feedback.audit_skipped(queued.share.share_id);
                }
                tracing::debug!(
                    address = %queued.share.miner,
                    share_id = queued.share.share_id,
                    source = ?queued.source,
                    "validation audit skipped for share that is no longer provisional"
                );
                return;
            }
            Err(err) => {
                self.audit_deferred.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    address = %queued.share.miner,
                    share_id = queued.share.share_id,
                    source = ?queued.source,
                    error = %err,
                    "failed to persist validation audit result"
                );
                return;
            }
        }

        let proven_fake =
            !computed.accepted && computed.reject_reason == Some("invalid share proof");
        let (address_good, address_invalid) = self.address_sample_counts(&queued.share.miner);
        let attribution = self
            .audit_feedback()
            .map(|feedback| {
                feedback.on_audit_result(
                    queued.share.share_id,
                    &queued.share.miner,
                    proven_fake,
                    address_good,
                    address_invalid,
                )
            })
            .unwrap_or_default();
        for (address, shares) in &attribution.revoked {
            self.forget_revoked_shares(address, shares);
        }

        let followup = self.apply_audit_result(
            &queued.share,
            computed.accepted,
            !attribution.attributed,
            !attribution.attributed || attribution.count_invalid_at_address,
        );
        if followup == ValidationFollowupAction::Quarantine {
            let quarantined_until = self.audit_feedback().and_then(|feedback| {
                feedback.quarantine_unattributed(
                    &queued.share.miner,
                    "bad share ratio during forced validation",
                )
            });
            match quarantined_until {
                Some(until) => {
                    self.schedule_forced_review_after(&queued.share.miner, until);
                    tracing::warn!(
                        address = %queued.share.miner,
                        share_id = queued.share.share_id,
                        "async validation audit quarantined address on unattributable evidence"
                    );
                }
                None => tracing::warn!(
                    address = %queued.share.miner,
                    share_id = queued.share.share_id,
                    "async validation audit reached the quarantine threshold but no quarantine was applied; future shares remain in forced review"
                ),
            }
        }
        if computed.accepted {
            self.audit_verified.fetch_add(1, Ordering::Relaxed);
        } else {
            self.audit_rejected.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                address = %queued.share.miner,
                share_id = queued.share.share_id,
                source = ?queued.source,
                reason = computed.reject_reason.unwrap_or("invalid share"),
                "validation audit revoked a provisional share"
            );
        }
    }

    fn apply_audit_result(
        &self,
        share: &PendingAuditShare,
        accepted: bool,
        count_toward_address_risk: bool,
        count_invalid_at_address: bool,
    ) -> ValidationFollowupAction {
        let address = &share.miner;
        let share_id = share.share_id;
        let created_at = share.created_at;
        let difficulty = share.difficulty;
        let now = SystemTime::now();
        let mut state = self.state.lock();
        let entry = get_or_insert_state(&mut state, address);
        self.prune_provisional_locked(entry, now);
        prune_accepted_window(entry, &self.config(), now);
        refresh_dynamic_validation_hold(entry, &self.config(), now);

        if let Some(pos) = entry
            .provisional_at
            .iter()
            .position(|share| share.share_id == Some(share_id))
        {
            entry.provisional_at.remove(pos);
        }
        if accepted {
            if !entry.window_mut().mark_verified(share_id) {
                entry.window_mut().push(AcceptedWindowShare {
                    share_id,
                    created_at,
                    difficulty: difficulty.max(1),
                    verified: true,
                });
            }
        } else if entry
            .accepted_window
            .iter()
            .any(|share| share.share_id == share_id)
        {
            entry.window_mut().remove_share(share_id);
        }

        let invalid_sample = !accepted;
        entry.sampled_shares = entry.sampled_shares.saturating_add(1);
        if invalid_sample {
            entry.last_invalid_sample_at = Some(now);
        }
        if invalid_sample && count_invalid_at_address {
            entry.invalid_samples = entry.invalid_samples.saturating_add(1);
        }
        // Attributed failures were penalized at their source (see
        // AuditFeedback); only unattributable evidence escalates the address.
        let address_risk_sample = count_toward_address_risk || accepted;
        if address_risk_sample {
            if entry.forced_started_at.is_some() {
                entry.forced_sampled_shares = entry.forced_sampled_shares.saturating_add(1);
                if invalid_sample {
                    entry.forced_invalid_samples = entry.forced_invalid_samples.saturating_add(1);
                }
            } else {
                entry.risk_sampled_shares = entry.risk_sampled_shares.saturating_add(1);
                if invalid_sample {
                    entry.risk_invalid_samples = entry.risk_invalid_samples.saturating_add(1);
                }
            }
        }

        let followup = self.evaluate_post_sample_state(
            entry,
            now,
            OverloadMode::Normal,
            address_risk_sample,
            invalid_sample,
        );
        let persisted = persisted_validation_state(address, entry);
        if state.len() > VALIDATION_STATE_MAX_TRACKED {
            self.prune_stale_state_locked(&mut state, now);
        }
        drop(state);
        self.persist_validation_state(&persisted, None, now);
        followup
    }

    fn schedule_background_audits(&self, now: SystemTime) {
        let instant_now = Instant::now();
        if !self.can_schedule_background_audits(instant_now) {
            return;
        }
        let audit_snapshot = self.audit_queue.snapshot(instant_now);
        let target_depth = self
            .config()
            .audit_verifier_count()
            .saturating_mul(VALIDATION_AUDIT_TARGET_QUEUE_MULTIPLIER)
            .max(1);
        let mut remaining_budget = target_depth.saturating_sub(audit_snapshot.depth);
        if remaining_budget == 0 {
            return;
        }

        let provisional_cutoff = now
            .checked_sub(self.config().provisional_share_delay_duration())
            .unwrap_or(now);
        let max_addresses = AUDIT_MAX_ADDRESSES_PER_TICK;
        let per_address_limit = AUDIT_MAX_SHARES_PER_ADDRESS;
        let mut due = Vec::<(String, ValidationAuditSource)>::new();

        {
            let mut state = self.state.lock();
            for (address, st) in state.iter_mut() {
                self.prune_provisional_locked(st, now);
                prune_accepted_window(st, &self.config(), now);
                refresh_dynamic_validation_hold(st, &self.config(), now);
                if !should_backfill_pending_window(st, &self.config(), now) {
                    continue;
                }
                let due_now = st.last_replay_backfill_at.is_none_or(|last| {
                    now.duration_since(last).unwrap_or_default() >= VALIDATION_AUDIT_SCHED_INTERVAL
                });
                if !due_now {
                    continue;
                }
                let source = match st.hold_cause {
                    Some(ValidationHoldCause::ProvisionalBacklog) => {
                        ValidationAuditSource::ProvisionalBacklog
                    }
                    _ => ValidationAuditSource::PayoutCoverage,
                };
                st.last_replay_backfill_at = Some(now);
                due.push((address.clone(), source));
            }
        }

        due.sort_by(|(left, _), (right, _)| left.cmp(right));
        let mut scheduled_addresses = 0usize;
        let mut scheduled_shares = 0usize;
        let mut share_batches = Vec::<(ValidationAuditSource, VecDeque<PendingAuditShare>)>::new();
        for (address, source) in due.into_iter().take(max_addresses) {
            let load_limit = per_address_limit.min(remaining_budget.max(1));
            let shares = match source {
                ValidationAuditSource::ProvisionalBacklog => self
                    .state_store
                    .load_recent_provisional_audit_shares(&address, provisional_cutoff, load_limit),
                _ => self.state_store.load_pending_payout_audit_shares(
                    &address,
                    &self.config(),
                    now,
                    load_limit,
                ),
            };
            match shares {
                Ok(shares) => {
                    if shares.is_empty() {
                        continue;
                    }
                    scheduled_addresses += 1;
                    share_batches.push((source, shares.into_iter().collect()));
                }
                Err(err) => {
                    tracing::warn!(
                        address = %address,
                        source = ?source,
                        error = %err,
                        "failed loading background validation audit shares"
                    );
                }
            }
        }

        while remaining_budget > 0 {
            let mut progress = false;
            for (source, shares) in share_batches.iter_mut() {
                let Some(share) = shares.pop_front() else {
                    continue;
                };
                self.enqueue_background_audit(share, *source);
                scheduled_shares += 1;
                remaining_budget -= 1;
                progress = true;
                if remaining_budget == 0 {
                    break;
                }
            }
            if !progress {
                break;
            }
        }

        if scheduled_shares > 0 {
            tracing::debug!(
                scheduled_addresses,
                scheduled_shares,
                audit_budget = target_depth,
                regular_queue_depth = self.regular_queue.snapshot(Instant::now()).depth,
                audit_queue_depth = self.audit_queue.snapshot(Instant::now()).depth,
                "scheduled background validation audits"
            );
        }
    }

    fn can_schedule_background_audits(&self, now: Instant) -> bool {
        if self.evaluate_overload(now) != OverloadMode::Normal {
            return false;
        }
        let candidate = self.candidate_queue.snapshot(now);
        let sync = self.sync_queue.snapshot(now);
        let regular = self.regular_queue.snapshot(now);
        if candidate.depth > 0
            || sync.depth > 0
            || regular.depth > 0
            || self.in_flight.load(Ordering::Relaxed) > 0
        {
            return false;
        }
        self.submit_regular_queue
            .lock()
            .as_ref()
            .map(|queue| queue.snapshot(now).depth == 0)
            .unwrap_or(true)
    }

    fn effective_sample_rate(&self, overload_mode: OverloadMode) -> f64 {
        let base = self.config().sample_rate.clamp(0.0, 1.0);
        match overload_mode {
            OverloadMode::Normal => base,
            OverloadMode::Shed => base.min(OVERLOAD_SAMPLE_RATE_FLOOR),
            OverloadMode::Emergency => 0.0,
        }
    }

    fn evaluate_overload(&self, now: Instant) -> OverloadMode {
        let regular_validation = self.regular_queue.snapshot(now);
        let regular_submit = self
            .submit_regular_queue
            .lock()
            .as_ref()
            .map(|queue| queue.snapshot(now));
        let validation_pct =
            regular_validation.depth as f64 / self.config().regular_validation_queue_size() as f64;
        let submit_pct = regular_submit
            .as_ref()
            .map(|snapshot| {
                snapshot.depth as f64 / self.config().regular_submit_queue_size() as f64
            })
            .unwrap_or_default();
        let submit_backlogged = regular_submit
            .as_ref()
            .and_then(|snapshot| snapshot.oldest_age_millis)
            .is_some_and(|age| Duration::from_millis(age) >= OVERLOAD_SUBMIT_DEPTH_MIN_AGE);
        let submit_pct = if submit_backlogged { submit_pct } else { 0.0 };
        let queue_pct = validation_pct.max(submit_pct);
        let oldest_age = Duration::from_millis(
            regular_validation
                .oldest_age_millis
                .unwrap_or_default()
                .max(
                    regular_submit
                        .as_ref()
                        .and_then(|snapshot| snapshot.oldest_age_millis)
                        .unwrap_or_default(),
                ),
        );
        let emergency = queue_pct >= OVERLOAD_EMERGENCY_QUEUE_PCT
            || oldest_age >= self.config().overload_emergency_oldest_age_duration();
        let shed = queue_pct >= OVERLOAD_SHED_QUEUE_PCT
            || oldest_age >= self.config().overload_shed_oldest_age_duration();
        let below_clear = queue_pct <= OVERLOAD_CLEAR_QUEUE_PCT
            && oldest_age <= self.config().overload_clear_oldest_age_duration();

        let mut state = self.overload.lock();
        state.account(now);
        let previous_mode = state.mode;
        match state.mode {
            OverloadMode::Normal => {
                if emergency {
                    state.mode = OverloadMode::Emergency;
                    state.below_clear_started_at = None;
                } else if shed {
                    state.mode = OverloadMode::Shed;
                    state.below_clear_started_at = None;
                }
            }
            OverloadMode::Shed | OverloadMode::Emergency => {
                if below_clear {
                    if let Some(started_at) = state.below_clear_started_at {
                        if now.saturating_duration_since(started_at) >= OVERLOAD_CLEAR_HOLD {
                            state.mode = OverloadMode::Normal;
                            state.below_clear_started_at = None;
                        }
                    } else {
                        state.below_clear_started_at = Some(now);
                    }
                } else {
                    if emergency {
                        state.mode = OverloadMode::Emergency;
                    } else if shed {
                        state.mode = OverloadMode::Shed;
                    }
                    state.below_clear_started_at = None;
                }
            }
        }

        if state.mode == OverloadMode::Shed && emergency {
            state.mode = OverloadMode::Emergency;
        }
        if state.mode != previous_mode {
            state.transitions = state.transitions.saturating_add(1);
            tracing::info!(
                previous = ?previous_mode,
                current = ?state.mode,
                validation_queue_pct = validation_pct,
                submit_queue_pct = submit_pct,
                oldest_age_millis = oldest_age.as_millis() as u64,
                "validation overload mode changed"
            );
        }
        state.mode
    }

    fn address_has_live_hold(&self, address: &str) -> bool {
        let now = SystemTime::now();
        let mut state = self.state.lock();
        self.prune_expired_locked(&mut state, address, now);
        state.get(address).is_some_and(|st| {
            let mut effective = st.clone();
            if self.config().provisional_share_delay_duration().is_zero() {
                effective.provisional_at.clear();
            } else {
                self.prune_provisional_locked(&mut effective, now);
            }
            prune_accepted_window(&mut effective, &self.config(), now);
            refresh_dynamic_validation_hold(&mut effective, &self.config(), now);
            effective.forced_started_at.is_some()
                || effective
                    .forced_until
                    .is_some_and(|deadline| deadline > now)
                || effective
                    .resume_forced_at
                    .is_some_and(|start_at| start_at > now)
        })
    }

    fn sync_external_clears(&self, force: bool) {
        if !force {
            let mut last_sync = self.last_clear_sync_at.lock();
            if last_sync.is_some_and(|last| last.elapsed() < VALIDATION_CLEAR_SYNC_INTERVAL) {
                return;
            }
            *last_sync = Some(Instant::now());
        }

        let cursor = *self.last_clear_event_id.lock();
        let events = match self.state_store.load_validation_clear_events_since(cursor) {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(error = %err, "failed loading validation clear events");
                return;
            }
        };
        if events.is_empty() {
            return;
        }

        let mut state = self.state.lock();
        let mut last_id = cursor;
        for event in events {
            last_id = last_id.max(event.id);
            state.remove(&event.address);
            tracing::info!(
                address = %event.address,
                cleared_at = ?event.cleared_at,
                "applied external validation clear event"
            );
        }
        drop(state);
        *self.last_clear_event_id.lock() = last_id;
        *self.last_clear_sync_at.lock() = Some(Instant::now());
    }

    fn prune_stale_state_locked(
        &self,
        state: &mut HashMap<String, ValidationAddressState>,
        now: SystemTime,
    ) {
        let cutoff = now.checked_sub(VALIDATION_STATE_RETENTION).unwrap_or(now);
        state.retain(|_, st| {
            self.prune_provisional_locked(st, now);
            prune_accepted_window(st, &self.config(), now);
            refresh_dynamic_validation_hold(st, &self.config(), now);
            st.last_seen_at >= cutoff
                || st.forced_started_at.is_some()
                || st.forced_until.is_some_and(|deadline| deadline > now)
                || st.resume_forced_at.is_some_and(|start_at| start_at > now)
                || !st.provisional_at.is_empty()
                || !st.accepted_window.is_empty()
        });
        if state.len() <= VALIDATION_STATE_MAX_TRACKED {
            return;
        }

        let mut removable = state
            .iter()
            .filter_map(|(address, st)| {
                if st.forced_started_at.is_some()
                    || st.forced_until.is_some_and(|deadline| deadline > now)
                    || st.resume_forced_at.is_some_and(|start_at| start_at > now)
                    || !st.provisional_at.is_empty()
                    || !st.accepted_window.is_empty()
                {
                    return None;
                }
                Some((address.clone(), st.last_seen_at))
            })
            .collect::<Vec<(String, SystemTime)>>();
        removable.sort_by_key(|(_, seen_at)| *seen_at);

        let excess = state.len().saturating_sub(VALIDATION_STATE_MAX_TRACKED);
        for (address, _) in removable.into_iter().take(excess) {
            state.remove(&address);
        }
    }

    fn persist_validation_state(
        &self,
        state: &PersistedValidationAddressState,
        provisional: Option<TrackedProvisionalShare>,
        now: SystemTime,
    ) {
        if let Some(provisional) = provisional {
            if let Err(err) = self.state_store.add_validation_provisional(
                &state.address,
                provisional.share_id,
                provisional.created_at,
            ) {
                tracing::warn!(
                    address = %state.address,
                    error = %err,
                    "failed to persist provisional validation share"
                );
            }
        }

        if let Err(err) = self.state_store.upsert_validation_state(state) {
            tracing::warn!(
                address = %state.address,
                error = %err,
                "failed to persist validation state"
            );
        }

        self.maybe_clean_persisted_state(now);
    }

    fn maybe_clean_persisted_state(&self, now: SystemTime) {
        let mut guard = self.last_cleanup_at.lock();
        if guard.is_some_and(|last| last.elapsed() < VALIDATION_PERSIST_CLEANUP_INTERVAL) {
            return;
        }
        *guard = Some(Instant::now());
        drop(guard);

        let state_cutoff = now
            .checked_sub(VALIDATION_STATE_RETENTION)
            .unwrap_or(UNIX_EPOCH);
        let provisional_cutoff = now
            .checked_sub(self.config().provisional_share_delay_duration())
            .unwrap_or(UNIX_EPOCH);
        if let Err(err) =
            self.state_store
                .clean_validation_state(state_cutoff, provisional_cutoff, now)
        {
            tracing::warn!(error = %err, "failed cleaning persisted validation state");
        }
    }

    fn schedule_forced_review_after(&self, address: &str, start_at: SystemTime) {
        let now = SystemTime::now();
        let mut state = self.state.lock();
        let st = get_or_insert_state(&mut state, address);
        st.last_seen_at = now;
        st.clear_forced_review();
        st.clear_risk_window();
        st.resume_forced_at = Some(start_at);
        st.hold_cause = Some(ValidationHoldCause::InvalidSamples);
        let persisted = persisted_validation_state(address, st);
        if state.len() > VALIDATION_STATE_MAX_TRACKED {
            self.prune_stale_state_locked(&mut state, now);
        }
        drop(state);
        self.persist_validation_state(&persisted, None, now);
    }

    fn record_hot_accept(
        &self,
        address: &str,
        share_id: i64,
        difficulty: u64,
        created_at: SystemTime,
        overload_mode: OverloadMode,
    ) {
        self.hot_accepts.fetch_add(1, Ordering::Relaxed);
        let _ = self.update_address_state(AddressStateUpdate {
            address,
            share_id: Some(share_id),
            created_at,
            difficulty,
            accepted: true,
            sampled: false,
            invalid_sample: false,
            provisional_accepted: true,
            overload_mode,
            attributed: false,
            count_invalid_at_address: true,
        });
    }

    fn forget_revoked_shares(&self, address: &str, shares: &[ShareKey]) {
        if shares.is_empty() {
            return;
        }
        let revoked = shares.iter().map(|share| share.id).collect::<HashSet<_>>();
        let mut state = self.state.lock();
        if let Some(st) = state.get_mut(address) {
            st.provisional_at
                .retain(|share| !share.share_id.is_some_and(|id| revoked.contains(&id)));
            if st
                .accepted_window
                .iter()
                .any(|share| !share.verified && revoked.contains(&share.share_id))
            {
                st.window_mut()
                    .retain(|share| share.verified || !revoked.contains(&share.share_id));
            }
        }
        drop(state);
        let mut pending = self.audit_pending_shares.lock();
        for share in shares {
            pending.remove(&share.id);
        }
    }

    fn audit_feedback(&self) -> Option<Arc<dyn AuditFeedback>> {
        self.audit_feedback.lock().clone()
    }

    fn reserve_probation(&self, address: &str, group: &str) -> ProbationReservation {
        let mut probation = self.probation.lock();
        if probation.pending_addresses.contains(address) {
            return ProbationReservation::AlreadyPending;
        }
        let group_count = probation.reserved_by_group.get(group).copied().unwrap_or(0);
        if probation.reserved_total >= PROBATION_QUEUE_SIZE
            || group_count >= PROBATION_MAX_PER_GROUP
        {
            drop(probation);
            self.probation_rejected.fetch_add(1, Ordering::Relaxed);
            return ProbationReservation::Saturated;
        }
        probation.pending_addresses.insert(address.to_string());
        *probation
            .reserved_by_group
            .entry(group.to_string())
            .or_default() += 1;
        probation.reserved_total += 1;
        ProbationReservation::Reserved
    }

    fn release_probation(&self, address: &str, group: &str) {
        let mut probation = self.probation.lock();
        if !probation.pending_addresses.remove(address) {
            return;
        }
        probation.reserved_total = probation.reserved_total.saturating_sub(1);
        if let Some(count) = probation.reserved_by_group.get_mut(group) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                probation.reserved_by_group.remove(group);
            }
        }
    }

    fn enqueue_probation_audit(&self, share: PendingAuditShare, group: &str) {
        let address = share.miner.clone();
        let tracker_id = self.probation_queue.push(Instant::now());
        let queued = QueuedProbationTask {
            task: QueuedAuditTask {
                share,
                source: ValidationAuditSource::Probation,
            },
            group: group.to_string(),
        };
        // Reservations bound the queue, so this only fails on shutdown.
        if self.probation_tx.try_send(queued).is_err() {
            self.probation_queue.remove(tracker_id);
            self.release_probation(&address, group);
            return;
        }
        self.probation_enqueued.fetch_add(1, Ordering::Relaxed);
    }

    fn address_sample_counts(&self, address: &str) -> (u64, u64) {
        self.state.lock().get(address).map_or((0, 0), |st| {
            (
                st.sampled_shares.saturating_sub(st.invalid_samples),
                st.invalid_samples,
            )
        })
    }

    fn probation_overdue(&self) -> bool {
        self.probation_queue
            .snapshot(Instant::now())
            .oldest_age_millis
            .is_some_and(|age| age >= PROBATION_MAX_WAIT.as_millis() as u64)
    }

    fn process_probation_audit(&self, queued: QueuedProbationTask) {
        let started_at = Instant::now();
        self.probation_queue.pop_and_record_wait(started_at);
        let address = queued.task.share.miner.clone();
        self.process_audit_task(queued.task, started_at, "probation");
        self.release_probation(&address, &queued.group);
    }
}

fn get_or_insert_state<'a>(
    state: &'a mut HashMap<String, ValidationAddressState>,
    address: &str,
) -> &'a mut ValidationAddressState {
    if !state.contains_key(address) {
        state.insert(address.to_string(), ValidationAddressState::default());
    }
    state
        .get_mut(address)
        .expect("address state must be present after insert")
}

fn ratio(invalid: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        invalid as f64 / total as f64
    }
}

fn canonical_audit_reject_reason(reason: &'static str) -> &'static str {
    match reason {
        "invalid share proof" => "invalid share proof",
        "low difficulty share" => "low difficulty share",
        "claimed hash required" => "claimed hash required",
        "hash computation failed" => "hash computation failed",
        _ => "invalid share",
    }
}

fn payout_coverage_target_ratio(config: &Config) -> Option<f64> {
    if config.payout_provisional_cap_multiplier > 0.0 {
        Some(1.0 / (1.0 + config.payout_provisional_cap_multiplier.max(0.0)))
    } else {
        None
    }
}

fn payout_coverage_window_start(config: &Config, now: SystemTime) -> Option<SystemTime> {
    let duration = config.pplns_window_duration();
    Some(now.checked_sub(duration).unwrap_or(UNIX_EPOCH))
}

/// Drops shares older than the PPLNS window. Leaves a shared (cloned)
/// window untouched when there is nothing to drop.
fn prune_accepted_window(state: &mut ValidationAddressState, config: &Config, now: SystemTime) {
    let Some(cutoff) = payout_coverage_window_start(config, now) else {
        if !state.accepted_window.is_empty() {
            state.window_mut().clear();
        }
        return;
    };
    if state
        .accepted_window
        .front()
        .is_none_or(|share| share.created_at >= cutoff)
    {
        return;
    }
    let window = state.window_mut();
    while window
        .front()
        .is_some_and(|share| share.created_at < cutoff)
    {
        window.pop_front();
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PayoutCoverageStats {
    verified_shares: u64,
    verified_difficulty: u64,
    eligible_provisional_shares: u64,
    eligible_provisional_difficulty: u64,
}

impl PayoutCoverageStats {
    fn eligible_shares(self) -> u64 {
        self.verified_shares
            .saturating_add(self.eligible_provisional_shares)
    }

    fn eligible_difficulty(self) -> u64 {
        self.verified_difficulty
            .saturating_add(self.eligible_provisional_difficulty)
    }

    fn verified_ratio(self) -> f64 {
        ratio(self.verified_difficulty, self.eligible_difficulty())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ProvisionalBacklogStats {
    recent_shares: u64,
    recent_verified_shares: u64,
    recent_verified_difficulty: u64,
    recent_provisional_difficulty: u64,
}

fn provisional_backlog_stats(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> Option<ProvisionalBacklogStats> {
    let delay = config.provisional_share_delay_duration();
    if delay.is_zero() {
        return None;
    }

    let cutoff = now.checked_sub(delay).unwrap_or(now);
    let window = &state.accepted_window;
    let mut stats = ProvisionalBacklogStats::default();
    for share in window.shares.range(window.first_after(cutoff)..) {
        stats.recent_shares = stats.recent_shares.saturating_add(1);
        if share.verified {
            stats.recent_verified_shares = stats.recent_verified_shares.saturating_add(1);
            stats.recent_verified_difficulty = stats
                .recent_verified_difficulty
                .saturating_add(share.difficulty);
        } else {
            stats.recent_provisional_difficulty = stats
                .recent_provisional_difficulty
                .saturating_add(share.difficulty);
        }
    }
    Some(stats)
}

/// Full-scan reference for `provisional_backlog_stats`.
#[cfg(test)]
fn provisional_backlog_stats_scan(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> Option<ProvisionalBacklogStats> {
    let delay = config.provisional_share_delay_duration();
    if delay.is_zero() {
        return None;
    }
    let cutoff = now.checked_sub(delay).unwrap_or(now);
    let mut stats = ProvisionalBacklogStats::default();
    for share in state.accepted_window.iter() {
        if share.created_at <= cutoff {
            continue;
        }
        stats.recent_shares = stats.recent_shares.saturating_add(1);
        if share.verified {
            stats.recent_verified_shares = stats.recent_verified_shares.saturating_add(1);
            stats.recent_verified_difficulty = stats
                .recent_verified_difficulty
                .saturating_add(share.difficulty);
        } else {
            stats.recent_provisional_difficulty = stats
                .recent_provisional_difficulty
                .saturating_add(share.difficulty);
        }
    }
    Some(stats)
}

fn should_force_for_provisional_backlog(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> bool {
    let Some(stats) = provisional_backlog_stats(state, config, now) else {
        return false;
    };
    if !ratio_provisional_backlog(stats, config) {
        return false;
    }
    // Count policy: enough recent clean samples waive the ratio test.
    !(config.count_verification_policy()
        && stats.recent_verified_shares >= count_recent_samples_required(config))
}

fn ratio_provisional_backlog(stats: ProvisionalBacklogStats, config: &Config) -> bool {
    let min_recent_shares = config.warmup_shares.max(1) as u64;
    if stats.recent_shares < min_recent_shares {
        return false;
    }
    if stats.recent_provisional_difficulty == 0 {
        return false;
    }
    if stats.recent_verified_difficulty == 0 {
        return true;
    }

    stats.recent_provisional_difficulty as f64
        > (stats.recent_verified_difficulty as f64 * PROVISIONAL_BACKLOG_VERIFIED_MULTIPLIER)
            + f64::EPSILON
}

fn payout_coverage_stats(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> Option<PayoutCoverageStats> {
    let _ = payout_coverage_window_start(config, now)?;
    let provisional_delay = config.provisional_share_delay_duration();
    let window = &state.accepted_window;
    // Provisional shares still inside the delay are not payout-eligible.
    let (delayed_shares, delayed_difficulty) = if provisional_delay.is_zero() {
        (0, 0)
    } else {
        let provisional_cutoff = now.checked_sub(provisional_delay).unwrap_or(now);
        window.provisional_from(window.first_after(provisional_cutoff))
    };
    Some(PayoutCoverageStats {
        verified_shares: window.verified_shares(),
        verified_difficulty: window.verified_difficulty,
        eligible_provisional_shares: window.provisional_shares.saturating_sub(delayed_shares),
        eligible_provisional_difficulty: window
            .provisional_difficulty
            .saturating_sub(delayed_difficulty),
    })
}

/// Full-scan reference for `payout_coverage_stats`.
#[cfg(test)]
fn payout_coverage_stats_scan(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> Option<PayoutCoverageStats> {
    let _ = payout_coverage_window_start(config, now)?;
    let provisional_delay = config.provisional_share_delay_duration();
    let provisional_cutoff = now.checked_sub(provisional_delay).unwrap_or(now);
    let mut stats = PayoutCoverageStats::default();
    for share in state.accepted_window.iter() {
        if share.verified {
            stats.verified_shares = stats.verified_shares.saturating_add(1);
            stats.verified_difficulty = stats.verified_difficulty.saturating_add(share.difficulty);
        } else if provisional_delay.is_zero() || share.created_at <= provisional_cutoff {
            stats.eligible_provisional_shares = stats.eligible_provisional_shares.saturating_add(1);
            stats.eligible_provisional_difficulty = stats
                .eligible_provisional_difficulty
                .saturating_add(share.difficulty);
        }
    }
    Some(stats)
}

fn should_force_for_payout_coverage(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> bool {
    let Some(target_ratio) = payout_coverage_target_ratio(config) else {
        return false;
    };
    let Some(stats) = payout_coverage_stats(state, config, now) else {
        return false;
    };
    let min_eligible_shares = config.warmup_shares.max(config.payout_min_verified_shares) as u64;
    if stats.eligible_shares() < min_eligible_shares.max(1) {
        return false;
    }
    let ratio_short = stats.eligible_provisional_shares > 0
        && stats.verified_ratio() + f64::EPSILON < target_ratio;
    // Count policy: payouts give full credit to a window that is covered by
    // count (see `count_window_covered`), so it needs no coverage hold.
    ratio_short && !(config.count_verification_policy() && count_window_covered(state, config, now))
}

fn should_backfill_pending_window(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> bool {
    let active_temporary_hold = matches!(
        state.hold_cause,
        Some(ValidationHoldCause::ProvisionalBacklog | ValidationHoldCause::PayoutCoverage)
    ) && state.forced_until.is_some_and(|deadline| deadline > now);

    active_temporary_hold || should_force_for_payout_coverage(state, config, now)
}

/// Count policy: shares the address sent within the last `count_window`.
/// Counted back from the newest entry; an out-of-order entry (an audit of a
/// share that had left the window) ends the count early, which can only
/// raise the address's sampling rate.
fn count_window_shares(state: &ValidationAddressState, config: &Config, now: SystemTime) -> u64 {
    let cutoff = now
        .checked_sub(config.count_window_duration())
        .unwrap_or(UNIX_EPOCH);
    let window = &state.accepted_window;
    (window.len() - window.first_after(cutoff)) as u64
}

/// Expected fraction of an address's shares the ratio sampler verifies in
/// Normal mode: `sample_rate` plus every `min_sample_every`-th share.
fn ratio_base_coverage(config: &Config) -> f64 {
    let rate = config.sample_rate.clamp(0.0, 1.0);
    let periodic = if config.min_sample_every > 0 {
        1.0 / config.min_sample_every as f64
    } else {
        0.0
    };
    1.0 - (1.0 - rate) * (1.0 - periodic)
}

/// Count policy: the sampling probability for an address that sent
/// `window_shares` shares in the last count window, which aims at
/// `count_target_samples` per window and never goes below
/// `count_coverage_floor`. None when that is not below the ratio sampler's
/// own coverage, so smaller addresses keep today's sampling unchanged.
fn count_sample_probability(config: &Config, window_shares: u64) -> Option<f64> {
    if window_shares == 0 {
        return None;
    }
    let floor = config.count_coverage_floor.clamp(0.0, 1.0);
    let target = (config.count_target_samples / window_shares as f64).max(floor);
    (target < ratio_base_coverage(config)).then_some(target)
}

/// Count policy: clean samples the shares inside the provisional delay need
/// before the backlog hold is waived.
fn count_recent_samples_required(config: &Config) -> u64 {
    let delay = config.provisional_share_delay_duration().as_secs_f64();
    let window = config
        .count_window_duration()
        .as_secs_f64()
        .max(f64::MIN_POSITIVE);
    (config.count_target_samples * delay / window * COUNT_RECENT_SAMPLES_FRACTION)
        .floor()
        .max(1.0) as u64
}

/// Whether `sorted` (ascending sample times) has a sample within `radius` of
/// `at`, on either side.
pub(crate) fn sample_within(sorted: &[SystemTime], at: SystemTime, radius: Duration) -> bool {
    let low = at.checked_sub(radius).unwrap_or(UNIX_EPOCH);
    let idx = sorted.partition_point(|sample| *sample < low);
    sorted
        .get(idx)
        .is_some_and(|sample| at.checked_add(radius).is_none_or(|high| *sample <= high))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct CountCoverageStats {
    verified_shares: u64,
    eligible_provisional_shares: u64,
    uncovered_provisional_shares: u64,
}

/// Count policy view of the address's PPLNS window: clean samples, and the
/// payout-eligible provisional shares with no clean sample within
/// `count_sample_radius`. Runs under the state lock on every share. An
/// unverified share has no sample within the radius exactly when it lies
/// strictly between two consecutive samples more than two radii apart (or
/// before the first or after the last), so this counts the window's shares in
/// those gaps by binary search: O(samples x log window).
fn count_coverage_stats(
    state: &ValidationAddressState,
    config: &Config,
    now: SystemTime,
) -> CountCoverageStats {
    let delay = config.provisional_share_delay_duration();
    let radius = config.count_sample_radius_duration();
    let window = &state.accepted_window;
    // Shares from this index on are still inside the provisional delay.
    let eligible_end = if delay.is_zero() {
        window.len()
    } else {
        window.first_after(now.checked_sub(delay).unwrap_or(now))
    };
    let (delayed_shares, _) = window.provisional_from(eligible_end);

    // Eligible shares created after `after + radius` and before
    // `before - radius`; None leaves that side open.
    let in_gap = |after: Option<SystemTime>, before: Option<SystemTime>| -> u64 {
        let start = match after {
            None => 0,
            Some(sample) => sample
                .checked_add(radius)
                .map_or(window.len(), |low| window.first_after(low)),
        };
        let end = match before {
            None => window.len(),
            Some(sample) => sample
                .checked_sub(radius)
                .map_or(0, |high| window.first_at_or_after(high)),
        };
        end.min(eligible_end).saturating_sub(start) as u64
    };
    let samples = &window.sample_times;
    let uncovered = match (samples.front(), samples.back()) {
        (Some(first), Some(last)) => {
            let two_radii = radius.checked_mul(2);
            let between = samples
                .iter()
                .zip(samples.iter().skip(1))
                .filter(|(a, b)| {
                    two_radii
                        .and_then(|span| a.checked_add(span))
                        .is_some_and(|reach| reach < **b)
                })
                .map(|(a, b)| in_gap(Some(*a), Some(*b)))
                .sum::<u64>();
            in_gap(None, Some(*first)) + between + in_gap(Some(*last), None)
        }
        _ => in_gap(None, None),
    };
    CountCoverageStats {
        verified_shares: window.verified_shares(),
        eligible_provisional_shares: window.provisional_shares.saturating_sub(delayed_shares),
        uncovered_provisional_shares: uncovered,
    }
}

/// Reference for `count_coverage_stats`: a sorted-sample lookup per share.
#[cfg(test)]
fn count_coverage_stats_unordered(
    state: &ValidationAddressState,
    radius: Duration,
    eligible: impl Fn(&AcceptedWindowShare) -> bool,
) -> CountCoverageStats {
    let mut sampled_at = state
        .accepted_window
        .iter()
        .filter(|share| share.verified)
        .map(|share| share.created_at)
        .collect::<Vec<_>>();
    sampled_at.sort_unstable();
    let mut stats = CountCoverageStats {
        verified_shares: sampled_at.len() as u64,
        ..CountCoverageStats::default()
    };
    for share in state.accepted_window.iter().filter(|share| eligible(share)) {
        stats.eligible_provisional_shares += 1;
        if !sample_within(&sampled_at, share.created_at, radius) {
            stats.uncovered_provisional_shares += 1;
        }
    }
    stats
}

/// Count policy: the window earns full provisional credit (the same rule as
/// `payout::count_policy_provisional_credit`) once it holds
/// `count_payout_min_samples` clean samples and every payout-eligible
/// provisional share has one within `count_sample_radius`.
fn count_window_covered(state: &ValidationAddressState, config: &Config, now: SystemTime) -> bool {
    let stats = count_coverage_stats(state, config, now);
    stats.verified_shares >= config.count_payout_min_samples.max(1) as u64
        && stats.uncovered_provisional_shares == 0
}

fn refresh_dynamic_validation_hold(
    state: &mut ValidationAddressState,
    config: &Config,
    now: SystemTime,
) {
    match state.hold_cause {
        Some(ValidationHoldCause::ProvisionalBacklog) => {
            let still_backlogged = should_force_for_provisional_backlog(state, config, now);
            let active = state.forced_until.is_some_and(|deadline| deadline > now);
            if !still_backlogged || !active {
                state.clear_forced_review();
            }
        }
        Some(ValidationHoldCause::PayoutCoverage) => {
            let active = state.forced_until.is_some_and(|deadline| deadline > now);
            if !active || !should_force_for_payout_coverage(state, config, now) {
                state.clear_forced_review();
            }
        }
        _ => {}
    }
}

fn persisted_validation_state(
    address: &str,
    state: &ValidationAddressState,
) -> PersistedValidationAddressState {
    PersistedValidationAddressState {
        address: address.to_string(),
        total_shares: state.total_shares,
        sampled_shares: state.sampled_shares,
        invalid_samples: state.invalid_samples,
        risk_sampled_shares: state.risk_sampled_shares,
        risk_invalid_samples: state.risk_invalid_samples,
        forced_started_at: state.forced_started_at,
        forced_until: state.forced_until,
        forced_sampled_shares: state.forced_sampled_shares,
        forced_invalid_samples: state.forced_invalid_samples,
        resume_forced_at: state.resume_forced_at,
        hold_cause: state.hold_cause,
        last_seen_at: state.last_seen_at,
        last_invalid_sample_at: state.last_invalid_sample_at,
    }
}

fn load_initial_validation_state(
    config: &Config,
    state_store: &dyn ValidationStateStore,
) -> HashMap<String, ValidationAddressState> {
    let now = SystemTime::now();
    let state_cutoff = now
        .checked_sub(VALIDATION_STATE_RETENTION)
        .unwrap_or(UNIX_EPOCH);
    let provisional_cutoff = now
        .checked_sub(config.provisional_share_delay_duration())
        .unwrap_or(UNIX_EPOCH);
    let accepted_window_cutoff = payout_coverage_window_start(config, now).unwrap_or(now);

    let loaded = match state_store.load_validation_state(
        state_cutoff,
        provisional_cutoff,
        accepted_window_cutoff,
        now,
    ) {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(error = %err, "failed loading persisted validation state");
            return HashMap::new();
        }
    };

    let mut state = HashMap::<String, ValidationAddressState>::new();
    for entry in loaded.states {
        state.insert(
            entry.address.clone(),
            ValidationAddressState {
                total_shares: entry.total_shares,
                sampled_shares: entry.sampled_shares,
                invalid_samples: entry.invalid_samples,
                risk_sampled_shares: entry.risk_sampled_shares,
                risk_invalid_samples: entry.risk_invalid_samples,
                forced_started_at: entry.forced_started_at,
                forced_until: entry.forced_until.filter(|deadline| *deadline > now),
                forced_sampled_shares: entry.forced_sampled_shares,
                forced_invalid_samples: entry.forced_invalid_samples,
                resume_forced_at: entry.resume_forced_at.filter(|start_at| *start_at > now),
                hold_cause: entry.hold_cause,
                provisional_at: VecDeque::new(),
                accepted_window: Arc::default(),
                last_replay_backfill_at: None,
                last_invalid_sample_at: entry.last_invalid_sample_at,
                last_seen_at: entry.last_seen_at,
            },
        );
    }

    for provisional in loaded.provisionals {
        let entry = state.entry(provisional.address.clone()).or_default();
        entry.provisional_at.push_back(TrackedProvisionalShare {
            share_id: provisional.share_id,
            created_at: provisional.created_at,
        });
        if provisional.created_at > entry.last_seen_at {
            entry.last_seen_at = provisional.created_at;
        }
    }

    for accepted in loaded.accepted_window {
        let entry = state.entry(accepted.address.clone()).or_default();
        entry.window_mut().push(AcceptedWindowShare {
            share_id: accepted.share_id,
            created_at: accepted.created_at,
            difficulty: accepted.difficulty,
            verified: accepted.verified,
        });
        if accepted.created_at > entry.last_seen_at {
            entry.last_seen_at = accepted.created_at;
        }
    }

    let delay = config.provisional_share_delay_duration();
    for entry in state.values_mut() {
        if delay.is_zero() {
            entry.provisional_at.clear();
        } else {
            let cutoff = now.checked_sub(delay).unwrap_or(now);
            while entry
                .provisional_at
                .front()
                .is_some_and(|share| share.created_at <= cutoff)
            {
                entry.provisional_at.pop_front();
            }
        }
        prune_accepted_window(entry, config, now);
        if matches!(
            entry.hold_cause,
            Some(ValidationHoldCause::ProvisionalBacklog | ValidationHoldCause::PayoutCoverage)
        ) {
            refresh_dynamic_validation_hold(entry, config, now);
        }
    }

    state
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::ShareRecord;
    use crate::store::PoolStore;
    use pool_common::db::{DbBlock, ShareReplayData};
    use pool_common::pow::{difficulty_to_target, DeterministicTestHasher};
    use std::collections::HashSet;
    use std::sync::Arc;

    fn test_store() -> Option<Arc<PoolStore>> {
        PoolStore::test_store()
    }

    #[test]
    fn overload_time_is_charged_to_the_mode_that_was_active() {
        let start = Instant::now();
        let mut state = OverloadState::default();
        state.account(start);
        // `evaluate_overload` accounts before switching modes.
        state.account(start + Duration::from_millis(1_500));
        state.mode = OverloadMode::Emergency;
        state.account(start + Duration::from_millis(4_000));
        // A caller that sampled `now` before taking the lock may arrive late.
        state.account(start + Duration::from_millis(3_000));
        assert_eq!(state.mode_millis, [1_500, 0, 2_500]);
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

    fn test_cfg() -> Config {
        Config {
            validation_mode: "probabilistic".to_string(),
            sample_rate: 0.0,
            warmup_shares: 0,
            min_sample_every: 0,
            invalid_sample_min: 1,
            invalid_sample_threshold: 0.01,
            regular_validation_queue: 16,
            provisional_share_delay: "10m".to_string(),
            forced_verify_duration: "1h".to_string(),
            ..Config::default()
        }
    }

    fn probation_share(share_id: i64, address: &str, nonce: u64) -> PendingAuditShare {
        let header_base = vec![1, 2, 3];
        PendingAuditShare {
            share_id,
            job_id: format!("job-{share_id}"),
            miner: address.to_string(),
            worker: "rig".to_string(),
            difficulty: 1,
            nonce,
            claimed_hash: Some(DeterministicTestHasher.hash(&header_base, nonce).unwrap()),
            header_base,
            network_target: [0x00; 32],
            created_at: SystemTime::now(),
        }
    }

    /// In-memory share table for the replay: what background audits load
    /// from, using the production selection rules.
    struct ReplayShareStore {
        window: Duration,
        difficulty: u64,
        inner: Mutex<ReplayShares>,
    }

    #[derive(Default)]
    struct ReplayShares {
        by_id: HashMap<i64, ReplayShare>,
        by_address: HashMap<String, VecDeque<i64>>,
        adds: u64,
    }

    struct ReplayShare {
        address: String,
        created_at: SystemTime,
        /// None = provisional, Some(true) = verified, Some(false) = rejected.
        verdict: Option<bool>,
        sampled: bool,
    }

    impl ReplayShareStore {
        fn new(window: Duration, difficulty: u64) -> Self {
            Self {
                window,
                difficulty,
                inner: Mutex::new(ReplayShares::default()),
            }
        }

        fn add(
            &self,
            id: i64,
            address: &str,
            created_at: SystemTime,
            verified: bool,
            sampled: bool,
        ) {
            let mut inner = self.inner.lock();
            inner.by_id.insert(
                id,
                ReplayShare {
                    address: address.to_string(),
                    created_at,
                    verdict: verified.then_some(true),
                    sampled,
                },
            );
            inner
                .by_address
                .entry(address.to_string())
                .or_default()
                .push_back(id);
            inner.adds += 1;
            if inner.adds.is_multiple_of(10_000) {
                let cutoff = SystemTime::now() - self.window - self.window / 4;
                let ReplayShares {
                    by_id, by_address, ..
                } = &mut *inner;
                for ids in by_address.values_mut() {
                    while ids
                        .front()
                        .is_some_and(|id| by_id.get(id).is_none_or(|s| s.created_at < cutoff))
                    {
                        let id = ids.pop_front().expect("front");
                        by_id.remove(&id);
                    }
                }
            }
        }

        fn pending(&self, id: i64, share: &ReplayShare) -> PendingAuditShare {
            PendingAuditShare {
                share_id: id,
                job_id: format!("job-{id}"),
                miner: share.address.clone(),
                worker: "rig".to_string(),
                difficulty: self.difficulty,
                nonce: id as u64,
                claimed_hash: Some(REPLAY_STORE_HASH),
                header_base: id.to_le_bytes().to_vec(),
                network_target: [0; 32],
                created_at: share.created_at,
            }
        }
    }

    /// Same as the replay hasher's fixed hash: audits pass.
    const REPLAY_STORE_HASH: [u8; 32] = {
        let mut hash = [0u8; 32];
        hash[31] = 1;
        hash
    };

    impl ValidationStateStore for ReplayShareStore {
        fn load_validation_state(
            &self,
            _state_cutoff: SystemTime,
            _provisional_cutoff: SystemTime,
            _accepted_window_cutoff: SystemTime,
            _now: SystemTime,
        ) -> Result<LoadedValidationState> {
            Ok(LoadedValidationState::default())
        }

        fn upsert_validation_state(&self, _state: &PersistedValidationAddressState) -> Result<()> {
            Ok(())
        }

        fn add_validation_provisional(
            &self,
            _address: &str,
            _share_id: Option<i64>,
            _created_at: SystemTime,
        ) -> Result<()> {
            Ok(())
        }

        fn clean_validation_state(
            &self,
            _state_cutoff: SystemTime,
            _provisional_cutoff: SystemTime,
            _now: SystemTime,
        ) -> Result<()> {
            Ok(())
        }

        fn latest_validation_clear_event_id(&self) -> Result<i64> {
            Ok(0)
        }

        fn load_validation_clear_events_since(
            &self,
            _cursor: i64,
        ) -> Result<Vec<ValidationClearEvent>> {
            Ok(Vec::new())
        }

        fn complete_validation_audit(&self, update: &ShareReplayUpdate) -> Result<bool> {
            let mut inner = self.inner.lock();
            let Some(share) = inner.by_id.get_mut(&update.share_id) else {
                // Unknown to the store (pruned): settle like production.
                return Ok(true);
            };
            if share.verdict.is_some() {
                return Ok(false);
            }
            share.verdict = Some(update.status == SHARE_STATUS_VERIFIED);
            share.sampled = true;
            Ok(true)
        }

        fn load_recent_provisional_audit_shares(
            &self,
            address: &str,
            provisional_cutoff: SystemTime,
            limit: usize,
        ) -> Result<Vec<PendingAuditShare>> {
            let inner = self.inner.lock();
            let Some(ids) = inner.by_address.get(address) else {
                return Ok(Vec::new());
            };
            Ok(ids
                .iter()
                .filter_map(|id| inner.by_id.get(id).map(|share| (*id, share)))
                .filter(|(_, share)| {
                    share.created_at > provisional_cutoff
                        && share.verdict.is_none()
                        && !share.sampled
                })
                .take(limit)
                .map(|(id, share)| self.pending(id, share))
                .collect())
        }

        fn load_pending_payout_audit_shares(
            &self,
            address: &str,
            config: &Config,
            now: SystemTime,
            limit: usize,
        ) -> Result<Vec<PendingAuditShare>> {
            let inner = self.inner.lock();
            let Some(ids) = inner.by_address.get(address) else {
                return Ok(Vec::new());
            };
            let start = now - config.pplns_window_duration();
            let delay = config.provisional_share_delay_duration();
            let candidates = ids
                .iter()
                .filter_map(|id| inner.by_id.get(id).map(|share| (*id, share)))
                .filter(|(_, share)| share.created_at >= start && share.verdict != Some(false))
                .map(|(id, share)| crate::store::BackfillShare {
                    id,
                    created_at: share.created_at,
                    difficulty: self.difficulty,
                    verified: share.verdict == Some(true),
                    eligible_provisional: share.verdict.is_none()
                        && (delay.is_zero() || share.created_at + delay <= now),
                    sampled: share.sampled,
                })
                .collect::<Vec<_>>();
            Ok(
                crate::store::select_payout_backfill(&candidates, config, limit)
                    .into_iter()
                    .filter_map(|id| inner.by_id.get(&id).map(|share| self.pending(id, share)))
                    .collect(),
            )
        }
    }

    /// T2 replay (VERIFY_PERFORMANCE.md): drives the real validation policy
    /// (hot accepts, backlog holds, sampling, overload modes) with a production
    /// share mix and a hasher modelling the verifier's memory-bandwidth
    /// ceiling. Time is compressed by VERIFY_REPLAY_SPEEDUP: hash latency and
    /// policy windows shrink, arrival rates grow. Prints one JSON line.
    ///
    ///   VERIFY_REPLAY_WEIGHTS=counts.txt VERIFY_REPLAY_CAPACITY=7.7 \
    ///   cargo test --release -p pool-runtime replay_production_share_mix -- --ignored --nocapture
    #[test]
    #[ignore = "T2 replay; runs for minutes"]
    fn replay_production_share_mix() {
        use rand::distributions::{Distribution, WeightedIndex};
        use std::sync::atomic::AtomicUsize;

        fn env_f64(name: &str, default: f64) -> f64 {
            std::env::var(name)
                .ok()
                .map(|value| value.parse().expect(name))
                .unwrap_or(default)
        }
        let weights: Vec<f64> = std::fs::read_to_string(
            std::env::var("VERIFY_REPLAY_WEIGHTS").expect("VERIFY_REPLAY_WEIGHTS"),
        )
        .expect("weights file")
        .lines()
        .filter_map(|line| line.trim().parse().ok())
        .collect();
        let speedup = env_f64("VERIFY_REPLAY_SPEEDUP", 5.0);
        let load = env_f64("VERIFY_REPLAY_LOAD", 1.0);
        // 0.5 models halving vardiff's target share rate: half the shares,
        // each with twice the difficulty.
        let share_scale = env_f64("VERIFY_REPLAY_SHARE_SCALE", 1.0);
        let capacity = env_f64("VERIFY_REPLAY_CAPACITY", 5.7);
        let single_ms = env_f64("VERIFY_REPLAY_SINGLE_MS", 700.0);
        let wall_secs = env_f64("VERIFY_REPLAY_SECS", 480.0);
        let base_rate = env_f64("VERIFY_REPLAY_RATE", weights.iter().sum::<f64>() / 3600.0);
        // Block-candidate claims per real second, sent through the candidate
        // lane; their verify latency is reported in real time.
        let candidate_rate = env_f64("VERIFY_REPLAY_CANDIDATE_RATE", 0.05);
        // Real candidates for distinct heights arrive about a block apart; a
        // gap keeps Poisson clusters from queueing candidates behind each
        // other on the single candidate worker (0 = pure Poisson).
        let candidate_min_gap = env_f64("VERIFY_REPLAY_CANDIDATE_MIN_GAP_S", 0.0) / speedup;
        let mut last_candidate_at = f64::NEG_INFINITY;
        let candidate_latencies = Arc::new(Mutex::new(Vec::<f64>::new()));
        let mut candidate_refused = 0u64;
        let mut candidate_handles = Vec::new();
        // "from,to,start,end": load ramps linearly between wall seconds.
        let ramp: Option<(f64, f64, f64, f64)> =
            std::env::var("VERIFY_REPLAY_RAMP").ok().map(|v| {
                let parts: Vec<f64> = v.split(',').map(|p| p.parse().expect("ramp")).collect();
                (parts[0], parts[1], parts[2], parts[3])
            });
        // Runs the real growth-mode controller on simulated time; miners'
        // share size follows its target with a vardiff-like lag.
        let growth = env_f64("VERIFY_REPLAY_GROWTH", 0.0) > 0.0;
        let growth_start_active = env_f64("VERIFY_REPLAY_GROWTH_ACTIVE", 0.0) > 0.0;
        // Level the run starts at (VERIFY_REPLAY_GROWTH_ACTIVE=1 means 1).
        let growth_start_level = env_f64(
            "VERIFY_REPLAY_GROWTH_LEVEL",
            f64::from(u8::from(growth_start_active)),
        ) as u8;
        // "start,end,factor" in wall seconds.
        let surge: Option<(f64, f64, f64)> = std::env::var("VERIFY_REPLAY_SURGE").ok().map(|v| {
            let parts: Vec<f64> = v.split(',').map(|p| p.parse().expect("surge")).collect();
            (parts[0], parts[1], parts[2])
        });

        /// Fixed hash below every share target and above the zero network
        /// target: audits pass and nothing is a block. Latency follows the
        /// measured curve: flat until bandwidth saturates, then concurrency
        /// over capacity.
        struct BandwidthHasher {
            active: AtomicUsize,
            capacity_per_s: f64,
            single: Duration,
        }
        const REPLAY_HASH: [u8; 32] = {
            let mut hash = [0u8; 32];
            hash[31] = 1;
            hash
        };
        impl PowHasher for BandwidthHasher {
            fn hash(&self, _header_base: &[u8], _nonce: u64) -> anyhow::Result<[u8; 32]> {
                let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                let bound = Duration::from_secs_f64(active as f64 / self.capacity_per_s);
                std::thread::sleep(self.single.max(bound));
                self.active.fetch_sub(1, Ordering::SeqCst);
                Ok(REPLAY_HASH)
            }
        }
        let scaled = |secs: f64| format!("{}ms", ((secs * 1000.0) / speedup).round() as u64);
        // "ratio" (default) or "count" (VERIFY_COUNT_SAMPLING.md).
        let policy = std::env::var("VERIFY_REPLAY_POLICY").unwrap_or_else(|_| "ratio".to_string());
        // 1 backs background (payout-coverage and backlog) audits with an
        // in-memory share store, as production's database does; 0 keeps the
        // original harness, where background audits find no shares.
        let backfill = env_f64("VERIFY_REPLAY_BACKFILL", 0.0) > 0.0;
        // Simulated hours of history per address before the run starts, so
        // the payout window and count-policy rates begin in steady state.
        let seed_hours = env_f64("VERIFY_REPLAY_SEED_HOURS", 0.0);
        let pplns_hours = env_f64("VERIFY_REPLAY_PPLNS_HOURS", 6.0);
        // Addresses at or above this many simulated shares per hour (at the
        // replay load) are reported as large.
        let large_rate = env_f64("VERIFY_REPLAY_LARGE_PER_HOUR", 500.0);
        let cfg = Config {
            validation_mode: "probabilistic".to_string(),
            regular_verifiers: 8,
            audit_verifiers: 2,
            regular_validation_queue: 512,
            sample_rate: env_f64("VERIFY_REPLAY_SAMPLE_RATE", 0.05),
            min_sample_every: env_f64("VERIFY_REPLAY_MIN_SAMPLE_EVERY", 25.0) as i32,
            verification_policy: policy.clone(),
            count_target_samples: env_f64("VERIFY_REPLAY_COUNT_TARGET", 50.0),
            count_coverage_floor: env_f64("VERIFY_REPLAY_COUNT_FLOOR", 0.01),
            count_payout_min_samples: env_f64("VERIFY_REPLAY_COUNT_MIN_SAMPLES", 30.0) as i32,
            count_window: scaled(3600.0),
            count_sample_radius: scaled(env_f64("VERIFY_REPLAY_COUNT_RADIUS_S", 600.0)),
            // Production restores per-address state from the database, so
            // established miners are past warmup; VERIFY_REPLAY_WARMUP=5
            // models a restart that lost it (every address in probation).
            warmup_shares: env_f64("VERIFY_REPLAY_WARMUP", 0.0) as i32,
            provisional_share_delay: scaled(15.0 * 60.0),
            overload_shed_oldest_age: scaled(6.0),
            overload_emergency_oldest_age: scaled(10.0),
            overload_clear_oldest_age: scaled(4.0),
            forced_verify_duration: scaled(24.0 * 3600.0),
            pplns_window_duration: scaled(pplns_hours * 3600.0),
            hold_audit_rate: env_f64("VERIFY_REPLAY_HOLD_AUDIT_RATE", 1.0),
            ..Config::default()
        };
        let hasher = Arc::new(BandwidthHasher {
            active: AtomicUsize::new(0),
            capacity_per_s: capacity * speedup,
            single: Duration::from_secs_f64(single_ms / 1000.0 / speedup),
        });
        let replay_base_cfg = Config {
            vardiff_target_shares: 10,
            // 0 limits the replay to two growth levels.
            growth3_submit_rate: env_f64("VERIFY_REPLAY_GROWTH3_RATE", cfg.growth3_submit_rate),
            ..cfg.clone()
        };
        let difficulty = (60.0 / share_scale).round() as u64;
        let replay_store = Arc::new(ReplayShareStore::new(
            cfg.pplns_window_duration(),
            difficulty,
        ));
        let state_store: Arc<dyn ValidationStateStore> = if backfill {
            replay_store.clone()
        } else {
            Arc::new(NullValidationStateStore)
        };
        let engine = ValidationEngine::new_with_state_store(cfg.clone(), hasher, state_store);
        let weight_total = weights.iter().sum::<f64>();
        // Simulated shares per hour for address i at the replay load.
        let address_rate = |i: usize| weights[i] / weight_total * base_rate * 3600.0 * load;
        let mut seed_rng = StdRng::seed_from_u64(29);
        let mut seeded_ids = 0i64;
        if seed_hours > 0.0 {
            let now = SystemTime::now();
            let base_coverage = ratio_base_coverage(&cfg);
            let mut state = engine.inner.state.lock();
            for i in 0..weights.len() {
                let rate = address_rate(i) * share_scale;
                let coverage = if cfg.count_verification_policy() {
                    count_sample_probability(&cfg, rate.round() as u64).unwrap_or(base_coverage)
                } else {
                    base_coverage
                };
                let count = (rate * seed_hours).round() as usize;
                let mut ages = (0..count)
                    .map(|_| seed_rng.gen::<f64>() * seed_hours * 3600.0 / speedup)
                    .collect::<Vec<_>>();
                ages.sort_by(|a, b| b.total_cmp(a));
                let address = format!("replay-{i}");
                let st = state.entry(address.clone()).or_default();
                for age in ages {
                    seeded_ids += 1;
                    let created_at = now - Duration::from_secs_f64(age);
                    let verified = seed_rng.gen::<f64>() < coverage;
                    st.window_mut().push(AcceptedWindowShare {
                        share_id: seeded_ids,
                        created_at,
                        difficulty,
                        verified,
                    });
                    st.total_shares += 1;
                    st.sampled_shares += u64::from(verified);
                    replay_store.add(seeded_ids, &address, created_at, verified, verified);
                }
            }
        }
        let sampled_before = {
            let state = engine.inner.state.lock();
            (0..weights.len())
                .map(|i| {
                    state
                        .get(&format!("replay-{i}"))
                        .map_or(0, |st| st.sampled_shares)
                })
                .collect::<Vec<_>>()
        };
        let mut shares_by_address = vec![0u64; weights.len()];
        let sim_start = Instant::now();
        let sim_now = |started: Instant| sim_start + started.elapsed().mul_f64(speedup);
        let mut controller = crate::growth::GrowthController::new(growth_start_level, sim_start);
        let mut share_size = 1.0;
        if growth && growth_start_level > 0 {
            let effective = replay_base_cfg.with_growth_level(growth_start_level);
            share_size = replay_base_cfg.vardiff_target_shares as f64
                / effective.vardiff_target_shares.max(1) as f64;
            engine.reload_hot_config(&effective);
        }
        let mut share_size_target = share_size;
        let mut last_growth_tick = 0.0f64;
        let mut growth_switches = Vec::<(f64, u8)>::new();
        let pick = WeightedIndex::new(&weights).expect("weights");
        let mut rng = StdRng::seed_from_u64(7);
        let started = Instant::now();
        let mut next_at = 0.0f64;
        let mut share_id = seeded_ids;
        let mut sync_handles = Vec::new();
        loop {
            let factor = match surge {
                Some((from, to, factor)) if next_at >= from && next_at < to => factor,
                _ => 1.0,
            };
            let load_now = match ramp {
                Some((from, to, start, end)) => {
                    from + (to - from) * ((next_at - start) / (end - start)).clamp(0.0, 1.0)
                }
                None => load,
            };
            if growth {
                // 30 simulated seconds per controller tick.
                if next_at - last_growth_tick >= 30.0 / speedup {
                    let dt = next_at - last_growth_tick;
                    last_growth_tick = next_at;
                    if let Some(level) =
                        controller.observe(sim_now(started), share_id as u64, &replay_base_cfg)
                    {
                        growth_switches.push((next_at * speedup / 60.0, level));
                        let effective = replay_base_cfg.with_growth_level(level);
                        share_size_target = replay_base_cfg.vardiff_target_shares as f64
                            / effective.vardiff_target_shares.max(1) as f64;
                        engine.reload_hot_config(&effective);
                    }
                    // Vardiff moves miners to the new share size over minutes.
                    let blend = 1.0 - (-(dt * speedup) / 120.0).exp();
                    share_size += (share_size_target - share_size) * blend;
                }
            }
            let rate = if growth {
                base_rate * load_now * factor * speedup / share_size
            } else {
                base_rate * load_now * share_scale * factor * speedup
            };
            next_at += -rng.gen::<f64>().max(f64::MIN_POSITIVE).ln() / rate;
            if next_at >= wall_secs {
                break;
            }
            let wait = Duration::from_secs_f64(next_at).saturating_sub(started.elapsed());
            if !wait.is_zero() {
                std::thread::sleep(wait);
            }
            share_id += 1;
            let address_idx = pick.sample(&mut rng);
            let address = format!("replay-{address_idx}");
            if rng.gen::<f64>() < candidate_rate * speedup / rate
                && next_at - last_candidate_at >= candidate_min_gap
            {
                last_candidate_at = next_at;
                let started = Instant::now();
                match engine.submit(
                    ValidationTask {
                        address: address.clone(),
                        nonce: share_id as u64,
                        difficulty,
                        header_base: share_id.to_le_bytes().to_vec(),
                        share_target: difficulty_to_target(difficulty),
                        network_target: [0xff; 32],
                        claimed_hash: Some(REPLAY_HASH),
                        candidate_claim: true,
                        force_full_verify: true,
                        attributed: false,
                        count_invalid_at_address: true,
                    },
                    true,
                ) {
                    Some(rx) => {
                        let latencies = Arc::clone(&candidate_latencies);
                        candidate_handles.push(std::thread::spawn(move || {
                            if rx.recv_timeout(Duration::from_secs(60)).is_ok() {
                                latencies
                                    .lock()
                                    .push(started.elapsed().as_secs_f64() * 1000.0 * speedup);
                            }
                        }));
                    }
                    None => candidate_refused += 1,
                }
                continue;
            }
            shares_by_address[address_idx] += 1;
            let plan = engine.plan_regular_submit(&address);
            let header_base = share_id.to_le_bytes().to_vec();
            replay_store.add(
                share_id,
                &address,
                SystemTime::now(),
                plan.sync_full_verify,
                // As production: provisional rows start unaudited even when a
                // live audit is queued for them.
                plan.sync_full_verify,
            );
            if plan.sync_full_verify {
                if let Some(rx) = engine.submit(
                    ValidationTask {
                        address: address.clone(),
                        nonce: share_id as u64,
                        difficulty,
                        header_base,
                        share_target: difficulty_to_target(difficulty),
                        network_target: [0; 32],
                        claimed_hash: Some(REPLAY_HASH),
                        candidate_claim: false,
                        force_full_verify: true,
                        attributed: false,
                        count_invalid_at_address: true,
                    },
                    false,
                ) {
                    sync_handles.push(std::thread::spawn(move || {
                        rx.recv_timeout(Duration::from_secs(60)).is_ok()
                    }));
                }
                continue;
            }
            if plan.probation {
                // As the engine: one IP group per address, accepted either way.
                let group = format!("group-{address}");
                if engine.reserve_probation(&address, &group) == ProbationReservation::Reserved {
                    engine.enqueue_probation_audit(
                        PendingAuditShare {
                            share_id,
                            job_id: format!("job-{share_id}"),
                            miner: address.clone(),
                            worker: "rig".to_string(),
                            difficulty,
                            nonce: share_id as u64,
                            claimed_hash: Some(REPLAY_HASH),
                            header_base: header_base.clone(),
                            network_target: [0; 32],
                            created_at: SystemTime::now(),
                        },
                        &group,
                    );
                }
            }
            let live_audit = plan.enqueue_audit.then(|| PendingAuditShare {
                share_id,
                job_id: format!("job-{share_id}"),
                miner: address.clone(),
                worker: "rig".to_string(),
                difficulty,
                nonce: share_id as u64,
                claimed_hash: Some(REPLAY_HASH),
                header_base,
                network_target: [0; 32],
                created_at: SystemTime::now(),
            });
            engine.record_hot_accept(
                &address,
                share_id,
                difficulty,
                SystemTime::now(),
                live_audit,
                plan,
            );
        }
        let sync_answered = sync_handles
            .into_iter()
            .map(|handle| handle.join().unwrap_or(false))
            .filter(|answered| *answered)
            .count();
        for handle in candidate_handles {
            let _ = handle.join();
        }
        let mut candidates = candidate_latencies.lock().clone();
        candidates.sort_by(f64::total_cmp);
        let candidate_pct = |pct: usize| -> Option<f64> {
            (!candidates.is_empty()).then(|| candidates[((candidates.len() - 1) * pct) / 100])
        };
        let snap = engine.snapshot();
        let waits = engine.latency_histograms();
        let quantile = |lane: &str, q: f64| -> Option<u64> {
            let histogram = waits.get("validation_queue_wait")?.get(lane)?;
            let total = histogram.count();
            let mut seen = 0;
            for (idx, count) in histogram.counts.iter().enumerate() {
                seen += count;
                if total > 0 && seen as f64 >= q * total as f64 {
                    return Some(
                        histogram
                            .bounds_millis
                            .get(idx)
                            .map(|bound| (*bound as f64 * speedup) as u64)
                            .unwrap_or(u64::MAX),
                    );
                }
            }
            None
        };
        let mode_total = (snap.overload_normal_millis_total
            + snap.overload_shed_millis_total
            + snap.overload_emergency_millis_total)
            .max(1) as f64;
        let elapsed = started.elapsed().as_secs_f64() * speedup;
        let hashes = |lane: &str| -> f64 {
            waits
                .get("validation_hash")
                .and_then(|lanes| lanes.get(lane))
                .map_or(0, |histogram| histogram.count()) as f64
                / elapsed
        };
        // Per-address coverage during the run: samples (of any kind) over
        // shares, for large and small addresses.
        let coverage_by_class = {
            let state = engine.inner.state.lock();
            let mut large = (0u64, 0u64, Vec::<f64>::new());
            let mut small = (0u64, 0u64, Vec::<f64>::new());
            for i in 0..weights.len() {
                let shares = shares_by_address[i];
                if shares == 0 {
                    continue;
                }
                let sampled = state
                    .get(&format!("replay-{i}"))
                    .map_or(0, |st| st.sampled_shares)
                    .saturating_sub(sampled_before[i]);
                let class = if address_rate(i) >= large_rate {
                    &mut large
                } else {
                    &mut small
                };
                class.0 += sampled;
                class.1 += shares;
                class.2.push(sampled as f64 / shares as f64);
            }
            let summary = |(sampled, shares, mut per): (u64, u64, Vec<f64>)| {
                per.sort_by(f64::total_cmp);
                serde_json::json!({
                    "addresses": per.len(),
                    "shares": shares,
                    "coverage_pct": 100.0 * sampled as f64 / shares.max(1) as f64,
                    "median_address_coverage_pct": per.get(per.len() / 2).map(|c| 100.0 * c),
                    "samples_per_address_hour": sampled as f64 / per.len().max(1) as f64
                        / (elapsed / 3600.0),
                })
            };
            serde_json::json!({ "large": summary(large), "small": summary(small) })
        };
        println!(
            "{}",
            serde_json::json!({
                "policy": policy,
                "backfill": backfill,
                "seed_hours": seed_hours,
                "pplns_hours": pplns_hours,
                "count_target": cfg.count_target_samples,
                "count_floor": cfg.count_coverage_floor,
                "min_sample_every": cfg.min_sample_every,
                "verifies_per_s": {
                    "total": hashes("live_audit") + hashes("background_audit")
                        + hashes("sync") + hashes("probation") + hashes("candidate"),
                    "live_audit": hashes("live_audit"),
                    "background_audit": hashes("background_audit"),
                    "sync": hashes("sync"),
                    "probation": hashes("probation"),
                    "candidate": hashes("candidate"),
                },
                "coverage_by_class": coverage_by_class,
                "speedup": speedup,
                "load": load,
                "share_scale": share_scale,
                "capacity": capacity,
                "hold_audit_rate": env_f64("VERIFY_REPLAY_HOLD_AUDIT_RATE", 1.0),
                "sample_rate": env_f64("VERIFY_REPLAY_SAMPLE_RATE", 0.05),
                "warmup": env_f64("VERIFY_REPLAY_WARMUP", 0.0),
                "probation_rejected": snap.probation_rejected,
                "surge": surge,
                "ramp": ramp,
                "growth_switches_sim_minute": growth_switches,
                "growth_normal_size_rate": controller.normal_size_rate(),
                "simulated_secs": elapsed,
                "shares": share_id - seeded_ids,
                "shares_per_s": (share_id - seeded_ids) as f64 / elapsed,
                "overload_pct": {
                    "normal": 100.0 * snap.overload_normal_millis_total as f64 / mode_total,
                    "shed": 100.0 * snap.overload_shed_millis_total as f64 / mode_total,
                    "emergency": 100.0 * snap.overload_emergency_millis_total as f64 / mode_total,
                },
                "overload_transitions": snap.overload_transitions_total,
                "audits_verified_per_s": snap.audit_verified as f64 / elapsed,
                "audits_deferred_per_s": snap.audit_deferred as f64 / elapsed,
                "coverage_pct": 100.0 * (snap.audit_verified + sync_answered as u64) as f64
                    / (share_id - seeded_ids).max(1) as f64,
                "sync_answered": sync_answered,
                "forced_addresses": snap.forced_verify_addresses,
                "regular_wait_real_ms": {
                    "p50": quantile("regular", 0.5),
                    "p99": quantile("regular", 0.99),
                },
                "sync_wait_real_ms_p99": quantile("sync", 0.99),
                "candidates": {
                    // Time waiting for the candidate verifier, excluding
                    // the hash itself (the "delay" a block could suffer).
                    "queue_wait_real_ms": {
                        "p50": quantile("candidate", 0.5),
                        "p99": quantile("candidate", 0.99),
                        "max": quantile("candidate", 1.0),
                    },
                    "answered": candidates.len(),
                    "refused": candidate_refused,
                    "p50_real_ms": candidate_pct(50),
                    "p99_real_ms": candidate_pct(99),
                    "max_real_ms": candidates.last(),
                },
            })
        );
    }

    /// Production-like sampling settings under the count policy, with the
    /// holds switched off (no provisional delay, no payout cap) unless a test
    /// turns them back on.
    fn count_cfg() -> Config {
        Config {
            verification_policy: "count".to_string(),
            sample_rate: 0.08,
            min_sample_every: 25,
            hold_audit_rate: 0.25,
            provisional_share_delay: "0s".to_string(),
            payout_provisional_cap_multiplier: 0.0,
            pplns_window_duration: "6h".to_string(),
            ..test_cfg()
        }
    }

    /// `count` accepted shares for `address` spread evenly over the `span`
    /// ending now, every `verified_every`-th verified (0 = none).
    fn seeded_state(count: u64, span: Duration, verified_every: u64) -> ValidationAddressState {
        let now = SystemTime::now();
        let mut st = ValidationAddressState::default();
        for i in 0..count {
            let age = span.mul_f64((count - i) as f64 / count as f64);
            let verified = verified_every > 0 && i % verified_every == 0;
            st.window_mut().push(AcceptedWindowShare {
                share_id: 1_000_000 + i as i64,
                created_at: now - age,
                difficulty: 1,
                verified,
            });
            st.total_shares += 1;
            st.sampled_shares += u64::from(verified);
        }
        st
    }

    fn seed_address(engine: &ValidationEngine, address: &str, st: ValidationAddressState) {
        engine.inner.state.lock().insert(address.to_string(), st);
    }

    fn sampled_fraction(engine: &ValidationEngine, address: &str, established: bool) -> f64 {
        let trials = 20_000;
        let sampled = (0..trials)
            .filter(|_| {
                let plan = engine.plan_regular_submit_for_source(address, established);
                plan.audit_source == Some(ValidationAuditSource::Sampled)
            })
            .count();
        sampled as f64 / trials as f64
    }

    #[test]
    fn count_sample_probability_targets_count_and_respects_floor() {
        let cfg = count_cfg();
        let base = ratio_base_coverage(&cfg);
        assert!((base - 0.1168).abs() < 1e-9, "{base}");
        // Small and new addresses keep the ratio sampler.
        assert_eq!(count_sample_probability(&cfg, 0), None);
        assert_eq!(count_sample_probability(&cfg, 68), None);
        assert_eq!(count_sample_probability(&cfg, 428), None);
        // Above target / base (~428/h) the rate gives 50 samples per window.
        assert_eq!(count_sample_probability(&cfg, 500), Some(0.1));
        assert_eq!(count_sample_probability(&cfg, 2_000), Some(0.025));
        // The floor holds for the largest farms.
        assert_eq!(count_sample_probability(&cfg, 7_100), Some(0.01));
        assert_eq!(count_sample_probability(&cfg, 1_000_000), Some(0.01));
        // A floor at or above the ratio coverage turns scaling off.
        let high_floor = Config {
            count_coverage_floor: 0.2,
            ..cfg.clone()
        };
        assert_eq!(count_sample_probability(&high_floor, 7_100), None);
        // Growth mode lowers the base rate, and with it the scaling point.
        let growth = Config {
            sample_rate: 0.05,
            ..cfg
        };
        assert!(ratio_base_coverage(&growth) < base);
        assert_eq!(count_sample_probability(&growth, 500), None);
        assert_eq!(count_sample_probability(&growth, 1_000), Some(0.05));
    }

    #[test]
    fn count_policy_samples_large_addresses_less_and_small_addresses_as_before() {
        let engine = ValidationEngine::new(count_cfg(), Arc::new(DeterministicTestHasher));
        let hour = Duration::from_secs(3600);
        seed_address(&engine, "farm", seeded_state(7_100, hour, 100));
        seed_address(&engine, "mid", seeded_state(2_000, hour, 40));
        seed_address(&engine, "small", seeded_state(68, hour, 8));

        let farm = sampled_fraction(&engine, "farm", true);
        assert!((0.008..0.012).contains(&farm), "farm sampled {farm}");
        let mid = sampled_fraction(&engine, "mid", true);
        assert!((0.022..0.028).contains(&mid), "mid sampled {mid}");
        // The ratio sampler's random 8% (its every-25th share is fixed by the
        // share count, which planning alone does not advance).
        let small = sampled_fraction(&engine, "small", true);
        assert!((0.07..0.09).contains(&small), "small sampled {small}");
        // A source without verified history keeps the ratio sampler even on
        // a large address.
        let fresh = sampled_fraction(&engine, "farm", false);
        assert!(
            (0.07..0.09).contains(&fresh),
            "unestablished source {fresh}"
        );

        // The ratio policy samples everyone the same.
        let ratio = ValidationEngine::new(
            Config {
                verification_policy: "ratio".to_string(),
                ..count_cfg()
            },
            Arc::new(DeterministicTestHasher),
        );
        seed_address(&ratio, "farm", seeded_state(7_100, hour, 100));
        let farm_ratio = sampled_fraction(&ratio, "farm", true);
        assert!(
            (0.07..0.09).contains(&farm_ratio),
            "ratio farm {farm_ratio}"
        );
    }

    #[test]
    fn count_policy_waives_holds_for_well_sampled_large_addresses() {
        let held_cfg = |policy: &str| Config {
            verification_policy: policy.to_string(),
            provisional_share_delay: "15m".to_string(),
            payout_provisional_cap_multiplier: 19.0,
            ..count_cfg()
        };
        let ratio = held_cfg("ratio");
        let count = held_cfg("count");
        let now = SystemTime::now();
        let six_hours = Duration::from_secs(6 * 3600);

        // A 7,100 shares/h farm sampled at the count floor (1%).
        let farm = seeded_state(42_600, six_hours, 100);
        assert!(should_force_for_provisional_backlog(&farm, &ratio, now));
        assert!(should_force_for_payout_coverage(&farm, &ratio, now));
        assert!(!should_force_for_provisional_backlog(&farm, &count, now));
        assert!(!should_force_for_payout_coverage(&farm, &count, now));

        // The engine plans no hold audits for it, and samples it at ~1%.
        let engine = ValidationEngine::new(count.clone(), Arc::new(DeterministicTestHasher));
        seed_address(&engine, "farm", farm.clone());
        for _ in 0..2_000 {
            let plan = engine.plan_regular_submit_for_source("farm", true);
            assert!(
                matches!(
                    plan.audit_source,
                    None | Some(ValidationAuditSource::Sampled)
                ),
                "{plan:?}"
            );
        }

        // A stretch with no clean sample is not covered: the coverage hold
        // comes back until it is audited.
        let mut gap = farm.clone();
        let gap_from = now - Duration::from_secs(4 * 3600);
        let gap_to = now - Duration::from_secs(3 * 3600);
        gap.window_mut().edit(|shares| {
            for share in shares.iter_mut() {
                if share.created_at > gap_from && share.created_at < gap_to {
                    share.verified = false;
                }
            }
        });
        assert!(should_force_for_payout_coverage(&gap, &count, now));

        // Too few recent samples: the backlog hold applies as under ratio.
        let mut quiet = farm.clone();
        let recent = now - Duration::from_secs(15 * 60);
        quiet.window_mut().edit(|shares| {
            for share in shares.iter_mut() {
                if share.created_at > recent {
                    share.verified = false;
                }
            }
        });
        assert!(should_force_for_provisional_backlog(&quiet, &count, now));

        // A small address with ratio-level coverage but few samples gets the
        // ratio decisions under both policies.
        let small = seeded_state(408, six_hours, 9);
        for cfg in [&ratio, &count] {
            assert_eq!(
                should_force_for_payout_coverage(&small, cfg, now),
                should_force_for_payout_coverage(&small, &ratio, now)
            );
            assert_eq!(
                should_force_for_provisional_backlog(&small, cfg, now),
                should_force_for_provisional_backlog(&small, &ratio, now)
            );
        }
        let starved = seeded_state(408, six_hours, 0);
        assert!(should_force_for_provisional_backlog(&starved, &count, now));
    }

    #[test]
    fn count_policy_caps_hold_audits_for_count_sampled_addresses() {
        let cfg = Config {
            provisional_share_delay: "15m".to_string(),
            payout_provisional_cap_multiplier: 19.0,
            ..count_cfg()
        };
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
        // A farm with no recent samples is in backlog hold.
        let mut farm = seeded_state(7_100, Duration::from_secs(3600), 100);
        let recent = SystemTime::now() - Duration::from_secs(20 * 60);
        farm.window_mut().edit(|shares| {
            for share in shares.iter_mut() {
                if share.created_at > recent {
                    share.verified = false;
                }
            }
        });
        seed_address(&engine, "farm", farm);
        let trials = 20_000;
        let held = (0..trials)
            .filter(|_| {
                engine
                    .plan_regular_submit_for_source("farm", true)
                    .audit_source
                    == Some(ValidationAuditSource::ProvisionalBacklog)
            })
            .count() as f64
            / trials as f64;
        // 4x its 1% count rate rather than the 25% hold rate.
        assert!((0.034..0.046).contains(&held), "held farm audited {held}");
    }

    struct RecordingFeedback {
        revoke: bool,
        calls: Mutex<Vec<(i64, bool)>>,
        pending: Vec<i64>,
    }

    impl AuditFeedback for RecordingFeedback {
        fn on_audit_result(
            &self,
            share_id: i64,
            address: &str,
            proven_fake: bool,
            _address_good: u64,
            _address_invalid: u64,
        ) -> AuditAttribution {
            self.calls.lock().push((share_id, proven_fake));
            if self.revoke && proven_fake {
                AuditAttribution {
                    attributed: true,
                    count_invalid_at_address: true,
                    revoked: vec![(
                        address.to_string(),
                        self.pending
                            .iter()
                            .map(|id| ShareKey {
                                id: *id,
                                created_at: SystemTime::now(),
                            })
                            .collect(),
                    )],
                }
            } else {
                AuditAttribution::default()
            }
        }
    }

    fn fake_audit_share(share_id: i64, address: &str) -> PendingAuditShare {
        PendingAuditShare {
            claimed_hash: Some([0xAA; 32]),
            ..probation_share(share_id, address, share_id as u64)
        }
    }

    #[test]
    fn count_policy_failed_sample_still_revokes_and_strikes() {
        let engine = ValidationEngine::new_with_state_store(
            count_cfg(),
            Arc::new(DeterministicTestHasher),
            Arc::new(InMemoryAuditStore::default()),
        );
        seed_address(
            &engine,
            "farm",
            seeded_state(7_100, Duration::from_secs(3600), 100),
        );
        assert!(sampled_fraction(&engine, "farm", true) < 0.02);
        let pending = (1..=10).collect::<Vec<i64>>();
        for id in &pending {
            let plan = RegularSubmitPlan {
                sync_full_verify: false,
                enqueue_audit: false,
                audit_source: None,
                overload_mode: OverloadMode::Normal,
                probation: false,
            };
            engine.record_hot_accept("farm", *id, 1, SystemTime::now(), None, plan);
        }
        let feedback = Arc::new(RecordingFeedback {
            revoke: true,
            calls: Mutex::new(Vec::new()),
            pending: pending.clone(),
        });
        engine.attach_audit_feedback(feedback.clone());

        // An attributed fake revokes the source's pending shares.
        engine.enqueue_source_boost_audit(fake_audit_share(5, "farm"));
        wait_for(|| !feedback.calls.lock().is_empty(), Duration::from_secs(5));
        assert_eq!(feedback.calls.lock().as_slice(), &[(5, true)]);
        wait_for(
            || {
                engine.inner.state.lock()["farm"]
                    .accepted_window
                    .iter()
                    .all(|share| !pending.contains(&share.share_id))
            },
            Duration::from_secs(5),
        );
        let st = engine.inner.state.lock()["farm"].clone();
        assert!(st
            .accepted_window
            .iter()
            .all(|share| !pending.contains(&share.share_id)));
        assert_eq!(st.invalid_samples, 1);
        // The failure puts the address back on the ratio sampler (its random
        // 8% here) for the rest of the PPLNS window.
        let after = sampled_fraction(&engine, "farm", true);
        assert!(
            (0.07..0.09).contains(&after),
            "sampled after a failure {after}"
        );

        // Unattributable fakes escalate the address as under ratio: forced
        // review, every share verified synchronously.
        let engine = ValidationEngine::new_with_state_store(
            count_cfg(),
            Arc::new(DeterministicTestHasher),
            Arc::new(InMemoryAuditStore::default()),
        );
        seed_address(
            &engine,
            "farm",
            seeded_state(7_100, Duration::from_secs(3600), 100),
        );
        let feedback = Arc::new(RecordingFeedback {
            revoke: false,
            calls: Mutex::new(Vec::new()),
            pending: Vec::new(),
        });
        engine.attach_audit_feedback(feedback.clone());
        for id in 0..INVALID_SAMPLE_COUNT_THRESHOLD as i64 {
            engine.enqueue_source_boost_audit(fake_audit_share(100 + id, "farm"));
        }
        wait_for(
            || feedback.calls.lock().len() == INVALID_SAMPLE_COUNT_THRESHOLD as usize,
            Duration::from_secs(5),
        );
        wait_for(
            || {
                engine
                    .plan_regular_submit_for_source("farm", true)
                    .sync_full_verify
            },
            Duration::from_secs(5),
        );
        let plan = engine.plan_regular_submit_for_source("farm", true);
        assert!(plan.sync_full_verify);
        assert_eq!(plan.audit_source, Some(ValidationAuditSource::ForcedReview));
    }

    #[test]
    fn window_stats_match_full_scans() {
        let mut rng = StdRng::seed_from_u64(11);
        for (delay, radius) in [("15m", "10m"), ("0s", "10m"), ("15m", "0s"), ("15m", "3h")] {
            let cfg = Config {
                provisional_share_delay: delay.to_string(),
                count_sample_radius: radius.to_string(),
                payout_provisional_cap_multiplier: 19.0,
                ..count_cfg()
            };
            let radius = cfg.count_sample_radius_duration();
            let delay = cfg.provisional_share_delay_duration();
            for verified_every in [1u64, 3, 40, 200, 2_000, u64::MAX] {
                let now = SystemTime::now();
                let mut st = ValidationAddressState::default();
                // Out-of-order arrivals, repeated timestamps, mixed sizes.
                for i in 0..6_000i64 {
                    let age = Duration::from_secs(rng.gen_range(0..6 * 3600));
                    st.window_mut().push(AcceptedWindowShare {
                        share_id: i,
                        created_at: now - age,
                        difficulty: rng.gen_range(1..50),
                        verified: rng.gen_range(0..verified_every) == 0,
                    });
                }
                // Audits, failed audits and revocations change the window
                // after insertion.
                for _ in 0..200 {
                    let id = rng.gen_range(0..6_000i64);
                    match rng.gen_range(0..3) {
                        0 => {
                            st.window_mut().mark_verified(id);
                        }
                        1 => st.window_mut().remove_share(id),
                        _ => st.window_mut().retain(|share| share.share_id != id),
                    }
                }
                let window = &st.accepted_window;
                assert!(window
                    .iter()
                    .zip(window.iter().skip(1))
                    .all(|(a, b)| a.created_at <= b.created_at));
                for check_at in [
                    now,
                    now + Duration::from_secs(600),
                    now - Duration::from_secs(7_200),
                ] {
                    let eligible = |share: &AcceptedWindowShare| {
                        !share.verified && (delay.is_zero() || share.created_at <= check_at - delay)
                    };
                    assert_eq!(
                        count_coverage_stats(&st, &cfg, check_at),
                        count_coverage_stats_unordered(&st, radius, eligible),
                        "count coverage, verified_every {verified_every}"
                    );
                    assert_eq!(
                        payout_coverage_stats(&st, &cfg, check_at),
                        payout_coverage_stats_scan(&st, &cfg, check_at)
                    );
                    assert_eq!(
                        provisional_backlog_stats(&st, &cfg, check_at),
                        provisional_backlog_stats_scan(&st, &cfg, check_at)
                    );
                    let hour_ago = check_at - cfg.count_window_duration();
                    assert_eq!(
                        count_window_shares(&st, &cfg, check_at),
                        st.accepted_window
                            .iter()
                            .filter(|share| share.created_at > hour_ago)
                            .count() as u64
                    );
                }
                // Pruning keeps the totals in step.
                let mut pruned = st.clone();
                prune_accepted_window(&mut pruned, &cfg, now + Duration::from_secs(3 * 3600));
                let mut rebuilt = pruned.clone();
                rebuilt.window_mut().rebuild_totals();
                assert_eq!(
                    pruned.accepted_window.sample_times,
                    rebuilt.accepted_window.sample_times
                );
                assert_eq!(
                    (
                        pruned.accepted_window.provisional_shares,
                        pruned.accepted_window.provisional_difficulty,
                        pruned.accepted_window.verified_difficulty
                    ),
                    (
                        rebuilt.accepted_window.provisional_shares,
                        rebuilt.accepted_window.provisional_difficulty,
                        rebuilt.accepted_window.verified_difficulty
                    )
                );
            }
        }
    }

    /// Per-share cost of the hot submit path (plan + hot accept, both under
    /// the global state lock) for the largest production address: ~142k
    /// shares in a 6-hour window. Prints one line per policy.
    ///
    ///   cargo test --release -p pool-runtime bench_large_address_submit_path \
    ///     -- --ignored --nocapture
    #[test]
    #[ignore = "benchmark"]
    fn bench_large_address_submit_path() {
        let window_shares = 142_000u64;
        for (policy, verified_every) in [("ratio", 8u64), ("count", 30)] {
            let cfg = Config {
                verification_policy: policy.to_string(),
                sample_rate: 0.05,
                min_sample_every: 25,
                provisional_share_delay: "15m".to_string(),
                payout_provisional_cap_multiplier: 19.0,
                pplns_window_duration: "6h".to_string(),
                warmup_shares: 5,
                ..test_cfg()
            };
            let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
            let address = "bench-large";
            seed_address(
                &engine,
                address,
                seeded_state(window_shares, Duration::from_secs(6 * 3600), verified_every),
            );
            let iterations = 2_000;
            let started = Instant::now();
            for i in 0..iterations {
                let plan = engine.plan_regular_submit_for_source(address, true);
                engine.record_hot_accept(
                    address,
                    10_000_000 + i as i64,
                    1,
                    SystemTime::now(),
                    None,
                    plan,
                );
            }
            let per_share = started.elapsed() / iterations;
            println!(
                "bench_large_address_submit_path policy={policy} window={window_shares} per_share_us={:.1}",
                per_share.as_secs_f64() * 1e6
            );
        }
    }

    /// A failed sample keeps a big address on the ratio sampler for the rest
    /// of the PPLNS window, including after a restart or handover.
    #[test]
    fn count_failure_pause_survives_restart() {
        let now = SystemTime::now();
        let restarted = |last_invalid_sample_at: Option<SystemTime>| {
            let accepted_window = (0..7_100u64)
                .map(|i| PersistedValidationAcceptedShare {
                    address: "farm".to_string(),
                    share_id: i as i64,
                    created_at: now - Duration::from_secs(3600) * (7_100 - i) as u32 / 7_100,
                    difficulty: 1,
                    verified: i % 100 == 0,
                })
                .collect::<Vec<_>>();
            let store = Arc::new(InMemoryAuditStore::new(
                LoadedValidationState {
                    states: vec![PersistedValidationAddressState {
                        address: "farm".to_string(),
                        total_shares: 7_100,
                        sampled_shares: 71,
                        invalid_samples: 1,
                        risk_sampled_shares: 71,
                        risk_invalid_samples: 1,
                        forced_started_at: None,
                        forced_until: None,
                        forced_sampled_shares: 0,
                        forced_invalid_samples: 0,
                        resume_forced_at: None,
                        hold_cause: None,
                        last_seen_at: now,
                        last_invalid_sample_at,
                    }],
                    provisionals: Vec::new(),
                    accepted_window,
                },
                Vec::new(),
            ));
            ValidationEngine::new_with_state_store(
                count_cfg(),
                Arc::new(DeterministicTestHasher),
                store as Arc<dyn ValidationStateStore>,
            )
        };
        let scaled = sampled_fraction(&restarted(None), "farm", true);
        let paused = sampled_fraction(
            &restarted(Some(now - Duration::from_secs(600))),
            "farm",
            true,
        );
        assert!(scaled < 0.03, "count rate without a failure: {scaled}");
        // The ratio sampler's random 8% (planning alone never reaches the
        // every-25th share).
        assert!(paused > 0.06, "ratio rate after a stored failure: {paused}");
    }

    #[test]
    fn ratio_policy_ignores_count_settings() {
        let now = SystemTime::now();
        let six_hours = Duration::from_secs(6 * 3600);
        let states = [
            seeded_state(42_600, six_hours, 100),
            seeded_state(42_600, six_hours, 8),
            seeded_state(408, six_hours, 9),
            seeded_state(408, six_hours, 0),
            seeded_state(20, Duration::from_secs(600), 3),
        ];
        let base = Config {
            provisional_share_delay: "15m".to_string(),
            payout_provisional_cap_multiplier: 19.0,
            verification_policy: "ratio".to_string(),
            ..count_cfg()
        };
        let odd = Config {
            count_target_samples: 1.0,
            count_coverage_floor: 0.000_001,
            count_payout_min_samples: 1,
            count_sample_radius: "6h".to_string(),
            count_window: "1s".to_string(),
            ..base.clone()
        };
        for st in &states {
            assert_eq!(
                should_force_for_provisional_backlog(st, &base, now),
                should_force_for_provisional_backlog(st, &odd, now)
            );
            assert_eq!(
                should_force_for_payout_coverage(st, &base, now),
                should_force_for_payout_coverage(st, &odd, now)
            );
            assert_eq!(
                should_backfill_pending_window(st, &base, now),
                should_backfill_pending_window(st, &odd, now)
            );
        }
        // Sampling (holds off) is the ratio sampler's 8%.
        let engine = ValidationEngine::new(
            Config {
                verification_policy: "ratio".to_string(),
                count_target_samples: 1.0,
                count_coverage_floor: 0.000_001,
                count_window: "1s".to_string(),
                ..count_cfg()
            },
            Arc::new(DeterministicTestHasher),
        );
        seed_address(
            &engine,
            "farm",
            seeded_state(7_100, Duration::from_secs(3600), 100),
        );
        let farm = sampled_fraction(&engine, "farm", true);
        assert!((0.07..0.09).contains(&farm), "ratio farm {farm}");
    }

    #[test]
    fn backlog_hold_audits_the_configured_fraction_of_shares() {
        let backlog_audits = |hold_audit_rate: f64| {
            let engine = ValidationEngine::new(
                Config {
                    hold_audit_rate,
                    ..test_cfg()
                },
                Arc::new(DeterministicTestHasher),
            );
            // Provisional shares with nothing verified put the address in
            // provisional backlog; no live audit is queued, so it stays there.
            let first = engine.plan_regular_submit("farm");
            engine.record_hot_accept("farm", 1, 10, SystemTime::now(), None, first);
            (0..400)
                .filter(|_| {
                    let plan = engine.plan_regular_submit("farm");
                    plan.enqueue_audit
                        && plan.audit_source == Some(ValidationAuditSource::ProvisionalBacklog)
                })
                .count()
        };
        assert_eq!(backlog_audits(1.0), 400);
        let half = backlog_audits(0.5);
        assert!((140..=260).contains(&half), "{half} of 400 audited at 0.5");
        assert_eq!(backlog_audits(0.0), 0);
    }

    #[test]
    fn reloaded_hold_audit_rate_takes_effect_without_restart() {
        let engine = ValidationEngine::new(
            Config {
                hold_audit_rate: 1.0,
                ..test_cfg()
            },
            Arc::new(DeterministicTestHasher),
        );
        let first = engine.plan_regular_submit("farm");
        engine.record_hot_accept("farm", 1, 10, SystemTime::now(), None, first);
        let audited = |engine: &ValidationEngine| {
            (0..50)
                .filter(|_| engine.plan_regular_submit("farm").enqueue_audit)
                .count()
        };
        assert_eq!(audited(&engine), 50);

        let changed = engine.reload_hot_config(&Config {
            hold_audit_rate: 0.0,
            ..test_cfg()
        });
        assert_eq!(changed, vec!["hold_audit_rate"]);
        assert_eq!(audited(&engine), 0);
    }

    #[test]
    fn sync_verify_is_served_before_queued_live_audits() {
        struct SlowDeterministicHasher;
        impl PowHasher for SlowDeterministicHasher {
            fn hash(&self, header_base: &[u8], nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(50));
                DeterministicTestHasher.hash(header_base, nonce)
            }
        }
        let cfg = Config {
            regular_verifiers: 1,
            audit_verifiers: 1,
            regular_validation_queue: 64,
            ..test_cfg()
        };
        let engine = ValidationEngine::new(cfg, Arc::new(SlowDeterministicHasher));
        for idx in 0..20u64 {
            engine.inner.enqueue_live_audit(
                probation_share(idx as i64 + 1, &format!("audited-{idx}"), idx),
                ValidationAuditSource::ProvisionalBacklog,
            );
        }
        assert!(engine.snapshot().regular_queue_depth >= 18);

        let header_base = vec![9, 9, 9];
        let started = Instant::now();
        let rx = engine
            .submit(
                ValidationTask {
                    address: "held-miner".to_string(),
                    nonce: 77,
                    difficulty: 1,
                    claimed_hash: Some(DeterministicTestHasher.hash(&header_base, 77).unwrap()),
                    header_base,
                    share_target: [0xff; 32],
                    network_target: [0x00; 32],
                    candidate_claim: false,
                    force_full_verify: true,
                    attributed: false,
                    count_invalid_at_address: true,
                },
                false,
            )
            .expect("sync lane has room");
        let result = rx.recv_timeout(Duration::from_secs(5)).expect("answered");
        assert!(result.accepted && result.verified);
        // At most the in-flight audit plus the sync hash, not the 20 queued.
        assert!(
            started.elapsed() < Duration::from_millis(400),
            "sync verify waited {:?} behind live audits",
            started.elapsed()
        );
        assert!(engine.snapshot().regular_queue_depth >= 15);
    }

    #[test]
    fn new_address_flood_is_bounded_and_does_not_trip_overload() {
        struct SlowDeterministicHasher;
        impl PowHasher for SlowDeterministicHasher {
            fn hash(&self, header_base: &[u8], nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(40));
                DeterministicTestHasher.hash(header_base, nonce)
            }
        }
        // Production-like sampling with tight overload thresholds: under the old
        // routing, dozens of queued warmup audits in the regular lane would
        // push the pool into Emergency (sampling off for everyone).
        let cfg = Config {
            warmup_shares: 5,
            sample_rate: 0.05,
            min_sample_every: 25,
            regular_verifiers: 1,
            audit_verifiers: 1,
            overload_shed_oldest_age: "150ms".to_string(),
            overload_emergency_oldest_age: "300ms".to_string(),
            overload_clear_oldest_age: "100ms".to_string(),
            ..test_cfg()
        };
        let engine = ValidationEngine::new(cfg, Arc::new(SlowDeterministicHasher));

        let mut reserved = 0usize;
        let mut reserved_from_one_host = 0usize;
        for idx in 0..60u64 {
            let address = format!("throwaway-{idx}");
            let group = if idx < 10 {
                "198.51.100.9".to_string()
            } else {
                format!("203.0.{idx}.1")
            };
            let plan = engine.plan_regular_submit(&address);
            assert!(plan.probation, "never-verified address needs probation");
            assert!(!plan.enqueue_audit, "probation never uses the regular lane");
            match engine.reserve_probation(&address, &group) {
                ProbationReservation::Reserved => {
                    reserved += 1;
                    if idx < 10 {
                        reserved_from_one_host += 1;
                    }
                    engine.enqueue_probation_audit(
                        probation_share(idx as i64 + 1, &address, idx),
                        &group,
                    );
                }
                ProbationReservation::AlreadyPending => panic!("one share per address"),
                ProbationReservation::Saturated => {}
            }
        }
        assert_eq!(reserved, PROBATION_QUEUE_SIZE, "lane is bounded");
        assert_eq!(reserved_from_one_host, PROBATION_MAX_PER_GROUP);

        std::thread::sleep(Duration::from_millis(400));
        let snapshot = engine.snapshot();
        assert_eq!(snapshot.overload_mode, OverloadMode::Normal);
        assert_eq!(snapshot.regular_queue_depth, 0);
        assert_eq!(
            snapshot.probation_rejected,
            60 - PROBATION_QUEUE_SIZE as u64
        );
        // The lane drains on the audit worker meanwhile.
        let deadline = Instant::now() + Duration::from_secs(3);
        while engine.snapshot().probation_queue_depth >= PROBATION_QUEUE_SIZE {
            assert!(Instant::now() < deadline, "probation lane should drain");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(engine.snapshot().overload_mode, OverloadMode::Normal);

        // An address with warmup's worth of verified samples keeps normal
        // sampling, unaffected by the flood.
        for nonce in 7..12 {
            let veteran = engine.process_inline(ValidationTask {
                address: "veteran".to_string(),
                force_full_verify: true,
                ..matching_task(nonce)
            });
            assert!(veteran.accepted);
        }
        let plan = engine.plan_regular_submit("veteran");
        assert!(!plan.probation);
        assert_eq!(plan.overload_mode, OverloadMode::Normal);
    }

    #[test]
    fn never_verified_backlog_stays_off_the_regular_lane() {
        let cfg = Config {
            warmup_shares: 5,
            ..test_cfg()
        };
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
        assert_eq!(
            engine.reserve_probation("flooder", "192.0.2.1"),
            ProbationReservation::Reserved
        );
        for share_id in 1..=20 {
            let plan = engine.plan_regular_submit("flooder");
            assert!(
                !plan.enqueue_audit && !plan.sync_full_verify,
                "share {share_id}: a never-verified address must not use the regular lane"
            );
            engine.record_hot_accept("flooder", share_id, 1, SystemTime::now(), None, plan);
        }
        assert_eq!(engine.snapshot().regular_queue_depth, 0);
    }

    #[test]
    fn probation_holds_one_slot_per_address_and_clears_after_a_pass() {
        // One warmup sample: a single passing probation audit graduates.
        let cfg = Config {
            warmup_shares: 1,
            ..test_cfg()
        };
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
        assert_eq!(
            engine.reserve_probation("newbie", "192.0.2.1"),
            ProbationReservation::Reserved
        );
        assert_eq!(
            engine.reserve_probation("newbie", "192.0.2.2"),
            ProbationReservation::AlreadyPending
        );
        assert!(!engine.plan_regular_submit("newbie").probation);
        engine.enqueue_probation_audit(probation_share(1, "newbie", 3), "192.0.2.1");
        let deadline = Instant::now() + Duration::from_secs(2);
        while engine.plan_regular_submit("newbie").probation
            || engine
                .inner
                .probation
                .lock()
                .pending_addresses
                .contains("newbie")
        {
            assert!(Instant::now() < deadline, "probation audit should complete");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !engine.plan_regular_submit("newbie").probation,
            "a passing probation audit graduates the address"
        );
    }

    #[derive(Default)]
    struct InMemoryAuditStore {
        loaded: LoadedValidationState,
        pending_payout_audits: Mutex<Vec<PendingAuditShare>>,
        completed: Mutex<HashSet<i64>>,
    }

    impl InMemoryAuditStore {
        fn new(
            loaded: LoadedValidationState,
            pending_payout_audits: Vec<PendingAuditShare>,
        ) -> Self {
            Self {
                loaded,
                pending_payout_audits: Mutex::new(pending_payout_audits),
                completed: Mutex::new(HashSet::new()),
            }
        }
    }

    impl ValidationStateStore for InMemoryAuditStore {
        fn load_validation_state(
            &self,
            _state_cutoff: SystemTime,
            _provisional_cutoff: SystemTime,
            _accepted_window_cutoff: SystemTime,
            _now: SystemTime,
        ) -> Result<LoadedValidationState> {
            Ok(self.loaded.clone())
        }

        fn upsert_validation_state(&self, _state: &PersistedValidationAddressState) -> Result<()> {
            Ok(())
        }

        fn add_validation_provisional(
            &self,
            _address: &str,
            _share_id: Option<i64>,
            _created_at: SystemTime,
        ) -> Result<()> {
            Ok(())
        }

        fn clean_validation_state(
            &self,
            _state_cutoff: SystemTime,
            _provisional_cutoff: SystemTime,
            _now: SystemTime,
        ) -> Result<()> {
            Ok(())
        }

        fn latest_validation_clear_event_id(&self) -> Result<i64> {
            Ok(0)
        }

        fn load_validation_clear_events_since(
            &self,
            _cursor: i64,
        ) -> Result<Vec<ValidationClearEvent>> {
            Ok(Vec::new())
        }

        fn complete_validation_audit(&self, update: &ShareReplayUpdate) -> Result<bool> {
            Ok(self.completed.lock().insert(update.share_id))
        }

        fn load_recent_provisional_audit_shares(
            &self,
            _address: &str,
            _provisional_cutoff: SystemTime,
            _limit: usize,
        ) -> Result<Vec<PendingAuditShare>> {
            Ok(Vec::new())
        }

        fn load_pending_payout_audit_shares(
            &self,
            address: &str,
            _config: &Config,
            _now: SystemTime,
            limit: usize,
        ) -> Result<Vec<PendingAuditShare>> {
            let completed = self.completed.lock().clone();
            let pending = self.pending_payout_audits.lock();
            Ok(pending
                .iter()
                .filter(|share| share.miner == address && !completed.contains(&share.share_id))
                .take(limit)
                .cloned()
                .collect())
        }
    }

    fn wait_for(predicate: impl Fn() -> bool, timeout: Duration) {
        let started = Instant::now();
        while !predicate() && started.elapsed() < timeout {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn base_task() -> ValidationTask {
        ValidationTask {
            address: "addr1".to_string(),
            nonce: 1,
            difficulty: 1,
            header_base: vec![1, 2, 3],
            share_target: [0xFF; 32],
            network_target: [0x0F; 32],
            claimed_hash: Some([0x01; 32]),
            force_full_verify: false,
            candidate_claim: false,
            attributed: false,
            count_invalid_at_address: true,
        }
    }

    fn matching_task(nonce: u64) -> ValidationTask {
        let header_base = vec![1, 2, 3];
        let claimed_hash = DeterministicTestHasher
            .hash(&header_base, nonce)
            .expect("deterministic hash");
        ValidationTask {
            address: "addr1".to_string(),
            nonce,
            difficulty: 1,
            header_base,
            share_target: [0xFF; 32],
            network_target: [0x0F; 32],
            claimed_hash: Some(claimed_hash),
            force_full_verify: false,
            candidate_claim: false,
            attributed: false,
            count_invalid_at_address: true,
        }
    }

    #[test]
    fn invalid_sample_escalates_force_verify() {
        let cfg = test_cfg();
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut task = base_task();
        task.force_full_verify = true;
        task.claimed_hash = Some([0xAA; 32]);
        for _ in 0..INVALID_SAMPLE_COUNT_THRESHOLD {
            let result = engine.process_inline(task.clone());
            assert!(!result.accepted);
            assert!(result.suspected_fraud);
            assert_eq!(result.followup_action, ValidationFollowupAction::None);
        }

        task.force_full_verify = false;
        task.claimed_hash = Some([0x01; 32]);
        let result2 = engine.process_inline(task);
        assert!(
            result2.verified,
            "subsequent shares should be force-verified"
        );
    }

    #[test]
    fn invalid_sample_requires_count_threshold_before_force_verify() {
        let mut cfg = test_cfg();
        cfg.invalid_sample_min = 1;
        cfg.invalid_sample_threshold = 0.05;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        for nonce in 11..(11 + INVALID_SAMPLE_COUNT_THRESHOLD - 1) {
            let mut bad = matching_task(nonce);
            bad.force_full_verify = true;
            bad.share_target = [0x00; 32];
            let result = engine.process_inline(bad);
            assert_eq!(result.reject_reason, Some("low difficulty share"));
            assert!(!result.suspected_fraud);
        }

        let before_threshold = engine.process_inline(matching_task(13));
        assert!(
            !before_threshold.verified,
            "invalid samples below the count threshold should not force verified-only mode"
        );

        let mut third_bad = matching_task(16);
        third_bad.force_full_verify = true;
        third_bad.share_target = [0x00; 32];
        let third_result = engine.process_inline(third_bad);
        assert_eq!(third_result.reject_reason, Some("low difficulty share"));
        assert_eq!(third_result.followup_action, ValidationFollowupAction::None);

        let after_threshold = engine.process_inline(matching_task(17));
        assert!(
            after_threshold.verified,
            "repeated invalid samples should eventually switch the address into verified-only mode"
        );
    }

    #[test]
    fn forced_review_only_quarantines_after_review_window_expires() {
        let cfg = test_cfg();
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut first_bad = base_task();
        first_bad.force_full_verify = true;
        first_bad.claimed_hash = Some([0xAA; 32]);
        for _ in 0..INVALID_SAMPLE_COUNT_THRESHOLD {
            let first_result = engine.process_inline(first_bad.clone());
            assert_eq!(first_result.reject_reason, Some("invalid share proof"));
            assert_eq!(first_result.followup_action, ValidationFollowupAction::None);
        }

        {
            let mut state = engine.inner.state.lock();
            let entry = state
                .get_mut("addr1")
                .expect("validation state should exist");
            entry.forced_sampled_shares = INVALID_SAMPLE_COUNT_THRESHOLD;
            entry.forced_invalid_samples = INVALID_SAMPLE_COUNT_THRESHOLD;
            entry.forced_until = Some(SystemTime::now() - Duration::from_secs(1));
        }

        let mut second_bad = base_task();
        second_bad.force_full_verify = false;
        second_bad.claimed_hash = Some([0xBB; 32]);
        let second_result = engine.process_inline(second_bad);
        assert_eq!(
            second_result.followup_action,
            ValidationFollowupAction::Quarantine
        );
    }

    #[test]
    fn provisional_backlog_budget_forces_full_verify() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut seed = matching_task(90);
        seed.force_full_verify = true;
        let seeded = engine.process_inline(seed);
        assert!(seeded.accepted && seeded.verified);

        let mut task1 = matching_task(1);
        task1.difficulty = 5;
        let r1 = engine.process_inline(task1);
        assert!(r1.accepted);
        assert!(!r1.verified);

        let mut task2 = matching_task(2);
        task2.difficulty = 5;
        let r2 = engine.process_inline(task2);
        assert!(r2.accepted);
        assert!(!r2.verified);

        let r3 = engine.process_inline(matching_task(3));
        assert!(
            r3.verified,
            "recent provisional difficulty above the verified budget should force full verify"
        );
    }

    #[test]
    fn provisional_backlog_hold_clears_once_backlog_drains() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.provisional_share_delay = "50ms".to_string();
        cfg.payout_provisional_cap_multiplier = 0.0;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut seed = matching_task(90);
        seed.force_full_verify = true;
        let seeded = engine.process_inline(seed);
        assert!(seeded.accepted && seeded.verified);

        let mut task1 = matching_task(1);
        task1.difficulty = 5;
        let first = engine.process_inline(task1);
        let mut task2 = matching_task(2);
        task2.difficulty = 5;
        let second = engine.process_inline(task2);
        assert!(first.accepted && !first.verified);
        assert!(second.accepted && !second.verified);

        let pressured = engine.snapshot();
        assert_eq!(pressured.pending_provisional, 2);
        assert_eq!(pressured.forced_verify_addresses, 1);

        std::thread::sleep(Duration::from_millis(70));

        let recovered = engine.snapshot();
        assert_eq!(recovered.pending_provisional, 0);
        assert_eq!(recovered.forced_verify_addresses, 0);

        let after_drain = engine.process_inline(matching_task(3));
        assert!(
            !after_drain.verified,
            "backlog hold should clear once provisional pressure is gone"
        );
    }

    #[test]
    fn payout_coverage_hold_boosts_verification_until_ratio_recovers() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.provisional_share_delay = "50ms".to_string();
        cfg.payout_min_verified_shares = 1;
        cfg.payout_provisional_cap_multiplier = 1.0;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let first = engine.process_inline(matching_task(1));
        assert!(first.accepted && !first.verified);

        std::thread::sleep(Duration::from_millis(70));

        let second = engine.process_inline(matching_task(2));
        assert!(
            second.verified,
            "low recent verified ratio should temporarily force verification"
        );

        let third = engine.process_inline(matching_task(3));
        assert!(
            !third.verified,
            "coverage hold should clear once the recent verified ratio recovers"
        );
    }

    #[test]
    fn payout_coverage_hold_replays_pending_window_shares_and_clears() {
        let store = require_test_store!();
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.pplns_window_duration = "6h".to_string();
        cfg.provisional_share_delay = "0s".to_string();
        cfg.payout_min_verified_shares = 1;
        cfg.payout_provisional_cap_multiplier = 1.0;

        let address = format!("coverage-replay-{}", rand::random::<u64>());
        let base = SystemTime::now() - Duration::from_secs(120);
        for (job_id, nonce, offset) in [("cov-prov-a", 7u64, 0u64), ("cov-prov-b", 8u64, 1u64)] {
            store
                .add_share_with_replay(
                    ShareRecord {
                        job_id: job_id.to_string(),
                        miner: address.clone(),
                        worker: "wa".to_string(),
                        difficulty: 1,
                        nonce,
                        status: SHARE_STATUS_PROVISIONAL,
                        was_sampled: false,
                        block_hash: None,
                        claimed_hash: None,
                        reject_reason: None,
                        created_at: base + Duration::from_secs(offset),
                        solo: false,
                    },
                    Some(ShareReplayData {
                        job_id: job_id.to_string(),
                        header_base: vec![1, 2, 3, offset as u8],
                        network_target: [0xff; 32],
                        created_at: base + Duration::from_secs(offset),
                    }),
                )
                .expect("add replayable provisional share");
        }
        store
            .add_share(ShareRecord {
                job_id: "cov-verified".to_string(),
                miner: address.clone(),
                worker: "wa".to_string(),
                difficulty: 1,
                nonce: 9,
                status: SHARE_STATUS_VERIFIED,
                was_sampled: true,
                block_hash: None,
                claimed_hash: None,
                reject_reason: None,
                created_at: base + Duration::from_secs(2),
                solo: false,
            })
            .expect("add verified share");
        store
            .add_block(&DbBlock {
                height: 9001,
                hash: "cov-replay-block".to_string(),
                difficulty: 1,
                finder: address.clone(),
                finder_worker: "wa".to_string(),
                reward: 1_000,
                timestamp: base + Duration::from_secs(30),
                confirmed: false,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("add unconfirmed block");
        store
            .upsert_validation_state(&PersistedValidationAddressState {
                last_invalid_sample_at: None,
                address: address.clone(),
                total_shares: 3,
                sampled_shares: 1,
                invalid_samples: 0,
                risk_sampled_shares: 1,
                risk_invalid_samples: 0,
                forced_started_at: None,
                forced_until: Some(SystemTime::now() + Duration::from_secs(60)),
                forced_sampled_shares: 0,
                forced_invalid_samples: 0,
                resume_forced_at: None,
                hold_cause: Some(ValidationHoldCause::PayoutCoverage),
                last_seen_at: SystemTime::now(),
            })
            .expect("seed validation hold");

        let engine = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );
        engine.inner.maintenance_tick();
        wait_for(
            || engine.snapshot().audit_verified >= 1,
            Duration::from_secs(5),
        );

        let replayed = store
            .get_recent_shares(10)
            .expect("recent shares after replay")
            .into_iter()
            .filter(|share| share.miner == address && share.job_id.starts_with("cov-prov"))
            .collect::<Vec<_>>();
        assert_eq!(replayed.len(), 2);
        // One replay closes the coverage deficit (2 verified out of 3).
        // The scheduler should leave the other provisional share untouched.
        assert_eq!(
            replayed
                .iter()
                .filter(|share| share.status == SHARE_STATUS_VERIFIED && share.was_sampled)
                .count(),
            1
        );
        assert_eq!(
            replayed
                .iter()
                .filter(|share| share.status == SHARE_STATUS_PROVISIONAL && !share.was_sampled)
                .count(),
            1
        );

        let mut next = matching_task(10);
        next.address = address;
        let result = engine.process_inline(next);
        assert!(
            !result.verified,
            "replayed verified weight should clear the payout coverage hold"
        );
    }

    #[test]
    fn provisional_backlog_hold_replays_existing_pending_window_shares() {
        let store = require_test_store!();
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.pplns_window_duration = "6h".to_string();
        cfg.provisional_share_delay = "50ms".to_string();
        cfg.payout_min_verified_shares = 1;
        cfg.payout_provisional_cap_multiplier = 1.0;

        let address = format!("backlog-replay-{}", rand::random::<u64>());
        let now = SystemTime::now();
        let old_share_time = now - Duration::from_millis(200);
        store
            .add_share_with_replay(
                ShareRecord {
                    job_id: "backlog-prov".to_string(),
                    miner: address.clone(),
                    worker: "wa".to_string(),
                    difficulty: 1,
                    nonce: 11,
                    status: SHARE_STATUS_PROVISIONAL,
                    was_sampled: false,
                    block_hash: None,
                    claimed_hash: None,
                    reject_reason: None,
                    created_at: old_share_time,
                    solo: false,
                },
                Some(ShareReplayData {
                    job_id: "backlog-prov".to_string(),
                    header_base: vec![9, 8, 7, 6],
                    network_target: [0xff; 32],
                    created_at: old_share_time,
                }),
            )
            .expect("add backlog replay share");
        store
            .add_block(&DbBlock {
                height: 9002,
                hash: "backlog-replay-block".to_string(),
                difficulty: 1,
                finder: address.clone(),
                finder_worker: "wa".to_string(),
                reward: 1_000,
                timestamp: now - Duration::from_millis(100),
                confirmed: false,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("add backlog block");
        store
            .add_validation_provisional(&address, None, now - Duration::from_millis(10))
            .expect("seed provisional a");
        store
            .add_validation_provisional(&address, None, now - Duration::from_millis(20))
            .expect("seed provisional b");
        store
            .upsert_validation_state(&PersistedValidationAddressState {
                last_invalid_sample_at: None,
                address: address.clone(),
                total_shares: 3,
                sampled_shares: 0,
                invalid_samples: 0,
                risk_sampled_shares: 0,
                risk_invalid_samples: 0,
                forced_started_at: None,
                forced_until: Some(SystemTime::now() + Duration::from_secs(60)),
                forced_sampled_shares: 0,
                forced_invalid_samples: 0,
                resume_forced_at: None,
                hold_cause: Some(ValidationHoldCause::ProvisionalBacklog),
                last_seen_at: SystemTime::now(),
            })
            .expect("seed backlog hold");

        let engine = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );
        engine.inner.maintenance_tick();
        wait_for(
            || engine.snapshot().audit_verified >= 1,
            Duration::from_secs(5),
        );

        let replayed = store
            .get_recent_shares(10)
            .expect("recent shares after backlog replay")
            .into_iter()
            .find(|share| share.job_id == "backlog-prov")
            .expect("backlog replay share");
        assert_eq!(replayed.status, SHARE_STATUS_VERIFIED);
        assert!(replayed.was_sampled);
    }

    #[test]
    fn low_coverage_address_without_active_hold_replays_pending_window_shares() {
        let store = require_test_store!();
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.pplns_window_duration = "6h".to_string();
        cfg.provisional_share_delay = "0s".to_string();
        cfg.payout_min_verified_shares = 1;
        cfg.payout_provisional_cap_multiplier = 1.0;

        let address = format!("passive-coverage-{}", rand::random::<u64>());
        let base = SystemTime::now() - Duration::from_secs(120);

        store
            .add_share(ShareRecord {
                job_id: "passive-verified".to_string(),
                miner: address.clone(),
                worker: "wa".to_string(),
                difficulty: 1,
                nonce: 41,
                status: SHARE_STATUS_VERIFIED,
                was_sampled: true,
                block_hash: None,
                claimed_hash: None,
                reject_reason: None,
                created_at: base,
                solo: false,
            })
            .expect("add verified share");
        for (job_id, nonce, offset) in [
            ("passive-prov-a", 42u64, 1u64),
            ("passive-prov-b", 43u64, 2u64),
        ] {
            store
                .add_share_with_replay(
                    ShareRecord {
                        job_id: job_id.to_string(),
                        miner: address.clone(),
                        worker: "wa".to_string(),
                        difficulty: 1,
                        nonce,
                        status: SHARE_STATUS_PROVISIONAL,
                        was_sampled: false,
                        block_hash: None,
                        claimed_hash: None,
                        reject_reason: None,
                        created_at: base + Duration::from_secs(offset),
                        solo: false,
                    },
                    Some(ShareReplayData {
                        job_id: job_id.to_string(),
                        header_base: vec![4, 3, 2, offset as u8],
                        network_target: [0xff; 32],
                        created_at: base + Duration::from_secs(offset),
                    }),
                )
                .expect("add replayable low-coverage share");
        }
        store
            .add_block(&DbBlock {
                height: 9003,
                hash: "passive-coverage-block".to_string(),
                difficulty: 1,
                finder: address.clone(),
                finder_worker: "wa".to_string(),
                reward: 1_000,
                timestamp: base + Duration::from_secs(30),
                confirmed: false,
                orphaned: false,
                paid_out: false,
                effort_pct: None,
                solo: false,
            })
            .expect("add passive coverage block");
        store
            .upsert_validation_state(&PersistedValidationAddressState {
                last_invalid_sample_at: None,
                address: address.clone(),
                total_shares: 3,
                sampled_shares: 1,
                invalid_samples: 0,
                risk_sampled_shares: 1,
                risk_invalid_samples: 0,
                forced_started_at: None,
                forced_until: None,
                forced_sampled_shares: 0,
                forced_invalid_samples: 0,
                resume_forced_at: None,
                hold_cause: None,
                last_seen_at: SystemTime::now(),
            })
            .expect("seed passive validation state");

        let engine = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );
        engine.inner.maintenance_tick();
        wait_for(
            || engine.snapshot().audit_verified >= 1,
            Duration::from_secs(5),
        );

        let replayed = store
            .get_recent_shares(10)
            .expect("recent shares after passive replay")
            .into_iter()
            .filter(|share| share.miner == address && share.job_id.starts_with("passive-prov"))
            .collect::<Vec<_>>();
        assert_eq!(replayed.len(), 2);
        // One replay closes the coverage deficit (2 verified out of 3).
        // The scheduler should leave the other provisional share untouched.
        assert_eq!(
            replayed
                .iter()
                .filter(|share| share.status == SHARE_STATUS_VERIFIED && share.was_sampled)
                .count(),
            1
        );
        assert_eq!(
            replayed
                .iter()
                .filter(|share| share.status == SHARE_STATUS_PROVISIONAL && !share.was_sampled)
                .count(),
            1
        );

        let mut next = matching_task(44);
        next.address = address;
        let result = engine.process_inline(next);
        assert!(
            !result.verified,
            "replay should recover coverage without leaving the address in forced verification"
        );
    }

    #[test]
    fn background_audit_scheduler_drip_feeds_small_batches() {
        let mut cfg = test_cfg();
        cfg.audit_verifiers = 1;
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.provisional_share_delay = "0s".to_string();
        cfg.pplns_window_duration = "6h".to_string();
        cfg.payout_min_verified_shares = 1;
        cfg.payout_provisional_cap_multiplier = 1.0;

        let address = "audit-drip-feed".to_string();
        let base = SystemTime::now() - Duration::from_secs(120);
        let hasher = DeterministicTestHasher;
        let mut accepted_window = vec![PersistedValidationAcceptedShare {
            address: address.clone(),
            share_id: 1,
            created_at: base,
            difficulty: 1,
            verified: true,
        }];
        let mut pending_audits = Vec::new();

        for offset in 0..8u64 {
            let share_id = 100 + offset as i64;
            let nonce = 50 + offset;
            let header_base = vec![9, 8, 7, offset as u8];
            let created_at = base + Duration::from_secs(offset + 1);
            let claimed_hash = hasher.hash(&header_base, nonce).expect("hash");
            accepted_window.push(PersistedValidationAcceptedShare {
                address: address.clone(),
                share_id,
                created_at,
                difficulty: 1,
                verified: false,
            });
            pending_audits.push(PendingAuditShare {
                share_id,
                job_id: format!("audit-drip-{offset}"),
                miner: address.clone(),
                worker: "wa".to_string(),
                difficulty: 1,
                nonce,
                claimed_hash: Some(claimed_hash),
                header_base,
                network_target: [0xff; 32],
                created_at,
            });
        }

        let store = Arc::new(InMemoryAuditStore::new(
            LoadedValidationState {
                states: vec![PersistedValidationAddressState {
                    last_invalid_sample_at: None,
                    address: address.clone(),
                    total_shares: accepted_window.len() as u64,
                    sampled_shares: 1,
                    invalid_samples: 0,
                    risk_sampled_shares: 1,
                    risk_invalid_samples: 0,
                    forced_started_at: None,
                    forced_until: None,
                    forced_sampled_shares: 0,
                    forced_invalid_samples: 0,
                    resume_forced_at: None,
                    hold_cause: None,
                    last_seen_at: SystemTime::now(),
                }],
                provisionals: Vec::new(),
                accepted_window,
            },
            pending_audits,
        ));

        let engine = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );

        engine.inner.maintenance_tick();
        wait_for(
            || engine.snapshot().audit_enqueued >= 2,
            Duration::from_secs(1),
        );
        assert_eq!(
            engine.snapshot().audit_enqueued,
            2,
            "one maintenance pass should only enqueue a bounded drip-feed batch"
        );

        std::thread::sleep(VALIDATION_AUDIT_SCHED_INTERVAL + Duration::from_millis(100));
        engine.inner.maintenance_tick();
        wait_for(
            || engine.snapshot().audit_enqueued >= 4,
            Duration::from_secs(1),
        );
        let second_pass = engine.snapshot().audit_enqueued;
        assert!(
            (4..8).contains(&second_pass),
            "later maintenance passes should continue draining the backlog in bounded batches, got {second_pass}"
        );
    }

    #[test]
    fn full_mode_always_verifies() {
        let mut cfg = test_cfg();
        cfg.validation_mode = "full".to_string();
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut task = base_task();
        task.claimed_hash = None;
        task.share_target = difficulty_to_target(1);

        let result = engine.process_inline(task);
        assert!(result.verified);
    }

    #[test]
    fn missing_claimed_hash_rejected_when_not_full_verified() {
        let cfg = test_cfg();
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut task = base_task();
        task.claimed_hash = None;

        let result = engine.process_inline(task);
        assert!(!result.accepted);
        assert_eq!(result.reject_reason, Some("claimed hash required"));
    }

    #[test]
    fn queue_submit_returns_none_when_full() {
        let mut cfg = test_cfg();
        cfg.regular_validation_queue = 1;
        cfg.regular_verifiers = 1;

        struct SlowHasher;
        impl PowHasher for SlowHasher {
            fn hash(&self, _header_base: &[u8], _nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(150));
                Ok([0x01; 32])
            }
        }

        let engine = ValidationEngine::new(cfg, Arc::new(SlowHasher));
        let mut task = base_task();
        task.force_full_verify = true;
        task.claimed_hash = Some([0x01; 32]);

        let r1 = engine.submit(task.clone(), false);
        assert!(r1.is_some());
        let started = Instant::now();
        while engine.snapshot().in_flight == 0 && started.elapsed() < Duration::from_secs(1) {
            std::thread::sleep(Duration::from_millis(5));
        }

        let r2 = engine.submit(task.clone(), false);
        assert!(
            r2.is_some(),
            "second submit should occupy the bounded queue"
        );
        let r3 = engine.submit(task.clone(), false);
        assert!(r3.is_none(), "third submit should fail when queue is full");
    }

    #[test]
    fn candidate_queue_is_prioritized_after_current_task() {
        let mut cfg = test_cfg();
        cfg.validation_mode = "full".to_string();

        struct SleepyHasher;
        impl PowHasher for SleepyHasher {
            fn hash(&self, _header_base: &[u8], nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(60));
                let mut out = [0u8; 32];
                out[31] = nonce as u8;
                Ok(out)
            }
        }

        let engine = ValidationEngine::new(cfg, Arc::new(SleepyHasher));

        let mut regular1 = base_task();
        regular1.nonce = 1;
        regular1.claimed_hash = Some([0u8; 32]);
        regular1.force_full_verify = true;

        let mut regular2 = base_task();
        regular2.nonce = 2;
        regular2.claimed_hash = Some([0u8; 32]);
        regular2.force_full_verify = true;

        let mut candidate = base_task();
        candidate.nonce = 3;
        candidate.claimed_hash = Some([0u8; 32]);
        candidate.force_full_verify = true;

        let rx1 = engine.submit(regular1, false).expect("queue regular1");
        let rx2 = engine.submit(regular2, false).expect("queue regular2");
        std::thread::sleep(Duration::from_millis(5));
        let rxc = engine.submit(candidate, true).expect("queue candidate");

        let first = rx1
            .recv_timeout(Duration::from_secs(1))
            .expect("first result");
        assert_eq!(first.nonce, 1);

        let second_candidate = rxc
            .recv_timeout(Duration::from_secs(1))
            .expect("candidate should complete second");
        assert_eq!(second_candidate.nonce, 3);

        let third = rx2
            .recv_timeout(Duration::from_secs(1))
            .expect("third result");
        assert_eq!(third.nonce, 2);
    }

    #[test]
    fn dropped_timed_out_invalid_sample_does_not_force_review() {
        struct SlowDeterministicHasher;
        impl PowHasher for SlowDeterministicHasher {
            fn hash(&self, header_base: &[u8], nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(80));
                DeterministicTestHasher.hash(header_base, nonce)
            }
        }

        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.invalid_sample_min = 1;
        cfg.invalid_sample_threshold = 0.01;
        cfg.regular_verifiers = 1;
        let engine = ValidationEngine::new(cfg, Arc::new(SlowDeterministicHasher));

        let mut timed_out = matching_task(1);
        timed_out.force_full_verify = true;
        timed_out.claimed_hash = Some([0xAA; 32]);
        let rx = engine
            .submit(timed_out, false)
            .expect("timed-out share should enqueue");
        assert!(
            matches!(
                rx.recv_timeout(Duration::from_millis(10)),
                Err(flume::RecvTimeoutError::Timeout)
            ),
            "share should still be waiting when the caller gives up"
        );
        drop(rx);
        std::thread::sleep(Duration::from_millis(120));

        let next = engine.process_inline(matching_task(2));
        assert!(
            !next.verified,
            "dropped timeout should not leave the address in forced validation"
        );

        let snapshot = engine.snapshot();
        assert_eq!(snapshot.tracked_addresses, 1);
        assert_eq!(snapshot.total_shares, 1);
        assert_eq!(snapshot.sampled_shares, 0);
        assert_eq!(snapshot.invalid_samples, 0);
    }

    #[test]
    fn dropped_timed_out_provisional_share_does_not_build_force_verify_pressure() {
        struct SlowDeterministicHasher;
        impl PowHasher for SlowDeterministicHasher {
            fn hash(&self, header_base: &[u8], nonce: u64) -> anyhow::Result<[u8; 32]> {
                std::thread::sleep(Duration::from_millis(80));
                DeterministicTestHasher.hash(header_base, nonce)
            }
        }

        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 0;
        cfg.min_sample_every = 0;
        cfg.regular_verifiers = 1;
        cfg.regular_validation_queue = 2;
        let engine = ValidationEngine::new(cfg, Arc::new(SlowDeterministicHasher));

        let mut blocker = matching_task(100);
        blocker.force_full_verify = true;
        let blocker_rx = engine
            .submit(blocker, false)
            .expect("blocking share should enqueue");

        let rx = engine
            .submit(matching_task(1), false)
            .expect("timed-out provisional share should enqueue");
        assert!(
            matches!(
                rx.recv_timeout(Duration::from_millis(10)),
                Err(flume::RecvTimeoutError::Timeout)
            ),
            "share should still be waiting when the caller gives up"
        );
        drop(rx);
        let _ = blocker_rx.recv_timeout(Duration::from_secs(1));
        std::thread::sleep(Duration::from_millis(120));

        let next = engine.process_inline(matching_task(2));
        assert!(
            !next.verified,
            "dropped timeout should not count toward provisional pressure"
        );

        let snapshot = engine.snapshot();
        assert_eq!(snapshot.pending_provisional, 1);
    }

    #[test]
    fn snapshot_tracks_state() {
        let cfg = test_cfg();
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let mut task = base_task();
        task.claimed_hash = Some([0x01; 32]);
        let _ = engine.process_inline(task);

        let snapshot = engine.snapshot();
        assert_eq!(snapshot.tracked_addresses, 1);
        assert_eq!(snapshot.total_shares, 1);
    }

    #[test]
    fn hash_failure_rejects_share() {
        struct FailingHasher;
        impl PowHasher for FailingHasher {
            fn hash(&self, _header_base: &[u8], _nonce: u64) -> anyhow::Result<[u8; 32]> {
                Err(anyhow::anyhow!("hash failed"))
            }
        }

        let mut cfg = test_cfg();
        cfg.validation_mode = "full".to_string();
        cfg.invalid_sample_min = 10;
        let engine = ValidationEngine::new(cfg, Arc::new(FailingHasher));

        let mut task = base_task();
        task.force_full_verify = true;
        task.claimed_hash = Some([0x01; 32]);

        let result = engine.process_inline(task);
        assert!(!result.accepted);
        assert_eq!(result.reject_reason, Some("hash computation failed"));
    }

    #[test]
    fn warmup_shares_force_full_verification() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 3;
        cfg.min_sample_every = 0;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let r1 = engine.process_inline(matching_task(1));
        let r2 = engine.process_inline(matching_task(2));
        let r3 = engine.process_inline(matching_task(3));
        let r4 = engine.process_inline(matching_task(4));

        assert!(r1.verified);
        assert!(r2.verified);
        assert!(r3.verified);
        assert!(!r4.verified);
    }

    #[test]
    fn min_sample_every_forces_periodic_full_verification() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 0.0;
        cfg.warmup_shares = 1;
        cfg.min_sample_every = 3;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));

        let r1 = engine.process_inline(matching_task(1));
        let r2 = engine.process_inline(matching_task(2));
        let r3 = engine.process_inline(matching_task(3));
        let r4 = engine.process_inline(matching_task(4));
        let r5 = engine.process_inline(matching_task(5));
        let r6 = engine.process_inline(matching_task(6));

        assert!(r1.verified);
        assert!(!r2.verified);
        assert!(r3.verified);
        assert!(!r4.verified);
        assert!(!r5.verified);
        assert!(r6.verified);
    }

    #[test]
    fn provisional_validation_state_survives_restart() {
        let mut cfg = test_cfg();
        // Assert persisted pressure deterministically, independently of sampling.
        cfg.hold_audit_rate = 1.0;
        let store = require_test_store!();
        let engine = ValidationEngine::new_with_state_store(
            cfg.clone(),
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );

        let created_at = SystemTime::now();
        let address = "restart-provisional";
        let share_id = store
            .add_share_with_replay_and_id(
                ShareRecord {
                    job_id: "restart-job".to_string(),
                    miner: address.to_string(),
                    worker: "rig".to_string(),
                    difficulty: 7,
                    nonce: 1,
                    status: SHARE_STATUS_PROVISIONAL,
                    was_sampled: false,
                    block_hash: None,
                    claimed_hash: None,
                    reject_reason: None,
                    created_at,
                    solo: false,
                },
                None,
            )
            .expect("persist accepted share");
        let plan = engine.plan_regular_submit(address);
        engine.record_hot_accept(address, share_id, 7, created_at, None, plan);
        assert!(engine.plan_regular_submit(address).enqueue_audit);
        drop(engine);

        let restarted = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );
        {
            let state = restarted.inner.state.lock();
            let restored = state.get(address).expect("restored address state");
            assert_eq!(restored.total_shares, 1);
            assert_eq!(restored.provisional_at.len(), 1);
            assert_eq!(restored.provisional_at[0].share_id, Some(share_id));
            assert_eq!(restored.accepted_window.len(), 1);
            let restored_share = restored.accepted_window.front().expect("restored share");
            assert_eq!(restored_share.share_id, share_id);
            assert_eq!(restored_share.difficulty, 7);
            assert!(!restored_share.verified);
        }
        let after_restart = restarted.plan_regular_submit(address);
        assert!(
            after_restart.enqueue_audit,
            "persisted provisional pressure must request an audit"
        );
        assert!(!after_restart.sync_full_verify);
        assert_eq!(
            after_restart.audit_source,
            Some(ValidationAuditSource::ProvisionalBacklog)
        );
    }

    #[test]
    fn external_clear_event_resets_live_forced_state() {
        let cfg = test_cfg();
        let store = require_test_store!();
        let address = format!("validation-clear-{}", rand::random::<u64>());
        store
            .upsert_validation_state(&PersistedValidationAddressState {
                last_invalid_sample_at: None,
                address: address.clone(),
                total_shares: 12,
                sampled_shares: 3,
                invalid_samples: 1,
                risk_sampled_shares: 3,
                risk_invalid_samples: 1,
                forced_started_at: Some(SystemTime::now()),
                forced_until: Some(SystemTime::now() + Duration::from_secs(60)),
                forced_sampled_shares: 1,
                forced_invalid_samples: 0,
                resume_forced_at: None,
                hold_cause: Some(ValidationHoldCause::InvalidSamples),
                last_seen_at: SystemTime::now(),
            })
            .expect("seed forced validation state");

        let engine = ValidationEngine::new_with_state_store(
            cfg,
            Arc::new(DeterministicTestHasher),
            Arc::clone(&store) as Arc<dyn ValidationStateStore>,
        );

        let mut before_clear = matching_task(1);
        before_clear.address = address.clone();
        let before = engine.process_inline(before_clear);
        assert!(
            before.verified,
            "seeded forced state should force verification"
        );

        store
            .clear_address_risk_history(&address)
            .expect("clear validation history");

        let mut after_clear = matching_task(2);
        after_clear.address = address.clone();
        let after = engine.process_inline(after_clear);
        assert!(
            !after.verified,
            "external clear should remove live forced validation state"
        );
        assert!(
            store
                .validation_forced_until(&address)
                .expect("read validation row")
                .is_none(),
            "cleared address should not retain a forced-until timestamp"
        );
    }

    #[test]
    fn submit_queue_pressure_triggers_overload_mode() {
        let mut cfg = test_cfg();
        cfg.sample_rate = 1.0;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
        let submit_queue = Arc::new(QueueTracker::new(32));
        engine.attach_submit_regular_queue(Arc::clone(&submit_queue));
        submit_queue.push(Instant::now() - Duration::from_secs(11));

        let snapshot = engine.snapshot();
        assert_eq!(snapshot.overload_mode, OverloadMode::Emergency);
        assert_eq!(snapshot.effective_sample_rate, 0.0);

        let result = engine.process_inline(matching_task(1));
        assert!(
            !result.verified,
            "submit backlog emergency should suppress discretionary full verification"
        );
    }

    #[test]
    fn fresh_submit_burst_does_not_trigger_overload_mode() {
        let mut cfg = test_cfg();
        cfg.regular_submit_queue = 8;
        let engine = ValidationEngine::new(cfg, Arc::new(DeterministicTestHasher));
        let submit_queue = Arc::new(QueueTracker::new(32));
        engine.attach_submit_regular_queue(Arc::clone(&submit_queue));
        let now = Instant::now();
        let ids: Vec<u64> = (0..8)
            .map(|_| submit_queue.push(now - Duration::from_millis(300)))
            .collect();
        assert_eq!(
            engine.snapshot().overload_mode,
            OverloadMode::Normal,
            "a full submit queue the workers are draining is not overload"
        );

        for id in ids {
            submit_queue.remove(id);
        }
        for _ in 0..5 {
            submit_queue.push(now - OVERLOAD_SUBMIT_DEPTH_MIN_AGE);
        }
        assert_eq!(
            engine.snapshot().overload_mode,
            OverloadMode::Shed,
            "a deep submit backlog that has waited counts toward overload"
        );
    }

    #[test]
    fn overload_mode_can_downgrade_from_emergency_to_shed() {
        let engine = ValidationEngine::new(test_cfg(), Arc::new(DeterministicTestHasher));
        let submit_queue = Arc::new(QueueTracker::new(32));
        engine.attach_submit_regular_queue(Arc::clone(&submit_queue));

        let emergency_id = submit_queue.push(Instant::now() - Duration::from_secs(11));
        assert_eq!(engine.snapshot().overload_mode, OverloadMode::Emergency);

        submit_queue.remove(emergency_id);
        submit_queue.push(Instant::now() - Duration::from_secs(5));

        let snapshot = engine.snapshot();
        assert_eq!(
            snapshot.overload_mode,
            OverloadMode::Shed,
            "overload mode should downgrade once the queue is no longer at the emergency threshold"
        );
    }
}
