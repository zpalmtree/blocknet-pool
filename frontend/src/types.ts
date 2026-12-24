export type Route =
  | "wallet"
  | "alerts"
  | "dashboard"
  | "start"
  | "info"
  | "news"
  | "checkpoints"
  | "luck"
  | "blocks"
  | "payouts"
  | "stats"
  | "admin"
  | "not-found";
export type AdminTab =
  | "miners"
  | "holds"
  | "balances"
  | "shares"
  | "rewards"
  | "recovery"
  | "logs";
export type Range = "1h" | "24h" | "7d" | "30d";

export type UnixLike =
  | number
  | string
  | { secs_since_epoch?: number; nanos_since_epoch?: number }
  | null
  | undefined;

export interface StatsResponse {
  pool: {
    miners: number;
    hashrate: number;
    raw_hashrate?: number;
    effective_hashrate?: number | null;
    block_yield_efficiency_pct?: number | null;
    block_yield_sample_size?: number;
    blocks_found: number;
    orphaned_blocks: number;
    orphan_rate_pct: number;
    orphan_rate_30d_pct?: number;
    paid_to_miners_total: number;
  };
  chain: {
    current_job_height: number | null;
    network_hashrate: number | null;
  };
}

export interface InfoResponse {
  hosted_wallet_enabled?: boolean;
  pool_name: string;
  pool_url: string;
  stratum_port: number;
  pool_fee_pct: number;
  min_payout_amount: number;
  payout_memos_enabled?: boolean;
  memo_min_payout_amount?: number;
  shared_exchange_addresses?: { address: string; name: string }[];
  blocks_before_payout: number;
  pplns_window_duration: string;
  pplns_window_seconds?: number;
  payout_interval_seconds?: number;
  latest_miner_version?: string;
}

export interface CheckpointsResponse {
  available: boolean;
  url: string;
  entries: number;
  latest_height: number | null;
  latest_hash: string | null;
  bytes: number | null;
  sha256: string | null;
  updated_at: UnixLike;
}

export interface BlockItem {
  height: number;
  hash: string;
  reward: number;
  confirmed: boolean;
  orphaned: boolean;
  solo?: boolean;
  timestamp: UnixLike;
  effort_pct: number | null;
  duration_seconds: number | null;
}

export interface PayoutItem {
  total_amount: number;
  total_fee: number;
  recipient_count: number;
  tx_hashes: string[];
  timestamp: UnixLike;
  confirmed: boolean;
}

export interface PagedResponse<T> {
  items: T[];
  total: number;
}

export type WorkerVersionStatus = 'current' | 'outdated' | 'unknown';

interface MinerWorker {
  worker: string;
  hashrate: number;
  accepted: number;
  rejected: number;
  last_share_at: UnixLike;
  miner_version: string | null;
  backend: string | null;
  version_status: WorkerVersionStatus;
  solo?: boolean;
}

interface MinerShare {
  job_id: string;
  worker: string;
  difficulty: number;
  status: string;
  created_at: UnixLike;
}

interface MinerPendingBlockEstimate {
  height: number;
  hash: string;
  solo?: boolean;
  estimated_credit: number;
  credit_withheld: boolean;
  validation_state: string;
  validation_detail: string;
  confirmations_remaining: number;
  timestamp: UnixLike;
}

export interface MinerPendingEstimate {
  estimated_pending: number;
  /** Sent only with `include_pending_blocks=true`. */
  blocks?: MinerPendingBlockEstimate[];
}

interface MinerPayout {
  amount: number;
  fee: number;
  tx_hash: string;
  timestamp: UnixLike;
  confirmed: boolean;
}

interface MinerVerificationHold {
  mode: 'verified_only' | 'quarantined';
  reason: string | null;
  started_at: UnixLike;
  verified_only_until: UnixLike;
  quarantined_until: UnixLike;
  validation_hold_cause: 'invalid_samples' | 'provisional_backlog' | 'payout_coverage' | null;
  validation_pending_provisional: number | null;
}

interface MinerBalanceDetails {
  pending_confirmed: number;
  pending_queued: number;
  paid: number;
}

export interface MinerBalancePayload {
  min_payout_amount?: number;
  address: string;
  balance: MinerBalanceDetails;
  pending_estimate: MinerPendingEstimate;
}

export interface ActiveVerificationHold {
  address: string;
  strikes: number;
  last_reason: string | null;
  reason: string | null;
  last_event_at: UnixLike;
  quarantined_until: UnixLike;
  force_verify_until: UnixLike;
  validation_forced_until: UnixLike;
  validation_hold_cause: 'invalid_samples' | 'provisional_backlog' | 'payout_coverage' | null;
  validation_pending_provisional: number;
  validation_recent_verified_difficulty: number;
  validation_recent_provisional_difficulty: number;
}

export interface MinerResponse {
  /** The owner keeps stats private and this browser has not unlocked them; other fields are empty. */
  private_stats?: boolean;
  hashrate: number;
  solo_hashrate?: number;
  mining_since: UnixLike;
  workers: MinerWorker[];
  shares: MinerShare[];
  blocks_found: number;
  payouts: MinerPayout[];
  verification_hold: MinerVerificationHold | null;
  total_accepted: number;
  total_rejected: number;
  latest_miner_version: string;
  /** Present for exchange memo accounts; never carries the memo. */
  payout_account?: { exchange: string | null };
  /** Present when many of the account's rigs connect directly rather than through a farm proxy. */
  farm_proxy_hint?: { direct_connections: number };
}

export interface AdminPayoutAccount {
  account: string;
  address: string;
  exchange: string | null;
}

export interface MinerListItem {
  address: string;
  worker_count: number;
  hashrate: number;
  shares_accepted: number;
  shares_rejected: number;
  blocks_found: number;
  last_share_at: UnixLike;
}

export interface AdminBalanceItem {
  address: string;
  clean_payable: number;
  queued_payout: number;
  orphan_backed: number;
  pending: number;
  paid: number;
}

interface RewardWindowSummary {
  label: string;
  share_count: number;
  participant_count: number;
}

interface BlockRewardBlock {
  height: number;
  reward: number;
  timestamp: UnixLike;
  orphaned: boolean;
  paid_out: boolean;
}

interface BlockRewardParticipant {
  address: string;
  finder: boolean;
  risky: boolean;
  verified_shares: number;
  verified_difficulty: number;
  provisional_shares_eligible: number;
  provisional_difficulty_eligible: number;
  preview_weight: number;
  preview_share_pct: number;
  preview_credit: number;
  preview_status: string;
  payout_weight: number;
  payout_share_pct: number;
  payout_credit: number;
  payout_status: string;
  actual_credit: number | null;
  delta_vs_payout: number | null;
}

export interface BlockRewardBreakdownResponse {
  block: BlockRewardBlock;
  share_window: RewardWindowSummary;
  fee_amount: number;
  distributable_reward: number;
  preview_total_weight: number;
  payout_total_weight: number;
  actual_credit_total: number;
  actual_fee_amount: number | null;
  participants: BlockRewardParticipant[];
}

interface ValidationSummary {
  in_flight: number;
  candidate_queue_depth: number;
  regular_queue_depth: number;
  audit_queue_depth: number;
  candidate_oldest_age_millis: number | null;
  regular_oldest_age_millis: number | null;
  audit_oldest_age_millis: number | null;
  candidate_wait: PercentileSummary;
  regular_wait: PercentileSummary;
  audit_wait: PercentileSummary;
  validation_duration: PercentileSummary;
  audit_duration: PercentileSummary;
  sampled_shares: number;
  fraud_detections: number;
  candidate_false_claims: number;
  hot_accepts: number;
  sync_full_verifies: number;
  audit_enqueued: number;
  audit_verified: number;
  audit_rejected: number;
  audit_deferred: number;
  overload_mode: OverloadMode;
  effective_sample_rate: number;
}

export interface HealthResponse {
  pool_activity: {
    connected_miners: number;
    estimated_hashrate: number;
  };
  active_verification_holds: ActiveVerificationHold[];
}

export interface AdminBalanceOverviewResponse {
  wallet: {
    spendable: number;
    pending: number;
    total: number;
  };
  payouts: {
    clean_unpaid_count: number;
    queued_count: number;
    queued_amount: number;
    next_sweep_at: UnixLike;
  };
  ledger: {
    miner_paid_total: number;
    miner_unpaid_total: number;
    miner_clean_unpaid_total: number;
    miner_orphan_backed_unpaid_total: number;
    miner_balance_source_drift_total: number;
    net_block_reward_total: number;
    pool_fee_total: number;
    pool_fee_clean_unpaid_total: number;
    pool_fee_orphan_backed_unpaid_total: number;
    pool_fee_balance_source_drift_total: number;
    pool_fee_balance_total: number;
  };
}

interface PercentileSummary {
  p95_millis: number | null;
}

type OverloadMode = 'normal' | 'shed' | 'emergency';

interface AdminSubmitSummary {
  candidate_queue_depth: number;
  regular_queue_depth: number;
  candidate_oldest_age_millis: number | null;
  regular_oldest_age_millis: number | null;
  candidate_wait: PercentileSummary;
  regular_wait: PercentileSummary;
}

export interface AdminShareDiagnosticsWindow {
  label: string;
  accepted: number;
  rejected: number;
  by_reason: RejectionReasonCount[];
}

export interface AdminShareDiagnosticsResponse {
  windows: AdminShareDiagnosticsWindow[];
  submit: AdminSubmitSummary;
  validation: ValidationSummary;
}

export type RecoveryInstanceId = "primary" | "standby";
type RecoveryInstanceState =
  | "stopped"
  | "starting"
  | "syncing"
  | "ready"
  | "degraded"
  | "failed";
type RecoveryOperationState =
  | "running"
  | "succeeded"
  | "failed";
export type RecoveryOperationKind =
  | "pause_payouts"
  | "resume_payouts"
  | "start_standby_sync"
  | "rebuild_standby_wallet"
  | "cutover"
  | "purge_inactive_daemon";

interface RecoveryWalletStatus {
  loaded: boolean;
  address: string | null;
  synced_height: number | null;
  chain_height: number | null;
  outputs_total: number | null;
  outputs_unspent: number | null;
  outputs_pending: number | null;
  spendable: number | null;
  pending_unconfirmed: number | null;
  pending_unconfirmed_eta: number | null;
}

export interface RecoveryInstanceStatus {
  instance: RecoveryInstanceId;
  service: string;
  api: string;
  wallet_path: string;
  data_dir: string;
  service_state: string;
  state: RecoveryInstanceState;
  reachable: boolean;
  cookie_present: boolean;
  chain_height: number | null;
  peers: number | null;
  syncing: boolean | null;
  wallet: RecoveryWalletStatus;
  error: string | null;
}

export interface RecoveryOperation {
  id: number;
  kind: RecoveryOperationKind;
  target: RecoveryInstanceId | null;
  state: RecoveryOperationState;
  started_at: UnixLike;
  finished_at: UnixLike;
  message: string | null;
}

export interface RecoveryStatusResponse {
  payouts_paused: boolean;
  secret_configured: boolean;
  proxy_target: RecoveryInstanceId | null;
  active_instance: RecoveryInstanceId | null;
  warning: string | null;
  instances: RecoveryInstanceStatus[];
  operations: RecoveryOperation[];
}

export type ReconciliationPayoutResolutionAction = "restore_pending" | "drop_paid";

export interface AdminMissingCompletedPayoutIssue {
  tx_hash: string;
  payout_row_count: number;
  total_amount: number;
  total_fee: number;
  latest_timestamp: UnixLike;
  addresses: string[];
  live_linked_amount: number;
  orphaned_linked_amount: number;
  unlinked_amount: number;
}

interface AdminOrphanedBlockIssue {
  height: number;
  hash: string;
  credit_event_count: number;
  credited_address_count: number;
  remaining_credit_amount: number;
  paid_credit_amount: number;
  remaining_fee_amount: number;
  paid_fee_amount: number;
  pending_payout_count: number;
  broadcast_pending_payout_count: number;
}

export interface AdminReconciliationIssuesResponse {
  generated_at: UnixLike;
  missing_payouts: AdminMissingCompletedPayoutIssue[];
  orphaned_blocks: AdminOrphanedBlockIssue[];
}

export interface HashratePoint {
  timestamp: UnixLike;
  hashrate: number;
}

interface RoundProgress {
  elapsed_seconds: number;
  effort_pct: number | null;
  expected_block_seconds: number | null;
  timer_effort_pct: number | null;
}

interface PayoutEta {
  next_sweep_at: UnixLike;
  pending_total_amount: number;
  wallet_spendable: number | null;
  wallet_pending: number | null;
}

export interface LuckRound {
  block_height: number;
  block_hash: string;
  timestamp: UnixLike;
  effort_pct: number;
  duration_seconds: number;
  orphaned: boolean;
  confirmed: boolean;
  solo?: boolean;
}

interface RejectionReasonCount {
  reason: string;
  count: number;
}

interface RejectionAnalytics {
  accepted: number;
  rejected: number;
  by_reason: RejectionReasonCount[];
  totals_by_reason: RejectionReasonCount[];
}

export interface StatsInsightsResponse {
  round: RoundProgress;
  payout_eta: PayoutEta;
  avg_effort_pct: number | null;
  luck_history: LuckRound[];
  rejections: RejectionAnalytics;
}

export interface PagerState {
  offset: number;
  limit: number;
  total: number;
}

/** Settings a miner changes on My Stats (`/api/miner-settings/:account`). */
export interface MinerSettingsValues {
  /** BNT. */
  min_payout: number;
  default_solo: boolean;
  hide_workers: boolean;
  /** Visitors see no hashrate, balance, payouts or rigs. */
  private_stats?: boolean;
  /** Share difficulty this address's rigs start at; null lets the pool choose. */
  start_difficulty?: number | null;
  /** Alert choices; ignored until an alert channel is set. */
  alerts?: MinerAlertChoices;
}

export interface MinerAlertChoices {
  /** 0 turns rig-stopped alerts off. */
  offline_minutes: number;
  notify_payouts: boolean;
  notify_solo_blocks: boolean;
  /** 0 turns hashrate-drop alerts off. */
  hashrate_drop_minutes?: number;
  /** A rig runs a Seine version older than the latest release. */
  notify_updates?: boolean;
  weekly_summary?: boolean;
}

export interface MinerAlertState extends MinerAlertChoices {
  /** Empty when alerts only go to Discord or Telegram. */
  email: string;
  confirmed: boolean;
  /** The saved Discord webhook, shortened for display. */
  discord?: string | null;
  /** The connected Telegram chat; `pending` while waiting for Start in the bot. */
  telegram?: { name: string } | { pending: string } | null;
}

export interface MinerSettingsState {
  account: string;
  /** Someone has set a password for this account. */
  claimed: boolean;
  /** False right after a take-back, until a new password is set. */
  has_password: boolean;
  unlocked: boolean;
  changed_at: number | null;
  /** This account's pool minimum, the lowest its miner may choose (BNT). */
  pool_min_payout: number;
  /** This account's minimum without a choice; higher for exchange accounts. */
  default_min_payout: number;
  max_min_payout: number;
  /** The caller's own IP group, to fill in the take-back form. */
  your_ip: string | null;
  settings?: MinerSettingsValues;
  /** The pool sends alert emails. */
  alerts_available?: boolean;
  /** Alerts can also go to Telegram. */
  telegram_available?: boolean;
  /** The alert email, for an unlocked caller; null when none is set. */
  alerts?: MinerAlertState | null;
  /** Share difficulties a miner may start at, and about where this address's rigs are now. */
  difficulty?: { min: number; max: number; current: number | null };
  /** After a take-back: the rig network's part of the account's work. */
  share?: number;
}
