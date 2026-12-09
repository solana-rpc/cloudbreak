use cloudbreak_core::VOTE_PROGRAM_ID;
use sea_orm::sqlx::{self, PgConnection};
use serde::Deserialize;
use solana_commitment_config::CommitmentLevel;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::response::{RpcVoteAccountInfo, RpcVoteAccountStatus};
use solana_vote_interface::state::VoteStateV4;

use tokio::time::timeout;

use crate::{
    error::RpcError,
    http::CloudbreakRpcState,
    methods::resolve_commitment,
    modules::{cleanup_horizon::SlotSnapshot, vote_accounts_cache::StakesSnapshot},
};

/// Default per Solana docs and Agave's `DELINQUENT_VALIDATOR_SLOT_DISTANCE`.
const DEFAULT_DELINQUENT_SLOT_DISTANCE: u64 = 128;

/// Up to 5 most recent epochs of credits, matching Agave's
/// `MAX_RPC_VOTE_ACCOUNT_INFO_EPOCH_CREDITS_HISTORY`.
const MAX_EPOCH_CREDITS_HISTORY: usize = 5;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetVoteAccountsConfig {
    pub commitment: Option<CommitmentLevel>,
    pub vote_pubkey: Option<String>,
    pub keep_unstaked_delinquents: Option<bool>,
    pub delinquent_slot_distance: Option<u64>,
}

pub async fn get_vote_accounts(
    state: &CloudbreakRpcState,
    config: Option<GetVoteAccountsConfig>,
) -> Result<RpcVoteAccountStatus, RpcError> {
    let config = config.unwrap_or_default();

    let commitment = config
        .commitment
        .map(|commitment| resolve_commitment(commitment, state.processed_commitment))
        .transpose()?
        .unwrap_or(CommitmentLevel::Finalized);

    let optional_filter = config
        .vote_pubkey
        .as_deref()
        .map(|s| {
            s.parse::<Pubkey>()
                .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))
        })
        .transpose()?;
    let keep_unstaked_delinquents = config.keep_unstaked_delinquents.unwrap_or(false);
    let delinquent_slot_distance = config
        .delinquent_slot_distance
        .unwrap_or(DEFAULT_DELINQUENT_SLOT_DISTANCE);

    let stakes = state.stakes_cache.read().unwrap().clone();
    if stakes.voters.is_empty() {
        // The indexer has not finished its first snapshot pass with stake data yet
        tracing::warn!(
            target: "get_vote_accounts",
            "stakes cache not yet populated; indexer has not finished a snapshot pass with stake data"
        );
        return Err(state.node_unhealthy());
    }

    // The bound is the reference slot for both the account read and the delinquency distance.
    let mut snapshot = SlotSnapshot::open(state, "getVoteAccounts", commitment, &[], false).await?;
    let reference_slot = snapshot.slot;

    let vote_accounts = load_vote_account_rows(
        state,
        &mut snapshot,
        optional_filter.as_ref(),
        reference_slot,
    )
    .await?;
    drop(snapshot);

    let (current, delinquent) = build_status(
        &vote_accounts,
        &stakes,
        reference_slot,
        delinquent_slot_distance,
        keep_unstaked_delinquents,
    );

    Ok(RpcVoteAccountStatus {
        current,
        delinquent,
    })
}

struct VoteAccountRow {
    pubkey: Pubkey,
    data: Vec<u8>,
}

async fn load_vote_account_rows(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    optional_filter: Option<&Pubkey>,
    slot: u64,
) -> Result<Vec<VoteAccountRow>, RpcError> {
    let owner_bytes = VOTE_PROGRAM_ID.to_bytes().to_vec();

    let sql = if optional_filter.is_some() {
        r#"
        WITH latest AS (
            SELECT DISTINCT ON (pubkey) pubkey, data, lamports
            FROM (
                SELECT pubkey, slot, data, lamports FROM accounts
                    WHERE owner = $1 AND pubkey = $2 AND slot <= $3
                UNION ALL
                SELECT pubkey, slot, data, lamports FROM snapshot_accounts
                    WHERE owner = $1 AND pubkey = $2 AND slot <= $3
            ) AS u
            ORDER BY pubkey ASC, slot DESC
        )
        SELECT pubkey, data FROM latest WHERE lamports > 0
        "#
    } else {
        r#"
        WITH latest AS (
            SELECT DISTINCT ON (pubkey) pubkey, data, lamports
            FROM (
                SELECT pubkey, slot, data, lamports FROM accounts
                    WHERE owner = $1 AND slot <= $2
                UNION ALL
                SELECT pubkey, slot, data, lamports FROM snapshot_accounts
                    WHERE owner = $1 AND slot <= $2
            ) AS u
            ORDER BY pubkey ASC, slot DESC
        )
        SELECT pubkey, data FROM latest WHERE lamports > 0
        "#
    };

    let query = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(sql).bind(owner_bytes);
    let query = match optional_filter {
        Some(filter) => query.bind(filter.to_bytes().to_vec()),
        None => query,
    };
    let rows = timeout(
        state.queries_timeout,
        query.bind(slot as i64).fetch_all(conn),
    )
    .await
    .map_err(|_elapsed| {
        tracing::error!(target: "get_vote_accounts", "vote account query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!(target: "get_vote_accounts", "vote account query failed: {e}");
        RpcError::InternalError
    })?;

    Ok(rows
        .into_iter()
        .filter_map(|(pubkey, data)| {
            let pubkey = Pubkey::try_from(pubkey.as_slice()).ok()?;
            Some(VoteAccountRow { pubkey, data })
        })
        .collect())
}

fn build_status(
    rows: &[VoteAccountRow],
    stakes: &StakesSnapshot,
    reference_slot: u64,
    delinquent_slot_distance: u64,
    keep_unstaked_delinquents: bool,
) -> (Vec<RpcVoteAccountInfo>, Vec<RpcVoteAccountInfo>) {
    let mut current = Vec::new();
    let mut delinquent = Vec::new();

    for row in rows {
        let Ok(vote_state) = VoteStateV4::deserialize(&row.data, &row.pubkey) else {
            tracing::debug!(
                target: "get_vote_accounts",
                "failed to deserialize vote state for {}",
                row.pubkey
            );
            continue;
        };

        let stake_entry = stakes.voters.get(&row.pubkey);
        let activated_stake = stake_entry.map(|e| e.activated_stake).unwrap_or(0);
        let in_epoch_set = stake_entry.map(|e| e.in_epoch_set).unwrap_or(false);
        let node_pubkey = stake_entry
            .map(|e| e.node_pubkey)
            .unwrap_or(vote_state.node_pubkey);

        let last_vote = vote_state
            .votes
            .back()
            .map(|v| v.lockout.slot())
            .unwrap_or(0);
        let root_slot = vote_state.root_slot.unwrap_or(0);
        let commission = commission_from_bps(vote_state.inflation_rewards_commission_bps);

        let epoch_credits = vote_state
            .epoch_credits
            .iter()
            .rev()
            .take(MAX_EPOCH_CREDITS_HISTORY)
            .rev()
            .copied()
            .collect();

        let info = RpcVoteAccountInfo {
            vote_pubkey: row.pubkey.to_string(),
            node_pubkey: node_pubkey.to_string(),
            activated_stake,
            commission,
            inflation_rewards_commission_bps: Some(vote_state.inflation_rewards_commission_bps),
            epoch_vote_account: in_epoch_set,
            epoch_credits,
            last_vote,
            root_slot,
        };

        // Mirror Agave: a validator is delinquent when its last vote is at least
        // `delinquent_slot_distance` slots behind the reference slot
        let is_delinquent = reference_slot.saturating_sub(last_vote) >= delinquent_slot_distance;
        if is_delinquent {
            if keep_unstaked_delinquents || activated_stake > 0 {
                delinquent.push(info);
            }
        } else {
            current.push(info);
        }
    }

    (current, delinquent)
}

/// Whole-percent commission from basis points, as Agave: `bps.div_ceil(100).min(255)`.
fn commission_from_bps(bps: u16) -> u8 {
    bps.div_ceil(100).min(u16::from(u8::MAX)) as u8
}

#[cfg(test)]
mod commission_tests {
    use super::commission_from_bps;

    #[test]
    fn rounds_up_and_clamps_like_agave() {
        for (bps, want) in [(0, 0), (500, 5), (550, 6), (10_000, 100), (u16::MAX, 255)] {
            assert_eq!(commission_from_bps(bps), want, "bps {bps}");
        }
    }
}
