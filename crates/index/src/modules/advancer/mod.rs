// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The confirmed watermark: the highest slot up to which every block chains by parent slot and
//! parent blockhash. A block above a hole is written to `accounts` but stays invisible, because
//! the `slots` rows never pass the watermark. The [`Advancer`] applies each block's side effects
//! and publishes the slot in chain order. [`repair`] closes a hole that does not close itself.

mod repair;
mod watermarks;

pub use repair::spawn_repair_ladder;
pub use watermarks::Watermarks;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex};

use cloudbreak_core::{
    IndexConfig,
    modules::{
        account_owner_map::AccountOwnerMap,
        largest_accounts::{LargestAccountsTracker, PendingLargestAccount},
        mint_cache::MintCache,
        non_circulating::{NonCirculatingTracker, StakeBlock},
        supply::{self, SupplyTracker},
    },
};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, Value};
use serde::Serialize;
use solana_pubkey::Pubkey;
use tokio::time::{Duration, Instant, timeout};
use yellowstone_grpc_proto::geyser::{SubscribeUpdateAccountInfo, SubscribeUpdateBlock};
use yellowstone_grpc_proto::prelude::UnixTimestamp;

use crate::indexer::AccountsReceivedPerBlock;
use crate::modules::block_rows::BlockRows;
use crate::modules::finalize_slot::SlotFinalizer;
use crate::modules::health::HealthState;
use crate::modules::snapshot::SnapshotProcessingState;
use crate::{db_queries, metrics};

/// The chain fields of a block. A block a snapshot repair wrote has empty hashes.
#[derive(Clone, Debug, Serialize)]
pub struct BlockHeader {
    pub slot: u64,
    pub blockhash: String,
    pub parent_slot: u64,
    pub parent_blockhash: String,
    #[serde(skip)]
    pub block_time: Option<UnixTimestamp>,
    pub block_height: Option<u64>,
}

impl BlockHeader {
    fn from_block(block: &SubscribeUpdateBlock) -> Self {
        Self {
            slot: block.slot,
            blockhash: block.blockhash.clone(),
            parent_slot: block.parent_slot,
            parent_blockhash: block.parent_blockhash.clone(),
            block_time: block.block_time,
            block_height: block.block_height.map(|h| h.block_height),
        }
    }
}

/// A written block the watermark has not passed yet.
struct WrittenBlock {
    header: BlockHeader,
    /// The account writes its side effects need. Empty when no tracker is enabled.
    accounts: Vec<SubscribeUpdateAccountInfo>,
    cleanup_keys: AccountsReceivedPerBlock,
}

/// Where a received block goes relative to the watermark.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Placement {
    /// It builds on the watermark block and nothing is held at or below its slot.
    Next,
    /// It is written and held until the watermark reaches its parent.
    Held,
    /// A parent below the first block, arriving after it. Written once, outside the chain.
    BelowFirst,
}

/// The watermark block.
struct Tip {
    slot: u64,
    blockhash: String,
}

/// The chain state behind the watermark. One lock, held for a whole block.
struct Chain {
    tip: Option<Tip>,
    first_slot: u64,
    saved_below_first: HashSet<u64>,
    /// Written blocks above the watermark, by slot. More than one per slot only on a fork.
    held: BTreeMap<u64, Vec<WrittenBlock>>,
    /// Highest slot received from the stream.
    stream_tip: u64,
    /// No confirmed slot below this one is published. Set to the snapshot slot after a repair.
    publish_floor: u64,
    /// Set while a snapshot repair writes the hole. The watermark does not move meanwhile.
    repairing: bool,
}

impl Chain {
    fn place(&mut self, header: &BlockHeader) -> Option<Placement> {
        let Some(tip) = &self.tip else {
            self.first_slot = header.slot;
            self.stream_tip = header.slot;
            return Some(Placement::Next);
        };
        if header.slot <= tip.slot {
            if header.slot < self.first_slot && self.saved_below_first.insert(header.slot) {
                return Some(Placement::BelowFirst);
            }
            // Confirmed blocks do not fork, so a second blockhash for a passed slot is a replay too.
            tracing::warn!(
                "Replayed block skipped: slot {} at or below the confirmed watermark {}",
                header.slot,
                tip.slot
            );
            return None;
        }
        self.stream_tip = self.stream_tip.max(header.slot);
        if self.held.get(&header.slot).is_some_and(|blocks| {
            blocks
                .iter()
                .any(|b| b.header.blockhash == header.blockhash)
        }) {
            return None;
        }
        let builds_on_tip =
            header.parent_slot == tip.slot && header.parent_blockhash == tip.blockhash;
        let held_below = self.held.range(..=header.slot).next().is_some();
        Some(if builds_on_tip && !held_below && !self.repairing {
            Placement::Next
        } else {
            Placement::Held
        })
    }

    /// Takes the held blocks that can never join the chain: their parent is at or below the
    /// watermark block but is not it. Each comes with whether another written block shares its slot.
    fn take_off_chain(&mut self) -> Vec<(WrittenBlock, bool)> {
        let Some(tip) = &self.tip else {
            return Vec::new();
        };
        let off_chain = |b: &WrittenBlock| {
            b.header.parent_slot < tip.slot
                || (b.header.parent_slot == tip.slot && b.header.parent_blockhash != tip.blockhash)
        };
        let mut taken = Vec::new();
        for blocks in self.held.values_mut() {
            let (off, on): (Vec<_>, Vec<_>) =
                std::mem::take(blocks).into_iter().partition(off_chain);
            *blocks = on;
            taken.extend(off);
        }
        self.held.retain(|_, blocks| !blocks.is_empty());
        taken
            .into_iter()
            .map(|block| {
                let slot = block.header.slot;
                let shared = slot == tip.slot || self.held.contains_key(&slot);
                (block, shared)
            })
            .collect()
    }

    /// Takes the lowest held block when it builds on the watermark block. A block above a lower
    /// held one waits: the lower one may still connect through a late parent.
    fn take_next(&mut self) -> Option<WrittenBlock> {
        if self.repairing {
            return None;
        }
        let tip = self.tip.as_ref()?;
        let mut lowest = self.held.first_entry()?;
        let index = lowest.get().iter().position(|b| {
            b.header.parent_slot == tip.slot && b.header.parent_blockhash == tip.blockhash
        })?;
        let next = lowest.get_mut().swap_remove(index);
        if lowest.get().is_empty() {
            lowest.remove();
        }
        Some(next)
    }

    fn held_count(&self) -> usize {
        self.held.values().map(Vec::len).sum()
    }
}

/// The lowest held block, which waits for a parent the stream did not deliver.
#[derive(Clone, Debug, Serialize)]
pub struct Hole {
    /// The confirmed watermark. The hole starts right above it.
    pub tip: u64,
    pub lowest_held: BlockHeader,
}

/// What the repair ladder and the debug endpoint read from the chain.
#[derive(Clone, Debug, Serialize)]
pub struct ChainView {
    pub health: HealthState,
    pub tip: Option<u64>,
    pub published_confirmed: u64,
    /// Time since the published confirmed watermark last moved.
    pub ms_since_publish: u128,
    pub stream_tip: u64,
    pub publish_floor: u64,
    pub repairing: bool,
    pub held: Vec<BlockHeader>,
    pub hole: Option<Hole>,
}

/// Per-block side-effect inputs, built before the block's rows are written.
struct BlockEffects {
    stake: StakeBlock,
    largest: HashMap<Pubkey, PendingLargestAccount>,
    supply: Vec<supply::Pending>,
}

/// The trackers fed in confirmed-chain order.
#[derive(Clone)]
pub struct Trackers {
    pub largest_accounts: LargestAccountsTracker,
    pub non_circulating: NonCirculatingTracker,
    pub supply: SupplyTracker,
    pub mint_cache: MintCache,
}

impl Trackers {
    fn need_accounts(&self) -> bool {
        self.largest_accounts.is_enabled()
            || self.non_circulating.is_enabled()
            || self.supply.is_enabled()
            || self.mint_cache.indexer().is_enabled()
    }
}

struct Shared {
    chain: tokio::sync::Mutex<Chain>,
    /// When the published confirmed watermark last moved.
    published_at: Mutex<Instant>,
    db: DatabaseConnection,
    config: IndexConfig,
    finalizer: SlotFinalizer,
    watermarks: Watermarks,
    trackers: Trackers,
    accounts_owner_map: AccountOwnerMap,
    snapshot_processing_state: Arc<Mutex<SnapshotProcessingState>>,
}

/// Owns the confirmed watermark. Writes every received block, applies the side effects of each
/// block in chain order, and publishes the confirmed slot.
#[derive(Clone)]
pub struct Advancer(Arc<Shared>);

impl Advancer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        db: DatabaseConnection,
        config: IndexConfig,
        finalizer: SlotFinalizer,
        watermarks: Watermarks,
        trackers: Trackers,
        accounts_owner_map: AccountOwnerMap,
        snapshot_processing_state: Arc<Mutex<SnapshotProcessingState>>,
    ) -> Self {
        Self(Arc::new(Shared {
            chain: tokio::sync::Mutex::new(Chain {
                tip: None,
                first_slot: 0,
                saved_below_first: HashSet::new(),
                held: BTreeMap::new(),
                stream_tip: 0,
                publish_floor: 0,
                repairing: false,
            }),
            published_at: Mutex::new(Instant::now()),
            db,
            config,
            finalizer,
            watermarks,
            trackers,
            accounts_owner_map,
            snapshot_processing_state,
        }))
    }

    /// Writes a block from the stream and moves the watermark as far as the chain allows.
    pub async fn save_block(&self, block: SubscribeUpdateBlock) {
        let started = Instant::now();
        let shared = &*self.0;
        let mut chain = shared.chain.lock().await;
        let header = BlockHeader::from_block(&block);
        let Some(placement) = chain.place(&header) else {
            return;
        };
        let slot = header.slot;

        if placement == Placement::Held {
            let accounts = if shared.trackers.need_accounts() {
                block.accounts.clone()
            } else {
                Vec::new()
            };
            let (rows, cleanup_keys) = shared.block_rows(&header, block.accounts);
            // The indexer panic hook exits, so a slot with missing rows is never published.
            assert!(
                rows.write(&shared.db, &shared.config).await,
                "account writes failed for slot {slot}"
            );
            let tip_slot = chain.tip.as_ref().map_or(0, |tip| tip.slot);
            if header.parent_slot != tip_slot && !chain.held.contains_key(&header.parent_slot) {
                tracing::warn!(
                    target: "advancer",
                    "Holding slot {} above the confirmed watermark {}: its parent {} is missing",
                    slot,
                    tip_slot,
                    header.parent_slot
                );
            }
            chain.held.entry(slot).or_default().push(WrittenBlock {
                header,
                accounts,
                cleanup_keys,
            });
        } else {
            let effects = shared.prepare_effects(slot, &block.accounts);
            let (rows, cleanup_keys) = shared.block_rows(&header, block.accounts);
            let outcome = shared
                .apply_effects(slot, effects, rows.write(&shared.db, &shared.config))
                .await;
            if placement == Placement::Next {
                shared.pass(&mut chain, header, cleanup_keys, outcome).await;
            } else {
                shared.finalizer.record_block(
                    slot,
                    cleanup_keys,
                    header.blockhash,
                    header.parent_slot,
                    header.parent_blockhash,
                );
                shared.trackers.supply.finish_block(slot, outcome);
            }
        }

        shared.advance(&mut chain).await;
        metrics::record_block_processing(started.elapsed().as_secs_f64(), "block");
    }

    /// A copy of the chain state, for the repair ladder and the debug endpoint.
    pub async fn view(&self) -> ChainView {
        let chain = self.0.chain.lock().await;
        let held: Vec<BlockHeader> = chain
            .held
            .values()
            .flatten()
            .map(|b| b.header.clone())
            .collect();
        let hole = chain.tip.as_ref().and_then(|tip| {
            held.first().map(|lowest| Hole {
                tip: tip.slot,
                lowest_held: lowest.clone(),
            })
        });
        ChainView {
            health: self.0.watermarks.health.state(),
            tip: chain.tip.as_ref().map(|tip| tip.slot),
            published_confirmed: self.0.watermarks.confirmed(),
            ms_since_publish: self
                .0
                .published_at
                .lock()
                .expect("Failed to lock published_at")
                .elapsed()
                .as_millis(),
            stream_tip: chain.stream_tip,
            publish_floor: chain.publish_floor,
            repairing: chain.repairing,
            held,
            hole,
        }
    }
}

impl Shared {
    fn block_rows(
        &self,
        header: &BlockHeader,
        accounts: Vec<SubscribeUpdateAccountInfo>,
    ) -> (BlockRows, AccountsReceivedPerBlock) {
        let startup_snapshot_loaded = matches!(
            *self
                .snapshot_processing_state
                .lock()
                .expect("Failed to lock snapshot_processing_state"),
            SnapshotProcessingState::Finished | SnapshotProcessingState::FinishedAndCleanedUp
        );
        BlockRows::new(
            header.slot,
            header.block_time,
            accounts,
            &self.config,
            &self.accounts_owner_map,
            startup_snapshot_loaded,
        )
    }

    /// The synchronous half of a block's side effects. The stake map goes first so the
    /// trackers after it see this block's membership.
    fn prepare_effects(&self, slot: u64, accounts: &[SubscribeUpdateAccountInfo]) -> BlockEffects {
        let trackers = &self.trackers;
        let stake = trackers.non_circulating.apply_block(slot, accounts);
        let largest = trackers.largest_accounts.build_block_pending(
            accounts,
            &trackers.non_circulating,
            &stake.expired,
        );
        let supply = trackers.supply.build_block_pending(accounts);
        trackers.mint_cache.indexer().on_block(
            &self.db,
            slot,
            accounts,
            self.config.database.save_block_queries_timeout,
        );
        BlockEffects {
            stake,
            largest,
            supply,
        }
    }

    /// The rest of a block's side effects, run together with its row writes.
    async fn apply_effects(
        &self,
        slot: u64,
        effects: BlockEffects,
        writes: impl Future<Output = bool>,
    ) -> supply::BlockOutcome {
        let trackers = &self.trackers;
        let (outcome, writes_ok) = trackers
            .supply
            .apply_block(slot, effects.supply, &effects.stake, writes)
            .await;
        // The indexer panic hook exits, so a slot with missing rows is never published.
        assert!(writes_ok, "account writes failed for slot {slot}");
        trackers
            .largest_accounts
            .commit_block(slot, effects.largest, &self.db, &self.config)
            .await;
        trackers
            .non_circulating
            .persist_block(&effects.stake, &self.db, &self.config)
            .await;
        outcome
    }

    /// Moves the watermark onto a block whose rows and side effects are done.
    async fn pass(
        &self,
        chain: &mut Chain,
        header: BlockHeader,
        cleanup_keys: AccountsReceivedPerBlock,
        outcome: supply::BlockOutcome,
    ) {
        let slot = header.slot;
        self.finalizer.record_block(
            slot,
            cleanup_keys,
            header.blockhash.clone(),
            header.parent_slot,
            header.parent_blockhash.clone(),
        );
        // A block a snapshot repair wrote has no blockhash to publish.
        if slot >= chain.publish_floor && !header.blockhash.is_empty() {
            self.watermarks
                .publish_confirmed(slot, header.block_time, &header.blockhash)
                .await;
            *self
                .published_at
                .lock()
                .expect("Failed to lock published_at") = Instant::now();
        }
        db_queries::insert_recent_blockhash(
            slot,
            header.blockhash.clone(),
            header.block_height,
            &self.db,
            &self.config,
        )
        .await;
        self.trackers.supply.finish_block(slot, outcome);
        chain.tip = Some(Tip {
            slot,
            blockhash: header.blockhash,
        });
    }

    /// Passes every held block that now builds on the watermark, purging the off-chain ones.
    async fn advance(&self, chain: &mut Chain) {
        loop {
            if !chain.repairing {
                for (block, shared_slot) in chain.take_off_chain() {
                    self.purge(&block, shared_slot).await;
                }
            }
            let Some(next) = chain.take_next() else {
                break;
            };
            let slot = next.header.slot;
            let effects = self.prepare_effects(slot, &next.accounts);
            let outcome = self
                .apply_effects(slot, effects, std::future::ready(true))
                .await;
            self.pass(chain, next.header, next.cleanup_keys, outcome)
                .await;
        }
        metrics::WATERMARK_HELD_BLOCKS.set(chain.held_count() as i64);
    }

    /// Deletes the rows of a held block that is off the confirmed chain.
    async fn purge(&self, block: &WrittenBlock, shared_slot: bool) {
        let slot = block.header.slot;
        tracing::error!(
            target: "advancer",
            "Slot {} ({}) builds on slot {}, off the confirmed chain: purging its rows",
            slot,
            block.header.blockhash,
            block.header.parent_slot
        );
        // Rows are keyed by slot, and the owner map cannot undo a write.
        assert!(
            !shared_slot,
            "two written blocks at slot {slot}: their rows cannot be told apart"
        );
        assert!(
            !self.accounts_owner_map.is_enabled(),
            "slot {slot} is off the confirmed chain and the owner map cannot undo its writes"
        );
        let pubkeys: Vec<Value> = block
            .cleanup_keys
            .accounts
            .iter()
            .chain(&block.cleanup_keys.closed_accounts)
            .map(|pubkey| Value::Bytes(Some(Box::new(pubkey.clone()))))
            .collect();
        let statement = Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "DELETE FROM accounts WHERE slot = $1 AND pubkey = ANY($2)",
            [
                Value::BigInt(Some(slot as i64)),
                Value::Array(
                    sea_orm::sea_query::ArrayType::Bytes,
                    Some(Box::new(pubkeys)),
                ),
            ],
        );
        let query_timeout = Duration::from_secs(self.config.database.save_block_queries_timeout);
        let result = timeout(query_timeout, self.db.execute(statement)).await;
        match result {
            Ok(Ok(deleted)) => tracing::warn!(
                target: "advancer",
                "Purged {} rows of off-chain slot {}",
                deleted.rows_affected(),
                slot
            ),
            failed => {
                metrics::increment_db_errors();
                panic!("failed to purge the rows of off-chain slot {slot}: {failed:?}");
            }
        }
        metrics::WATERMARK_REPAIRS_TOTAL
            .with_label_values(&["purge"])
            .inc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(slot: u64, blockhash: &str, parent_slot: u64, parent_blockhash: &str) -> BlockHeader {
        BlockHeader {
            slot,
            blockhash: blockhash.to_string(),
            parent_slot,
            parent_blockhash: parent_blockhash.to_string(),
            block_time: None,
            block_height: None,
        }
    }

    fn hold(chain: &mut Chain, header: BlockHeader) {
        assert_eq!(chain.place(&header), Some(Placement::Held));
        chain
            .held
            .entry(header.slot)
            .or_default()
            .push(WrittenBlock {
                header,
                accounts: Vec::new(),
                cleanup_keys: AccountsReceivedPerBlock::default(),
            });
    }

    /// A block waits for its missing parent, and a fork block is off-chain once the chain
    /// passes its slot.
    #[test]
    fn held_blocks_pass_in_chain_order_and_a_fork_goes_off_chain() {
        let mut chain = Chain {
            tip: Some(Tip {
                slot: 100,
                blockhash: "a".to_string(),
            }),
            first_slot: 100,
            saved_below_first: HashSet::new(),
            held: BTreeMap::new(),
            stream_tip: 100,
            publish_floor: 0,
            repairing: false,
        };
        // A child whose parent 101 has not arrived, and a fork block on the tip above it.
        hold(&mut chain, header(102, "c", 101, "b"));
        hold(&mut chain, header(104, "fork", 100, "a"));
        assert_eq!(chain.place(&header(102, "c", 101, "b")), None);
        assert!(chain.take_off_chain().is_empty());
        assert!(chain.take_next().is_none());

        // The late parent passes. The fork block now builds below the tip, its child passes.
        assert_eq!(
            chain.place(&header(101, "b", 100, "a")),
            Some(Placement::Next)
        );
        chain.tip = Some(Tip {
            slot: 101,
            blockhash: "b".to_string(),
        });
        let off_chain = chain.take_off_chain();
        assert_eq!(off_chain.len(), 1);
        assert_eq!((off_chain[0].0.header.slot, off_chain[0].1), (104, false));
        assert_eq!(chain.take_next().unwrap().header.slot, 102);
        assert_eq!(chain.held_count(), 0);
    }
}
