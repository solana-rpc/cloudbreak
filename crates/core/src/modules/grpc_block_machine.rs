// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Confirmed blocks rebuilt client-side by yellowstone-block-machine, converted to the pinned
//! proto types. Consumers see the same `Block` and `Slot` updates as from the `blocks` filter.

use std::{
    any::Any,
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{StreamExt, future, stream::BoxStream};
use solana_commitment_config::CommitmentLevel as BmCommitmentLevel;
use tokio::time::Instant;
use yellowstone_block_machine::{
    dragonsmouth::{RESERVED_FILTER_NAME, block_accumulator::DragonsmouthBlockCumulator},
    state_machine::SlotCommitmentStatusUpdate,
    stream::{Block, BlockEventStore, BlockMachineOutput, BlockStream},
    wrapper::BlockMachineConfig,
    yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient},
    yellowstone_grpc_proto::{
        geyser::{
            self as bm, SubscribeRequestFilterAccounts, SubscribeRequestFilterBlockFooter,
            SubscribeRequestFilterSlots, subscribe_update::UpdateOneof as BmUpdateOneof,
        },
        tonic::codec::CompressionEncoding,
    },
};
use yellowstone_grpc_proto::{
    geyser::{
        SlotStatus, SubscribeUpdate, SubscribeUpdateAccountInfo, SubscribeUpdateBlock,
        SubscribeUpdateSlot, subscribe_update::UpdateOneof,
    },
    prelude::{BlockHeight, UnixTimestamp},
    tonic::Status,
};

use crate::{config::GrpcConfig, metrics};

/// Filter name for the caller-side all-accounts filter, as on the `blocks` subscription.
const ACCOUNTS_FILTER: &str = "accounts_blocks";
const SYSVAR_OWNER: &str = "Sysvar1111111111111111111111111111111111111";
/// Drop tapped BlockMeta entries this far below the last emitted block (forked banks).
const META_RETAIN_SLOTS: u64 = 10_000;

/// Block height per bank_id, with the bank's slot for pruning.
type BlockHeights = Mutex<HashMap<u64, (u64, Option<u64>)>>;

pub type UpdateStream = BoxStream<'static, Result<SubscribeUpdate, Status>>;

/// Connects with the block-machine client and returns the converted stream. The guard keeps the
/// subscription's request sink open and must live as long as the stream.
pub async fn subscribe(
    grpc: &GrpcConfig,
    timeout: Duration,
    from_slot: Option<u64>,
) -> anyhow::Result<(Box<dyn Any + Send>, UpdateStream, Option<String>)> {
    let mut client = GeyserGrpcClient::build_from_shared(grpc.endpoint.clone())?
        .x_token(Some(grpc.x_token.clone().unwrap_or_default()))?
        .max_decoding_message_size(usize::MAX)
        .accept_compressed(CompressionEncoding::Zstd)
        .connect_timeout(timeout)
        .timeout(timeout)
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_timeout(Duration::from_secs(10))
        .connect()
        .await?;

    let version = match client.get_version().await {
        Ok(response) => Some(response.version),
        Err(e) => {
            tracing::error!("Failed to get grpc version: {:?}", e);
            None
        }
    };

    let (sink, source) = client
        .subscribe_with_request(Some(subscribe_request(grpc, from_slot)))
        .await?;

    // The accumulator drops BlockMeta, so keep each bank's block height from the raw stream.
    let block_heights: Arc<BlockHeights> = Arc::default();
    let tap = block_heights.clone();
    let source = source.inspect(move |update| {
        if let Ok(bm::SubscribeUpdate {
            update_oneof: Some(BmUpdateOneof::BlockMeta(meta)),
            ..
        }) = update
        {
            tap.lock().expect("Failed to lock block heights").insert(
                meta.bank_id,
                (meta.slot, meta.block_height.map(|h| h.block_height)),
            );
        }
    });

    let config = BlockMachineConfig {
        require_block_footer: grpc.block_machine_require_footer,
    };
    let blocks = BlockStream::<_, bm::SubscribeUpdate, _>::new_with_config(
        source,
        DragonsmouthBlockCumulator::default(),
        BmCommitmentLevel::Confirmed,
        config,
    );

    let mut order = EmitOrder::default();
    let stream = blocks.filter_map(move |item| {
        let update = match item {
            Ok(BlockMachineOutput::FrozenBlock(block)) => {
                let block_height = take_block_height(&block_heights, block.bank_id, block.slot);
                order.observe(block.slot);
                Some(Ok(convert_block(block, block_height)))
            }
            Ok(BlockMachineOutput::SlotCommitmentUpdate(update)) => {
                Some(Ok(convert_slot_status(&update)))
            }
            Ok(BlockMachineOutput::ForkDetected(fork)) => {
                metrics::BLOCK_MACHINE_EVENTS
                    .with_label_values(&["fork"])
                    .inc();
                tracing::debug!(target: "block_machine", "Fork detected at slot {}", fork.slot);
                None
            }
            Ok(BlockMachineOutput::DeadBlockDetected(dead)) => {
                metrics::BLOCK_MACHINE_EVENTS
                    .with_label_values(&["dead"])
                    .inc();
                tracing::debug!(target: "block_machine", "Dead slot {}", dead.slot);
                None
            }
            Ok(BlockMachineOutput::BankDiscarded(discarded)) => {
                metrics::BLOCK_MACHINE_EVENTS
                    .with_label_values(&["bank_discarded"])
                    .inc();
                tracing::debug!(
                    target: "block_machine",
                    "Bank {} discarded at slot {}",
                    discarded.bank_id,
                    discarded.slot
                );
                None
            }
            Err(status) => Some(Err(status)),
        };
        future::ready(update)
    });

    Ok((Box::new(sink), stream.boxed(), version))
}

/// The request `subscribe_block_with_config` builds, plus all accounts and `from_slot`.
fn subscribe_request(grpc: &GrpcConfig, from_slot: Option<u64>) -> bm::SubscribeRequest {
    let mut request = bm::SubscribeRequest {
        accounts: HashMap::from([(
            ACCOUNTS_FILTER.to_owned(),
            SubscribeRequestFilterAccounts::default(),
        )]),
        commitment: Some(bm::CommitmentLevel::Processed as i32),
        from_slot,
        ..Default::default()
    };
    request.slots.insert(
        RESERVED_FILTER_NAME.to_owned(),
        SubscribeRequestFilterSlots {
            interslot_updates: Some(true),
            ..Default::default()
        },
    );
    request
        .blocks_meta
        .insert(RESERVED_FILTER_NAME.to_owned(), Default::default());
    request
        .entry
        .insert(RESERVED_FILTER_NAME.to_owned(), Default::default());
    request.accounts.insert(
        RESERVED_FILTER_NAME.to_owned(),
        SubscribeRequestFilterAccounts {
            owner: vec![SYSVAR_OWNER.to_owned()],
            ..Default::default()
        },
    );
    if grpc.block_machine_require_footer {
        request.block_footer.insert(
            RESERVED_FILTER_NAME.to_owned(),
            SubscribeRequestFilterBlockFooter {
                include_certificates: Some(false),
            },
        );
    }
    request
}

fn take_block_height(block_heights: &BlockHeights, bank_id: u64, slot: u64) -> Option<u64> {
    let mut map = block_heights.lock().expect("Failed to lock block heights");
    let height = map.remove(&bank_id).and_then(|(_, height)| height);
    let floor = slot.saturating_sub(META_RETAIN_SLOTS);
    if map.len() > META_RETAIN_SLOTS as usize {
        map.retain(|_, (meta_slot, _)| *meta_slot >= floor);
    }
    height
}

/// Counts blocks emitted below the highest slot already emitted, and how late they came.
#[derive(Default)]
struct EmitOrder {
    highest: Option<(u64, Instant)>,
}

impl EmitOrder {
    fn observe(&mut self, slot: u64) {
        match self.highest {
            Some((highest, at)) if slot < highest => {
                let lag = at.elapsed();
                metrics::BLOCK_MACHINE_OUT_OF_ORDER_BLOCKS.inc();
                metrics::BLOCK_MACHINE_OUT_OF_ORDER_LAG_MS.observe(lag.as_secs_f64() * 1000.0);
                tracing::warn!(
                    target: "block_machine",
                    "Block machine emitted slot {} after slot {} ({} ms later)",
                    slot,
                    highest,
                    lag.as_millis()
                );
            }
            _ => self.highest = Some((slot, Instant::now())),
        }
    }
}

/// Builds the `Block` update the server's `blocks` filter sends: accounts deduplicated to the
/// highest `write_version` per pubkey, in arrival order.
fn convert_block(
    block: Block<impl BlockEventStore<EventT = bm::SubscribeUpdate>>,
    block_height: Option<u64>,
) -> SubscribeUpdate {
    let mut accounts: Vec<SubscribeUpdateAccountInfo> = Vec::new();
    for event in block.events.into_iter() {
        if let Some(BmUpdateOneof::Account(account)) = event.update_oneof
            && let Some(info) = account.account
        {
            accounts.push(SubscribeUpdateAccountInfo {
                pubkey: info.pubkey,
                lamports: info.lamports,
                owner: info.owner,
                executable: info.executable,
                rent_epoch: info.rent_epoch,
                data: info.data,
                write_version: info.write_version,
                txn_signature: info.txn_signature,
            });
        }
    }
    let mut latest: HashMap<Vec<u8>, u64> = HashMap::with_capacity(accounts.len());
    for account in &accounts {
        let version = latest.entry(account.pubkey.clone()).or_insert(0);
        *version = (*version).max(account.write_version);
    }
    accounts.retain(|account| latest.get(&account.pubkey) == Some(&account.write_version));

    let parent_blockhash = if block.parent_blockhash == [0; 32] {
        String::new()
    } else {
        bs58::encode(block.parent_blockhash).into_string()
    };

    SubscribeUpdate {
        filters: vec![ACCOUNTS_FILTER.to_owned()],
        update_oneof: Some(UpdateOneof::Block(SubscribeUpdateBlock {
            slot: block.slot,
            blockhash: bs58::encode(block.blockhash).into_string(),
            rewards: None,
            block_time: (block.blocktime_unix_ts > 0).then_some(UnixTimestamp {
                timestamp: block.blocktime_unix_ts as i64,
            }),
            block_height: block_height.map(|block_height| BlockHeight { block_height }),
            parent_slot: block.parent_slot,
            parent_blockhash,
            executed_transaction_count: block.executed_transaction_count,
            transactions: Vec::new(),
            updated_account_count: accounts.len() as u64,
            accounts,
            entries_count: block.entry_count,
            entries: Vec::new(),
        })),
        created_at: None,
    }
}

fn convert_slot_status(update: &SlotCommitmentStatusUpdate) -> SubscribeUpdate {
    let status = match update.commitment {
        BmCommitmentLevel::Processed => SlotStatus::SlotProcessed,
        BmCommitmentLevel::Confirmed => SlotStatus::SlotConfirmed,
        BmCommitmentLevel::Finalized => SlotStatus::SlotFinalized,
    };
    SubscribeUpdate {
        filters: vec![ACCOUNTS_FILTER.to_owned()],
        update_oneof: Some(UpdateOneof::Slot(SubscribeUpdateSlot {
            slot: update.slot,
            parent: update.parent_slot,
            status: status as i32,
            dead_error: None,
            bank_id: Some(update.bank_id),
        })),
        created_at: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Events(Vec<bm::SubscribeUpdate>);

    impl BlockEventStore for Events {
        type EventT = bm::SubscribeUpdate;
        type Iter<'a> = std::slice::Iter<'a, bm::SubscribeUpdate>;
        type IntoIter = std::vec::IntoIter<bm::SubscribeUpdate>;
        fn len(&self) -> usize {
            self.0.len()
        }
        fn blockhash(&self) -> [u8; 32] {
            [1; 32]
        }
        fn iter(&self) -> Self::Iter<'_> {
            self.0.iter()
        }
        fn into_iter(self) -> Self::IntoIter {
            self.0.into_iter()
        }
    }

    fn account(pubkey: u8, write_version: u64, lamports: u64) -> bm::SubscribeUpdate {
        bm::SubscribeUpdate {
            update_oneof: Some(BmUpdateOneof::Account(bm::SubscribeUpdateAccount {
                account: Some(bm::SubscribeUpdateAccountInfo {
                    pubkey: vec![pubkey; 32],
                    lamports,
                    write_version,
                    ..Default::default()
                }),
                slot: 10,
                bank_id: Some(7),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[test]
    fn block_keeps_the_latest_write_per_account_in_arrival_order() {
        let block = Block {
            slot: 10,
            bank_id: 7,
            blockhash: [2; 32],
            events: Events(vec![
                account(1, 5, 100),
                account(2, 6, 200),
                account(1, 9, 300),
            ]),
            entry_count: 4,
            executed_transaction_count: 3,
            parent_slot: 9,
            parent_blockhash: [0; 32],
            blocktime_unix_ts: 1_700_000_000,
        };
        let Some(UpdateOneof::Block(block)) = convert_block(block, Some(42)).update_oneof else {
            panic!("expected a block update");
        };
        let kept: Vec<(u8, u64)> = block
            .accounts
            .iter()
            .map(|a| (a.pubkey[0], a.lamports))
            .collect();
        assert_eq!(kept, vec![(2, 200), (1, 300)]);
        assert_eq!(block.updated_account_count, 2);
        assert_eq!(block.blockhash, bs58::encode([2u8; 32]).into_string());
        assert!(block.parent_blockhash.is_empty());
        assert_eq!(block.block_height.map(|h| h.block_height), Some(42));
        assert_eq!(block.block_time.map(|t| t.timestamp), Some(1_700_000_000));
    }

    #[test]
    fn finalized_status_maps_to_slot_finalized() {
        let update = convert_slot_status(&SlotCommitmentStatusUpdate {
            slot: 11,
            parent_slot: Some(10),
            commitment: BmCommitmentLevel::Finalized,
            bank_id: 8,
        });
        let Some(UpdateOneof::Slot(slot)) = update.update_oneof else {
            panic!("expected a slot update");
        };
        assert_eq!(slot.status, SlotStatus::SlotFinalized as i32);
        assert_eq!(
            (slot.slot, slot.parent, slot.bank_id),
            (11, Some(10), Some(8))
        );
    }
}
