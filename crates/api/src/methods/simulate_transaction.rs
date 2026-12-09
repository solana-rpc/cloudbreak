use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use agave_feature_set::{FEATURE_NAMES, FeatureSet};
use base64::Engine as _;
use rust_decimal::prelude::ToPrimitive;
use sea_orm::sqlx::{self, Executor, PgConnection, Row};
use solana_account::{AccountSharedData, ReadableAccount};
use solana_account_decoder::parse_account_data::AccountAdditionalDataV3;
use solana_account_decoder::{UiAccountEncoding, encode_ui_account};
use solana_account_decoder_client_types::{UiAccount, token::UiTokenAmount};
use solana_accounts_db::account_locks::{
    DEFAULT_TX_ACCOUNT_LOCKS, TransactionAccountLockLimits, validate_account_locks,
};
use solana_address_lookup_table_interface::state::AddressLookupTable;
use solana_clock::{Epoch, Slot};
use solana_commitment_config::CommitmentLevel;
use solana_fee::{FeeFeatures, calculate_fee_details};
use solana_hash::Hash;
use solana_loader_v3_interface::state::UpgradeableLoaderState;
use solana_message::v0::{LoadedAddresses, MessageAddressTableLookup};
use solana_message::{AccountKeys, AddressLoader, VersionedMessage};
use solana_nonce_account::verify_nonce_account;
use solana_packet::PACKET_DATA_SIZE;
use solana_precompile_error::PrecompileError;
use solana_program_runtime::execution_budget::{
    SVMTransactionExecutionAndFeeBudgetLimits, SVMTransactionExecutionBudget,
    SVMTransactionExecutionCost,
};
use solana_program_runtime::loaded_programs::{
    BlockRelation, ForkGraph, ProgramRuntimeEnvironments,
};
use solana_program_runtime::program_cache_entry::ProgramCacheEntry;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::config::RpcSimulateTransactionConfig;
use solana_rpc_client_api::response::{
    Response as RpcResponse, RpcBlockhash, RpcSimulateTransactionResult,
};
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_runtime_transaction::transaction_meta::TransactionConfiguration;
use solana_svm::account_loader::{CheckedTransactionDetails, TransactionCheckResult};
use solana_svm::transaction_balances::{BalanceCollector, SvmTokenInfo};
use solana_svm::transaction_processing_result::ProcessedTransaction;
use solana_svm::transaction_processor::{
    ExecutionRecordingConfig, LoadAndExecuteSanitizedTransactionsOutput, TransactionBatchProcessor,
    TransactionProcessingConfig, TransactionProcessingEnvironment,
};
use solana_svm_callback::{
    AccountLoadCallback, InvokeContextCallback, TransactionProcessingCallback,
};
use solana_svm_transaction::svm_message::{SVMMessage, SVMStaticMessage};
use solana_syscalls::create_program_runtime_environment;
use solana_transaction::sanitized::{MessageHash, SanitizedTransaction};
use solana_transaction::versioned::VersionedTransaction;
use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;
use solana_transaction_error::{AddressLoaderError, TransactionError};
use solana_transaction_status::parse_ui_inner_instructions;
use solana_transaction_status_client_types::option_serializer::OptionSerializer;
use solana_transaction_status_client_types::{
    UiInnerInstructions, UiLoadedAddresses, UiReturnDataEncoding, UiTransactionEncoding,
    UiTransactionError, UiTransactionReturnData, UiTransactionTokenBalance,
};
use tokio::time::timeout;
use tracing::Instrument;

use crate::db_query;
use crate::error::RpcError;
use crate::http::{CachedFeatureSet, CloudbreakRpcState};
use crate::methods::version::response_context;
use crate::modules::cleanup_horizon::SlotSnapshot;
use cloudbreak_core::utils::token::{MintState, is_token_program};

/// Default cluster lamports-per-signature
const LAMPORTS_PER_SIGNATURE: u64 = 5000;
const MAX_PROCESSING_AGE: u64 = 150;

#[tracing::instrument(name = "simtx_rpc", skip_all)]
pub async fn simulate_transaction(
    state: &CloudbreakRpcState,
    transaction: String,
    config: Option<RpcSimulateTransactionConfig>,
) -> Result<RpcResponse<RpcSimulateTransactionResult>, RpcError> {
    let config = config.unwrap_or_default();

    let inner_instructions_encoding = config
        .inner_instructions_encoding
        .unwrap_or(UiTransactionEncoding::JsonParsed);
    if !matches!(
        inner_instructions_encoding,
        UiTransactionEncoding::Json | UiTransactionEncoding::JsonParsed
    ) {
        return Err(RpcError::InvalidParamsWithMessage(format!(
            "unsupported inner instructions encoding: {inner_instructions_encoding}. \
             Supported encodings: json, jsonParsed"
        )));
    }

    if config.sig_verify && config.replace_recent_blockhash {
        return Err(RpcError::InvalidParamsWithMessage(
            "sigVerify may not be used with replaceRecentBlockhash".to_string(),
        ));
    }

    let encoding = config.encoding.unwrap_or(UiTransactionEncoding::Base58);
    let tx_bytes = decode_transaction(&transaction, encoding)?;
    let mut versioned_tx: VersionedTransaction = bincode::deserialize(&tx_bytes).map_err(|_| {
        RpcError::InvalidParamsWithMessage("failed to deserialize transaction".to_string())
    })?;
    // Agave reports any structural sanitize failure with this one fixed text.
    versioned_tx.sanitize().map_err(|_| {
        RpcError::InvalidParamsWithMessage(format!(
            "invalid transaction: {}",
            TransactionError::SanitizeFailure
        ))
    })?;

    let requested_addresses: Vec<Pubkey> = match &config.accounts {
        Some(accounts_config) => {
            let encoding = accounts_config
                .encoding
                .unwrap_or(UiAccountEncoding::Base64);
            if matches!(
                encoding,
                UiAccountEncoding::Binary | UiAccountEncoding::Base58
            ) {
                return Err(RpcError::InvalidParamsWithMessage(
                    "base58 encoding not supported".to_string(),
                ));
            }
            accounts_config
                .addresses
                .iter()
                .map(|addr| {
                    addr.parse::<Pubkey>().map_err(|e| {
                        RpcError::InvalidParamsWithMessage(format!("invalid account address: {e}"))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        None => Vec::new(),
    };

    let original_blockhash = *versioned_tx.message.recent_blockhash();

    // Every read of the simulation runs in this one snapshot at one bound.
    let mut snapshot = open_snapshot(state, &config).await?;
    let (slot, block_time) = (snapshot.slot, snapshot.block_time);

    let tip = latest_blockhash(state, &mut snapshot, slot).await?;
    let replacement_blockhash = if config.replace_recent_blockhash {
        let (hash, block_height) = tip.ok_or(RpcError::InternalError)?;
        versioned_tx
            .message
            .set_recent_blockhash(hash.to_bytes().into());
        Some(RpcBlockhash {
            blockhash: hash.to_string(),
            last_valid_block_height: block_height.saturating_add(MAX_PROCESSING_AGE),
        })
    } else {
        None
    };

    let env_blockhash = match tip {
        Some((hash, _)) => hash,
        None => Hash::new_from_array(original_blockhash.to_bytes()),
    };

    let address_table_lookups: Vec<MessageAddressTableLookup> = match &versioned_tx.message {
        VersionedMessage::V0(m) => m.address_table_lookups.clone(),
        // v1 resolves addresses inline rather than through lookup tables.
        VersionedMessage::Legacy(_) | VersionedMessage::V1(_) => Vec::new(),
    };
    let table_keys: Vec<Pubkey> = address_table_lookups
        .iter()
        .map(|l| l.account_key)
        .collect();
    let tables = fetch_lookup_tables(state, &mut snapshot, slot, &table_keys).await?;
    let address_loader = SimulationAddressLoader::new(tables);

    let loaded_addresses = address_loader
        .clone()
        .load_addresses(&address_table_lookups)
        .map(|la| UiLoadedAddresses {
            writable: la.writable.iter().map(|p| p.to_string()).collect(),
            readonly: la.readonly.iter().map(|p| p.to_string()).collect(),
        })
        .unwrap_or_else(|_| UiLoadedAddresses {
            writable: Vec::new(),
            readonly: Vec::new(),
        });

    // Real cluster feature set, not all_enabled(): the latter enables gates mainnet hasn't (e.g. direct mapping) and diverges from mainnet.
    let feature_set = active_feature_set(state, &mut snapshot, slot)
        .await?
        .as_ref()
        .clone();

    let mut reserved = agave_reserved_account_keys::ReservedAccountKeys::default();
    reserved.update_active_set(&feature_set);
    let reserved_keys: HashSet<Pubkey> = reserved.active;

    let tx_version = versioned_tx.version();
    let sanitized_tx = sanitize_transaction(versioned_tx, address_loader, &reserved_keys)
        .map_err(|e| RpcError::InvalidParamsWithMessage(format!("invalid transaction: {e}")))?;

    // Agave verifies after sanitizing and reports a bad signature inside the result,
    // not as a JSON-RPC error.
    if config.sig_verify
        && let Err(e) = sanitized_tx.verify()
    {
        return Ok(response(
            slot,
            error_only(e, &config, loaded_addresses, replacement_blockhash),
        ));
    }

    if requested_addresses.len() > sanitized_tx.message().account_keys().len() {
        return Err(RpcError::InvalidParamsWithMessage(
            "Too many accounts provided; max is the number of accounts in the transaction"
                .to_string(),
        ));
    }

    let mut account_keys: Vec<Pubkey> = sanitized_tx
        .message()
        .account_keys()
        .iter()
        .copied()
        .collect();
    account_keys.extend(sysvar_account_ids());
    account_keys.extend(requested_addresses.iter().copied());
    let mut fetched = fetch_accounts(state, &mut snapshot, slot, &account_keys).await?;

    let programdata_keys = programdata_addresses(&fetched);
    if !programdata_keys.is_empty() {
        fetched.extend(fetch_accounts(state, &mut snapshot, slot, &programdata_keys).await?);
    }

    let fallback_accounts: HashMap<Pubkey, (AccountSharedData, Slot)> = requested_addresses
        .iter()
        .filter_map(|key| fetched.get(key).map(|entry| (*key, entry.clone())))
        .collect();

    // jsonParsed on a token account needs the mint's decimals, so read the mints
    // behind the requested addresses before execution.
    let mint_keys = requested_mint_addresses(&fetched, &requested_addresses);
    let mint_accounts: HashMap<Pubkey, AccountSharedData> = if mint_keys.is_empty() {
        HashMap::new()
    } else {
        fetch_accounts(state, &mut snapshot, slot, &mint_keys)
            .await?
            .into_iter()
            .map(|(key, (account, _))| (key, account))
            .collect()
    };

    let nonce = resolve_nonce(&sanitized_tx, &fetched);
    let blockhash_recent = config.replace_recent_blockhash
        || blockhash_is_recent(state, &mut snapshot, slot, &original_blockhash.to_string()).await?;
    // The reads are done: the connection goes back before the simulation runs.
    drop(snapshot);
    let (nonce_address, blockhash_lamports_per_signature, runnable) = if blockhash_recent {
        (None, LAMPORTS_PER_SIGNATURE, true)
    } else if let Some((address, lamports_per_signature)) = nonce {
        (Some(address), lamports_per_signature, true)
    } else {
        (None, LAMPORTS_PER_SIGNATURE, false)
    };

    let bank = SimulationBank::new(fetched, feature_set.clone());

    let transaction_configuration = match TransactionConfiguration::try_from_sanitized_message(
        sanitized_tx.message(),
        &feature_set,
    ) {
        Ok(configuration) => configuration,
        Err(e) => {
            return Ok(response(
                slot,
                error_only(e, &config, loaded_addresses, replacement_blockhash),
            ));
        }
    };

    let fee_details = calculate_fee_details(
        &sanitized_tx,
        blockhash_lamports_per_signature,
        transaction_configuration.priority_fee_lamports,
        FeeFeatures {},
    );
    let budget_and_limits = SVMTransactionExecutionAndFeeBudgetLimits {
        budget: SVMTransactionExecutionBudget {
            compute_unit_limit: u64::from(transaction_configuration.compute_unit_limit),
            heap_size: transaction_configuration.updated_heap_bytes,
            ..SVMTransactionExecutionBudget::new_with_defaults(
                feature_set.is_active(&agave_feature_set::raise_cpi_nesting_limit_to_8::id()),
            )
        },
        loaded_accounts_data_size_limit: transaction_configuration.loaded_accounts_data_size_limit,
        fee_details,
    };

    let lock_result = account_lock_limits(&feature_set)
        .for_version(tx_version)
        .and_then(|limit| validate_account_locks(sanitized_tx.message().account_keys(), limit));
    let check_result: TransactionCheckResult = lock_result.and_then(|()| {
        if runnable {
            Ok(CheckedTransactionDetails::new(
                nonce_address,
                budget_and_limits,
            ))
        } else {
            Err(TransactionError::BlockhashNotFound)
        }
    });

    let epoch = solana_epoch_schedule::EpochSchedule::default().get_epoch(slot);
    let output = execute(
        &bank,
        &sanitized_tx,
        slot,
        epoch,
        env_blockhash,
        blockhash_lamports_per_signature,
        &feature_set,
        check_result,
    )?;

    let value = map_result(
        output,
        &config,
        inner_instructions_encoding,
        &sanitized_tx,
        loaded_addresses,
        replacement_blockhash,
        &fallback_accounts,
        &mint_accounts,
        block_time,
    )?;
    Ok(response(slot, value))
}

const FEATURE_SET_TTL: Duration = Duration::from_secs(120);

// Feature program id as raw bytes (avoids a cross-crate Pubkey version mismatch).
const FEATURE_PROGRAM_ID: [u8; 32] = [
    3, 192, 160, 205, 203, 6, 210, 218, 239, 174, 130, 209, 111, 238, 122, 207, 97, 236, 115, 123,
    35, 72, 27, 33, 148, 106, 118, 112, 0, 0, 0, 0,
];

// Mirrors Bank::compute_active_feature_set; requires the full unfiltered index.
async fn active_feature_set(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot: Slot,
) -> Result<Arc<FeatureSet>, RpcError> {
    // Scoped so the read guard is dropped before the await below.
    {
        let guard = state.feature_set_cache.read().unwrap();
        if let Some(cached) = guard.as_ref()
            && cached.built_at.elapsed() < FEATURE_SET_TTL
        {
            return Ok(cached.set.clone());
        }
    }

    let feature_set = Arc::new(build_active_feature_set(state, conn, slot).await?);
    *state.feature_set_cache.write().unwrap() = Some(CachedFeatureSet {
        set: feature_set.clone(),
        built_at: Instant::now(),
    });
    Ok(feature_set)
}

async fn build_active_feature_set(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot: Slot,
) -> Result<FeatureSet, RpcError> {
    let feature_ids: Vec<Pubkey> = FEATURE_NAMES.keys().copied().collect();
    let accounts = fetch_accounts(state, conn, slot, &feature_ids).await?;

    let mut feature_set = FeatureSet::default();
    for (feature_id, (account, _account_slot)) in &accounts {
        if account.owner().to_bytes() != FEATURE_PROGRAM_ID {
            continue;
        }
        if let Some(activated_at) = parse_feature_activated_at(account.data())
            && activated_at <= slot
        {
            feature_set.activate(feature_id, activated_at);
        }
    }
    Ok(feature_set)
}

// Feature account `activated_at`: bincode `Option<u64>` — 1 tag byte, then LE slot.
fn parse_feature_activated_at(data: &[u8]) -> Option<u64> {
    if data.len() < 9 || data[0] == 0 {
        return None;
    }
    Some(u64::from_le_bytes(data[1..9].try_into().ok()?))
}

/// Opens the snapshot at the slot to simulate against. Its block time feeds the
/// interest-bearing and scaled-UI mint extensions when encoding jsonParsed.
async fn open_snapshot(
    state: &CloudbreakRpcState,
    config: &RpcSimulateTransactionConfig,
) -> Result<SlotSnapshot, RpcError> {
    let commitment = config
        .commitment
        .map(|c| crate::methods::resolve_commitment(c.commitment, state.processed_commitment))
        .transpose()?
        .unwrap_or(CommitmentLevel::Finalized);

    let snapshot = SlotSnapshot::open(state, "simulateTransaction", commitment, &[], false).await?;

    if let Some(min_context_slot) = config.min_context_slot
        && snapshot.slot < min_context_slot
    {
        return Err(RpcError::MinContextSlotNotReached {
            context_slot: snapshot.slot,
        });
    }

    Ok(snapshot)
}

async fn blockhash_is_recent(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot: Slot,
    blockhash: &str,
) -> Result<bool, RpcError> {
    timeout(state.queries_timeout, async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM \
             (SELECT blockhash FROM recent_blockhashes WHERE slot <= $1 \
              ORDER BY slot DESC LIMIT $2) recent \
             WHERE recent.blockhash = $3)",
        )
        .bind(slot as i64)
        .bind(MAX_PROCESSING_AGE as i64)
        .bind(blockhash)
        .fetch_one(conn)
        .await
    })
    .await
    .map_err(|_| {
        tracing::error!(target: "simtx", "recent_blockhashes query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!(target: "simtx", "recent_blockhashes query error: {e}");
        RpcError::InternalError
    })
}

async fn latest_blockhash(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot: Slot,
) -> Result<Option<(Hash, u64)>, RpcError> {
    let row = timeout(state.queries_timeout, async {
        sqlx::query(
            "SELECT blockhash, COALESCE(block_height, slot) AS height \
             FROM recent_blockhashes WHERE slot <= $1 ORDER BY slot DESC LIMIT 1",
        )
        .bind(slot as i64)
        .fetch_optional(conn)
        .await
    })
    .await
    .map_err(|_| {
        tracing::error!(target: "simtx", "latest_blockhash query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!(target: "simtx", "latest_blockhash query error: {e}");
        RpcError::InternalError
    })?;

    let Some(row) = row else {
        return Ok(None);
    };
    let blockhash: String = row
        .try_get("blockhash")
        .map_err(|_| RpcError::InternalError)?;
    let height: i64 = row.try_get("height").map_err(|_| RpcError::InternalError)?;
    let hash = Hash::from_str(&blockhash).map_err(|_| RpcError::InternalError)?;
    Ok(Some((hash, height as u64)))
}

fn resolve_nonce(
    sanitized_tx: &SanitizedTransaction,
    accounts: &HashMap<Pubkey, (AccountSharedData, Slot)>,
) -> Option<(Pubkey, u64)> {
    let message = sanitized_tx.message();
    let nonce_address = SVMStaticMessage::get_durable_nonce(message, false)?;
    // The static lookup checks requested writability only; check the resolved lock too.
    let nonce_index = SVMStaticMessage::static_account_keys(message)
        .iter()
        .position(|key| key == nonce_address)?;
    if !SVMMessage::is_writable(message, nonce_index) {
        return None;
    }
    let (account, _) = accounts.get(nonce_address)?;
    let data = verify_nonce_account(account, message.recent_blockhash())?;
    SVMStaticMessage::get_ix_signers(message, 0)
        .any(|signer| signer.to_bytes() == data.authority.to_bytes())
        .then_some((*nonce_address, data.fee_calculator.lamports_per_signature))
}

const MAX_BASE58_SIZE: usize = 1683;
const MAX_BASE64_SIZE: usize = 5464;
const MAX_BASE64_LEGACY_SIZE: usize = 1644;
const V1_BASE64_PREFIX_LOWER_BOUND: &[u8] = b"gQ";

/// Decode the wire transaction per the requested encoding (base58 or base64).
fn decode_transaction(data: &str, encoding: UiTransactionEncoding) -> Result<Vec<u8>, RpcError> {
    let (bytes, max_raw_size) = match encoding {
        UiTransactionEncoding::Base58 | UiTransactionEncoding::Binary => {
            if data.len() > MAX_BASE58_SIZE {
                return Err(RpcError::InvalidParamsWithMessage(format!(
                    "base58 encoded data too large: {} bytes (max: encoded/raw {}/{})",
                    data.len(),
                    MAX_BASE58_SIZE,
                    PACKET_DATA_SIZE,
                )));
            }
            let bytes = bs58::decode(data).into_vec().map_err(|e| {
                RpcError::InvalidParamsWithMessage(format!("invalid base58 encoding: {e:?}"))
            })?;
            (bytes, PACKET_DATA_SIZE)
        }
        UiTransactionEncoding::Base64 => {
            let (max_encoded_size, max_raw_size) = if data
                .as_bytes()
                .get(..2)
                .is_some_and(|p| p >= V1_BASE64_PREFIX_LOWER_BOUND)
            {
                (MAX_BASE64_SIZE, solana_message::v1::MAX_TRANSACTION_SIZE)
            } else {
                (MAX_BASE64_LEGACY_SIZE, PACKET_DATA_SIZE)
            };
            if data.len() > max_encoded_size {
                return Err(RpcError::InvalidParamsWithMessage(format!(
                    "base64 encoded data too large: {} bytes (max: encoded/raw {}/{})",
                    data.len(),
                    max_encoded_size,
                    max_raw_size,
                )));
            }
            let bytes = base64::prelude::BASE64_STANDARD.decode(data).map_err(|e| {
                RpcError::InvalidParamsWithMessage(format!("invalid base64 encoding: {e:?}"))
            })?;
            (bytes, max_raw_size)
        }
        other => {
            return Err(RpcError::InvalidParamsWithMessage(format!(
                "unsupported encoding: {other}. Supported encodings: base58, base64"
            )));
        }
    };
    if bytes.len() > max_raw_size {
        return Err(RpcError::InvalidParamsWithMessage(format!(
            "decoded data too large: {} bytes (max: {} bytes)",
            bytes.len(),
            max_raw_size
        )));
    }
    Ok(bytes)
}

fn response(
    slot: u64,
    value: RpcSimulateTransactionResult,
) -> RpcResponse<RpcSimulateTransactionResult> {
    RpcResponse {
        context: response_context(slot),
        value,
    }
}

fn error_only(
    err: TransactionError,
    config: &RpcSimulateTransactionConfig,
    loaded_addresses: UiLoadedAddresses,
    replacement_blockhash: Option<RpcBlockhash>,
) -> RpcSimulateTransactionResult {
    RpcSimulateTransactionResult {
        err: Some(err.into()),
        logs: Some(Vec::new()),
        accounts: config
            .accounts
            .as_ref()
            .map(|c| vec![None; c.addresses.len()]),
        units_consumed: Some(0),
        loaded_accounts_data_size: Some(0),
        return_data: None,
        inner_instructions: None,
        replacement_blockhash,
        fee: None,
        pre_balances: None,
        post_balances: None,
        pre_token_balances: None,
        post_token_balances: None,
        loaded_addresses: Some(loaded_addresses),
    }
}

/// Map the SVM output for the single simulated transaction into the RPC result
#[allow(clippy::too_many_arguments)]
fn map_result(
    output: LoadAndExecuteSanitizedTransactionsOutput,
    config: &RpcSimulateTransactionConfig,
    inner_instructions_encoding: UiTransactionEncoding,
    sanitized_tx: &SanitizedTransaction,
    loaded_addresses: UiLoadedAddresses,
    replacement_blockhash: Option<RpcBlockhash>,
    fallback_accounts: &HashMap<Pubkey, (AccountSharedData, Slot)>,
    mint_accounts: &HashMap<Pubkey, AccountSharedData>,
    block_time: i64,
) -> Result<RpcSimulateTransactionResult, RpcError> {
    let (pre_balances, post_balances, pre_token_balances, post_token_balances) =
        extract_balances(output.balance_collector);

    let processing = output
        .processing_results
        .into_iter()
        .next()
        .ok_or(RpcError::InternalError)?;

    let none_accounts = config
        .accounts
        .as_ref()
        .map(|c| vec![None; c.addresses.len()]);

    #[allow(clippy::type_complexity)]
    let (
        err,
        logs,
        accounts,
        units_consumed,
        loaded_accounts_data_size,
        fee,
        return_data,
        inner_instructions,
    ): (
        Option<UiTransactionError>,
        Option<Vec<String>>,
        Option<Vec<Option<UiAccount>>>,
        Option<u64>,
        Option<u32>,
        Option<u64>,
        Option<UiTransactionReturnData>,
        Option<Vec<UiInnerInstructions>>,
    ) = match processing {
        Ok(ProcessedTransaction::Executed(executed)) => {
            let details = &executed.execution_details;
            let err: Option<UiTransactionError> =
                details.status.as_ref().err().cloned().map(Into::into);
            let logs = Some(details.log_messages.clone().unwrap_or_default());
            let return_data = details
                .return_data
                .as_ref()
                .map(|rd| UiTransactionReturnData {
                    program_id: rd.program_id.to_string(),
                    data: (
                        base64::prelude::BASE64_STANDARD.encode(&rd.data),
                        UiReturnDataEncoding::Base64,
                    ),
                });
            let inner_instructions = config
                .inner_instructions
                .then(|| {
                    details.inner_instructions.as_ref().map(|list| {
                        map_inner_instructions(
                            list,
                            inner_instructions_encoding,
                            &sanitized_tx.message().account_keys(),
                        )
                    })
                })
                .flatten();
            let accounts = if err.is_some() {
                none_accounts
            } else {
                build_requested_accounts(
                    config,
                    &executed.loaded_transaction.accounts,
                    fallback_accounts,
                    mint_accounts,
                    block_time,
                )
            };
            (
                err,
                logs,
                accounts,
                Some(details.executed_units),
                Some(executed.loaded_transaction.loaded_accounts_data_size),
                Some(executed.loaded_transaction.fee_details.total_fee()),
                return_data,
                inner_instructions,
            )
        }
        Ok(ProcessedTransaction::FeesOnly(fees)) => (
            Some(UiTransactionError::from(TransactionError::clone(
                &fees.load_error,
            ))),
            Some(Vec::new()),
            none_accounts,
            Some(0),
            Some(fees.loaded_accounts_data_size),
            Some(fees.fee_details.total_fee()),
            None,
            None,
        ),
        Ok(ProcessedTransaction::NoOp(no_op)) => (
            Some(UiTransactionError::from(TransactionError::clone(
                &no_op.validation_error,
            ))),
            Some(Vec::new()),
            none_accounts,
            Some(no_op.compute_unit_limit),
            Some(no_op.loaded_accounts_bytes_limit),
            None,
            None,
            None,
        ),
        Err(e) => (
            Some(UiTransactionError::from(e)),
            Some(Vec::new()),
            none_accounts,
            Some(0),
            Some(0),
            None,
            None,
            None,
        ),
    };

    Ok(RpcSimulateTransactionResult {
        err,
        logs,
        accounts,
        units_consumed,
        loaded_accounts_data_size,
        return_data,
        inner_instructions,
        replacement_blockhash,
        fee,
        pre_balances,
        post_balances,
        pre_token_balances,
        post_token_balances,
        loaded_addresses: Some(loaded_addresses),
    })
}

#[allow(clippy::type_complexity)]
fn extract_balances(
    collector: Option<BalanceCollector>,
) -> (
    Option<Vec<u64>>,
    Option<Vec<u64>>,
    Option<Vec<UiTransactionTokenBalance>>,
    Option<Vec<UiTransactionTokenBalance>>,
) {
    let Some(collector) = collector else {
        return (None, None, None, None);
    };
    let (mut native_pre, mut native_post, mut token_pre, mut token_post) = collector.into_vecs();
    let native = |v: &mut Vec<Vec<u64>>| (!v.is_empty()).then(|| v.swap_remove(0));
    let token = |v: &mut Vec<Vec<SvmTokenInfo>>| {
        (!v.is_empty()).then(|| v.swap_remove(0).iter().map(to_ui_token_balance).collect())
    };
    (
        native(&mut native_pre),
        native(&mut native_post),
        token(&mut token_pre),
        token(&mut token_post),
    )
}

fn to_ui_token_balance(info: &SvmTokenInfo) -> UiTransactionTokenBalance {
    UiTransactionTokenBalance {
        account_index: info.account_index,
        mint: info.mint.to_string(),
        ui_token_amount: ui_token_amount(info.amount, info.decimals),
        owner: OptionSerializer::Some(info.owner.to_string()),
        program_id: OptionSerializer::Some(info.program_id.to_string()),
    }
}

fn ui_token_amount(amount: u64, decimals: u8) -> UiTokenAmount {
    let ui_amount_string =
        rust_decimal::Decimal::try_from_i128_with_scale(amount as i128, decimals as u32)
            .map(|d| d.normalize().to_string())
            .unwrap_or_else(|_| amount.to_string());
    let ui_amount = ui_amount_string.parse::<f64>().ok();
    UiTokenAmount {
        ui_amount,
        decimals,
        amount: amount.to_string(),
        ui_amount_string,
    }
}

/// Map recorded inner instructions as Agave does: skip empty lists, then
/// return compiled (`json`) or parsed (`jsonParsed`) instructions.
fn map_inner_instructions(
    list: &solana_message::inner_instruction::InnerInstructionsList,
    encoding: UiTransactionEncoding,
    account_keys: &AccountKeys,
) -> Vec<UiInnerInstructions> {
    solana_transaction_status::map_inner_instructions(list.clone())
        .map(|converted| match encoding {
            UiTransactionEncoding::Json => UiInnerInstructions::from(converted),
            _ => parse_ui_inner_instructions(converted, account_keys),
        })
        .collect()
}

/// Account lock limits per transaction version, as `Bank::get_transaction_account_lock_limits`.
fn account_lock_limits(feature_set: &FeatureSet) -> TransactionAccountLockLimits {
    let v1 = if feature_set.is_active(&agave_feature_set::increase_tx_v1_account_lock_limit::id()) {
        96
    } else {
        DEFAULT_TX_ACCOUNT_LOCKS
    };
    TransactionAccountLockLimits {
        legacy: DEFAULT_TX_ACCOUNT_LOCKS,
        v0: DEFAULT_TX_ACCOUNT_LOCKS,
        v1,
    }
}

/// Sanitize as Agave's RuntimeTransaction does: limits, heap size and unique keys.
fn sanitize_transaction(
    versioned_tx: VersionedTransaction,
    address_loader: impl AddressLoader,
    reserved_keys: &HashSet<Pubkey>,
) -> Result<SanitizedTransaction, TransactionError> {
    let static_tx = RuntimeTransaction::<SanitizedVersionedTransaction>::try_from(
        versioned_tx,
        MessageHash::Compute,
        None,
    )?;
    let tx = RuntimeTransaction::<SanitizedTransaction>::try_from(
        static_tx,
        address_loader,
        reserved_keys,
    )?;
    Ok(tx.into_inner_transaction())
}

/// Post-execution state of each requested address, or `None` if the tx did not load it
fn build_requested_accounts(
    config: &RpcSimulateTransactionConfig,
    post_accounts: &[(Pubkey, AccountSharedData)],
    fallback_accounts: &HashMap<Pubkey, (AccountSharedData, Slot)>,
    mint_accounts: &HashMap<Pubkey, AccountSharedData>,
    block_time: i64,
) -> Option<Vec<Option<UiAccount>>> {
    let accounts_config = config.accounts.as_ref()?;
    let encoding = accounts_config
        .encoding
        .unwrap_or(UiAccountEncoding::Base64);
    let out = accounts_config
        .addresses
        .iter()
        .map(|addr| {
            let pubkey: Pubkey = addr.parse().ok()?;
            let account = post_accounts
                .iter()
                .find(|(key, _)| key == &pubkey)
                .map(|(_, acc)| acc)
                .or_else(|| fallback_accounts.get(&pubkey).map(|(acc, _)| acc))?;
            let additional_mint_data =
                additional_mint_data(account, mint_accounts, encoding, block_time);
            Some(encode_ui_account(
                &pubkey,
                account,
                encoding,
                additional_mint_data,
                None,
            ))
        })
        .collect();
    Some(out)
}

/// Decimals for a token account under `jsonParsed`; without them the encoder falls
/// back to base64. Empty mint data still resolves WSOL through the native-mint path.
fn additional_mint_data(
    account: &AccountSharedData,
    mint_accounts: &HashMap<Pubkey, AccountSharedData>,
    encoding: UiAccountEncoding,
    block_time: i64,
) -> Option<AccountAdditionalDataV3> {
    if !matches!(encoding, UiAccountEncoding::JsonParsed) || !is_token_program(account.owner()) {
        return None;
    }
    let mint_pubkey = token_mint_from_data(account.data())?;
    let mint_data = mint_accounts
        .get(&mint_pubkey)
        .map(|mint| mint.data())
        .unwrap_or(&[]);
    MintState::from_mint(&mint_pubkey, mint_data).map(|mint| mint.additional_data(block_time))
}

/// Mint pubkey held in bytes 0..32 of a token account
fn token_mint_from_data(data: &[u8]) -> Option<Pubkey> {
    if data.len() < 32 {
        return None;
    }
    Pubkey::try_from(&data[..32]).ok()
}

/// Mints behind the requested addresses that are token accounts
fn requested_mint_addresses(
    fetched: &HashMap<Pubkey, (AccountSharedData, Slot)>,
    requested: &[Pubkey],
) -> Vec<Pubkey> {
    let mut keys: Vec<Pubkey> = requested
        .iter()
        .filter_map(|key| fetched.get(key))
        .filter(|(account, _)| is_token_program(account.owner()))
        .filter_map(|(account, _)| token_mint_from_data(account.data()))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// In-memory account store the SVM reads through; the callback only serves what was pre-fetched here
struct SimulationBank {
    accounts: HashMap<Pubkey, (AccountSharedData, Slot)>,
    feature_set: FeatureSet,
}

impl SimulationBank {
    fn new(accounts: HashMap<Pubkey, (AccountSharedData, Slot)>, feature_set: FeatureSet) -> Self {
        Self {
            accounts,
            feature_set,
        }
    }
}

impl InvokeContextCallback for SimulationBank {
    fn is_precompile(&self, program_id: &Pubkey) -> bool {
        agave_precompiles::is_precompile(program_id, |feature_id| {
            self.feature_set.is_active(feature_id)
        })
    }

    fn process_precompile(
        &self,
        program_id: &Pubkey,
        data: &[u8],
        instruction_datas: Vec<&[u8]>,
    ) -> Result<(), PrecompileError> {
        match agave_precompiles::get_precompile(program_id, |feature_id| {
            self.feature_set.is_active(feature_id)
        }) {
            Some(precompile) => precompile.verify(data, &instruction_datas, &self.feature_set),
            None => Err(PrecompileError::InvalidPublicKey),
        }
    }
}

impl AccountLoadCallback for SimulationBank {
    fn get_account_shared_data(&self, pubkey: &Pubkey) -> Option<AccountSharedData> {
        self.accounts
            .get(pubkey)
            .map(|(account, _slot)| account.clone())
    }
}

impl TransactionProcessingCallback for SimulationBank {}

/// Resolves Address Lookup Tables from a pre-fetched `table -> addresses` map.
/// Cheap to clone (the trait takes `self` by value); the map is behind an `Arc`.
#[derive(Clone)]
struct SimulationAddressLoader {
    tables: Arc<HashMap<Pubkey, Vec<Pubkey>>>,
}

impl SimulationAddressLoader {
    fn new(tables: HashMap<Pubkey, Vec<Pubkey>>) -> Self {
        Self {
            tables: Arc::new(tables),
        }
    }
}

impl AddressLoader for SimulationAddressLoader {
    fn load_addresses(
        self,
        lookups: &[MessageAddressTableLookup],
    ) -> Result<LoadedAddresses, AddressLoaderError> {
        let mut loaded = LoadedAddresses::default();
        for lookup in lookups {
            let table = self
                .tables
                .get(&lookup.account_key)
                .ok_or(AddressLoaderError::LookupTableAccountNotFound)?;
            for &index in &lookup.writable_indexes {
                loaded.writable.push(
                    *table
                        .get(index as usize)
                        .ok_or(AddressLoaderError::InvalidLookupIndex)?,
                );
            }
            for &index in &lookup.readonly_indexes {
                loaded.readonly.push(
                    *table
                        .get(index as usize)
                        .ok_or(AddressLoaderError::InvalidLookupIndex)?,
                );
            }
        }
        Ok(loaded)
    }
}

async fn fetch_accounts(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot_bound: u64,
    keys: &[Pubkey],
) -> Result<HashMap<Pubkey, (AccountSharedData, Slot)>, RpcError> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let template = include_str!("../db/getMultipleAccounts.sql");

    let mut array_literal = String::with_capacity(keys.len() * 95 + 8);
    array_literal.push_str("ARRAY[");
    for (i, pk) in keys.iter().enumerate() {
        if i > 0 {
            array_literal.push_str(", ");
        }
        array_literal.push_str(&format!("'\\x{}'::bytea", hex::encode(pk.as_ref())));
    }
    array_literal.push(']');

    let sql = template.replace("$1", &array_literal);
    let sql = sql.replace("$2", &slot_bound.to_string());
    let sql = db_query::add_trace_traceparent_to_query(&sql);

    let rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("simtx_accounts_db");
        conn.fetch_all(sqlx::raw_sql(&sql)).instrument(span).await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!(target: "simtx", "simulateTransaction account query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!(target: "simtx", "simulateTransaction account query error: {e}");
        RpcError::InternalError
    })?;

    let mut map = HashMap::with_capacity(rows.len());
    for row in &rows {
        // The row with a NULL pubkey only carries the cleanup horizon.
        let Ok(Some(pubkey_bytes)) = row.try_get::<Option<Vec<u8>>, _>("pubkey") else {
            continue;
        };
        let Ok(pubkey) = Pubkey::try_from(pubkey_bytes.as_slice()) else {
            continue;
        };
        let owner_bytes: Vec<u8> = row.get("owner");
        let owner =
            Pubkey::try_from(owner_bytes.as_slice()).map_err(|_| RpcError::InternalError)?;
        let lamports = row.get::<i64, _>("lamports") as u64;
        let slot = row.get::<i64, _>("slot") as u64;
        let executable: bool = row.get("executable");
        let rent_epoch = row
            .get::<rust_decimal::Decimal, _>("rent_epoch")
            .to_u64()
            .unwrap_or(0);
        let data: Vec<u8> = row.get("data");

        // Keeps the stored rent_epoch; `new_with_shared_data` forces u64::MAX.
        #[allow(deprecated)]
        let account = AccountSharedData::create_from_existing_shared_data(
            lamports,
            Arc::new(data),
            owner,
            executable,
            rent_epoch,
        );
        map.insert(pubkey, (account, slot));
    }

    Ok(map)
}

/// Fetch the lookup-table accounts and decode each into its ordered address list.
async fn fetch_lookup_tables(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    slot_bound: u64,
    table_keys: &[Pubkey],
) -> Result<HashMap<Pubkey, Vec<Pubkey>>, RpcError> {
    let accounts = fetch_accounts(state, conn, slot_bound, table_keys).await?;
    let mut tables = HashMap::with_capacity(accounts.len());
    for (key, (account, _)) in &accounts {
        let table = AddressLookupTable::deserialize(account.data()).map_err(|e| {
            RpcError::InvalidParamsWithMessage(format!("invalid address lookup table {key}: {e}"))
        })?;
        tables.insert(*key, table.addresses.to_vec());
    }
    Ok(tables)
}

/// Sysvar accounts the SVM sysvar cache reads through the callback. Fetched
/// explicitly since transactions rarely list them; the Instructions sysvar is
/// synthesised per-tx by the runtime and is not fetched.
fn sysvar_account_ids() -> [Pubkey; 9] {
    [
        Pubkey::from_str_const("SysvarC1ock11111111111111111111111111111111"),
        Pubkey::from_str_const("SysvarEpochSchedu1e111111111111111111111111"),
        Pubkey::from_str_const("SysvarEpochRewards1111111111111111111111111"),
        Pubkey::from_str_const("SysvarRent111111111111111111111111111111111"),
        Pubkey::from_str_const("SysvarS1otHashes111111111111111111111111111"),
        Pubkey::from_str_const("SysvarStakeHistory1111111111111111111111111"),
        Pubkey::from_str_const("SysvarLastRestartS1ot1111111111111111111111"),
        Pubkey::from_str_const("SysvarRecentB1ockHashes11111111111111111111"),
        Pubkey::from_str_const("SysvarFees111111111111111111111111111111111"),
    ]
}

/// ProgramData addresses of upgradeable programs in the fetched map (their ELF
/// lives in a separate account not listed by the transaction).
fn programdata_addresses(accounts: &HashMap<Pubkey, (AccountSharedData, Slot)>) -> Vec<Pubkey> {
    let loader = solana_sdk_ids::bpf_loader_upgradeable::id();
    let mut out = Vec::new();
    for (account, _) in accounts.values() {
        if account.owner() != &loader {
            continue;
        }
        if let Ok(UpgradeableLoaderState::Program {
            programdata_address,
        }) = bincode::deserialize::<UpgradeableLoaderState>(account.data())
        {
            out.push(programdata_address);
        }
    }
    out
}

// Engine: stand up a `TransactionBatchProcessor` (builtins, program-runtime environment, sysvar cache) over the pre-fetched bank and execute read-only.

struct SimulationForkGraph;

impl ForkGraph for SimulationForkGraph {
    fn relationship(&self, a: Slot, b: Slot) -> BlockRelation {
        match a.cmp(&b) {
            std::cmp::Ordering::Less => BlockRelation::Ancestor,
            std::cmp::Ordering::Equal => BlockRelation::Equal,
            std::cmp::Ordering::Greater => BlockRelation::Descendant,
        }
    }
}

/// Build the processor and execute the transaction read-only; nothing is committed.
#[allow(clippy::too_many_arguments)]
fn execute(
    bank: &SimulationBank,
    sanitized_tx: &SanitizedTransaction,
    slot: Slot,
    epoch: Epoch,
    blockhash: Hash,
    blockhash_lamports_per_signature: u64,
    feature_set: &FeatureSet,
    check_result: TransactionCheckResult,
) -> Result<LoadAndExecuteSanitizedTransactionsOutput, RpcError> {
    let svm_feature_set = feature_set.runtime_features();
    let simd_0268 = feature_set.is_active(&agave_feature_set::raise_cpi_nesting_limit_to_8::id());

    let program_runtime_env = create_program_runtime_environment(
        &svm_feature_set,
        &SVMTransactionExecutionBudget::new_with_defaults(simd_0268),
        false,
        false,
    )
    .map_err(|e| {
        tracing::error!(target: "simtx", "failed to create program runtime env: {e}");
        RpcError::InternalError
    })?;

    let fork_graph = Arc::new(RwLock::new(SimulationForkGraph));
    let mut processor =
        TransactionBatchProcessor::<SimulationForkGraph>::new_uninitialized(slot, epoch);
    processor.set_execution_cost(SVMTransactionExecutionCost::default());
    {
        let mut cache = processor.global_program_cache.write().unwrap();
        cache.set_fork_graph(Arc::downgrade(&fork_graph));
        cache.latest_root_slot = slot;
    }

    processor.set_program_runtime_environment(program_runtime_env);

    for builtin in solana_builtins::BUILTINS {
        processor.add_builtin(
            builtin.program_id,
            ProgramCacheEntry::new_builtin(builtin.register_fn),
        );
    }

    processor.fill_missing_sysvar_cache_entries(bank);

    let environment = TransactionProcessingEnvironment {
        blockhash,
        blockhash_lamports_per_signature,
        alpenglow_migration_succeeded: false,
        epoch_total_stake: 0,
        feature_set: svm_feature_set,
        program_runtime_environments: ProgramRuntimeEnvironments::new(
            processor.program_runtime_environment_for_epoch(epoch),
            processor.program_runtime_environment_for_epoch(epoch),
        ),
        rent: solana_rent::Rent::default(),
    };

    let config = TransactionProcessingConfig {
        account_overrides: None,
        log_messages_bytes_limit: None,
        limit_to_load_programs: true,
        recording_config: ExecutionRecordingConfig::new_single_setting(true),
        drop_on_failure: false,
        all_or_nothing: false,
        strict_nonce_size_check: true,
        drop_noop_transactions: true,
        drop_bail_out_transactions: true,
    };

    Ok(processor.load_and_execute_sanitized_transactions(
        bank,
        std::slice::from_ref(sanitized_tx),
        vec![check_result],
        &environment,
        &config,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_err(data: &str, encoding: UiTransactionEncoding) -> String {
        match decode_transaction(data, encoding) {
            Err(RpcError::InvalidParamsWithMessage(m)) => m,
            other => panic!("expected invalid params, got {other:?}"),
        }
    }

    #[test]
    fn decode_errors_use_agave_text() {
        assert_eq!(
            decode_err("", UiTransactionEncoding::Json),
            "unsupported encoding: json. Supported encodings: base58, base64"
        );
        let base58 = decode_err("0OIl", UiTransactionEncoding::Base58);
        assert!(base58.starts_with("invalid base58 encoding: "));
        let base64 = decode_err("!!", UiTransactionEncoding::Base64);
        assert!(base64.starts_with("invalid base64 encoding: "));
    }
    use cloudbreak_core::utils::token::LEGACY_TOKEN_PROGRAM_ID;
    use solana_account::Account;

    const MINT_DECIMALS: u8 = 6;

    fn v1_tx(num_signers: u8, account_keys: Vec<Pubkey>) -> VersionedTransaction {
        let message = solana_message::v1::Message {
            header: solana_message::MessageHeader {
                num_required_signatures: num_signers,
                num_readonly_signed_accounts: 0,
                num_readonly_unsigned_accounts: 0,
            },
            config: solana_message::v1::TransactionConfig::empty(),
            lifetime_specifier: Hash::default(),
            account_keys,
            instructions: Vec::new(),
        };
        VersionedTransaction {
            signatures: vec![Default::default(); usize::from(num_signers)],
            message: VersionedMessage::V1(message),
        }
    }

    fn sanitize(tx: VersionedTransaction) -> Result<SanitizedTransaction, TransactionError> {
        let loader = solana_message::SimpleAddressLoader::Disabled;
        sanitize_transaction(tx, loader, &HashSet::new())
    }

    #[test]
    fn v1_with_twelve_signers_is_accepted() {
        let keys = (0..12).map(|_| Pubkey::new_unique()).collect();
        assert!(sanitize(v1_tx(12, keys)).is_ok());
    }

    #[test]
    fn v1_with_thirteen_signers_is_rejected() {
        let keys = (0..13).map(|_| Pubkey::new_unique()).collect();
        assert_eq!(
            sanitize(v1_tx(13, keys)).err(),
            Some(TransactionError::SanitizeFailure)
        );
    }

    #[test]
    fn v1_with_duplicate_keys_is_rejected() {
        let key = Pubkey::new_unique();
        assert_eq!(
            sanitize(v1_tx(1, vec![key, key])).err(),
            Some(TransactionError::AccountLoadedTwice)
        );
    }

    #[test]
    fn v1_lock_limit_follows_the_feature_gate() {
        let mut features = FeatureSet::default();
        let v1 = solana_transaction::versioned::TransactionVersion::Number(1);
        assert_eq!(
            account_lock_limits(&features).for_version(v1.clone()),
            Ok(64)
        );
        features.activate(
            &agave_feature_set::increase_tx_v1_account_lock_limit::id(),
            0,
        );
        assert_eq!(account_lock_limits(&features).for_version(v1), Ok(96));
    }

    fn account(data: Vec<u8>, owner: Pubkey) -> AccountSharedData {
        AccountSharedData::from(Account {
            lamports: 1,
            data,
            owner,
            executable: false,
            rent_epoch: 0,
        })
    }

    /// 82-byte SPL mint: supply at 36, decimals at 44, initialized at 45
    fn mint_account() -> AccountSharedData {
        let mut data = vec![0u8; 82];
        data[44] = MINT_DECIMALS;
        data[45] = 1;
        account(data, LEGACY_TOKEN_PROGRAM_ID)
    }

    fn token_account(mint: &Pubkey) -> AccountSharedData {
        let mut data = vec![0u8; 165];
        data[..32].copy_from_slice(mint.as_ref());
        account(data, LEGACY_TOKEN_PROGRAM_ID)
    }

    fn mints(mint: Pubkey) -> HashMap<Pubkey, AccountSharedData> {
        HashMap::from([(mint, mint_account())])
    }

    #[test]
    fn json_parsed_token_account_resolves_its_mint_decimals() {
        let mint = Pubkey::new_unique();
        let resolved = additional_mint_data(
            &token_account(&mint),
            &mints(mint),
            UiAccountEncoding::JsonParsed,
            0,
        )
        .expect("token account under jsonParsed must resolve its mint");
        assert_eq!(
            resolved
                .spl_token_additional_data
                .expect("decimals")
                .decimals,
            MINT_DECIMALS
        );
    }

    #[test]
    fn other_encodings_and_owners_resolve_no_mint() {
        let mint = Pubkey::new_unique();
        assert!(
            additional_mint_data(
                &token_account(&mint),
                &mints(mint),
                UiAccountEncoding::Base64,
                0
            )
            .is_none()
        );
        let system_owned = account(vec![0u8; 165], Pubkey::default());
        assert!(
            additional_mint_data(
                &system_owned,
                &mints(mint),
                UiAccountEncoding::JsonParsed,
                0
            )
            .is_none()
        );
    }

    #[test]
    fn a_missing_mint_row_falls_back_instead_of_failing() {
        let mint = Pubkey::new_unique();
        assert!(
            additional_mint_data(
                &token_account(&mint),
                &HashMap::new(),
                UiAccountEncoding::JsonParsed,
                0
            )
            .is_none()
        );
    }

    #[test]
    fn only_token_accounts_contribute_mint_addresses_to_fetch() {
        let mint = Pubkey::new_unique();
        let token = Pubkey::new_unique();
        let wallet = Pubkey::new_unique();
        let fetched = HashMap::from([
            (token, (token_account(&mint), 1u64)),
            (wallet, (account(Vec::new(), Pubkey::default()), 1u64)),
        ]);
        assert_eq!(
            requested_mint_addresses(&fetched, &[token, wallet]),
            vec![mint]
        );
    }
}
