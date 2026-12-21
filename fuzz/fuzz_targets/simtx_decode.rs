//! simulateTransaction input decoding: wire decoding, deserializing and sanitizing give the same
//! outcome and error text as Agave's `decode_wire` and transaction-view path. Also checks the
//! simulated token UI amounts and the feature-account parser.
#![no_main]

use std::collections::{HashMap, HashSet};

use agave_transaction_view::resolved_transaction_view::ResolvedTransactionView;
use agave_transaction_view::transaction_version::TransactionVersion;
use agave_transaction_view::transaction_view::SanitizedTransactionView;
use arbitrary::{Result, Unstructured};
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use cloudbreak_api::error::RpcError;
use cloudbreak_api::fuzz_api;
use cloudbreak_fuzz::{chance, pick};
use libfuzzer_sys::fuzz_target;
use solana_account_decoder::parse_account_data::SplTokenAdditionalDataV2;
use solana_account_decoder::parse_token::token_amount_to_ui_amount_v3;
use solana_hash::Hash;
use solana_message::compiled_instruction::CompiledInstruction;
use solana_message::v0::{LoadedAddresses, MessageAddressTableLookup};
use solana_message::{MessageHeader, VersionedMessage};
use solana_packet::PACKET_DATA_SIZE;
use solana_pubkey::Pubkey;
use solana_runtime_transaction::runtime_transaction::RuntimeTransaction;
use solana_signature::Signature;
use solana_transaction::sanitized::MessageHash;
use solana_transaction::versioned::VersionedTransaction;
use solana_transaction::versioned::sanitized::SanitizedVersionedTransaction;
use solana_transaction_error::{AddressLoaderError, TransactionError};
use solana_transaction_status_client_types::{TransactionBinaryEncoding, UiTransactionEncoding};

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

type Tables = HashMap<Pubkey, Vec<Pubkey>>;

fn run(u: &mut Unstructured) -> Result<()> {
    match u.int_in_range(0..=99u8)? {
        0..85 => decode(u),
        85..95 => ui_amount(u),
        _ => feature(u),
    }
}

fn decode(u: &mut Unstructured) -> Result<()> {
    let encoding = match u.int_in_range(0..=99u8)? {
        0..75 => UiTransactionEncoding::Base64,
        75..95 => UiTransactionEncoding::Base58,
        95..97 => UiTransactionEncoding::Binary,
        97..99 => UiTransactionEncoding::Json,
        _ => UiTransactionEncoding::JsonParsed,
    };
    let mut tables = Tables::new();
    let text = payload(u, encoding, &mut tables)?;
    let reserved = agave_reserved_account_keys::ReservedAccountKeys::new_all_activated().active;

    let cloudbreak = cloudbreak_wire(&text, encoding);
    let agave = agave_wire(&text, encoding);
    assert_eq!(
        cloudbreak, agave,
        "wire decoding differs from Agave for {text:?}"
    );
    if let Ok(wire) = cloudbreak {
        compare_tx(&wire, &tables, &reserved);
    }

    // Wire limits and the base64 round trip.
    if let Ok(raw) = fuzz_api::decode_transaction(&text, encoding) {
        let large = encoding == UiTransactionEncoding::Base64
            && text
                .as_bytes()
                .get(..2)
                .is_some_and(|p| p >= b"gQ".as_slice());
        assert!(raw.len() <= if large { 4096 } else { PACKET_DATA_SIZE });
        match encoding {
            UiTransactionEncoding::Base64 => assert_eq!(BASE64_STANDARD.encode(&raw), text),
            _ => assert_eq!(bs58::encode(&raw).into_string(), text),
        }
    }
    Ok(())
}

/// The outcome of the decode stage: the message hash, or the JSON-RPC error text.
type Outcome = std::result::Result<Hash, String>;

fn compare_tx(wire: &[u8], tables: &Tables, reserved: &HashSet<Pubkey>) {
    let cloudbreak = cloudbreak_tx(wire, tables, reserved);
    let agave = agave_tx(wire, tables, reserved);
    match known_divergence(wire, tables) {
        Some(Divergence::TrailingBytes(len)) => {
            assert_eq!(agave, Err(PARSE_ERROR.to_string()));
            assert_eq!(cloudbreak, cloudbreak_tx(&wire[..len], tables, reserved));
            compare_tx(&wire[..len], tables, reserved);
        }
        Some(Divergence::LoadOrder(static_err)) => {
            assert_eq!(cloudbreak, Err(static_err));
            let text = agave.expect_err("an address load error");
            assert!(text.starts_with("invalid transaction: "), "{text}");
        }
        Some(Divergence::SanitizeText) => {
            assert!(
                agave.is_err(),
                "Agave accepts what sanitize rejects: {wire:?}"
            );
            let text = cloudbreak.expect_err("a sanitize error");
            assert!(text.starts_with("invalid transaction: "), "{text}");
        }
        Some(Divergence::V1DecodeText) => {
            assert!(
                agave.is_err(),
                "Agave accepts a v1 wincode rejects: {wire:?}"
            );
            assert_eq!(cloudbreak, Err(PARSE_ERROR.to_string()));
        }
        None => assert_eq!(cloudbreak, agave, "outcome differs from Agave for {wire:?}"),
    }
}

const PARSE_ERROR: &str = "failed to deserialize transaction";

/// Mirrors `simulate_transaction.rs:105-106`.
fn cloudbreak_wire(
    text: &str,
    encoding: UiTransactionEncoding,
) -> std::result::Result<Vec<u8>, String> {
    fuzz_api::decode_transaction(text, encoding).map_err(|e| match e {
        RpcError::InvalidParamsWithMessage(m) => m,
        other => panic!("unexpected decode error {other:?}"),
    })
}

/// Mirrors `simulate_transaction.rs:107-116` and `:194-196` with the lookup tables given.
fn cloudbreak_tx(bytes: &[u8], tables: &Tables, reserved: &HashSet<Pubkey>) -> Outcome {
    // Mirrors `simulate_transaction.rs`: v1 through wincode, the rest through bincode.
    let tx = if bytes.first() == Some(&solana_message::v1::V1_PREFIX) {
        wincode::deserialize_exact::<VersionedTransaction>(bytes).ok()
    } else {
        bincode::deserialize::<VersionedTransaction>(bytes).ok()
    };
    let tx = tx.ok_or_else(|| PARSE_ERROR.to_string())?;
    tx.sanitize()
        .map_err(|_| format!("invalid transaction: {}", TransactionError::SanitizeFailure))?;
    let sanitized = fuzz_api::sanitize_transaction(tx, tables.clone(), reserved)
        .map_err(|e| format!("invalid transaction: {e}"))?;
    Ok(*sanitized.message_hash())
}

/// Agave 4.5.0 `simulate_transaction` wire step (`rpc/src/rpc.rs:4366-4372`).
fn agave_wire(text: &str, encoding: UiTransactionEncoding) -> std::result::Result<Vec<u8>, String> {
    let binary = encoding.into_binary_encoding().ok_or_else(|| {
        format!("unsupported encoding: {encoding}. Supported encodings: base58, base64")
    })?;
    agave_decode_wire(text, binary)
}

/// Agave 4.5.0 `simulate_transaction` from the wire bytes to `resolve_transaction_view`
/// (`rpc/src/rpc.rs:4373-4398`, `:4801-4826`).
fn agave_tx(wire: &[u8], tables: &Tables, reserved: &HashSet<Pubkey>) -> Outcome {
    let view = SanitizedTransactionView::try_new_sanitized(wire).map_err(|e| {
        use agave_transaction_view::result::TransactionViewError as E;
        match e {
            E::ParseError => PARSE_ERROR.to_string(),
            E::SanitizeError | E::AddressLookupMismatch => {
                format!("invalid transaction: {}", TransactionError::SanitizeFailure)
            }
        }
    })?;
    let loaded = match view.version() {
        TransactionVersion::Legacy | TransactionVersion::V1 => None,
        TransactionVersion::V0 => Some(
            agave_load_addresses(&view, tables)
                .map_err(|e| format!("invalid transaction: {}", TransactionError::from(e)))?,
        ),
    };
    let static_tx = RuntimeTransaction::<SanitizedTransactionView<_>>::try_new(
        view,
        MessageHash::Compute,
        None,
    )
    .map_err(|e| format!("invalid transaction: {e}"))?;
    let resolved =
        RuntimeTransaction::<ResolvedTransactionView<_>>::try_new(static_tx, loaded, reserved)
            .map_err(|e| format!("invalid transaction: {e}"))?;
    use solana_runtime_transaction::transaction_meta::TransactionMeta as _;
    Ok(*resolved.message_hash())
}

/// Agave 4.5.0 `decode_wire` (`rpc/src/rpc.rs:4737-4789`).
fn agave_decode_wire(
    encoded: &str,
    encoding: TransactionBinaryEncoding,
) -> std::result::Result<Vec<u8>, String> {
    const MAX_BASE58_SIZE: usize = 1683;
    const MAX_BASE64_SIZE: usize = 5464;
    const MAX_BASE64_LEGACY_SIZE: usize = 1644;
    let (wire, max_raw_size) = match encoding {
        TransactionBinaryEncoding::Base58 => {
            if encoded.len() > MAX_BASE58_SIZE {
                return Err(format!(
                    "base58 encoded data too large: {} bytes (max: encoded/raw {}/{})",
                    encoded.len(),
                    MAX_BASE58_SIZE,
                    PACKET_DATA_SIZE,
                ));
            }
            let bytes = bs58::decode(encoded)
                .into_vec()
                .map_err(|e| format!("invalid base58 encoding: {e:?}"))?;
            (bytes, PACKET_DATA_SIZE)
        }
        TransactionBinaryEncoding::Base64 => {
            let (max_encoded, max_raw) = if encoded
                .as_bytes()
                .get(..2)
                .is_some_and(|p| p >= b"gQ".as_slice())
            {
                (MAX_BASE64_SIZE, solana_message::v1::MAX_TRANSACTION_SIZE)
            } else {
                (MAX_BASE64_LEGACY_SIZE, PACKET_DATA_SIZE)
            };
            if encoded.len() > max_encoded {
                return Err(format!(
                    "base64 encoded data too large: {} bytes (max: encoded/raw {}/{})",
                    encoded.len(),
                    max_encoded,
                    max_raw,
                ));
            }
            let bytes = BASE64_STANDARD
                .decode(encoded)
                .map_err(|e| format!("invalid base64 encoding: {e:?}"))?;
            (bytes, max_raw)
        }
    };
    if wire.len() > max_raw_size {
        return Err(format!(
            "decoded data too large: {} bytes (max: {} bytes)",
            wire.len(),
            max_raw_size
        ));
    }
    Ok(wire)
}

/// `Bank::load_addresses_from_ref` over `tables`: writable then readonly, table by table.
fn agave_load_addresses(
    view: &SanitizedTransactionView<&[u8]>,
    tables: &Tables,
) -> std::result::Result<LoadedAddresses, AddressLoaderError> {
    let mut loaded = LoadedAddresses::default();
    for lookup in view.address_table_lookup_iter() {
        let table = tables
            .get(lookup.account_key)
            .ok_or(AddressLoaderError::LookupTableAccountNotFound)?;
        let get = |i: &u8| {
            table
                .get(*i as usize)
                .copied()
                .ok_or(AddressLoaderError::InvalidLookupIndex)
        };
        for i in lookup.writable_indexes {
            loaded.writable.push(get(i)?);
        }
        for i in lookup.readonly_indexes {
            loaded.readonly.push(get(i)?);
        }
    }
    Ok(loaded)
}

enum Divergence {
    /// `bincode::deserialize` ignores bytes after the transaction (`simulate_transaction.rs:107`);
    /// Agave's view rejects them. Holds the transaction length.
    TrailingBytes(usize),
    /// A transaction that `sanitize` rejects (`simulate_transaction.rs:111-116`). Agave's view
    /// rejects many of these while parsing, with the deserialize text. Same code, other text.
    SanitizeText,
    /// A v1 transaction that wincode cannot read. Agave's view may parse further and fail
    /// sanitize instead. Same code, other text.
    V1DecodeText,
    /// Cloudbreak runs the static runtime checks before loading lookup tables
    /// (`simulate_transaction.rs:832-848`); Agave loads first (`rpc.rs:4805-4819`). When both fail,
    /// the texts differ. Holds Cloudbreak's static check error.
    LoadOrder(String),
}

/// Documented Cloudbreak-only outcomes of the decode stage.
fn known_divergence(wire: &[u8], tables: &Tables) -> Option<Divergence> {
    if wire.first() == Some(&solana_message::v1::V1_PREFIX) {
        return wincode::deserialize_exact::<VersionedTransaction>(wire)
            .is_err()
            .then_some(Divergence::V1DecodeText);
    }
    let tx: VersionedTransaction = bincode::deserialize(wire).ok()?;
    let len = bincode::serialized_size(&tx).ok()? as usize;
    if len < wire.len() {
        return Some(Divergence::TrailingBytes(len));
    }
    if tx.sanitize().is_err() {
        return Some(Divergence::SanitizeText);
    }
    let view = SanitizedTransactionView::try_new_sanitized(wire).ok()?;
    if !matches!(view.version(), TransactionVersion::V0)
        || agave_load_addresses(&view, tables).is_ok()
    {
        return None;
    }
    let static_err = RuntimeTransaction::<SanitizedVersionedTransaction>::try_from(
        tx,
        MessageHash::Compute,
        None,
    )
    .err()?;
    Some(Divergence::LoadOrder(format!(
        "invalid transaction: {static_err}"
    )))
}

/// A transaction model encoded as clients send it 80 %, raw bytes 8 %, raw text 6 %, sizes at
/// the encoding limits 6 %.
fn payload(
    u: &mut Unstructured,
    encoding: UiTransactionEncoding,
    tables: &mut Tables,
) -> Result<String> {
    let roll = u.int_in_range(0..=99u8)?;
    let bytes = if roll < 80 {
        let mut bytes = transaction(u, tables)?;
        if chance(u, 3)? {
            let extra = u.int_in_range(1..=8)?;
            bytes.extend(std::iter::repeat_n(0u8, extra));
        }
        if chance(u, 5)? && !bytes.is_empty() {
            let i = u.int_in_range(0..=bytes.len() - 1)?;
            bytes[i] ^= u.int_in_range(1..=255u8)?;
        }
        if chance(u, 2)? {
            let cut = u.int_in_range(0..=bytes.len())?;
            bytes.truncate(cut);
        }
        bytes
    } else if roll < 88 {
        let len = pick(u, &[0usize, 1, 64, 1_232, 1_233, 4_096, 4_097])?;
        let mut bytes = vec![0u8; len];
        let fill = len.min(u.len());
        u.fill_buffer(&mut bytes[..fill])?;
        bytes
    } else if roll < 94 {
        let len = u.int_in_range(0..=64)?;
        let raw: Vec<u8> = (0..len)
            .map(|_| u.arbitrary::<u8>())
            .collect::<Result<_>>()?;
        return Ok(String::from_utf8_lossy(&raw).into_owned());
    } else {
        return boundary(u);
    };
    Ok(match encoding {
        UiTransactionEncoding::Base58 | UiTransactionEncoding::Binary => {
            bs58::encode(bytes).into_string()
        }
        _ if chance(u, 95)? => BASE64_STANDARD.encode(bytes),
        _ => bs58::encode(bytes).into_string(),
    })
}

/// Strings at the exact encoded-size limits and around the v1 base64 prefix.
fn boundary(u: &mut Unstructured) -> Result<String> {
    let len = pick(
        u,
        &[1_683usize, 1_684, 1_644, 1_645, 1_648, 5_464, 5_465, 5_468],
    )?;
    let prefix = pick(u, &["", "gP", "gQ", "gR", "zz", "//", "AQ", "11"])?;
    let fill = pick(u, &['A', '1', '/', 'z'])?;
    let mut s = String::from(prefix);
    while s.len() < len {
        s.push(fill);
    }
    if chance(u, 50)? {
        // Valid padding for base64 lengths that are a multiple of four.
        s.truncate(len - len % 4);
    }
    Ok(s)
}

const SYSTEM: Pubkey = Pubkey::new_from_array([0; 32]);
const PROGRAMS: &[&str] = &[
    "ComputeBudget111111111111111111111111111111",
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr",
    "ATokenGPvbdGVxr1b2hvZbsiqW5xCDB8nBEsN8jfR8tB",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "Vote111111111111111111111111111111111111111",
    "SysvarC1ock11111111111111111111111111111111",
];

fn synthetic_key(u: &mut Unstructured) -> Result<Pubkey> {
    if chance(u, 70)? {
        Ok(Pubkey::new_from_array([u.int_in_range(1..=64u8)?; 32]))
    } else {
        Ok(Pubkey::new_from_array(u.arbitrary()?))
    }
}

/// A transaction serialized for the wire: v0 60 %, legacy 35 %, v1 5 %.
fn transaction(u: &mut Unstructured, tables: &mut Tables) -> Result<Vec<u8>> {
    let version = match u.int_in_range(0..=99u8)? {
        0..60 => 0u8,
        60..95 => 255,
        _ => 1,
    };
    let signers = if chance(u, 90)? {
        pick(u, &[1u8, 1, 1, 2, 3])?
    } else {
        pick(u, &[0u8, 4, 12, 13, 64, 127, 128])?
    };
    let readonly_signed = if signers > 1 && chance(u, 20)? { 1 } else { 0 };
    let mut keys: Vec<Pubkey> = (0..signers)
        .map(|_| synthetic_key(u))
        .collect::<Result<_>>()?;
    for _ in 0..u.int_in_range(0..=6)? {
        keys.push(synthetic_key(u)?);
    }
    let mut programs = vec![SYSTEM];
    for _ in 0..u.int_in_range(0..=4)? {
        programs.push(pick(u, PROGRAMS)?.parse().expect("valid"));
    }
    programs.dedup();
    let readonly_unsigned = programs.len() as u8;
    keys.extend(programs.iter().copied());
    if chance(u, 2)? && !keys.is_empty() {
        let k = keys[0];
        keys.push(k); // duplicate key
    }

    let lookups = if version == 0 {
        lookups(u, tables)?
    } else {
        Vec::new()
    };
    let lookup_count: usize = lookups
        .iter()
        .map(|l| l.writable_indexes.len() + l.readonly_indexes.len())
        .sum();
    let total = keys.len() + lookup_count;
    let mut ixs = Vec::new();
    for _ in 0..u.int_in_range(1..=6)? {
        ixs.push(instruction(u, &keys, &programs, total)?);
    }
    if chance(u, 2)? {
        ixs.clear();
    }
    let mut header = MessageHeader {
        num_required_signatures: signers,
        num_readonly_signed_accounts: readonly_signed,
        num_readonly_unsigned_accounts: readonly_unsigned,
    };
    if chance(u, 2)? {
        header.num_readonly_unsigned_accounts = u.arbitrary()?;
    }
    let blockhash = Hash::new_from_array(u.arbitrary()?);
    let message = match version {
        255 => VersionedMessage::Legacy(solana_message::legacy::Message {
            header,
            account_keys: keys,
            recent_blockhash: blockhash,
            instructions: ixs,
        }),
        0 => VersionedMessage::V0(solana_message::v0::Message {
            header,
            account_keys: keys,
            recent_blockhash: blockhash,
            instructions: ixs,
            address_table_lookups: lookups,
        }),
        _ => VersionedMessage::V1(solana_message::v1::Message {
            header,
            config: solana_message::v1::TransactionConfig::empty(),
            lifetime_specifier: blockhash,
            account_keys: keys,
            instructions: ixs,
        }),
    };
    let mut sigs = usize::from(signers);
    if chance(u, 3)? {
        sigs = pick(u, &[0usize, sigs + 1, sigs.saturating_sub(1)])?;
    }
    let signatures = (0..sigs)
        .map(|_| Ok(Signature::from(u.arbitrary::<[u8; 64]>()?)))
        .collect::<Result<Vec<_>>>()?;
    let tx = VersionedTransaction {
        signatures,
        message,
    };
    Ok(if version == 1 {
        match wincode::serialize(&tx) {
            Ok(b) => b,
            Err(_) => return Err(arbitrary::Error::IncorrectFormat),
        }
    } else {
        bincode::serialize(&tx).expect("serializable")
    })
}

/// 1..=4 lookup tables; the table usually covers every index the lookup uses.
fn lookups(u: &mut Unstructured, tables: &mut Tables) -> Result<Vec<MessageAddressTableLookup>> {
    let mut out = Vec::new();
    for _ in 0..u.int_in_range(0..=4)? {
        let key = synthetic_key(u)?;
        let index = |u: &mut Unstructured| -> Result<u8> {
            if chance(u, 95)? {
                u.int_in_range(0..=40)
            } else {
                pick(u, &[0u8, 254, 255])
            }
        };
        let writable = (0..u.int_in_range(0..=6)?)
            .map(|_| index(u))
            .collect::<Result<Vec<_>>>()?;
        let readonly = (0..u.int_in_range(0..=6)?)
            .map(|_| index(u))
            .collect::<Result<Vec<_>>>()?;
        let max = writable
            .iter()
            .chain(&readonly)
            .copied()
            .max()
            .map_or(0, |m| m as usize + 1);
        let len = if chance(u, 92)? {
            max.max(u.int_in_range(0..=48)?)
        } else {
            u.int_in_range(0..=max)?
        };
        if !chance(u, 2)? {
            let table = (0..len)
                .map(|i| Pubkey::new_from_array([200u8.wrapping_add(i as u8); 32]))
                .collect();
            tables.insert(key, table);
        }
        out.push(MessageAddressTableLookup {
            account_key: key,
            writable_indexes: writable,
            readonly_indexes: readonly,
        });
    }
    Ok(out)
}

/// ComputeBudget, System transfer, Token transferChecked, Memo, or random bytes.
fn instruction(
    u: &mut Unstructured,
    keys: &[Pubkey],
    programs: &[Pubkey],
    total: usize,
) -> Result<CompiledInstruction> {
    let program = pick(u, programs)?;
    let program_id_index = if chance(u, 97)? {
        keys.iter().position(|k| *k == program).unwrap_or(0) as u8
    } else {
        pick(u, &[0u8, (total.min(255)) as u8, 255])?
    };
    let name = program.to_string();
    let data = match name.as_str() {
        "ComputeBudget111111111111111111111111111111" => {
            if chance(u, 50)? {
                let mut d = vec![2];
                d.extend_from_slice(&pick(u, &[200_000u32, 1_400_000, 0, u32::MAX])?.to_le_bytes());
                d
            } else {
                let mut d = vec![3];
                d.extend_from_slice(&pick(u, &[1_000u64, 100_000, u64::MAX])?.to_le_bytes());
                d
            }
        }
        "11111111111111111111111111111111" => {
            let mut d = 2u32.to_le_bytes().to_vec();
            d.extend_from_slice(&pick(u, &[1u64, 5_000, 1_000_000_000, u64::MAX])?.to_le_bytes());
            d
        }
        "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA" => {
            let mut d = vec![12];
            d.extend_from_slice(&pick(u, &[1u64, 1_000_000, u64::MAX])?.to_le_bytes());
            d.push(pick(u, &[6u8, 9])?);
            d
        }
        "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr" => b"hello".to_vec(),
        _ => {
            let len = u.int_in_range(0..=48)?;
            (0..len)
                .map(|_| u.arbitrary::<u8>())
                .collect::<Result<_>>()?
        }
    };
    let accounts = (0..u.int_in_range(0..=5)?)
        .map(|_| {
            if chance(u, 97)? {
                u.int_in_range(0..=(total.max(1) - 1).min(255))
                    .map(|i| i as u8)
            } else {
                pick(u, &[total.min(255) as u8, 255])
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CompiledInstruction {
        program_id_index,
        accounts,
        data,
    })
}

/// `ui_token_amount` against Agave's `token_amount_to_ui_amount_v3` with no extensions.
fn ui_amount(u: &mut Unstructured) -> Result<()> {
    let amount = if chance(u, 85)? {
        pick(
            u,
            &[
                0u64,
                1,
                10,
                1_000_000,
                123_456_789,
                1 << 53,
                (1 << 53) + 1,
                u64::MAX,
            ],
        )?
    } else {
        u.arbitrary()?
    };
    let decimals = if chance(u, 90)? {
        pick(u, &[0u8, 2, 5, 6, 8, 9, 18, 19, 20, 28, 29])?
    } else {
        u.arbitrary()?
    };
    let cb = fuzz_api::ui_token_amount(amount, decimals);
    let agave =
        token_amount_to_ui_amount_v3(amount, &SplTokenAdditionalDataV2::with_decimals(decimals));
    assert_eq!(cb, agave, "{amount} {decimals}");
    Ok(())
}

/// `parse_feature_activated_at` against bincode's `Option<u64>`, as Agave reads `Feature`.
fn feature(u: &mut Unstructured) -> Result<()> {
    let len = pick(u, &[0usize, 1, 8, 9, 9, 9, 10, 64])?;
    let mut data = vec![0u8; len];
    u.fill_buffer(&mut data)?;
    if !data.is_empty() && chance(u, 80)? {
        data[0] = pick(u, &[0u8, 1])?;
    }
    let cb = fuzz_api::parse_feature_activated_at(&data);
    assert_eq!(cb.is_some(), data.len() >= 9 && data[0] != 0);
    // Known: a tag byte above 1 is `Some` here and a bincode error in Agave. Only the runtime
    // writes feature accounts, so the tag is always 0 or 1.
    if data.first().is_some_and(|t| *t <= 1) {
        let agave = bincode::deserialize::<Option<u64>>(&data).ok().flatten();
        assert_eq!(cb, agave);
    }
    Ok(())
}
