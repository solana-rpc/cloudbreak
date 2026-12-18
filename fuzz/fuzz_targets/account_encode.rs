//! Account encoding: Cloudbreak's getAccountInfo, gPA cache feed and simulateTransaction account
//! paths give the same `UiAccount` and errors as Agave's `get_encoded_account`, for every
//! encoding and data slice, over realistic layouts of the common account types.
#![no_main]

use std::collections::HashMap;
use std::io::Read;

use arbitrary::{Result, Unstructured};
use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use cloudbreak_api::fuzz_api;
use cloudbreak_core::utils::token::{MintState, is_token_program};
use cloudbreak_fuzz::{chance, pick};
use libfuzzer_sys::fuzz_target;
use solana_account::{Account, AccountSharedData, ReadableAccount};
use solana_account_decoder::parse_account_data::{
    AccountAdditionalDataV3, SplTokenAdditionalDataV2,
};
use solana_account_decoder::parse_token::get_token_account_mint;
use solana_account_decoder::{
    MAX_BASE58_BYTES, UiAccount, UiAccountData, UiAccountEncoding, UiDataSliceConfig,
    encode_ui_account,
};
use solana_program_option::COption;
use solana_program_pack::Pack;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::response::RpcKeyedAccount;
use solana_sdk_ids as ids;
use spl_token_2022_interface::extension::interest_bearing_mint::InterestBearingConfig;
use spl_token_2022_interface::extension::scaled_ui_amount::ScaledUiAmountConfig;
use spl_token_2022_interface::extension::{
    BaseStateWithExtensions, ExtensionType, StateWithExtensions,
};
use spl_token_interface::state::{Account as TokenAccount, AccountState, Mint};

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

const BLOCK_TIME: i64 = 1_765_000_000;
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const VALIDATOR_INFO: &str = "Va1idator1nfo111111111111111111111111111111";

struct Case {
    pubkey: Pubkey,
    account: AccountSharedData,
    /// Mint accounts by key, as the mint JOIN or the simulation fetch returns them.
    mints: HashMap<Pubkey, AccountSharedData>,
}

fn run(u: &mut Unstructured) -> Result<()> {
    let case = account_case(u)?;
    let encoding = encoding(u)?;
    let slice = data_slice(u, case.account.data().len())?;

    let cloudbreak = cloudbreak_get_account_info(&case, encoding, slice);
    let agave = agave_get_encoded_account(&case, encoding, slice, &case.mints);
    assert_eq!(
        json(&cloudbreak),
        json(&agave),
        "getAccountInfo differs from Agave"
    );
    let served = served_slice(&case, encoding, slice);
    if let Ok(ui) = &cloudbreak {
        check_round_trip(&case.account, ui, encoding, served);
    }

    // gPA rows are encoded from the borrowed row buffer, with the same mint data.
    let row = fuzz_api::RowAccount {
        lamports: case.account.lamports(),
        data: case.account.data(),
        owner: *case.account.owner(),
        executable: case.account.executable(),
        rent_epoch: case.account.rent_epoch(),
    };
    let mint_data = cloudbreak_mint_data(&case, encoding);
    let gpa = fuzz_api::check_account_data_len_for_encoding(
        encoding,
        slice,
        row.data.len(),
        &case.pubkey,
    )
    .map(|()| encode_ui_account(&case.pubkey, &row, encoding, mint_data, served))
    .map_err(|e| (e.to_numeric_code(), e.to_string()));
    assert_eq!(
        json(&gpa),
        json(&cloudbreak),
        "gPA row differs from getAccountInfo"
    );

    // The cache feed serves non-token programs only and never resolves mints.
    if !(encoding == UiAccountEncoding::JsonParsed && is_token_program(case.account.owner())) {
        let feed = fuzz_api::feed_encode(&case.pubkey, &case.account, encoding, slice);
        let expected = agave_encode_account(&case.account, &case.pubkey, encoding, slice)
            .ok()
            .map(|account| {
                serde_json::to_vec(&RpcKeyedAccount {
                    pubkey: case.pubkey.to_string(),
                    account,
                })
                .expect("serializable")
            });
        assert_eq!(feed, expected, "cache feed bytes differ from Agave");
    }

    // simulateTransaction encodes post-state accounts with no slice; base58 is rejected earlier.
    if !matches!(
        encoding,
        UiAccountEncoding::Binary | UiAccountEncoding::Base58
    ) {
        let extra =
            fuzz_api::simtx_additional_mint_data(&case.account, &case.mints, encoding, BLOCK_TIME);
        let sim = encode_ui_account(&case.pubkey, &case.account, encoding, extra, None);
        let agave = agave_get_encoded_account(&case, encoding, None, &case.mints)
            .expect("no size check without base58");
        assert_eq!(
            json(&Ok(sim)),
            json(&Ok(agave)),
            "simulation account differs"
        );
    }
    Ok(())
}

/// Mirrors `get_account_info.rs:100-132` (and `get_multiple_accounts.rs:118-150`).
fn cloudbreak_get_account_info(
    case: &Case,
    encoding: UiAccountEncoding,
    slice: Option<UiDataSliceConfig>,
) -> std::result::Result<UiAccount, (i32, String)> {
    let mint_data = cloudbreak_mint_data(case, encoding);
    fuzz_api::check_account_data_len_for_encoding(
        encoding,
        slice,
        case.account.data().len(),
        &case.pubkey,
    )
    .map_err(|e| (e.to_numeric_code(), e.to_string()))?;
    Ok(encode_ui_account(
        &case.pubkey,
        &case.account,
        encoding,
        mint_data,
        served_slice(case, encoding, slice),
    ))
}

/// Cloudbreak, like Agave, ignores dataSlice for token accounts in jsonParsed.
fn served_slice(
    case: &Case,
    encoding: UiAccountEncoding,
    slice: Option<UiDataSliceConfig>,
) -> Option<UiDataSliceConfig> {
    slice.filter(|_| {
        !(encoding == UiAccountEncoding::JsonParsed && is_token_program(case.account.owner()))
    })
}

fn cloudbreak_mint_data(
    case: &Case,
    encoding: UiAccountEncoding,
) -> Option<AccountAdditionalDataV3> {
    if encoding != UiAccountEncoding::JsonParsed || !is_token_program(case.account.owner()) {
        return None;
    }
    let mint = fuzz_api::token_mint_from_data(case.account.data())?;
    let data = case.mints.get(&mint).map(|m| m.data()).unwrap_or(&[]);
    MintState::from_mint(&mint, data).map(|m| m.additional_data(BLOCK_TIME))
}

/// Agave 4.5.0 `get_encoded_account` (`rpc/src/rpc.rs:2834-2855`) and `get_parsed_token_account`
/// (`rpc/src/parsed_token_accounts.rs:23-48`), with the bank replaced by `mints`.
fn agave_get_encoded_account(
    case: &Case,
    encoding: UiAccountEncoding,
    slice: Option<UiDataSliceConfig>,
    mints: &HashMap<Pubkey, AccountSharedData>,
) -> std::result::Result<UiAccount, (i32, String)> {
    let account = &case.account;
    if spl_generic_token::is_known_spl_token_id(account.owner())
        && encoding == UiAccountEncoding::JsonParsed
    {
        let additional = get_token_account_mint(account.data())
            .and_then(|mint| mints.get(&mint))
            .and_then(|mint| agave_additional_mint_data(mint.data()))
            .map(|data| AccountAdditionalDataV3 {
                spl_token_additional_data: Some(data),
            });
        return Ok(encode_ui_account(
            &case.pubkey,
            account,
            UiAccountEncoding::JsonParsed,
            additional,
            None,
        ));
    }
    agave_encode_account(account, &case.pubkey, encoding, slice)
}

/// Agave 4.5.0 `encode_account` (`rpc/src/rpc.rs:2857-2880`).
fn agave_encode_account(
    account: &AccountSharedData,
    pubkey: &Pubkey,
    encoding: UiAccountEncoding,
    slice: Option<UiDataSliceConfig>,
) -> std::result::Result<UiAccount, (i32, String)> {
    let len = account.data().len();
    if (encoding == UiAccountEncoding::Binary || encoding == UiAccountEncoding::Base58)
        && slice
            .map(|s| s.length.min(len.saturating_sub(s.offset)))
            .unwrap_or(len)
            > MAX_BASE58_BYTES
    {
        let message = format!(
            "Encoded binary (base 58) data should be less than {MAX_BASE58_BYTES} bytes, please \
             use Base64 encoding."
        );
        return Err((-32600, message));
    }
    Ok(encode_ui_account(pubkey, account, encoding, None, slice))
}

/// Agave 4.5.0 `get_additional_mint_data` (`rpc/src/parsed_token_accounts.rs:107-130`).
fn agave_additional_mint_data(data: &[u8]) -> Option<SplTokenAdditionalDataV2> {
    let mint = StateWithExtensions::<spl_token_2022_interface::state::Mint>::unpack(data).ok()?;
    Some(SplTokenAdditionalDataV2 {
        decimals: mint.base.decimals,
        interest_bearing_config: mint
            .get_extension::<InterestBearingConfig>()
            .map(|x| (*x, BLOCK_TIME))
            .ok(),
        scaled_ui_amount_config: mint
            .get_extension::<ScaledUiAmountConfig>()
            .map(|x| (*x, BLOCK_TIME))
            .ok(),
    })
}

fn json(r: &std::result::Result<UiAccount, (i32, String)>) -> serde_json::Value {
    match r {
        Ok(ui) => serde_json::to_value(ui).expect("serializable"),
        Err((code, msg)) => serde_json::json!({ "code": code, "message": msg }),
    }
}

/// `space` is the full length, and the binary encodings decode back to the sliced data.
fn check_round_trip(
    account: &AccountSharedData,
    ui: &UiAccount,
    encoding: UiAccountEncoding,
    slice: Option<UiDataSliceConfig>,
) {
    let data = account.data();
    assert_eq!(ui.space, Some(data.len() as u64));
    assert_eq!(ui.lamports, account.lamports());
    assert_eq!(ui.rent_epoch, account.rent_epoch());
    let sliced = reference_slice(data, slice);
    let decoded = match (&ui.data, encoding) {
        (UiAccountData::LegacyBinary(s), UiAccountEncoding::Binary) => {
            bs58::decode(s).into_vec().expect("valid base58")
        }
        (UiAccountData::Binary(s, UiAccountEncoding::Base58), UiAccountEncoding::Base58) => {
            bs58::decode(s).into_vec().expect("valid base58")
        }
        (UiAccountData::Binary(s, UiAccountEncoding::Base64), _) => {
            BASE64_STANDARD.decode(s).expect("valid base64")
        }
        (
            UiAccountData::Binary(s, UiAccountEncoding::Base64Zstd),
            UiAccountEncoding::Base64Zstd,
        ) => {
            let zstd = BASE64_STANDARD.decode(s).expect("valid base64");
            let mut out = Vec::new();
            zstd::stream::read::Decoder::new(zstd.as_slice())
                .and_then(|mut d| d.read_to_end(&mut out))
                .expect("valid zstd frame");
            out
        }
        (UiAccountData::Json(parsed), UiAccountEncoding::JsonParsed) => {
            assert_eq!(parsed.space, data.len() as u64);
            return;
        }
        (other, _) => panic!("unexpected data shape {other:?} for {encoding:?}"),
    };
    assert_eq!(decoded, sliced, "decoded data is not the sliced data");
}

fn reference_slice(data: &[u8], slice: Option<UiDataSliceConfig>) -> &[u8] {
    match slice {
        None => data,
        Some(s) if s.offset >= data.len() => &[],
        Some(s) => &data[s.offset..s.offset + s.length.min(data.len() - s.offset)],
    }
}

/// jsonParsed 45 %, base64 30 %, base64+zstd 12 %, base58 8 %, binary 5 %.
fn encoding(u: &mut Unstructured) -> Result<UiAccountEncoding> {
    let roll = u.int_in_range(0..=99u8)?;
    Ok(match roll {
        0..45 => UiAccountEncoding::JsonParsed,
        45..75 => UiAccountEncoding::Base64,
        75..87 => UiAccountEncoding::Base64Zstd,
        87..95 => UiAccountEncoding::Base58,
        _ => UiAccountEncoding::Binary,
    })
}

/// No slice 70 %, the slices clients send 20 %, past-the-end and huge 10 %.
fn data_slice(u: &mut Unstructured, len: usize) -> Result<Option<UiDataSliceConfig>> {
    let roll = u.int_in_range(0..=99u8)?;
    let (offset, length) = if roll < 70 {
        return Ok(None);
    } else if roll < 90 {
        pick(
            u,
            &[
                (0, 0),
                (0, 32),
                (32, 32),
                (64, 8),
                (0, 8),
                (8, 32),
                (44, 1),
                (0, 128),
                (0, 129),
            ],
        )?
    } else {
        let edges = [
            0,
            1,
            127,
            128,
            129,
            len.saturating_sub(1),
            len,
            len + 1,
            u32::MAX as usize,
            usize::MAX - 1,
            usize::MAX,
        ];
        (pick(u, &edges)?, pick(u, &edges)?)
    };
    Ok(Some(UiDataSliceConfig { offset, length }))
}

fn synthetic_key(u: &mut Unstructured) -> Result<Pubkey> {
    // A small pool makes mints and authorities repeat, as on mainnet.
    if chance(u, 70)? {
        Ok(Pubkey::new_from_array([u.int_in_range(1..=16u8)?; 32]))
    } else {
        Ok(Pubkey::new_from_array(u.arbitrary()?))
    }
}

fn lamports(u: &mut Unstructured) -> Result<u64> {
    pick(
        u,
        &[
            0,
            890_880,
            1_461_600,
            2_039_280,
            1_000_000_000,
            27_074_400,
            u64::MAX,
        ],
    )
}

fn account(
    owner: Pubkey,
    lamports: u64,
    data: Vec<u8>,
    executable: bool,
    rent_epoch: u64,
) -> AccountSharedData {
    AccountSharedData::from(Account {
        lamports,
        data,
        owner,
        executable,
        rent_epoch,
    })
}

fn account_case(u: &mut Unstructured) -> Result<Case> {
    let mut pubkey = synthetic_key(u)?;
    let mut mints = HashMap::new();
    // The chain's native mint: Cloudbreak hardcodes it, Agave reads this account.
    let native = Mint {
        decimals: spl_token_interface::native_mint::DECIMALS,
        is_initialized: true,
        ..Mint::default()
    };
    let mut native_data = vec![0u8; Mint::LEN];
    Mint::pack_into_slice(&native, &mut native_data);
    mints.insert(
        spl_token_interface::native_mint::id(),
        account(
            spl_token_interface::id(),
            1_000_000_000,
            native_data,
            false,
            u64::MAX,
        ),
    );
    let rent_epoch = pick(u, &[u64::MAX, u64::MAX, u64::MAX, 0, 361, u64::MAX - 1])?;
    let roll = u.int_in_range(0..=99u8)?;
    let (owner, data, executable) = match roll {
        0..25 => {
            let mint = mint_key(u)?;
            add_mint(u, &mut mints, mint, spl_token_interface::id())?;
            (
                spl_token_interface::id(),
                token_account(u, mint, None)?,
                false,
            )
        }
        25..35 => {
            let mint = mint_key(u)?;
            add_mint(u, &mut mints, mint, spl_token_2022_interface::id())?;
            let exts = account_extensions(u)?;
            (
                spl_token_2022_interface::id(),
                token_account(u, mint, Some(exts))?,
                false,
            )
        }
        35..43 => {
            pubkey = mint_key(u)?;
            let decimals = decimals(u)?;
            (spl_token_interface::id(), legacy_mint(u, decimals)?, false)
        }
        43..50 => {
            pubkey = mint_key(u)?;
            (spl_token_2022_interface::id(), token_2022_mint(u)?, false)
        }
        50..58 => (ids::system_program::ID, system_data(u)?, false),
        58..64 => (ids::stake::ID, stake_data(u)?, false),
        64..69 => (ids::vote::ID, vote_data(u)?, false),
        69..71 => {
            if chance(u, 30)? {
                pubkey = ids::stake::config::ID;
            }
            (ids::config::ID, config_data(u, &pubkey)?, false)
        }
        71..76 => {
            let (key, data) = sysvar(u)?;
            pubkey = key;
            (ids::sysvar::ID, data, false)
        }
        76..82 => {
            let (data, executable) = upgradeable_loader_data(u)?;
            (ids::bpf_loader_upgradeable::ID, data, executable)
        }
        82..87 => (ids::address_lookup_table::ID, lookup_table_data(u)?, false),
        87..95 => (
            cloudbreak_fuzz::program(u)?,
            cloudbreak_fuzz::account_data(u)?,
            false,
        ),
        _ => {
            let owner = pick(
                u,
                &[
                    spl_token_interface::id(),
                    spl_token_2022_interface::id(),
                    ids::stake::ID,
                    ids::vote::ID,
                    ids::sysvar::ID,
                    ids::config::ID,
                    ids::address_lookup_table::ID,
                    ids::bpf_loader_upgradeable::ID,
                    ids::system_program::ID,
                ],
            )?;
            if owner == ids::sysvar::ID {
                pubkey = sysvar(u)?.0;
                if pubkey == ids::sysvar::slot_history::ID {
                    pubkey = ids::sysvar::clock::ID;
                }
            }
            (owner, raw_data(u)?, chance(u, 10)?)
        }
    };
    let mut data = data;
    if chance(u, 3)? {
        // A truncated or padded layout.
        let len = u.int_in_range(0..=data.len() + 64)?;
        data.resize(len, 0);
    }
    Ok(Case {
        pubkey,
        account: account(owner, lamports(u)?, data, executable, rent_epoch),
        mints,
    })
}

/// Raw bytes: mostly small, sometimes around the base58 limit, rarely large.
fn raw_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    let roll = u.int_in_range(0..=99u8)?;
    let len = if roll < 80 {
        pick(
            u,
            &[
                0usize, 1, 8, 32, 36, 45, 56, 80, 82, 127, 128, 129, 165, 166, 200, 3_762,
            ],
        )?
    } else if roll < 99 {
        u.int_in_range(0..=65_536)?
    } else {
        pick(u, &[1_048_576usize, 10 * 1_048_576])?
    };
    let mut data = vec![0u8; len];
    let fill = len.min(u.len());
    u.fill_buffer(&mut data[..fill])?;
    Ok(data)
}

fn mint_key(u: &mut Unstructured) -> Result<Pubkey> {
    Ok(match u.int_in_range(0..=9u8)? {
        0..3 => USDC.parse().expect("valid"),
        3..5 => spl_token_interface::native_mint::id(),
        _ => synthetic_key(u)?,
    })
}

fn decimals(u: &mut Unstructured) -> Result<u8> {
    pick(u, &[6u8, 6, 9, 9, 0, 2, 5, 8, 18, 19, 20, 28, 29, 255])
}

/// The mint row: valid 80 %, missing 10 %, not a mint 10 %. The native mint is always real.
fn add_mint(
    u: &mut Unstructured,
    mints: &mut HashMap<Pubkey, AccountSharedData>,
    mint: Pubkey,
    program: Pubkey,
) -> Result<()> {
    if mint == spl_token_interface::native_mint::id() {
        return Ok(());
    }
    let roll = u.int_in_range(0..=9u8)?;
    let data = match roll {
        0..8 if program == spl_token_2022_interface::id() && chance(u, 60)? => token_2022_mint(u)?,
        0..8 => {
            let d = decimals(u)?;
            legacy_mint(u, d)?
        }
        8 => return Ok(()),
        _ => raw_data(u)?,
    };
    mints.insert(mint, account(program, 1_461_600, data, false, u64::MAX));
    Ok(())
}

fn coption_key(u: &mut Unstructured, percent: u8) -> Result<COption<Pubkey>> {
    Ok(if chance(u, percent)? {
        COption::Some(synthetic_key(u)?)
    } else {
        COption::None
    })
}

fn legacy_mint(u: &mut Unstructured, decimals: u8) -> Result<Vec<u8>> {
    let mint = Mint {
        mint_authority: coption_key(u, 60)?,
        supply: pick(
            u,
            &[0u64, 1_000_000_000_000, 9_000_000_000_000_000, u64::MAX],
        )?,
        decimals,
        is_initialized: !chance(u, 3)?,
        freeze_authority: coption_key(u, 40)?,
    };
    let mut data = vec![0u8; Mint::LEN];
    Mint::pack_into_slice(&mint, &mut data);
    Ok(data)
}

fn token_account(u: &mut Unstructured, mint: Pubkey, exts: Option<Vec<u8>>) -> Result<Vec<u8>> {
    let native = mint == spl_token_interface::native_mint::id();
    let state = match u.int_in_range(0..=99u8)? {
        0..95 => AccountState::Initialized,
        95..98 => AccountState::Frozen,
        _ => AccountState::Uninitialized,
    };
    let account = TokenAccount {
        mint,
        owner: synthetic_key(u)?,
        amount: pick(
            u,
            &[
                0u64,
                1,
                1_000_000,
                123_456_789,
                1 << 53,
                (1 << 53) + 1,
                u64::MAX,
            ],
        )?,
        delegate: coption_key(u, 10)?,
        state,
        is_native: if native {
            COption::Some(2_039_280)
        } else {
            COption::None
        },
        delegated_amount: pick(u, &[0u64, 1, u64::MAX])?,
        close_authority: coption_key(u, 5)?,
    };
    let mut data = vec![0u8; TokenAccount::LEN];
    TokenAccount::pack_into_slice(&account, &mut data);
    if let Some(exts) = exts {
        data.push(2); // AccountType::Account
        data.extend_from_slice(&exts);
    }
    Ok(data)
}

fn tlv(out: &mut Vec<u8>, ty: ExtensionType, body: &[u8]) {
    out.extend_from_slice(&(ty as u16).to_le_bytes());
    out.extend_from_slice(&(body.len() as u16).to_le_bytes());
    out.extend_from_slice(body);
}

fn fuzz_body(u: &mut Unstructured, len: usize) -> Result<Vec<u8>> {
    let mut body = vec![0u8; len];
    let fill = len.min(u.len());
    u.fill_buffer(&mut body[..fill])?;
    Ok(body)
}

/// Token-2022 account extensions: immutable owner first, as the ATA program creates them.
fn account_extensions(u: &mut Unstructured) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if chance(u, 85)? {
        tlv(&mut out, ExtensionType::ImmutableOwner, &[]);
    }
    for _ in 0..u.int_in_range(0..=2)? {
        match u.int_in_range(0..=9u8)? {
            0..4 => {
                let fee = pick(u, &[0u64, 1, 5_000, u64::MAX])?;
                tlv(
                    &mut out,
                    ExtensionType::TransferFeeAmount,
                    &fee.to_le_bytes(),
                );
            }
            4..6 => tlv(
                &mut out,
                ExtensionType::MemoTransfer,
                &[pick(u, &[0u8, 1, 2])?],
            ),
            6 => tlv(&mut out, ExtensionType::CpiGuard, &[pick(u, &[0u8, 1])?]),
            7 => tlv(
                &mut out,
                ExtensionType::TransferHookAccount,
                &[pick(u, &[0u8, 1])?],
            ),
            8 => tlv(&mut out, ExtensionType::NonTransferableAccount, &[]),
            _ => {
                let body = {
                    let n = u.int_in_range(0..=40)?;
                    fuzz_body(u, n)?
                };
                out.extend_from_slice(&u.arbitrary::<u16>()?.to_le_bytes());
                out.extend_from_slice(&(body.len() as u16).to_le_bytes());
                out.extend_from_slice(&body);
            }
        }
    }
    Ok(out)
}

/// A Token-2022 mint with 0..=3 extensions, including the ones that change UI amounts.
fn token_2022_mint(u: &mut Unstructured) -> Result<Vec<u8>> {
    let d = decimals(u)?;
    let mut data = legacy_mint(u, d)?;
    if chance(u, 15)? {
        return Ok(data);
    }
    data.resize(165, 0);
    data.push(1); // AccountType::Mint
    for _ in 0..u.int_in_range(0..=3)? {
        match u.int_in_range(0..=99u8)? {
            0..20 => {
                let mut body = fuzz_body(u, 56)?;
                let rates = [
                    1.0f64,
                    0.5,
                    2.0,
                    1e-9,
                    0.0,
                    -1.0,
                    f64::NAN,
                    f64::INFINITY,
                    1e308,
                ];
                body[32..40].copy_from_slice(&pick(u, &rates)?.to_le_bytes());
                body[48..56].copy_from_slice(&pick(u, &rates)?.to_le_bytes());
                tlv(&mut data, ExtensionType::ScaledUiAmount, &body);
            }
            20..40 => {
                let mut body = fuzz_body(u, 52)?;
                let rates = [0i16, 500, -500, i16::MAX, i16::MIN];
                body[32..40].copy_from_slice(&1_700_000_000i64.to_le_bytes());
                body[40..42].copy_from_slice(&pick(u, &rates)?.to_le_bytes());
                body[50..52].copy_from_slice(&pick(u, &rates)?.to_le_bytes());
                tlv(&mut data, ExtensionType::InterestBearingConfig, &body);
            }
            40..55 => tlv(
                &mut data,
                ExtensionType::MetadataPointer,
                &fuzz_body(u, 64)?,
            ),
            55..70 => tlv(&mut data, ExtensionType::TokenMetadata, &token_metadata(u)?),
            70..78 => tlv(
                &mut data,
                ExtensionType::MintCloseAuthority,
                &fuzz_body(u, 32)?,
            ),
            78..84 => tlv(
                &mut data,
                ExtensionType::TransferFeeConfig,
                &fuzz_body(u, 108)?,
            ),
            84..88 => tlv(
                &mut data,
                ExtensionType::PermanentDelegate,
                &fuzz_body(u, 32)?,
            ),
            88..91 => tlv(&mut data, ExtensionType::NonTransferable, &[]),
            91..94 => tlv(
                &mut data,
                ExtensionType::DefaultAccountState,
                &[pick(u, &[0u8, 1, 2, 3])?],
            ),
            94..96 => tlv(&mut data, ExtensionType::Pausable, &fuzz_body(u, 33)?),
            _ => {
                let body = {
                    let n = u.int_in_range(0..=64)?;
                    fuzz_body(u, n)?
                };
                data.extend_from_slice(&u.arbitrary::<u16>()?.to_le_bytes());
                data.extend_from_slice(&(body.len() as u16).to_le_bytes());
                data.extend_from_slice(&body);
            }
        }
    }
    Ok(data)
}

/// Borsh `TokenMetadata`: update authority, mint, name, symbol, uri, additional pairs.
fn token_metadata(u: &mut Unstructured) -> Result<Vec<u8>> {
    let mut out = fuzz_body(u, 64)?;
    let strings = [
        "",
        "USD Coin",
        "USDC",
        "https://example.com/meta.json",
        "ü€😀",
        "\"\\\u{0}",
    ];
    let push = |out: &mut Vec<u8>, s: &str| {
        out.extend_from_slice(&(s.len() as u32).to_le_bytes());
        out.extend_from_slice(s.as_bytes());
    };
    for _ in 0..3 {
        let s = pick(u, &strings)?;
        push(&mut out, s);
    }
    let pairs = u.int_in_range(0..=2u32)?;
    out.extend_from_slice(&pairs.to_le_bytes());
    for _ in 0..pairs {
        let (k, v) = (pick(u, &strings)?, pick(u, &strings)?);
        push(&mut out, k);
        push(&mut out, v);
    }
    if chance(u, 5)? {
        let len = out.len();
        out[64..68].copy_from_slice(&(u32::MAX - len as u32).to_le_bytes());
    }
    Ok(out)
}

/// A wallet (empty data) 60 %, a nonce account 35 %, raw 5 %.
fn system_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    let roll = u.int_in_range(0..=99u8)?;
    if roll < 60 {
        return Ok(Vec::new());
    }
    if roll >= 95 {
        return raw_data(u);
    }
    // Versions (u32), State (u32), authority, durable nonce, lamports per signature.
    let mut data = Vec::with_capacity(80);
    data.extend_from_slice(&pick(u, &[1u32, 1, 1, 0, 2])?.to_le_bytes());
    data.extend_from_slice(&pick(u, &[1u32, 1, 1, 0, 2])?.to_le_bytes());
    data.extend_from_slice(&synthetic_key(u)?.to_bytes());
    data.extend_from_slice(&u.arbitrary::<[u8; 32]>()?);
    data.extend_from_slice(&pick(u, &[5_000u64, 0, u64::MAX])?.to_le_bytes());
    Ok(data)
}

/// `StakeStateV2` laid out by hand: tag, meta, delegation, credits, flags, zero padding to 200.
fn stake_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    let tag = pick(u, &[2u32, 2, 2, 1, 0, 3, 4])?;
    let mut data = Vec::with_capacity(200);
    data.extend_from_slice(&tag.to_le_bytes());
    if tag == 1 || tag == 2 {
        data.extend_from_slice(&2_282_880u64.to_le_bytes());
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
        data.extend_from_slice(&pick(u, &[0i64, 1_700_000_000, i64::MIN])?.to_le_bytes());
        data.extend_from_slice(&pick(u, &[0u64, 800, u64::MAX])?.to_le_bytes());
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
    }
    if tag == 2 {
        let epochs = [0u64, 500, 800, u64::MAX];
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
        data.extend_from_slice(&pick(u, &[1_000_000_000u64, 0, u64::MAX])?.to_le_bytes());
        data.extend_from_slice(&pick(u, &epochs)?.to_le_bytes());
        data.extend_from_slice(&pick(u, &epochs)?.to_le_bytes());
        data.extend_from_slice(&pick(u, &[0.25f64, 0.09, f64::NAN])?.to_le_bytes());
        data.extend_from_slice(&pick(u, &[0u64, 123_456, u64::MAX])?.to_le_bytes());
        data.push(pick(u, &[0u8, 1, 2])?);
    }
    data.resize(200, 0);
    Ok(data)
}

/// A V3 vote state serialized by the vote interface 90 %, a raw tag and bytes 10 %.
fn vote_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    use solana_vote_interface::state::{
        LandedVote, Lockout, VoteInit, VoteStateV3, VoteStateVersions,
    };
    if chance(u, 10)? {
        let mut data = raw_data(u)?;
        if data.len() >= 4 {
            data[..4].copy_from_slice(&pick(u, &[0u32, 1, 2, 3, 4])?.to_le_bytes());
        }
        return Ok(data);
    }
    let init = VoteInit {
        node_pubkey: synthetic_key(u)?,
        authorized_voter: synthetic_key(u)?,
        authorized_withdrawer: synthetic_key(u)?,
        commission: pick(u, &[0u8, 5, 10, 100, 255])?,
    };
    let clock = solana_clock::Clock {
        epoch: pick(u, &[0u64, 800, u64::MAX])?,
        ..Default::default()
    };
    let mut state = VoteStateV3::new(&init, &clock);
    let base = pick(u, &[0u64, 380_000_000, u64::MAX - 64])?;
    for i in 0..u.int_in_range(0..=31u64)? {
        state.votes.push_back(LandedVote {
            latency: u.arbitrary()?,
            lockout: Lockout::new_with_confirmation_count(base + i, (31 - i) as u32),
        });
    }
    state.root_slot = if chance(u, 80)? { Some(base) } else { None };
    for e in 0..u.int_in_range(0..=64u64)? {
        state
            .epoch_credits
            .push((e, e * 1_000, e.saturating_sub(1) * 1_000));
    }
    let mut data = vec![0u8; VoteStateV3::size_of()];
    VoteStateV3::serialize(&VoteStateVersions::new_v3(state), &mut data).expect("fits");
    Ok(data)
}

/// Stake config or validator info: `ConfigKeys` (short vec of key, signer), then the state.
fn config_data(u: &mut Unstructured, pubkey: &Pubkey) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    if *pubkey == ids::stake::config::ID {
        data.push(0);
        data.extend_from_slice(&pick(u, &[0.25f64, 0.09, f64::NAN])?.to_le_bytes());
        data.push(pick(u, &[12u8, 0, 255])?);
        return Ok(data);
    }
    if chance(u, 10)? {
        return raw_data(u);
    }
    data.push(2);
    data.extend_from_slice(&VALIDATOR_INFO.parse::<Pubkey>().expect("valid").to_bytes());
    data.push(0);
    data.extend_from_slice(&synthetic_key(u)?.to_bytes());
    data.push(1);
    let info = pick(
        u,
        &[
            r#"{"name":"Validator"}"#,
            r#"{"name":"V","website":"https://example.com","details":"x","keybaseUsername":"k"}"#,
            r#"{}"#,
            r#"not json"#,
            r#"{"name":1}"#,
        ],
    )?;
    data.extend_from_slice(&(info.len() as u64).to_le_bytes());
    data.extend_from_slice(info.as_bytes());
    Ok(data)
}

/// A sysvar key and realistic bincode data for it.
fn sysvar(u: &mut Unstructured) -> Result<(Pubkey, Vec<u8>)> {
    use ids::sysvar;
    let mut data = Vec::new();
    let key = match u.int_in_range(0..=8u8)? {
        0 => {
            for v in [380_000_000u64, 1_700_000_000, 880, 881, 1_765_000_000] {
                data.extend_from_slice(&v.to_le_bytes());
            }
            sysvar::clock::ID
        }
        1 => {
            data.extend_from_slice(&3_480u64.to_le_bytes());
            data.extend_from_slice(&2.0f64.to_le_bytes());
            data.push(50);
            sysvar::rent::ID
        }
        2 => {
            for v in [432_000u64, 432_000] {
                data.extend_from_slice(&v.to_le_bytes());
            }
            data.push(pick(u, &[0u8, 1, 2])?);
            for v in [14u64, 524_256] {
                data.extend_from_slice(&v.to_le_bytes());
            }
            sysvar::epoch_schedule::ID
        }
        3 => {
            let n = u.int_in_range(0..=512u64)?;
            data.extend_from_slice(&n.to_le_bytes());
            for i in 0..n.min(16) {
                data.extend_from_slice(&(380_000_000 - i).to_le_bytes());
                data.extend_from_slice(&[i as u8; 32]);
            }
            sysvar::slot_hashes::ID
        }
        4 => {
            let n = u.int_in_range(0..=4u64)?;
            data.extend_from_slice(&n.to_le_bytes());
            for i in 0..n {
                for v in [880 - i, 400_000_000_000_000_000, 1_000, u64::MAX] {
                    data.extend_from_slice(&v.to_le_bytes());
                }
            }
            sysvar::stake_history::ID
        }
        5 => {
            data.extend_from_slice(&pick(u, &[0u64, 380_000_000, u64::MAX])?.to_le_bytes());
            sysvar::last_restart_slot::ID
        }
        6 => {
            data = fuzz_body(u, 81)?;
            data[80] = pick(u, &[0u8, 1, 2])?;
            sysvar::epoch_rewards::ID
        }
        7 => {
            // Only the runtime writes it; Agave's decoder panics on a short bit vector.
            let mut history = solana_slot_history::SlotHistory::default();
            history.add(pick(u, &[1u64, 380_000_000])?);
            data = wincode::serialize(&history).expect("serializable");
            sysvar::slot_history::ID
        }
        _ => {
            data = raw_data(u)?;
            pick(
                u,
                &[
                    sysvar::recent_blockhashes::ID,
                    sysvar::fees::ID,
                    sysvar::instructions::ID,
                ],
            )?
        }
    };
    Ok((key, data))
}

/// Upgradeable loader state: program 40 %, programdata 35 %, buffer 15 %, other 10 %.
fn upgradeable_loader_data(u: &mut Unstructured) -> Result<(Vec<u8>, bool)> {
    let mut data = Vec::new();
    let roll = u.int_in_range(0..=99u8)?;
    let executable = if roll < 40 {
        data.extend_from_slice(&2u32.to_le_bytes());
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
        true
    } else if roll < 75 {
        data.extend_from_slice(&3u32.to_le_bytes());
        data.extend_from_slice(&pick(u, &[0u64, 380_000_000, u64::MAX])?.to_le_bytes());
        push_option_key(u, &mut data)?;
        data.extend_from_slice(&raw_data(u)?);
        false
    } else if roll < 90 {
        data.extend_from_slice(&1u32.to_le_bytes());
        push_option_key(u, &mut data)?;
        data.extend_from_slice(&raw_data(u)?);
        false
    } else {
        data = raw_data(u)?;
        if data.len() >= 4 {
            data[..4].copy_from_slice(&pick(u, &[0u32, 4, u32::MAX])?.to_le_bytes());
        }
        false
    };
    Ok((data, executable))
}

fn push_option_key(u: &mut Unstructured, data: &mut Vec<u8>) -> Result<()> {
    if chance(u, 80)? {
        data.push(1);
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
    } else {
        data.push(pick(u, &[0u8, 2])?);
    }
    Ok(())
}

/// `LookupTableMeta` (56 bytes) and 0..=64 addresses, sometimes with a ragged tail.
fn lookup_table_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    data.extend_from_slice(&pick(u, &[1u32, 1, 1, 0, 2])?.to_le_bytes());
    data.extend_from_slice(&pick(u, &[u64::MAX, u64::MAX, 380_000_000])?.to_le_bytes());
    data.extend_from_slice(&pick(u, &[380_000_000u64, 0])?.to_le_bytes());
    data.push(pick(u, &[0u8, 10, 255])?);
    push_option_key(u, &mut data)?;
    data.resize(56, 0);
    for _ in 0..u.int_in_range(0..=64)? {
        data.extend_from_slice(&synthetic_key(u)?.to_bytes());
    }
    if chance(u, 5)? {
        data.extend_from_slice(&{
            let n = u.int_in_range(1..=31)?;
            fuzz_body(u, n)?
        });
    }
    Ok(data)
}
