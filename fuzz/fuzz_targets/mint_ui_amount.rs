//! Mint parsing and UI amounts: no panic on any mint bytes, and the amount fields stay exact.
#![no_main]

use arbitrary::{Result, Unstructured};
use cloudbreak_core::utils::token::MintState;
use cloudbreak_fuzz::{chance, pick};
use libfuzzer_sys::fuzz_target;
use solana_account_decoder::parse_token::token_amount_to_ui_amount_v3;
use solana_pubkey::Pubkey;
use spl_token_2022_interface::extension::{ExtensionType, StateWithExtensions};
use spl_token_2022_interface::state::Mint;

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

const NATIVE_MINT: &str = "So11111111111111111111111111111111111111112";
const MINT_LEN: usize = 82;
const ACCOUNT_TYPE_OFFSET: usize = 165;

fn run(u: &mut Unstructured) -> Result<()> {
    let key: Pubkey = if chance(u, 10)? {
        NATIVE_MINT.parse().expect("valid native mint")
    } else {
        Pubkey::new_from_array(u.arbitrary()?)
    };
    let data = mint_bytes(u)?;
    let amount =
        pick(u, &[0u64, 1, 1_000_000, 1_000_000_000, u64::MAX]).or_else(|_| u.arbitrary())?;
    let block_time = pick(u, &[1_765_000_000i64, 0, -1, i64::MIN, i64::MAX])?;

    let state = MintState::from_mint(&key, &data);
    if key.to_string() != NATIVE_MINT {
        assert_eq!(
            state.is_some(),
            StateWithExtensions::<Mint>::unpack(&data).is_ok()
        );
    }
    let Some(state) = state else { return Ok(()) };
    let additional = state.additional_data(block_time);
    let token_data = additional
        .spl_token_additional_data
        .as_ref()
        .expect("always set");
    let ui = token_amount_to_ui_amount_v3(amount, token_data);
    assert_eq!(ui.amount, amount.to_string());
    assert_eq!(ui.decimals, state.decimals);
    Ok(())
}

/// A legacy mint 50 %, a Token-2022 mint with extensions 40 %, raw bytes 10 %.
fn mint_bytes(u: &mut Unstructured) -> Result<Vec<u8>> {
    let roll = u.int_in_range(0..=99u8)?;
    if roll >= 90 {
        let len = pick(u, &[0usize, 81, 82, 83, 165, 166, 170, 300])?;
        let mut data = vec![0u8; len];
        u.fill_buffer(&mut data)?;
        return Ok(data);
    }
    let mut data = vec![0u8; MINT_LEN];
    if chance(u, 70)? {
        data[0] = 1; // mint authority present
        u.fill_buffer(&mut data[4..36])?;
    }
    data[36..44].copy_from_slice(&pick(u, &[0u64, 1_000_000_000_000, u64::MAX])?.to_le_bytes());
    data[44] = pick(u, &[6u8, 9, 9, 0, 2, 5, 8, 18, 28, 29, 255])?;
    data[45] = if chance(u, 95)? {
        1
    } else {
        pick(u, &[0u8, 2, 255])?
    };
    if roll < 50 {
        return Ok(data);
    }

    data.resize(ACCOUNT_TYPE_OFFSET, 0);
    data.push(if chance(u, 95)? {
        1
    } else {
        pick(u, &[0u8, 2, 255])?
    });
    for _ in 0..u.int_in_range(0..=3)? {
        let (ty, body) = extension(u)?;
        data.extend_from_slice(&ty.to_le_bytes());
        data.extend_from_slice(&(body.len() as u16).to_le_bytes());
        data.extend_from_slice(&body);
    }
    if chance(u, 5)? {
        let cut = u.int_in_range(0..=data.len())?;
        data.truncate(cut);
    }
    Ok(data)
}

/// Extensions that change UI amounts, plus close authority and malformed entries.
fn extension(u: &mut Unstructured) -> Result<(u16, Vec<u8>)> {
    let roll = u.int_in_range(0..=99u8)?;
    let ty = if roll < 35 {
        ExtensionType::InterestBearingConfig
    } else if roll < 70 {
        ExtensionType::ScaledUiAmount
    } else if roll < 90 {
        ExtensionType::MintCloseAuthority
    } else {
        let len = u.int_in_range(0..=64)?;
        let mut body = vec![0u8; len];
        u.fill_buffer(&mut body)?;
        return Ok((u.arbitrary()?, body));
    };
    let len = match ty {
        ExtensionType::InterestBearingConfig => 52,
        ExtensionType::ScaledUiAmount => 56,
        _ => 32,
    };
    let mut body = vec![0u8; len];
    u.fill_buffer(&mut body)?;
    if ty == ExtensionType::ScaledUiAmount && chance(u, 80)? {
        // authority (32), multiplier f64, effective timestamp i64, new multiplier f64
        let multipliers = [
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
        body[32..40].copy_from_slice(&pick(u, &multipliers)?.to_le_bytes());
        body[48..56].copy_from_slice(&pick(u, &multipliers)?.to_le_bytes());
    }
    if ty == ExtensionType::InterestBearingConfig && chance(u, 80)? {
        // authority (32), init ts i64, average rate i16, last update ts i64, current rate i16
        body[40..42]
            .copy_from_slice(&pick(u, &[0i16, 500, -500, i16::MAX, i16::MIN])?.to_le_bytes());
        body[50..52]
            .copy_from_slice(&pick(u, &[0i16, 500, -500, i16::MAX, i16::MIN])?.to_le_bytes());
    }
    Ok((ty as u16, body))
}
