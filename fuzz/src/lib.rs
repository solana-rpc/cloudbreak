//! Input pools shared by the fuzz targets. Most picks come from values real clients send;
//! a smaller share are edge values, so the fuzzer spends its time near real traffic.

pub mod model;
#[cfg(fuzzing)]
pub mod rpc_oracle;

use arbitrary::{Result, Unstructured};
use solana_pubkey::Pubkey;

/// Largest account data Solana allows.
pub const MAX_ACCOUNT_DATA_LEN: usize = 10 * 1024 * 1024;

/// Returns `true` with the given percent chance.
pub fn chance(u: &mut Unstructured, percent: u8) -> Result<bool> {
    Ok(u.int_in_range(0..=99u8)? < percent)
}

/// Picks one item from a fixed pool.
pub fn pick<T: Copy>(u: &mut Unstructured, pool: &[T]) -> Result<T> {
    Ok(*u.choose(pool)?)
}

/// Account data lengths seen on mainnet: token accounts, mints, stake, Anchor accounts.
const DATA_LENS: &[usize] = &[0, 1, 2, 4, 8, 16, 82, 165, 170, 200, 200, 355, 400, 1_000];

/// Account data: a realistic length, filled with fuzzer bytes and then zeros.
pub fn account_data(u: &mut Unstructured) -> Result<Vec<u8>> {
    let len = if chance(u, 90)? {
        pick(u, DATA_LENS)?
    } else {
        u.int_in_range(0..=4_096)?
    };
    let mut data = vec![0u8; len];
    let fill = u.int_in_range(0..=len)?;
    u.fill_buffer(&mut data[..fill])?;
    Ok(data)
}

/// Filter offsets: common layout offsets 80 %, near the data end 10 %, edge values 10 %.
pub fn offset(u: &mut Unstructured, data_len: usize) -> Result<usize> {
    const REAL: &[usize] = &[0, 1, 8, 32, 40, 44, 64, 72, 76, 108, 109, 165, 166];
    let roll = u.int_in_range(0..=99u8)?;
    Ok(if roll < 80 {
        pick(u, REAL)?
    } else if roll < 90 {
        data_len.saturating_sub(u.int_in_range(0..=17)?)
    } else {
        pick(
            u,
            &[
                MAX_ACCOUNT_DATA_LEN,
                MAX_ACCOUNT_DATA_LEN + 1,
                i32::MAX as usize,
                u32::MAX as usize,
                usize::MAX - 16,
                usize::MAX - 1,
                usize::MAX,
            ],
        )?
    })
}

/// Well-known programs, by base58 address.
pub const PROGRAMS: &[&str] = &[
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "11111111111111111111111111111111",
    "Stake11111111111111111111111111111111111111",
    "Vote111111111111111111111111111111111111111",
    "Config1111111111111111111111111111111111111",
    "BPFLoaderUpgradeab1e11111111111111111111111",
    "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc",
    "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
];

/// A program key: well-known 85 %, synthetic 15 %.
pub fn program(u: &mut Unstructured) -> Result<Pubkey> {
    if chance(u, 85)? {
        Ok(pick(u, PROGRAMS)?.parse().expect("valid pool address"))
    } else {
        Ok(Pubkey::new_from_array(u.arbitrary()?))
    }
}
