//! Read path for the largest_accounts table, shared with the API: the newest
//! persisted record for a mint at or below a commitment slot.

use super::decode_record;
use sea_orm::sqlx::{self, PgConnection};
use sea_orm::{DbErr, RuntimeErr};
use solana_pubkey::Pubkey;

/// The newest record for a mint at or below a slot. `$1` = mint bytea,
/// `$2` = max slot.
const RECORD_READ_SQL: &str = "SELECT record FROM largest_accounts \
    WHERE mint = $1 AND slot = ( \
        SELECT MAX(slot) FROM largest_accounts WHERE mint = $1 AND slot <= $2 \
    )";

/// Fetches and decodes the persisted top-N record for `mint` as of `max_slot`.
/// `Ok(None)` when no record exists (untracked mint, or none persisted yet).
pub async fn fetch_record(
    conn: &mut PgConnection,
    mint: &Pubkey,
    max_slot: u64,
) -> Result<Option<Vec<(Pubkey, u64)>>, DbErr> {
    let bytes: Option<Vec<u8>> = sqlx::query_scalar(RECORD_READ_SQL)
        .bind(mint.as_ref())
        .bind(max_slot as i64)
        .fetch_optional(conn)
        .await
        .map_err(|e| DbErr::Query(RuntimeErr::SqlxError(e)))?;

    let Some(bytes) = bytes else {
        return Ok(None);
    };
    decode_record(&bytes)
        .map(Some)
        .ok_or_else(|| DbErr::Custom(format!("corrupt largest_accounts record for mint {mint}")))
}
