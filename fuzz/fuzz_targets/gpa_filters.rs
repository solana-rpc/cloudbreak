//! gPA filter lists, from clients and from the token methods: `verify`, `SqlFilters::build`, the
//! cache key order and the gRPC feed matcher. The SQL clauses are interpreted with Postgres
//! semantics and must select the same accounts as Agave's own filter predicates.
#![no_main]

use arbitrary::{Result, Unstructured};
use base64::{Engine, prelude::BASE64_STANDARD};
use cloudbreak_api::error::RpcError;
use cloudbreak_api::fuzz_api::{SqlFilters, feed_matches, normalized_filters, prefix_upper_bound};
use cloudbreak_core::modules::rpc_filter_type::{
    Comparator, Memcmp, MemcmpEncodedBytes, Operand, RpcFilterType, ValueCmp, ValueType,
    account_matches_value_cmps,
};
use cloudbreak_core::utils::token::{
    LEGACY_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID, is_token_program,
};
use cloudbreak_fuzz::{chance, pick, program};
use libfuzzer_sys::fuzz_target;
use solana_pubkey::Pubkey;
use spl_token_2022_interface::generic_token_account::GenericTokenAccount;

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

#[derive(Clone, Copy, PartialEq, Debug)]
enum Origin {
    Client,
    Gtabo,
    Gtabd,
    Gtabm,
}

fn run(u: &mut Unstructured) -> Result<()> {
    let roll = u.int_in_range(0..=99u8)?;
    let origin = match roll {
        0..70 => Origin::Client,
        70..85 => Origin::Gtabo,
        85..92 => Origin::Gtabd,
        _ => Origin::Gtabm,
    };
    let (program, filters, label) = match origin {
        Origin::Client => {
            let program = gpa_program(u)?;
            (program, client_filters(u, &program)?, "gpa")
        }
        _ => server_filters(u, origin)?,
    };
    check(u, &program, &filters, label, origin)
}

/// Token programs well represented, as in real gPA traffic.
fn gpa_program(u: &mut Unstructured) -> Result<Pubkey> {
    Ok(match u.int_in_range(0..=99u8)? {
        0..30 => LEGACY_TOKEN_PROGRAM_ID,
        30..45 => TOKEN_2022_PROGRAM_ID,
        _ => program(u)?,
    })
}

fn token_program(u: &mut Unstructured) -> Result<Pubkey> {
    Ok(if chance(u, 75)? {
        LEGACY_TOKEN_PROGRAM_ID
    } else {
        TOKEN_2022_PROGRAM_ID
    })
}

fn raw(offset: usize, bytes: Vec<u8>) -> RpcFilterType {
    RpcFilterType::Memcmp(Memcmp::new_raw_bytes(offset, bytes))
}

/// The lists the token methods build (`crates/api/src/methods/get_token_accounts_by_*.rs`).
fn server_filters(
    u: &mut Unstructured,
    origin: Origin,
) -> Result<(Pubkey, Vec<RpcFilterType>, &'static str)> {
    let program = token_program(u)?;
    let key: [u8; 32] = u.arbitrary()?;
    let mint = chance(u, 40)?
        .then(|| u.arbitrary::<[u8; 32]>())
        .transpose()?;
    let (mut filters, label) = match origin {
        Origin::Gtabo => (
            vec![raw(32, key.to_vec()), RpcFilterType::TokenAccountState],
            "gtabo",
        ),
        Origin::Gtabd => (
            vec![
                raw(72, vec![1, 0, 0, 0]),
                raw(76, key.to_vec()),
                RpcFilterType::TokenAccountState,
            ],
            "gtabd",
        ),
        _ => return Ok((program, vec![raw(0, key.to_vec())], "gtabm")),
    };
    if let Some(mint) = mint {
        filters.push(raw(0, mint.to_vec()));
    }
    Ok((program, filters, label))
}

/// Client filter lists: realistic layouts 85 %, then edge combinations and junk encodings.
fn client_filters(u: &mut Unstructured, program: &Pubkey) -> Result<Vec<RpcFilterType>> {
    let mut filters = Vec::new();
    if is_token_program(program) && chance(u, 85)? {
        // Token queries: owner, mint, delegate, owner prefix, plus size and state.
        let key = |u: &mut Unstructured| u.arbitrary::<[u8; 32]>().map(|k| k.to_vec());
        match u.int_in_range(0..=5u8)? {
            0 => filters.push({
                let k = key(u)?;
                memcmp(u, 32, k)?
            }),
            1 => filters.push({
                let k = key(u)?;
                memcmp(u, 0, k)?
            }),
            2 => {
                filters.push({
                    let k = key(u)?;
                    memcmp(u, 0, k)?
                });
                filters.push({
                    let k = key(u)?;
                    memcmp(u, 32, k)?
                });
            }
            3 => {
                filters.push({
                    let k = key(u)?;
                    memcmp(u, 0, k)?
                });
                let len = u.int_in_range(1..=31)?;
                let prefix = bytes_of(u, len)?;
                filters.push(memcmp(u, 32, prefix)?);
            }
            4 => {
                filters.push({
                    let k = key(u)?;
                    memcmp(u, 76, k)?
                });
                if chance(u, 50)? {
                    filters.push(memcmp(u, 72, vec![1, 0, 0, 0])?);
                }
            }
            _ => {}
        }
        if chance(u, 50)? {
            filters.push(RpcFilterType::DataSize(pick(
                u,
                &[165u64, 165, 170, 182, 355],
            )?));
        }
        if chance(u, 30)? {
            filters.push(RpcFilterType::TokenAccountState);
        }
    }
    let extra = match u.int_in_range(0..=99u8)? {
        0..10 => 0,
        10..45 => 1,
        45..75 => 2,
        75..95 => 3,
        _ => u.int_in_range(4..=12)?,
    };
    for _ in 0..extra {
        let filter = match u.int_in_range(0..=99u8)? {
            0..65 => {
                let offset = filter_offset(u)?;
                let value = memcmp_value(u)?;
                memcmp(u, offset, value)?
            }
            65..88 => RpcFilterType::DataSize(data_size(u)?),
            88..95 => RpcFilterType::TokenAccountState,
            _ => value_cmp(u)?,
        };
        filters.push(filter);
    }
    // Clients send filters in any order.
    if chance(u, 30)? {
        let n = filters.len();
        for i in 0..n {
            let j = u.int_in_range(i..=n - 1)?;
            filters.swap(i, j);
        }
    }
    Ok(filters)
}

/// Offsets from common layouts 85 %, near the token fields 5 %, edges 10 %.
fn filter_offset(u: &mut Unstructured) -> Result<usize> {
    const REAL: &[usize] = &[0, 0, 0, 8, 8, 32, 40, 41, 44, 64, 72, 73, 76, 108, 165, 200];
    Ok(match u.int_in_range(0..=99u8)? {
        0..85 => pick(u, REAL)?,
        85..90 => u.int_in_range(0..=400)?,
        _ => pick(
            u,
            &[
                1_000,
                3_761,
                10 * 1024 * 1024,
                10 * 1024 * 1024 + 1,
                i32::MAX as usize,
                u32::MAX as usize,
                usize::MAX - 1,
                usize::MAX,
            ],
        )?,
    })
}

fn data_size(u: &mut Unstructured) -> Result<u64> {
    Ok(match u.int_in_range(0..=99u8)? {
        0..85 => pick(u, &[165u64, 82, 200, 3762, 8, 40, 72, 324, 653, 1544])?,
        85..95 => u.int_in_range(0..=1024)?,
        _ => pick(
            u,
            &[0u64, 1, 10 * 1024 * 1024 + 1, u32::MAX as u64, u64::MAX],
        )?,
    })
}

fn bytes_of(u: &mut Unstructured, len: usize) -> Result<Vec<u8>> {
    let mut out = vec![0u8; len];
    u.fill_buffer(&mut out)?;
    // Real values often repeat one byte (zeros, small enums, all-0xff keys).
    if chance(u, 15)? {
        let b = pick(u, &[0u8, 1, 2, 0xff])?;
        out.iter_mut().for_each(|x| *x = b);
    }
    Ok(out)
}

/// Memcmp values: pubkeys, discriminators, tags; then prefixes, empty and oversized values.
fn memcmp_value(u: &mut Unstructured) -> Result<Vec<u8>> {
    let len = match u.int_in_range(0..=99u8)? {
        0..40 => 32,
        40..65 => 8,
        65..80 => u.int_in_range(1..=4)?,
        80..90 => u.int_in_range(2..=31)?,
        90..95 => 0,
        _ => u.int_in_range(33..=129)?,
    };
    bytes_of(u, len)
}

/// Base58 70 %, base64 25 %, raw bytes 5 %; 5 % of strings are malformed or too long.
fn memcmp(u: &mut Unstructured, offset: usize, bytes: Vec<u8>) -> Result<RpcFilterType> {
    let encoded = if chance(u, 5)? {
        let junk = pick(
            u,
            &[
                "0OIl", "abc=", "====", "AAAA=", "\u{fffd}", " 1", "1 ", "AA==\n", "",
            ],
        )?;
        let long = "1".repeat(pick(u, &[128usize, 129, 175, 176])?);
        match u.int_in_range(0..=3u8)? {
            0 => MemcmpEncodedBytes::Base58(junk.to_string()),
            1 => MemcmpEncodedBytes::Base64(junk.to_string()),
            2 => MemcmpEncodedBytes::Base58(long),
            _ => MemcmpEncodedBytes::Base64("A".repeat(pick(u, &[172usize, 173, 176])?)),
        }
    } else {
        encode(&bytes, u.int_in_range(0..=99u8)?)
    };
    Ok(RpcFilterType::Memcmp(Memcmp::new(offset, encoded)))
}

fn encode(bytes: &[u8], roll: u8) -> MemcmpEncodedBytes {
    match roll {
        0..70 => MemcmpEncodedBytes::Base58(bs58::encode(bytes).into_string()),
        70..95 => MemcmpEncodedBytes::Base64(BASE64_STANDARD.encode(bytes)),
        _ => MemcmpEncodedBytes::Bytes(bytes.to_vec()),
    }
}

fn value_cmp(u: &mut Unstructured) -> Result<RpcFilterType> {
    let offset = pick(u, &[0usize, 8, 64, 108, 165, usize::MAX])?;
    let comparator = pick(u, &[0u8, 1, 2, 3])?;
    let comparator = match comparator {
        0 => Comparator::Eq,
        1 => Comparator::Ne,
        2 => Comparator::Gt,
        _ => Comparator::Le,
    };
    Ok(RpcFilterType::ValueCmp(ValueCmp::new(
        Operand::Mem {
            offset,
            value_type: ValueType::U8,
        },
        comparator,
        Operand::Constant(u.int_in_range(0..=3u8)?.to_string()),
    )))
}

/// Agave's `verify` rule, written out: limits on the encoded and the decoded length.
fn verify_ok(filter: &RpcFilterType) -> bool {
    let RpcFilterType::Memcmp(m) = filter else {
        return true;
    };
    let mut m = m.clone();
    let encoded_ok = match serde_json::to_value(&m).expect("serializes")["bytes"].as_str() {
        Some(s) => {
            s.len()
                <= if matches!(encoding_of(&m), 0) {
                    175
                } else {
                    172
                }
        }
        None => true,
    };
    encoded_ok && m.convert_to_raw_bytes().is_ok() && m.bytes().is_some_and(|b| b.len() <= 128)
}

/// 0 base58, 1 base64, 2 bytes.
fn encoding_of(m: &Memcmp) -> u8 {
    match serde_json::to_value(m).expect("serializes")["encoding"].as_str() {
        Some("base58") => 0,
        Some("base64") => 1,
        _ => 2,
    }
}

fn memcmps(filters: &[RpcFilterType]) -> impl Iterator<Item = (usize, Vec<u8>)> + '_ {
    filters.iter().filter_map(|f| match f {
        RpcFilterType::Memcmp(m) => m.bytes().map(|b| (m.offset(), b.into_owned())),
        _ => None,
    })
}

fn check(
    u: &mut Unstructured,
    program: &Pubkey,
    filters: &[RpcFilterType],
    label: &str,
    origin: Origin,
) -> Result<()> {
    let token = is_token_program(program);
    let has = |offset: usize, len: Option<usize>| {
        memcmps(filters).any(|(o, b)| o == offset && len.is_none_or(|l| b.len() == l))
    };
    let verified = filters.iter().all(verify_ok);
    let keyed = has(0, Some(32)) || has(32, Some(32)) || has(76, Some(32));
    let built = SqlFilters::build(program, filters, label);
    match (&built, verified, !token || keyed) {
        (Err(RpcError::InvalidParamsWithMessage(_)), false, _) => return Ok(()),
        (Err(RpcError::InvalidParams), true, false) => return Ok(()),
        (Ok(_), true, true) => {}
        (other, ..) => panic!("build {other:?}, verified {verified}, keyed {keyed}: {filters:?}"),
    }
    let sql = built.expect("checked above");

    // Label and plan rules.
    let key = [(0, "_mint"), (76, "_delegate"), (32, "_token")]
        .into_iter()
        .find(|(offset, _)| has(*offset, Some(32)));
    let expected_label = match (token, label, key) {
        (true, "gpa", Some((_, suffix))) => format!("gpa{suffix}"),
        _ => label.to_string(),
    };
    assert_eq!(sql.label, expected_label);
    let owner_prefix = memcmps(filters).any(|(o, b)| o == 32 && (1..32).contains(&b.len()));
    let mint_key = key.is_some_and(|(o, _)| o == 0);
    assert_eq!(sql.custom_plan, token && mint_key && owner_prefix);
    if origin != Origin::Client {
        assert!(!sql.custom_plan);
    }

    // Both tables: same clauses, dense placeholders, only whitelisted clause shapes.
    assert_eq!(
        sql.snapshot,
        sql.accounts.replace("accounts.", "snapshot_accounts.")
    );
    let clauses = parse_clauses(&sql.accounts, "accounts", sql.params.len());
    let snapshot = parse_clauses(&sql.snapshot, "snapshot_accounts", sql.params.len());
    assert_eq!(clauses, snapshot);
    let add_tag = token && has(76, Some(32)) && !has(72, None);
    let pushed = filters
        .iter()
        .filter(|f| !matches!(f, RpcFilterType::ValueCmp(_)))
        .count();
    assert_eq!(clauses.len(), pushed + usize::from(add_tag));
    assert!(sql.params.iter().all(|p| p.len() <= 128));
    // Each filter adds at most one clause line and two bound values.
    assert!(sql.params.len() <= 2 * (pushed + 1));
    assert!(sql.accounts.len() <= 300 * (pushed + 1));

    // The same decoded bytes in another encoding give the same SQL.
    let reencoded: Vec<_> = filters
        .iter()
        .map(|f| match f {
            RpcFilterType::Memcmp(m) => RpcFilterType::Memcmp(Memcmp::new(
                m.offset(),
                encode(
                    &m.bytes().expect("verified"),
                    [80, 97, 10][encoding_of(m) as usize],
                ),
            )),
            other => other.clone(),
        })
        .collect();
    assert_eq!(
        SqlFilters::build(program, &reencoded, label).ok().as_ref(),
        Some(&sql)
    );

    // The cache key does not depend on filter order.
    let no_value_cmp = !filters
        .iter()
        .any(|f| matches!(f, RpcFilterType::ValueCmp(_)));
    if no_value_cmp {
        let mut shuffled = filters.to_vec();
        shuffled.reverse();
        let n = shuffled.len();
        if n > 1 {
            shuffled.rotate_left(u.int_in_range(0..=n - 1)?);
        }
        assert_eq!(
            raw_filters(normalized_filters(*program, filters.to_vec())),
            raw_filters(normalized_filters(*program, shuffled))
        );
    }

    // Owner prefix bounds select exactly the strings that start with the prefix.
    for (_, prefix) in memcmps(filters).filter(|(_, b)| b.len() <= 32) {
        check_prefix(u, &prefix)?;
    }

    // Semantic oracle on planted rows.
    let rows = u.int_in_range(0..=6)?;
    for _ in 0..rows {
        let data = account(u, filters, token)?;
        let post = account_matches_value_cmps(filters, &data);
        let agave = filters.iter().all(|f| agave_allows(f, &data)) && post;
        let db = clauses.iter().all(|c| c.eval(&data, &sql.params)) && post;
        if db != agave && !known_divergence(program, filters, &data, agave, db) {
            panic!(
                "sql {db} agave {agave}: {:?} on {data:?}\n{}",
                filters, sql.accounts
            );
        }
        if no_value_cmp {
            assert_eq!(
                feed_matches(filters, &data),
                agave,
                "feed: {filters:?} on {data:?}"
            );
        }
    }
    Ok(())
}

fn raw_filters(filters: Vec<RpcFilterType>) -> Vec<RpcFilterType> {
    filters
        .into_iter()
        .map(|f| match f {
            RpcFilterType::Memcmp(mut m) => {
                m.convert_to_raw_bytes().expect("verified");
                RpcFilterType::Memcmp(m)
            }
            other => other,
        })
        .collect()
}

/// Known, intended differences from Agave, each with the code that makes it.
fn known_divergence(
    program: &Pubkey,
    filters: &[RpcFilterType],
    data: &[u8],
    agave: bool,
    db: bool,
) -> bool {
    // README "Known difference": a token delegate filter without a filter at 72 gets the tag
    // `memcmp(72, [1,0,0,0])` (`add_delegate_tag` in `crates/api/src/utils/sql_filters.rs`).
    let delegate = memcmps(filters).any(|(o, b)| o == 76 && b.len() == 32);
    let at_72 = memcmps(filters).any(|(o, _)| o == 72);
    agave
        && !db
        && is_token_program(program)
        && delegate
        && !at_72
        && data.get(72..76) != Some(&[1, 0, 0, 0][..])
}

/// Agave's per-account filter rule (`solana-rpc` `filter_allows`); `valueCmp` is not Agave's.
fn agave_allows(filter: &RpcFilterType, data: &[u8]) -> bool {
    match filter {
        RpcFilterType::DataSize(size) => data.len() as u64 == *size,
        RpcFilterType::Memcmp(m) => m.bytes_match(data),
        RpcFilterType::TokenAccountState => {
            spl_token_2022_interface::state::Account::valid_account_data(data)
        }
        RpcFilterType::ValueCmp(_) => true,
    }
}

fn check_prefix(u: &mut Unstructured, prefix: &[u8]) -> Result<()> {
    let upper = prefix_upper_bound(prefix);
    if let Some(upper) = &upper {
        assert!(upper.as_slice() > prefix && upper.len() <= prefix.len());
    } else {
        assert!(prefix.iter().all(|b| *b == 0xff));
    }
    for _ in 0..4 {
        let mut b = prefix.to_vec();
        match u.int_in_range(0..=4u8)? {
            0 => {
                let n = u.int_in_range(0..=8)?;
                b.extend(bytes_of(u, n)?)
            }
            1 => b.truncate(u.int_in_range(0..=b.len())?),
            2 if !b.is_empty() => {
                let i = u.choose_index(b.len())?;
                b[i] = b[i].wrapping_add(pick(u, &[1u8, 255])?);
                b.truncate(u.int_in_range(i + 1..=b.len())?);
            }
            3 => b = upper.clone().unwrap_or_default(),
            _ => {
                let n = u.int_in_range(0..=32)?;
                b = bytes_of(u, n)?
            }
        }
        let in_range = b.as_slice() >= prefix && upper.as_ref().is_none_or(|up| &b < up);
        assert_eq!(
            in_range,
            b.starts_with(prefix),
            "{prefix:?} {upper:?} {b:?}"
        );
    }
    Ok(())
}

/// Account data with a realistic length, the filter values planted at their offsets in most
/// rows, and one planted byte flipped in some rows for near misses.
fn account(u: &mut Unstructured, filters: &[RpcFilterType], token: bool) -> Result<Vec<u8>> {
    let sizes: Vec<u64> = filters
        .iter()
        .filter_map(|f| match f {
            RpcFilterType::DataSize(s) if *s <= 4096 => Some(*s),
            _ => None,
        })
        .collect();
    let len = match u.int_in_range(0..=99u8)? {
        _ if !sizes.is_empty() && chance(u, 60)? => pick(u, &sizes)? as usize,
        0..30 => 165,
        30..40 => 82,
        40..48 => pick(u, &[170usize, 182, 355])?,
        48..53 => 200,
        53..55 => 3762,
        55..80 => pick(u, &[0usize, 1, 8, 72, 76, 108, 109, 127, 128, 129])?,
        _ => u.int_in_range(0..=1023)?,
    };
    let mut data = vec![0u8; len];
    let fill = u.int_in_range(0..=len.min(256))?;
    u.fill_buffer(&mut data[..fill])?;
    if !chance(u, 50)? {
        return Ok(data);
    }
    let mut planted = Vec::new();
    for (offset, bytes) in memcmps(filters) {
        let end = offset.saturating_add(bytes.len());
        if end > data.len() && end <= 4096 && chance(u, 30)? {
            data.resize(end, 0);
        }
        if end <= data.len() {
            data[offset..end].copy_from_slice(&bytes);
            planted.extend(offset..end);
        }
    }
    if token {
        if data.len() >= 76 && chance(u, 60)? {
            data[72..76].copy_from_slice(&[1, 0, 0, 0]);
        }
        if data.len() > 108 {
            data[108] = pick(u, &[1u8, 1, 0, 2])?;
        }
        if data.len() > 165 && chance(u, 70)? {
            data[165] = 2;
        }
    }
    if !planted.is_empty() && chance(u, 30)? {
        let i = pick(u, &planted)?;
        data[i] ^= 1 << u.int_in_range(0..=7)?;
    }
    Ok(data)
}

/// One clause line of `filter_sql` (`crates/api/src/utils/sql_filters.rs`), parsed.
#[derive(Debug, PartialEq)]
enum Clause {
    False,
    LenEq(u64),
    LenGe(u64),
    OwnerEq(usize),
    OwnerRange(usize, Option<usize>),
    MintEq(usize),
    DelegateTag,
    Substr { from: u64, len: u64, param: usize },
    TokenState,
}

/// Parses every clause line and checks that `$1..$n` appear once each, in order.
fn parse_clauses(text: &str, table: &str, params: usize) -> Vec<Clause> {
    let mut next = 1;
    let mut clauses = Vec::new();
    if text.is_empty() {
        assert_eq!(params, 0);
        return clauses;
    }
    for line in text.split('\n') {
        let line = line.trim_start_matches(' ');
        let body = line
            .strip_prefix("AND ")
            .unwrap_or_else(|| panic!("{line}"));
        let clause = parse_clause(body, table).unwrap_or_else(|| panic!("unknown clause {body}"));
        let used: &[usize] = match &clause {
            Clause::OwnerEq(p) | Clause::MintEq(p) | Clause::OwnerRange(p, None) => &[*p],
            Clause::Substr { param, .. } => &[*param],
            Clause::OwnerRange(p, Some(q)) => &[*p, *q],
            _ => &[],
        };
        for p in used {
            assert_eq!(*p, next, "placeholders out of order in {text}");
            next += 1;
        }
        clauses.push(clause);
    }
    assert_eq!(next - 1, params, "placeholder count in {text}");
    clauses
}

fn number<T: std::str::FromStr>(s: &str) -> Option<T> {
    (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

fn placeholder(s: &str) -> Option<usize> {
    number(s.strip_prefix('$')?)
}

fn parse_clause(body: &str, t: &str) -> Option<Clause> {
    let delegate = format!(
        "SUBSTRING({t}.data FROM 73 FOR 1) = '\\x01'::bytea AND SUBSTRING({t}.data FROM 74 FOR 3) = '\\x000000'::bytea"
    );
    let state = format!(
        "(SUBSTRING({t}.data FROM 109 FOR 1) <> '\\x00'::bytea AND (length({t}.data) = 165 OR (length({t}.data) > 165 AND length({t}.data) <> 355 AND SUBSTRING({t}.data FROM 166 FOR 1) = '\\x02'::bytea)))"
    );
    if body == "FALSE" {
        return Some(Clause::False);
    }
    if body == delegate {
        return Some(Clause::DelegateTag);
    }
    if body == state {
        return Some(Clause::TokenState);
    }
    if let Some(rest) = body.strip_prefix(&format!("length({t}.data) = ")) {
        return number(rest).map(Clause::LenEq);
    }
    if let Some(rest) = body.strip_prefix(&format!("length({t}.data) >= ")) {
        return number(rest).map(Clause::LenGe);
    }
    if let Some(rest) = body.strip_prefix(&format!("{t}.token_owner = ")) {
        return placeholder(rest).map(Clause::OwnerEq);
    }
    if let Some(rest) = body.strip_prefix(&format!("{t}.token_mint = ")) {
        return placeholder(rest).map(Clause::MintEq);
    }
    if let Some(rest) = body.strip_prefix(&format!("{t}.token_owner >= ")) {
        return match rest.split_once(&format!(" AND {t}.token_owner < ")) {
            Some((lo, hi)) => Some(Clause::OwnerRange(placeholder(lo)?, Some(placeholder(hi)?))),
            None => Some(Clause::OwnerRange(placeholder(rest)?, None)),
        };
    }
    let rest = body.strip_prefix(&format!("SUBSTRING({t}.data FROM "))?;
    let (from, rest) = rest.split_once(" FOR ")?;
    let (len, param) = rest.split_once(") = ")?;
    Some(Clause::Substr {
        from: number(from)?,
        len: number(len)?,
        param: placeholder(param)?,
    })
}

/// Postgres `SUBSTRING(data FROM from FOR len)` on bytea, `from` counted from 1.
fn substr(data: &[u8], from: u64, len: u64) -> &[u8] {
    let start = (from.max(1) - 1) as usize;
    if start >= data.len() {
        return &[];
    }
    let end = start.saturating_add(len as usize).min(data.len());
    &data[start..end]
}

impl Clause {
    fn eval(&self, data: &[u8], params: &[Vec<u8>]) -> bool {
        let p = |i: &usize| params[i - 1].as_slice();
        // Generated columns: `crates/migration/src/lib.rs`, token_mint and token_owner.
        let owner = substr(data, 33, 32);
        match self {
            Clause::False => false,
            Clause::LenEq(n) => data.len() as u64 == *n,
            Clause::LenGe(n) => data.len() as u64 >= *n,
            Clause::OwnerEq(i) => owner == p(i),
            Clause::OwnerRange(lo, hi) => {
                owner >= p(lo) && hi.as_ref().is_none_or(|h| owner < p(h))
            }
            Clause::MintEq(i) => substr(data, 1, 32) == p(i),
            Clause::DelegateTag => substr(data, 73, 1) == [1] && substr(data, 74, 3) == [0, 0, 0],
            Clause::Substr { from, len, param } => {
                assert_eq!(*len as usize, p(param).len());
                substr(data, *from, *len) == p(param)
            }
            Clause::TokenState => {
                let len = data.len();
                substr(data, 109, 1) != [0]
                    && (len == 165 || (len > 165 && len != 355 && substr(data, 166, 1) == [2]))
            }
        }
    }
}
