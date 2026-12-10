//! Query-tracker index identities: no panic, stable ids, and safe `CREATE INDEX` text.
#![no_main]

use arbitrary::{Result, Unstructured};
use base64::{Engine, prelude::BASE64_STANDARD};
use cloudbreak_core::modules::index_identity::IndexIdentity;
use cloudbreak_core::modules::rpc_filter_type::{
    MAX_ACCOUNT_DATA_LEN, Memcmp, MemcmpEncodedBytes, RpcFilterType, RpcProgramAccountsConfig,
};
use cloudbreak_fuzz::{chance, offset, pick, program};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

fn run(u: &mut Unstructured) -> Result<()> {
    let program = program(u)?;
    let count = u.int_in_range(0..=6)?;
    let mut filters = Vec::new();
    for _ in 0..count {
        filters.push(filter(u)?);
    }
    let config = RpcProgramAccountsConfig {
        filters: (!filters.is_empty() || chance(u, 50)?).then(|| filters.clone()),
        ..Default::default()
    };

    let _ = IndexIdentity::value_fingerprint(Some(&config));
    let Some(identity) = IndexIdentity::parse(program, Some(&config)) else {
        return Ok(());
    };

    let id = identity.pattern_id();
    assert_eq!(id.len(), 16);
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    for table in ["accounts", "snapshot_accounts"] {
        assert!(identity.pg_index_name(table).len() <= 63);
        let sql = identity.create_index_sql(table);
        // Only digits, names and hex literals: no client byte reaches the SQL text.
        assert!(
            sql.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b" _(),='\\:".contains(&b)),
            "{sql}"
        );
    }
    for (offset, _) in &identity.filter.offsets_lengths {
        assert!(*offset <= MAX_ACCOUNT_DATA_LEN as u64);
    }
    let _ = identity.human_name();

    // Filter order does not change the identity when at most one dataSize is present.
    let sizes = filters
        .iter()
        .filter(|f| matches!(f, RpcFilterType::DataSize(_)))
        .count();
    if sizes <= 1 {
        let mut reversed = filters.clone();
        reversed.reverse();
        let config = RpcProgramAccountsConfig {
            filters: Some(reversed),
            ..Default::default()
        };
        let again = IndexIdentity::parse(program, Some(&config)).expect("same filters parse");
        assert_eq!(again.pattern_id(), id);
    }
    Ok(())
}

/// Filters in the shapes clients send: memcmp 60 %, dataSize 30 %, token state and valueCmp 10 %.
fn filter(u: &mut Unstructured) -> Result<RpcFilterType> {
    let roll = u.int_in_range(0..=99u8)?;
    Ok(if roll < 60 {
        let offset = offset(u, 165)?;
        let len = if chance(u, 80)? {
            pick(u, &[1usize, 4, 8, 32, 32, 32])?
        } else {
            u.int_in_range(0..=129)?
        };
        let mut bytes = vec![0u8; len];
        u.fill_buffer(&mut bytes)?;
        let encoded = match u.int_in_range(0..=9u8)? {
            0..=5 => MemcmpEncodedBytes::Base58(bs58::encode(&bytes).into_string()),
            6..=8 => MemcmpEncodedBytes::Base64(BASE64_STANDARD.encode(&bytes)),
            _ => MemcmpEncodedBytes::Base58(pick(u, &["0OIl", "!", "", "1111"])?.to_string()),
        };
        RpcFilterType::Memcmp(Memcmp::new(offset, encoded))
    } else if roll < 90 {
        let size = if chance(u, 90)? {
            pick(u, &[0u64, 82, 165, 165, 165, 200, 355, 3_762, 8_624])?
        } else {
            pick(u, &[10_485_760u64, 10_485_761, u64::MAX])?
        };
        RpcFilterType::DataSize(size)
    } else if chance(u, 50)? {
        RpcFilterType::TokenAccountState
    } else {
        let json = serde_json::json!({"left": {"Mem": {"offset": offset(u, 165)?, "value_type": "U64"}}, "comparator": "Ge", "right": {"Constant": "1"}});
        RpcFilterType::ValueCmp(serde_json::from_value(json).expect("valid valueCmp"))
    })
}
