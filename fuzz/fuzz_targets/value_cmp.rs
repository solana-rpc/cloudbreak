//! `valueCmp` filters: no panic for any offset, and the result equals a simple reference reader.
#![no_main]

use arbitrary::{Result, Unstructured};
use cloudbreak_core::modules::rpc_filter_type::{
    Comparator, Operand, RpcFilterType, ValueCmp, ValueType, account_matches_value_cmps,
};
use cloudbreak_fuzz::{account_data, chance, offset, pick};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

const TYPES: &[(ValueType, usize)] = &[
    (ValueType::U8, 1),
    (ValueType::U16, 2),
    (ValueType::U32, 4),
    (ValueType::U64, 8),
    (ValueType::U128, 16),
];

#[derive(Clone)]
enum Side {
    Mem { offset: usize, width: usize },
    Const(String),
}

fn run(u: &mut Unstructured) -> Result<()> {
    let data = account_data(u)?;
    let count = u.int_in_range(1..=4)?;
    let mut filters = Vec::new();
    let mut expected_all = true;
    for _ in 0..count {
        let (cmp, comparator, left, right) = value_cmp(u, data.len())?;
        let expected = reference(&data, &comparator, &left, &right);
        assert_eq!(
            cmp.values_match(&data).ok(),
            expected,
            "{cmp:?} on {} bytes",
            data.len()
        );

        let json = serde_json::to_value(&cmp).expect("serializes");
        let back: ValueCmp = serde_json::from_value(json).expect("round-trips");
        assert_eq!(back, cmp);

        expected_all &= expected.unwrap_or(false);
        filters.push(RpcFilterType::ValueCmp(cmp));
    }
    assert_eq!(account_matches_value_cmps(&filters, &data), expected_all);
    Ok(())
}

fn value_cmp(u: &mut Unstructured, data_len: usize) -> Result<(ValueCmp, Comparator, Side, Side)> {
    let (ty, width) = pick_type(u)?;
    let left = Side::Mem {
        offset: offset(u, data_len)?,
        width,
    };
    let (right_ty, right) = if chance(u, 75)? {
        (None, Side::Const(constant(u, width)?))
    } else {
        // Mostly the same type; a mismatch must be an error, not a panic.
        let (rty, rwidth) = if chance(u, 90)? {
            (ty.clone(), width)
        } else {
            pick_type(u)?
        };
        (
            Some(rty),
            Side::Mem {
                offset: offset(u, data_len)?,
                width: rwidth,
            },
        )
    };
    let comparator = pick(u, &[0u8, 1, 2, 3, 4, 5])?;
    let comparator = match comparator {
        0 => Comparator::Eq,
        1 => Comparator::Ne,
        2 => Comparator::Gt,
        3 => Comparator::Ge,
        4 => Comparator::Lt,
        _ => Comparator::Le,
    };
    let operand = |side: &Side, ty: ValueType| match side {
        Side::Mem { offset, .. } => Operand::Mem {
            offset: *offset,
            value_type: ty,
        },
        Side::Const(c) => Operand::Constant(c.clone()),
    };
    let cmp = ValueCmp::new(
        operand(&left, ty.clone()),
        comparator.clone(),
        operand(&right, right_ty.unwrap_or(ty)),
    );
    Ok((cmp, comparator, left, right))
}

fn pick_type(u: &mut Unstructured) -> Result<(ValueType, usize)> {
    let i = u.choose_index(TYPES.len())?;
    Ok(TYPES[i].clone())
}

/// Decimal constants: fits the type 85 %, edge 10 %, malformed 5 %.
fn constant(u: &mut Unstructured, width: usize) -> Result<String> {
    let max = if width == 16 {
        u128::MAX
    } else {
        (1u128 << (width * 8)) - 1
    };
    let roll = u.int_in_range(0..=99u8)?;
    Ok(if roll < 85 {
        (u.arbitrary::<u128>()? % max.saturating_add(1).max(1)).to_string()
    } else if roll < 95 {
        pick(u, &[0u128, 1, max, max.saturating_add(1), u128::MAX])?.to_string()
    } else {
        pick(u, &["", "-1", "+1", " 1", "1.0", "0x10", "abc", "1e3"])?.to_string()
    })
}

fn read(data: &[u8], offset: usize, width: usize) -> Option<u128> {
    let bytes = data.get(offset..offset.checked_add(width)?)?;
    Some(
        bytes
            .iter()
            .rev()
            .fold(0u128, |acc, b| (acc << 8) | u128::from(*b)),
    )
}

fn parse(constant: &str, width: usize) -> Option<u128> {
    match width {
        1 => constant.parse::<u8>().ok().map(u128::from),
        2 => constant.parse::<u16>().ok().map(u128::from),
        4 => constant.parse::<u32>().ok().map(u128::from),
        8 => constant.parse::<u64>().ok().map(u128::from),
        _ => constant.parse::<u128>().ok(),
    }
}

/// `None` where the filter should be an error, else the comparison result.
fn reference(data: &[u8], comparator: &Comparator, left: &Side, right: &Side) -> Option<bool> {
    let Side::Mem { offset, width } = left else {
        return None;
    };
    let l = read(data, *offset, *width)?;
    let r = match right {
        Side::Mem {
            offset: ro,
            width: rw,
        } => {
            let r = read(data, *ro, *rw)?;
            (rw == width).then_some(r)?
        }
        Side::Const(c) => parse(c, *width)?,
    };
    Some(comparator.compare(l, r))
}
