#![no_main]
//! Model calls rendered to JSON, 2 % of them byte-corrupted, through the request oracle.
//! Uncorrupted calls must get the answer the model expects.

use arbitrary::Unstructured;
use cloudbreak_fuzz::model::{Expect, call_any_with_expect};
use cloudbreak_fuzz::rpc_oracle::{check_body, check_gpa_config_parity};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    let mut u = Unstructured::new(bytes);
    let Ok((call, expect)) = call_any_with_expect(&mut u) else {
        return;
    };
    let mut body = serde_json::to_vec(&call.body(1)).expect("body serializes");
    let corrupt = cloudbreak_fuzz::chance(&mut u, 2).unwrap_or(false);
    if corrupt {
        corrupt_body(&mut u, &mut body);
    }
    let outcomes = check_body(&body);
    if corrupt {
        return;
    }
    let outcome = outcomes.expect("a rendered call parses").remove(0);
    let ok = match (&expect, &outcome) {
        (Expect::Ok, Ok(())) => true,
        (Expect::InvalidParams, Err((-32602, m))) => m.starts_with("Invalid params: "),
        (Expect::MissingParams(n), Err((-32602, m))) => {
            *m == format!("`params` should have at least {n} argument(s)")
        }
        (Expect::NotArray, Err((-32602, m))) => m == "`params` should be an array",
        (Expect::MethodNotFound, Err((-32601, _))) => true,
        (Expect::Any, Ok(()) | Err((-32602, _))) => true,
        _ => false,
    };
    assert!(
        ok,
        "expected {expect:?}, got {outcome:?} for {}",
        call.body(1)
    );
    if call.method == "getProgramAccounts" {
        check_gpa_config_parity(&call.params);
    }
});

/// One byte-level change: truncate, flip a byte, insert a JSON character, or duplicate a span.
fn corrupt_body(u: &mut Unstructured, body: &mut Vec<u8>) {
    let Ok(at) = u.int_in_range(0..=body.len().saturating_sub(1)) else {
        return;
    };
    match u.int_in_range(0..=3u8).unwrap_or(0) {
        0 => body.truncate(at),
        1 => body[at] ^= u.arbitrary::<u8>().unwrap_or(1).max(1),
        2 => body.insert(at, *u.choose(b"\",}]:[{").unwrap_or(&b'"')),
        _ => {
            let end = (at + u.int_in_range(1..=16usize).unwrap_or(1)).min(body.len());
            let span = body[at..end].to_vec();
            body.splice(at..at, span);
        }
    }
}
