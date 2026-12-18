#![no_main]
//! Raw bytes as the HTTP body: envelope parsing, then each request's param decoding.

use cloudbreak_fuzz::rpc_oracle::{check_body, check_gpa_config_parity};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|bytes: &[u8]| {
    let _ = check_body(bytes);
    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(bytes)
        && v.get("method").and_then(|m| m.as_str()) == Some("getProgramAccounts")
        && let Some(params) = v.get("params")
    {
        check_gpa_config_parity(params);
    }
});
