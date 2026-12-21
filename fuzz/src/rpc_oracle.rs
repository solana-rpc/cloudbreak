//! The request oracle of `rpc_request_json` and `rpc_request_model`: a body goes through the
//! server's envelope parsing and per-method param decoding, and every answer is checked.

use cloudbreak_api::error::RpcError;
use cloudbreak_api::fuzz_api::{
    DecodeError, DecodedCall, JsonRpcResponse, MethodGates, RpcRequestPayload, decode_call,
};
use serde_json::Value;

use crate::model::METHODS;

/// The answer of the decoding stage for one request: `Ok` or a JSON-RPC error.
pub type Outcome = Result<(), (i32, String)>;

/// Checks one HTTP body and returns one outcome per request, or `None` on a parse error.
pub fn check_body(bytes: &[u8]) -> Option<Vec<Outcome>> {
    let payload: RpcRequestPayload = match serde_json::from_slice(bytes) {
        Ok(p) => p,
        Err(_) => {
            check_envelope(Value::Null, -32700, &RpcError::ParseError.to_string());
            return None;
        }
    };
    let requests = match payload {
        RpcRequestPayload::Single(r) => vec![r],
        RpcRequestPayload::Batch(rs) => rs,
    };
    Some(
        requests
            .into_iter()
            .map(|r| check_request(&r.method, &r.params, r.id))
            .collect(),
    )
}

/// Decodes one request with every optional method on and checks the answer.
pub fn check_request(method: &str, params: &Value, id: Value) -> Outcome {
    match decode_call(method, params, &MethodGates::ALL) {
        Ok(call) => {
            assert!(
                METHODS.contains(&method),
                "{method:?} decoded but is not served"
            );
            downstream(call);
            Ok(())
        }
        Err(DecodeError::MethodNotFound) => {
            assert!(
                !METHODS.contains(&method),
                "{method:?} is served but not found"
            );
            let e = RpcError::MethodNotFound;
            check_envelope(id, e.to_numeric_code(), &e.to_string());
            Err((-32601, e.to_string()))
        }
        Err(DecodeError::InvalidParams(msg)) => {
            assert!(is_param_error_text(&msg), "unexpected -32602 text: {msg:?}");
            check_envelope(id, -32602, &msg);
            Err((-32602, msg))
        }
    }
}

/// The three helper texts, the same as Agave's jsonrpc-core.
pub fn is_param_error_text(msg: &str) -> bool {
    msg == "`params` should be an array"
        || msg
            .strip_prefix("`params` should have at least ")
            .and_then(|r| r.strip_suffix(" argument(s)"))
            .is_some_and(|n| n.parse::<usize>().is_ok_and(|n| n >= 1))
        || (msg.starts_with("Invalid params: ") && msg.ends_with('.'))
}

/// The error envelope serializes and parses back with the same id and code.
fn check_envelope(id: Value, code: i32, message: &str) {
    let resp = JsonRpcResponse::<()>::error(id.clone(), code, message.to_string(), None);
    let bytes = serde_json::to_vec(&resp).expect("error envelope serializes");
    let back: Value = serde_json::from_slice(&bytes).expect("error envelope parses");
    assert_eq!(back["jsonrpc"], "2.0");
    assert!(back.get("result").is_none());
    assert_eq!(back["error"]["code"], code);
    assert!(
        same_id(&back["id"], &id),
        "id changed in the envelope: {id} -> {}",
        back["id"]
    );
}

/// serde_json's default float parsing can be off by one ulp, so a float id may move that much.
fn same_id(a: &Value, b: &Value) -> bool {
    match (a.as_f64(), b.as_f64()) {
        (Some(x), Some(y)) if a.is_f64() || b.is_f64() => {
            x == y || (x - y).abs() <= x.abs() * 1e-15
        }
        _ => a == b,
    }
}

/// Pure stages that run after decoding, before any database access.
fn downstream(call: DecodedCall) {
    match call {
        DecodedCall::GetProgramAccounts(program, config) => {
            let _ = program.parse::<solana_pubkey::Pubkey>();
            for f in config.and_then(|c| c.filters).unwrap_or_default() {
                let _ = f.verify();
            }
        }
        DecodedCall::GetAccountInfo(key, _)
        | DecodedCall::GetBalance(key, _)
        | DecodedCall::GetTokenAccountBalance(key, _)
        | DecodedCall::GetTokenSupply(key, _)
        | DecodedCall::GetTokenLargestAccounts(key, _)
        | DecodedCall::GetTokenAccountsByMint(key, _)
        | DecodedCall::GetTokenAccountsByOwner(key, _, _)
        | DecodedCall::GetTokenAccountsByDelegate(key, _, _) => {
            let _ = key.parse::<solana_pubkey::Pubkey>();
        }
        DecodedCall::GetMultipleAccounts(keys, _) => {
            for k in keys.iter().take(200) {
                let _ = k.parse::<solana_pubkey::Pubkey>();
            }
        }
        _ => {}
    }
}

/// Agave's `RpcProgramAccountsConfig` accepts a gPA config iff Cloudbreak's does, when it
/// has no `valueCmp` filter (a Cloudbreak-only filter).
pub fn check_gpa_config_parity(params: &Value) {
    let Some(config) = params.as_array().and_then(|a| a.get(1)) else {
        return;
    };
    if config.is_null() || config.to_string().contains("valueCmp") {
        return;
    }
    let ours = serde_json::from_value::<
        cloudbreak_core::modules::rpc_filter_type::RpcProgramAccountsConfig,
    >(config.clone());
    let agave = serde_json::from_value::<solana_rpc_client_api::config::RpcProgramAccountsConfig>(
        config.clone(),
    );
    assert_eq!(
        ours.is_ok(),
        agave.is_ok(),
        "gPA config parity: ours {:?} agave {:?} for {config}",
        ours.err().map(|e| e.to_string()),
        agave.err().map(|e| e.to_string()),
    );
}
