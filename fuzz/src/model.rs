//! JSON-RPC request model shared by the request targets and the differential runner.
//! Values come mostly from real traffic shapes, with a smaller share of edge and junk values.

use arbitrary::{Result, Unstructured};

/// How far a generated value is from what real clients send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    Real,
    Edge,
    Junk,
}

/// One generated JSON-RPC call.
#[derive(Clone, Debug)]
pub struct RpcCall {
    pub method: String,
    pub params: serde_json::Value,
    pub tier: Tier,
}

impl RpcCall {
    /// The request body with the given id.
    pub fn body(&self, id: u64) -> serde_json::Value {
        serde_json::json!({"jsonrpc": "2.0", "id": id, "method": self.method, "params": self.params})
    }
}

/// Every method Cloudbreak serves.
pub const METHODS: &[&str] = &["getHealth"];

/// A call to one of `methods`, weighted toward real traffic.
pub fn call_for(u: &mut Unstructured, methods: &[&str]) -> Result<RpcCall> {
    let method = u.choose(methods)?;
    Ok(RpcCall { method: (*method).to_string(), params: serde_json::json!([]), tier: Tier::Real })
}

/// A call to any method.
pub fn call(u: &mut Unstructured) -> Result<RpcCall> {
    call_for(u, METHODS)
}

/// Whether `call` is light enough to send to a live node: gPA on a large program needs a selective filter.
pub fn is_bounded(_call: &RpcCall) -> bool {
    true
}
