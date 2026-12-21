//! Normalizes JSON-RPC answers and classifies how a target answer differs from the reference.

use std::collections::BTreeMap;

use serde_json::{Value, json};

/// A JSON-RPC answer with the parts that vary between nodes taken out.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Error { code: i64, message: String },
    Result { slot: Option<u64>, value: Value },
    Malformed,
}

impl Outcome {
    pub fn slot(&self) -> Option<u64> {
        match self {
            Outcome::Result { slot, .. } => *slot,
            _ => None,
        }
    }

    pub fn value(&self) -> Option<&Value> {
        match self {
            Outcome::Result { value, .. } => Some(value),
            _ => None,
        }
    }
}

/// Reads a JSON-RPC body. `context` is split off, so `apiVersion` and the slot never count as a difference.
pub fn outcome(body: &Value) -> Outcome {
    if let Some(err) = body.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(0);
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        return Outcome::Error { code, message };
    }
    let Some(result) = body.get("result") else {
        return Outcome::Malformed;
    };
    match (result.get("context"), result.get("value")) {
        (Some(ctx), Some(value)) if result.as_object().is_some_and(|o| o.len() == 2) => {
            Outcome::Result {
                slot: ctx.get("slot").and_then(Value::as_u64),
                value: normalize(value.clone()),
            }
        }
        _ => Outcome::Result {
            slot: None,
            value: normalize(result.clone()),
        },
    }
}

/// `outcome` without per-slot vote fields, which move between any two reads of getVoteAccounts.
pub fn outcome_for(method: &str, body: &Value) -> Outcome {
    let mut o = outcome(body);
    if method == "getVoteAccounts"
        && let Outcome::Result { value, .. } = &mut o
    {
        for list in ["current", "delinquent"] {
            for v in value
                .get_mut(list)
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if let Some(m) = v.as_object_mut() {
                    for k in ["lastVote", "rootSlot", "epochCredits"] {
                        m.remove(k);
                    }
                }
            }
        }
    }
    o
}

/// Sorts account, address and vote-account lists by key; leaves positional arrays alone.
pub fn normalize(v: Value) -> Value {
    match v {
        Value::Array(items) => {
            let mut items: Vec<Value> = items.into_iter().map(normalize).collect();
            for key in ["pubkey", "address", "votePubkey"] {
                if !items.is_empty()
                    && items
                        .iter()
                        .all(|i| i.get(key).is_some_and(Value::is_string))
                {
                    items.sort_by(|a, b| a[key].as_str().cmp(&b[key].as_str()));
                    break;
                }
            }
            Value::Array(items)
        }
        // The replacement blockhash differs between any two nodes.
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(k, _)| k != "replacementBlockhash")
                .map(|(k, v)| (k, normalize(v)))
                .collect(),
        ),
        other => other,
    }
}

/// Up to `limit` leaf paths where `a` and `b` differ, with both values.
pub fn diff_paths(a: &Value, b: &Value, limit: usize) -> Vec<Value> {
    let mut out = Vec::new();
    walk(a, b, String::new(), &mut out, limit);
    out
}

fn walk(a: &Value, b: &Value, path: String, out: &mut Vec<Value>, limit: usize) {
    if out.len() >= limit || a == b {
        return;
    }
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
            for k in keys {
                let (va, vb) = (
                    x.get(k).unwrap_or(&Value::Null),
                    y.get(k).unwrap_or(&Value::Null),
                );
                let missing = !x.contains_key(k) || !y.contains_key(k);
                if missing {
                    out.push(json!({"path": format!("{path}/{k}"), "target": x.get(k), "reference": y.get(k)}));
                } else {
                    walk(va, vb, format!("{path}/{k}"), out, limit);
                }
            }
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            for (i, (va, vb)) in x.iter().zip(y).enumerate() {
                walk(va, vb, format!("{path}/{i}"), out, limit);
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            out.push(
                json!({"path": format!("{path}/length"), "target": x.len(), "reference": y.len()}),
            );
        }
        _ => out.push(json!({"path": path, "target": trim(a, 300), "reference": trim(b, 300)})),
    }
}

/// `{pubkey: account}` for an account list answer such as getProgramAccounts.
pub fn account_map(value: &Value) -> Option<BTreeMap<String, Value>> {
    let items = value.as_array()?;
    items
        .iter()
        .map(|i| {
            Some((
                i.get("pubkey")?.as_str()?.to_string(),
                i.get("account")?.clone(),
            ))
        })
        .collect()
}

/// Pubkeys listed by only one side, or with a different account on each side.
pub fn differing_pubkeys(a: &BTreeMap<String, Value>, b: &BTreeMap<String, Value>) -> Vec<String> {
    let mut keys: Vec<String> = a
        .keys()
        .chain(b.keys())
        .filter(|k| a.get(*k) != b.get(*k))
        .cloned()
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

/// The JSON text of `v`, cut to `max` bytes.
pub fn trim(v: &Value, max: usize) -> Value {
    let s = v.to_string();
    if s.len() <= max {
        return v.clone();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    Value::String(format!("{}… ({} bytes)", &s[..end], s.len()))
}

/// A difference with a documented cause: counted, not reported.
pub struct Known {
    pub name: &'static str,
    pub reason: &'static str,
}

pub const KNOWN: &[Known] = &[
    Known {
        name: "reference_unsupported",
        reason: "The reference lacks the index or method the call needs, so nothing is compared.",
    },
    Known {
        name: "target_unindexed_key",
        reason: "The target answers -32010: its config excludes the key from its indexes.",
    },
    Known {
        name: "unindexed_owner",
        reason: "The target stores no accounts of this owner (--unindexed-owner), so it has no data to return.",
    },
    Known {
        name: "value_cmp_extension",
        reason: "valueCmp is a Cloudbreak filter. Agave rejects it with -32602.",
    },
    Known {
        name: "chain_tip",
        reason: "getSlot, getBlockHeight and getVersion differ between any two nodes.",
    },
];

const TIP_METHODS: &[&str] = &["getSlot", "getBlockHeight", "getVersion"];

/// Whether the reference answer means it cannot serve this call at all.
pub fn reference_unsupported(r: &Outcome) -> bool {
    match r {
        Outcome::Error { code, message } => {
            matches!(*code, -32601 | -32010 | -32012)
                || (*code == -32600 && message.contains("index"))
        }
        _ => false,
    }
}

/// The documented cause of a difference that needs no extra request, if any.
pub fn known_cause(method: &str, params: &Value, t: &Outcome, r: &Outcome) -> Option<&'static str> {
    if reference_unsupported(r) {
        return Some("reference_unsupported");
    }
    if matches!(t, Outcome::Error { code: -32010, .. }) {
        return Some("target_unindexed_key");
    }
    if params.to_string().contains("valueCmp") && matches!(r, Outcome::Error { code: -32602, .. }) {
        return Some("value_cmp_extension");
    }
    let both_results = matches!((t, r), (Outcome::Result { .. }, Outcome::Result { .. }));
    if both_results && TIP_METHODS.contains(&method) {
        return Some("chain_tip");
    }
    None
}

/// The class name of a difference between two parsed answers.
pub fn class_of(t: &Outcome, r: &Outcome) -> &'static str {
    match (t, r) {
        _ if t == r => "match",
        (Outcome::Malformed, _) => "target_malformed",
        (_, Outcome::Malformed) => "reference_malformed",
        (Outcome::Error { .. }, Outcome::Result { .. }) => "error_vs_result",
        (Outcome::Result { .. }, Outcome::Error { .. }) => "result_vs_error",
        (Outcome::Error { code: a, .. }, Outcome::Error { code: b, .. }) if a != b => "error_code",
        (Outcome::Error { .. }, Outcome::Error { .. }) => "error_message",
        (Outcome::Result { value: a, .. }, Outcome::Result { value: b, .. }) if a != b => {
            "result_diff"
        }
        _ => "match",
    }
}

/// How the differing entries of two getMultipleAccounts answers split up.
#[derive(Debug, Default, PartialEq)]
pub struct GmaSplit {
    /// Both sides have the account with different content, read at different slots.
    pub drift: usize,
    /// The target has null and the reference's account has an unindexed owner.
    pub unindexed: usize,
    /// Everything else.
    pub real: usize,
}

pub fn split_gma(
    t: &Value,
    r: &Value,
    slots_differ: bool,
    unindexed: &[String],
) -> Option<GmaSplit> {
    let (t, r) = (t.as_array()?, r.as_array()?);
    if t.len() != r.len() {
        return None;
    }
    let mut split = GmaSplit::default();
    for (a, b) in t.iter().zip(r).filter(|(a, b)| a != b) {
        let owner = b.get("owner").and_then(Value::as_str);
        if !a.is_null() && !b.is_null() && slots_differ {
            split.drift += 1;
        } else if a.is_null() && owner.is_some_and(|o| unindexed.iter().any(|u| u == o)) {
            split.unindexed += 1;
        } else {
            split.real += 1;
        }
    }
    Some(split)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorts_account_lists_and_drops_context() {
        let a = json!({"result": {"context": {"slot": 5, "apiVersion": "x"}, "value": [{"pubkey": "b"}, {"pubkey": "a"}]}});
        let b = json!({"result": {"context": {"slot": 6}, "value": [{"pubkey": "a"}, {"pubkey": "b"}]}});
        assert_eq!(class_of(&outcome(&a), &outcome(&b)), "match");
    }

    #[test]
    fn splits_gma_entries() {
        let t = json!([null, {"owner": "A", "data": 1}, null]);
        let r = json!([{"owner": "T"}, {"owner": "A", "data": 2}, {"owner": "B"}]);
        let s = split_gma(&t, &r, true, &["T".to_string()]).unwrap();
        assert_eq!(
            s,
            GmaSplit {
                drift: 1,
                unindexed: 1,
                real: 1
            }
        );
    }

    #[test]
    fn reports_leaf_paths() {
        let d = diff_paths(
            &json!({"x": {"y": 1}, "z": [1]}),
            &json!({"x": {"y": 2}, "z": [1, 2]}),
            10,
        );
        assert_eq!(d.len(), 2);
        assert_eq!(d[0]["path"], "/x/y");
    }
}
