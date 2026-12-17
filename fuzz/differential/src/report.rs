//! Verdicts per call, `diffs.jsonl` for reported differences, and `summary.json` with counts and latencies.

use std::{
    collections::BTreeMap,
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
};

use cloudbreak_fuzz::model::RpcCall;
use serde_json::{Value, json};

use crate::{
    compare::{KNOWN, trim},
    http::Reply,
};

const TRIM_BYTES: usize = 4_000;

/// Classes that are counted but not written to `diffs.jsonl`.
fn is_reported(class: &str) -> bool {
    !matches!(
        class,
        "match" | "slot_race" | "both_too_large" | "generation_failed"
    ) && !class.starts_with("known:")
}

/// How one call compared, with what `diffs.jsonl` needs.
pub struct Verdict {
    pub class: String,
    pub reference: String,
    record: Value,
    latency: (u64, u64),
}

impl Verdict {
    pub fn new(request: &Value, target: &str, reference: &str) -> Self {
        Self {
            class: String::new(),
            reference: reference.to_string(),
            record: json!({"target": target, "request": request}),
            latency: (0, 0),
        }
    }

    pub fn latency(&mut self, target_ms: u64, reference_ms: u64) {
        self.latency = (target_ms, reference_ms);
        self.record["latency_ms"] = json!({"target": target_ms, "reference": reference_ms});
    }

    pub fn responses(&mut self, t: &Reply, r: &Reply) {
        self.record["target_response"] = reply_json(t);
        self.record["reference_response"] = reply_json(r);
    }

    pub fn slots(&mut self, t: Option<u64>, r: Option<u64>) {
        self.record["slots"] = json!({"target": t, "reference": r});
    }

    pub fn class(mut self, class: &str) -> Self {
        self.class = class.to_string();
        self
    }

    pub fn known(self, name: &str) -> Self {
        self.class(&format!("known:{name}"))
    }

    pub fn diff(mut self, diff: Value) -> Self {
        self.record["diff"] = diff;
        self
    }

    pub fn still_differs(mut self, n: usize) -> Self {
        self.record["still_differing_pubkeys"] = json!(n);
        self
    }
}

fn reply_json(r: &Reply) -> Value {
    match r {
        Reply::Json { status, body } => json!({"http": status, "body": trim(body, TRIM_BYTES)}),
        Reply::NotJson { status, snippet } => json!({"http": status, "not_json": snippet}),
        Reply::TooLarge { read } => json!({"too_large_after_bytes": read}),
        Reply::Timeout => json!({"timeout": true}),
        Reply::Transport(e) => json!({"transport_error": e}),
    }
}

struct State {
    /// target → method → tier → class → count
    counts: BTreeMap<String, BTreeMap<String, BTreeMap<String, BTreeMap<String, u64>>>>,
    /// "target|method" or "reference|method" → latencies in ms
    latencies: BTreeMap<String, Vec<u64>>,
    diffs: File,
}

pub struct Report {
    dir: PathBuf,
    state: Mutex<State>,
}

impl Report {
    pub fn create(dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let diffs = File::create(dir.join("diffs.jsonl"))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            state: Mutex::new(State {
                counts: BTreeMap::new(),
                latencies: BTreeMap::new(),
                diffs,
            }),
        })
    }

    pub fn count(&self, target: &str, method: &str, tier: &str, class: &str) {
        let mut s = self.state.lock().unwrap();
        let by_method = s.counts.entry(target.to_string()).or_default();
        *by_method
            .entry(method.into())
            .or_default()
            .entry(tier.into())
            .or_default()
            .entry(class.into())
            .or_default() += 1;
    }

    pub fn record(&self, target: &str, call: &RpcCall, mut v: Verdict) {
        let tier = format!("{:?}", call.tier).to_lowercase();
        self.count(target, &call.method, &tier, &v.class);
        let mut s = self.state.lock().unwrap();
        s.latencies
            .entry(format!("{target}|{}", call.method))
            .or_default()
            .push(v.latency.0);
        s.latencies
            .entry(format!("{}|{}", v.reference, call.method))
            .or_default()
            .push(v.latency.1);
        if is_reported(&v.class) {
            v.record["method"] = json!(call.method);
            v.record["tier"] = json!(tier);
            v.record["class"] = json!(v.class);
            v.record["reference"] = json!(v.reference);
            let line = v.record.to_string();
            if let Err(e) = writeln!(s.diffs, "{line}") {
                eprintln!("write diffs.jsonl: {e}");
            }
        }
    }

    /// Writes `summary.json` and prints totals per class.
    pub fn finish(&self, seed: u64) -> std::io::Result<()> {
        let s = self.state.lock().unwrap();
        let mut totals: BTreeMap<String, u64> = BTreeMap::new();
        for methods in s.counts.values() {
            for tiers in methods.values() {
                for classes in tiers.values() {
                    for (c, n) in classes {
                        *totals.entry(c.clone()).or_default() += n;
                    }
                }
            }
        }
        let latencies: BTreeMap<&String, Value> =
            s.latencies.iter().map(|(k, v)| (k, stats(v))).collect();
        let known: BTreeMap<&str, &str> = KNOWN.iter().map(|k| (k.name, k.reason)).collect();
        let summary = json!({"seed": seed, "totals": totals, "counts": s.counts, "latency_ms": latencies, "known_divergences": known});
        std::fs::write(
            self.dir.join("summary.json"),
            serde_json::to_string_pretty(&summary)?,
        )?;
        let calls: u64 = totals
            .iter()
            .filter(|(c, _)| *c != "generation_failed")
            .map(|(_, n)| n)
            .sum();
        let reported: u64 = totals
            .iter()
            .filter(|(c, _)| is_reported(c))
            .map(|(_, n)| n)
            .sum();
        println!("calls {calls}, reported differences {reported}");
        for (c, n) in &totals {
            println!("  {c:<36} {n}");
        }
        println!("output in {}", self.dir.display());
        Ok(())
    }
}

fn stats(v: &[u64]) -> Value {
    let mut v = v.to_vec();
    v.sort_unstable();
    let at = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    json!({"count": v.len(), "p50": at(0.5), "p95": at(0.95), "max": v[v.len() - 1]})
}
