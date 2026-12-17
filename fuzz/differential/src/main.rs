//! Differential runner: sends generated JSON-RPC calls to Cloudbreak targets and to a reference
//! RPC node, and records the answers that differ. See `fuzz/README.md`.

mod compare;
mod http;
mod report;

use std::{path::PathBuf, sync::Arc, time::Duration};

use arbitrary::Unstructured;
use clap::Parser;
use cloudbreak_fuzz::model::{self, RpcCall};
use rand::{RngCore, SeedableRng, rngs::StdRng};
use serde_json::{Value, json};
use tokio::time::Instant;

use compare::{
    Outcome, account_map, class_of, diff_paths, differing_pubkeys, known_cause, outcome, trim,
};
use http::{Endpoint, Reply};
use report::{Report, Verdict};

const MAX_RATE: f64 = 5.0;

#[derive(Parser, Debug)]
#[command(about = "Compare Cloudbreak answers with a reference RPC node")]
struct Args {
    /// Node under test as `name=URL`. Repeat for more nodes; each runs its own call stream.
    #[arg(long = "target", required = true, value_parser = parse_target)]
    targets: Vec<(String, String)>,
    /// Reference RPC URL, usually an Agave node.
    #[arg(long)]
    reference: String,
    /// Second reference, asked only when the first answers that it lacks the index or method.
    #[arg(long)]
    fallback_reference: Option<String>,
    /// Methods to call. Default: the model methods the target does not answer with -32601,
    /// without getLargestAccounts and getSupply.
    #[arg(long, value_delimiter = ',')]
    methods: Vec<String>,
    /// Requests per second per endpoint (at most 5).
    #[arg(long, default_value_t = 1.0)]
    rate: f64,
    /// Run time, such as 90s, 3m or 1h.
    #[arg(long, default_value = "60s", value_parser = parse_duration)]
    duration: Duration,
    /// Stop each target after this many generated calls.
    #[arg(long)]
    max_calls: Option<u64>,
    /// RNG seed. A run with the same seed and model sends the same calls.
    #[arg(long)]
    seed: Option<u64>,
    /// Value tiers to send.
    #[arg(long, value_delimiter = ',', default_value = "real,edge,junk")]
    tiers: Vec<String>,
    /// Output folder for diffs.jsonl and summary.json.
    #[arg(long, default_value = "differential-out")]
    out: PathBuf,
    /// Stop reading an answer beyond this size and record it as too large.
    #[arg(long, default_value_t = 20_000_000)]
    max_response_bytes: usize,
    /// Per-request timeout in seconds.
    #[arg(long, default_value_t = 30)]
    timeout: u64,
    /// Owner program the targets do not store, such as a token program on a gPA-only node. Repeatable.
    #[arg(long = "unindexed-owner")]
    unindexed_owners: Vec<String>,
    /// Print the generated calls for --methods (default: all) and exit without sending anything.
    #[arg(long)]
    dry_run: bool,
}

fn parse_target(s: &str) -> Result<(String, String), String> {
    let (name, url) = s.split_once('=').ok_or("expected name=URL")?;
    Ok((name.to_string(), url.to_string()))
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let (num, mult) = match s.chars().last() {
        Some('s') => (&s[..s.len() - 1], 1),
        Some('m') => (&s[..s.len() - 1], 60),
        Some('h') => (&s[..s.len() - 1], 3_600),
        _ => (s, 1),
    };
    num.parse::<u64>()
        .map(|n| Duration::from_secs(n * mult))
        .map_err(|e| e.to_string())
}

struct Ctx {
    reference: Endpoint,
    fallback: Option<Endpoint>,
    unindexed_owners: Vec<String>,
    report: Report,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    if !(args.rate > 0.0 && args.rate <= MAX_RATE) {
        eprintln!("--rate must be in (0, {MAX_RATE}]");
        std::process::exit(2);
    }
    let seed = args.seed.unwrap_or_else(|| rand::thread_rng().next_u64());
    println!("seed {seed}");
    if args.dry_run {
        let all: Vec<String> = model::METHODS.iter().map(|m| m.to_string()).collect();
        let methods = if args.methods.is_empty() {
            all
        } else {
            args.methods.clone()
        };
        let methods: Vec<&str> = methods.iter().map(String::as_str).collect();
        let mut rng = StdRng::seed_from_u64(seed);
        for id in 0..args.max_calls.unwrap_or(20) {
            match generate(&mut rng, &methods, &args.tiers) {
                Some(c) => println!("{:?} {}", c.tier, c.body(id)),
                None => println!("generation failed"),
            }
        }
        return;
    }
    let timeout = Duration::from_secs(args.timeout);
    let endpoint = |name: &str, url: &str| {
        Endpoint::new(name, url, args.rate, timeout, args.max_response_bytes)
    };
    let ctx = Arc::new(Ctx {
        reference: endpoint("reference", &args.reference),
        fallback: args
            .fallback_reference
            .as_deref()
            .map(|u| endpoint("fallback", u)),
        unindexed_owners: args.unindexed_owners.clone(),
        report: Report::create(&args.out).expect("create output folder"),
    });
    let deadline = Instant::now() + args.duration;
    let mut tasks = Vec::new();
    for (i, (name, url)) in args.targets.iter().enumerate() {
        let target = endpoint(name, url);
        let methods = if args.methods.is_empty() {
            served_methods(&target).await
        } else {
            args.methods.clone()
        };
        println!("{name}: methods {}", methods.join(","));
        let ctx = ctx.clone();
        let (tiers, max_calls) = (args.tiers.clone(), args.max_calls);
        let target_seed = seed.wrapping_add(i as u64);
        tasks.push(tokio::spawn(async move {
            run_target(
                ctx,
                target,
                methods,
                tiers,
                target_seed,
                deadline,
                max_calls,
            )
            .await
        }));
    }
    for t in tasks {
        t.await.expect("target task");
    }
    ctx.report.finish(seed).expect("write summary");
}

/// Methods that make an Agave reference scan all accounts. Only `--methods` turns them on.
const HEAVY_ON_REFERENCE: &[&str] = &["getLargestAccounts", "getSupply"];

/// Model methods the target answers with anything but "Method not found".
async fn served_methods(target: &Endpoint) -> Vec<String> {
    let mut served = Vec::new();
    for m in model::METHODS
        .iter()
        .filter(|m| !HEAVY_ON_REFERENCE.contains(m))
    {
        let probe = json!({"jsonrpc": "2.0", "id": 0, "method": m, "params": "probe"});
        match target.send(&probe).await.0.json().map(outcome) {
            Some(Outcome::Error { code: -32601, .. }) => {}
            Some(_) => served.push(m.to_string()),
            None => eprintln!("{}: probe of {m} failed; skipping it", target.name),
        }
    }
    served
}

/// A bounded call from the model in one of `tiers`, or None after many tries.
fn generate(rng: &mut StdRng, methods: &[&str], tiers: &[String]) -> Option<RpcCall> {
    let mut bytes = vec![0u8; 4_096];
    for _ in 0..200 {
        rng.fill_bytes(&mut bytes);
        let Ok(call) = model::call_for(&mut Unstructured::new(&bytes), methods) else {
            continue;
        };
        let tier = format!("{:?}", call.tier).to_lowercase();
        if model::is_bounded(&call) && tiers.contains(&tier) {
            return Some(call);
        }
    }
    None
}

async fn run_target(
    ctx: Arc<Ctx>,
    target: Endpoint,
    methods: Vec<String>,
    tiers: Vec<String>,
    seed: u64,
    deadline: Instant,
    max_calls: Option<u64>,
) {
    let mut rng = StdRng::seed_from_u64(seed);
    let methods: Vec<&str> = methods.iter().map(String::as_str).collect();
    if methods.is_empty() {
        eprintln!("{}: no methods to call", target.name);
        return;
    }
    let mut n = 0u64;
    while Instant::now() < deadline && max_calls.is_none_or(|m| n < m) {
        n += 1;
        let Some(call) = generate(&mut rng, &methods, &tiers) else {
            ctx.report
                .count(&target.name, "-", "-", "generation_failed");
            continue;
        };
        let verdict = evaluate(&ctx, &target, &call, n).await;
        ctx.report.record(&target.name, &call, verdict);
    }
}

/// Sends `call` to the target and the reference and decides how the answers differ.
async fn evaluate(ctx: &Ctx, target: &Endpoint, call: &RpcCall, id: u64) -> Verdict {
    let body = call.body(id);
    let ((tr, tms), (mut rr, mut rms)) =
        tokio::join!(target.send(&body), ctx.reference.send(&body));
    let mut v = Verdict::new(&body, &target.name, &ctx.reference.name);
    let mut r_out = rr.json().map(|b| compare::outcome_for(&call.method, b));
    if let (Some(fb), Some(r)) = (&ctx.fallback, &r_out)
        && compare::reference_unsupported(r)
    {
        (rr, rms) = fb.send(&body).await;
        r_out = rr.json().map(|b| compare::outcome_for(&call.method, b));
        v.reference = fb.name.clone();
    }
    v.latency(tms, rms);
    v.responses(&tr, &rr);
    let (t, r) = match (
        tr.json().map(|b| compare::outcome_for(&call.method, b)),
        r_out,
    ) {
        (None, _) if matches!((&tr, &rr), (Reply::TooLarge { .. }, Reply::TooLarge { .. })) => {
            return v.class("both_too_large");
        }
        (None, _) => return v.class(transport_class(&tr)),
        (_, None) => return v.class("reference_failed"),
        (Some(t), Some(r)) => (t, r),
    };
    v.slots(t.slot(), r.slot());
    let class = class_of(&t, &r);
    if class == "match" {
        return v.class("match");
    }
    if let Some(k) = known_cause(&call.method, &call.params, &t, &r) {
        return v.known(k);
    }
    if matches!(class, "error_code" | "error_message") {
        return v
            .class(class)
            .diff(json!([{"target": format!("{t:?}"), "reference": format!("{r:?}")}]));
    }
    // A data difference may be a race between two nodes at different slots: ask both once more.
    let reference = if v.reference == "fallback" {
        ctx.fallback.as_ref().unwrap()
    } else {
        &ctx.reference
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let ((tr2, _), (rr2, _)) = tokio::join!(target.send(&body), reference.send(&body));
    let (Some(t2), Some(r2)) = (
        tr2.json().map(|b| compare::outcome_for(&call.method, b)),
        rr2.json().map(|b| compare::outcome_for(&call.method, b)),
    ) else {
        return v.class(class).diff(paths(&t, &r));
    };
    let class2 = class_of(&t2, &r2);
    if class2 == "match" {
        return v.class("slot_race");
    }
    if let Some(cause) = resolve_accounts(ctx, call, &t2, &r2).await {
        return v.class(cause);
    }
    v.responses(&tr2, &rr2);
    v.slots(t2.slot(), r2.slot());
    if class2 == "result_diff"
        && let (Some(a), Some(b), Some(a2), Some(b2)) = (
            t.value().and_then(account_map),
            r.value().and_then(account_map),
            t2.value().and_then(account_map),
            r2.value().and_then(account_map),
        )
    {
        let first = differing_pubkeys(&a, &b);
        let both: Vec<String> = differing_pubkeys(&a2, &b2)
            .into_iter()
            .filter(|k| first.contains(k))
            .collect();
        let slot = t2.slot().max(r2.slot());
        let stable = stable_pubkeys(target, reference, &body, &both, slot, id).await;
        if stable.is_empty() {
            return v.class("slot_race");
        }
        let detail: Vec<Value> = stable
            .iter()
            .take(20)
            .map(|k| json!({"pubkey": k, "target": a2.get(k).map(|x| trim(x, 400)), "reference": b2.get(k).map(|x| trim(x, 400))}))
            .collect();
        return v
            .class("result_diff")
            .still_differs(stable.len())
            .diff(Value::Array(detail));
    }
    v.class(class2).diff(paths(&t2, &r2))
}

fn paths(t: &Outcome, r: &Outcome) -> Value {
    match (t.value(), r.value()) {
        (Some(a), Some(b)) => Value::Array(diff_paths(a, b, 20)),
        _ => json!([{"target": format!("{t:?}"), "reference": format!("{r:?}")}]),
    }
}

fn transport_class(r: &Reply) -> &'static str {
    match r {
        Reply::TooLarge { .. } => "target_too_large",
        Reply::Timeout => "target_timeout",
        Reply::Transport(_) => "target_transport",
        Reply::NotJson { .. } => "target_not_json",
        Reply::Json { .. } => unreachable!(),
    }
}

/// Of `keys`, those whose current state both nodes agree on: their list difference is not a race.
async fn stable_pubkeys(
    t: &Endpoint,
    r: &Endpoint,
    req: &Value,
    keys: &[String],
    slot: Option<u64>,
    id: u64,
) -> Vec<String> {
    let mut stable = Vec::new();
    let commitment = commitment_of(&req["params"]);
    for chunk in keys.chunks(100) {
        let mut cfg = json!({"encoding": "base64"});
        if let Some(c) = &commitment {
            cfg["commitment"] = c.clone();
        }
        if let Some(s) = slot {
            cfg["minContextSlot"] = json!(s);
        }
        let gma = json!({"jsonrpc": "2.0", "id": id, "method": "getMultipleAccounts", "params": [chunk, cfg]});
        let ((ta, _), (ra, _)) = tokio::join!(t.send(&gma), r.send(&gma));
        let (
            Some(Outcome::Result {
                value: Value::Array(x),
                ..
            }),
            Some(Outcome::Result {
                value: Value::Array(y),
                ..
            }),
        ) = (ta.json().map(outcome), ra.json().map(outcome))
        else {
            continue;
        };
        stable.extend(
            chunk
                .iter()
                .zip(x.iter().zip(&y))
                .filter(|(_, (a, b))| a == b)
                .map(|(k, _)| k.clone()),
        );
    }
    stable
}

fn commitment_of(params: &Value) -> Option<Value> {
    params
        .as_array()?
        .iter()
        .rev()
        .find_map(|p| p.get("commitment").cloned())
}

/// Explains a persisting single-account or getMultipleAccounts difference as slot drift or an
/// unindexed owner, if every differing entry has one of those causes.
async fn resolve_accounts(
    ctx: &Ctx,
    call: &RpcCall,
    t: &Outcome,
    r: &Outcome,
) -> Option<&'static str> {
    let slots_differ = t.slot().is_some() && t.slot() != r.slot();
    let (tv, rv) = (t.value(), r.value());
    if call.method == "getMultipleAccounts" {
        let s = compare::split_gma(tv?, rv?, slots_differ, &ctx.unindexed_owners)?;
        return match s {
            _ if s.real > 0 => None,
            _ if s.unindexed > 0 => Some("known:unindexed_owner"),
            _ => Some("slot_race"),
        };
    }
    // A zero balance on the target may mean an unindexed owner, so it is not treated as drift.
    let present = |v: Option<&Value>| v.is_some_and(|v| !v.is_null() && v != &json!(0));
    let both_values = present(tv) && present(rv);
    if slots_differ
        && both_values
        && matches!(call.method.as_str(), "getAccountInfo" | "getBalance")
    {
        return Some("slot_race");
    }
    if ctx.unindexed_owners.is_empty() {
        return None;
    }
    let key = call.params.get(0).and_then(Value::as_str)?;
    let req = json!({"jsonrpc": "2.0", "id": 0, "method": "getAccountInfo",
        "params": [key, {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}]});
    let (reply, _) = ctx.reference.send(&req).await;
    let owner = reply
        .json()
        .and_then(|b| b.pointer("/result/value/owner"))
        .and_then(Value::as_str)?;
    ctx.unindexed_owners
        .iter()
        .any(|x| x == owner)
        .then_some("known:unindexed_owner")
}
