//! Debug route query strings: `/debug/modules/gpa_cache` in the API and the query tracker's
//! `DebugQuery`. Each parser must match a reference model of its documented keys, keep its
//! own invariants, and parse a canonical rendering of its result back to the same value.
#![no_main]

use arbitrary::{Result, Unstructured};
use cloudbreak_api::fuzz_api::{GpaCacheParamsView, gpa_cache_params};
use cloudbreak_fuzz::{PROGRAMS, chance, pick};
use cloudbreak_query_tracker::server::operational::{DebugQuery, Dir};
use libfuzzer_sys::fuzz_target;
use solana_pubkey::Pubkey;

fuzz_target!(|bytes: &[u8]| {
    let _ = run(&mut Unstructured::new(bytes));
});

fn run(u: &mut Unstructured) -> Result<()> {
    if chance(u, 50)? {
        let query = query(u, GPA_KEYS, gpa_value)?;
        check_gpa_cache(query.as_deref());
    } else {
        let query = query(u, TRACKER_KEYS, tracker_value)?;
        check_debug_query(query.as_deref());
    }
    Ok(())
}

const GPA_KEYS: &[&str] = &[
    "detail",
    "program",
    "with_pubkeys",
    "min_size_bytes",
    "max_size_bytes",
    "min_cache_hit_percent",
    "max_cache_hit_percent",
    "limit",
];

const TRACKER_KEYS: &[&str] = &[
    "limit",
    "order",
    "dir",
    "example",
    "pattern_id",
    "verbose",
    "min_ratio",
    "max_ratio",
    "filter",
];

/// A query string: known keys 85 %, unknown or odd keys 10 %, raw junk 5 %; sometimes absent.
fn query(
    u: &mut Unstructured,
    keys: &[&'static str],
    value: fn(&mut Unstructured, &str) -> Result<String>,
) -> Result<Option<String>> {
    if chance(u, 3)? {
        return Ok(None);
    }
    if chance(u, 5)? {
        let raw: Vec<u8> = u.arbitrary()?;
        return Ok(Some(String::from_utf8_lossy(&raw).into_owned()));
    }
    let count = u.int_in_range(0..=6)?;
    let mut pairs = Vec::new();
    for _ in 0..count {
        let key = if chance(u, 90)? {
            pick(u, keys)?.to_string()
        } else {
            pick(
                u,
                &[
                    "pubkey", "Detail", "detail ", "", "sort", "%64etail", "limit[]", "a=b",
                ],
            )?
            .to_string()
        };
        let mut pair = key.clone();
        if !chance(u, 5)? {
            pair.push('=');
            pair.push_str(&value(u, &key)?);
        }
        pairs.push(pair);
    }
    let sep = if chance(u, 95)? {
        "&"
    } else {
        pick(u, &["&&", ";", "&=&"])?
    };
    Ok(Some(pairs.join(sep)))
}

fn number(u: &mut Unstructured) -> Result<String> {
    Ok(match u.int_in_range(0..=99u8)? {
        0..80 => pick(
            u,
            &["0", "1", "10", "50", "100", "1024", "65536", "1048576"],
        )?
        .to_string(),
        80..90 => u.arbitrary::<u64>()?.to_string(),
        _ => pick(
            u,
            &[
                "-1",
                "+5",
                "18446744073709551615",
                "18446744073709551616",
                "1e3",
                "0x10",
                " 1",
                "",
                "1.5",
            ],
        )?
        .to_string(),
    })
}

fn float(u: &mut Unstructured) -> Result<String> {
    Ok(match u.int_in_range(0..=99u8)? {
        0..80 => pick(u, &["0", "0.5", "1", "50", "99.9", "100", "2.5"])?.to_string(),
        80..90 => u.arbitrary::<f64>()?.to_string(),
        _ => pick(
            u,
            &[
                "NaN",
                "nan",
                "inf",
                "-inf",
                "-0",
                "100.0000001",
                "1e2",
                "1e-300",
                "1e400",
                "",
                "+1",
                ".5",
                "5.",
            ],
        )?
        .to_string(),
    })
}

fn boolean(u: &mut Unstructured) -> Result<String> {
    Ok(pick(
        u,
        &["true", "false", "1", "0", "true", "", "TRUE", "yes", "2"],
    )?
    .to_string())
}

fn program(u: &mut Unstructured) -> Result<String> {
    Ok(match u.int_in_range(0..=99u8)? {
        0..85 => pick(u, PROGRAMS)?.to_string(),
        85..95 => Pubkey::new_from_array(u.arbitrary()?).to_string(),
        _ => pick(
            u,
            &["", "0", "11111111111111111111111111111112x", "Token%6Beg"],
        )?
        .to_string(),
    })
}

/// Percent-encodes some bytes, as a browser or curl `--data-urlencode` does.
fn maybe_encode(u: &mut Unstructured, v: String) -> Result<String> {
    if !chance(u, 15)? {
        return Ok(v);
    }
    let mut out = String::new();
    for b in v.bytes() {
        if chance(u, 50)? {
            out.push_str(&format!("%{b:02X}"));
        } else {
            out.push(b as char);
        }
    }
    Ok(out)
}

fn gpa_value(u: &mut Unstructured, key: &str) -> Result<String> {
    let v = match key {
        "detail" => pick(
            u,
            &["summary", "queries", "full", "full", "Full", "", "all"],
        )?
        .to_string(),
        "program" => program(u)?,
        "with_pubkeys" => boolean(u)?,
        "min_size_bytes" | "max_size_bytes" | "limit" => number(u)?,
        "min_cache_hit_percent" | "max_cache_hit_percent" => float(u)?,
        _ => pick(u, &["", "1", "x", "%", "%zz", "%ff", "%C3%A9"])?.to_string(),
    };
    if chance(u, 3)? {
        return Ok(pick(u, &["%", "%2", "%zz", "%ff%fe", "a%00b", "+"])?.to_string());
    }
    maybe_encode(u, v)
}

fn tracker_value(u: &mut Unstructured, key: &str) -> Result<String> {
    Ok(match key {
        "limit" => number(u)?,
        "order" => pick(u, &["score", "avg_ms", "count", "", "score&x", "a=b"])?.to_string(),
        "dir" => pick(u, &["asc", "desc", "desc", "", "ASC", "up"])?.to_string(),
        "example" | "pattern_id" | "verbose" => boolean(u)?,
        "min_ratio" | "max_ratio" => float(u)?,
        "filter" => pick(u, &["eviction_candidates", "", "all", "x y"])?.to_string(),
        _ => pick(u, &["", "1"])?.to_string(),
    })
}

/// Reference percent-decoding: `%XX` becomes a byte, any other `%` stays; the result must be UTF-8.
fn url_decode(v: &str) -> Option<String> {
    let b = v.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let hex = |c: u8| (c as char).to_digit(16);
        if b[i] == b'%'
            && i + 2 < b.len()
            && let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2]))
        {
            out.push((h * 16 + l) as u8);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn percent(v: &str) -> Option<f64> {
    v.parse::<f64>()
        .ok()
        .filter(|p| p.is_finite() && (0.0..=100.0).contains(p))
}

/// The documented `gpa_cache` keys; unknown keys are ignored and the last value wins.
fn reference_gpa(query: Option<&str>) -> Option<GpaCacheParamsView> {
    let mut v = GpaCacheParamsView {
        detail: 0,
        program: None,
        with_pubkeys: false,
        min_size_bytes: None,
        max_size_bytes: None,
        min_cache_hit_percent: None,
        max_cache_hit_percent: None,
        limit: None,
    };
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|s| !s.is_empty())
    {
        let (k, raw) = pair.split_once('=').unwrap_or((pair, ""));
        let val = url_decode(raw)?;
        match k {
            "detail" => {
                v.detail = ["summary", "queries", "full"]
                    .iter()
                    .position(|d| *d == val)? as u8
            }
            "program" => v.program = Some(val.parse().ok()?),
            "with_pubkeys" => {
                v.with_pubkeys = match val.as_str() {
                    "true" | "1" => true,
                    "false" | "0" | "" => false,
                    _ => return None,
                }
            }
            "min_size_bytes" => v.min_size_bytes = Some(val.parse().ok()?),
            "max_size_bytes" => v.max_size_bytes = Some(val.parse().ok()?),
            "min_cache_hit_percent" => v.min_cache_hit_percent = Some(percent(&val)?),
            "max_cache_hit_percent" => v.max_cache_hit_percent = Some(percent(&val)?),
            "limit" => v.limit = Some(val.parse().ok()?),
            _ => {}
        }
    }
    let ordered = |a: Option<f64>, b: Option<f64>| a.zip(b).is_none_or(|(a, b)| a <= b);
    let sizes = v
        .min_size_bytes
        .zip(v.max_size_bytes)
        .is_none_or(|(a, b)| a <= b);
    (!(v.with_pubkeys && v.program.is_none())
        && sizes
        && ordered(v.min_cache_hit_percent, v.max_cache_hit_percent))
    .then_some(v)
}

fn render_gpa(v: &GpaCacheParamsView) -> String {
    let mut out = vec![format!(
        "detail={}",
        ["summary", "queries", "full"][v.detail as usize]
    )];
    if let Some(p) = v.program {
        out.push(format!("program={p}"));
    }
    out.push(format!("with_pubkeys={}", v.with_pubkeys));
    let mut opt = |k: &str, x: Option<String>| out.extend(x.map(|x| format!("{k}={x}")));
    opt("min_size_bytes", v.min_size_bytes.map(|x| x.to_string()));
    opt("max_size_bytes", v.max_size_bytes.map(|x| x.to_string()));
    opt(
        "min_cache_hit_percent",
        v.min_cache_hit_percent.map(|x| x.to_string()),
    );
    opt(
        "max_cache_hit_percent",
        v.max_cache_hit_percent.map(|x| x.to_string()),
    );
    opt("limit", v.limit.map(|x| x.to_string()));
    out.join("&")
}

fn check_gpa_cache(query: Option<&str>) {
    let parsed = gpa_cache_params(query);
    assert_eq!(
        parsed.as_ref().ok(),
        reference_gpa(query).as_ref(),
        "{query:?}: {parsed:?}"
    );
    if let Ok(v) = parsed {
        assert!(v.detail <= 2);
        let again = gpa_cache_params(Some(&render_gpa(&v)));
        assert_eq!(again.as_ref(), Ok(&v), "round trip of {query:?}");
    }
}

fn boolean_of(v: &str) -> Option<bool> {
    match v {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

/// The documented `DebugQuery` keys; an unknown key is an error and the last value wins.
fn reference_debug(query: Option<&str>) -> Option<DebugQuery> {
    let mut q = DebugQuery::default();
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|s| !s.is_empty())
    {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "limit" => q.limit = Some(v.parse().ok()?),
            "order" => q.order = Some(v.to_string()),
            "dir" => {
                q.dir = Some(match v {
                    "asc" => Dir::Asc,
                    "desc" => Dir::Desc,
                    _ => return None,
                })
            }
            "example" => q.show_example = boolean_of(v)?,
            "pattern_id" => q.show_pattern_id = boolean_of(v)?,
            "verbose" => {
                if boolean_of(v)? {
                    q.show_example = true;
                    q.show_pattern_id = true;
                }
            }
            "min_ratio" => q.min_ratio = Some(v.parse().ok()?),
            "max_ratio" => q.max_ratio = Some(v.parse().ok()?),
            "filter" => q.filter = Some(v.to_string()),
            _ => return None,
        }
    }
    Some(q)
}

/// A canonical query for `q`, or `None` when a free-text value holds a `&`.
fn render_debug(q: &DebugQuery) -> Option<String> {
    let mut out = Vec::new();
    out.extend(q.limit.map(|l| format!("limit={l}")));
    out.extend(q.order.as_ref().map(|o| format!("order={o}")));
    out.extend(
        q.dir
            .map(|d| format!("dir={}", if matches!(d, Dir::Asc) { "asc" } else { "desc" })),
    );
    out.push(format!("example={}", q.show_example));
    out.push(format!("pattern_id={}", q.show_pattern_id));
    out.extend(q.min_ratio.map(|r| format!("min_ratio={r}")));
    out.extend(q.max_ratio.map(|r| format!("max_ratio={r}")));
    out.extend(q.filter.as_ref().map(|f| format!("filter={f}")));
    let joined = out.join("&");
    (joined.matches('&').count() + 1 == out.len()).then_some(joined)
}

fn check_debug_query(query: Option<&str>) {
    let parsed = DebugQuery::parse(query);
    let expected = reference_debug(query);
    assert_eq!(
        parsed.as_ref().ok().map(|q| format!("{q:?}")),
        expected.map(|q| format!("{q:?}")),
        "{query:?}"
    );
    if let Ok(q) = parsed
        && let Some(text) = render_debug(&q)
    {
        let again = DebugQuery::parse(Some(&text)).map(|a| format!("{a:?}"));
        assert_eq!(again, Ok(format!("{q:?}")), "round trip of {query:?}");
    }
}
