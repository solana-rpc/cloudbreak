// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Lists the keys of a Cloudbreak config file that differ from the defaults, without secrets.

use std::{collections::BTreeMap, fmt::Debug};

use anyhow::{Context, Result};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as JsonValue;

/// Words in a key name that mark the value as private.
const PRIVATE_KEY_WORDS: &[&str] = &[
    "url",
    "uri",
    "host",
    "hosts",
    "endpoint",
    "endpoints",
    "addr",
    "address",
    "password",
    "passwd",
    "secret",
    "token",
    "credential",
    "credentials",
    "dsn",
    "user",
    "username",
];

#[derive(Debug, Default, Serialize, PartialEq)]
pub struct ConfigKeys {
    /// `section.key` → value, for keys set to something other than the default.
    pub keys: BTreeMap<String, JsonValue>,
    /// Number of keys left out because they can hold secrets, URLs or hosts.
    pub redacted: usize,
}

/// Parses the file as `T` and returns the keys whose value is not the default.
pub fn non_default_keys<T: DeserializeOwned + Debug>(path: &str) -> Result<ConfigKeys> {
    let text = std::fs::read_to_string(path).with_context(|| format!("read {path}"))?;
    non_default_keys_in::<T>(&text).with_context(|| format!("parse {path}"))
}

fn non_default_keys_in<T: DeserializeOwned + Debug>(text: &str) -> Result<ConfigKeys> {
    let table: toml::Table = toml::from_str(text)?;
    // Only for comparison: a key is at its default when removing it leaves the parsed config the same.
    let full = format!("{:?}", table.clone().try_into::<T>()?);

    let mut leaves = Vec::new();
    collect_leaves(&table, &mut Vec::new(), &mut leaves);

    let mut result = ConfigKeys::default();
    for (path, value) in leaves {
        let mut without = table.clone();
        remove_path(&mut without, &path);
        let is_default = without
            .try_into::<T>()
            .is_ok_and(|parsed| format!("{parsed:?}") == full);
        if is_default {
            continue;
        }
        if is_private(path.last().map(String::as_str).unwrap_or(""), value) {
            result.redacted += 1;
            continue;
        }
        result.keys.insert(path.join("."), toml_to_json(value));
    }
    Ok(result)
}

fn collect_leaves<'a>(
    table: &'a toml::Table,
    prefix: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, &'a toml::Value)>,
) {
    for (key, value) in table {
        prefix.push(key.clone());
        match value {
            toml::Value::Table(inner) => collect_leaves(inner, prefix, out),
            _ => out.push((prefix.clone(), value)),
        }
        prefix.pop();
    }
}

fn remove_path(table: &mut toml::Table, path: &[String]) {
    match path {
        [] => {}
        [key] => {
            table.remove(key);
        }
        [key, rest @ ..] => {
            if let Some(toml::Value::Table(inner)) = table.get_mut(key) {
                remove_path(inner, rest);
            }
        }
    }
}

fn is_private(key: &str, value: &toml::Value) -> bool {
    let key = key.to_ascii_lowercase();
    key.split(['_', '-', '.'])
        .any(|word| PRIVATE_KEY_WORDS.contains(&word))
        || has_private_string(value)
}

fn has_private_string(value: &toml::Value) -> bool {
    match value {
        toml::Value::String(s) => looks_like_address(s),
        toml::Value::Array(items) => items.iter().any(has_private_string),
        toml::Value::Table(table) => table.values().any(has_private_string),
        _ => false,
    }
}

/// URLs, IP addresses and `host:port` strings.
fn looks_like_address(s: &str) -> bool {
    s.contains("://")
        || s.parse::<std::net::IpAddr>().is_ok()
        || s.parse::<std::net::SocketAddr>().is_ok()
        || s.rsplit_once(':').is_some_and(|(host, port)| {
            !host.is_empty() && host.contains('.') && port.parse::<u16>().is_ok()
        })
}

fn toml_to_json(value: &toml::Value) -> JsonValue {
    match value {
        toml::Value::String(s) => JsonValue::String(s.clone()),
        toml::Value::Integer(i) => JsonValue::from(*i),
        toml::Value::Float(f) => JsonValue::from(*f),
        toml::Value::Boolean(b) => JsonValue::Bool(*b),
        toml::Value::Datetime(d) => JsonValue::String(d.to_string()),
        toml::Value::Array(items) => JsonValue::Array(items.iter().map(toml_to_json).collect()),
        toml::Value::Table(table) => JsonValue::Object(
            table
                .iter()
                .map(|(k, v)| (k.clone(), toml_to_json(v)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize, Debug)]
    #[allow(dead_code)]
    struct Example {
        database: Database,
        #[serde(default)]
        cache: Cache,
    }

    #[derive(Deserialize, Debug)]
    #[allow(dead_code)]
    struct Database {
        url: String,
        #[serde(default = "default_pool")]
        pool_size: u32,
    }

    fn default_pool() -> u32 {
        10
    }

    #[derive(Deserialize, Debug, Default)]
    #[allow(dead_code)]
    struct Cache {
        #[serde(default)]
        enabled: bool,
        #[serde(default)]
        upstream: Option<String>,
    }

    #[test]
    fn lists_only_keys_that_differ_from_the_defaults() {
        let keys = non_default_keys_in::<Example>(
            r#"
            [database]
            url = "postgres://user:secret@db.example.com/cloudbreak"
            pool_size = 10

            [cache]
            enabled = true
            unknown_key = 5
            "#,
        )
        .unwrap();
        assert_eq!(
            keys.keys,
            BTreeMap::from([("cache.enabled".to_string(), JsonValue::Bool(true))])
        );
        assert_eq!(keys.redacted, 1, "the required database URL is redacted");
    }

    #[test]
    fn lists_a_changed_default() {
        let keys = non_default_keys_in::<Example>(
            r#"
            [database]
            url = "postgres://localhost/cloudbreak"
            pool_size = 200
            "#,
        )
        .unwrap();
        assert_eq!(keys.keys["database.pool_size"], JsonValue::from(200));
    }

    #[test]
    fn redacts_addresses_under_any_key_name() {
        let keys = non_default_keys_in::<Example>(
            r#"
            [database]
            url = "postgres://localhost/cloudbreak"
            [cache]
            upstream = "10.1.2.3:8899"
            "#,
        )
        .unwrap();
        assert!(keys.keys.is_empty(), "{:?}", keys.keys);
        assert_eq!(keys.redacted, 2);
    }

    #[test]
    fn recognises_addresses() {
        for address in [
            "http://a",
            "10.0.0.1",
            "::1",
            "[::1]:80",
            "node.example.com:8899",
        ] {
            assert!(looks_like_address(address), "{address}");
        }
        for plain in [
            "lz4",
            "base64+zstd",
            "12:30",
            "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        ] {
            assert!(!looks_like_address(plain), "{plain}");
        }
    }

    #[test]
    fn parses_the_example_configs() {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
        non_default_keys::<cloudbreak_core::ApiConfig>(&format!(
            "{root}/example.cloudbreak.api.toml"
        ))
        .unwrap();
        non_default_keys::<cloudbreak_core::IndexConfig>(&format!(
            "{root}/example.cloudbreak.index.toml"
        ))
        .unwrap();
        non_default_keys::<cloudbreak_core::MigrationConfig>(&format!(
            "{root}/example.cloudbreak.migration.toml"
        ))
        .unwrap();
    }
}
