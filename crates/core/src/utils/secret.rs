// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Keeps config secrets (database passwords, gRPC tokens) out of logs and panic messages.

use sea_orm::{ConnectOptions, Database, DatabaseConnection, DbErr, RuntimeErr};
use serde::Deserialize;
use std::fmt;

const MASK: &str = "***";

/// A config value whose `Debug` output is masked. Read it with [`Redacted::expose`].
#[derive(Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(transparent)]
pub struct Redacted<T>(T);

impl<T> Redacted<T> {
    pub const fn new(value: T) -> Self {
        Self(value)
    }

    pub const fn expose(&self) -> &T {
        &self.0
    }

    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for Redacted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(MASK)
    }
}

/// Replaces the password of `url` wherever it appears in `text`.
/// Works on URLs that do not parse, such as one with an empty host.
pub fn redact_password(text: &str, url: &str) -> String {
    match url_password(url) {
        Some(password) => text.replace(password, MASK),
        None => text.to_owned(),
    }
}

fn url_password(url: &str) -> Option<&str> {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let (userinfo, _) = rest.rsplit_once('@')?;
    let (_, password) = userinfo.split_once(':')?;
    (!password.is_empty()).then_some(password)
}

/// Connects like [`Database::connect`], but the error never contains the password.
/// sqlx copies the whole connection string into some errors, such as a parse error.
pub async fn connect_database(
    options: impl Into<ConnectOptions>,
) -> Result<DatabaseConnection, DbErr> {
    let options = options.into();
    let url = options.get_url().to_owned();
    Database::connect(options).await.map_err(|err| {
        DbErr::Conn(RuntimeErr::Internal(redact_password(
            &err.to_string(),
            &url,
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_password_from_text() {
        let url = "postgres://solana:s3cr3t@db:5432/solana";
        let text = format!("The connection string '{url}' cannot be parsed. s3cr3t");
        let redacted = redact_password(&text, url);
        assert!(!redacted.contains("s3cr3t"));
        assert!(redacted.contains("postgres://solana:***@db:5432/solana"));
    }

    #[test]
    fn redacts_password_of_url_with_empty_host() {
        let url = "postgres://solana:s3cr3t@/solana";
        assert_eq!(redact_password(url, url), "postgres://solana:***@/solana");
    }

    #[test]
    fn keeps_text_without_password() {
        let url = "postgres://solana@db/solana";
        assert_eq!(redact_password(url, url), url);
        assert_eq!(redact_password("no url", "not a url"), "no url");
    }

    #[test]
    fn debug_masks_value() {
        let secret = Redacted::new("s3cr3t".to_owned());
        assert_eq!(format!("{secret:?}"), MASK);
        assert_eq!(format!("{:?}", Some(&secret)), "Some(***)");
        assert_eq!(secret.expose(), "s3cr3t");
    }

    #[tokio::test]
    async fn connect_error_hides_password() {
        let err = connect_database("postgres://solana:s3cr3t@/solana")
            .await
            .expect_err("a URL with an empty host does not parse");
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains("s3cr3t"), "{shown}");
    }
}
