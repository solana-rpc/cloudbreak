// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The API half of the owner map: the slot tie-break of the by-pubkey account queries.

use std::borrow::Cow;

use crate::config::AccountsOwnerMapConfig;

/// The line in a by-pubkey account query that [`AccountOwnerMapApi::account_sql`] fills.
pub const OWNER_TIE_BREAK_PLACEHOLDER: &str = "-- {owner_tie_break}";

/// A null-object handle. It holds the ORDER BY term that puts the live row before the old
/// owner's zero-lamport row at the same slot.
#[derive(Clone, Copy, Debug, Default)]
pub struct AccountOwnerMapApi(Option<&'static str>);

impl AccountOwnerMapApi {
    /// The disabled handle when the section is absent or `enabled = false`.
    pub fn from_config(config: Option<&AccountsOwnerMapConfig>) -> Self {
        Self(
            config
                .filter(|config| config.enabled)
                .map(|_| ", lamports DESC"),
        )
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Fills the tie-break placeholders of a by-pubkey account query. The disabled handle
    /// returns the template unchanged.
    pub fn account_sql<'a>(&self, template: &'a str) -> Cow<'a, str> {
        let Some(tie_break) = self.0 else {
            return Cow::Borrowed(template);
        };
        Cow::Owned(template.replace(OWNER_TIE_BREAK_PLACEHOLDER, tie_break))
    }

    /// Without the map an owner change writes no row under the old owner, so the disabled handle
    /// drops the owner term of the getProgramAccounts superseded-row check.
    pub fn program_accounts_sql<'a>(&self, template: &'a str) -> Cow<'a, str> {
        if self.is_enabled() {
            return Cow::Borrowed(template);
        }
        Cow::Owned(template.replace(
            "newer.owner = {program}\n            AND newer.pubkey",
            "newer.pubkey",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEMPLATE: &str = "ORDER BY slot DESC\n-- {owner_tie_break}\nLIMIT 1";

    #[test]
    fn disabled_handle_keeps_the_template() {
        let disabled = [
            AccountOwnerMapApi::default(),
            AccountOwnerMapApi::from_config(None),
            AccountOwnerMapApi::from_config(Some(&AccountsOwnerMapConfig { enabled: false })),
        ];
        for handle in disabled {
            assert!(!handle.is_enabled());
            assert!(matches!(
                handle.account_sql(TEMPLATE),
                Cow::Borrowed(TEMPLATE)
            ));
        }
    }

    #[test]
    fn enabled_handle_orders_the_live_row_first() {
        let handle =
            AccountOwnerMapApi::from_config(Some(&AccountsOwnerMapConfig { enabled: true }));
        assert!(handle.is_enabled());
        assert_eq!(
            handle.account_sql(TEMPLATE),
            "ORDER BY slot DESC\n, lamports DESC\nLIMIT 1"
        );
    }
}
