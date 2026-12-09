-- SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

-- $1 = mint (bytea), $2 = slot bound (bigint). Returns pubkey and token_amount_key (amount - 2^63).
-- Each table walks its (token_mint, amount) index from the top and keeps the newest version per account.
-- Order matches Agave: amount DESC, then pubkey DESC.
SELECT
    v.pubkey,
    v.amount_key
FROM (
    (
        SELECT
            a.pubkey,
            token_amount_key(a.data) AS amount_key
        FROM accounts AS a
        WHERE
            a.token_mint = $1
            AND a.slot <= $2
            AND a.lamports > 0
            -- Match the partial index predicate.
            AND (a.owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea      -- Tokenkeg  -- noqa: LT05
                 OR a.owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea)  -- Token-2022  -- noqa: LT05
            AND token_amount_key(a.data) IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = a.pubkey AND newer.slot > a.slot AND newer.slot <= $2
            )
        ORDER BY token_amount_key(a.data) DESC, a.pubkey DESC
        LIMIT 20
    )
    UNION ALL
    (
        SELECT
            s.pubkey,
            token_amount_key(s.data) AS amount_key
        FROM snapshot_accounts AS s
        WHERE
            s.token_mint = $1
            AND s.slot <= $2
            AND s.lamports > 0
            AND (s.owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea      -- Tokenkeg  -- noqa: LT05
                 OR s.owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea)  -- Token-2022  -- noqa: LT05
            AND token_amount_key(s.data) IS NOT NULL
            -- Every newer version lives in accounts, so the anti-join reads accounts only.
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = s.pubkey AND newer.slot > s.slot AND newer.slot <= $2
            )
        ORDER BY token_amount_key(s.data) DESC, s.pubkey DESC
        LIMIT 20
    )
) AS v
ORDER BY v.amount_key DESC, v.pubkey DESC
LIMIT 20;
