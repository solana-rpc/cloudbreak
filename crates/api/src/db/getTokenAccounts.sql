-- SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

-- $1 owner, $2 mint (NULL = any), $3 slot bound, $4 and $5 exclusive lower and upper pubkeys
-- (NULL = none), $6 show zero balances, $7 limit, $8 offset.
SELECT
    v.pubkey,
    v.data
FROM (
    (
        SELECT
            a.pubkey,
            a.data
        FROM accounts AS a
        WHERE
            -- Match the partial index predicates.
            (a.owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea      -- Tokenkeg  -- noqa: LT05
             OR a.owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea)  -- Token-2022  -- noqa: LT05
            AND ($1::bytea IS NULL OR a.token_owner = $1)
            AND ($2::bytea IS NULL OR a.token_mint = $2)
            AND a.slot <= $3
            AND a.lamports > 0
            AND ($4::bytea IS NULL OR a.pubkey > $4)
            AND ($5::bytea IS NULL OR a.pubkey < $5)
            -- The amount bytes, written as in the index so the zero check runs inside it.
            AND ($6 OR SUBSTRING(a.data FROM 65 FOR 8) > '\x0000000000000000'::bytea)
            -- An initialized token account, not a mint or a multisig.
            AND SUBSTRING(a.data FROM 109 FOR 1) <> '\x00'::bytea
            AND (length(a.data) = 165 OR (length(a.data) > 165 AND length(a.data) <> 355 AND SUBSTRING(a.data FROM 166 FOR 1) = '\x02'::bytea))  -- noqa: LT05
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = a.pubkey AND newer.slot > a.slot AND newer.slot <= $3
            )
        ORDER BY a.pubkey
        LIMIT $7 + $8
    )
    UNION ALL
    (
        SELECT
            s.pubkey,
            s.data
        FROM snapshot_accounts AS s
        WHERE
            (s.owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea      -- Tokenkeg  -- noqa: LT05
             OR s.owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea)  -- Token-2022  -- noqa: LT05
            AND ($1::bytea IS NULL OR s.token_owner = $1)
            AND ($2::bytea IS NULL OR s.token_mint = $2)
            AND s.slot <= $3
            AND s.lamports > 0
            AND ($4::bytea IS NULL OR s.pubkey > $4)
            AND ($5::bytea IS NULL OR s.pubkey < $5)
            AND ($6 OR SUBSTRING(s.data FROM 65 FOR 8) > '\x0000000000000000'::bytea)
            AND SUBSTRING(s.data FROM 109 FOR 1) <> '\x00'::bytea
            AND (length(s.data) = 165 OR (length(s.data) > 165 AND length(s.data) <> 355 AND SUBSTRING(s.data FROM 166 FOR 1) = '\x02'::bytea))  -- noqa: LT05
            -- Every newer version lives in accounts. `>=` also hides a same-slot copy in accounts.
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = s.pubkey AND newer.slot >= s.slot AND newer.slot <= $3
            )
        ORDER BY s.pubkey
        LIMIT $7 + $8
    )
) AS v
ORDER BY v.pubkey
LIMIT $7 OFFSET $8;
