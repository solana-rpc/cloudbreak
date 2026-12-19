-- SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

-- $1 = slot bound (bigint), $2 = true to drop the non-circulating members (filter: circulating), else false.
-- Each table walks its lamports index from the top and keeps the newest version per account.
-- Order matches Agave: lamports DESC, then pubkey DESC.
SELECT
    v.pubkey,
    v.lamports
FROM (
    (
        SELECT
            a.pubkey,
            a.lamports
        FROM accounts AS a
        WHERE
            a.lamports > 0
            AND a.slot <= $1
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = a.pubkey AND newer.slot > a.slot AND newer.slot <= $1
            )
            AND (
                NOT $2
                OR a.pubkey NOT IN (
                    SELECT unnest(n.accounts) FROM non_circulating_accounts AS n WHERE n.id = 1
                )
            )
        ORDER BY a.lamports DESC, a.pubkey DESC
        LIMIT 20
    )
    UNION ALL
    (
        SELECT
            s.pubkey,
            s.lamports
        FROM snapshot_accounts AS s
        WHERE
            s.lamports > 0
            AND s.slot <= $1
            -- Every newer version lives in accounts, so the anti-join reads accounts only.
            AND NOT EXISTS (
                SELECT 1 FROM accounts AS newer
                WHERE newer.pubkey = s.pubkey AND newer.slot > s.slot AND newer.slot <= $1
            )
            AND (
                NOT $2
                OR s.pubkey NOT IN (
                    SELECT unnest(n.accounts) FROM non_circulating_accounts AS n WHERE n.id = 1
                )
            )
        ORDER BY s.lamports DESC, s.pubkey DESC
        LIMIT 20
    )
) AS v
ORDER BY v.lamports DESC, v.pubkey DESC
LIMIT 20;
