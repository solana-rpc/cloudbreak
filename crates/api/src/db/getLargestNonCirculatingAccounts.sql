-- SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

-- $1 = slot bound (bigint). The 20 largest non-circulating members by lamports, newest version per member.
-- Order matches Agave: lamports DESC, then pubkey DESC.
WITH members AS (
    SELECT unnest(n.accounts) AS pubkey
    FROM non_circulating_accounts AS n
    WHERE n.id = 1
),

latest AS (
    SELECT DISTINCT ON (v.pubkey)
        v.pubkey,
        v.lamports
    FROM (
        SELECT a.pubkey, a.lamports, a.slot
        FROM accounts AS a
        INNER JOIN members AS m ON a.pubkey = m.pubkey
        WHERE a.slot <= $1
        UNION ALL
        SELECT s.pubkey, s.lamports, s.slot
        FROM snapshot_accounts AS s
        INNER JOIN members AS m ON s.pubkey = m.pubkey
        WHERE s.slot <= $1
    ) AS v
    ORDER BY v.pubkey, v.slot DESC
)

SELECT
    latest.pubkey,
    latest.lamports
FROM latest
WHERE latest.lamports > 0
ORDER BY latest.lamports DESC, latest.pubkey DESC
LIMIT 20;
