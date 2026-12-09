// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::{convert::Infallible, sync::OnceLock};

use http_body_util::Full;
use hyper::{Response, body::Bytes};

use super::{json_error, json_ok};
use crate::modules::advancer::Advancer;

/// Set once during startup so the debug endpoint can inspect the confirmed watermark.
pub static ADVANCER: OnceLock<Advancer> = OnceLock::new();

/// HTTP debug endpoint for the confirmed watermark (`crate::modules::advancer::Advancer`).
///
/// Read-only. It waits for the block in progress, because the chain lock is held per block.
///
/// # Route
///
/// `GET /debug/modules/advancer`
///
/// # Response
///
/// `Content-Type: application/json`. `200 OK`, or `503 Service Unavailable` before the advancer
/// is initialized. `tip` is the watermark block, `published_confirmed` the slot the API sees,
/// `held` the written blocks above the watermark, and `hole` the lowest of them.
///
/// ```json
/// {
///   "health": "serving",
///   "ms_since_publish": 120,
///   "tip": 300100200, "published_confirmed": 300100200, "stream_tip": 300100200,
///   "publish_floor": 0, "repairing": false, "held": [], "hole": null
/// }
/// ```
pub(crate) async fn handle() -> Result<Response<Full<Bytes>>, Infallible> {
    let Some(advancer) = ADVANCER.get() else {
        return Ok(json_error(503, "advancer not initialized"));
    };
    json_ok(&advancer.view().await)
}
