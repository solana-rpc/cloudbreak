// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

// Build script: cargo reads its instructions from stdout.
#![allow(clippy::print_stdout)]

//! Sets `CLOUDBREAK_GIT_COMMIT` (short commit) for pre-release builds such as `0.3.0-dev`.
//! Release builds and builds without a git checkout get no commit.

use std::process::Command;

fn main() {
    let version = std::env::var("CARGO_PKG_VERSION").unwrap_or_default();
    if !version.contains('-') {
        return;
    }
    let Some(commit) = git(&["rev-parse", "--short=7", "HEAD"]) else {
        return;
    };
    if !commit.chars().all(|c| c.is_ascii_hexdigit()) {
        return;
    }
    println!("cargo:rustc-env=CLOUDBREAK_GIT_COMMIT={commit}");

    // Rebuild when HEAD moves to another commit.
    let mut watched = vec![git(&["rev-parse", "--git-path", "HEAD"])];
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watched.push(git(&["rev-parse", "--git-path", &branch]));
    }
    watched.push(git(&["rev-parse", "--git-path", "packed-refs"]));
    for path in watched.into_iter().flatten() {
        if std::path::Path::new(&path).exists() {
            println!("cargo:rerun-if-changed={path}");
        }
    }
}

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (output.status.success() && !text.is_empty()).then_some(text)
}
