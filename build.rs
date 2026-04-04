//! Embeds build metadata for `GET /version`:
//! - `GIT_SHA`: from the `GIT_SHA` env var if set (Docker builds have no
//!   `.git`; pass it as a build arg), else `git rev-parse --short HEAD`.
//! - `BUILD_TIME`: RFC 3339 UTC time the build script last ran.

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=GIT_SHA");
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/refs/heads");

    let sha = std::env::var("GIT_SHA")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            Command::new("git")
                .args(["rev-parse", "--short", "HEAD"])
                .output()
                .ok()
                .filter(|o| o.status.success())
                .and_then(|o| String::from_utf8(o.stdout).ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    if let Some(sha) = sha {
        println!("cargo:rustc-env=GIT_SHA={sha}");
    }

    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    println!("cargo:rustc-env=BUILD_TIME={now}");
}
