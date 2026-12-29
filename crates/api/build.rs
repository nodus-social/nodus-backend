//! Compile-time `OpenAPI` route extractor and historical snapshot bundler for `nodus-server-api`.
//!
//! Scans `src/**/*.rs` for axum `.route(...)` registrations so the `OpenAPI` spec
//! can never drift from the compiled router.

use std::collections::BTreeSet;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[expect(
    clippy::too_many_lines,
    reason = "single build script extracts routes and bundles historical OpenAPI snapshots"
)]
fn main() {
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=../../docs/openapi");

    let sha = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "dev".to_owned());
    println!("cargo:rustc-env=NODUS_BUILD_SHA={sha}");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let src_dir = manifest_dir.join("src");
    let mut rs_files = Vec::new();
    collect_rs(&src_dir, &mut rs_files);
    rs_files.sort();

    let mut seen = BTreeSet::new();
    let mut entries: Vec<(u8, String, String, String, String, bool)> = Vec::new();

    for file in rs_files {
        let rel = file
            .strip_prefix(&src_dir)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let Ok(content) = fs::read_to_string(&file) else {
            continue;
        };
        let body = content.split("#[cfg(test)]").next().unwrap_or(&content);
        for (raw_path, methods) in extract_routes(body) {
            let path = normalize_path(&raw_path);
            let (layer, tag, custom_summary, streaming) = classify(&rel, &path);
            let order = match layer {
                "nodus" => 0,
                "streaming" => 1,
                "mastodon" => 2,
                "misskey" => 3,
                "activitypub" => 4,
                _ => 5,
            };
            for method in methods {
                if !seen.insert((path.clone(), method.clone())) {
                    continue;
                }
                let summary = custom_summary.map_or_else(
                    || format!("{} {path}", method.to_uppercase()),
                    str::to_owned,
                );
                entries.push((
                    order,
                    layer.to_owned(),
                    tag.to_owned(),
                    path.clone(),
                    method,
                    streaming,
                ));
                let _ = summary;
            }
        }
    }

    entries.sort_by(|a, b| (a.0, &a.3, &a.4).cmp(&(b.0, &b.3, &b.4)));

    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let mut routes_out = String::from("const ENDPOINTS: &[EndpointSpec] = &[\n");
    for (_, layer, tag, path, method, streaming) in &entries {
        let summary = match path.as_str() {
            "/streaming" => "Misskey WebSocket event stream (Upgrade: websocket)".to_owned(),
            "/api/v1/streaming" => {
                "Mastodon-compatible realtime event stream (SSE / WebSocket)".to_owned()
            }
            "/api/v1/nodus/events" => "Nodus realtime event stream".to_owned(),
            _ => format!("{} {path}", method.to_uppercase()),
        };
        let _ = writeln!(
            routes_out,
            "    EndpointSpec {{ path: {path:?}, method: {method:?}, layer: {layer:?}, tag: {tag:?}, summary: {summary:?}, streaming: {streaming} }},"
        );
    }
    routes_out.push_str("];\n");
    fs::write(out_dir.join("openapi_routes.rs"), routes_out).unwrap();

    // Bundle historical OpenAPI snapshots from `docs/openapi/*.json`.
    let history_dir = manifest_dir.join("../../docs/openapi");
    let mut snapshots = Vec::new();
    if let Ok(rd) = fs::read_dir(&history_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                    if let Ok(canon) = fs::canonicalize(&path) {
                        snapshots.push((stem.to_owned(), canon));
                    }
                }
            }
        }
    }
    snapshots.sort_by(|a, b| b.0.cmp(&a.0));

    let mut hist_out = String::from("const HISTORICAL_SPECS: &[(&str, &str)] = &[\n");
    for (ver, canon) in snapshots {
        let p = canon.to_string_lossy();
        let _ = writeln!(hist_out, "    ({ver:?}, include_str!({p:?})),");
    }
    hist_out.push_str("];\n");
    fs::write(out_dir.join("openapi_history.rs"), hist_out).unwrap();
}

fn collect_rs(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_rs(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(p);
        }
    }
}

fn normalize_path(raw: &str) -> String {
    raw.replace("{*", "{")
}

fn classify(rel: &str, path: &str) -> (&'static str, &'static str, Option<&'static str>, bool) {
    if matches!(
        path,
        "/api/v1/streaming" | "/streaming" | "/api/v1/nodus/events"
    ) {
        return ("streaming", "Streaming & Realtime", None, true);
    }
    if matches!(rel, "activitypub.rs" | "nodeinfo.rs") {
        return ("activitypub", "ActivityPub & Federation", None, false);
    }
    if matches!(rel, "misskey.rs" | "miauth.rs") {
        return ("misskey", "Compatibility — Misskey", None, false);
    }
    if rel.starts_with("admin/")
        || matches!(
            rel,
            "nodus.rs"
                | "groups.rs"
                | "libraries.rs"
                | "highlights.rs"
                | "pages.rs"
                | "reactions.rs"
                | "style_public.rs"
                | "appeals.rs"
                | "sessions.rs"
                | "openapi.rs"
                | "assets.rs"
                | "client_metadata.rs"
        )
        || matches!(path, "/api/v1/meta" | "/healthz" | "/readyz")
        || path.contains("/admin/")
        || path.contains("/nodus/")
    {
        return ("nodus", "Nodus API", None, false);
    }
    ("mastodon", "Compatibility — Mastodon", None, false)
}

fn extract_routes(text: &str) -> Vec<(String, Vec<String>)> {
    let mut routes = Vec::new();
    let bytes = text.as_bytes();
    let needle = b".route(";
    let mut idx = 0;
    while let Some(rel_pos) = text[idx..].find(".route(") {
        let start = idx + rel_pos + needle.len();
        let mut depth = 1usize;
        let mut i = start;
        let mut in_str = false;
        while i < bytes.len() && depth > 0 {
            let b = bytes[i];
            if b == b'"' && (i == 0 || bytes[i - 1] != b'\\') {
                in_str = !in_str;
            } else if !in_str {
                if b == b'(' {
                    depth += 1;
                } else if b == b')' {
                    depth -= 1;
                }
            }
            i += 1;
        }
        let inner = &text[start..i.saturating_sub(1)];
        if let Some((path, rest)) = split_route_args(inner) {
            let methods = extract_methods(rest);
            if !methods.is_empty() {
                routes.push((path, methods));
            }
        }
        idx = i;
    }
    routes
}

fn split_route_args(inner: &str) -> Option<(String, &str)> {
    let trimmed = inner.trim_start();
    let rest = trimmed.strip_prefix('"')?;
    let end_quote = rest.find('"')?;
    let path = rest[..end_quote].to_owned();
    let after = rest[end_quote + 1..].trim_start().strip_prefix(',')?;
    Some((path, after))
}

fn extract_methods(rest: &str) -> Vec<String> {
    let mut found = Vec::new();
    let bytes = rest.as_bytes();
    for m in ["get", "post", "put", "patch", "delete", "head", "options"] {
        let mut pos = 0;
        while let Some(rel) = rest[pos..].find(m) {
            let start = pos + rel;
            let end = start + m.len();
            let before_ok = start == 0
                || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
            let after_ws = rest[end..].trim_start();
            if before_ok && after_ws.starts_with('(') {
                found.push(m.to_owned());
                break;
            }
            pos = end;
        }
    }
    found
}
