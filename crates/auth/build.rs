//! Compile-time `OpenAPI` route extractor for `nodus-auth`.

use std::collections::BTreeSet;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=src");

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
    let lib_rs = fs::read_to_string(manifest_dir.join("src/lib.rs")).unwrap_or_default();
    let body = lib_rs.split("#[cfg(test)]").next().unwrap_or(&lib_rs);

    let mut seen = BTreeSet::new();
    let mut out = String::from("const AUTH_ENDPOINTS: &[(&str, &str)] = &[\n");
    for (raw_path, methods) in extract_routes(body) {
        let path = raw_path.replace("{*", "{");
        for method in methods {
            if seen.insert((path.clone(), method.clone())) {
                let _ = writeln!(out, "    ({path:?}, {method:?}),");
            }
        }
    }
    out.push_str("];\n");

    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    fs::write(out_dir.join("openapi_routes.rs"), out).unwrap();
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
        if let Some(rest) = inner.trim_start().strip_prefix('"') {
            if let Some(end_quote) = rest.find('"') {
                let path = rest[..end_quote].to_owned();
                if let Some(after) = rest[end_quote + 1..].trim_start().strip_prefix(',') {
                    let methods = extract_methods(after);
                    if !methods.is_empty() {
                        routes.push((path, methods));
                    }
                }
            }
        }
        idx = i;
    }
    routes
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
