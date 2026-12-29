//! Browser stack parsing shared by error fingerprinting (ingest) and
//! symbolication (read time).

use sha2::{Digest, Sha256};
use std::sync::LazyLock;

use regex::Regex;

/// One parsed stack frame. `file` is the URL exactly as the stack wrote it.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct Frame {
    pub function: String,
    pub file: String,
    pub line: u32,
    pub column: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_line: Option<String>,
}

/// V8: `    at fn (url:1:2)` or `    at url:1:2`.
static V8: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*at (?:(.+?) \()?(.+?):(\d+):(\d+)\)?\s*$").unwrap());
/// SpiderMonkey/JavaScriptCore: `fn@url:1:2`.
static GECKO: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*(.*?)@(.+?):(\d+):(\d+)\s*$").unwrap());
static UUID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b").unwrap()
});
static HEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b0x[0-9a-f]+\b|\b[0-9a-f]{8,}\b").unwrap());
static NUMBER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d+").unwrap());

/// Frames of a V8 or Gecko/WebKit stack. Lines that are not frames (the
/// message, `Caused by:` headers) are skipped.
pub(crate) fn parse_stack(stack: &str) -> Vec<Frame> {
    stack
        .lines()
        .filter_map(|line| {
            let caps = V8.captures(line).or_else(|| GECKO.captures(line))?;
            let function = caps.get(1).map_or("", |m| m.as_str()).trim();
            Some(Frame {
                function: function
                    .strip_prefix("async ")
                    .unwrap_or(function)
                    .to_string(),
                file: caps[2].to_string(),
                line: caps[3].parse().ok()?,
                column: caps[4].parse().ok()?,
                source_line: None,
            })
        })
        .collect()
}

/// Frames from the page's own code, not dependencies, extensions or eval.
fn in_app(frame: &Frame) -> bool {
    let file = frame.file.as_str();
    !(file.contains("node_modules")
        || file.contains("-extension://")
        || file.contains("<anonymous>")
        || file.starts_with("eval")
        || file == "native")
}

/// URL without scheme, host, query or fragment, and without the chunks that
/// change between deploys: digits-only chunks and hex content hashes.
fn normalize_path(file: &str) -> String {
    let path = match file.split_once("://") {
        Some((_, rest)) => rest.find('/').map_or("", |i| &rest[i..]),
        None => file,
    };
    let path = path.split(['?', '#']).next().unwrap_or_default();
    path.split('/')
        .map(|segment| {
            segment
                .split(['.', '-', '_'])
                .filter(|chunk| !volatile_chunk(chunk))
                .collect::<Vec<_>>()
                .join(".")
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn volatile_chunk(chunk: &str) -> bool {
    let digits = chunk.bytes().all(|b| b.is_ascii_digit());
    let hex_hash = chunk.len() >= 8
        && chunk.bytes().all(|b| b.is_ascii_hexdigit())
        && chunk.bytes().any(|b| b.is_ascii_digit());
    !chunk.is_empty() && (digits || hex_hash)
}

/// Message with ids and numbers replaced, so `Item 42 missing` and
/// `Item 43 missing` group together.
fn normalize_message(message: &str) -> String {
    let message = UUID.replace_all(message, "<uuid>");
    let message = HEX.replace_all(&message, "<hex>");
    NUMBER.replace_all(&message, "<n>").into_owned()
}

/// Stable group key of an error: `error_type` plus the top five in-app frames
/// (function and normalized file, no line/column). Without parseable frames,
/// `error_type` plus the normalized message. 16 hex characters.
pub(crate) fn error_fingerprint(error_type: &str, message: &str, stack: &str) -> String {
    let frames = parse_stack(stack);
    let app: Vec<&Frame> = frames.iter().filter(|f| in_app(f)).collect();
    let chosen: Vec<&Frame> = if app.is_empty() {
        frames.iter().collect()
    } else {
        app
    };
    let mut hasher = Sha256::new();
    hasher.update(error_type.as_bytes());
    if chosen.is_empty() {
        hasher.update(b"\0m\0");
        hasher.update(normalize_message(message).as_bytes());
    }
    for frame in chosen.iter().take(5) {
        hasher.update(b"\0f\0");
        hasher.update(frame.function.as_bytes());
        hasher.update(b"\0");
        hasher.update(normalize_path(&frame.file).as_bytes());
    }
    hex::encode(&hasher.finalize()[..8])
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHROME: &str = "TypeError: Cannot read properties of undefined (reading 'id')\n    \
        at renderCart (https://shop.example.com/assets/index-3f2a1b9c.js:10:15)\n    \
        at async loadPage (https://shop.example.com/assets/index-3f2a1b9c.js:20:3)\n    \
        at https://shop.example.com/assets/vendor.js?v=2:1:100\n    \
        at chrome-extension://abc/content.js:1:1";

    #[test]
    fn parses_v8_and_gecko_frames() {
        let frames = parse_stack(CHROME);
        assert_eq!(frames.len(), 4);
        assert_eq!(frames[0].function, "renderCart");
        assert_eq!(
            frames[0].file,
            "https://shop.example.com/assets/index-3f2a1b9c.js"
        );
        assert_eq!((frames[0].line, frames[0].column), (10, 15));
        assert_eq!(frames[1].function, "loadPage");
        assert_eq!(frames[2].function, "");

        let gecko = parse_stack(
            "renderCart@https://cdn.example.com/@scope/app.js:3:7\n@https://x.test/a.js:1:2",
        );
        assert_eq!(gecko.len(), 2);
        assert_eq!(gecko[0].function, "renderCart");
        assert_eq!(gecko[0].file, "https://cdn.example.com/@scope/app.js");
        assert_eq!((gecko[1].function.as_str(), gecko[1].line), ("", 1));
        assert!(parse_stack("Error: boom\nnot a frame").is_empty());
    }

    #[test]
    fn fingerprint_ignores_lines_hosts_hashes_and_extensions() {
        let base = error_fingerprint("TypeError", "a", CHROME);
        assert_eq!(base.len(), 16);
        // Another deploy: new content hash, host, line and column numbers.
        let redeployed = CHROME
            .replace("index-3f2a1b9c.js:10:15", "index-99aa00bb.js:11:2")
            .replace("index-3f2a1b9c.js:20:3", "index-99aa00bb.js:21:9")
            .replace("shop.example.com", "cdn.example.net");
        assert_eq!(error_fingerprint("TypeError", "b", &redeployed), base);
        // Without the extension frame, the in-app frames are the same.
        let no_extension = CHROME.rsplit_once('\n').unwrap().0;
        assert_eq!(error_fingerprint("TypeError", "a", no_extension), base);
        // A different function or type is a different group.
        assert_ne!(
            error_fingerprint(
                "TypeError",
                "a",
                &CHROME.replace("renderCart", "renderList")
            ),
            base
        );
        assert_ne!(error_fingerprint("RangeError", "a", CHROME), base);
    }

    #[test]
    fn fingerprint_without_frames_uses_the_normalized_message() {
        let a = error_fingerprint(
            "Error",
            "Order 42 failed for 0b6f2c1e-1a2b-4c3d-8e9f-0a1b2c3d4e5f at 0xdeadbeef",
            "",
        );
        let b = error_fingerprint(
            "Error",
            "Order 7 failed for 11111111-2222-4333-8444-555555555555 at 0x1234",
            "Error: no frames here",
        );
        assert_eq!(a, b);
        assert_ne!(a, error_fingerprint("Error", "Order 7 timed out", ""));
        assert_eq!(normalize_message("id 12 of cafebabe12"), "id <n> of <hex>");
    }

    #[test]
    fn paths_drop_volatile_chunks_only() {
        assert_eq!(
            normalize_path("https://a.test/static/js/main.3f2a1b9c.chunk.js?x=1#f"),
            "/static/js/main.chunk.js"
        );
        assert_eq!(
            normalize_path("https://a.test/v2/12345/app.js"),
            "/v2//app.js"
        );
        assert_eq!(
            normalize_path("webpack-internal:///src/cart.ts"),
            "/src/cart.ts"
        );
        assert_eq!(normalize_path("/my-component.js"), "/my.component.js");
    }
}
