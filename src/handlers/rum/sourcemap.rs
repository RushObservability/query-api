//! Read-time symbolication with standard source maps (version 3). Index maps
//! (`sections`) are not supported.

use super::stack::Frame;

/// Longest original source line returned with a symbolicated frame.
const MAX_SOURCE_LINE_CHARS: usize = 300;
/// Largest source map accepted, in bytes of map JSON.
pub(crate) const MAX_SOURCEMAP_BYTES: usize = 20 * 1024 * 1024;

#[derive(Debug, serde::Deserialize)]
pub(crate) struct SourceMap {
    #[serde(default)]
    sources: Vec<Option<String>>,
    #[serde(default, rename = "sourcesContent")]
    sources_content: Vec<Option<String>>,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default, rename = "sourceRoot")]
    source_root: Option<String>,
    mappings: String,
}

/// Parse a source map, or None when it is not a standard v3 map or exceeds
/// the size cap. Maps are user uploads; the cap bounds what parsing allocates.
pub(crate) fn parse(json: &str) -> Option<SourceMap> {
    if json.len() > MAX_SOURCEMAP_BYTES {
        return None;
    }
    serde_json::from_str(json).ok()
}

fn base64_digit(byte: u8) -> Option<i64> {
    Some(match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    } as i64)
}

/// Fields of one mappings segment (base64 VLQ).
fn decode_vlq(segment: &str) -> Option<Vec<i64>> {
    let mut fields = Vec::with_capacity(5);
    let (mut value, mut shift) = (0i64, 0u32);
    for byte in segment.bytes() {
        let digit = base64_digit(byte)?;
        value += (digit & 31) << shift;
        if digit & 32 != 0 {
            shift += 5;
            if shift > 55 {
                return None;
            }
        } else {
            fields.push(if value & 1 == 1 {
                -(value >> 1)
            } else {
                value >> 1
            });
            (value, shift) = (0, 0);
        }
    }
    (shift == 0 && !fields.is_empty()).then_some(fields)
}

/// (source index, original line, original column, name index), all 0-based,
/// of the last mapping at or before the generated position.
fn lookup(map: &SourceMap, line: usize, column: i64) -> Option<(usize, i64, i64, Option<usize>)> {
    // Source, line, column and name are relative to the previous segment of
    // the whole map, so every line before the target must be decoded.
    let (mut source, mut orig_line, mut orig_column, mut name) = (0i64, 0i64, 0i64, 0i64);
    let mut best = None;
    for (index, segments) in map.mappings.split(';').enumerate().take(line + 1) {
        let mut generated = 0i64;
        for segment in segments.split(',').filter(|s| !s.is_empty()) {
            let fields = decode_vlq(segment)?;
            // Saturating: a hostile map must not panic the request.
            generated = generated.saturating_add(fields[0]);
            if fields.len() >= 4 {
                source = source.saturating_add(fields[1]);
                orig_line = orig_line.saturating_add(fields[2]);
                orig_column = orig_column.saturating_add(fields[3]);
            }
            if fields.len() >= 5 {
                name = name.saturating_add(fields[4]);
            }
            if index == line && generated <= column && fields.len() >= 4 {
                best = Some((
                    usize::try_from(source).ok()?,
                    orig_line,
                    orig_column,
                    (fields.len() >= 5).then_some(usize::try_from(name).ok()?),
                ));
            }
        }
    }
    best
}

/// The original position of a minified frame, or None when the map has no
/// mapping for it. Stack positions are 1-based, source maps 0-based.
pub(crate) fn symbolicate(map: &SourceMap, frame: &Frame) -> Option<Frame> {
    let (source, line, column, name) = lookup(
        map,
        frame.line.checked_sub(1)? as usize,
        i64::from(frame.column.checked_sub(1)?),
    )?;
    let file = map.sources.get(source)?.as_deref()?;
    let file = match map.source_root.as_deref().filter(|root| !root.is_empty()) {
        Some(root) if root.ends_with('/') => format!("{root}{file}"),
        Some(root) => format!("{root}/{file}"),
        None => file.to_string(),
    };
    let line = u32::try_from(line).ok()?;
    let source_line = map
        .sources_content
        .get(source)
        .and_then(Option::as_deref)
        .and_then(|content| content.lines().nth(line as usize))
        .map(|text| text.trim().chars().take(MAX_SOURCE_LINE_CHARS).collect());
    Some(Frame {
        function: name
            .and_then(|i| map.names.get(i))
            .cloned()
            .unwrap_or_else(|| frame.function.clone()),
        file,
        line: line + 1,
        column: u32::try_from(column).ok()? + 1,
        source_line,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(line: u32, column: u32) -> Frame {
        Frame {
            function: "a".into(),
            file: "https://x.test/app.min.js".into(),
            line,
            column,
            source_line: None,
        }
    }

    #[test]
    fn decodes_base64_vlq() {
        assert_eq!(decode_vlq("A"), Some(vec![0]));
        assert_eq!(decode_vlq("D"), Some(vec![-1]));
        assert_eq!(decode_vlq("gB"), Some(vec![16]));
        assert_eq!(decode_vlq("IAAIA"), Some(vec![4, 0, 0, 4, 0]));
        assert_eq!(decode_vlq("g"), None, "unterminated");
        assert_eq!(decode_vlq("*"), None);
    }

    #[test]
    fn maps_minified_positions_to_original_frames() {
        let map = parse(
            r#"{"version":3,"sourceRoot":"webpack:///","sources":["src/cart.ts"],
                "sourcesContent":["function boom() {\n  throw new Error('x')\n}"],
                "names":["boom"],"mappings":"AAAA,IAAIA;AACA"}"#,
        )
        .unwrap();
        // Line 1, column 6 falls in the second segment, which carries a name.
        let named = symbolicate(&map, &frame(1, 6)).unwrap();
        assert_eq!(named.function, "boom");
        assert_eq!(named.file, "webpack:///src/cart.ts");
        assert_eq!((named.line, named.column), (1, 5));
        assert_eq!(named.source_line.as_deref(), Some("function boom() {"));
        // Line 2 inherits the running column; no name keeps the minified one.
        let second = symbolicate(&map, &frame(2, 1)).unwrap();
        assert_eq!(
            (second.function.as_str(), second.line, second.column),
            ("a", 2, 5)
        );
        assert_eq!(second.source_line.as_deref(), Some("throw new Error('x')"));
        // Column 1 of line 1 is the first segment.
        assert_eq!(symbolicate(&map, &frame(1, 1)).unwrap().column, 1);
        assert!(symbolicate(&map, &frame(9, 1)).is_none());
        assert!(symbolicate(&map, &frame(0, 1)).is_none());
    }

    #[test]
    fn maps_over_the_size_cap_are_rejected_before_parsing() {
        let json = |mappings: usize| {
            format!(
                r#"{{"version":3,"sources":["a.js"],"mappings":"{}"}}"#,
                ";".repeat(mappings)
            )
        };
        let overhead = json(0).len();
        assert!(parse(&json(MAX_SOURCEMAP_BYTES - overhead)).is_some());
        assert!(parse(&json(MAX_SOURCEMAP_BYTES - overhead + 1)).is_none());
    }

    #[test]
    fn index_maps_and_garbage_are_rejected() {
        assert!(parse(r#"{"version":3,"sections":[]}"#).is_none());
        assert!(parse("not json").is_none());
    }
}
