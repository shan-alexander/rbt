//! `rbt::json`: `jshift` parse-avoiding JSONL path projection, field stamping, and filter kernels.

use anyhow::Result;
#[cfg(feature = "jshift")]
use anyhow::{anyhow, Context};
#[cfg(feature = "jshift")]
use arrow::array::{ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
#[cfg(feature = "jshift")]
use arrow::datatypes::DataType;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
#[cfg(feature = "jshift")]
use std::borrow::Cow;

pub struct JsonExtractSpec {
    pub paths: Vec<String>,
}

pub struct JShiftExtractor {
    pub spec: JsonExtractSpec,
}

impl JShiftExtractor {
    pub fn new(paths: Vec<String>) -> Self {
        Self {
            spec: JsonExtractSpec { paths },
        }
    }

    /// Extracts target JSON paths from a JSONL byte stream (lines separated by `\n`)
    /// and constructs a RecordBatch according to the provided target schema.
    ///
    /// Requires cargo feature `jshift` (default). Without it, returns `E_RBT_FEATURE`.
    pub fn extract_jsonl(&self, jsonl_bytes: &[u8], schema: SchemaRef) -> Result<RecordBatch> {
        #[cfg(not(feature = "jshift"))]
        {
            let _ = (jsonl_bytes, schema);
            anyhow::bail!(
                "E_RBT_FEATURE: selective JSON path extract requires cargo feature `jshift` \
                 (enable rbt-datalake/jshift, or omit frontmatter `paths:` and use full JSONL scan)"
            );
        }
        #[cfg(feature = "jshift")]
        {
            let lines: Vec<&[u8]> = jsonl_bytes
                .split(|&b| b == b'\n')
                .map(trim_bytes) // Remove trailing \r or whitespaces
                .filter(|line| !line.is_empty())
                .collect();

            let num_rows = lines.len();

            // 1. Parse target paths using jshift
            let parsed_paths: Vec<Vec<jshift::PathSegment<'_>>> = self
                .spec
                .paths
                .iter()
                .map(|p| {
                    jshift::try_parse_path(p)
                        .map_err(|e| anyhow!("Failed to parse JSON path '{}': {:?}", p, e))
                })
                .collect::<Result<_>>()?;

            // 2. Initialize builders for each field in schema
            let mut builders: Vec<Box<dyn arrow::array::ArrayBuilder>> = Vec::new();
            for field in schema.fields() {
                match field.data_type() {
                    DataType::Int64 => {
                        builders.push(Box::new(Int64Builder::with_capacity(num_rows)))
                    }
                    DataType::Float64 => {
                        builders.push(Box::new(Float64Builder::with_capacity(num_rows)))
                    }
                    DataType::Boolean => {
                        builders.push(Box::new(BooleanBuilder::with_capacity(num_rows)))
                    }
                    DataType::Utf8 | DataType::LargeUtf8 => builders.push(Box::new(
                        StringBuilder::with_capacity(num_rows, num_rows * 16),
                    )),
                    other => anyhow::bail!(
                        "Unsupported target Arrow data type for JSON extraction: {:?}",
                        other
                    ),
                }
            }

            // Map field name in schema to the index in self.spec.paths
            let path_indices: Vec<Option<usize>> = schema
                .fields()
                .iter()
                .map(|field| self.spec.paths.iter().position(|p| p == field.name()))
                .collect();

            // 3. For each JSONL line, parse target fields
            for (row, line) in lines.into_iter().enumerate() {
                for (col_idx, &path_idx) in path_indices.iter().enumerate() {
                    let builder = &mut builders[col_idx];
                    let field = schema.field(col_idx);

                    if let Some(p_idx) = path_idx {
                        let path = &parsed_paths[p_idx];
                        match jshift::find_value(line, path) {
                            // A JSON null is a missing value, as in a scan without `paths:`.
                            Ok(b"null") | Err(_) => {
                                append_null(builder, field.data_type())?;
                            }
                            Ok(val_bytes) => {
                                append_value(builder, field.data_type(), val_bytes).with_context(
                                    || format!("path '{}' in JSON row {}", field.name(), row + 1),
                                )?;
                            }
                        }
                    } else {
                        append_null(builder, field.data_type())?;
                    }
                }
            }

            // 4. Construct arrays and RecordBatch
            let arrays: Vec<ArrayRef> = builders.into_iter().map(|mut b| b.finish()).collect();
            let batch = RecordBatch::try_new(schema, arrays)?;
            Ok(batch)
        } // cfg jshift
    }
}

#[cfg(feature = "jshift")]
fn trim_bytes(mut s: &[u8]) -> &[u8] {
    while !s.is_empty() && (s[0] == b' ' || s[0] == b'\t' || s[0] == b'\r' || s[0] == b'\n') {
        s = &s[1..];
    }
    while !s.is_empty()
        && (s[s.len() - 1] == b' '
            || s[s.len() - 1] == b'\t'
            || s[s.len() - 1] == b'\r'
            || s[s.len() - 1] == b'\n')
    {
        s = &s[..s.len() - 1];
    }
    s
}

/// Text of a JSON value: a string is decoded, anything else keeps its JSON text.
///
/// Borrows from `val_bytes` unless the string has an escape to decode.
#[cfg(feature = "jshift")]
fn json_value_text(val_bytes: &[u8]) -> Result<Cow<'_, str>> {
    let text = std::str::from_utf8(val_bytes)?;
    let Some(inner) = text
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    else {
        return Ok(Cow::Borrowed(text));
    };
    let Some(first) = inner.find('\\') else {
        return Ok(Cow::Borrowed(inner));
    };

    let mut out = String::with_capacity(inner.len());
    out.push_str(&inner[..first]);
    // `rest` always starts at a backslash.
    let mut rest = &inner[first..];
    loop {
        let (decoded, used) = decode_escape(rest).ok_or_else(|| {
            let near: String = rest.chars().take(12).collect();
            anyhow!("E_RBT_JSON_ESCAPE: invalid escape in JSON string at '{near}'")
        })?;
        out.push(decoded);
        rest = &rest[used..];
        let Some(next) = rest.find('\\') else {
            out.push_str(rest);
            return Ok(Cow::Owned(out));
        };
        out.push_str(&rest[..next]);
        rest = &rest[next..];
    }
}

/// Decodes the escape at the start of `s`; returns the character and the bytes it took.
///
/// `None` for an unknown escape, bad hex digits, or half of a UTF-16 surrogate pair.
#[cfg(feature = "jshift")]
fn decode_escape(s: &str) -> Option<(char, usize)> {
    let simple = match s.as_bytes().get(1)? {
        b'"' => '"',
        b'\\' => '\\',
        b'/' => '/',
        b'b' => '\x08',
        b'f' => '\x0c',
        b'n' => '\n',
        b'r' => '\r',
        b't' => '\t',
        b'u' => {
            let first = unicode_escape(s)?;
            // Characters above U+FFFF are written as two escapes.
            return if (0xD800..0xDC00).contains(&first) {
                let second = unicode_escape(&s[6..])?;
                let decoded = char::decode_utf16([first, second]).next()?.ok()?;
                Some((decoded, 12))
            } else {
                Some((char::from_u32(u32::from(first))?, 6))
            };
        }
        _ => return None,
    };
    Some((simple, 2))
}

/// The code unit of a `\uXXXX` escape at the start of `s`.
#[cfg(feature = "jshift")]
fn unicode_escape(s: &str) -> Option<u16> {
    let hex = s.strip_prefix("\\u")?.get(..4)?;
    // `from_str_radix` alone would also accept a leading `+`.
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u16::from_str_radix(hex, 16).ok()
}

#[cfg(feature = "jshift")]
fn append_value(
    builder: &mut Box<dyn arrow::array::ArrayBuilder>,
    data_type: &DataType,
    val_bytes: &[u8],
) -> Result<()> {
    match data_type {
        DataType::Int64 => {
            let s = std::str::from_utf8(val_bytes)?;
            let val = s.trim().parse::<i64>()?;
            builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to Int64Builder"))?
                .append_value(val);
        }
        DataType::Float64 => {
            let s = std::str::from_utf8(val_bytes)?;
            let val = s.trim().parse::<f64>()?;
            builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to Float64Builder"))?
                .append_value(val);
        }
        DataType::Boolean => {
            let val = match val_bytes {
                b"true" => true,
                b"false" => false,
                other => {
                    let s = std::str::from_utf8(other)?;
                    s.trim().parse::<bool>()?
                }
            };
            builder
                .as_any_mut()
                .downcast_mut::<BooleanBuilder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to BooleanBuilder"))?
                .append_value(val);
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            let s = json_value_text(val_bytes)?;
            builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to StringBuilder"))?
                .append_value(&s);
        }
        other => anyhow::bail!("Unsupported target Arrow data type: {:?}", other),
    }
    Ok(())
}

#[cfg(feature = "jshift")]
fn append_null(
    builder: &mut Box<dyn arrow::array::ArrayBuilder>,
    data_type: &DataType,
) -> Result<()> {
    match data_type {
        DataType::Int64 => {
            builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to Int64Builder"))?
                .append_null();
        }
        DataType::Float64 => {
            builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to Float64Builder"))?
                .append_null();
        }
        DataType::Boolean => {
            builder
                .as_any_mut()
                .downcast_mut::<BooleanBuilder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to BooleanBuilder"))?
                .append_null();
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .ok_or_else(|| anyhow!("Failed to downcast builder to StringBuilder"))?
                .append_null();
        }
        other => anyhow::bail!("Unsupported target Arrow data type: {:?}", other),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_extract_jsonl() -> Result<()> {
        let jsonl = b"
            {\"id\": 1, \"name\": \"Alice\", \"active\": true, \"score\": 98.5}
            {\"id\": 2, \"name\": \"Bob\", \"active\": false, \"score\": 85.0}
            {\"id\": 3, \"name\": \"Charlie\", \"active\": true}
        ";

        let paths = vec![
            "id".to_string(),
            "name".to_string(),
            "active".to_string(),
            "score".to_string(),
        ];
        let extractor = JShiftExtractor::new(paths);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, true),
            Field::new("score", DataType::Float64, true),
        ]));

        let batch = extractor.extract_jsonl(jsonl, schema)?;

        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 4);

        // Verify values
        let id_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 1);
        assert_eq!(id_array.value(1), 2);
        assert_eq!(id_array.value(2), 3);

        let name_array = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(name_array.value(0), "Alice");
        assert_eq!(name_array.value(1), "Bob");
        assert_eq!(name_array.value(2), "Charlie");

        let active_array = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        assert!(active_array.value(0));
        assert!(!active_array.value(1));
        assert!(active_array.value(2));

        let score_array = batch
            .column(3)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        assert_eq!(score_array.value(0), 98.5);
        assert_eq!(score_array.value(1), 85.0);
        assert!(score_array.is_null(2)); // Charlie score is missing/null

        Ok(())
    }

    fn extract_text(jsonl: &str) -> Result<Vec<Option<String>>> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let batch =
            JShiftExtractor::new(vec!["v".to_string()]).extract_jsonl(jsonl.as_bytes(), schema)?;
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        Ok(column.iter().map(|v| v.map(str::to_string)).collect())
    }

    #[test]
    fn json_strings_are_decoded() -> Result<()> {
        let cases = [
            (r#""plain café""#, "plain café"),
            (r#""caf\u00e9 \u00C9""#, "café É"),
            (r#""\ud83d\ude00 ok""#, "😀 ok"),
            (r#""\u4f60\u597d""#, "你好"),
            (r#""\\u00e9""#, r"\u00e9"),
            (r#""\"\\\/\b\f\n\r\t.""#, "\"\\/\u{8}\u{c}\n\r\t."),
            (r#""""#, ""),
            // Values that are not strings keep their JSON text.
            ("1.50", "1.50"),
            ("true", "true"),
            (r#"{"k":"\u00e9"}"#, r#"{"k":"\u00e9"}"#),
        ];
        for (json, expected) in cases {
            assert_eq!(
                extract_text(&format!("{{\"v\":{json}}}\n"))?,
                [Some(expected.to_string())],
                "{json}"
            );
        }
        Ok(())
    }

    #[test]
    fn json_null_is_missing_but_the_word_null_is_text() -> Result<()> {
        let rows = extract_text("{\"v\":null}\n{\"v\": null }\n{\"w\":1}\n{\"v\":\"null\"}\n")?;
        assert_eq!(rows, [None, None, None, Some("null".to_string())]);

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let batch = JShiftExtractor::new(vec!["v".to_string()])
            .extract_jsonl(b"{\"v\":null}\n{\"v\":7}\n", schema)?;
        assert_eq!(batch.column(0).null_count(), 1);
        Ok(())
    }

    #[test]
    fn invalid_escapes_name_the_path_and_row() {
        for bad in [
            r"\ud83d",
            r"\ud83d\u0041",
            r"\ud83dxxxxxx",
            r"\udc00",
            r"\u12G4",
            r"\u+123",
            r"\u12",
            r"\u12é",
            r"\q",
        ] {
            let jsonl = format!("{{\"v\":\"ok\"}}\n{{\"v\":\"a{bad}\"}}\n");
            let err = format!("{:#}", extract_text(&jsonl).unwrap_err());
            assert!(err.contains("E_RBT_JSON_ESCAPE"), "{bad}: {err}");
            assert!(err.contains("path 'v' in JSON row 2"), "{bad}: {err}");
        }
    }
}
