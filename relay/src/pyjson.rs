//! `json.dumps(value)` as Python writes it: `, ` and `: ` separators and only ASCII (`ensure_ascii`). The forward to
//! Argo CD signs these bytes, so they are produced the way the old relay produced them.

use std::io::{self, Write};

use serde::Serialize;
use serde_json::Serializer;
use serde_json::ser::Formatter;

struct Py;

impl Formatter for Py {
    fn begin_array_value<W: ?Sized + Write>(&mut self, w: &mut W, first: bool) -> io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_key<W: ?Sized + Write>(&mut self, w: &mut W, first: bool) -> io::Result<()> {
        if first { Ok(()) } else { w.write_all(b", ") }
    }
    fn begin_object_value<W: ?Sized + Write>(&mut self, w: &mut W) -> io::Result<()> {
        w.write_all(b": ")
    }
    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        w: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut buf = [0u16; 2];
        for c in fragment.chars() {
            if (' '..='~').contains(&c) {
                w.write_all(&[c as u8])?;
            } else {
                for unit in c.encode_utf16(&mut buf) {
                    write!(w, "\\u{unit:04x}")?;
                }
            }
        }
        Ok(())
    }
}

pub fn dumps(value: &serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    let mut ser = Serializer::with_formatter(&mut out, Py);
    value
        .serialize(&mut ser)
        .expect("a JSON value always serialises");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn like_python() {
        let v = json!({"a": [1, 2, {"b": null}], "c": "é\u{1F600}\"\\\n", "d": true});
        // python3 -c 'import json; print(json.dumps({"a": [1, 2, {"b": None}], "c": "é\U0001F600\"\\\n", "d": True}))'
        assert_eq!(
            String::from_utf8(dumps(&v)).unwrap(),
            r#"{"a": [1, 2, {"b": null}], "c": "\u00e9\ud83d\ude00\"\\\n", "d": true}"#
        );
    }
}
