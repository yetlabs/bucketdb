//! The jsonb operators and functions SQLite has none of, over JSON as text.

use crate::funcs::raise;
use rusqlite::{Error, Result};
use serde_json::Value;

/// # Errors
///
/// 22P02 when s is not JSON.
pub fn parse(s: &str) -> Result<Value> {
    serde_json::from_str(s).map_err(|_| raise("22P02", format!("invalid input syntax for type json: {s:?}")))
}

/// a = b as jsonb compares: 1 and 1.0 are the same number.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

/// a @> b.
pub fn contains(a: &Value, b: &Value) -> bool {
    // An array contains a scalar that is one of its elements, at the top level only.
    if let (Value::Array(items), Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null) = (a, b) {
        return items.iter().any(|x| same(x, b));
    }
    within(a, b)
}

fn within(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => y.iter().all(|(k, v)| x.get(k).is_some_and(|w| within(w, v))),
        (Value::Array(x), Value::Array(y)) => y.iter().all(|v| x.iter().any(|w| within(w, v))),
        _ => same(a, b),
    }
}

/// a ? key: a key of the object, a string of the array, or the string itself.
pub fn exists(a: &Value, key: &str) -> bool {
    match a {
        Value::Object(m) => m.contains_key(key),
        Value::Array(items) => items.iter().any(|x| x.as_str() == Some(key)),
        Value::String(s) => s == key,
        _ => false,
    }
}

/// Where index i (from the end when negative) falls in n elements.
fn at(i: i64, n: usize) -> Option<usize> {
    let n = i64::try_from(n).ok()?;
    let i = if i < 0 { n + i } else { i };
    usize::try_from(i).ok().filter(|_| i < n)
}

/// a - key, a - index.
///
/// # Errors
///
/// 22023 on a scalar.
pub fn delete(mut a: Value, key: &str, index: Option<i64>) -> Result<Value> {
    match (&mut a, index) {
        (Value::Array(items), Some(i)) => {
            if let Some(i) = at(i, items.len()) {
                items.remove(i);
            }
        }
        (Value::Object(_), Some(_)) => {
            return Err(raise("22023", "cannot delete from object using integer index"));
        }
        (Value::Object(m), None) => {
            m.remove(key);
        }
        (Value::Array(items), None) => items.retain(|x| x.as_str() != Some(key)),
        _ => return Err(raise("22023", "cannot delete from scalar")),
    }
    Ok(a)
}

/// a || b: two objects merge; anything else joins as arrays.
pub fn concat(a: Value, b: Value) -> Value {
    let items = |v: Value| match v {
        Value::Array(items) => items,
        v => vec![v],
    };
    match (a, b) {
        (Value::Object(mut x), Value::Object(y)) => {
            x.extend(y);
            Value::Object(x)
        }
        (a, b) => {
            let mut x = items(a);
            x.extend(items(b));
            Value::Array(x)
        }
    }
}

/// The items of a text array: '{a,"b c"}'.
pub fn text_array(s: &str) -> Vec<String> {
    let body = s.trim();
    let body = body.strip_prefix('{').and_then(|b| b.strip_suffix('}')).unwrap_or(body);
    let mut out = Vec::new();
    let (mut item, mut quoted, mut any) = (String::new(), false, false);
    let mut chars = body.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => item.extend(chars.next()),
            '"' => {
                quoted = !quoted;
                any = true;
            }
            ',' if !quoted => out.push(std::mem::take(&mut item)),
            c => item.push(c),
        }
    }
    if any || !item.is_empty() || !out.is_empty() {
        out.push(item);
    }
    out
}

/// a #> path.
pub fn path<'a>(a: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(a, |v, k| match v {
        Value::Object(m) => m.get(k),
        Value::Array(items) => items.get(at(k.parse().ok()?, items.len())?),
        _ => None,
    })
}

/// jsonb_set(a, path, new, create).
pub fn set(a: &mut Value, path: &[String], new: Value, create: bool) {
    let Some((k, rest)) = path.split_first() else { return };
    if !rest.is_empty() {
        let next = match a {
            Value::Object(m) => m.get_mut(k),
            Value::Array(items) => {
                let n = items.len();
                k.parse().ok().and_then(|i| at(i, n)).and_then(|i| items.get_mut(i))
            }
            _ => None,
        };
        if let Some(v) = next {
            set(v, rest, new, create);
        }
        return;
    }
    match a {
        Value::Object(m) if create || m.contains_key(k) => {
            m.insert(k.clone(), new);
        }
        Value::Array(items) => {
            let Ok(i) = k.parse::<i64>() else { return };
            match at(i, items.len()) {
                Some(i) => items[i] = new,
                None if !create => {}
                None if i < 0 => items.insert(0, new),
                None => items.push(new),
            }
        }
        _ => {}
    }
}

/// jsonb_typeof(a).
pub fn type_of(a: &Value) -> &'static str {
    match a {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// A JSON value as `->>` gives it: a string without its quotes, null as NULL.
///
/// # Errors
///
/// 22P02 when s is not JSON.
pub fn unquote(s: &str) -> Result<Option<String>, Error> {
    Ok(match s.as_bytes().first() {
        Some(b'"') => parse(s)?.as_str().map(str::to_string),
        _ if s == "null" => None,
        _ => Some(s.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(s: &str) -> Value {
        parse(s).unwrap()
    }

    #[test]
    fn containment() {
        for (a, b, want) in [
            (r#"{"a":1,"b":{"c":2,"d":3}}"#, r#"{"b":{"c":2.0}}"#, true),
            (r#"{"a":1}"#, r#"{"a":2}"#, false),
            (r#"["a","b"]"#, r#"["b"]"#, true),
            (r#"["a","b"]"#, r#""b""#, true),
            (r#"["a",["b"]]"#, r#"["b"]"#, false),
            (r#"[{"id":1,"n":2}]"#, r#"[{"id":1}]"#, true),
            (r#"{"a":["x"]}"#, r#"{"a":"x"}"#, false),
            ("[]", "[]", true),
        ] {
            assert_eq!(contains(&j(a), &j(b)), want, "{a} @> {b}");
        }
    }

    #[test]
    fn edits() {
        assert_eq!(delete(j(r#"["a","b","a"]"#), "a", None).unwrap(), j(r#"["b"]"#));
        assert_eq!(delete(j(r#"["a","b"]"#), "", Some(-1)).unwrap(), j(r#"["a"]"#));
        assert_eq!(concat(j(r#"{"a":1}"#), j(r#"{"a":2,"b":3}"#)), j(r#"{"a":2,"b":3}"#));
        assert_eq!(concat(j("[1]"), j("2")), j("[1,2]"));
        assert_eq!(text_array(r#"{a,"b c",d\,e}"#), ["a", "b c", "d,e"]);
        assert_eq!(text_array("{}"), Vec::<String>::new());
        let mut v = j(r#"{"a":{"b":[1,2]}}"#);
        set(&mut v, &text_array("{a,b,1}"), j("9"), true);
        set(&mut v, &text_array("{a,c}"), j("true"), true);
        set(&mut v, &text_array("{z}"), j("1"), false);
        assert_eq!(v, j(r#"{"a":{"b":[1,9],"c":true}}"#));
        assert_eq!(path(&v, &text_array("{a,b,0}")), Some(&j("1")));
    }
}
