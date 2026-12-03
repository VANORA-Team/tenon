//! Self-contained JSON Schema validation, recursive default materialization, and
//! RFC 6901 JSON Pointer volatile vs structural configuration diffing.

use std::cmp::Ordering;

use indexmap::IndexSet;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

/// Classification of configuration changes between two validated config values.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ConfigDiff {
    /// Effective configuration after schema defaults is identical.
    Unchanged,
    /// Every changed JSON Pointer path is covered by `volatile_paths` and can be updated in place.
    Volatile,
    /// At least one changed path lies outside `volatile_paths` and requires a cascade remount.
    Structural,
}

/// Detailed result of comparing two validated configuration values.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfigDiffAnalysis {
    pub diff: ConfigDiff,
    pub changed_paths: Vec<String>,
}

/// Materializes recursive JSON Schema `default` values onto a copy of `raw_config`
/// and validates the resulting effective configuration against `schema`.
pub fn validate_and_apply_defaults(
    raw_config: &Value,
    schema: Option<&Value>,
) -> Result<Value, String> {
    let Some(schema) = schema else {
        return Ok(raw_config.clone());
    };

    let mut effective = raw_config.clone();
    if let Some(schema_obj) = schema.as_object()
        && effective.is_null()
        && !schema_allows_null(schema_obj)
        && let Some(root_default) = schema_obj.get("default")
    {
        effective = root_default.clone();
    }

    apply_defaults_in_place(&mut effective, schema);
    validate_value(&effective, schema, "")?;
    Ok(effective)
}

fn schema_allows_null(schema_obj: &Map<String, Value>) -> bool {
    if schema_obj.get("const").is_some_and(Value::is_null) {
        return true;
    }
    if let Some(Value::Array(variants)) = schema_obj.get("enum")
        && variants.iter().any(Value::is_null)
    {
        return true;
    }
    match schema_obj.get("type") {
        Some(Value::String(t)) => t == "null",
        Some(Value::Array(ts)) => ts.iter().any(|t| t.as_str() == Some("null")),
        _ => false,
    }
}

fn apply_defaults_in_place(value: &mut Value, schema: &Value) {
    let Some(schema_obj) = schema.as_object() else {
        return;
    };

    match value {
        Value::Object(obj) => {
            if let Some(Value::Object(props)) = schema_obj.get("properties") {
                for (prop_name, prop_schema) in props {
                    if !obj.contains_key(prop_name)
                        && let Some(default_val) =
                            prop_schema.as_object().and_then(|ps| ps.get("default"))
                    {
                        obj.insert(prop_name.clone(), default_val.clone());
                    }
                }
            }

            let props = schema_obj.get("properties").and_then(Value::as_object);
            let additional = schema_obj.get("additionalProperties");

            for (key, child_val) in obj.iter_mut() {
                if let Some(prop_schema) = props.and_then(|p| p.get(key)) {
                    apply_defaults_in_place(child_val, prop_schema);
                } else if let Some(add_schema) = additional
                    && add_schema.is_object()
                {
                    apply_defaults_in_place(child_val, add_schema);
                }
            }
        }
        Value::Array(arr) => match schema_obj.get("items") {
            Some(items_schema) if items_schema.is_object() => {
                for elem in arr.iter_mut() {
                    apply_defaults_in_place(elem, items_schema);
                }
            }
            Some(Value::Array(tuple_schemas)) => {
                for (elem, item_schema) in arr.iter_mut().zip(tuple_schemas.iter()) {
                    apply_defaults_in_place(elem, item_schema);
                }
            }
            _ => {}
        },
        _ => {}
    }
}

fn validate_value(value: &Value, schema: &Value, path: &str) -> Result<(), String> {
    match schema {
        Value::Bool(true) => return Ok(()),
        Value::Bool(false) => {
            return Err(format!(
                "{}: value is disallowed by false schema",
                display_path(path)
            ));
        }
        Value::Object(_) => {}
        _ => {
            return Err(format!(
                "{}: schema must be a JSON object or boolean",
                display_path(path)
            ));
        }
    }

    let schema_obj = schema.as_object().expect("checked object above");

    if let Some(type_spec) = schema_obj.get("type") {
        validate_type(value, type_spec, path)?;
    }

    if let Some(expected) = schema_obj.get("const")
        && value != expected
    {
        return Err(format!(
            "{}: value must equal const {}",
            display_path(path),
            expected
        ));
    }

    if let Some(enum_spec) = schema_obj.get("enum") {
        let variants = enum_spec.as_array().ok_or_else(|| {
            format!(
                "{}: schema 'enum' keyword must be an array",
                display_path(path)
            )
        })?;
        if !variants.iter().any(|candidate| candidate == value) {
            return Err(format!(
                "{}: value {} is not one of allowed enum variants",
                display_path(path),
                value
            ));
        }
    }

    match value {
        Value::Number(num) => validate_number(num, schema_obj, path)?,
        Value::String(s) => validate_string(s, schema_obj, path)?,
        Value::Array(arr) => validate_array(arr, schema_obj, path)?,
        Value::Object(obj) => validate_object(obj, schema_obj, path)?,
        Value::Bool(_) | Value::Null => {}
    }

    Ok(())
}

fn validate_type(value: &Value, type_spec: &Value, path: &str) -> Result<(), String> {
    match type_spec {
        Value::String(expected) => {
            if !value_matches_type(value, expected, path)? {
                return Err(format!(
                    "{}: expected type '{}', got {}",
                    display_path(path),
                    expected,
                    json_type_name(value)
                ));
            }
            Ok(())
        }
        Value::Array(types) => {
            if types.is_empty() {
                return Err(format!(
                    "{}: schema 'type' array must not be empty",
                    display_path(path)
                ));
            }
            let mut expected_names = Vec::with_capacity(types.len());
            for entry in types {
                let name = entry.as_str().ok_or_else(|| {
                    format!(
                        "{}: schema 'type' array elements must be strings",
                        display_path(path)
                    )
                })?;
                if value_matches_type(value, name, path)? {
                    return Ok(());
                }
                expected_names.push(name);
            }
            Err(format!(
                "{}: expected one of [{}], got {}",
                display_path(path),
                expected_names.join(", "),
                json_type_name(value)
            ))
        }
        _ => Err(format!(
            "{}: schema 'type' must be a string or array of strings",
            display_path(path)
        )),
    }
}

fn value_matches_type(value: &Value, expected: &str, path: &str) -> Result<bool, String> {
    let matched = match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        "number" => value.is_number(),
        "integer" => match value.as_number() {
            Some(n) => {
                n.is_i64()
                    || n.is_u64()
                    || n.as_f64()
                        .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
            }
            None => false,
        },
        other => {
            return Err(format!(
                "{}: unsupported JSON Schema type '{}'",
                display_path(path),
                other
            ));
        }
    };
    Ok(matched)
}

fn validate_number(
    num: &Number,
    schema_obj: &Map<String, Value>,
    path: &str,
) -> Result<(), String> {
    if let Some(min_val) = schema_obj.get("minimum") {
        let min_num = min_val
            .as_number()
            .ok_or_else(|| format!("{}: schema 'minimum' must be a number", display_path(path)))?;
        if compare_numbers(num, min_num) == Some(Ordering::Less) {
            return Err(format!(
                "{}: number {} is less than minimum {}",
                display_path(path),
                num,
                min_num
            ));
        }
    }

    if let Some(max_val) = schema_obj.get("maximum") {
        let max_num = max_val
            .as_number()
            .ok_or_else(|| format!("{}: schema 'maximum' must be a number", display_path(path)))?;
        if compare_numbers(num, max_num) == Some(Ordering::Greater) {
            return Err(format!(
                "{}: number {} exceeds maximum {}",
                display_path(path),
                num,
                max_num
            ));
        }
    }

    if let Some(ex_min_val) = schema_obj.get("exclusiveMinimum")
        && let Some(ex_min_num) = ex_min_val.as_number()
        && matches!(
            compare_numbers(num, ex_min_num),
            Some(Ordering::Less | Ordering::Equal)
        )
    {
        return Err(format!(
            "{}: number {} must be strictly greater than {}",
            display_path(path),
            num,
            ex_min_num
        ));
    }

    if let Some(ex_max_val) = schema_obj.get("exclusiveMaximum")
        && let Some(ex_max_num) = ex_max_val.as_number()
        && matches!(
            compare_numbers(num, ex_max_num),
            Some(Ordering::Greater | Ordering::Equal)
        )
    {
        return Err(format!(
            "{}: number {} must be strictly less than {}",
            display_path(path),
            num,
            ex_max_num
        ));
    }

    Ok(())
}

fn compare_numbers(lhs: &Number, rhs: &Number) -> Option<Ordering> {
    if let (Some(l), Some(r)) = (number_as_i128(lhs), number_as_i128(rhs)) {
        return Some(l.cmp(&r));
    }
    lhs.as_f64()?.partial_cmp(&rhs.as_f64()?)
}

fn number_as_i128(n: &Number) -> Option<i128> {
    if let Some(i) = n.as_i64() {
        Some(i128::from(i))
    } else {
        n.as_u64().map(i128::from)
    }
}

fn validate_string(s: &str, schema_obj: &Map<String, Value>, path: &str) -> Result<(), String> {
    let char_len = s.chars().count();

    if let Some(min_val) = schema_obj.get("minLength") {
        let min_len = min_val.as_u64().ok_or_else(|| {
            format!(
                "{}: schema 'minLength' must be a non-negative integer",
                display_path(path)
            )
        })? as usize;
        if char_len < min_len {
            return Err(format!(
                "{}: string length {} is shorter than minLength {}",
                display_path(path),
                char_len,
                min_len
            ));
        }
    }

    if let Some(max_val) = schema_obj.get("maxLength") {
        let max_len = max_val.as_u64().ok_or_else(|| {
            format!(
                "{}: schema 'maxLength' must be a non-negative integer",
                display_path(path)
            )
        })? as usize;
        if char_len > max_len {
            return Err(format!(
                "{}: string length {} exceeds maxLength {}",
                display_path(path),
                char_len,
                max_len
            ));
        }
    }

    Ok(())
}

fn validate_array(
    arr: &[Value],
    schema_obj: &Map<String, Value>,
    path: &str,
) -> Result<(), String> {
    if let Some(min_val) = schema_obj.get("minItems") {
        let min_items = min_val.as_u64().ok_or_else(|| {
            format!(
                "{}: schema 'minItems' must be a non-negative integer",
                display_path(path)
            )
        })? as usize;
        if arr.len() < min_items {
            return Err(format!(
                "{}: array length {} is less than minItems {}",
                display_path(path),
                arr.len(),
                min_items
            ));
        }
    }

    if let Some(max_val) = schema_obj.get("maxItems") {
        let max_items = max_val.as_u64().ok_or_else(|| {
            format!(
                "{}: schema 'maxItems' must be a non-negative integer",
                display_path(path)
            )
        })? as usize;
        if arr.len() > max_items {
            return Err(format!(
                "{}: array length {} exceeds maxItems {}",
                display_path(path),
                arr.len(),
                max_items
            ));
        }
    }

    if let Some(items_spec) = schema_obj.get("items") {
        match items_spec {
            Value::Object(_) | Value::Bool(_) => {
                for (idx, item) in arr.iter().enumerate() {
                    let elem_path = format!("{path}/{idx}");
                    validate_value(item, items_spec, &elem_path)?;
                }
            }
            Value::Array(tuple_schemas) => {
                for (idx, (item, item_schema)) in arr.iter().zip(tuple_schemas.iter()).enumerate() {
                    let elem_path = format!("{path}/{idx}");
                    validate_value(item, item_schema, &elem_path)?;
                }
            }
            _ => {
                return Err(format!(
                    "{}: schema 'items' must be a schema or array of schemas",
                    display_path(path)
                ));
            }
        }
    }

    Ok(())
}

fn validate_object(
    obj: &Map<String, Value>,
    schema_obj: &Map<String, Value>,
    path: &str,
) -> Result<(), String> {
    if let Some(req_spec) = schema_obj.get("required") {
        let req_list = req_spec.as_array().ok_or_else(|| {
            format!(
                "{}: schema 'required' must be an array of property names",
                display_path(path)
            )
        })?;
        for req_entry in req_list {
            let prop_name = req_entry.as_str().ok_or_else(|| {
                format!(
                    "{}: schema 'required' entries must be strings",
                    display_path(path)
                )
            })?;
            if !obj.contains_key(prop_name) {
                let prop_path = join_pointer(path, prop_name);
                return Err(format!("{prop_path}: missing required property"));
            }
        }
    }

    let props = match schema_obj.get("properties") {
        Some(v) => Some(v.as_object().ok_or_else(|| {
            format!(
                "{}: schema 'properties' must be an object",
                display_path(path)
            )
        })?),
        None => None,
    };

    let additional = schema_obj.get("additionalProperties");

    for (key, prop_val) in obj {
        let child_path = join_pointer(path, key);
        if let Some(prop_schema) = props.and_then(|p| p.get(key)) {
            validate_value(prop_val, prop_schema, &child_path)?;
        } else {
            match additional {
                None | Some(Value::Bool(true)) => {}
                Some(Value::Bool(false)) => {
                    return Err(format!(
                        "{child_path}: additional property '{key}' is not allowed"
                    ));
                }
                Some(subschema @ Value::Object(_)) => {
                    validate_value(prop_val, subschema, &child_path)?;
                }
                Some(_) => {
                    return Err(format!(
                        "{}: schema 'additionalProperties' must be a boolean or object",
                        display_path(path)
                    ));
                }
            }
        }
    }

    Ok(())
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn display_path(path: &str) -> &str {
    if path.is_empty() { "/" } else { path }
}

/// Escapes a single property token according to RFC 6901 (`~` -> `~0`, `/` -> `~1`).
pub fn escape_pointer_token(token: &str) -> String {
    if !token.contains('~') && !token.contains('/') {
        return token.to_owned();
    }
    token.replace('~', "~0").replace('/', "~1")
}

/// Joins an existing RFC 6901 pointer prefix with an unescaped object key token.
pub fn join_pointer(base: &str, token: &str) -> String {
    format!("{base}/{}", escape_pointer_token(token))
}

/// Computes all changed leaf or container RFC 6901 JSON Pointer paths between `old` and `new`.
///
/// Returns an empty vector when `old == new`.
pub fn diff_json_pointers(old: &Value, new: &Value) -> Vec<String> {
    let mut out = Vec::new();
    collect_diff_pointers(old, new, "", &mut out);
    out
}

fn collect_diff_pointers(old: &Value, new: &Value, path: &str, out: &mut Vec<String>) {
    if old == new {
        return;
    }

    match (old, new) {
        (Value::Object(old_map), Value::Object(new_map)) => {
            let mut keys: IndexSet<&str> = IndexSet::with_capacity(old_map.len() + new_map.len());
            for key in old_map.keys() {
                keys.insert(key.as_str());
            }
            for key in new_map.keys() {
                keys.insert(key.as_str());
            }

            for key in keys {
                let child_path = join_pointer(path, key);
                match (old_map.get(key), new_map.get(key)) {
                    (Some(ov), Some(nv)) => collect_diff_pointers(ov, nv, &child_path, out),
                    (Some(_), None) | (None, Some(_)) => out.push(child_path),
                    (None, None) => {}
                }
            }
        }
        (Value::Array(old_arr), Value::Array(new_arr)) if old_arr.len() == new_arr.len() => {
            for (idx, (ov, nv)) in old_arr.iter().zip(new_arr.iter()).enumerate() {
                let child_path = format!("{path}/{idx}");
                collect_diff_pointers(ov, nv, &child_path, out);
            }
        }
        _ => {
            if path.is_empty() {
                out.push("/".to_owned());
            } else {
                out.push(path.to_owned());
            }
        }
    }
}

/// Analyzes changed JSON Pointer paths and classifies the configuration transition.
pub fn analyze_config_diff(
    old: &Value,
    new: &Value,
    volatile_paths: &[String],
) -> ConfigDiffAnalysis {
    let changed_paths = diff_json_pointers(old, new);
    if changed_paths.is_empty() {
        return ConfigDiffAnalysis {
            diff: ConfigDiff::Unchanged,
            changed_paths,
        };
    }

    let all_volatile = changed_paths.iter().all(|changed| {
        volatile_paths
            .iter()
            .any(|vp| is_pointer_covered_by_volatile(changed, vp))
    });

    let diff = if all_volatile {
        ConfigDiff::Volatile
    } else {
        ConfigDiff::Structural
    };

    ConfigDiffAnalysis {
        diff,
        changed_paths,
    }
}

/// Classifies `old` -> `new` (after schema default application) as [`ConfigDiff`].
pub fn classify_config_diff(old: &Value, new: &Value, volatile_paths: &[String]) -> ConfigDiff {
    analyze_config_diff(old, new, volatile_paths).diff
}

fn is_pointer_covered_by_volatile(changed: &str, volatile_entry: &str) -> bool {
    if volatile_entry.is_empty() || volatile_entry == "/" {
        return true;
    }

    let vp = volatile_entry.trim_end_matches('/');
    if changed == vp {
        return true;
    }

    changed.starts_with(vp) && changed.as_bytes().get(vp.len()) == Some(&b'/')
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn materializes_nested_defaults_and_validates_constraints() {
        let schema = json!({
            "type": "object",
            "required": ["endpoint"],
            "additionalProperties": false,
            "properties": {
                "endpoint": {
                    "type": "string",
                    "minLength": 3,
                    "maxLength": 64
                },
                "retries": {
                    "type": "integer",
                    "default": 3,
                    "minimum": 0,
                    "maximum": 10
                },
                "mode": {
                    "type": "string",
                    "enum": ["fast", "strict"],
                    "default": "strict"
                },
                "nested": {
                    "type": "object",
                    "default": {},
                    "properties": {
                        "flag": { "type": "boolean", "default": true },
                        "ratio": { "type": "number", "default": 0.5, "minimum": 0.0, "maximum": 1.0 }
                    }
                },
                "tags": {
                    "type": "array",
                    "default": [{}],
                    "items": {
                        "type": "object",
                        "properties": {
                            "label": { "type": "string", "default": "default-tag" }
                        }
                    }
                }
            }
        });

        let effective =
            validate_and_apply_defaults(&json!({ "endpoint": "https://api.local" }), Some(&schema))
                .expect("valid config with defaults");

        assert_eq!(
            effective,
            json!({
                "endpoint": "https://api.local",
                "retries": 3,
                "mode": "strict",
                "nested": {
                    "flag": true,
                    "ratio": 0.5
                },
                "tags": [
                    { "label": "default-tag" }
                ]
            })
        );
    }

    #[test]
    fn rejects_invalid_types_bounds_enums_const_and_additional_properties() {
        let schema = json!({
            "type": "object",
            "required": ["name"],
            "additionalProperties": false,
            "properties": {
                "name": { "type": "string", "minLength": 2, "maxLength": 5 },
                "count": { "type": "integer", "minimum": 1, "maximum": 5 },
                "version": { "const": 2 },
                "level": { "enum": ["low", "high"] },
                "nullableNote": { "type": ["string", "null"] }
            }
        });

        // Missing required
        let err = validate_and_apply_defaults(&json!({}), Some(&schema)).unwrap_err();
        assert!(err.contains("/name"));

        // minLength uses Unicode scalar count ("é" is 1 char even though 2 UTF-8 bytes!)
        let err = validate_and_apply_defaults(&json!({ "name": "é" }), Some(&schema)).unwrap_err();
        assert!(err.contains("minLength"));

        // Non-integer float rejected for "integer"
        let err =
            validate_and_apply_defaults(&json!({ "name": "ok", "count": 2.5 }), Some(&schema))
                .unwrap_err();
        assert!(err.contains("integer"));

        // Out of range maximum
        let err = validate_and_apply_defaults(&json!({ "name": "ok", "count": 9 }), Some(&schema))
            .unwrap_err();
        assert!(err.contains("maximum"));

        // Const mismatch
        let err =
            validate_and_apply_defaults(&json!({ "name": "ok", "version": 1 }), Some(&schema))
                .unwrap_err();
        assert!(err.contains("const"));

        // Enum mismatch
        let err =
            validate_and_apply_defaults(&json!({ "name": "ok", "level": "medium" }), Some(&schema))
                .unwrap_err();
        assert!(err.contains("enum"));

        // Unexpected additional property
        let err =
            validate_and_apply_defaults(&json!({ "name": "ok", "extra": true }), Some(&schema))
                .unwrap_err();
        assert!(err.contains("/extra"));

        // Union type ["string", "null"] accepts both null and string
        validate_and_apply_defaults(
            &json!({ "name": "ok", "nullableNote": null }),
            Some(&schema),
        )
        .expect("null accepted");
        validate_and_apply_defaults(
            &json!({ "name": "ok", "nullableNote": "hi" }),
            Some(&schema),
        )
        .expect("string accepted");
    }

    #[test]
    fn additional_properties_subschema_applies_defaults_and_validates() {
        let schema = json!({
            "type": "object",
            "additionalProperties": {
                "type": "object",
                "properties": {
                    "timeoutMs": { "type": "integer", "default": 1000, "minimum": 100 }
                }
            }
        });

        let effective = validate_and_apply_defaults(&json!({ "routeA": {} }), Some(&schema))
            .expect("subschema defaults should apply");
        assert_eq!(effective, json!({ "routeA": { "timeoutMs": 1000 } }));

        let err =
            validate_and_apply_defaults(&json!({ "routeA": { "timeoutMs": 10 } }), Some(&schema))
                .unwrap_err();
        assert!(err.contains("/routeA/timeoutMs"));
    }

    #[test]
    fn classifies_rfc6901_pointer_diffs_with_segment_boundary_safety() {
        let old = json!({
            "endpoint": "https://a.local",
            "strict": { "mode": "warn" },
            "strictLevel": 1,
            "a/b~c": false
        });

        // Identical -> Unchanged
        assert_eq!(
            classify_config_diff(&old, &old.clone(), &["/strict".to_owned()]),
            ConfigDiff::Unchanged
        );

        // Child under /strict -> Volatile when "/strict" is volatile
        let changed_nested = json!({
            "endpoint": "https://a.local",
            "strict": { "mode": "deny" },
            "strictLevel": 1,
            "a/b~c": false
        });
        assert_eq!(
            diff_json_pointers(&old, &changed_nested),
            vec!["/strict/mode".to_owned()]
        );
        assert_eq!(
            classify_config_diff(&old, &changed_nested, &["/strict".to_owned()]),
            ConfigDiff::Volatile
        );

        // "/strict" MUST NOT accidentally cover sibling "/strictLevel"!
        let changed_sibling = json!({
            "endpoint": "https://a.local",
            "strict": { "mode": "warn" },
            "strictLevel": 2,
            "a/b~c": false
        });
        assert_eq!(
            classify_config_diff(&old, &changed_sibling, &["/strict".to_owned()]),
            ConfigDiff::Structural
        );
        assert_eq!(
            classify_config_diff(&old, &changed_sibling, &["/strictLevel".to_owned()]),
            ConfigDiff::Volatile
        );

        // Escaped RFC 6901 tokens (~ -> ~0, / -> ~1)
        let changed_escaped = json!({
            "endpoint": "https://a.local",
            "strict": { "mode": "warn" },
            "strictLevel": 1,
            "a/b~c": true
        });
        assert_eq!(
            diff_json_pointers(&old, &changed_escaped),
            vec!["/a~1b~0c".to_owned()]
        );
        assert_eq!(
            classify_config_diff(&old, &changed_escaped, &["/a~1b~0c".to_owned()]),
            ConfigDiff::Volatile
        );
    }
}
