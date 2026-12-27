//! Lenient lookups on an [`Addressing`] or connection map, whose numbers may arrive as JSON numbers or as text from a form.

use proto_api::Addressing;

use crate::model::json_scalar;

/// The value as text, blank text included, so an adapter can still reject a blank instead of using its default.
pub fn get_str(map: &Addressing, key: &str) -> Option<String> {
    map.get(key).map(json_scalar)
}

/// The value as text, with a blank treated as unset.
pub fn get_non_blank_str(map: &Addressing, key: &str) -> Option<String> {
    get_str(map, key).filter(|text| !text.trim().is_empty())
}

/// A whole number, given as a number or as text.
pub fn get_u64(map: &Addressing, key: &str) -> Option<u64> {
    match map.get(key)? {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Like [`get_u64`] for `u32`; a number above `u32::MAX` is `None`, so it can never wrap to another valid instance.
pub fn get_u32(map: &Addressing, key: &str) -> Option<u32> {
    get_u64(map, key).and_then(|value| u32::try_from(value).ok())
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use serde_json::json;

    fn map(value: serde_json::Value) -> Addressing {
        Addressing::from([("key".to_string(), value)])
    }

    #[test]
    fn text_lookups_differ_only_on_blanks() {
        for (value, any, non_blank) in [
            (json!("holding"), Some("holding"), Some("holding")),
            (json!(" padded "), Some(" padded "), Some(" padded ")),
            (json!(502), Some("502"), Some("502")),
            (json!(""), Some(""), None),
            (json!("  "), Some("  "), None),
            (json!(null), Some(""), None),
        ] {
            let map = map(value);
            assert_eq!(get_str(&map, "key").as_deref(), any, "{map:?}");
            assert_eq!(get_non_blank_str(&map, "key").as_deref(), non_blank);
        }
        assert_eq!(get_str(&Addressing::new(), "key"), None);
        assert_eq!(get_non_blank_str(&Addressing::new(), "key"), None);
    }

    #[test]
    fn number_lookups_accept_numbers_and_text() {
        for (value, expected) in [
            (json!(7), Some(7)),
            (json!("  42 "), Some(42)),
            (json!(-1), None),
            (json!(1.5), None),
            (json!("not-a-number"), None),
            (json!(""), None),
            (json!(true), None),
            (json!([1, 2]), None),
        ] {
            let map = map(value);
            assert_eq!(get_u64(&map, "key"), expected, "{map:?}");
            assert_eq!(
                get_u32(&map, "key"),
                expected.and_then(|v| u32::try_from(v).ok()),
                "{map:?}"
            );
        }
        assert_eq!(get_u64(&Addressing::new(), "key"), None);
        assert_eq!(get_u32(&Addressing::new(), "key"), None);
    }

    #[test]
    fn numbers_above_u32_are_rejected_as_numbers_and_as_text() {
        let above = u64::from(u32::MAX) + 6;
        assert_eq!(get_u64(&map(json!(above)), "key"), Some(above));
        assert_eq!(get_u64(&map(json!(above.to_string())), "key"), Some(above));
        assert_eq!(get_u32(&map(json!(u32::MAX)), "key"), Some(u32::MAX));
        for value in [json!(above), json!(above.to_string())] {
            assert_eq!(get_u32(&map(value), "key"), None);
        }
    }
}
