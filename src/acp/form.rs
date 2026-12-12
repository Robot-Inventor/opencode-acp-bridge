use std::collections::BTreeMap;

use agent_client_protocol::v1::schema::{
    BooleanPropertySchema, ElicitationContentValue, ElicitationPropertySchema, ElicitationSchema,
    EnumOption, IntegerPropertySchema, MultiSelectPropertySchema, NumberPropertySchema,
    StringFormat, StringPropertySchema,
};
use serde_json::{Map, Value};

use crate::dto::{FormField, FormFieldBase, FormInfo, FormOption};

const ELICITED_KINDS: &[&str] = &["question", "websearch.provider"];

fn looks_credential(haystack: &str) -> bool {
    let haystack = haystack.to_ascii_lowercase();
    [
        "password",
        "passphrase",
        "secret",
        "token",
        "apikey",
        "api-key",
        "api_key",
        "credential",
        "privatekey",
        "private-key",
        "private_key",
    ]
    .iter()
    .any(|pattern| haystack.contains(pattern))
}

impl FormField {
    fn base(&self) -> &FormFieldBase {
        match self {
            FormField::String(f) => &f.base,
            FormField::Number(f) => &f.base,
            FormField::Integer(f) => &f.base,
            FormField::Boolean(f) => &f.base,
            FormField::Multiselect(f) => &f.base,
            FormField::External(f) => &f.base,
        }
    }

    fn key(&self) -> &str {
        &self.base().key
    }

    fn title(&self) -> Option<&str> {
        self.base().title.as_deref()
    }

    fn required(&self) -> bool {
        !matches!(self, FormField::External(_)) && self.base().required.unwrap_or(false)
    }

    fn hidden(&self) -> bool {
        !matches!(self, FormField::External(_)) && self.base().hidden.unwrap_or(false)
    }

    fn custom(&self) -> bool {
        match self {
            FormField::String(f) => f.options.is_some() && f.custom.unwrap_or(false),
            FormField::Multiselect(f) => f.custom.unwrap_or(false),
            _ => false,
        }
    }

    fn default(&self) -> Option<Value> {
        match self {
            FormField::String(f) => f.default.clone().map(Value::String),
            FormField::Number(f) => f.default.map(Value::from),
            FormField::Integer(f) => f.default.map(Value::from),
            FormField::Boolean(f) => f.default.map(Value::from),
            FormField::Multiselect(f) => f.default.clone().map(Value::from),
            FormField::External(_) => None,
        }
    }
}

fn custom_key(field: &FormField) -> String {
    format!("{}_custom", field.key())
}

fn text_property(field: &FormField) -> StringPropertySchema {
    let FormField::String(f) = field else {
        return StringPropertySchema::new();
    };
    let length = |n: u64| n.min(u32::MAX as u64) as u32;
    let mut min = f.min_length.map(length);
    if field.required() {
        min = Some(min.unwrap_or(0).max(1));
    }
    StringPropertySchema::new()
        .format(f.format.as_deref().and_then(to_string_format))
        .min_length(min)
        .max_length(f.max_length.map(length))
        .pattern(f.pattern.clone())
}

fn to_string_format(format: &str) -> Option<StringFormat> {
    match format {
        "email" => Some(StringFormat::Email),
        "uri" => Some(StringFormat::Uri),
        "date" => Some(StringFormat::Date),
        "date-time" => Some(StringFormat::DateTime),
        _ => None,
    }
}

pub fn requested_schema(form: &FormInfo, form_elicitation: bool) -> Option<ElicitationSchema> {
    if !form_elicitation {
        return None;
    }
    let kind = form
        .metadata
        .as_ref()
        .and_then(|m| m.get("kind"))
        .and_then(Value::as_str)?;
    if !ELICITED_KINDS.contains(&kind) {
        return None;
    }
    let mut schema = ElicitationSchema::new();
    for field in &form.fields {
        let base = field.base();
        if matches!(field, FormField::External(_))
            || looks_credential(field.key())
            || field.title().is_some_and(looks_credential)
            || base.when.as_ref().is_some_and(|w| !w.is_empty())
        {
            return None;
        }
        if field.hidden() {
            if field.required() {
                field.default()?;
            }
            continue;
        }
        if !representable(field, &form.fields) {
            return None;
        }
        for (key, property) in properties(field) {
            schema = schema.property(key, property, field.required());
        }
    }
    Some(schema)
}

fn representable(field: &FormField, fields: &[FormField]) -> bool {
    let (options, defaults): (&[FormOption], &[String]) = match field {
        FormField::String(f) => {
            let Some(options) = &f.options else {
                return true;
            };
            (options, f.default.as_slice())
        }
        FormField::Multiselect(f) => {
            if field.custom() && (f.min_items.is_some() || f.max_items.is_some()) {
                return false;
            }
            (&f.options, f.default.as_deref().unwrap_or_default())
        }
        _ => return true,
    };
    if field.custom() {
        let key = custom_key(field);
        if field.required() || fields.iter().any(|f| f.key() == key) {
            return false;
        }
    }
    defaults
        .iter()
        .all(|d| options.iter().any(|o| o.value == *d))
}

fn single_prop(
    field: &FormField,
    prop: ElicitationPropertySchema,
) -> Vec<(String, ElicitationPropertySchema)> {
    vec![(field.key().to_owned(), prop)]
}

fn select_props(
    field: &FormField,
    select: ElicitationPropertySchema,
    other_label: &str,
) -> Vec<(String, ElicitationPropertySchema)> {
    let mut props = vec![(field.key().to_owned(), select)];
    if field.custom() {
        let title = field.title().unwrap_or(field.key());
        let other = text_property(field)
            .title(format!("{title} (other)"))
            .description(other_label);
        props.push((custom_key(field), other.into()));
    }
    props
}

fn properties(field: &FormField) -> Vec<(String, ElicitationPropertySchema)> {
    let title = field.base().title.clone();
    let description = field.base().description.clone();
    match field {
        FormField::String(f) => {
            let property = match &f.options {
                Some(options) => StringPropertySchema::new()
                    .one_of(options.iter().map(enum_option).collect::<Vec<_>>()),
                None => text_property(field),
            }
            .title(title)
            .description(description)
            .default_value(f.default.clone());
            select_props(field, property.into(), "Type your own answer")
        }
        FormField::Multiselect(f) => {
            // Official: a required multiselect needs at least one item.
            let min_items = if field.required() {
                Some(f.min_items.unwrap_or(0).max(1))
            } else {
                f.min_items
            };
            let select = MultiSelectPropertySchema::titled(
                f.options
                    .iter()
                    .map(enum_option)
                    .collect::<Vec<EnumOption>>(),
            )
            .title(title)
            .description(description)
            .min_items(min_items)
            .max_items(f.max_items)
            .default_value(f.default.clone());
            select_props(field, select.into(), "Add your own answer")
        }
        FormField::Number(f) => {
            let prop = NumberPropertySchema::new()
                .title(title)
                .description(description)
                .minimum(f.minimum)
                .maximum(f.maximum)
                .default_value(f.default);
            single_prop(field, prop.into())
        }
        FormField::Integer(f) => {
            let prop = IntegerPropertySchema::new()
                .title(title)
                .description(description)
                .minimum(f.minimum)
                .maximum(f.maximum)
                .default_value(f.default);
            single_prop(field, prop.into())
        }
        FormField::Boolean(f) => {
            let prop = BooleanPropertySchema::new()
                .title(title)
                .description(description)
                .default_value(f.default);
            single_prop(field, prop.into())
        }
        FormField::External(_) => Vec::new(),
    }
}

fn enum_option(option: &FormOption) -> EnumOption {
    EnumOption::new(option.value.clone(), option.label.clone())
        .description(option.description.clone())
}

pub fn answer(
    form: &FormInfo,
    content: &BTreeMap<String, ElicitationContentValue>,
) -> Option<Map<String, Value>> {
    let mut out = Map::new();
    for field in &form.fields {
        if let Some(value) = field_answer(field, content) {
            out.insert(field.key().to_string(), value);
        }
    }
    Some(out)
}

fn field_answer(
    field: &FormField,
    content: &BTreeMap<String, ElicitationContentValue>,
) -> Option<Value> {
    if field.hidden() {
        return field.default();
    }
    let value = content.get(field.key()).map(|v| serde_json::json!(v));
    if field.custom()
        && let Some(ElicitationContentValue::String(custom)) = content.get(&custom_key(field))
        && !custom.trim().is_empty()
    {
        let text = Value::from(custom.trim());
        if matches!(field, FormField::String(_)) {
            return Some(text);
        }
        let mut items = match value {
            Some(Value::Array(items)) => items,
            _ => Vec::new(),
        };
        items.push(text);
        return Some(Value::Array(items));
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn question(fields: serde_json::Value) -> FormInfo {
        serde_json::from_value(json!({
            "id": "frm_test",
            "sessionID": "ses_test",
            "title": "Questions",
            "metadata": { "kind": "question", "tool": { "messageID": "msg_1", "id": "call_q" } },
            "fields": fields,
        }))
        .expect("question form parses")
    }

    fn one_field(field: serde_json::Value) -> FormInfo {
        question(json!([field]))
    }

    fn schema_json(form: &FormInfo) -> Value {
        serde_json::to_value(requested_schema(form, true).expect("representable form")).unwrap()
    }

    fn canonical_form() -> FormInfo {
        question(json!([
            {
                "key": "q0",
                "title": "Pick an option",
                "description": "Which one do you prefer?",
                "type": "string",
                "options": [
                    { "value": "fast", "label": "Fast", "description": "Quick path" },
                    { "value": "safe", "label": "Safe" },
                ],
                "custom": true,
            },
            {
                "key": "q1",
                "title": "Pick many",
                "type": "multiselect",
                "options": [
                    { "value": "x", "label": "X" },
                    { "value": "y", "label": "Y" },
                ],
                "custom": true,
            },
        ]))
    }

    #[test]
    fn canonical_question_form_translates_like_the_official_adapter() {
        let schema = schema_json(&canonical_form());
        assert_eq!(schema["type"], "object");
        let props = schema["properties"].as_object().expect("properties");
        let keys: Vec<&str> = props.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["q0", "q0_custom", "q1", "q1_custom"]);
        assert!(schema.get("required").is_none(), "nothing is required");

        let q0 = &props["q0"];
        assert_eq!(q0["type"], "string");
        assert_eq!(q0["title"], "Pick an option");
        assert_eq!(q0["description"], "Which one do you prefer?");
        let one_of = q0["oneOf"].as_array().expect("oneOf");
        assert_eq!(one_of.len(), 2);
        assert_eq!(one_of[0]["const"], "fast");
        assert_eq!(one_of[0]["title"], "Fast");
        assert_eq!(one_of[0]["description"], "Quick path");
        assert_eq!(one_of[1]["const"], "safe");
        assert_eq!(one_of[1]["title"], "Safe");
        assert!(one_of[1].get("description").is_none());

        let custom = &props["q0_custom"];
        assert_eq!(custom["type"], "string");
        assert_eq!(custom["title"], "Pick an option (other)");
        assert_eq!(custom["description"], "Type your own answer");

        let q1 = &props["q1"];
        assert_eq!(q1["type"], "array");
        assert_eq!(q1["title"], "Pick many");
        assert_eq!(q1["items"]["anyOf"][0]["const"], "x");
        assert_eq!(q1["items"]["anyOf"][1]["title"], "Y");
        let custom = &props["q1_custom"];
        assert_eq!(custom["title"], "Pick many (other)");
        assert_eq!(custom["description"], "Add your own answer");
    }

    #[test]
    fn plain_string_field_translates_with_contraints_and_default() {
        let form = one_field(json!({
            "key": "q0",
            "title": "Email",
            "type": "string",
            "format": "email",
            "minLength": 2,
            "required": true,
            "default": "a@b.c",
        }));
        let schema = schema_json(&form);
        let q0 = &schema["properties"]["q0"];
        assert_eq!(q0["type"], "string");
        assert_eq!(q0["format"], "email");
        assert_eq!(q0["minLength"], 2);
        assert_eq!(q0["default"], "a@b.c");
        assert_eq!(schema["required"], json!(["q0"]));
    }

    #[test]
    fn required_string_without_min_length_lifts_to_one() {
        let form = one_field(json!({
            "key": "q0",
            "type": "string",
            "required": true,
        }));
        let schema = schema_json(&form);
        let q0 = &schema["properties"]["q0"];
        assert_eq!(q0["minLength"], 1);
        assert_eq!(schema["required"], json!(["q0"]));
    }

    #[test]
    fn required_multiselect_lifts_min_items_to_one() {
        let form = one_field(json!({
            "key": "q0",
            "type": "multiselect",
            "required": true,
            "options": [{ "value": "a", "label": "A" }],
        }));
        let schema = schema_json(&form);
        assert_eq!(schema["properties"]["q0"]["minItems"], 1);
        assert_eq!(schema["required"], json!(["q0"]));
    }

    #[test]
    fn number_integer_boolean_fields_translate_verbatim() {
        let form = question(json!([
            { "key": "q0", "title": "n", "type": "number", "minimum": 0.5, "maximum": 9.5, "default": 1.5 },
            { "key": "q1", "title": "i", "type": "integer", "minimum": 1, "maximum": 3, "default": 2 },
            { "key": "q2", "title": "b", "type": "boolean", "default": true },
        ]));
        let schema = schema_json(&form);
        let p = &schema["properties"];
        assert_eq!(p["q0"]["type"], "number");
        assert_eq!(p["q0"]["minimum"], 0.5);
        assert_eq!(p["q0"]["maximum"], 9.5);
        assert_eq!(p["q0"]["default"], 1.5);
        assert_eq!(p["q1"]["type"], "integer");
        assert_eq!(p["q1"]["minimum"], 1);
        assert_eq!(p["q1"]["default"], 2);
        assert_eq!(p["q2"]["type"], "boolean");
        assert_eq!(p["q2"]["default"], true);
    }

    #[test]
    fn credential_keys_and_titles_are_rejected() {
        for bad in [
            json!({ "key": "api_key", "type": "string" }),
            json!({ "key": "password", "type": "string" }),
            json!({ "key": "q0", "title": "Private-Key", "type": "string" }),
            json!({ "key": "my credential 2", "type": "string" }),
            json!({ "key": "TOKEN", "type": "string" }),
            json!({ "key": "q0", "title": "passphrase", "type": "string" }),
        ] {
            let form = one_field(bad.clone());
            assert!(
                requested_schema(&form, true).is_none(),
                "credential-looking field must be rejected: {bad}"
            );
        }
    }

    #[test]
    fn credential_check_matches_the_official_regex_exactly() {
        for ok in [
            json!({ "key": "api key", "type": "string" }),
            json!({ "key": "q0", "title": "API key", "type": "string" }),
            json!({ "key": "q0", "title": "private key", "type": "string" }),
        ] {
            let form = one_field(ok.clone());
            assert!(
                requested_schema(&form, true).is_some(),
                "spaced credential spelling must elicit: {ok}"
            );
        }
        for bad in [
            "password",
            "passphrase",
            "secret",
            "token",
            "apikey",
            "api-key",
            "api_key",
            "credential",
            "privatekey",
            "private-key",
            "private_key",
        ] {
            let form = one_field(json!({ "key": bad, "type": "string" }));
            assert!(
                requested_schema(&form, true).is_none(),
                "credential literal `{bad}` must be rejected"
            );
            let form = one_field(json!({ "key": "q0", "title": bad, "type": "string" }));
            assert!(
                requested_schema(&form, true).is_none(),
                "credential title literal `{bad}` must be rejected"
            );
        }
    }

    #[test]
    fn empty_options_array_still_counts_as_having_options() {
        let form =
            one_field(json!({ "key": "q0", "type": "string", "options": [], "custom": true }));
        let schema = schema_json(&form);
        let props = schema["properties"].as_object().expect("properties");
        let keys: Vec<&str> = props.keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            vec!["q0", "q0_custom"],
            "two properties incl. the companion"
        );
        assert_eq!(
            props["q0"]["oneOf"].as_array().map(|a| a.len()),
            Some(0),
            "empty oneOf"
        );
        assert_eq!(props["q0_custom"]["type"], "string");
        let form =
            one_field(json!({ "key": "q0", "type": "string", "options": [], "default": "x" }));
        assert!(requested_schema(&form, true).is_none());
        let form =
            one_field(json!({ "key": "q0", "type": "multiselect", "options": [], "custom": true }));
        let schema = schema_json(&form);
        let props = schema["properties"].as_object().expect("properties");
        let keys: Vec<&str> = props.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["q0", "q0_custom"]);
    }

    #[test]
    fn optioned_string_select_carries_no_text_constraints() {
        let form = one_field(json!({
            "key": "q0",
            "title": "Pick",
            "type": "string",
            "format": "uri",
            "pattern": "^a",
            "minLength": 2,
            "required": true,
            "options": [{ "value": "a", "label": "A" }],
        }));
        let schema = schema_json(&form);
        let q0 = &schema["properties"]["q0"];
        assert_eq!(q0["type"], "string");
        assert!(q0.get("minLength").is_none(), "select carries no minLength");
        assert!(q0.get("format").is_none(), "select carries no format");
        assert!(q0.get("pattern").is_none(), "select carries no pattern");
        assert_eq!(q0["oneOf"][0]["const"], "a");
        assert_eq!(schema["required"], json!(["q0"]));

        let form = one_field(json!({
            "key": "q1",
            "title": "Pick",
            "type": "string",
            "format": "uri",
            "pattern": "^a",
            "minLength": 2,
            "custom": true,
            "options": [{ "value": "a", "label": "A" }],
        }));
        let schema = schema_json(&form);
        assert!(schema["properties"]["q1"].get("minLength").is_none());
        assert!(schema["properties"]["q1"].get("format").is_none());
        let custom = &schema["properties"]["q1_custom"];
        assert_eq!(custom["format"], "uri");
        assert_eq!(custom["pattern"], "^a");
        assert_eq!(custom["minLength"], 2);
    }

    #[test]
    fn external_when_unknown_kind_and_hidden_required_are_rejected() {
        let form = question(json!([{ "key": "q0", "type": "external", "url": "https://x" }]));
        assert!(requested_schema(&form, true).is_none());
        let form = one_field(json!({
            "key": "q0", "type": "string",
            "options": [{ "value": "a", "label": "A" }],
            "when": [{ "key": "q1", "op": "eq", "value": "x" }],
        }));
        assert!(requested_schema(&form, true).is_none());
        let form =
            one_field(json!({ "key": "q0", "type": "string", "hidden": true, "required": true }));
        assert!(requested_schema(&form, true).is_none());
        let form = one_field(json!({
            "key": "q0", "type": "string", "hidden": true, "required": true, "default": "v"
        }));
        let schema = schema_json(&form);
        assert!(
            schema.get("required").is_none(),
            "hidden fields do not surface"
        );
        assert!(schema["properties"].as_object().unwrap().is_empty());
    }

    #[test]
    fn unknown_kind_and_missing_capability_are_rejected() {
        let form = one_field(json!({ "key": "q0", "type": "string" }));
        assert!(requested_schema(&form, false).is_none());
        let mut other = form.clone();
        other.metadata = Some(
            json!({ "kind": "auth", "tool": { "id": "t" } })
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(requested_schema(&other, true).is_none());
        let mut no_meta = form.clone();
        no_meta.metadata = None;
        assert!(requested_schema(&no_meta, true).is_none());
        let mut web = form.clone();
        web.metadata = Some(
            json!({ "kind": "websearch.provider" })
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(requested_schema(&web, true).is_some());
    }

    #[test]
    fn default_outside_options_is_rejected() {
        let form = one_field(json!({
            "key": "q0", "type": "string",
            "options": [{ "value": "a", "label": "A" }],
            "default": "b",
        }));
        assert!(requested_schema(&form, true).is_none());
        let form = one_field(json!({
            "key": "q0", "type": "multiselect",
            "options": [{ "value": "a", "label": "A" }],
            "default": ["a", "b"],
        }));
        assert!(requested_schema(&form, true).is_none());
    }

    #[test]
    fn custom_with_required_or_bounds_or_key_clash_is_rejected() {
        let form = one_field(json!({
            "key": "q0", "type": "string", "custom": true, "required": true,
            "options": [{ "value": "a", "label": "A" }],
        }));
        assert!(requested_schema(&form, true).is_none());
        let form = one_field(json!({
            "key": "q0", "type": "multiselect", "custom": true, "minItems": 1,
            "options": [{ "value": "a", "label": "A" }],
        }));
        assert!(requested_schema(&form, true).is_none());
        let form = question(json!([
            { "key": "q0_custom", "type": "string" },
            { "key": "q0", "type": "string", "custom": true, "options": [{ "value": "a", "label": "A" }] },
        ]));
        assert!(requested_schema(&form, true).is_none());
    }

    #[test]
    fn hidden_field_answers_with_its_default() {
        let form = question(json!([
            { "key": "q0", "type": "string", "hidden": true, "default": "answer" },
            { "key": "q1", "type": "string" },
        ]));
        let content = BTreeMap::from([(
            "q1".to_string(),
            ElicitationContentValue::String("hi".into()),
        )]);
        let answer = answer(&form, &content).expect("accepted content maps");
        assert_eq!(
            answer.get("q0"),
            Some(&json!("answer")),
            "hidden default fills in"
        );
        assert_eq!(answer.get("q1"), Some(&json!("hi")));
    }

    #[test]
    fn custom_free_text_overrides_string_and_appends_to_multiselect() {
        let form = canonical_form();
        let content = BTreeMap::from([
            (
                "q0".to_string(),
                ElicitationContentValue::String("fast".into()),
            ),
            (
                "q0_custom".to_string(),
                ElicitationContentValue::String("   ".into()),
            ),
            (
                "q1".to_string(),
                ElicitationContentValue::StringArray(vec!["x".into()]),
            ),
            (
                "q1_custom".to_string(),
                ElicitationContentValue::String("z".into()),
            ),
        ]);
        let answer0 = answer(&form, &content).expect("accepted content maps");
        assert_eq!(answer0.get("q0"), Some(&json!("fast")));
        assert_eq!(answer0.get("q1"), Some(&json!(["x", "z"])));
        let content = BTreeMap::from([
            (
                "q0".to_string(),
                ElicitationContentValue::String("fast".into()),
            ),
            (
                "q0_custom".to_string(),
                ElicitationContentValue::String("custom".into()),
            ),
        ]);
        let answers = answer(&form, &content).expect("accepted content maps");
        assert_eq!(answers.get("q0"), Some(&json!("custom")));
        let content = BTreeMap::from([(
            "q1_custom".to_string(),
            ElicitationContentValue::String("z".into()),
        )]);
        let answers0 = answer(&form, &content).expect("accepted content maps");
        assert_eq!(answers0.get("q1"), Some(&json!(["z"])));
    }

    #[test]
    fn absent_keys_are_skipped_and_number_booleans_pass_through() {
        let form = question(json!([
            { "key": "q0", "type": "number" },
            { "key": "q1", "type": "boolean" },
            { "key": "q2", "type": "string" },
        ]));
        let content = BTreeMap::from([
            ("q1".to_string(), ElicitationContentValue::Boolean(true)),
            ("q2".to_string(), ElicitationContentValue::Integer(4)),
        ]);
        let answer = answer(&form, &content).expect("accepted content maps");
        assert_eq!(answer.len(), 2);
        assert_eq!(answer.get("q1"), Some(&json!(true)));
        assert_eq!(answer.get("q2"), Some(&json!(4)));
        assert!(!answer.contains_key("q0"));
    }
}
