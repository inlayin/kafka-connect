use serde_json::Value;

use crate::models::SendTemplate;

/// A send template validated once and ready to be rendered for every vehicle.
#[derive(Clone, Debug)]
pub struct PreparedTemplate {
    pub name: String,
    raw: String,
    /// Parsed copy for templates without runtime placeholders. Cloning this is
    /// cheaper than re-parsing a 28k-signal payload for every delivery.
    base: Option<Value>,
}

pub fn has_placeholders(raw: &str) -> bool {
    raw.contains("{{vehicle}}")
        || raw.contains("{{vehicle5}}")
        || raw.contains("{{partition}}")
        || raw.contains("{{now_ms}}")
}

/// Replace runtime placeholders. Text replacement is deliberately performed
/// before JSON parsing so placeholders can also be used as numeric values.
pub fn apply_placeholders(raw: &str, vehicle: u32, partition: i32, now_ms: i64) -> String {
    raw.replace("{{vehicle5}}", &format!("{vehicle:05}"))
        .replace("{{vehicle}}", &vehicle.to_string())
        .replace("{{partition}}", &partition.to_string())
        .replace("{{now_ms}}", &now_ms.to_string())
}

impl PreparedTemplate {
    pub fn prepare(template: &SendTemplate, index: usize) -> Result<Self, String> {
        let name = if template.name.trim().is_empty() {
            format!("报文 {}", index + 1)
        } else {
            template.name.trim().to_string()
        };

        if template.content.trim().is_empty() {
            return Err(format!("模板「{name}」的内容为空"));
        }

        let base = if has_placeholders(&template.content) {
            // Validate with probe values; real values are substituted per send.
            let probe = apply_placeholders(&template.content, 1, 0, 0);
            serde_json::from_str::<Value>(&probe)
                .map_err(|error| format!("模板「{name}」不是有效的 JSON：{error}"))?;
            None
        } else {
            Some(
                serde_json::from_str::<Value>(&template.content)
                    .map_err(|error| format!("模板「{name}」不是有效的 JSON：{error}"))?,
            )
        };

        Ok(Self {
            name,
            raw: template.content.clone(),
            base,
        })
    }

    pub fn render(
        &self,
        vehicle: u32,
        partition: i32,
        now_ms: i64,
        refresh_time: bool,
        auto_train_id: bool,
    ) -> Result<String, String> {
        let mut value = match &self.base {
            Some(base) => base.clone(),
            None => {
                let substituted = apply_placeholders(&self.raw, vehicle, partition, now_ms);
                serde_json::from_str::<Value>(&substituted)
                    .map_err(|error| format!("渲染模板「{}」失败：{error}", self.name))?
            }
        };

        if let Some(object) = value.as_object_mut() {
            if auto_train_id && object.contains_key("train_id") {
                object.insert(
                    "train_id".to_string(),
                    Value::String(format!("{vehicle:05}")),
                );
            }
            if refresh_time {
                if object.contains_key("packKey") {
                    object.insert(
                        "packKey".to_string(),
                        Value::String(now_ms.to_string()),
                    );
                }
                if object.contains_key("time") {
                    object.insert("time".to_string(), Value::Number(now_ms.into()));
                }
            }
        }

        serde_json::to_string(&value)
            .map_err(|error| format!("序列化模板「{}」失败：{error}", self.name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SAMPLE: &str = include_str!("../../samples/kafka-message.sample.json");

    fn prepare(content: &str) -> PreparedTemplate {
        PreparedTemplate::prepare(
            &SendTemplate {
                name: "测试报文".into(),
                content: content.to_string(),
            },
            0,
        )
        .unwrap()
    }

    #[test]
    fn sample_payload_is_valid_and_keeps_all_signals() {
        let template = PreparedTemplate::prepare(
            &SendTemplate {
                name: "示例".into(),
                content: SAMPLE.to_string(),
            },
            0,
        )
        .unwrap();
        let rendered = template
            .render(42, 41, 1_800_000_000_000, true, true)
            .unwrap();
        let value: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(value["signals"].as_object().unwrap().len(), 27_950);
        assert_eq!(value["train_id"], "00042");
        assert_eq!(value["packKey"], "1800000000000");
        assert_eq!(value["time"], 1_800_000_000_000_i64);
        assert_eq!(value["p_id"], "A8S");
        assert_eq!(value["signals"]["30000306180"], "17000");
    }

    #[test]
    fn placeholders_are_replaced_for_string_and_numeric_fields() {
        let template = prepare(
            r#"{"train_id":"{{vehicle5}}","vehicle":{{vehicle}},"partition":{{partition}},"packKey":"{{now_ms}}","time":{{now_ms}},"signals":{"1":"{{vehicle}}"}}"#,
        );
        let rendered = template.render(42, 41, 1_700_000_000_123, false, false).unwrap();
        let value: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(value["train_id"], "00042");
        assert_eq!(value["vehicle"], 42);
        assert_eq!(value["partition"], 41);
        assert_eq!(value["packKey"], "1700000000123");
        assert_eq!(value["time"], 1_700_000_000_123_i64);
        assert_eq!(value["signals"]["1"], "42");
    }

    #[test]
    fn auto_flags_only_touch_existing_top_level_fields() {
        let template = prepare(r#"{"train_id":"old","packKey":"1","time":1,"other":"keep"}"#);
        let rendered = template.render(7, 6, 1234, true, true).unwrap();
        let value: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(value["train_id"], "00007");
        assert_eq!(value["packKey"], "1234");
        assert_eq!(value["time"], 1234);
        assert_eq!(value["other"], "keep");

        let template = prepare(r#"{"other":"keep"}"#);
        let rendered = template.render(7, 6, 1234, true, true).unwrap();
        let value: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(value, json!({"other": "keep"}));
    }

    #[test]
    fn flags_can_be_disabled() {
        let template = prepare(r#"{"train_id":"old","packKey":"1","time":1}"#);
        let rendered = template.render(7, 6, 1234, false, false).unwrap();
        let value: Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(value["train_id"], "old");
        assert_eq!(value["packKey"], "1");
        assert_eq!(value["time"], 1);
    }

    #[test]
    fn invalid_json_is_rejected_with_template_name() {
        let error = PreparedTemplate::prepare(
            &SendTemplate {
                name: "坏报文".into(),
                content: "{invalid".into(),
            },
            0,
        )
        .unwrap_err();
        assert!(error.contains("坏报文"));
        assert!(error.contains("JSON"));
    }

    #[test]
    fn empty_content_is_rejected() {
        let error = PreparedTemplate::prepare(
            &SendTemplate {
                name: "空报文".into(),
                content: "   ".into(),
            },
            0,
        )
        .unwrap_err();
        assert!(error.contains("内容为空"));
    }
}
