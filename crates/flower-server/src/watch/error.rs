//! The same problem envelope is returned before an HTTP watch opens and after
//! an SSE watch ends. Keep the rendered application details intact on both paths.
use flower_protocol::Problem;
use flower_sdk::Value;
use serde::Serialize;
use serde_json::value::RawValue;

pub(crate) const HTTP_LIMIT: usize = 2 * 1024 * 1024;
pub(crate) const SSE_LIMIT: usize = 16 * 1024 * 1024 - b"event: error\ndata: \n".len();

/// Already complete, including the problem extension and protocol body bound.
#[derive(Clone, Copy)]
pub(crate) struct EncodedProblem;

pub(super) fn details(value: &Value, limit: usize) -> Option<String> {
    let mut rendered = String::new();
    value
        .write_canonical_json(&mut |part| {
            // The envelope includes the same details at its root and in the problem.
            if part.len() > (limit / 2).saturating_sub(rendered.len()) {
                return Err(flower_sdk::fail(
                    "overflow",
                    "watch error details exceed the body limit",
                ));
            }
            rendered.push_str(part);
            Ok(())
        })
        .ok()?;
    Some(rendered)
}

#[derive(Serialize)]
struct WithDetails<'a> {
    #[serde(flatten)]
    fields: Problem,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<&'a RawValue>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    ok: bool,
    code: &'a str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<&'a RawValue>,
    problem: WithDetails<'a>,
}

/// Only truncate metadata when the code/message themselves cannot fit.
/// Each appears twice, and JSON escapes must fit within the byte budget.
fn prefix<'a>(text: &'a str, budget: &mut usize) -> &'a str {
    for (index, c) in text.char_indices() {
        let cost = match c {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            '\0'..='\u{1f}' => 6,
            _ => c.len_utf8(),
        };
        if cost > *budget {
            return &text[..index];
        }
        *budget -= cost;
    }
    text
}

pub(super) fn metadata<'a>(code: &'a str, message: &'a str, limit: usize) -> (&'a str, &'a str) {
    // All fixed metadata, including the two occurrences of the keys and the
    // problem's status, origin, execution and retryability, fits in 256 bytes.
    let mut budget = limit.saturating_sub(256) / 2;
    if code.len().saturating_add(message.len()) <= budget / 6 {
        (code, message)
    } else {
        (prefix(code, &mut budget), prefix(message, &mut budget))
    }
}

pub(crate) fn body(
    status: u16,
    code: &str,
    message: &str,
    details: Option<&str>,
    limit: usize,
) -> String {
    with_origin(status, code, message, details, limit, None)
}

pub(crate) fn with_origin(
    status: u16,
    code: &str,
    message: &str,
    details: Option<&str>,
    limit: usize,
    origin: Option<flower_protocol::Origin>,
) -> String {
    let (code, message) = metadata(code, message, limit);
    let metadata = serde_json::json!({"ok":false, "code":code, "message":message});
    let mut problem = Problem::from_body(
        status,
        &serde_json::to_vec(&metadata).expect("metadata serializes"),
        None,
    );
    if let Some(origin) = origin {
        problem.origin = origin;
        problem.execution = match origin {
            flower_protocol::Origin::Application => flower_protocol::Execution::Decided,
            flower_protocol::Origin::Authorization
            | flower_protocol::Origin::Admission
            | flower_protocol::Origin::Protocol => flower_protocol::Execution::NotStarted,
            flower_protocol::Origin::Host => flower_protocol::Execution::Unknown,
        };
        if origin == flower_protocol::Origin::Application {
            problem.retryable = false;
        }
    }
    let mut body = ErrorBody {
        ok: false,
        code,
        message,
        details: None,
        problem: WithDetails {
            fields: problem,
            details: None,
        },
    };
    let bare = serde_json::to_string(&body).expect("watch error serializes");
    if let Some(raw) = details
        && raw.len().saturating_add(br#","details":"#.len()) <= limit.saturating_sub(bare.len()) / 2
        && let Ok(raw) = serde_json::from_str::<&RawValue>(raw)
    {
        body.details = Some(raw);
        body.problem.details = Some(raw);
        return serde_json::to_string(&body).expect("watch error serializes");
    }
    bare
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_protocol::{Execution, Origin};

    #[test]
    fn both_copies_of_details_must_fit_the_complete_refusal() {
        let failure = |details, limit| body(403, "ACCESS_DENIED", "access revoked", details, limit);
        let example = r#"{"detail":[-0,1.9999999999999998],"padding":""}"#;
        let example_size = failure(Some(example), HTTP_LIMIT).len();
        let padding = "x".repeat((HTTP_LIMIT - example_size) / 2);
        let raw = example.replace(r#""padding":"""#, &format!(r#""padding":"{padding}""#));
        let complete = failure(Some(&raw), HTTP_LIMIT);
        assert!(HTTP_LIMIT - complete.len() <= 1);
        assert_eq!(complete.matches(&raw).count(), 2);
        assert_eq!(failure(Some(&raw), complete.len()), complete);
        let bare = failure(Some(&raw), complete.len() - 1);
        assert_eq!(bare, failure(None, HTTP_LIMIT));
        let parsed: serde_json::Value = serde_json::from_str(&bare).unwrap();
        let problem: Problem = serde_json::from_value(parsed["problem"].clone()).unwrap();
        assert_eq!(problem.code, "ACCESS_DENIED");
        assert_eq!(problem.message, "access revoked");
        assert_eq!(problem.origin, Origin::Authorization);
        assert_eq!(problem.execution, Execution::NotStarted);
        assert_eq!(problem.status, 403);
        assert!(problem.details.is_none());
        assert!(parsed.get("details").is_none());
    }

    #[test]
    fn oversized_error_details_and_message_stay_bounded() {
        let too_big = Value::String("x".repeat(HTTP_LIMIT / 2));
        assert!(details(&too_big, HTTP_LIMIT).is_none());
        let escaped = "\u{1}\n🪻".repeat(HTTP_LIMIT / 4);
        let refusal = body(403, "ACCESS_DENIED", &escaped, None, HTTP_LIMIT);
        assert!(refusal.len() <= HTTP_LIMIT);
        let value: serde_json::Value = serde_json::from_str(&refusal).unwrap();
        assert_eq!(value["code"], "ACCESS_DENIED");
        assert_eq!(value["problem"]["message"], value["message"]);
        assert!(escaped.starts_with(value["message"].as_str().unwrap()));
    }
}
