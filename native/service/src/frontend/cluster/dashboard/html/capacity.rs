//! Render logical capacity without turning missing observations into zeroes.
use super::MAX_GROUPS;
use serde_json::Value;
use std::fmt::Write;

pub(super) fn table(out: &mut String, page: &Value) {
    if page["complete"].as_bool() != Some(true) {
        out.push_str("<aside class=\"observation partial\"><strong>Partial observation</strong><p>See each owner’s status for missing samples.</p></aside>");
    }
    out.push_str("<p class=note>Owners are sampled independently. Quota headroom is the smallest remaining quota among writable owners when all three answer. Available disk space and future write admission can differ.</p>");
    for (group, observation) in page["groups"]
        .as_array()
        .into_iter()
        .flatten()
        .take(MAX_GROUPS)
        .enumerate()
    {
        let headroom = &observation["quota_headroom"];
        let _ = write!(out, "<section><h2>Shard {group}</h2>");
        if headroom.is_null() {
            out.push_str("<p>Group quota headroom is unknown.</p>");
        } else {
            let _ = write!(
                out,
                "<p>Group quota headroom: {} bytes, {} objects, {} parts.</p>",
                number(&headroom["bytes"]),
                number(&headroom["objects"]),
                number(&headroom["parts"]),
            );
        }
        let _ = write!(
            out,
            "<div class=table-scroll role=region tabindex=\"0\" aria-label=\"Shard {group} capacity\"><table><thead><tr><th scope=col>Owner</th><th scope=col>Status</th><th scope=col class=number>Bytes used / limit</th><th scope=col class=number>Objects used / limit</th><th scope=col class=number>Parts used / limit</th></tr></thead><tbody>"
        );
        for (slot, owner) in observation["owners"]
            .as_array()
            .into_iter()
            .flatten()
            .take(3)
            .enumerate()
        {
            let status = match owner["status"].as_str() {
                Some("ok") if owner["capacity"]["segment_writable"] == false => "Write fenced",
                Some("ok") => "Answered",
                Some("busy") => "Busy",
                Some("timeout") => "Timed out",
                Some("identity_mismatch") => "Identity mismatch",
                Some("unsupported") => "Capacity unavailable on this owner",
                Some("invalid_response") => "Invalid sample",
                Some("transport_error") | Some("rpc_error") => "Probe failed",
                _ => "Unknown",
            };
            let _ = write!(out, "<tr><th scope=row>Owner {slot}</th><td>{status}</td>");
            for field in ["bytes", "objects", "parts"] {
                let quota = &owner["capacity"][field];
                if quota.is_null() {
                    out.push_str("<td class=number>Unknown</td>");
                } else {
                    let _ = write!(
                        out,
                        "<td class=number>{} / {}</td>",
                        number(&quota["used"]),
                        number(&quota["limit"])
                    );
                }
            }
            out.push_str("</tr>");
        }
        out.push_str("</tbody></table></div></section>");
    }
}

fn number(value: &Value) -> String {
    value
        .as_str()
        .and_then(|text| text.parse::<u64>().ok())
        .map_or_else(|| "unknown".to_owned(), |n| n.to_string())
}
