//! Server-rendered inventory views over bounded, read-only observations.
mod capacity;

use super::{
    super::placement::MAX_GROUPS,
    hex,
    query::{self, View},
};
use serde_json::Value;
use std::fmt::Write;

const CSS: &str = include_str!("dashboard.css");
const ROWS: usize = 32;

fn digest(row: &Value) -> Option<&str> {
    let hash = row["hash"].as_str()?;
    (hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then_some(hash)
}

// The caller supplies a typed or validated cursor. Build only local links,
// with the separator escaped for the HTML attribute context.
fn target(path: &str, group: Option<usize>, cursor: Option<&str>) -> String {
    match (group, cursor) {
        (Some(group), Some(cursor)) => format!("{path}?group={group}&amp;after={cursor}"),
        (Some(group), None) => format!("{path}?group={group}"),
        (None, Some(cursor)) => format!("{path}?after={cursor}"),
        (None, None) => path.to_owned(),
    }
}

fn next_cursor<'a>(path: &str, page: &'a Value) -> Option<&'a str> {
    let cursor = page["next"].as_str()?;
    (cursor.len() <= 85
        && cursor.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
        && query::parse(&format!("{path}?after={cursor}")).is_ok())
    .then_some(cursor)
}

fn availability(page: &Value) -> [Option<bool>; 3] {
    std::array::from_fn(|slot| page["available"][slot].as_bool())
}

fn shards(out: &mut String, group: usize, count: u64) {
    let count = count.min(MAX_GROUPS as u64);
    if count != 0 {
        out.push_str("<nav class=shards aria-label=\"CAS shards\">");
        for shard in 0..count {
            let current = if shard == group as u64 {
                " aria-current=\"page\""
            } else {
                ""
            };
            let _ = write!(
                out,
                "<a href=\"/?group={shard}\"{current}>Shard {shard}</a>"
            );
        }
        out.push_str("</nav>");
    }
}

fn observation(out: &mut String, page: &Value, group: usize) {
    shards(out, group, page["groups"].as_u64().unwrap_or(0));
    let answered = availability(page)
        .iter()
        .filter(|&&owner| owner == Some(true))
        .count();
    let (class, state) = if page["complete"].as_bool() == Some(true) && answered == 3 {
        ("", "Owner inventory")
    } else {
        (" partial", "Partial observation")
    };
    let _ = write!(
        out,
        "<aside class=\"observation{class}\"><strong>{state}</strong><span>{answered} of 3 owners answered</span>"
    );
    if answered < 3 {
        out.push_str("<p>Unavailable owners can hide rows or leave copy status unknown. Rescan from the first page after owners return.</p>");
    }
    out.push_str("</aside><p class=note>Copy status reflects the owners’ inventory. Read payloads separately to verify integrity. Restart the scan after placement changes or to include writes behind the cursor.</p>");
}

fn table(out: &mut String, page: &Value, view: &View, heading: &str) {
    let cas = matches!(view, View::Cas(..));
    let owners = availability(page);
    let size_label = if matches!(view, View::Actions(_)) {
        "Input size"
    } else {
        "Size"
    };
    let _ = write!(
        out,
        "<div class=table-scroll role=region tabindex=\"0\" aria-label=\"{heading}\"><table{}><thead><tr><th scope=col>SHA-256</th><th scope=col class=number>{size_label}</th>",
        if cas { " class=replicas" } else { "" }
    );
    if cas {
        out.push_str("<th scope=col>Assigned shard</th>");
        for (slot, owner) in owners.into_iter().enumerate() {
            let note = match owner {
                Some(true) => "Answered",
                Some(false) => "Unavailable",
                None => "Unknown",
            };
            let _ = write!(
                out,
                "<th scope=col>Owner {}<small>{note}</small></th>",
                slot + 1
            );
        }
    }
    out.push_str("</tr></thead><tbody>");

    let mut count = 0;
    for row in page["rows"].as_array().into_iter().flatten().take(ROWS) {
        let (Some(hash), Some(size)) = (digest(row), row["size"].as_u64()) else {
            continue;
        };
        count += 1;
        let _ = write!(
            out,
            "<tr><th scope=row><code class=digest>{hash}</code></th><td class=number>{size} B</td>"
        );
        if cas {
            if let Some(group) = row["assigned_group"].as_u64() {
                let _ = write!(out, "<td>Shard {group}</td>");
            } else {
                out.push_str("<td>Unknown</td>");
            }
            for (slot, owner) in owners.into_iter().enumerate() {
                let present = if owner == Some(true) {
                    row["copies"][slot].as_bool()
                } else {
                    None
                };
                let (class, label) = match present {
                    Some(true) => ("present", "Present"),
                    Some(false) => ("missing", "Missing"),
                    None => ("unknown", "Unknown"),
                };
                let _ = write!(out, "<td><span class=\"state {class}\">{label}</span></td>");
            }
        }
        out.push_str("</tr>");
    }
    if count == 0 {
        let message = match view {
            View::Cas(..) => "No CAS keys in this observation.",
            View::Hot(_) if page["enabled"].as_bool() == Some(false) => {
                "Router RAM cache is disabled."
            }
            View::Hot(_) => "No resident keys in this observation.",
            View::Actions(_) => "No action entries on this page.",
            View::Capacity => unreachable!("capacity renders its own table"),
        };
        let columns = if cas { 6 } else { 2 };
        let _ = write!(
            out,
            "<tr><td class=empty colspan=\"{columns}\">{message}</td></tr>"
        );
    }
    out.push_str("</tbody></table></div>");
}

pub(super) fn render(view: &View, page: &Value) -> String {
    render_page(view, Content::Data(page))
}

pub(super) fn unavailable(view: &View, generation: u64, groups: usize) -> String {
    render_page(view, Content::Unavailable { generation, groups })
}

enum Content<'a> {
    Data(&'a Value),
    Unavailable { generation: u64, groups: usize },
}

fn render_page(view: &View, content: Content<'_>) -> String {
    let (heading, path, api, group, cursor) = match view {
        View::Cas(group, after) => (
            "CAS shards",
            "/",
            "/api/cluster",
            Some(*group),
            after.as_ref().map(hex),
        ),
        View::Hot(after) => (
            "Hot keys",
            "/hot",
            "/api/hot",
            None,
            after
                .as_ref()
                .map(|(key, size)| format!("{}-{size}", hex(key))),
        ),
        View::Actions(after) => (
            "Action entries",
            "/actions",
            "/api/actions",
            None,
            after
                .as_ref()
                .map(|(key, size)| format!("{}-{size}", hex(key))),
        ),
        View::Capacity => ("Owner capacity", "/capacity", "/api/capacity", None, None),
    };
    let mut out = String::with_capacity(match content {
        Content::Data(_) => 16 << 10,
        Content::Unavailable { .. } => CSS.len() + 1024,
    });
    let _ = write!(
        out,
        "<!doctype html><html lang=en><head><meta charset=utf-8><meta name=viewport content=\"width=device-width, initial-scale=1\"><title>{heading} · Forge Cache</title><style>{CSS}</style></head><body><header class=masthead><div class=shell><span class=brand>Forge Cache</span><nav aria-label=\"Inventory views\">"
    );
    for (href, label) in [
        ("/", "CAS shards"),
        ("/hot", "Hot keys"),
        ("/actions", "Action entries"),
        ("/capacity", "Capacity"),
    ] {
        let current = if href == path {
            " aria-current=\"page\""
        } else {
            ""
        };
        let _ = write!(out, "<a href=\"{href}\"{current}>{label}</a>");
    }
    let generation = match content {
        Content::Data(page) => page["generation"].as_u64(),
        Content::Unavailable { generation, .. } => Some(generation),
    }
    .map_or_else(|| "unknown".to_owned(), |n| n.to_string());
    let json = target(api, group, cursor.as_deref());
    let _ = write!(
        out,
        "</nav></div></header><main class=shell><div class=heading><div><h1>{heading}</h1><p>Placement generation {generation}</p></div><a class=button href=\"{json}\">View JSON</a></div>"
    );
    let page = match content {
        Content::Data(page) => page,
        Content::Unavailable { groups, .. } => {
            if let Some(group) = group {
                shards(&mut out, group, groups as u64);
            }
            let retry = target(path, group, cursor.as_deref());
            let _ = write!(
                out,
                "<aside class=\"observation partial\"><strong>Inventory unavailable</strong><p>This page could not be sampled. Retry shortly or choose another view.</p></aside><nav class=pager aria-label=\"Inventory navigation\"><a class=button href=\"{retry}\">Retry this page</a></nav></main></body></html>"
            );
            return out;
        }
    };
    match view {
        View::Cas(group, _) => observation(&mut out, page, *group),
        View::Hot(_) => out.push_str("<p class=note>Resident keys in this router’s RAM cache. Membership can change between requests.</p>"),
        View::Actions(_) => out.push_str("<p class=note>Local action metadata. Check an action lookup to verify its current outputs.</p>"),
        View::Capacity => {
            capacity::table(&mut out, page);
            out.push_str("</main></body></html>");
            return out;
        }
    }
    table(&mut out, page, view, heading);
    out.push_str("<nav class=pager aria-label=\"Inventory pagination\">");
    if group.is_some() || cursor.is_some() {
        let home = target(path, group, None);
        let label = if group.is_some() {
            "Rescan from start"
        } else {
            "First page"
        };
        let _ = write!(out, "<a class=button href=\"{home}\">{label}</a>");
    }
    if let Some(next) = next_cursor(path, page) {
        let href = target(path, group, Some(next));
        let _ = write!(
            out,
            "<a class=\"button next\" href=\"{href}\" rel=next>Next page</a>"
        );
    }
    out.push_str("</nav></main></body></html>");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inventory_html_preserves_copy_evidence_and_page_links() {
        let hash = hex(&[1; 32]);
        let after = hex(&[0; 32]);
        let html = render(
            &View::Cas(2, Some([0; 32])),
            &json!({
                "generation": 3,
                "groups": 4,
                "group": 2,
                "available": [true, true, false],
                "complete": false,
                "rows": [{"hash": &hash, "size": 4096, "assigned_group": 1, "copies": [true, false, null]}],
                "next": &hash,
            }),
        );
        assert!(html.contains("Placement generation 3"));
        assert!(html.contains("2 of 3 owners answered"));
        assert!(html.contains("Partial observation"));
        assert!(html.contains("<td>Shard 1</td>"));
        assert!(html.contains("<span class=\"state present\">Present</span>"));
        assert!(html.contains("<span class=\"state missing\">Missing</span>"));
        assert!(html.contains("<span class=\"state unknown\">Unknown</span>"));
        assert!(html.contains(&format!("/api/cluster?group=2&amp;after={after}")));
        assert!(html.contains(&format!("/?group=2&amp;after={hash}")));
        assert!(html.contains("href=\"/?group=2\" aria-current=\"page\""));
        assert!(html.contains("Rescan from start"));
    }

    #[test]
    fn inventory_html_bounds_rows_and_links_and_ignores_invalid_strings() {
        let mut rows = vec![json!({
            "hash": "<script>alert(1)</script>", "size": 1, "copies": [true, false, true]
        })];
        rows.extend((0..40).map(|i| {
            json!({
                "hash": hex(&[i; 32]), "size": u64::MAX, "assigned_group": 7,
                "copies": [true, false, true]
            })
        }));
        let html = render(
            &View::Cas(0, None),
            &json!({
                "generation": 1, "groups": u64::MAX, "group": 0,
                "available": [true, false, true], "complete": false, "rows": rows,
                "next": "\" onclick=\"alert(1)",
            }),
        );
        assert_eq!(html.matches("<code class=digest>").count(), 31);
        assert!(!html.contains("<script") && !html.contains("onclick"));
        assert!(!html.contains("rel=next") && !html.contains("?group=8"));
        assert!(
            !html.contains("state missing"),
            "unavailable owners must remain unknown"
        );
        assert!(html.len() < 64 << 10);
    }

    #[test]
    fn inventory_html_metadata_pages_keep_sized_cursors_and_local_links() {
        let hash = hex(&[2; 32]);
        let html = render(
            &View::Actions(Some(([1; 32], 4))),
            &json!({
                "generation": 3, "rows": [{"hash": &hash, "size": 0}], "next": format!("{hash}-0"),
            }),
        );
        assert!(html.contains(&format!("/api/actions?after={}-4", hex(&[1; 32]))));
        assert!(html.contains(&format!("/actions?after={hash}-0")));
        assert!(html.contains("Input size"));
        assert!(!html.contains("Owner 1"));

        let hot = render(
            &View::Hot(None),
            &json!({
                "generation": 1, "enabled": false, "rows": [], "next": null,
            }),
        );
        assert!(hot.contains("Router RAM cache is disabled."));
        assert!(hot.contains("href=\"/api/hot\""));
        assert!(!hot.contains("rel=next"));
    }

    #[test]
    fn unavailable_inventory_keeps_navigation_without_copy_evidence() {
        let cursor = hex(&[1; 32]);
        for (view, retry) in [
            (
                View::Cas(0, Some([1; 32])),
                format!("/?group=0&amp;after={cursor}"),
            ),
            (
                View::Hot(Some(([1; 32], 0))),
                format!("/hot?after={cursor}-0"),
            ),
            (View::Actions(None), "/actions".to_owned()),
        ] {
            let html = unavailable(&view, 7, usize::MAX);
            assert!(html.contains("Placement generation 7"));
            assert!(html.contains("Inventory unavailable"));
            assert!(html.contains("href=\"/hot\""));
            assert!(html.contains("href=\"/actions\""));
            assert!(html.contains(&format!("href=\"{retry}\"")));
            assert!(!html.contains("<table"));
            assert!(!html.contains("owners answered"));
            assert!(!html.contains("rel=next"));
            assert!(html.len() < 8 << 10);
            if matches!(view, View::Cas(..)) {
                assert_eq!(html.matches("aria-label=\"CAS shards\"").count(), 1);
                assert!(html.contains("href=\"/?group=1\""));
                assert!(!html.contains(&format!("?group={MAX_GROUPS}")));
            }
        }
    }
}
