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

fn lookup_form(out: &mut String, hash: Option<&str>) {
    // The value, when present, was formatted from the typed lookup key.
    let value = hash.unwrap_or_default();
    let _ = write!(
        out,
        "<form class=lookup-form action=\"/lookup\" method=\"get\"><div class=lookup-field><label for=lookup-hash>SHA-256 digest</label><input id=lookup-hash name=hash type=text value=\"{value}\" minlength=64 pattern=\"[0-9a-f]{{64}}\" title=\"64 lowercase hexadecimal characters\" autocomplete=off autocapitalize=off spellcheck=false required></div><button class=button type=submit>Look up</button></form>"
    );
}

fn lookup_unavailable(out: &mut String, hash: &str) {
    let _ = write!(
        out,
        "<aside class=\"observation partial\"><strong>Lookup unavailable</strong><p>No usable observation from the assigned shard. Retry shortly.</p></aside><nav class=pager aria-label=\"Lookup navigation\"><a class=button href=\"/lookup?hash={hash}\">Retry lookup</a></nav>"
    );
}

fn lookup(out: &mut String, hash: &str, page: &Value) {
    let group = page["group"].as_u64();
    let groups = page["groups"].as_u64().unwrap_or(0).min(MAX_GROUPS as u64);
    let owners = availability(page);
    let copies: [Option<bool>; 3] = std::array::from_fn(|slot| {
        if owners[slot] == Some(true) {
            page["copies"][slot].as_bool()
        } else {
            None
        }
    });
    let answered = copies.iter().flatten().count();
    let indexed = copies.iter().filter(|&&copy| copy == Some(true)).count();
    let size = page["size"].as_u64();
    let Some(group) = group.filter(|&group| group < groups) else {
        lookup_unavailable(out, hash);
        return;
    };
    if digest(page) != Some(hash) || answered == 0 || size.is_some() != (indexed > 0) {
        lookup_unavailable(out, hash);
        return;
    }

    let (class, state) = if answered < 3 || page["complete"].as_bool() != Some(true) {
        (" partial", "Partial observation")
    } else if indexed == 0 {
        ("", "No matching index entry")
    } else {
        ("", "Found in owner indexes")
    };
    let _ = write!(
        out,
        "<aside class=\"observation{class}\"><strong>{state}</strong><span>{answered} of 3 owners answered</span></aside><dl class=lookup-details><div><dt>Digest</dt><dd><code class=digest>{hash}</code></dd></div><div><dt>Assigned shard</dt><dd><a href=\"/?group={group}\">Shard {group}</a></dd></div>"
    );
    if let Some(size) = size {
        let _ = write!(out, "<div><dt>Indexed size</dt><dd>{size} B</dd></div>");
    }
    out.push_str("</dl><ul class=lookup-owners aria-label=\"Owner index results\">");
    for (slot, copy) in copies.into_iter().enumerate() {
        let (class, label) = match copy {
            Some(true) => ("present", "Indexed"),
            Some(false) => ("missing", "No matching row"),
            None => ("unknown", "Unavailable"),
        };
        let _ = write!(
            out,
            "<li><strong>Owner {}</strong><span class=\"state {class}\">{label}</span></li>",
            slot + 1
        );
    }
    out.push_str("</ul><p class=note>Each result comes from an owner index on the assigned shard. Payload integrity and action results require separate verification.</p>");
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
            View::Lookup(_) => unreachable!("lookup uses an owner status list"),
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
        View::Lookup(_) => ("Digest lookup", "/lookup", "/api/lookup", None, None),
    };
    let hash = match view {
        View::Lookup(key) => Some(hex(key)),
        _ => None,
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
    let json = match &hash {
        Some(hash) => format!("{api}?hash={hash}"),
        None => target(api, group, cursor.as_deref()),
    };
    let _ = write!(
        out,
        "</nav></div></header><main class=shell><div class=heading><div><h1>{heading}</h1><p>Placement generation {generation}</p></div><a class=button href=\"{json}\">View JSON</a></div>"
    );
    lookup_form(&mut out, hash.as_deref());
    if let Some(hash) = hash {
        match content {
            Content::Data(page) => lookup(&mut out, &hash, page),
            Content::Unavailable { .. } => lookup_unavailable(&mut out, &hash),
        }
        out.push_str("</main></body></html>");
        return out;
    }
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
        View::Lookup(_) => unreachable!("lookup is rendered before inventory pages"),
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
    fn lookup_form_uses_canonical_get_parameters_on_inventory_pages() {
        let html = render(&View::Cas(0, None), &json!({}));
        assert!(html.contains("action=\"/lookup\" method=\"get\""));
        assert!(html.contains("for=lookup-hash"));
        assert!(html.contains("name=hash type=text value=\"\""));
        // A maxlength attribute silently truncates pasted input before
        // pattern validation. Reject an overlong value as a whole.
        assert!(!html.contains("maxlength="));
        assert!(html.contains("minlength=64 pattern=\"[0-9a-f]{64}\""));
        assert!(html.contains("spellcheck=false required"));
        assert!(html.contains("href=\"/actions\""));
        assert!(!html.contains("<script"));
    }

    #[test]
    fn lookup_distinguishes_indexed_missing_and_unanswered_slots() {
        let view = View::Lookup([0xff; 32]);
        let hash = hex(&[0xff; 32]);
        let mut page = json!({
            "generation": 7, "groups": 4, "group": 2, "hash": &hash, "size": 4096,
            "available": [true, false, true], "copies": [true, null, false], "complete": false,
        });
        let html = render(&view, &page);
        assert!(html.contains("Placement generation 7"));
        assert!(html.contains("href=\"/?group=2\">Shard 2</a>"));
        assert!(html.contains(&format!("href=\"/api/lookup?hash={hash}\"")));
        assert!(html.contains(&format!("value=\"{hash}\"")));
        assert!(html.contains("Partial observation"));
        assert!(html.contains("2 of 3 owners answered"));
        assert!(html.contains("<dt>Indexed size</dt><dd>4096 B</dd>"));
        for (slot, class, label) in [
            (1, "present", "Indexed"),
            (2, "unknown", "Unavailable"),
            (3, "missing", "No matching row"),
        ] {
            assert!(html.contains(&format!(
                "<strong>Owner {slot}</strong><span class=\"state {class}\">{label}</span>"
            )));
        }
        assert!(!html.contains("rel=next"));
        assert!(
            html.contains("Payload integrity and action results require separate verification.")
        );

        page["available"] = json!([true, true, true]);
        page["copies"] = json!([true, false, true]);
        page["complete"] = json!(true);
        assert!(render(&view, &page).contains("Found in owner indexes"));

        page["size"] = Value::Null;
        page["copies"] = json!([false, false, false]);
        let absent = render(&view, &page);
        assert!(absent.contains("No matching index entry"));
        assert!(!absent.contains("Indexed size"));

        page["available"] = json!([true, false, true]);
        page["copies"] = json!([false, null, false]);
        page["complete"] = json!(false);
        let inconclusive = render(&view, &page);
        assert!(inconclusive.contains("Partial observation"));
        assert!(!inconclusive.contains("No matching index entry"));
    }

    #[test]
    fn unavailable_lookup_retries_typed_key_and_displays_no_copy_evidence() {
        let view = View::Lookup([0; 32]);
        let hash = hex(&[0; 32]);
        for html in [
            unavailable(&view, 7, 1),
            render(
                &view,
                &json!({
                    "generation": 7, "group": 0, "groups": 1, "hash": &hash, "size": null,
                    "available": [false, false, false], "copies": [null, null, null],
                    "complete": false,
                }),
            ),
            render(
                &view,
                &json!({
                    "generation": 7, "group": 0, "groups": 1,
                    "hash": "\" onclick=\"unsafe", "size": 1,
                    "available": [true, true, true], "copies": [true, true, true],
                    "complete": true,
                }),
            ),
        ] {
            assert!(html.contains("Lookup unavailable"));
            assert!(html.contains("Placement generation 7"));
            assert!(html.contains(&format!("href=\"/lookup?hash={hash}\">Retry lookup")));
            assert!(html.contains(&format!("value=\"{hash}\"")));
            assert!(html.contains("href=\"/hot\""));
            assert!(!html.contains("Owner 1") && !html.contains("onclick"));
            assert!(!html.contains("No matching index entry"));
        }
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
