//! Read-only inventory for one local authority. Each request takes one
//! placement snapshot and releases it before sending the HTTP response.
mod actions;
mod html;
mod query;

use super::{Cluster, Frontend, live, union};
use hyper::StatusCode;
use query::View;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Semaphore;

const PAGE: usize = 32;
const BUSY: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
type Key = ([u8; 32], u64);

#[derive(Clone)]
pub(in crate::frontend) struct Dashboard {
    routes: live::Router,
    observations: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    actions: Arc<Semaphore>,
}

impl Dashboard {
    pub(super) fn new(routes: live::Router) -> Self {
        Self {
            routes,
            observations: Arc::new(Semaphore::new(1)),
            requests: Arc::new(Semaphore::new(3)),
            actions: Arc::new(Semaphore::new(1)),
        }
    }

    pub(in crate::frontend) async fn render(
        &self,
        target: &str,
    ) -> Result<(&'static str, String), StatusCode> {
        let (view, api) = query::parse(target)?;
        let route = self.routes.snapshot();
        let cluster = &route.cluster;
        let mut page = match view {
            View::Cas(group, after) => self.cas(cluster, group, after).await?,
            View::Hot(after) => hot(cluster, after)?,
            View::Actions(after) => {
                let page = actions::page(cluster, self.actions.clone(), after, PAGE).await?;
                keys(page.rows, page.more)
            }
        };
        page["generation"] = json!(route.generation);
        drop(route);
        if api {
            Ok(("application/json", page.to_string()))
        } else {
            Ok(("text/html; charset=utf-8", html::render(&view, &page)))
        }
    }

    async fn cas(
        &self,
        cluster: &Cluster,
        group: usize,
        after: Option<[u8; 32]>,
    ) -> Result<Value, StatusCode> {
        let members = cluster.shards.get(group).ok_or(StatusCode::BAD_REQUEST)?;
        let _lease = self.observations.try_acquire().map_err(|_| BUSY)?;
        // Preserve the current owner pins and channel lifecycle. Charge queued
        // outbound bytes to a dedicated pool across all groups and generations,
        // including bytes still draining after cancellation of an observation.
        if self.requests.available_permits() != members.len() {
            return Err(BUSY);
        }
        let peers = members.each_ref().map(|member| Frontend {
            unary: self.requests.clone(),
            ..member.clone()
        });
        let page = union::observed(&peers, after, PAGE)
            .await
            .map_err(|_| BUSY)?;
        let next = page
            .rows
            .last()
            .filter(|_| page.more)
            .map(|(key, _, _)| hex(key));
        let rows: Vec<_> = page.rows.into_iter().map(|(key, size, copies)| {
            json!({"hash":hex(&key), "size":size, "copies":copies, "assigned_group":cluster.shard(&key)})
        }).collect();
        Ok(json!({
            "group":group, "groups":cluster.shards.len(),
            "available":page.available, "complete":page.available.iter().all(|&ok| ok),
            "rows":rows, "next":next
        }))
    }
}

fn hot(cluster: &Cluster, after: Option<Key>) -> Result<Value, StatusCode> {
    let Some(ram) = &cluster.ram else {
        return Ok(json!({"enabled":false, "rows":[], "next":null}));
    };
    let page = ram.residents(after, PAGE).ok_or(BUSY)?;
    let mut result = keys(page.rows, page.more);
    result["enabled"] = json!(true);
    result["resident_keys"] = json!(page.resident_keys);
    result["resident_bytes"] = json!(page.resident_bytes);
    result["capacity_bytes"] = json!(page.capacity);
    Ok(result)
}

fn hex(key: &[u8; 32]) -> String {
    format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(*key))
}

fn keys(items: Vec<Key>, more: bool) -> Value {
    let next = items
        .last()
        .filter(|_| more)
        .map(|(key, size)| format!("{}-{size}", hex(key)));
    let rows: Vec<_> = items
        .into_iter()
        .map(|(key, size)| json!({"hash":hex(&key), "size":size}))
        .collect();
    json!({"rows":rows, "next":next})
}
