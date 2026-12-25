//! Read-only inventory for one local authority. Each request takes one
//! placement snapshot and releases it before sending the HTTP response.
mod actions;
mod html;
mod query;

use super::{Cluster, Frontend, capacity, live, placement::MAX_GROUPS, union};
use crate::frontend::metrics_http::Rendered;
use hyper::StatusCode;
use query::View;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::{Semaphore, SemaphorePermit};

const PAGE: usize = 32;
const REQUESTS: usize = 3 * MAX_GROUPS;
const BUSY: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const HTML: &str = "text/html; charset=utf-8";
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
            requests: Arc::new(Semaphore::new(REQUESTS)),
            actions: Arc::new(Semaphore::new(1)),
        }
    }

    pub(in crate::frontend) async fn render(&self, target: &str) -> Rendered {
        let (view, api) = query::parse(target)?;
        let route = self.routes.snapshot();
        let cluster = &route.cluster;
        let observation = match view {
            View::Cas(group, after) => self.cas(cluster, group, after).await,
            View::Hot(after) => hot(cluster, after),
            View::Actions(after) => actions::page(cluster, self.actions.clone(), after, PAGE)
                .await
                .map(|page| keys(page.rows, page.more)),
            View::Capacity => self.capacity(cluster).await,
        };
        let generation = route.generation;
        let groups = cluster.shards.len();
        drop(route);
        let mut page = match observation {
            Err(BUSY) if !api => {
                return Ok((BUSY, HTML, html::unavailable(&view, generation, groups)));
            }
            other => other?,
        };
        page["generation"] = json!(generation);
        if api {
            Ok((StatusCode::OK, "application/json", page.to_string()))
        } else {
            Ok((StatusCode::OK, HTML, html::render(&view, &page)))
        }
    }

    async fn cas(
        &self,
        cluster: &Cluster,
        group: usize,
        after: Option<[u8; 32]>,
    ) -> Result<Value, StatusCode> {
        let members = cluster.shards.get(group).ok_or(StatusCode::BAD_REQUEST)?;
        let _lease = self.observation()?;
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

    fn observation(&self) -> Result<SemaphorePermit<'_>, StatusCode> {
        let lease = self.observations.try_acquire().map_err(|_| BUSY)?;
        // Preserve the current owner pins and channel lifecycle. Charge queued
        // outbound bytes to a dedicated pool across all groups and generations,
        // including bytes still draining after cancellation of an observation.
        if self.requests.available_permits() != REQUESTS {
            return Err(BUSY);
        }
        Ok(lease)
    }

    async fn capacity(&self, cluster: &Cluster) -> Result<Value, StatusCode> {
        let _lease = self.observation()?;
        capacity::observe(&cluster.shards, &self.requests)
            .await
            .map_err(|_| BUSY)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Cache, Store,
        cas_dir::Dir,
        frontend::cluster::{Authority, Placement, rotation},
    };

    #[tokio::test]
    async fn busy_action_view_preserves_status_and_json_error_contract() {
        let dir = Dir::new();
        let cluster = Cluster {
            staging: None,
            shards: Arc::default(),
            actions: Authority::Local(Cache::new(Store::open(&dir.0, 4096, 8, 16).unwrap())),
            debt: None,
            tolerate_one: false,
            early_fallback: false,
            local_verify: false,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        let dashboard = Dashboard::new(live::Router::new(live::Route {
            cluster,
            generation: 1,
            fingerprint: String::new(),
            action_pin: String::new(),
            follower_pin: None,
            follower: None,
        }));
        let busy = dashboard.actions.try_acquire().unwrap();
        let (status, mime, body) = dashboard.render("/actions").await.unwrap();
        assert_eq!((status, mime), (StatusCode::SERVICE_UNAVAILABLE, HTML));
        assert!(body.contains("Inventory unavailable"));
        assert!(body.contains("href=\"/hot\""));
        assert!(!body.contains("<table"));
        assert_eq!(dashboard.render("/api/actions").await, Err(BUSY));
        drop(busy);
        assert_eq!(
            dashboard.render("/actions").await.unwrap().0,
            StatusCode::OK
        );
    }
}
