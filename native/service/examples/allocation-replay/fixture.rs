use crate::{
    Result,
    rpc::{Blob, Client, digest},
    support::Service,
    wire::build::bazel::remote::execution::v2 as api,
};
use prost::Message;
use std::{os::unix::process::ExitStatusExt, path::Path, process::Command, time::Duration};

pub(super) const CYCLES: usize = 16;
pub(super) const BLOCK: u64 = 4096;
const STABLE_KEYS: usize = 33;
pub(super) const ACTIONS: u64 = 34;
pub(super) const ACTION_BYTES: u64 = 19_308;
pub(super) const BYTE_LIMIT: u64 = 27_500;
pub(super) const OBJECT_LIMIT: u64 = 64;
pub(super) const PART_LIMIT: u64 = 64;

pub(crate) struct Corpus {
    pub(super) hot: Blob,
    pub(super) cold: [Blob; CYCLES + 1],
    static_keys: [api::Digest; STABLE_KEYS],
    changing_key: api::Digest,
    stable: api::ActionResult,
    versions: [api::ActionResult; CYCLES + 1],
}

impl Corpus {
    pub(crate) fn new() -> Result<Self> {
        let hot = Blob::new(vec![1; BLOCK as usize]);
        let cold = std::array::from_fn(|i| Blob::new(vec![i as u8 + 2; BLOCK as usize]));
        let static_keys = std::array::from_fn(|i| digest(format!("stable-action-{i}").as_bytes()));
        let changing_key = digest(b"changing-action");
        let stable = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: "output.bin".into(),
                digest: Some(hot.digest.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let versions = std::array::from_fn(|i| api::ActionResult {
            exit_code: i as i32 + 1,
            execution_metadata: Some(api::ExecutedActionMetadata {
                worker: "allocation-fixture".into(),
                auxiliary_metadata: vec![prost_types::Any {
                    // The historical Node loader ignored the camelCase
                    // typeUrl in this Any. Its wire type_url was absent.
                    type_url: String::new(),
                    value: vec![i as u8 + 1; 16 << 10],
                }],
                ..Default::default()
            }),
            ..stable.clone()
        });
        if stable.encoded_len() != 85
            || versions
                .iter()
                .any(|version| version.encoded_len() != 16_503)
        {
            return Err("historical allocation action encoding changed".into());
        }
        Ok(Self {
            hot,
            cold,
            static_keys,
            changing_key,
            stable,
            versions,
        })
    }

    pub(super) async fn seed(&self, client: &Client) -> Result<()> {
        client.put(&[&self.hot, &self.cold[0]]).await?;
        for key in &self.static_keys {
            client.update(key, &self.stable).await?;
        }
        self.update(client, 0).await
    }

    pub(super) async fn update(&self, client: &Client, turn: usize) -> Result<()> {
        client
            .update(&self.changing_key, &self.versions[turn])
            .await?;
        Ok(())
    }

    pub(super) async fn verify_actions(
        &self,
        client: &Client,
        turn: usize,
        all: bool,
    ) -> Result<()> {
        if client.action(&self.changing_key).await? != self.versions[turn] {
            return Err(format!("changing action differs at turn {turn}").into());
        }
        let count = if all { STABLE_KEYS } else { 1 };
        for key in &self.static_keys[..count] {
            if client.action(key).await? != self.stable {
                return Err(format!("stable action differs at {}", key.hash).into());
            }
        }
        Ok(())
    }
}

pub(super) fn command(binary: &Path, dir: &Path) -> Command {
    let mut command = Command::new(binary);
    command
        .current_dir(dir)
        .env_clear()
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", BYTE_LIMIT.to_string())
        .env("FORGE_MAX_OBJECTS", OBJECT_LIMIT.to_string())
        .env("FORGE_MAX_PARTS", PART_LIMIT.to_string())
        .env("FORGE_RETENTION", "fifo");
    command
}

pub(super) async fn stop(mut owner: Service) -> Result<()> {
    // The caller dropped its channel. Keep the current-thread runtime free
    // to drive the transport worker while the owner drains the connection.
    let exit = tokio::task::spawn_blocking(move || {
        owner.signal_terminate(Duration::from_secs(1))?;
        owner.wait(Duration::from_secs(3))
    })
    .await??;
    if !exit.status.success() && exit.status.signal() != Some(15) {
        return Err(format!("owner shutdown {}: {}", exit.status, exit.stderr).into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_node_wire_receipts_and_literal_quota() {
        let corpus = Corpus::new().unwrap();
        let wire_hash = |action: &api::ActionResult| digest(&action.encode_to_vec()).hash;
        assert_eq!(
            wire_hash(&corpus.stable),
            "852b2502c7a2219af0f2e762c48362cfbc7c9f1cd5a35125c62a9077afb6f686"
        );
        assert_eq!(
            wire_hash(&corpus.versions[0]),
            "c8aa6699a0a97f5a83bc75c250b0a8f91a5c7beb0f308f03444d41c7f91dcb8e"
        );
        assert_eq!(
            wire_hash(&corpus.versions[CYCLES]),
            "14f53db7396676e63fc56990c1634614aa012625b76f46a36a5f7b0940c7d811"
        );
        assert_eq!(
            corpus.changing_key.hash,
            "0e0dd7023d5f01320a6536a50950039eb401423834d4621f4165a7c98d301d97"
        );
        assert_eq!(ACTION_BYTES, 33 * 85 + 16_503);
        assert_eq!(BYTE_LIMIT, 2 * BLOCK + ACTION_BYTES);
        assert_eq!(ACTIONS, 34);
    }
}
