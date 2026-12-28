use super::*;

fn bucket(hash: &[u8; 32]) -> usize {
    usize::from(u16::from_le_bytes([hash[0], hash[1]]))
}

fn key_bucket(blob: &Blob) -> usize {
    use sha2::{Digest as _, Sha256};
    bucket(&Sha256::digest(&blob.data).into())
}

fn contains((first, second): wide_oracle::Homes, slot: usize) -> bool {
    usize::from(first) == slot || second.map(usize::from) == Some(slot)
}

pub(super) struct Acknowledged {
    pub(super) blob: Blob,
    pub(super) home: usize,
}

pub(super) struct Traffic {
    cuts: [wide_oracle::Cut; 2],
    pub(super) forgotten: Acknowledged,
    forgotten_key: api::Digest,
    forgotten_result: api::ActionResult,
    rounds: [[Acknowledged; 2]; 2],
    outage_key: api::Digest,
    outage_result: api::ActionResult,
    rejected: Blob,
}

impl Traffic {
    pub(super) fn new(old: &Blob) -> Self {
        let cuts = [wide_oracle::cut(&[8, 16]), wide_oracle::cut(&[8, 16, 19])];
        let old_bucket = key_bucket(old);
        assert!(cuts.iter().all(|cut| {
            [cut.active[old_bucket], cut.prepared[old_bucket]]
                .into_iter()
                .all(|homes| contains(homes, old_bucket % 8))
        }));
        let forgotten = witness("three distinct homes", |key| {
            let i = bucket(key);
            contains(cuts[0].active[i], i % 8)
                && !contains(cuts[1].active[i], i % 8)
                && !contains(cuts[1].prepared[i], i % 8)
        });
        let forgotten_result = action_result(&[&forgotten], None);
        let forgotten = Acknowledged {
            home: key_bucket(&forgotten) % 8,
            blob: forgotten,
        };
        let rounds = [0, 1].map(|round| {
            [0, 1].map(|edge| {
                let blob = witness(&format!("live append {round} edge {edge}"), |key| {
                    let i = bucket(key);
                    let cut = &cuts[round];
                    let (active, prepared) = (cut.active[i].0, cut.prepared[i].0);
                    active != prepared
                        && if round == 0 {
                            // Keep the first cut's two homes in the final lookup.
                            cuts[1].active[i] == cut.active[i]
                        } else {
                            active == 18
                        }
                });
                let i = key_bucket(&blob);
                let cut = &cuts[round];
                let home = usize::from(if edge == 0 {
                    cut.active[i].0
                } else {
                    cut.prepared[i].0
                });
                Acknowledged { blob, home }
            })
        });
        let outage_result = action_result(&[&rounds[1][0].blob], None);
        let rejected = witness("unavailable active destination", |key| {
            cuts[1].active[bucket(key)].0 == 18
        });
        Self {
            cuts,
            forgotten,
            forgotten_key: digest(b"old dependency loses two-location eligibility"),
            forgotten_result,
            rounds,
            outage_key: digest(b"last owner outage"),
            outage_result,
            rejected,
        }
    }

    pub(super) async fn seed(&self, client: &Client) {
        client.put(&[&self.forgotten.blob]).await;
        assert_eq!(
            client
                .update(&self.forgotten_key, &self.forgotten_result)
                .await
                .unwrap(),
            self.forgotten_result
        );
    }

    pub(super) async fn mixed(
        &self,
        round: usize,
        clients: &[Client; 2],
        old: &Blob,
        key: &api::Digest,
        action: &api::ActionResult,
    ) {
        let [active, prepared] = &self.rounds[round];
        let active_items = [&active.blob];
        let prepared_items = [&prepared.blob];
        let original = [old];
        tokio::join!(
            clients[0].put(&active_items),
            clients[1].put(&prepared_items),
            clients[1].read(&original, &[Code::Ok]),
        );
        for client in clients {
            client
                .read(&[&active.blob, &prepared.blob], &[Code::Ok; 2])
                .await;
            assert_eq!(&client.action(key).await.unwrap(), action);
            if round == 0 {
                assert_eq!(
                    client.action(&self.forgotten_key).await.unwrap(),
                    self.forgotten_result
                );
            } else {
                client
                    .read(&[&self.forgotten.blob], &[Code::NotFound])
                    .await;
                miss(client, &self.forgotten_key).await;
            }
        }
        if round == 1 {
            assert_eq!(
                clients[0]
                    .update(&self.outage_key, &self.outage_result)
                    .await
                    .unwrap(),
                self.outage_result
            );
            assert_eq!(
                clients[1].action(&self.outage_key).await.unwrap(),
                self.outage_result
            );
        }
    }

    pub(super) async fn outage(
        &self,
        clients: &[Client; 2],
        unaffected: &api::Digest,
        action: &api::ActionResult,
    ) {
        clients[0]
            .write(&[&self.rejected], &[Code::Unavailable])
            .await
            .unwrap();
        for client in clients {
            client
                .read(&[&self.rounds[1][0].blob], &[Code::NotFound])
                .await;
            miss(client, &self.outage_key).await;
            assert_eq!(&client.action(unaffected).await.unwrap(), action);
        }
    }

    pub(super) async fn refused_bytes(&self, owners: &[Service], members: &[String]) {
        let homes = self.cuts[1].active[key_bucket(&self.rejected)];
        for slot in std::iter::once(homes.0).chain(homes.1) {
            let slot = usize::from(slot);
            pinned_presence(
                &owners[slot],
                PresencePin::Standard(pin(&members[slot])),
                &self.rejected,
                Some(false),
            )
            .await;
        }
    }

    pub(super) fn acknowledged(&self) -> impl Iterator<Item = &Acknowledged> {
        std::iter::once(&self.forgotten).chain(self.rounds.iter().flatten())
    }

    pub(super) async fn cold_edge(&self, client: &Client, tranches: &[Acknowledged]) {
        for item in self.acknowledged().chain(tranches) {
            let code = if contains(self.cuts[1].active[key_bucket(&item.blob)], item.home) {
                Code::Ok
            } else {
                assert_eq!(item.blob.data, self.forgotten.blob.data);
                Code::NotFound
            };
            client.read(&[&item.blob], &[code]).await;
        }
        assert_eq!(
            client.action(&self.outage_key).await.unwrap(),
            self.outage_result
        );
        miss(client, &self.forgotten_key).await;
    }
}

pub(super) fn original_home(blob: &Blob) -> usize {
    key_bucket(blob) % 8
}

fn pin(member: &str) -> &str {
    member.split_once('=').unwrap().1
}

pub(super) async fn pinned_bytes(owner: &Service, member: &str, blob: &Blob) {
    use api::content_addressable_storage_client::ContentAddressableStorageClient;
    use tonic::{Request, transport::Endpoint};

    let channel = Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy();
    let key = digest(&blob.data);
    let mut request = Request::new(api::BatchReadBlobsRequest {
        digests: vec![key.clone()],
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(RPC);
    request
        .metadata_mut()
        .insert("x-forge-static-replica-v1", pin(member).parse().unwrap());
    let response = timeout(
        RPC,
        ContentAddressableStorageClient::new(channel).batch_read_blobs(request),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = response.responses.as_slice() else {
        panic!("expected one pinned read result");
    };
    assert_eq!(item.digest.as_ref(), Some(&key));
    assert_eq!(
        item.status.as_ref().map_or(0, |status| status.code),
        Code::Ok as i32
    );
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data, blob.data.as_slice());
}
