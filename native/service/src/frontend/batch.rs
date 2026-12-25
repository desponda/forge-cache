use super::Frontend;
use crate::api::{BatchReadBlobsRequest as Request, BatchReadBlobsResponse as Reply};
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::OnceCell;
use tonic::{Response, Status};

type Key = ([u8; 32], u64);
type Fill = OnceCell<Result<Reply, Status>>;

// Only requests admitted before dispatch can share the result. In particular
// a late reader must not join an earlier miss after a successful write.
#[derive(Default)]
pub(super) struct Pending(Mutex<Vec<(Key, Weak<Fill>)>>);

impl Pending {
    fn join(&self, key: Key) -> Arc<Fill> {
        let mut entries = self.0.lock().unwrap();
        entries.retain(|(_, f)| f.strong_count() > 0);
        if let Some(fill) = entries
            .iter()
            .find_map(|(k, f)| if *k == key { f.upgrade() } else { None })
        {
            return fill;
        }
        let fill = Arc::new(Fill::new());
        entries.push((key, Arc::downgrade(&fill)));
        fill
    }

    fn seal(&self, fill: &Arc<Fill>) {
        let id = Arc::downgrade(fill);
        self.0.lock().unwrap().retain(|(_, f)| !f.ptr_eq(&id));
    }
}

impl Frontend {
    pub(super) async fn read_batch(&self, r: Request) -> Result<Response<Reply>, Status> {
        let channel = self.unary_channel()?;
        let (Some(pending), Some(key)) = (&self.pending, eligible(&r)) else {
            return self.forward(super::completion::batch(channel, r)).await;
        };
        let fill = pending.join(key);
        fill.get_or_init(|| async {
            tokio::task::yield_now().await;
            pending.seal(&fill);
            let reply = self
                .forward(super::completion::batch(channel, r))
                .await?
                .into_inner();
            verify(key, &reply)?;
            Ok(reply)
        })
        .await;
        let result = match Arc::try_unwrap(fill) {
            Ok(cell) => cell.into_inner().unwrap(),
            Err(shared) => shared.get().unwrap().clone(),
        };
        result.map(Response::new)
    }
}

fn eligible(r: &Request) -> Option<Key> {
    let [digest] = r.digests.as_slice() else {
        return None;
    };
    if !r.acceptable_compressors.is_empty() {
        return None;
    }
    crate::scope(&r.instance_name, r.digest_function, 1).ok()?;
    let key = crate::parse(digest).ok()?;
    (key.1 <= crate::BATCH).then_some(key)
}

fn verify(key: Key, reply: &Reply) -> Result<(), Status> {
    let bad = || Status::data_loss("invalid owner batch result");
    let [item] = reply.responses.as_slice() else {
        return Err(bad());
    };
    if item.compressor != 0 || item.digest.as_ref().and_then(|d| crate::parse(d).ok()) != Some(key)
    {
        return Err(bad());
    }
    if item.status.as_ref().is_some_and(|s| s.code != 0) {
        if !item.data.is_empty() {
            return Err(bad());
        }
    } else if item.data.len() as u64 != key.1
        || <[u8; 32]>::from(Sha256::digest(&item.data)) != key.0
    {
        return Err(bad());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
