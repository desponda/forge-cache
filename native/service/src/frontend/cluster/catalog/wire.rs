//! Minimal client-side representation of the etcd v3 KV transaction and
//! linearizable membership APIs. Field numbers follow etcd v3.7.5
//! https://github.com/etcd-io/etcd/tree/v3.7.5/api/{etcdserverpb,mvccpb}.
//! Exact-key operations use the default range fields. Receipt paging adds a
//! bounded key range. Only operator inventory requests a historical cut.
//! Deletes encode only the key. No leases, serializable reads or recursive messages.
use prost::{Message, Oneof};

#[derive(Clone, Message)]
pub(super) struct Header {
    #[prost(uint64, tag = "1")]
    pub cluster: u64,
    #[prost(uint64, tag = "2")]
    pub member: u64,
    #[prost(int64, tag = "3")]
    pub revision: i64,
    #[prost(uint64, tag = "4")]
    pub term: u64,
}

#[derive(Clone, Message)]
pub(super) struct MemberList {
    #[prost(bool, tag = "1")]
    pub linearizable: bool,
}

#[derive(Clone, Message)]
pub(super) struct Member {
    #[prost(uint64, tag = "1")]
    pub id: u64,
    #[prost(bool, tag = "5")]
    pub learner: bool,
}

#[derive(Clone, Message)]
pub(super) struct Members {
    #[prost(message, optional, tag = "1")]
    pub header: Option<Header>,
    #[prost(message, repeated, tag = "2")]
    pub members: Vec<Member>,
}

#[derive(Clone, Message)]
pub(super) struct Entry {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(int64, tag = "2")]
    pub created: i64,
    #[prost(int64, tag = "3")]
    pub revision: i64,
    #[prost(int64, tag = "4")]
    pub version: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub value: Vec<u8>,
    #[prost(int64, tag = "6")]
    pub lease: i64,
}

#[derive(Clone, Message)]
pub(super) struct Range {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub end: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub limit: i64,
    #[prost(int64, tag = "4")]
    pub revision: i64,
    #[prost(int32, tag = "5")]
    pub order: i32,
}

#[derive(Clone, Message)]
pub(super) struct Put {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
}

#[derive(Clone, Message)]
pub(super) struct Delete {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
}

#[derive(Clone, Message)]
pub(super) struct Op {
    #[prost(oneof = "RequestOp", tags = "1,2,3")]
    pub op: Option<RequestOp>,
}

#[derive(Clone, Oneof)]
pub(super) enum RequestOp {
    #[prost(message, tag = "1")]
    Get(Range),
    #[prost(message, tag = "2")]
    Put(Put),
    #[prost(message, tag = "3")]
    Delete(Delete),
}

impl Op {
    pub fn get(key: &[u8]) -> Self {
        Self {
            op: Some(RequestOp::Get(Range {
                key: key.to_vec(),
                ..Default::default()
            })),
        }
    }
    pub fn put(key: Vec<u8>, value: Vec<u8>) -> Self {
        Self {
            op: Some(RequestOp::Put(Put { key, value })),
        }
    }
    pub fn delete(key: Vec<u8>) -> Self {
        Self {
            op: Some(RequestOp::Delete(Delete { key })),
        }
    }
}

#[derive(Clone, Message)]
pub(super) struct Compare {
    #[prost(int32, tag = "1")]
    result: i32,
    #[prost(int32, tag = "2")]
    target: i32,
    #[prost(bytes = "vec", tag = "3")]
    key: Vec<u8>,
    #[prost(oneof = "Target", tags = "4,6,7")]
    operand: Option<Target>,
}

#[derive(Clone, Oneof)]
enum Target {
    #[prost(int64, tag = "4")]
    Version(i64),
    #[prost(int64, tag = "6")]
    Modified(i64),
    #[prost(bytes, tag = "7")]
    Value(Vec<u8>),
}

impl Compare {
    /// EtcD GREATER tests the version against zero, even for missing rows.
    pub fn exists(key: &[u8]) -> Self {
        Self {
            result: 1,
            ..Self::missing(key)
        }
    }
    pub fn missing(key: &[u8]) -> Self {
        Self {
            result: 0,
            target: 0,
            key: key.to_vec(),
            operand: Some(Target::Version(0)),
        }
    }
    pub fn revision(key: &[u8], rev: i64) -> Self {
        Self {
            result: 0,
            target: 2,
            key: key.to_vec(),
            operand: Some(Target::Modified(rev)),
        }
    }
    pub fn checks_revision(&self, key: &[u8]) -> bool {
        self.result == 0
            && self.target == 2
            && self.key == key
            && matches!(self.operand, Some(Target::Modified(revision)) if revision > 0)
    }
    pub fn value(key: &[u8], bytes: &[u8]) -> Self {
        Self {
            result: 0,
            target: 3,
            key: key.to_vec(),
            operand: Some(Target::Value(bytes.to_vec())),
        }
    }
}

#[derive(Clone, Message)]
pub(super) struct Txn {
    #[prost(message, repeated, tag = "1")]
    pub conditions: Vec<Compare>,
    #[prost(message, repeated, tag = "2")]
    pub ops: Vec<Op>,
    // Only an exact-key read set may run on a failed receipt compare.
    #[prost(message, repeated, tag = "3")]
    pub failure: Vec<Op>,
}

#[derive(Clone, Message)]
pub(super) struct TxnReply {
    #[prost(message, optional, tag = "1")]
    pub header: Option<Header>,
    #[prost(bool, tag = "2")]
    pub applied: bool,
    #[prost(message, repeated, tag = "3")]
    pub responses: Vec<Reply>,
}

#[derive(Clone, Message)]
pub(super) struct Reply {
    #[prost(oneof = "ResponseOp", tags = "1,2,3")]
    pub op: Option<ResponseOp>,
}

#[derive(Clone, Oneof)]
pub(super) enum ResponseOp {
    #[prost(message, tag = "1")]
    Read(Read),
    #[prost(message, tag = "2")]
    Written(Written),
    #[prost(message, tag = "3")]
    Deleted(Deleted),
}

#[derive(Clone, Message)]
pub(super) struct Read {
    #[prost(message, repeated, tag = "2")]
    pub rows: Vec<Entry>,
    #[prost(bool, tag = "3")]
    pub more: bool,
    #[prost(int64, tag = "4")]
    pub count: i64,
}

#[derive(Clone, Message)]
pub(super) struct Written {}

#[derive(Clone, Message)]
pub(super) struct Deleted {
    #[prost(int64, tag = "2")]
    pub deleted: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_preserves_the_zero_valued_union_member() {
        assert_eq!(Compare::missing(b"k").encode_to_vec(), b"\x1a\x01k\x20\x00");
        assert_eq!(
            Compare::revision(b"k", 3).encode_to_vec(),
            b"\x10\x02\x1a\x01k\x30\x03"
        );
        assert_eq!(
            Compare::value(b"k", b"v").encode_to_vec(),
            b"\x10\x03\x1a\x01k\x3a\x01v"
        );
    }

    #[test]
    fn delete_uses_only_the_exact_key_and_decodes_the_etcd_count() {
        let key = b"/forge/v1/d/0123456789abcdefghijklmnopqrstuv\0\0\0\0\0\0\x01\x02";
        assert_eq!(key.len(), 52);
        let mut expected = b"\x1a\x36\x0a\x34".to_vec();
        expected.extend_from_slice(key);
        assert_eq!(Op::delete(key.to_vec()).encode_to_vec(), expected);

        let reply = Reply::decode(b"\x1a\x02\x10\x01".as_slice()).unwrap();
        assert!(matches!(
            reply.op,
            Some(ResponseOp::Deleted(Deleted { deleted: 1 }))
        ));
        let reply = Reply::decode(b"\x1a\x00".as_slice()).unwrap();
        assert!(matches!(
            reply.op,
            Some(ResponseOp::Deleted(Deleted { deleted: 0 }))
        ));
    }
}
