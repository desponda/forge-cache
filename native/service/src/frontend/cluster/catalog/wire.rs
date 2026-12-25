//! Minimal client-side representation of the etcd v3 KV transaction and
//! linearizable membership APIs. Field numbers follow etcd v3.7.5
//! https://github.com/etcd-io/etcd/tree/v3.7.5/api/{etcdserverpb,mvccpb}.
//! Exact-key operations use the default range fields. Receipt paging adds a
//! bounded key range. No leases, serializable reads, historical reads, deletes
//! or recursive messages.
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
pub(super) struct Op {
    #[prost(oneof = "RequestOp", tags = "1,2")]
    pub op: Option<RequestOp>,
}

#[derive(Clone, Oneof)]
pub(super) enum RequestOp {
    #[prost(message, tag = "1")]
    Get(Range),
    #[prost(message, tag = "2")]
    Put(Put),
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
    #[prost(oneof = "ResponseOp", tags = "1,2")]
    pub op: Option<ResponseOp>,
}

#[derive(Clone, Oneof)]
pub(super) enum ResponseOp {
    #[prost(message, tag = "1")]
    Read(Read),
    #[prost(message, tag = "2")]
    Written(Written),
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
}
