//! KRPC 协议（BEP 5）：bencode over UDP 的事务式 RPC。
//!
//! 四个核心方法：
//! - `ping`：检查节点存活，交换 ID；
//! - `find_node`：查找指定 ID 的节点（返回最近 K 个）；
//! - `get_peers`：查询某 info_hash 的 peer 列表（或返回最近节点继续迭代）；
//! - `announce_peer`：宣告本端拥有某 info_hash 的数据（需 get_peers 获得的 token）。
//!
//! 事务 id（`t`）由发起方生成，响应必须回带相同的 t。
//! 消息字段：`y=d`（请求/响应）、`y=q`（查询）、`y=e`（错误）。

use std::collections::BTreeMap;
use std::net::SocketAddr;

use xfer_bencode::{decode, encode, Value};
use xfer_types::InfoHash;

use crate::node_id::NodeId;
use crate::routing_table::NodeEntry;

/// KRPC 错误。
#[derive(Debug, thiserror::Error)]
pub enum KrpcError {
    #[error("bencode 解析失败: {0}")]
    Bencode(String),
    #[error("消息格式非法: {0}")]
    Format(String),
    #[error("KRPC 错误响应: code={code} msg={msg}")]
    Remote { code: i64, msg: String },
    #[error("超时")]
    Timeout,
    #[error("事务 id 不匹配")]
    TidMismatch,
    #[error("网络错误: {0}")]
    Network(String),
}

/// compact peer 地址：6 字节（4 IP + 2 端口 BE）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerAddr {
    pub addr: SocketAddr,
}

/// 过滤明显不可路由/非单播的节点与 peer 地址：留在路由表或候选池里只会
/// 浪费查询/拨号名额（全零地址、广播、组播、文档保留段）。
fn usable_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            !v4.is_unspecified()
                && !v4.is_broadcast()
                && !v4.is_multicast()
                && !v4.is_documentation()
        }
        std::net::IpAddr::V6(v6) => !v6.is_unspecified() && !v6.is_multicast(),
    }
}

impl PeerAddr {
    /// 编码为 6 字节 IPv4 compact 格式。
    ///
    /// 仅适用于 IPv4 地址。IPv6 地址没有 IPv4 compact 表示，返回全零
    /// 占位（绝不能再把 0.0.0.0:port 当合法 IPv4 peer 发出去——接收方
    /// 会把 0.0.0.0 当成本机/自身地址去连接）；IPv6 必须使用 `peers6`。
    /// 需要区分“不可编码”的调用方应使用 [`Self::encode_compact_v4`]。
    pub fn encode_compact(&self) -> [u8; 6] {
        self.encode_compact_v4().unwrap_or([0u8; 6])
    }

    /// 仅 IPv4 可编码：IPv6 返回 `None`（由调用方放 peers6 / 跳过）。
    pub fn encode_compact_v4(&self) -> Option<[u8; 6]> {
        let std::net::IpAddr::V4(v4) = self.addr.ip() else {
            return None;
        };
        let mut out = [0u8; 6];
        out[0..4].copy_from_slice(&v4.octets());
        out[4..6].copy_from_slice(&self.addr.port().to_be_bytes());
        Some(out)
    }

    /// 从 6 字节 compact 解码（IPv4）。
    pub fn from_compact(data: &[u8]) -> Vec<PeerAddr> {
        let mut out = Vec::new();
        for c in data.chunks_exact(6) {
            let ip = [c[0], c[1], c[2], c[3]];
            let port = u16::from_be_bytes([c[4], c[5]]);
            let addr = std::net::IpAddr::V4(std::net::Ipv4Addr::from(ip));
            if port == 0 || !usable_ip(addr) {
                continue;
            }
            out.push(PeerAddr {
                addr: SocketAddr::new(addr, port),
            });
        }
        out
    }

    /// 从 18 字节 compact 解码（IPv6，每 18 字节 = 16 IP + 2 端口）。
    pub fn from_compact6(data: &[u8]) -> Vec<PeerAddr> {
        let mut out = Vec::new();
        for c in data.chunks_exact(18) {
            let mut ip = [0u8; 16];
            ip.copy_from_slice(&c[0..16]);
            let port = u16::from_be_bytes([c[16], c[17]]);
            let addr = std::net::IpAddr::V6(std::net::Ipv6Addr::from(ip));
            if port == 0 || !usable_ip(addr) {
                continue;
            }
            out.push(PeerAddr {
                addr: SocketAddr::new(addr, port),
            });
        }
        out
    }
}

/// compact 节点信息：26 字节（20 ID + 4 IP + 2 端口）。
///
/// 仅编码 IPv4 节点；IPv6 节点在 `nodes`（BEP 5，固定 26 字节 IPv4 compact）
/// 中没有表示，必须跳过（由 `nodes6` 字段承载）。此前把 IPv6 节点伪造成
/// 127.0.0.1 写进 nodes，会让远端把 127.0.0.1 当真实节点加入路由表。
pub fn encode_nodes_compact(nodes: &[NodeEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(nodes.len() * 26);
    for n in nodes {
        let std::net::IpAddr::V4(v4) = n.addr.ip() else {
            continue;
        };
        out.extend_from_slice(n.id.as_bytes());
        out.extend_from_slice(&v4.octets());
        out.extend_from_slice(&n.addr.port().to_be_bytes());
    }
    out
}

/// 从 compact nodes（26 字节/条）解码。
pub fn decode_nodes_compact(data: &[u8]) -> Vec<NodeEntry> {
    let mut out = Vec::new();
    for c in data.chunks_exact(26) {
        let mut id = [0u8; 20];
        id.copy_from_slice(&c[0..20]);
        let ip = [c[20], c[21], c[22], c[23]];
        let port = u16::from_be_bytes([c[24], c[25]]);
        let addr = std::net::IpAddr::V4(std::net::Ipv4Addr::from(ip));
        if port == 0 || !usable_ip(addr) {
            continue;
        }
        out.push(NodeEntry {
            id: NodeId::from_bytes(&id),
            addr: SocketAddr::new(addr, port),
        });
    }
    out
}

/// 从 compact nodes6（38 字节/条 = 20 ID + 16 IP + 2 端口）解码。
pub fn decode_nodes6_compact(data: &[u8]) -> Vec<NodeEntry> {
    let mut out = Vec::new();
    for c in data.chunks_exact(38) {
        let mut id = [0u8; 20];
        id.copy_from_slice(&c[0..20]);
        let mut ip = [0u8; 16];
        ip.copy_from_slice(&c[20..36]);
        let port = u16::from_be_bytes([c[36], c[37]]);
        let addr = std::net::IpAddr::V6(std::net::Ipv6Addr::from(ip));
        if port == 0 || !usable_ip(addr) {
            continue;
        }
        out.push(NodeEntry {
            id: NodeId::from_bytes(&id),
            addr: SocketAddr::new(addr, port),
        });
    }
    out
}

/// 编码 compact nodes6（38 字节/条）；非 IPv6 节点跳过（BEP 32）。
pub fn encode_nodes6_compact(nodes: &[NodeEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(nodes.len() * 38);
    for n in nodes {
        match n.addr {
            SocketAddr::V6(v6) => {
                out.extend_from_slice(n.id.as_bytes());
                out.extend_from_slice(&v6.ip().octets());
                out.extend_from_slice(&n.addr.port().to_be_bytes());
            }
            // IPv4 节点由 nodes 字段承载，这里略过
            SocketAddr::V4(_) => {}
        }
    }
    out
}

// ----------------------------------------------------------------------
// KRPC 消息编码
// ----------------------------------------------------------------------

/// 生成随机事务 id（2 字节）。
pub fn gen_tid() -> [u8; 2] {
    let mut buf = [0u8; 2];
    getrandom::fill(&mut buf).expect("系统随机源不可用");
    buf
}

/// 编码 ping 请求。
pub fn encode_ping(tid: &[u8; 2], our_id: &NodeId) -> Vec<u8> {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    encode_query(tid, b"ping", args)
}

/// 编码 find_node 请求。
pub fn encode_find_node(tid: &[u8; 2], our_id: &NodeId, target: &NodeId) -> Vec<u8> {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    args.insert(b"target".to_vec(), Value::Bytes(target.as_bytes().to_vec()));
    encode_query(tid, b"find_node", args)
}

/// 编码 get_peers 请求。
pub fn encode_get_peers(tid: &[u8; 2], our_id: &NodeId, info_hash: &InfoHash) -> Vec<u8> {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    args.insert(
        b"info_hash".to_vec(),
        Value::Bytes(info_hash.as_bytes().to_vec()),
    );
    encode_query(tid, b"get_peers", args)
}

/// 编码 announce_peer 请求。
pub fn encode_announce_peer(
    tid: &[u8; 2],
    our_id: &NodeId,
    info_hash: &InfoHash,
    port: u16,
    token: &[u8],
    implied_port: bool,
) -> Vec<u8> {
    let mut args = BTreeMap::new();
    args.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    args.insert(
        b"info_hash".to_vec(),
        Value::Bytes(info_hash.as_bytes().to_vec()),
    );
    // implied_port=true 时对端应从 UDP 源地址取端口（穿透 NAT）
    args.insert(
        b"implied_port".to_vec(),
        Value::Int(if implied_port { 1 } else { 0 }),
    );
    args.insert(b"port".to_vec(), Value::Int(port as i64));
    args.insert(b"token".to_vec(), Value::Bytes(token.to_vec()));
    encode_query(tid, b"announce_peer", args)
}

fn encode_query(tid: &[u8; 2], method: &[u8], args: BTreeMap<Vec<u8>, Value>) -> Vec<u8> {
    let mut top = BTreeMap::new();
    top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
    top.insert(b"y".to_vec(), Value::Bytes(b"q".to_vec()));
    top.insert(b"q".to_vec(), Value::Bytes(method.to_vec()));
    top.insert(b"a".to_vec(), Value::Dict(args));
    encode(&Value::Dict(top))
}

// ----------------------------------------------------------------------
// KRPC 响应解析
// ----------------------------------------------------------------------

/// get_peers 响应：或返回 peers，或返回 nodes（继续迭代）。
#[derive(Debug, Clone)]
pub struct GetPeersResponse {
    /// 对端节点 ID（响应中的 id 字段）。
    pub responder_id: NodeId,
    /// token（用于 announce_peer）。
    pub token: Vec<u8>,
    /// Some(peers) = 直接获得 peer 列表；None = 需继续迭代 nodes。
    pub peers: Option<Vec<PeerAddr>>,
    /// 最近节点列表（peers 为 None 时用于继续查找）。
    pub nodes: Vec<NodeEntry>,
}

/// find_node / ping 响应的通用解析结果。
#[derive(Debug, Clone)]
pub struct NodeResponse {
    /// 对端节点 ID。
    pub responder_id: NodeId,
    /// 返回的最近节点列表。
    pub nodes: Vec<NodeEntry>,
    /// 可选 token（get_peers 响应才有）。
    #[allow(dead_code)]
    pub token: Option<Vec<u8>>,
}

/// 解析 KRPC 响应消息（匹配给定 tid）。
pub fn parse_response(data: &[u8], expected_tid: &[u8; 2]) -> Result<NodeResponse, KrpcError> {
    let v = decode(data).map_err(|e| KrpcError::Bencode(e.to_string()))?;
    let d = v
        .as_dict()
        .ok_or_else(|| KrpcError::Format("响应顶层必须是字典".into()))?;

    // 校验事务 id
    let t = d
        .get(b"t".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("响应缺少 t 字段".into()))?;
    if t != expected_tid {
        return Err(KrpcError::TidMismatch);
    }

    // 检查 y 字段
    match d.get(b"y".as_slice()).and_then(Value::as_str) {
        Some("r") => {}
        Some("e") => {
            // 错误响应：e = [code, message]
            if let Some(err) = d.get(b"e".as_slice()).and_then(Value::as_list) {
                if err.len() >= 2 {
                    let code = err[0].as_int().unwrap_or(203);
                    let msg = err[1]
                        .as_str()
                        .or_else(|| {
                            err[1]
                                .as_bytes()
                                .map(|b| std::str::from_utf8(b).unwrap_or(""))
                        })
                        .unwrap_or("未知错误")
                        .to_string();
                    return Err(KrpcError::Remote { code, msg });
                }
            }
            return Err(KrpcError::Remote {
                code: 203,
                msg: "未知错误".into(),
            });
        }
        _ => return Err(KrpcError::Format("响应 y 字段非法".into())),
    }

    let r = d
        .get(b"r".as_slice())
        .and_then(Value::as_dict)
        .ok_or_else(|| KrpcError::Format("响应缺少 r 字段".into()))?;

    let id_bytes = r
        .get(b"id".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("响应缺少 id 字段".into()))?;
    if id_bytes.len() != 20 {
        return Err(KrpcError::Format("响应 id 长度非法".into()));
    }
    let mut id_arr = [0u8; 20];
    id_arr.copy_from_slice(id_bytes);
    let responder_id = NodeId::from_bytes(&id_arr);

    let token = r
        .get(b"token".as_slice())
        .and_then(Value::as_bytes)
        .map(|b| b.to_vec());

    let nodes = decode_nodes_field(r);

    Ok(NodeResponse {
        responder_id,
        nodes,
        token,
    })
}

/// 解析响应里的节点字段：`nodes`（IPv4 compact）+ `nodes6`（IPv6 compact，
/// BEP 32）。合并为一个列表，调用方无需区分地址族。
fn decode_nodes_field(r: &BTreeMap<Vec<u8>, Value>) -> Vec<NodeEntry> {
    let mut nodes = Vec::new();
    if let Some(n) = r.get(b"nodes".as_slice()).and_then(Value::as_bytes) {
        nodes.extend(decode_nodes_compact(n));
    }
    if let Some(n6) = r.get(b"nodes6".as_slice()).and_then(Value::as_bytes) {
        nodes.extend(decode_nodes6_compact(n6));
    }
    nodes
}

/// 解析 get_peers 专用的响应（同时检查 peers/nodes 分支）。
pub fn parse_get_peers_response(
    data: &[u8],
    expected_tid: &[u8; 2],
) -> Result<GetPeersResponse, KrpcError> {
    let v = decode(data).map_err(|e| KrpcError::Bencode(e.to_string()))?;
    let d = v
        .as_dict()
        .ok_or_else(|| KrpcError::Format("响应顶层必须是字典".into()))?;

    let t = d
        .get(b"t".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("响应缺少 t 字段".into()))?;
    if t != expected_tid {
        return Err(KrpcError::TidMismatch);
    }

    match d.get(b"y".as_slice()).and_then(Value::as_str) {
        Some("r") => {}
        Some("e") => {
            if let Some(err) = d.get(b"e".as_slice()).and_then(Value::as_list) {
                if err.len() >= 2 {
                    let code = err[0].as_int().unwrap_or(203);
                    let msg = err[1].as_str().unwrap_or("未知错误").to_string();
                    return Err(KrpcError::Remote { code, msg });
                }
            }
            return Err(KrpcError::Remote {
                code: 203,
                msg: "未知错误".into(),
            });
        }
        _ => return Err(KrpcError::Format("响应 y 字段非法".into())),
    }

    let r = d
        .get(b"r".as_slice())
        .and_then(Value::as_dict)
        .ok_or_else(|| KrpcError::Format("响应缺少 r 字段".into()))?;

    let id_bytes = r
        .get(b"id".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("响应缺少 id 字段".into()))?;
    if id_bytes.len() != 20 {
        return Err(KrpcError::Format("响应 id 长度非法".into()));
    }
    let mut id_arr = [0u8; 20];
    id_arr.copy_from_slice(id_bytes);
    let responder_id = NodeId::from_bytes(&id_arr);

    let token = r
        .get(b"token".as_slice())
        .and_then(Value::as_bytes)
        .map(|b| b.to_vec())
        .unwrap_or_default();

    // 检查 peers（value 或 bytes）
    let mut peers = match r.get(b"values".as_slice()) {
        Some(Value::List(items)) => {
            let mut peers = Vec::new();
            for it in items {
                if let Some(b) = it.as_bytes() {
                    // 6 字节 IPv4 或 18 字节 IPv6
                    if b.len() == 6 {
                        peers.extend_from_slice(&PeerAddr::from_compact(b));
                    } else if b.len() == 18 {
                        peers.extend_from_slice(&PeerAddr::from_compact6(b));
                    }
                }
            }
            Some(peers)
        }
        // 兼容部分实现：peers 字段
        Some(Value::Bytes(b)) if !b.is_empty() && b.len() % 6 == 0 => Some(PeerAddr::from_compact(b)),
        _ => None,
    };
    // BEP 32：peers6（18 字节/条 compact）单独字段，与 values 合并
    let peers6: Vec<PeerAddr> = match r.get(b"peers6".as_slice()) {
        Some(Value::Bytes(b)) if !b.is_empty() && b.len() % 18 == 0 => PeerAddr::from_compact6(b),
        Some(Value::List(items)) => {
            let mut out = Vec::new();
            for b in items.iter().filter_map(Value::as_bytes) {
                if b.len() == 18 {
                    out.extend(PeerAddr::from_compact6(b));
                }
            }
            out
        }
        _ => Vec::new(),
    };
    if !peers6.is_empty() {
        peers.get_or_insert_with(Vec::new).extend(peers6);
    }

    let nodes = decode_nodes_field(r);

    Ok(GetPeersResponse {
        responder_id,
        token,
        peers,
        nodes,
    })
}

/// 解析收到的查询消息（用于处理来自其他节点的请求）。
#[derive(Debug, Clone)]
pub enum IncomingQuery {
    Ping {
        tid: Vec<u8>,
        id: NodeId,
    },
    FindNode {
        tid: Vec<u8>,
        id: NodeId,
        target: NodeId,
    },
    GetPeers {
        tid: Vec<u8>,
        id: NodeId,
        info_hash: InfoHash,
    },
    AnnouncePeer {
        tid: Vec<u8>,
        id: NodeId,
        info_hash: InfoHash,
        port: Option<u16>,
        implied_port: bool,
        token: Vec<u8>,
    },
}

/// 解析来自其他节点的查询消息。
pub fn parse_query(data: &[u8]) -> Result<IncomingQuery, KrpcError> {
    let v = decode(data).map_err(|e| KrpcError::Bencode(e.to_string()))?;
    let d = v
        .as_dict()
        .ok_or_else(|| KrpcError::Format("消息顶层必须是字典".into()))?;

    let tid = d
        .get(b"t".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("消息缺少 t 字段".into()))?
        .to_vec();

    let y = d
        .get(b"y".as_slice())
        .and_then(Value::as_str)
        .ok_or_else(|| KrpcError::Format("消息缺少 y 字段".into()))?;

    if y != "q" {
        return Err(KrpcError::Format(format!(
            "仅处理查询消息(y=q)，收到 y={y}"
        )));
    }

    let q = d
        .get(b"q".as_slice())
        .and_then(Value::as_str)
        .ok_or_else(|| KrpcError::Format("消息缺少 q 字段".into()))?;

    let a = d
        .get(b"a".as_slice())
        .and_then(Value::as_dict)
        .ok_or_else(|| KrpcError::Format("消息缺少 a 字段".into()))?;

    let id_bytes = a
        .get(b"id".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| KrpcError::Format("查询缺少 id 参数".into()))?;
    if id_bytes.len() != 20 {
        return Err(KrpcError::Format("查询 id 长度非法".into()));
    }
    let mut id_arr = [0u8; 20];
    id_arr.copy_from_slice(id_bytes);

    match q {
        "ping" => Ok(IncomingQuery::Ping {
            tid,
            id: NodeId::from_bytes(&id_arr),
        }),
        "find_node" => {
            let target_bytes = a
                .get(b"target".as_slice())
                .and_then(Value::as_bytes)
                .ok_or_else(|| KrpcError::Format("find_node 缺少 target 参数".into()))?;
            if target_bytes.len() != 20 {
                return Err(KrpcError::Format("find_node target 长度非法".into()));
            }
            let mut target_arr = [0u8; 20];
            target_arr.copy_from_slice(target_bytes);
            Ok(IncomingQuery::FindNode {
                tid,
                id: NodeId::from_bytes(&id_arr),
                target: NodeId::from_bytes(&target_arr),
            })
        }
        "get_peers" => {
            let ih_bytes = a
                .get(b"info_hash".as_slice())
                .and_then(Value::as_bytes)
                .ok_or_else(|| KrpcError::Format("get_peers 缺少 info_hash 参数".into()))?;
            if ih_bytes.len() != 20 {
                return Err(KrpcError::Format("get_peers info_hash 长度非法".into()));
            }
            let mut ih_arr = [0u8; 20];
            ih_arr.copy_from_slice(ih_bytes);
            Ok(IncomingQuery::GetPeers {
                tid,
                id: NodeId::from_bytes(&id_arr),
                info_hash: InfoHash::from_bytes(&ih_arr),
            })
        }
        "announce_peer" => {
            let ih_bytes = a
                .get(b"info_hash".as_slice())
                .and_then(Value::as_bytes)
                .ok_or_else(|| KrpcError::Format("announce_peer 缺少 info_hash 参数".into()))?;
            if ih_bytes.len() != 20 {
                return Err(KrpcError::Format("announce_peer info_hash 长度非法".into()));
            }
            let mut ih_arr = [0u8; 20];
            ih_arr.copy_from_slice(ih_bytes);
            let port = a
                .get(b"port".as_slice())
                .and_then(Value::as_int)
                .filter(|&p| p > 0 && p <= 65535)
                .map(|p| p as u16);
            let implied_port = a
                .get(b"implied_port".as_slice())
                .and_then(Value::as_int)
                .map(|n| n != 0)
                .unwrap_or(false);
            let token = a
                .get(b"token".as_slice())
                .and_then(Value::as_bytes)
                .map(|b| b.to_vec())
                .unwrap_or_default();
            Ok(IncomingQuery::AnnouncePeer {
                tid,
                id: NodeId::from_bytes(&id_arr),
                info_hash: InfoHash::from_bytes(&ih_arr),
                port,
                implied_port,
                token,
            })
        }
        _ => Err(KrpcError::Format(format!("未知查询方法: {q}"))),
    }
}

/// 编码 ping/find_node/get_peers 响应（用于回应其他节点）。
pub fn encode_response(
    tid: &[u8],
    our_id: &NodeId,
    nodes: &[NodeEntry],
    token: Option<&[u8]>,
) -> Vec<u8> {
    encode_response_v6(tid, our_id, nodes, &[], token)
}

/// 编码响应（BEP 32：给 IPv6 请求方附带回 `nodes6`）。
///
/// `nodes6` 中的 IPv6 节点写入 r.nodes6（38 字节/条 compact）；`nodes`
/// 仍按 IPv4 compact（26 字节/条）编码，非 IPv4 项跳过。
pub fn encode_response_v6(
    tid: &[u8],
    our_id: &NodeId,
    nodes: &[NodeEntry],
    nodes6: &[NodeEntry],
    token: Option<&[u8]>,
) -> Vec<u8> {
    let mut r = BTreeMap::new();
    r.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    if !nodes.is_empty() {
        r.insert(b"nodes".to_vec(), Value::Bytes(encode_nodes_compact(nodes)));
    }
    if !nodes6.is_empty() {
        let compact = encode_nodes6_compact(nodes6);
        if !compact.is_empty() {
            r.insert(b"nodes6".to_vec(), Value::Bytes(compact));
        }
    }
    if let Some(t) = token {
        r.insert(b"token".to_vec(), Value::Bytes(t.to_vec()));
    }
    let mut top = BTreeMap::new();
    top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
    top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
    top.insert(b"r".to_vec(), Value::Dict(r));
    encode(&Value::Dict(top))
}

/// 编码 get_peers 响应（带 peers）。
///
/// BEP 5/BEP 32：`values` 字段是 6 字节 IPv4 compact，`peers6` 是
/// 18 字节 IPv6 compact。IPv6 peer 一律走 `peers6`——此前统一经
/// [`PeerAddr::encode_compact`] 编进 `values`，IPv6 地址的 4 个 IP 字节
/// 被填成 0，于是对外发出 `0.0.0.0:port`（端口非 0 能过接收侧过滤），
/// 拿到它的客户端会对 0.0.0.0 发起连接（本机自身）。
pub fn encode_get_peers_response_with_peers(
    tid: &[u8],
    our_id: &NodeId,
    peers: &[PeerAddr],
    token: &[u8],
) -> Vec<u8> {
    encode_get_peers_response_full(tid, our_id, peers, &[], &[], token)
}

/// 编码完整 get_peers 响应：同时携带 peers 与最近节点（BEP 5 允许
/// `values`/`peers6` 与 `nodes`/`nodes6` 共存）。
///
/// 此前有 known peer 时只回 peers、不回 nodes，请求方拿到一批 peer 后
/// 就失去继续向更近节点扩散的线索；带上最近节点既不妨碍对端立即使用
/// peers，也能让迭代查找继续向网络深处扩展（冷门种子/多源 peer 发现）。
pub fn encode_get_peers_response_full(
    tid: &[u8],
    our_id: &NodeId,
    peers: &[PeerAddr],
    nodes: &[NodeEntry],
    nodes6: &[NodeEntry],
    token: &[u8],
) -> Vec<u8> {
    let mut r = BTreeMap::new();
    r.insert(b"id".to_vec(), Value::Bytes(our_id.as_bytes().to_vec()));
    let values: Vec<Value> = peers
        .iter()
        .filter_map(|p| p.encode_compact_v4())
        .map(|b| Value::Bytes(b.to_vec()))
        .collect();
    if !values.is_empty() {
        r.insert(b"values".to_vec(), Value::List(values));
    }
    let peers6 = encode_peers6_compact(peers);
    if !peers6.is_empty() {
        r.insert(b"peers6".to_vec(), Value::Bytes(peers6));
    }
    if !nodes.is_empty() {
        let compact = encode_nodes_compact(nodes);
        if !compact.is_empty() {
            r.insert(b"nodes".to_vec(), Value::Bytes(compact));
        }
    }
    if !nodes6.is_empty() {
        let compact = encode_nodes6_compact(nodes6);
        if !compact.is_empty() {
            r.insert(b"nodes6".to_vec(), Value::Bytes(compact));
        }
    }
    r.insert(b"token".to_vec(), Value::Bytes(token.to_vec()));
    let mut top = BTreeMap::new();
    top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
    top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
    top.insert(b"r".to_vec(), Value::Dict(r));
    encode(&Value::Dict(top))
}

/// peers6 compact：每 18 字节 = 16 字节 IPv6 + 2 字节端口（BE）。
/// 非 IPv6 项跳过；全无 IPv6 时返回空（调用方据此不写该字段）。
fn encode_peers6_compact(peers: &[PeerAddr]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in peers {
        let std::net::IpAddr::V6(v6) = p.addr.ip() else {
            continue;
        };
        out.extend_from_slice(&v6.octets());
        out.extend_from_slice(&p.addr.port().to_be_bytes());
    }
    out
}

/// 编码错误响应。
pub fn encode_error(tid: &[u8], code: i64, msg: &str) -> Vec<u8> {
    let mut top = BTreeMap::new();
    top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
    top.insert(b"y".to_vec(), Value::Bytes(b"e".to_vec()));
    top.insert(
        b"e".to_vec(),
        Value::List(vec![
            Value::Int(code),
            Value::Bytes(msg.as_bytes().to_vec()),
        ]),
    );
    encode(&Value::Dict(top))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(dead_code)]
    fn test_node(seed: &str, port: u16) -> NodeEntry {
        NodeEntry {
            id: NodeId::from_hex(&format!("{:040x}", seed.len() as u64 * port as u64)).unwrap(),
            addr: format!("127.0.0.1:{port}").parse().unwrap(),
        }
    }

    #[test]
    fn ping_roundtrip() {
        let our = NodeId::random();
        let tid = gen_tid();
        let wire = encode_ping(&tid, &our);
        assert!(!wire.is_empty());

        // 模拟对端响应
        let mut r = BTreeMap::new();
        r.insert(b"id".to_vec(), Value::Bytes(our.as_bytes().to_vec()));
        let mut top = BTreeMap::new();
        top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
        top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        top.insert(b"r".to_vec(), Value::Dict(r));
        let resp = encode(&Value::Dict(top));

        let parsed = parse_response(&resp, &tid).unwrap();
        assert_eq!(parsed.responder_id, our);
    }

    #[test]
    fn compact_nodes_roundtrip() {
        let nodes: Vec<NodeEntry> = (0..8)
            .map(|i| {
                let mut id = [0u8; 20];
                id[0] = i;
                NodeEntry {
                    id: NodeId::from_bytes(&id),
                    addr: format!("10.0.0.{i}:6881").parse().unwrap(),
                }
            })
            .collect();

        let wire = encode_nodes_compact(&nodes);
        assert_eq!(wire.len(), 26 * 8);
        let decoded = decode_nodes_compact(&wire);
        assert_eq!(decoded.len(), 8);
        for (orig, dec) in nodes.iter().zip(&decoded) {
            assert_eq!(orig.id, dec.id);
            assert_eq!(orig.addr, dec.addr);
        }
    }

    #[test]
    fn get_peers_full_response_carries_peers_and_nodes() {
        let tid = gen_tid();
        let our = NodeId::random();
        let peer = PeerAddr {
            addr: "1.2.3.4:6881".parse().unwrap(),
        };
        let v4node = NodeEntry {
            id: NodeId::from_bytes(&[3; 20]),
            addr: "10.0.0.3:6881".parse().unwrap(),
        };
        let v6node = NodeEntry {
            id: NodeId::from_bytes(&[4; 20]),
            addr: "[2001:db8::4]:6881".parse().unwrap(),
        };
        let wire = encode_get_peers_response_full(
            &tid,
            &our,
            std::slice::from_ref(&peer),
            std::slice::from_ref(&v4node),
            std::slice::from_ref(&v6node),
            b"tok",
        );
        let parsed = parse_get_peers_response(&wire, &tid).unwrap();
        assert_eq!(parsed.peers.unwrap().len(), 1);
        assert_eq!(parsed.nodes.len(), 2);
        assert!(parsed.nodes.iter().any(|n| n.id == v4node.id));
        assert!(parsed.nodes.iter().any(|n| n.id == v6node.id));
    }

    #[test]
    fn compact_nodes_skips_ipv6_and_nodes6_is_separate() {
        let nodes = vec![
            NodeEntry {
                id: NodeId::from_bytes(&[1; 20]),
                addr: "10.0.0.1:6881".parse().unwrap(),
            },
            NodeEntry {
                id: NodeId::from_bytes(&[2; 20]),
                addr: "[2001:db8::2]:6881".parse().unwrap(),
            },
        ];
        let wire = encode_nodes_compact(&nodes);
        assert_eq!(wire.len(), 26, "nodes 字段只允许 IPv4 compact（26 字节/条）");
        let decoded = decode_nodes_compact(&wire);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].addr, "10.0.0.1:6881".parse::<SocketAddr>().unwrap());
    }

    #[test]
    fn compact_peer_ipv6_does_not_leak_port_as_ipv4() {
        let p = PeerAddr {
            addr: "[2001:db8::5]:6882".parse().unwrap(),
        };
        assert!(p.encode_compact_v4().is_none());
        assert_eq!(p.encode_compact(), [0u8; 6]);
    }

    #[test]
    fn compact_peers_decode() {
        // 127.0.0.1:6881
        let data = [127, 0, 0, 1, 0x1A, 0xE1];
        let peers = PeerAddr::from_compact(&data);
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].addr, "127.0.0.1:6881".parse().unwrap());
    }

    #[test]
    fn tid_mismatch_detected() {
        let tid = gen_tid();
        let wrong = [tid[0] ^ 0xFF, tid[1] ^ 0xFF];
        let mut r = BTreeMap::new();
        r.insert(
            b"id".to_vec(),
            Value::Bytes(NodeId::random().as_bytes().to_vec()),
        );
        let mut top = BTreeMap::new();
        top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
        top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        top.insert(b"r".to_vec(), Value::Dict(r));
        let resp = encode(&Value::Dict(top));

        assert!(parse_response(&resp, &wrong).is_err());
    }

    #[test]
    fn get_peers_response_with_peers() {
        let tid = gen_tid();
        let our = NodeId::random();
        let peer = PeerAddr {
            addr: "192.168.1.1:51413".parse().unwrap(),
        };
        let token = b"tok123".to_vec();
        let resp =
            encode_get_peers_response_with_peers(&tid, &our, std::slice::from_ref(&peer), &token);
        let parsed = parse_get_peers_response(&resp, &tid).unwrap();
        assert_eq!(parsed.responder_id, our);
        assert_eq!(parsed.token, token);
        assert!(parsed.peers.is_some());
        assert_eq!(parsed.peers.as_ref().unwrap()[0].addr, peer.addr);
        assert!(parsed.nodes.is_empty());
    }

    #[test]
    fn get_peers_response_with_nodes() {
        let tid = gen_tid();
        let our = NodeId::random();
        let nodes: Vec<NodeEntry> = (0..3)
            .map(|i| {
                let mut id = [0u8; 20];
                id[0] = i + 1;
                NodeEntry {
                    id: NodeId::from_bytes(&id),
                    addr: format!("10.0.0.{i}:6881").parse().unwrap(),
                }
            })
            .collect();
        let token = b"tok".to_vec();
        let resp = encode_response(&tid, &our, &nodes, Some(&token));
        let parsed = parse_get_peers_response(&resp, &tid).unwrap();
        assert!(parsed.peers.is_none());
        assert_eq!(parsed.nodes.len(), 3);
        assert_eq!(parsed.token, token);
    }

    #[test]
    fn announce_peer_encoding() {
        let tid = gen_tid();
        let our = NodeId::random();
        let ih = InfoHash::from_bytes(&[0xAB; 20]);
        let token = b"tok".to_vec();
        let wire = encode_announce_peer(&tid, &our, &ih, 6881, &token, false);
        // 验证可被 parse_query 解析
        let parsed = parse_query(&wire).unwrap();
        match parsed {
            IncomingQuery::AnnouncePeer {
                info_hash, port, ..
            } => {
                assert_eq!(info_hash, ih);
                assert_eq!(port, Some(6881));
            }
            _ => panic!("应为 AnnouncePeer"),
        }
    }

    #[test]
    fn error_response_parsed() {
        let tid = gen_tid();
        let err = encode_error(&tid, 203, "Server Error");
        let result = parse_response(&err, &tid);
        match result {
            Err(KrpcError::Remote { code, msg }) => {
                assert_eq!(code, 203);
                assert_eq!(msg, "Server Error");
            }
            _ => panic!("应为 Remote 错误"),
        }
    }

    #[test]
    fn query_parsing_all_types() {
        let tid = gen_tid();
        let our = NodeId::random();
        let target = NodeId::random();
        let ih = InfoHash::from_bytes(&[0xCD; 20]);

        // ping
        let wire = encode_ping(&tid, &our);
        assert!(matches!(
            parse_query(&wire).unwrap(),
            IncomingQuery::Ping { .. }
        ));

        // find_node
        let wire = encode_find_node(&tid, &our, &target);
        match parse_query(&wire).unwrap() {
            IncomingQuery::FindNode { target: t, .. } => assert_eq!(t, target),
            _ => panic!("应为 FindNode"),
        }

        // get_peers
        let wire = encode_get_peers(&tid, &our, &ih);
        match parse_query(&wire).unwrap() {
            IncomingQuery::GetPeers { info_hash: h, .. } => assert_eq!(h, ih),
            _ => panic!("应为 GetPeers"),
        }
    }

    // ------------------------------------------------------------------
    // BEP 32（DHT over IPv6）
    // ------------------------------------------------------------------

    #[test]
    fn nodes6_compact_roundtrip() {
        let nodes = vec![
            NodeEntry {
                id: NodeId::from_bytes(&[7; 20]),
                addr: "[2001:db8::1]:6881".parse().unwrap(),
            },
            NodeEntry {
                id: NodeId::from_bytes(&[8; 20]),
                addr: "[::1]:49001".parse().unwrap(),
            },
            // IPv4 节点不参与 nodes6 编码
            NodeEntry {
                id: NodeId::from_bytes(&[9; 20]),
                addr: "127.0.0.1:6881".parse().unwrap(),
            },
        ];
        let compact = encode_nodes6_compact(&nodes);
        assert_eq!(compact.len(), 38 * 2, "只应编码两个 IPv6 节点");
        let back = decode_nodes6_compact(&compact);
        assert_eq!(back.len(), 2);
        assert_eq!(back[0].id, nodes[0].id);
        assert_eq!(back[0].addr, nodes[0].addr);
        assert_eq!(back[1].addr, nodes[1].addr);
    }

    #[test]
    fn response_with_nodes6_is_parsed() {
        let tid = gen_tid();
        let our = NodeId::random();
        let v4 = vec![NodeEntry {
            id: NodeId::from_bytes(&[1; 20]),
            addr: "127.0.0.1:7001".parse().unwrap(),
        }];
        let v6 = vec![NodeEntry {
            id: NodeId::from_bytes(&[2; 20]),
            addr: "[2001:db8::2]:7002".parse().unwrap(),
        }];
        let wire = encode_response_v6(&tid, &our, &v4, &v6, Some(b"tok"));
        let parsed = parse_response(&wire, &tid).unwrap();
        // 两种地址族的节点都进入同一列表（调用方无需区分）
        assert_eq!(parsed.nodes.len(), 2);
        assert!(parsed.nodes.iter().any(|n| n.addr.is_ipv6()));
        assert!(parsed.nodes.iter().any(|n| n.addr.is_ipv4()));
        assert_eq!(parsed.token.as_deref(), Some(&b"tok"[..]));

        // 无 v6 节点时不写 nodes6 字段（保持纯 v4 报文形状）
        let wire = encode_response_v6(&tid, &our, &v4, &[], None);
        let parsed = parse_response(&wire, &tid).unwrap();
        assert_eq!(parsed.nodes.len(), 1);
        assert!(parsed.nodes[0].addr.is_ipv4());
    }

    /// IPv6 peer 不得被编成 `0.0.0.0` 混进 `values`（BEP 5 的 values 只有
    /// 6 字节 IPv4 compact），必须走 `peers6`。
    ///
    /// 回归点：此前所有 peer 统一经 `encode_compact`，IPv6 的 4 个 IP 字节
    /// 被填 0 → 对外发出 `0.0.0.0:port`。端口非 0 能过接收侧过滤，拿到它的
    /// 客户端会把 0.0.0.0 当 peer 去连（连自己）。
    #[test]
    fn get_peers_response_keeps_ipv6_out_of_values() {
        let tid = gen_tid();
        let our = NodeId::random();
        let peers = vec![
            PeerAddr {
                addr: "1.2.3.4:6881".parse().unwrap(),
            },
            PeerAddr {
                addr: "[2001:db8::5]:6882".parse().unwrap(),
            },
        ];
        let wire = encode_get_peers_response_with_peers(&tid, &our, &peers, b"tok");
        let v = decode(&wire).unwrap();
        let r = v.as_dict().unwrap().get(b"r".as_slice()).unwrap();
        let rd = r.as_dict().unwrap();

        let values = rd.get(b"values".as_slice()).unwrap().as_list().unwrap();
        assert_eq!(values.len(), 1, "values 只应含 IPv4 peer");
        let c = values[0].as_bytes().unwrap();
        assert_eq!(&c[0..4], &[1, 2, 3, 4]);
        assert_ne!(&c[0..4], &[0, 0, 0, 0], "不得把 IPv6 编成 0.0.0.0");

        let peers6 = rd
            .get(b"peers6".as_slice())
            .expect("IPv6 peer 必须走 peers6 字段")
            .as_bytes()
            .unwrap();
        assert_eq!(peers6.len(), 18);
        assert_eq!(&peers6[..16], &"2001:db8::5".parse::<std::net::Ipv6Addr>().unwrap().octets());
        assert_eq!(u16::from_be_bytes([peers6[16], peers6[17]]), 6882);

        // 往返：解析回来应同时看到 v4 与 v6 peer
        let parsed = parse_get_peers_response(&wire, &tid).unwrap();
        let got = parsed.peers.expect("应有 peer");
        assert_eq!(got.len(), 2);
        assert!(got.iter().any(|p| p.addr.is_ipv4()));
        assert!(got.iter().any(|p| p.addr.is_ipv6()));
    }

    #[test]
    fn get_peers_response_parses_peers6_field() {
        let tid = gen_tid();
        let our = NodeId::random();
        // 手工构造 peers6 compact（18 字节）
        let mut c = Vec::new();
        c.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
        c.extend_from_slice(&51413u16.to_be_bytes());
        let mut r = BTreeMap::new();
        r.insert(b"id".to_vec(), Value::Bytes(our.as_bytes().to_vec()));
        r.insert(b"token".to_vec(), Value::Bytes(b"t6".to_vec()));
        r.insert(b"peers6".to_vec(), Value::Bytes(c.clone()));
        let mut top = BTreeMap::new();
        top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
        top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        top.insert(b"r".to_vec(), Value::Dict(r));
        let wire = encode(&Value::Dict(top));

        let parsed = parse_get_peers_response(&wire, &tid).unwrap();
        let peers = parsed.peers.expect("peers6 应被解析为 peer 列表");
        assert_eq!(peers.len(), 1);
        assert!(peers[0].addr.is_ipv6());
        assert_eq!(peers[0].addr.port(), 51413);
        assert_eq!(parsed.token, b"t6".to_vec());
    }

    #[test]
    fn get_peers_response_merges_values_and_peers6() {
        let tid = gen_tid();
        let our = NodeId::random();
        let mut v6 = vec![0u8; 18];
        v6[15] = 1; // ::1
        v6[16] = 0xC8;
        v6[17] = 0xB5; // 51381
        let mut r = BTreeMap::new();
        r.insert(b"id".to_vec(), Value::Bytes(our.as_bytes().to_vec()));
        r.insert(
            b"values".to_vec(),
            Value::List(vec![Value::Bytes(vec![127, 0, 0, 1, 0xD0, 0x01])]),
        );
        r.insert(b"peers6".to_vec(), Value::Bytes(v6));
        let mut top = BTreeMap::new();
        top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
        top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        top.insert(b"r".to_vec(), Value::Dict(r));
        let wire = encode(&Value::Dict(top));

        let parsed = parse_get_peers_response(&wire, &tid).unwrap();
        let peers = parsed.peers.unwrap();
        assert_eq!(peers.len(), 2);
        assert_eq!(peers.iter().filter(|p| p.addr.is_ipv6()).count(), 1);
        assert_eq!(peers.iter().filter(|p| p.addr.is_ipv4()).count(), 1);
    }
}
