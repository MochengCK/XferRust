//! UDP tracker 协议（BEP 15）。
//!
//! 协议：connect → announce/scrape，基于 UDP。
//! 重发策略（§7.7）：5s 首次重发、10s 放弃。
//! connect 响应 connection_id 有效期 60s（BEP 15 建议）。

use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::time::timeout;
use xfer_types::{InfoHash, PeerId};

/// UDP tracker 事件类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum UdpEvent {
    None = 0,
    Completed = 1,
    Started = 2,
    Stopped = 3,
}

/// announce 请求参数。
#[derive(Debug, Clone)]
pub struct UdpAnnounceRequest {
    pub info_hash: InfoHash,
    pub peer_id: PeerId,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: UdpEvent,
    pub numwant: u32,
}

/// announce 响应。
#[derive(Debug, Clone, Default)]
pub struct UdpTrackerResponse {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    pub peers: Vec<SocketAddr>,
}

/// UDP tracker 错误。
#[derive(Debug, thiserror::Error)]
pub enum UdpTrackerError {
    #[error("网络错误: {0}")]
    Network(String),
    #[error("协议错误: {0}")]
    Protocol(String),
    #[error("超时（10s 内无响应）")]
    Timeout,
    #[error("tracker 返回错误: {0}")]
    TrackerError(String),
}

/// action 常量（BEP 15）。
const ACTION_CONNECT: u32 = 0;
const ACTION_ANNOUNCE: u32 = 1;
#[allow(dead_code)]
const ACTION_SCRAPE: u32 = 2;
const ACTION_ERROR: u32 = 3;

/// connection_id 有效期。
const CONNECTION_ID_TTL: Duration = Duration::from_secs(60);

/// UDP tracker 客户端。
pub struct UdpTracker {
    socket: UdpSocket,
    /// socket 是否为 IPv6（双栈绑定）：发往 IPv4 tracker 前必须转
    /// v4-mapped，否则 sendto 因地址族不匹配失败（EINVAL）。
    v6_socket: bool,
    /// connection_id 缓存：(tracker_addr, id, 过期时间)。
    connection_id: Option<(SocketAddr, u64, Instant)>,
}

/// 规范化地址用于来源比对：双栈 socket 上 IPv4 来源会呈现 v4-mapped，
/// 与 tracker_addr 的纯 IPv4 字面量必须按同一口径比较。
fn canonical_endpoint(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::new(IpAddr::V4(v4), v6.port()),
            None => addr,
        },
        _ => addr,
    }
}

/// 判断收到的数据报是否来自目标 tracker（忽略来源的包可能是过期响应
/// 或其他主机注入，不能作为本次请求结果，更不能触发提前报错）。
fn from_tracker(from: SocketAddr, tracker_addr: SocketAddr) -> bool {
    canonical_endpoint(from) == canonical_endpoint(tracker_addr)
}

/// 校验事务 id：长度不足/不匹配的包应忽略而非直接报错（UDP 上可能
/// 收到延迟到达的旧响应或伪造包，一次误杀会让整轮 announce 失败）。
fn response_tid_matches(data: &[u8], expected_tid: u32) -> bool {
    data.len() >= 8 && u32::from_be_bytes(data[4..8].try_into().unwrap()) == expected_tid
}

impl UdpTracker {
    /// 绑定 UDP socket（系统分配端口）。
    ///
    /// 双栈优先（`[::]:0`）：同一 socket 兼顾 IPv4 tracker 与 IPv6 tracker，
    /// 纯 IPv4 绑定在无 IPv4 的主机上会直接失败。无 IPv6 的机器回退
    /// `0.0.0.0:0`（与旧行为一致）。
    pub async fn new() -> Result<Self, UdpTrackerError> {
        let (socket, v6_socket) =
            match UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0)).await {
                Ok(s) => (s, true),
                Err(e) => {
                    tracing::debug!(error = %e, "UDP tracker 双栈绑定失败，回退纯 IPv4");
                    (
                        UdpSocket::bind("0.0.0.0:0")
                            .await
                            .map_err(|e2| UdpTrackerError::Network(e2.to_string()))?,
                        false,
                    )
                }
            };
        Ok(Self {
            socket,
            v6_socket,
            connection_id: None,
        })
    }

    /// 绑定到指定地址（测试用）。
    pub async fn bind(addr: &str) -> Result<Self, UdpTrackerError> {
        let socket = UdpSocket::bind(addr)
            .await
            .map_err(|e| UdpTrackerError::Network(e.to_string()))?;
        let v6_socket = socket.local_addr().map(|a| a.is_ipv6()).unwrap_or(false);
        Ok(Self {
            socket,
            v6_socket,
            connection_id: None,
        })
    }

    /// 发送目标地址转换（双栈 socket 上 IPv4 目标需转 v4-mapped）。
    fn wire_dst(&self, to: SocketAddr) -> SocketAddr {
        match (self.v6_socket, to) {
            (true, SocketAddr::V4(v4)) => {
                SocketAddr::new(IpAddr::V6(v4.ip().to_ipv6_mapped()), v4.port())
            }
            _ => to,
        }
    }

    /// 执行 announce（含 connect 握手 + 重发策略）。
    /// 重发策略（§7.7）：5s 首次重发、10s 放弃。
    pub async fn announce(
        &mut self,
        tracker_addr: SocketAddr,
        req: &UdpAnnounceRequest,
    ) -> Result<UdpTrackerResponse, UdpTrackerError> {
        // 1. 获取 connection_id（缓存有效则复用）
        let conn_id = self.get_connection_id(tracker_addr).await?;

        // 2. 发送 announce 请求（5s 重发，10s 放弃）
        let resp = self.announce_with_retry(tracker_addr, conn_id, req).await;

        // 如果 announce 失败且 connection_id 可能过期（tracker 以 error
        // 响应返回 "Connection ID timeout/mismatch" 等），重置后重试一次。
        // 旧实现只匹配 Protocol 错误，真正来自 tracker 的过期提示是
        // TrackerError，永远不会触发重新 connect。
        let stale_conn = match &resp {
            Err(UdpTrackerError::Protocol(msg)) | Err(UdpTrackerError::TrackerError(msg)) => {
                let lower = msg.to_ascii_lowercase();
                lower.contains("connection") && lower.contains("id")
                    || lower.contains("invalid")
                    || lower.contains("expired")
                    || lower.contains("timeout")
            }
            _ => false,
        };
        if stale_conn {
            self.connection_id = None;
            let conn_id = self.get_connection_id(tracker_addr).await?;
            return self.announce_with_retry(tracker_addr, conn_id, req).await;
        }
        resp
    }

    /// 获取有效的 connection_id（缓存或新 connect）。
    async fn get_connection_id(
        &mut self,
        tracker_addr: SocketAddr,
    ) -> Result<u64, UdpTrackerError> {
        // 检查缓存
        if let Some((addr, id, expires)) = &self.connection_id {
            if *addr == tracker_addr && expires > &Instant::now() {
                return Ok(*id);
            }
        }

        // 发送 connect 请求（5s 重发，10s 放弃）
        let conn_id = self.connect_with_retry(tracker_addr).await?;
        self.connection_id = Some((tracker_addr, conn_id, Instant::now() + CONNECTION_ID_TTL));
        Ok(conn_id)
    }

    /// connect 请求（含重发策略）。
    async fn connect_with_retry(&self, tracker_addr: SocketAddr) -> Result<u64, UdpTrackerError> {
        let transaction_id: u32 = random_u32();
        let packet = build_connect_packet(transaction_id);

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut delay = Duration::from_millis(500);

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(UdpTrackerError::Timeout);
            }

            self.socket
                .send_to(&packet, self.wire_dst(tracker_addr))
                .await
                .map_err(|e| UdpTrackerError::Network(e.to_string()))?;

            let mut buf = vec![0u8; 64];
            // 本轮等待窗口内可能收到来源不符/旧 tid 的无关 UDP 包（双栈
            // socket 上尤其常见）：忽略并继续等待，直到收到来自 tracker
            // 且 tid 匹配的响应或窗口到期。
            let attempt_deadline = Instant::now() + Duration::min(delay, remaining);
            loop {
                let wait = attempt_deadline.saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    break;
                }
                match timeout(wait, self.socket.recv_from(&mut buf)).await {
                    Ok(Ok((n, from))) => {
                        if !from_tracker(from, tracker_addr) {
                            continue;
                        }
                        if !response_tid_matches(&buf[..n], transaction_id) {
                            continue;
                        }
                        return parse_connect_response(&buf[..n], transaction_id);
                    }
                    Ok(Err(e)) => return Err(UdpTrackerError::Network(e.to_string())),
                    Err(_) => break,
                }
            }
            // 本轮窗口到期：加倍重试间隔
            delay *= 2;
            if delay > Duration::from_secs(5) {
                delay = Duration::from_secs(5);
            }
        }
    }

    /// announce 请求（含重发策略）。
    async fn announce_with_retry(
        &self,
        tracker_addr: SocketAddr,
        connection_id: u64,
        req: &UdpAnnounceRequest,
    ) -> Result<UdpTrackerResponse, UdpTrackerError> {
        let transaction_id: u32 = random_u32();
        let packet = build_announce_packet(connection_id, transaction_id, req);

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut delay = Duration::from_millis(500);

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(UdpTrackerError::Timeout);
            }

            self.socket
                .send_to(&packet, self.wire_dst(tracker_addr))
                .await
                .map_err(|e| UdpTrackerError::Network(e.to_string()))?;

            let mut buf = vec![0u8; 4096];
            let attempt_deadline = Instant::now() + Duration::min(delay, remaining);
            loop {
                let wait = attempt_deadline.saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    break;
                }
                match timeout(wait, self.socket.recv_from(&mut buf)).await {
                    Ok(Ok((n, from))) => {
                        if !from_tracker(from, tracker_addr) {
                            continue;
                        }
                        if !response_tid_matches(&buf[..n], transaction_id) {
                            continue;
                        }
                        return parse_announce_response_for_family(
                            &buf[..n],
                            transaction_id,
                            canonical_endpoint(tracker_addr).is_ipv6(),
                        );
                    }
                    Ok(Err(e)) => return Err(UdpTrackerError::Network(e.to_string())),
                    Err(_) => break,
                }
            }
            delay *= 2;
            if delay > Duration::from_secs(5) {
                delay = Duration::from_secs(5);
            }
        }
    }
}

// ----------------------------------------------------------------------
// 包构造与解析
// ----------------------------------------------------------------------

/// 构造 connect 请求包。
/// 格式：[connection_id(8)][action=0(4)][transaction_id(4)]
fn build_connect_packet(transaction_id: u32) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    // protocol_id = 0x41727101980 (magic constant, BEP 15)
    buf.extend_from_slice(&0x41727101980u64.to_be_bytes());
    buf.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
    buf.extend_from_slice(&transaction_id.to_be_bytes());
    buf
}

/// 解析 connect 响应。
/// 格式：[action(4)][transaction_id(4)][connection_id(8)]
fn parse_connect_response(data: &[u8], expected_tid: u32) -> Result<u64, UdpTrackerError> {
    if data.len() < 16 {
        return Err(UdpTrackerError::Protocol("connect 响应过短".into()));
    }
    let action = u32::from_be_bytes(data[0..4].try_into().unwrap());
    let tid = u32::from_be_bytes(data[4..8].try_into().unwrap());

    if tid != expected_tid {
        return Err(UdpTrackerError::Protocol("transaction_id 不匹配".into()));
    }

    if action == ACTION_ERROR {
        let msg = String::from_utf8_lossy(&data[8..]).to_string();
        return Err(UdpTrackerError::TrackerError(msg));
    }

    if action != ACTION_CONNECT {
        return Err(UdpTrackerError::Protocol(format!(
            "期望 action=connect, 实际 action={action}"
        )));
    }

    let connection_id = u64::from_be_bytes(data[8..16].try_into().unwrap());
    Ok(connection_id)
}

/// 构造 announce 请求包。
/// 格式：[connection_id(8)][action=1(4)][transaction_id(4)]
///       [info_hash(20)][peer_id(20)][downloaded(8)][left(8)][uploaded(8)]
///       [event(4)][ip=0(4)][key(4)][numwant(4)][port(2)]
fn build_announce_packet(
    connection_id: u64,
    transaction_id: u32,
    req: &UdpAnnounceRequest,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(98);
    buf.extend_from_slice(&connection_id.to_be_bytes());
    buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
    buf.extend_from_slice(&transaction_id.to_be_bytes());
    buf.extend_from_slice(req.info_hash.as_bytes());
    buf.extend_from_slice(&req.peer_id.0);
    buf.extend_from_slice(&req.downloaded.to_be_bytes());
    buf.extend_from_slice(&req.left.to_be_bytes());
    buf.extend_from_slice(&req.uploaded.to_be_bytes());
    buf.extend_from_slice(&(req.event as u32).to_be_bytes());
    buf.extend_from_slice(&0u32.to_be_bytes()); // ip = 0 (default)
    buf.extend_from_slice(&random_u32().to_be_bytes()); // key
    buf.extend_from_slice(&req.numwant.to_be_bytes());
    buf.extend_from_slice(&req.port.to_be_bytes());
    buf
}

/// 解析 announce 响应。
/// 格式：[action(4)][transaction_id(4)][interval(4)][leechers(4)][seeders(4)]
///       [peers: 6 bytes each (4 IP + 2 port)]
#[allow(dead_code)]
fn parse_announce_response(
    data: &[u8],
    expected_tid: u32,
) -> Result<UdpTrackerResponse, UdpTrackerError> {
    parse_announce_response_for_family(data, expected_tid, false)
}

/// 解析 announce 响应，按 tracker 地址族选择 compact peers 长度
/// （BEP 15：IPv4 tracker 返回 6 字节/条，IPv6 tracker 返回 18 字节/条）。
/// 旧实现一律按 6 字节解析，IPv6 tracker 返回的 18 字节 IPv6 compact
/// 会被拆成 3 个伪造 IPv4 peer（全是垃圾地址，浪费拨号名额）。
fn parse_announce_response_for_family(
    data: &[u8],
    expected_tid: u32,
    ipv6: bool,
) -> Result<UdpTrackerResponse, UdpTrackerError> {
    if data.len() < 20 {
        return Err(UdpTrackerError::Protocol("announce 响应过短".into()));
    }
    let action = u32::from_be_bytes(data[0..4].try_into().unwrap());
    let tid = u32::from_be_bytes(data[4..8].try_into().unwrap());

    if tid != expected_tid {
        return Err(UdpTrackerError::Protocol("transaction_id 不匹配".into()));
    }

    if action == ACTION_ERROR {
        let msg = String::from_utf8_lossy(&data[8..]).to_string();
        return Err(UdpTrackerError::TrackerError(msg));
    }

    if action != ACTION_ANNOUNCE {
        return Err(UdpTrackerError::Protocol(format!(
            "期望 action=announce, 实际 action={action}"
        )));
    }

    let interval = u32::from_be_bytes(data[8..12].try_into().unwrap());
    let leechers = u32::from_be_bytes(data[12..16].try_into().unwrap());
    let seeders = u32::from_be_bytes(data[16..20].try_into().unwrap());

    let peers = if ipv6 {
        parse_compact_peers_for_family(&data[20..], true)
    } else {
        parse_compact_peers(&data[20..])
    };

    Ok(UdpTrackerResponse {
        interval,
        leechers,
        seeders,
        peers,
    })
}

/// 解析 compact peer 列表：每 6 字节 = 4 IP + 2 port (BE)。
/// 端口 0 的条目非法（永远连不上），直接丢弃。
fn parse_compact_peers(data: &[u8]) -> Vec<SocketAddr> {
    let mut peers = Vec::with_capacity(data.len() / 6);
    for chunk in data.chunks_exact(6) {
        let ip = [chunk[0], chunk[1], chunk[2], chunk[3]];
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        // 端口 0 与 0.0.0.0/8（"本网络"保留段，含 0.0.0.0/0.0.0.1）都不是
        // 可连接节点（坏数据/填充），直接丢弃
        if port != 0 && ip[0] != 0 {
            peers.push(SocketAddr::from((ip, port)));
        }
    }
    peers
}

/// 按地址族解析 BEP 15 compact peers：IPv4 6 字节/条；IPv6 18 字节/条
/// （16 字节 IPv6 + 2 字节端口）。IPv6 模式下若对端实际回了 IPv4 格式
/// （长度不是 18 的倍数但为 6 的倍数），兼容回退按 IPv4 解析。
fn parse_compact_peers_for_family(data: &[u8], ipv6: bool) -> Vec<SocketAddr> {
    if !ipv6 {
        return parse_compact_peers(data);
    }
    if data.len() % 18 != 0 && data.len() % 6 == 0 {
        return parse_compact_peers(data);
    }
    let mut peers = Vec::with_capacity(data.len() / 18);
    for chunk in data.chunks_exact(18) {
        let mut octets = [0u8; 16];
        octets.copy_from_slice(&chunk[..16]);
        let port = u16::from_be_bytes([chunk[16], chunk[17]]);
        if port != 0 && octets != [0u8; 16] {
            peers.push(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::from(octets)),
                port,
            ));
        }
    }
    peers
}

/// 生成随机 u32。
fn random_u32() -> u32 {
    let mut buf = [0u8; 4];
    let _ = getrandom::fill(&mut buf);
    u32::from_be_bytes(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UdpSocket;

    #[test]
    fn connect_packet_format() {
        let packet = build_connect_packet(0x12345678);
        assert_eq!(packet.len(), 16);
        // protocol_id magic
        assert_eq!(
            u64::from_be_bytes(packet[0..8].try_into().unwrap()),
            0x41727101980
        );
        // action = 0 (connect)
        assert_eq!(
            u32::from_be_bytes(packet[8..12].try_into().unwrap()),
            ACTION_CONNECT
        );
        // transaction_id
        assert_eq!(
            u32::from_be_bytes(packet[12..16].try_into().unwrap()),
            0x12345678
        );
    }

    #[test]
    fn announce_packet_format() {
        let req = UdpAnnounceRequest {
            info_hash: InfoHash::from_bytes(&[0xAA; 20]),
            peer_id: PeerId([0xBB; 20]),
            port: 6881,
            uploaded: 100,
            downloaded: 200,
            left: 300,
            event: UdpEvent::Started,
            numwant: 50,
        };
        let packet = build_announce_packet(0xdead_beef_cafe_babe, 0x12345678, &req);
        assert_eq!(packet.len(), 98);
        assert_eq!(
            u64::from_be_bytes(packet[0..8].try_into().unwrap()),
            0xdead_beef_cafe_babe
        );
        assert_eq!(
            u32::from_be_bytes(packet[8..12].try_into().unwrap()),
            ACTION_ANNOUNCE
        );
        assert_eq!(
            u32::from_be_bytes(packet[12..16].try_into().unwrap()),
            0x12345678
        );
        assert_eq!(&packet[16..36], &[0xAA; 20]);
        assert_eq!(&packet[36..56], &[0xBB; 20]);
        assert_eq!(
            u64::from_be_bytes(packet[56..64].try_into().unwrap()),
            200 // downloaded
        );
        assert_eq!(
            u64::from_be_bytes(packet[64..72].try_into().unwrap()),
            300 // left
        );
        assert_eq!(
            u64::from_be_bytes(packet[72..80].try_into().unwrap()),
            100 // uploaded
        );
        assert_eq!(
            u32::from_be_bytes(packet[80..84].try_into().unwrap()),
            UdpEvent::Started as u32
        );
        assert_eq!(u16::from_be_bytes(packet[96..98].try_into().unwrap()), 6881);
    }

    #[test]
    fn parse_connect_response_valid() {
        let mut buf = vec![0u8; 16];
        buf[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
        buf[4..8].copy_from_slice(&0x12345678u32.to_be_bytes());
        buf[8..16].copy_from_slice(&0xdead_beef_cafe_babeu64.to_be_bytes());
        let conn_id = parse_connect_response(&buf, 0x12345678).unwrap();
        assert_eq!(conn_id, 0xdead_beef_cafe_babe);
    }

    #[test]
    fn parse_connect_response_wrong_tid() {
        let mut buf = vec![0u8; 16];
        buf[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
        buf[4..8].copy_from_slice(&0x99999999u32.to_be_bytes());
        buf[8..16].copy_from_slice(&0xdead_beef_cafe_babeu64.to_be_bytes());
        assert!(parse_connect_response(&buf, 0x12345678).is_err());
    }

    #[test]
    fn parse_announce_response_valid() {
        let mut buf = Vec::new();
        // action = announce
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        // transaction_id
        buf.extend_from_slice(&0x12345678u32.to_be_bytes());
        // interval = 1800
        buf.extend_from_slice(&1800u32.to_be_bytes());
        // leechers = 5
        buf.extend_from_slice(&5u32.to_be_bytes());
        // seeders = 10
        buf.extend_from_slice(&10u32.to_be_bytes());
        // peers: 127.0.0.1:6881 + 10.0.0.1:51413
        buf.extend_from_slice(&[127, 0, 0, 1, 0x1A, 0xE1]);
        buf.extend_from_slice(&[10, 0, 0, 1, 0xC8, 0xD5]);

        let resp = parse_announce_response(&buf, 0x12345678).unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.leechers, 5);
        assert_eq!(resp.seeders, 10);
        assert_eq!(resp.peers.len(), 2);
        assert_eq!(resp.peers[0], "127.0.0.1:6881".parse().unwrap());
        assert_eq!(resp.peers[1], "10.0.0.1:51413".parse().unwrap());
    }

    #[test]
    fn parse_error_response() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ERROR.to_be_bytes());
        buf.extend_from_slice(&0x12345678u32.to_be_bytes());
        buf.extend_from_slice(b"invalid torrent");
        let result = parse_announce_response(&buf, 0x12345678);
        assert!(matches!(result, Err(UdpTrackerError::TrackerError(_))));
    }

    #[test]
    fn compact_peers_parsing() {
        let data: Vec<u8> = vec![127, 0, 0, 1, 0x1A, 0xE1, 10, 0, 0, 1, 0xC8, 0xD5];
        let peers = parse_compact_peers(&data);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0].port(), 6881);
        assert_eq!(peers[1].port(), 51413);
    }

    #[test]
    fn ipv6_tracker_announce_parses_18_byte_peers() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        buf.extend_from_slice(&0x11223344u32.to_be_bytes());
        buf.extend_from_slice(&900u32.to_be_bytes());
        buf.extend_from_slice(&7u32.to_be_bytes());
        buf.extend_from_slice(&8u32.to_be_bytes());
        buf.extend_from_slice(&"2001:db8::1".parse::<Ipv6Addr>().unwrap().octets());
        buf.extend_from_slice(&51413u16.to_be_bytes());
        buf.extend_from_slice(&[0u8; 18]); // 端口 0：丢弃
        let resp =
            parse_announce_response_for_family(&buf, 0x11223344, true).unwrap();
        assert_eq!(resp.seeders, 8);
        assert_eq!(resp.peers.len(), 1);
        assert_eq!(
            resp.peers[0],
            "[2001:db8::1]:51413".parse::<SocketAddr>().unwrap()
        );
        // IPv4 tracker 视角（仅兼容真实 IPv4 响应）与 IPv6 解析互不影响
        let v4 = parse_announce_response_for_family(&buf, 0x11223344, false).unwrap();
        assert!(v4.peers.iter().all(|p| p.is_ipv4()));
        assert_ne!(v4.peers.len(), resp.peers.len(), "v4={:?} v6={:?}", v4.peers, resp.peers);
    }

    #[test]
    fn udp_compact_skips_zero_port_and_canonicalizes_source() {
        let peers = parse_compact_peers(&[1, 2, 3, 4, 0, 0]);
        assert!(peers.is_empty());
        let tracker: SocketAddr = "203.0.113.5:6969".parse().unwrap();
        let reply: SocketAddr = "[::ffff:203.0.113.5]:6969".parse().unwrap();
        assert!(from_tracker(reply, tracker));
        assert!(!from_tracker("203.0.113.6:6969".parse().unwrap(), tracker));
        let mut pkt = vec![0u8; 16];
        pkt[4..8].copy_from_slice(&7u32.to_be_bytes());
        assert!(response_tid_matches(&pkt, 7));
        assert!(!response_tid_matches(&pkt, 8));
        assert!(!response_tid_matches(&pkt[..4], 7));
    }

    /// 模拟 UDP tracker 服务器测试。
    #[tokio::test]
    async fn mock_udp_tracker_announce() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 128];
            // 1. 接收 connect 请求
            let (n, client_addr) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 16);

            // 解析 transaction_id
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());

            // 发送 connect 响应
            let mut resp = Vec::with_capacity(16);
            resp.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&0xCAFE_BABE_u64.to_be_bytes());
            server.send_to(&resp, client_addr).await.unwrap();

            // 2. 接收 announce 请求
            let (n, _) = server.recv_from(&mut buf).await.unwrap();
            assert_eq!(n, 98);

            let announce_tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());

            // 发送 announce 响应
            let mut announce_resp = Vec::new();
            announce_resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            announce_resp.extend_from_slice(&announce_tid.to_be_bytes());
            announce_resp.extend_from_slice(&1800u32.to_be_bytes()); // interval
            announce_resp.extend_from_slice(&5u32.to_be_bytes()); // leechers
            announce_resp.extend_from_slice(&10u32.to_be_bytes()); // seeders
                                                                   // 2 个 peer
            announce_resp.extend_from_slice(&[127, 0, 0, 1, 0x1A, 0xE1]);
            announce_resp.extend_from_slice(&[192, 168, 1, 1, 0x1A, 0xE2]);
            server.send_to(&announce_resp, client_addr).await.unwrap();
        });

        let mut tracker = UdpTracker::bind("127.0.0.1:0").await.unwrap();
        let req = UdpAnnounceRequest {
            info_hash: InfoHash::from_bytes(&[0xAA; 20]),
            peer_id: PeerId([0xBB; 20]),
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            event: UdpEvent::Started,
            numwant: 50,
        };
        let resp = tracker.announce(server_addr, &req).await.unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.leechers, 5);
        assert_eq!(resp.seeders, 10);
        assert_eq!(resp.peers.len(), 2);
        assert_eq!(resp.peers[0], "127.0.0.1:6881".parse().unwrap());
        assert_eq!(resp.peers[1], "192.168.1.1:6882".parse().unwrap());

        server_task.await.unwrap();
    }

    /// 默认构造（双栈 socket）访问 IPv4 tracker：发往 IPv4 目标需转
    /// v4-mapped，否则 sendto 因地址族不匹配失败（EINVAL）。
    ///
    /// 回归场景——`UdpTracker::new()` 此前绑 `0.0.0.0`：IPv6-only 主机上
    /// UDP tracker 全部不可用；改双栈后若不转 v4-mapped，IPv4 tracker
    /// （BEP 15 的绝大多数）反而全部发送失败。
    #[tokio::test]
    async fn udp_tracker_dual_stack_socket_reaches_ipv4_tracker() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let server_addr = server.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let mut buf = vec![0u8; 128];
            let (n, client_addr) = server.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::with_capacity(16);
            resp.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&0xCAFE_BABEu64.to_be_bytes());
            server.send_to(&resp, client_addr).await.unwrap();
            assert_eq!(n, 16);

            let (_, client_addr) = server.recv_from(&mut buf).await.unwrap();
            let tid = u32::from_be_bytes(buf[12..16].try_into().unwrap());
            let mut resp = Vec::new();
            resp.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
            resp.extend_from_slice(&tid.to_be_bytes());
            resp.extend_from_slice(&1800u32.to_be_bytes());
            resp.extend_from_slice(&1u32.to_be_bytes());
            resp.extend_from_slice(&2u32.to_be_bytes());
            server.send_to(&resp, client_addr).await.unwrap();
        });

        let mut tracker = UdpTracker::new().await.unwrap();
        let req = UdpAnnounceRequest {
            info_hash: InfoHash::from_bytes(&[0xAA; 20]),
            peer_id: PeerId([0xBB; 20]),
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 1024,
            event: UdpEvent::Started,
            numwant: 50,
        };
        let resp = tracker.announce(server_addr, &req).await.unwrap();
        assert_eq!(resp.interval, 1800);
        assert_eq!(resp.seeders, 2);
        server_task.await.unwrap();
    }
}
