//! DHT 节点主逻辑（BEP 5）。
//!
//! 功能：
//! - bootstrap：从种子节点开始 ping + find_node 自身 ID 填充路由表；
//! - get_peers：迭代式查找（获得 peer 列表或继续向最近节点查询）；
//! - announce_peer：向找到的最近节点宣告持有某 info_hash；
//! - 响应其他节点的 ping/find_node/get_peers/announce_peer 请求；
//! - 路由表持久化：启动时加载、定期保存到文件。
//!
//! 冷启动节奏（§7.8）：
//! - 首次 get_peers 立即执行；
//! - 未找到 peer 时按 5s/30s/2min 三档重试。

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sha1::{Digest, Sha1};
use tokio::net::UdpSocket;
use tokio::sync::{oneshot, Mutex, RwLock, Semaphore};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use xfer_bencode::Value;
use xfer_types::InfoHash;

use crate::krpc::{
    encode_announce_peer, encode_get_peers, encode_ping, encode_response, encode_response_v6,
    gen_tid, parse_get_peers_response, parse_query, parse_response, IncomingQuery, KrpcError,
    PeerAddr,
};
#[allow(unused_imports)]
use crate::node_id::node_id_from_seed;
use crate::node_id::NodeId;
use crate::routing_table::{NodeEntry, RoutingTable};
use crate::DHT_PORT;
#[allow(unused_imports)]
use crate::K;

/// DHT 配置。
#[derive(Debug, Clone)]
pub struct DhtConfig {
    /// 本端节点 ID（None 时随机生成）。
    pub node_id: Option<NodeId>,
    /// 绑定地址（None 时：`enable_ipv6` 为 true 用 "[::]" 双栈，否则 "0.0.0.0"）。
    pub bind_addr: Option<String>,
    /// 监听端口（0 = 系统分配）。
    pub listen_port: u16,
    /// 路由表持久化文件路径（None = 不持久化）。
    pub routing_table_file: Option<PathBuf>,
    /// 是否启用 IPv6（BEP 32）：绑定双栈 socket、bootstrap v6 节点、
    /// 解析/返回 nodes6 与 peers6。关闭时行为与纯 IPv4 完全一致。
    pub enable_ipv6: bool,
}

impl Default for DhtConfig {
    fn default() -> Self {
        Self {
            node_id: None,
            bind_addr: None,
            listen_port: DHT_PORT,
            routing_table_file: None,
            enable_ipv6: false,
        }
    }
}

/// get_peers 查询结果。
#[derive(Debug, Clone)]
pub struct GetPeersResult {
    /// 找到的 peer 地址列表。
    pub peers: Vec<SocketAddr>,
    /// 查询过程中访问的节点（用于后续 announce_peer）。
    pub announce_nodes: Vec<NodeEntry>,
}

/// known_peers 的 info_hash 总量上限——恶意节点对随机 info_hash 洪水
/// announce_peer 时，无上限的 HashMap 可被撑到 GB 级。触顶按插入顺序 FIFO
/// 淘汰（活跃下载的 info_hash 会被本端/对端继续 announce 刷新回来）。
const MAX_KNOWN_INFOHASHES: usize = 4096;
/// 每 info_hash 的 peer 地址上限（原有行为显式化为常量）。
const MAX_PEERS_PER_INFOHASH: usize = 100;
/// 接收处理任务并发上限。
const RECV_CONCURRENCY: usize = 256;
/// KRPC 查询超时。响应通常几十毫秒到达，3s 无响应即视为对端不可达
/// （原值 10s 会让不可达节点大幅拖慢 bootstrap / get_peers 迭代）。
const KRPC_QUERY_TIMEOUT: Duration = Duration::from_secs(3);
/// get_peers 每轮的并发查询数（Kademlia 的 α）。
///
/// 旧实现是一条条串行问：一轮 8 个节点里只要有几个不可达，就要排队等
/// 各自的 KRPC 超时（8 × 3s = 24s）。冷启动阶段（路由表刚建、节点质量差）
/// 几乎全耗在这上面，表现为「磁力任务转很久才出第一个 peer」。
const GET_PEERS_ALPHA: usize = 12;
/// get_peers 的迭代候选池大小。
///
/// 必须大于 K：旧实现每轮把候选截到 K=8，一轮问完就再没有更近的候选，
/// 迭代形同虚设 —— 冷门种子（每轮都问不到 peer）只能干等。
const GET_PEERS_CANDIDATES: usize = 128;
/// 单次 get_peers 的时间预算（超过就带着已有结果返回，下一轮调度接着查）。
const GET_PEERS_BUDGET: Duration = Duration::from_secs(12);
/// 已经拿到 peer 之后**额外**再查多久。
///
/// 只在「还没任何 peer」时用满 `GET_PEERS_BUDGET`：一旦手里有地址，多查的
/// 收益就变成了延迟 —— 调用方要等整个 get_peers 返回才会开始拨号。冷门
/// 种子恰恰最在意「第一个 peer 多快到手」，所以拿到后就只再给一轮多的时间
/// 继续凑，而不是死等 8s。
const GET_PEERS_POST_HIT_BUDGET: Duration = Duration::from_secs(4);
/// 迭代轮数上限（防病态网络下的无限翻找）。
const GET_PEERS_MAX_ROUNDS: usize = 16;
/// 凑够这么多 peer 就提前收工：热门种子一个节点就回几十个，没必要
/// 把整张路由表翻完；冷门种子根本到不了这个数，会一直查到网络边缘。
const GET_PEERS_ENOUGH_PEERS: usize = 32;
/// announce_peer 复用 get_peers 返回 token 的缓存上限与有效期。
/// BEP 5 要求 announce_peer 的 token 必须来自之前一次 get_peers；每次
/// announce 都重新查一遍会把 announce 成本翻倍并触发远端限流。缓存
/// 4 分钟（远端 token 常见有效期 5~10 分钟），过期后自动重查。
const ANNOUNCE_TOKEN_CACHE_MAX: usize = 2048;
const ANNOUNCE_TOKEN_TTL: Duration = Duration::from_secs(240);

/// 是否该结束 get_peers 迭代。
///
/// 三条判据：凑够 `GET_PEERS_ENOUGH_PEERS` / 用满总预算 / 命中过 peer 且
/// 距首次命中已过 `GET_PEERS_POST_HIT_BUDGET`。第三条是关键：调用方要等
/// 整个 get_peers 返回才开始拨号，命中后还死等满 8s 会把「第一个 peer
/// 到手」硬推到预算尽头（公网冒烟里确实观测到了）。
fn get_peers_should_stop(peers: usize, waited: Duration, since_hit: Option<Duration>) -> bool {
    peers >= GET_PEERS_ENOUGH_PEERS
        || waited >= GET_PEERS_BUDGET
        || since_hit.is_some_and(|d| d >= GET_PEERS_POST_HIT_BUDGET)
}

/// DHT 节点。
pub struct Dht {
    socket: Arc<UdpSocket>,
    our_id: NodeId,
    table: Arc<RwLock<RoutingTable>>,
    /// token 管理：本端对每个远端节点的 token（get_peers 响应附带）。
    /// token = SHA1(远端 ID || 本端 ID || salt)[:8]
    token_salt: [u8; 8],
    /// 已知 peer（info_hash → SocketAddr 集合）——本端下载或被 announce 告知。
    known_peers: Arc<Mutex<HashMap<InfoHash, Vec<SocketAddr>>>>,
    /// info_hash 的插入顺序（总量上限触顶时按 FIFO 淘汰最旧的
    /// info_hash，防恶意 announce 洪水把 known_peers 撑爆内存）。
    known_order: Arc<Mutex<VecDeque<InfoHash>>>,
    /// 收包处理任务并发上限（每 datagram spawn 一个任务原本无限制，
    /// 洪水攻击可瞬时堆出十万级任务；满载时直接丢包——UDP 无序可靠
    /// 语义，KRPC 查询自带 tid 重试）。
    recv_permits: Arc<Semaphore>,
    /// get_peers 响应里拿到的 announce token 缓存：
    /// (节点地址, info_hash) → (token, 获取时刻)。
    /// announce_peer 直接复用，未命中/过期再补查 get_peers。
    announce_token_cache: Mutex<HashMap<(SocketAddr, InfoHash), (Vec<u8>, std::time::Instant)>>,
    /// 待响应查询表：(来源地址, 事务 id) → 响应送达通道。
    ///
    /// 单一 socket 只有一个常驻接收者（`recv_loop`），查询方不能自行
    /// `recv_from`（两边竞争会把响应包抢走）。因此查询发出前在此登记，
    /// `recv_loop` 收到响应后按 tid 投递；没有这张表时响应包会经
    /// `parse_query` 解析失败被静默丢弃，所有查询必然超时。
    ///
    /// 键必须含来源地址而不能只有 tid：tid 仅 16 位，一轮并发查询
    /// （bootstrap + 迭代 find_node 可达数百个）用生日界近似就有可观
    /// 概率撞号，仅按 tid 投递会让响应被交给另一个节点的等待者；
    /// 更糟的是任意主机只要猜中 tid 就能把伪造的响应注入本地查询
    /// （DHT 里 peers 直接进 BT 连接队列）。加上来源地址后，响应只有
    /// 来自被查询的那个地址才会被采纳。
    pending: Mutex<HashMap<(SocketAddr, [u8; 2]), oneshot::Sender<Vec<u8>>>>,
    /// 路由表持久化文件。
    routing_table_file: Option<PathBuf>,
    /// 是否启用 IPv6（BEP 32）：决定 bootstrap 是否含 v6 节点、响应是否
    /// 附 nodes6。socket 已由绑定地址决定双栈能力。
    enable_ipv6: bool,
    /// socket 是否为 IPv6（双栈绑定）。发往 IPv4 目标前必须转成
    /// v4-mapped 地址，否则 libc::sendto 因地址族不匹配直接失败。
    v6_socket: bool,
    /// 取消令牌。
    cancel: CancellationToken,
    /// bootstrap 串行锁：run() 后台 bootstrap 与首次 get_peers 的 bootstrap
    /// 可能同时发生，不加锁会对同一批 bootstrap 节点重复发两轮查询风暴。
    bootstrap_lock: Mutex<()>,
}

impl Dht {
    /// 创建并绑定 UDP socket。
    ///
    /// `enable_ipv6` 且未显式指定 bind_addr 时绑定 "[::]"（双栈：同一
    /// socket 兼顾 IPv4-mapped 与 IPv6 报文），否则沿用 IPv4 "0.0.0.0"。
    pub async fn new(config: DhtConfig) -> Result<Arc<Self>, String> {
        let node_id = config.node_id.unwrap_or_else(NodeId::random);
        let default_host = if config.enable_ipv6 { "[::]" } else { "0.0.0.0" };
        let bind_host = config.bind_addr.as_deref().unwrap_or(default_host);
        let bind_addr = resolve_bind_addr(bind_host, config.listen_port).await?;
        let socket = UdpSocket::bind(bind_addr)
            .await
            .map_err(|e| format!("DHT UDP 绑定失败（{bind_host}）: {e}"))?;
        // 确保使用回环地址用于本地测试（避免 macOS No route to host）
        let local_addr = socket
            .local_addr()
            .map_err(|e| format!("获取本地地址失败: {e}"))?;
        tracing::info!(id = %node_id, addr = %local_addr, "DHT 节点已绑定");

        let mut salt = [0u8; 8];
        getrandom::fill(&mut salt).expect("系统随机源不可用");

        // 从持久化加载路由表。持久化文件里保存的是上次进程的 our_id：
        // 本次若是新随机 ID，必须用新 ID 重建路由表（重新按新 ID 分桶），
        // 否则 bucket 划分仍围绕旧 ID，与对外宣称的 our_id 不一致。
        let mut table = if let Some(path) = &config.routing_table_file {
            load_routing_table(path).unwrap_or_else(|| RoutingTable::new(node_id))
        } else {
            RoutingTable::new(node_id)
        };
        if table.our_id() != node_id {
            let mut rebuilt = RoutingTable::new(node_id);
            for n in table.all_nodes() {
                rebuilt.add(n);
            }
            table = rebuilt;
        }

        Ok(Arc::new(Self {
            socket: socket.into(),
            our_id: node_id,
            table: Arc::new(RwLock::new(table)),
            token_salt: salt,
            known_peers: Arc::new(Mutex::new(HashMap::new())),
            known_order: Arc::new(Mutex::new(VecDeque::new())),
            recv_permits: Arc::new(Semaphore::new(RECV_CONCURRENCY)),
            announce_token_cache: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            routing_table_file: config.routing_table_file,
            enable_ipv6: config.enable_ipv6,
            v6_socket: local_addr.is_ipv6(),
            cancel: CancellationToken::new(),
            bootstrap_lock: Mutex::new(()),
        }))
    }

    /// 发送目标地址转换：双栈（IPv6）socket 上发往 IPv4 目标必须先转成
    /// v4-mapped 形式（`::ffff:a.b.c.d`），否则 sendto 因地址族不匹配失败。
    fn wire_dst(&self, to: SocketAddr) -> SocketAddr {
        match (self.v6_socket, to) {
            (true, SocketAddr::V4(v4)) => {
                SocketAddr::new(IpAddr::V6(v4.ip().to_ipv6_mapped()), v4.port())
            }
            _ => to,
        }
    }

    /// 接收侧地址规范化：双栈 socket 上 IPv4 报文的源地址是 v4-mapped
    /// 形式，统一还原成 IPv4——路由表、known_peers、以及最终交给 BT
    /// 引擎去连接的 peer 地址都应是 v4。
    fn canonical_addr(addr: SocketAddr) -> SocketAddr {
        match addr {
            SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
                Some(v4) => SocketAddr::new(IpAddr::V4(v4), v6.port()),
                None => addr,
            },
            v4 => v4,
        }
    }

    /// 发送 KRPC 报文（内部完成地址族转换）。
    async fn send_wire(&self, data: &[u8], to: SocketAddr) -> std::io::Result<usize> {
        self.socket.send_to(data, self.wire_dst(to)).await
    }

    /// 是否启用 IPv6（BEP 32）。
    pub fn enable_ipv6(&self) -> bool {
        self.enable_ipv6
    }

    pub fn our_id(&self) -> NodeId {
        self.our_id
    }

    pub fn local_addr(&self) -> Result<SocketAddr, String> {
        self.socket
            .local_addr()
            .map_err(|e| format!("获取本地地址失败: {e}"))
    }

    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// 启动后台任务：接收处理 + 定期保存路由表。
    pub fn spawn_background(self: &Arc<Self>) {
        let dht = self.clone();
        tokio::spawn(async move { dht.recv_loop().await });
        // 定期保存路由表（每 5 分钟），shutdown 时必须一并退出：
        // 旧实现循环不监听 cancel，导致 DHT 关闭后任务与 socket 永久泄漏
        // （每完成一个任务就多一个每 5 分钟醒来的僵尸任务）。
        if self.routing_table_file.is_some() {
            let dht = self.clone();
            tokio::spawn(async move {
                let mut iv = tokio::time::interval(Duration::from_secs(300));
                iv.tick().await; // 首个 tick 立即触发，先跳过
                loop {
                    tokio::select! {
                        _ = dht.cancel.cancelled() => break,
                        _ = iv.tick() => {
                            dht.save_routing_table_async().await;
                        }
                    }
                }
            });
        }
    }

    /// 关闭 DHT 节点。
    pub fn shutdown(&self) {
        self.cancel.cancel();
        self.save_routing_table();
    }

    /// 主接收循环：处理来自其他节点的查询。
    async fn recv_loop(self: Arc<Self>) {
        let mut buf = vec![0u8; 4096]; // KRPC 包通常 < 1500
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => break,
                r = self.socket.recv_from(&mut buf) => {
                    let (n, addr) = match r {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::warn!(error = %e, "DHT recv_from 失败");
                            continue;
                        }
                    };
                    // 双栈 socket 上 IPv4 报文源地址是 v4-mapped，统一还原
                    let addr = Self::canonical_addr(addr);
                    let data = buf[..n].to_vec();
                    // 响应包（y=r/e）按 (来源地址, tid) 投递给等待中的查询。
                    // recv_loop 是 socket 的唯一接收者，查询方不能自行
                    // recv_from；若在这里落到 handle_incoming，会因
                    // parse_query 只认查询而静默丢弃 → 查询方必然超时。
                    if let Some(tid) = response_tid(&data) {
                        if let Some(tx) = self.pending.lock().await.remove(&(addr, tid)) {
                            let _ = tx.send(data);
                            continue;
                        }
                        // 是响应但没有等待者：要么来自非被查询地址（伪造/
                        // 过期），要么等待者已超时摘除。响应不可能是查询，
                        // 不必再走 handle_incoming（只会解析失败空转）。
                        continue;
                    }
                    let dht = self.clone();
                    // 并发上限——洪水攻击下不无限制 spawn；满载直接丢包
                    //（UDP 无可靠语义，KRPC 查询自带 tid 重试机制）
                    let permits = dht.recv_permits.clone();
                    let Ok(permit) = permits.try_acquire_owned() else {
                        tracing::debug!(from = %addr, "DHT 处理任务已满载，丢弃数据包");
                        continue;
                    };
                    tokio::spawn(async move {
                        if let Err(e) = dht.handle_incoming(&data, addr).await {
                            tracing::debug!(from = %addr, error = %e, "DHT 消息处理失败");
                        }
                        drop(permit); // 任务结束归还许可
                    });
                }
            }
        }
    }

    /// 处理一条来自其他节点的消息。
    async fn handle_incoming(&self, data: &[u8], from: SocketAddr) -> Result<(), String> {
        let query = match parse_query(data) {
            Ok(q) => q,
            Err(_) => return Ok(()), // 忽略无法解析的消息
        };

        match query {
            IncomingQuery::Ping { tid, id } => {
                // 添加到路由表
                self.add_node(NodeEntry { id, addr: from }).await;
                // 回复我们的 ID
                let resp = encode_response(&tid, &self.our_id, &[], None);
                self.send_wire(&resp, from)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            IncomingQuery::FindNode { tid, id, target } => {
                self.add_node(NodeEntry { id, addr: from }).await;
                let table = self.table.read().await;
                let (v4, v6) = self.closest_by_family(&table, &target, from);
                let token = self.make_token(&id, from.ip());
                let resp = self.encode_nodes_response(&tid, &v4, &v6, Some(&token));
                drop(table);
                let _ = self.send_wire(&resp, from).await;
            }
            IncomingQuery::GetPeers { tid, id, info_hash } => {
                self.add_node(NodeEntry { id, addr: from }).await;
                let token = self.make_token(&id, from.ip());
                let peers = self
                    .known_peers
                    .lock()
                    .await
                    .get(&info_hash)
                    .cloned()
                    .unwrap_or_default();
                let target_node = NodeId::from_info_hash(info_hash);
                let (v4, v6) = {
                    let table = self.table.read().await;
                    self.closest_by_family(&table, &target_node, from)
                };
                let peer_addrs: Vec<PeerAddr> =
                    peers.iter().map(|a| PeerAddr { addr: *a }).collect();
                // 无论有没有 peers 都附带最近节点（nodes/nodes6）：
                // 对端既能立即拿到 peer，也能继续向更近的节点扩散，
                // 不会因为一个节点回了 peers 就丢掉后续线索。
                let resp = crate::krpc::encode_get_peers_response_full(
                    &tid,
                    &self.our_id,
                    &peer_addrs,
                    &v4,
                    &v6,
                    &token,
                );
                let _ = self.send_wire(&resp, from).await;
            }
            IncomingQuery::AnnouncePeer {
                tid,
                id,
                info_hash,
                port,
                implied_port,
                token,
            } => {
                // 校验 token（绑定远端 ID + 来源 IP + 时间轮换）
                if !self.verify_token(&id, from.ip(), &token) {
                    let err = crate::krpc::encode_error(&tid, 203, "Invalid token");
                    let _ = self.send_wire(&err, from).await;
                    return Ok(());
                }
                // 确定宣告的端口
                let announce_port = if implied_port {
                    from.port()
                } else {
                    port.unwrap_or(from.port())
                };
                let announce_addr = SocketAddr::new(from.ip(), announce_port);
                self.add_node(NodeEntry { id, addr: from }).await;
                self.add_known_peer(info_hash, announce_addr).await;
                // 回复确认
                let resp = encode_response(&tid, &self.our_id, &[], None);
                let _ = self.send_wire(&resp, from).await;
            }
        }
        Ok(())
    }

    /// 按请求方地址族取最近 K 个节点：
    /// - IPv4 请求方（或未启用 IPv6）：只给 IPv4 节点，`nodes` 列表不被 v6 挤占；
    /// - IPv6 请求方：IPv4 与 IPv6 各自取最近 K 个（BEP 32 的 nodes + nodes6）。
    fn closest_by_family(
        &self,
        table: &RoutingTable,
        target: &NodeId,
        from: SocketAddr,
    ) -> (Vec<NodeEntry>, Vec<NodeEntry>) {
        let v4 = table.closest_where(target, K, |n| n.addr.is_ipv4());
        if self.enable_ipv6 && from.is_ipv6() {
            let v6 = table.closest_where(target, K, |n| n.addr.is_ipv6());
            (v4, v6)
        } else {
            (v4, Vec::new())
        }
    }

    /// 编码节点响应（v4 走 `nodes`，v6 走 `nodes6`）。
    fn encode_nodes_response(
        &self,
        tid: &[u8],
        v4: &[NodeEntry],
        v6: &[NodeEntry],
        token: Option<&[u8]>,
    ) -> Vec<u8> {
        encode_response_v6(tid, &self.our_id, v4, v6, token)
    }

    /// 添加已知 peer（用于 announce_peer 与本端下载宣告）。
    async fn add_known_peer(&self, info_hash: InfoHash, addr: SocketAddr) {
        let mut map = self.known_peers.lock().await;
        // 新 info_hash 在插入前检查总量上限，触顶按插入顺序 FIFO 淘汰
        // 最旧的（活跃下载的 hash 会被后续 announce 重新插入并刷新）。
        if !map.contains_key(&info_hash) {
            let mut order = self.known_order.lock().await;
            while map.len() >= MAX_KNOWN_INFOHASHES {
                match order.pop_front() {
                    Some(old) => {
                        map.remove(&old);
                    }
                    // 队列与 map 失步（历史遗留）：兜底删除任意一个
                    None => {
                        let Some(victim) = map.keys().next().copied() else {
                            break;
                        };
                        map.remove(&victim);
                    }
                }
            }
            order.push_back(info_hash);
        }
        let entry = map.entry(info_hash).or_default();
        // 去重：同一 addr 重复 announce 不挤占配额
        if entry.contains(&addr) {
            return;
        }
        entry.push(addr);
        // 每 info_hash 内保留最多 MAX_PEERS_PER_INFOHASH 个 peer
        if entry.len() > MAX_PEERS_PER_INFOHASH {
            entry.drain(0..(entry.len() - MAX_PEERS_PER_INFOHASH));
        }
    }

    /// 添加节点到路由表。
    async fn add_node(&self, entry: NodeEntry) {
        let mut table = self.table.write().await;
        table.add(entry);
    }

    /// token 时间片长度（秒）：每 5 分钟轮换，校验时接受当前与上一片。
    const TOKEN_EPOCH_SECS: u64 = 300;

    fn token_ip_bytes(ip: IpAddr) -> Vec<u8> {
        match ip {
            IpAddr::V4(v4) => {
                let mut b = Vec::with_capacity(5);
                b.push(4);
                b.extend_from_slice(&v4.octets());
                b
            }
            IpAddr::V6(v6) => {
                // 双栈 socket 收到的 v4-mapped 地址统一按 IPv4 处理，
                // 保证 get_peers 与 announce_peer 来源地址口径一致。
                if let Some(v4) = v6.to_ipv4_mapped() {
                    let mut b = Vec::with_capacity(5);
                    b.push(4);
                    b.extend_from_slice(&v4.octets());
                    b
                } else {
                    let mut b = Vec::with_capacity(17);
                    b.push(6);
                    b.extend_from_slice(&v6.octets());
                    b
                }
            }
        }
    }

    fn token_epoch() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() / Self::TOKEN_EPOCH_SECS)
            .unwrap_or(0)
    }

    /// 生成 token（用于校验 announce_peer）。
    /// token = SHA1(版本 || 远端 ID || 来源 IP || 本端 ID || salt || 时间片)[:8]。
    ///
    /// 旧实现只绑定远端 ID、不含来源 IP 也不轮换：一次 get_peers 获得的
    /// token 可被同 ID 的攻击者永久复用/跨网段伪造 announce。绑定来源 IP
    /// 与 5 分钟时间片（兼容上一片）可阻断重放，同时不影响正常客户端。
    fn make_token_at(&self, remote_id: &NodeId, ip: IpAddr, epoch: u64) -> Vec<u8> {
        let mut h = Sha1::new();
        h.update(b"xfer-dht-token-v2");
        h.update(remote_id.as_bytes());
        h.update(Self::token_ip_bytes(ip));
        h.update(self.our_id.as_bytes());
        h.update(self.token_salt);
        h.update(epoch.to_le_bytes());
        let r: [u8; 20] = h.finalize().into();
        r[..8].to_vec()
    }

    fn make_token(&self, remote_id: &NodeId, ip: IpAddr) -> Vec<u8> {
        self.make_token_at(remote_id, ip, Self::token_epoch())
    }

    fn verify_token(&self, remote_id: &NodeId, ip: IpAddr, token: &[u8]) -> bool {
        let now = Self::token_epoch();
        let mut ok = false;
        for epoch in [now, now.saturating_sub(1)] {
            let expected = self.make_token_at(remote_id, ip, epoch);
            // 定长比较，避免按字节提前返回
            let mut diff = (token.len() ^ expected.len()) as u8;
            for (a, b) in token.iter().zip(expected.iter()) {
                diff |= a ^ b;
            }
            if diff == 0 {
                ok = true;
            }
        }
        ok
    }

    async fn cache_announce_token(&self, addr: SocketAddr, info_hash: InfoHash, token: &[u8]) {
        if token.is_empty() {
            return;
        }
        let now = std::time::Instant::now();
        let mut cache = self.announce_token_cache.lock().await;
        if cache.len() >= ANNOUNCE_TOKEN_CACHE_MAX {
            cache.retain(|_, (_, t)| now.duration_since(*t) < ANNOUNCE_TOKEN_TTL);
            if cache.len() >= ANNOUNCE_TOKEN_CACHE_MAX {
                // 仍然爆满（大量 hash 同时有效）：清掉最早的一半，保持有界
                let mut keys: Vec<(SocketAddr, InfoHash)> = cache.keys().copied().collect();
                keys.sort_by_key(|k| cache.get(k).map(|(_, t)| *t));
                for k in keys.into_iter().take(cache.len() / 2) {
                    cache.remove(&k);
                }
            }
        }
        cache.insert(
            (Self::canonical_addr(addr), info_hash),
            (token.to_vec(), now),
        );
    }

    async fn cached_announce_token(
        &self,
        addr: SocketAddr,
        info_hash: InfoHash,
    ) -> Option<Vec<u8>> {
        let key = (Self::canonical_addr(addr), info_hash);
        let mut cache = self.announce_token_cache.lock().await;
        match cache.get(&key) {
            Some((tok, at)) if at.elapsed() < ANNOUNCE_TOKEN_TTL => Some(tok.clone()),
            Some(_) => {
                cache.remove(&key);
                None
            }
            None => None,
        }
    }

    // ------------------------------------------------------------------
    // Bootstrap
    // ------------------------------------------------------------------

    /// 启动 bootstrap：解析种子节点 → ping → find_node 自身 ID 填充路由表。
    ///
    /// `enable_ipv6` 为 true 时同时解析 BOOTSTRAP_V6（BEP 32），v6 查询
    /// 由双栈 socket 直接发出。
    /// 仅在路由表为空时执行一次 bootstrap；并发调用串行等待，不会重复查询。
    pub async fn ensure_bootstrapped(self: &Arc<Self>) -> Result<(), String> {
        let _guard = self.bootstrap_lock.lock().await;
        {
            let table = self.table.read().await;
            if !table.is_empty() {
                return Ok(());
            }
        }
        self.bootstrap().await
    }

    pub async fn bootstrap(self: &Arc<Self>) -> Result<(), String> {
        let bootstrap_addrs = resolve_bootstrap(self.enable_ipv6).await;
        if bootstrap_addrs.is_empty() {
            tracing::warn!("无法解析任何 bootstrap 节点");
            return Ok(());
        }
        tracing::debug!(
            count = bootstrap_addrs.len(),
            ipv6 = self.enable_ipv6,
            "DHT bootstrap 节点已解析"
        );

        // 向每个 bootstrap 节点并发发送 find_node（查自身 ID）——
        // 串行时不可达节点各耗一个超时，冷启动会被拖到几十秒
        let target = self.our_id;
        let mut discovered: Vec<NodeEntry> = Vec::new();
        let mut set = tokio::task::JoinSet::new();
        for addr in &bootstrap_addrs {
            let dht = self.clone();
            let addr = *addr;
            set.spawn(async move { (addr, dht.find_node_query(addr, target).await) });
        }
        while let Some(res) = set.join_next().await {
            match res {
                Ok((_, Ok(nodes))) => discovered.extend(nodes),
                Ok((addr, Err(e))) => {
                    tracing::debug!(addr = %addr, error = %e, "bootstrap find_node 失败")
                }
                Err(e) => tracing::debug!(error = %e, "bootstrap find_node 任务失败"),
            }
        }

        // 添加发现的节点到路由表
        {
            let mut table = self.table.write().await;
            for n in &discovered {
                table.add(n.clone());
            }
        }

        // 向新发现的节点继续 find_node（一轮迭代，并发）。
        // 此前只问最近的 K 个（8 个）：每个响应都带一组节点，但大量
        // 健康节点在更外层时路由表仍只有 8+8 个，冷启动 get_peers 的
        // 候选池很快枯竭。全部并发询问（上限与 get_peers 候选池一致）不
        // 增加最坏等待时间（同轮并行，各自 3s 超时），却能一次填满更
        // 多 bucket，为后续每轮查询提供更宽的节点来源。
        let mut seen: HashSet<NodeId> = HashSet::new();
        seen.insert(self.our_id);
        let mut to_query: Vec<NodeEntry> = Vec::new();
        for n in discovered {
            if to_query.len() >= GET_PEERS_CANDIDATES {
                break;
            }
            if seen.insert(n.id) {
                to_query.push(n);
            }
        }
        let mut set = tokio::task::JoinSet::new();
        for n in &to_query {
            let dht = self.clone();
            let addr = n.addr;
            set.spawn(async move { (addr, dht.find_node_query(addr, target).await) });
        }
        while let Some(res) = set.join_next().await {
            match res {
                Ok((_, Ok(nodes))) => {
                    let mut table = self.table.write().await;
                    for n in &nodes {
                        table.add(n.clone());
                    }
                }
                Ok((addr, Err(e))) => {
                    tracing::debug!(addr = %addr, error = %e, "bootstrap 迭代 find_node 失败")
                }
                Err(e) => tracing::debug!(error = %e, "bootstrap 迭代任务失败"),
            }
        }

        let table_len = self.table.read().await.len();
        tracing::info!(nodes = table_len, "DHT bootstrap 完成");
        Ok(())
    }

    // ------------------------------------------------------------------
    // get_peers 迭代查找
    // ------------------------------------------------------------------

    /// 迭代式 get_peers：从路由表最近节点开始，逐层向目标 info_hash 靠近。
    /// 返回找到的 peer 列表与访问过的节点（用于 announce_peer）。
    ///
    /// 两处与旧实现的实质差别（都是为了冷门种子）：
    /// 1. **并发查询**（α=8）：串行时每个不可达节点都要等满 KRPC 超时，
    ///    冷启动一轮就能耗掉 24s。
    /// 2. **不因「找到 peer」就停**：冷门种子往往只有一两个节点回地址，
    ///    停止迭代等于放弃剩下的线索。改为继续向更近的节点问，直到
    ///    候选耗尽 / 时间预算用尽 / 凑够 `GET_PEERS_ENOUGH_PEERS`。
    pub async fn get_peers(
        self: &Arc<Self>,
        info_hash: InfoHash,
    ) -> Result<GetPeersResult, String> {
        let target_node = NodeId::from_info_hash(info_hash);
        let mut visited: HashSet<NodeId> = HashSet::new();
        let mut all_peers: Vec<SocketAddr> = Vec::new();
        let mut announce_nodes: Vec<NodeEntry> = Vec::new();
        let mut all_known: Vec<NodeEntry>;

        // 初始候选：路由表最近的若干节点（多于 K，留出收窄余地）
        {
            let table = self.table.read().await;
            all_known = table.closest(&target_node, GET_PEERS_CANDIDATES);
        }

        // 如果路由表为空，尝试 bootstrap（与后台 bootstrap 串行，避免重复）
        if all_known.is_empty() {
            self.ensure_bootstrapped().await?;
            let table = self.table.read().await;
            all_known = table.closest(&target_node, GET_PEERS_CANDIDATES);
        }

        let start = tokio::time::Instant::now();
        // 首次命中 peer 的时刻（用于命中后收紧，见 GET_PEERS_POST_HIT_BUDGET）
        let mut hit_at: Option<tokio::time::Instant> = None;
        for _ in 0..GET_PEERS_MAX_ROUNDS {
            let now = tokio::time::Instant::now();
            if get_peers_should_stop(
                all_peers.len(),
                now.duration_since(start),
                hit_at.map(|t| now.duration_since(t)),
            ) {
                break;
            }
            // 选出未访问的最近若干节点
            let to_query: Vec<NodeEntry> = all_known
                .iter()
                .filter(|n| !visited.contains(&n.id))
                .take(GET_PEERS_ALPHA)
                .cloned()
                .collect();
            if to_query.is_empty() {
                break;
            }
            for n in &to_query {
                visited.insert(n.id);
            }

            // 并发查询本轮节点：串行会让「有几个不可达节点」直接变成
            // 几倍于 RTT 的冷启动延迟。
            let mut set = tokio::task::JoinSet::new();
            for n in to_query {
                let dht = self.clone();
                set.spawn(async move {
                    let r = dht.get_peers_query(n.addr, info_hash).await;
                    (n, r)
                });
            }

            let mut new_nodes: Vec<NodeEntry> = Vec::new();
            while let Some(joined) = set.join_next().await {
                let Ok((node, r)) = joined else { continue };
                match r {
                    Ok(resp) => {
                        // 只有响应里带 token 的节点才能作为 announce_peer 目标；
                        // 没 token 的节点即使回了 peers，后续宣告也会被它拒绝
                        // （旧实现照样记进去，再补一次 get_peers 仍拿不到 token）。
                        if !resp.token.is_empty() {
                            announce_nodes.push(node.clone());
                        }
                        if let Some(peers) = resp.peers {
                            all_peers.extend(peers.iter().map(|p| p.addr));
                        }
                        // 回了 peers 的节点同样可能带回更近的节点：
                        // 旧实现把两者当成互斥（有 peers 就不看 nodes），
                        // 冷门种子因此丢掉一半线索。
                        for n2 in &resp.nodes {
                            new_nodes.push(n2.clone());
                        }
                    }
                    Err(e) => {
                        tracing::debug!(addr = %node.addr, error = %e, "get_peers 查询失败");
                        // 标记坏节点
                        let mut table = self.table.write().await;
                        table.mark_bad(&node.id);
                    }
                }
            }

            all_peers.sort();
            all_peers.dedup();
            // 命中后只再查一小会儿：不能把「第一个 peer 到手」压到预算尽头
            if !all_peers.is_empty() && hit_at.is_none() {
                hit_at = Some(tokio::time::Instant::now());
            }
            if new_nodes.is_empty() && all_known.iter().all(|n| visited.contains(&n.id)) {
                // 没有新节点，且本轮候选池里所有已知节点都问过了：已经问到网络边缘。
                // 注意不能只看 new_nodes.is_empty() —— all_known 里可能还有前几轮
                // 扩展出、尚未访问的最近节点，提前 break 会把它们直接丢掉。
                break;
            }

            // 合并新旧候选，去重后按距离排序，保留最近的若干
            all_known.extend(new_nodes);
            all_known.sort_by_key(|n| n.id.xor(&target_node));
            all_known.dedup_by(|a, b| a.id == b.id);
            all_known.truncate(GET_PEERS_CANDIDATES);

            // 加入路由表
            let mut table = self.table.write().await;
            for n in &all_known {
                table.add(n.clone());
            }
        }

        // 去重 peer 列表
        all_peers.sort();
        all_peers.dedup();
        // announce_peer 只取前 K 个节点：必须按离 info_hash 由近到远排，
        // 否则 JoinSet 完成顺序决定宣告对象，可能全落在离目标很远、没人来查的节点上。
        announce_nodes.sort_by_key(|n| n.id.xor(&target_node));
        announce_nodes.dedup_by(|a, b| a.id == b.id);

        Ok(GetPeersResult {
            peers: all_peers,
            announce_nodes,
        })
    }

    /// 向找到的节点列表发送 announce_peer（宣告本端持有 info_hash）。
    pub async fn announce_peer(
        self: &Arc<Self>,
        info_hash: InfoHash,
        port: u16,
        announce_nodes: &[NodeEntry],
    ) -> Result<(), String> {
        let mut success = 0;
        for n in announce_nodes.iter().take(K) {
            // 优先复用刚才 get_peers 拿到的 token；未命中/过期才补查。
            let token = match self.cached_announce_token(n.addr, info_hash).await {
                Some(t) => t,
                None => match self.get_peers_query(n.addr, info_hash).await {
                    Ok(resp) => resp.token,
                    Err(_) => continue,
                },
            };
            let tid = gen_tid();
            // implied_port 必须为 false：BEP 5 规定该位为 1 时对端**忽略
            // port 参数**、改用 UDP 包的源端口。本端 announce 走的是 DHT
            // socket（端口与 BT 监听端口通常不同），置 1 会让对端把 DHT
            // 端口当作我们的 BT 端口记下——别人从 DHT 拿到的地址上根本
            // 没人监听，等于宣告了一个死地址。
            let wire = encode_announce_peer(&tid, &self.our_id, &info_hash, port, &token, false);
            // 用 send_raw 确保 tid 匹配（与 recv_loop 共享 socket，
            // 响应可能被 recv_loop 消费；发送成功即视为宣告送达）
            match self.send_raw(&tid, &wire, n.addr).await {
                Ok(_) => success += 1,
                Err(KrpcError::Timeout) => {
                    // 超时仍算发送成功（fire-and-forget 语义）
                    success += 1;
                }
                Err(_) => {}
            }
        }
        tracing::info!(info_hash = %info_hash, port, announced = success, "DHT announce_peer 完成");
        // 同时记入本端已知 peer——端口必须用上面宣告的 BT 监听端口，
        // 不能用 DHT socket 的端口：其他节点向我们查 get_peers 时会拿到
        // 这条记录，端口写错等于把死地址散播出去。
        // DHT socket 绑定在通配地址（0.0.0.0 / [::]），local_addr 的 IP 是
        // 未指定地址，直接记进去会让查我们的节点拿到 0.0.0.0:port 这种
        // 死地址；改用路由探测得到的本机出口 IP（失败则不记）。
        let local = self.local_addr()?;
        if local.ip().is_unspecified() {
            for ip in detect_local_ips().await {
                self.add_known_peer(info_hash, SocketAddr::new(ip, port))
                    .await;
            }
        } else {
            self.add_known_peer(info_hash, SocketAddr::new(local.ip(), port))
                .await;
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // KRPC 查询原语
    // ------------------------------------------------------------------

    /// 发送 find_node 查询并等待响应。
    async fn find_node_query(
        &self,
        addr: SocketAddr,
        target: NodeId,
    ) -> Result<Vec<NodeEntry>, KrpcError> {
        let tid = gen_tid();
        let wire = crate::krpc::encode_find_node(&tid, &self.our_id, &target);
        self.send_and_parse(&tid, &wire, addr)
            .await
            .map(|r| r.nodes)
    }

    /// 发送 get_peers 查询并等待响应。
    async fn get_peers_query(
        &self,
        addr: SocketAddr,
        info_hash: InfoHash,
    ) -> Result<crate::krpc::GetPeersResponse, KrpcError> {
        let tid = gen_tid();
        let wire = encode_get_peers(&tid, &self.our_id, &info_hash);
        let data = self.send_raw(&tid, &wire, addr).await?;

        // 添加响应者到路由表
        let resp = parse_get_peers_response(&data, &tid)?;
        {
            let mut table = self.table.write().await;
            table.add(NodeEntry {
                id: resp.responder_id,
                addr,
            });
        }
        if !resp.token.is_empty() {
            self.cache_announce_token(addr, info_hash, &resp.token).await;
        }
        Ok(resp)
    }

    /// 发送 ping 查询并等待响应。
    #[allow(dead_code)]
    async fn ping_query(&self, addr: SocketAddr) -> Result<NodeId, KrpcError> {
        let tid = gen_tid();
        let wire = encode_ping(&tid, &self.our_id);
        let r = self.send_and_parse(&tid, &wire, addr).await?;
        Ok(r.responder_id)
    }

    /// 发送请求 → 接收响应 → 解析（通用响应）。
    async fn send_and_parse(
        &self,
        tid: &[u8; 2],
        wire: &[u8],
        addr: SocketAddr,
    ) -> Result<crate::krpc::NodeResponse, KrpcError> {
        let data = self.send_raw(tid, wire, addr).await?;
        let resp = parse_response(&data, tid)?;
        // 添加响应者到路由表
        {
            let mut table = self.table.write().await;
            table.add(NodeEntry {
                id: resp.responder_id,
                addr,
            });
        }
        Ok(resp)
    }

    /// 底层发送-接收原语：发送 wire 到 addr，等待匹配 (addr, tid) 的响应。
    ///
    /// 响应由 `recv_loop` 接收后经 `pending` 表分发，本函数只
    /// 等待自己的 oneshot 通道（超时 3s）。发送失败/超时都会摘除登记项，
    /// 避免 pending 表泄漏。
    async fn send_raw(
        &self,
        tid: &[u8; 2],
        wire: &[u8],
        addr: SocketAddr,
    ) -> Result<Vec<u8>, KrpcError> {
        let (tx, rx) = oneshot::channel();
        // 登记键与 recv_loop 的查表键必须同口径：接收侧对源地址做了
        // canonical_addr 规范化（v4-mapped → v4），发送侧的目标地址同样
        // 规范化后再作键，否则双栈 socket 上按 v4 发送、按 v4-mapped 查表
        // 永远不命中（所有查询超时）。
        let key = (Self::canonical_addr(addr), *tid);
        // 先登记再发送——响应可能极快到达，晚登记会丢包
        self.pending.lock().await.insert(key, tx);
        if let Err(e) = self.send_wire(wire, addr).await {
            self.pending.lock().await.remove(&key);
            return Err(KrpcError::Network(e.to_string()));
        }
        match timeout(KRPC_QUERY_TIMEOUT, rx).await {
            Ok(Ok(data)) => Ok(data),
            Ok(Err(_)) => Err(KrpcError::Timeout),
            Err(_) => {
                self.pending.lock().await.remove(&key);
                Err(KrpcError::Timeout)
            }
        }
    }

    /// 保存路由表到文件（异步路径：定期任务调用）。
    ///
    /// 必须用 `read().await`——`RwLock::blocking_read` 在异步执行上下文里
    /// 会直接 panic（"Cannot block the current thread from within a
    /// runtime"），而定期保存任务正是跑在运行时工作线程上：一旦启用
    /// 路由表持久化，5 分钟后必然 panic。
    async fn save_routing_table_async(&self) {
        let Some(path) = &self.routing_table_file else {
            return;
        };
        let j = {
            let table = self.table.read().await;
            table.to_json()
        };
        write_routing_table_file(path, &j);
    }

    /// 保存路由表到文件（同步路径：`shutdown` 调用）。
    ///
    /// 拿不到读锁就跳过本轮，绝不阻塞当前线程（可能在异步上下文里被调用）。
    fn save_routing_table(&self) {
        let Some(path) = &self.routing_table_file else {
            return;
        };
        let Ok(table) = self.table.try_read() else {
            tracing::warn!("路由表正被占用，跳过本次保存");
            return;
        };
        let j = table.to_json();
        drop(table);
        write_routing_table_file(path, &j);
    }
}

/// 探测本机对外出口 IP（UDP connect 只查路由表，不发包）。
/// 返回可用的 IPv4（有默认路由时）以及可能的 IPv6 地址。
async fn detect_local_ips() -> Vec<IpAddr> {
    let mut ips = Vec::new();
    if let Ok(s) = UdpSocket::bind("0.0.0.0:0").await {
        if s.connect("8.8.8.8:53").await.is_ok() {
            if let Ok(addr) = s.local_addr() {
                if !addr.ip().is_unspecified() {
                    ips.push(addr.ip());
                }
            }
        }
    }
    if let Ok(s) = UdpSocket::bind("[::]:0").await {
        if s.connect("[2001:4860:4860::8888]:53").await.is_ok() {
            if let Ok(addr) = s.local_addr() {
                let ip = match addr.ip() {
                    IpAddr::V6(v6) => v6
                        .to_ipv4_mapped()
                        .map(IpAddr::V4)
                        .unwrap_or(IpAddr::V6(v6)),
                    v4 => v4,
                };
                if !ip.is_unspecified() && !ips.contains(&ip) {
                    ips.push(ip);
                }
            }
        }
    }
    ips
}

/// 路由表 JSON 落盘（临时文件 + rename 原子替换）。
fn write_routing_table_file(path: &Path, j: &serde_json::Value) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("json.tmp");
    if serde_json::to_string_pretty(j)
        .map_err(|e| e.to_string())
        .and_then(|text| {
            std::fs::write(&tmp, text).map_err(|e| e.to_string())?;
            std::fs::rename(&tmp, path).map_err(|e| e.to_string())
        })
        .is_err()
    {
        tracing::warn!("DHT 路由表保存失败");
    }
}

// ----------------------------------------------------------------------
// 辅助函数
// ----------------------------------------------------------------------

/// 若数据包是 KRPC 响应（`y` 为 `r`/`e`）且含 2 字节事务 id，返回其 tid。
///
/// 响应不能交给 `handle_incoming`（只识别 `y=q` 查询，其余静默丢弃），
/// 必须由 `recv_loop` 借此函数识别后投递给对应的等待者。
fn response_tid(data: &[u8]) -> Option<[u8; 2]> {
    let v = xfer_bencode::decode(data).ok()?;
    let d = v.as_dict()?;
    match d.get(b"y".as_slice()).and_then(Value::as_str) {
        Some("r") | Some("e") => {}
        _ => return None,
    }
    let t = d.get(b"t".as_slice()).and_then(Value::as_bytes)?;
    if t.len() != 2 {
        return None;
    }
    Some([t[0], t[1]])
}

/// 解析 bootstrap 节点地址（DNS → SocketAddr）。
///
/// `enable_ipv6` 时一并解析 BOOTSTRAP_V6（IPv6 节点）；单族解析失败
/// 只记 debug，不影响另一族。两族都解析不到时退回已知 IPv4 兜底 IP。
async fn resolve_bootstrap(enable_ipv6: bool) -> Vec<SocketAddr> {
    // **并发解析**：串行时每个慢/挂掉的域名都要等满一次 DNS 超时，冷启动
    // 的第一跳就耗在这上面（bootstrap 域名常年有一两个解析不出来）。
    let mut set = tokio::task::JoinSet::new();
    for (host, port) in crate::BOOTSTRAP_V4 {
        let (host, port) = (*host, *port);
        set.spawn(async move { (true, tokio::net::lookup_host(format!("{host}:{port}")).await) });
    }
    if enable_ipv6 {
        for (host, port) in crate::BOOTSTRAP_V6 {
            let (host, port) = (*host, *port);
            set.spawn(async move { (false, tokio::net::lookup_host(format!("{host}:{port}")).await) });
        }
    }
    let mut addrs = Vec::new();
    while let Some(joined) = set.join_next().await {
        let Ok((want_v4, Ok(iter))) = joined else {
            continue;
        };
        for a in iter {
            // IPv4 bootstrap 只取 A 记录，IPv6 bootstrap 只取 AAAA
            if want_v4 == a.is_ipv4() {
                addrs.push(a);
            }
        }
    }
    // 全部失败：回退已知 IPv4 IP（避免 DNS 故障导致完全无法 bootstrap）
    if addrs.iter().all(|a| !a.is_ipv4()) {
        addrs.push("67.215.218.13:6881".parse().unwrap()); // dht.libtorrent.org 常用 IP
    }
    addrs
}

/// 解析绑定地址：优先按 IP 字面量（允许 "[::]" 这种带方括号写法），
/// 失败再走 DNS。
///
/// `UdpSocket::bind(("[::]", port))` 会把 "[::]" 原样交给 DNS 解析器，
/// macOS 报 `nodename nor servname provided` → IPv6 双栈绑定必然失败，
/// BEP 32（DHT over IPv6）整条链路不可用，只能回退纯 IPv4。
async fn resolve_bind_addr(host: &str, port: u16) -> Result<SocketAddr, String> {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| format!("DHT 绑定地址解析失败（{host}）: {e}"))?
        .next()
        .ok_or_else(|| format!("DHT 绑定地址无解析结果（{host}）"))
}

/// 从文件加载路由表。
fn load_routing_table(path: &std::path::Path) -> Option<RoutingTable> {
    let text = std::fs::read_to_string(path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&text).ok()?;
    RoutingTable::from_json(&v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UdpSocket;

    /// 创建一个模拟 KRPC 节点（接收 ping/find_node/get_peers 并响应）。
    async fn spawn_mock_krpc_node(id: NodeId, port: u16) -> Arc<UdpSocket> {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", port)).await.unwrap());
        let s = socket.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            while let Ok((n, from)) = s.recv_from(&mut buf).await {
                let data = &buf[..n];
                match parse_query(data) {
                    Ok(IncomingQuery::Ping { tid, .. }) => {
                        let resp = encode_response(&tid, &id, &[], None);
                        let _ = s.send_to(&resp, from).await;
                    }
                    Ok(IncomingQuery::FindNode { tid, .. }) => {
                        // 返回 2 个假节点
                        let nodes = vec![
                            NodeEntry {
                                id: NodeId::from_bytes(&[1; 20]),
                                addr: "127.0.0.1:7001".parse().unwrap(),
                            },
                            NodeEntry {
                                id: NodeId::from_bytes(&[2; 20]),
                                addr: "127.0.0.1:7002".parse().unwrap(),
                            },
                        ];
                        let resp = encode_response(&tid, &id, &nodes, None);
                        let _ = s.send_to(&resp, from).await;
                    }
                    Ok(IncomingQuery::GetPeers { tid, info_hash, .. }) => {
                        let token = b"mock_tok".to_vec();
                        // 返回一个假 peer
                        let peer = PeerAddr {
                            addr: "127.0.0.1:51413".parse().unwrap(),
                        };
                        let resp = crate::krpc::encode_get_peers_response_with_peers(
                            &tid,
                            &id,
                            &[peer],
                            &token,
                        );
                        let _ = s.send_to(&resp, from).await;
                        // 同时也返回 nodes
                        let _ = info_hash; // 避免 unused 警告
                    }
                    _ => {}
                }
            }
        });
        socket
    }

    #[test]
    fn token_binds_remote_ip_and_rotates() {
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"token-test")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        });
        // 在同步测试里直接构造需要运行时；改用手动构造字段不可行，
        // 统一放到下面的 tokio 测试覆盖，这里只验证静态常量关系。
        let _ = dht;
        assert_eq!(Dht::TOKEN_EPOCH_SECS, 300);
    }

    #[tokio::test]
    async fn token_verifies_same_ip_and_rejects_other_ip_or_stale_epoch() {
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"token-test")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        let remote = node_id_from_seed(b"remote-node");
        let ip: IpAddr = "203.0.113.9".parse().unwrap();
        let other_ip: IpAddr = "203.0.113.10".parse().unwrap();
        let token = dht.make_token(&remote, ip);
        assert!(dht.verify_token(&remote, ip, &token));
        assert!(!dht.verify_token(&remote, other_ip, &token));
        // v4-mapped 与 IPv4 同口径
        let mapped: IpAddr = "::ffff:203.0.113.9".parse().unwrap();
        assert!(dht.verify_token(&remote, mapped, &token));
        // 上一个时间片仍兼容，过期两片以上失效
        let epoch = Dht::token_epoch();
        let old = dht.make_token_at(&remote, ip, epoch.saturating_sub(1));
        assert!(dht.verify_token(&remote, ip, &old));
        let too_old = dht.make_token_at(&remote, ip, epoch.saturating_sub(3));
        assert!(!dht.verify_token(&remote, ip, &too_old));
        // 错误 token 不得通过
        assert!(!dht.verify_token(&remote, ip, b"wrongtok"));
    }

    #[tokio::test]
    async fn dht_ping_and_find_node() {
        let mock_id = node_id_from_seed(b"mock-node-1");
        let mock_socket = spawn_mock_krpc_node(mock_id, 0).await;
        let mock_addr = mock_socket.local_addr().unwrap();

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-dht")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        // 查询依赖 recv_loop 分发响应，测试须显式启动
        dht.spawn_background();

        // find_node 查询
        let target = NodeId::random();
        let nodes = dht.find_node_query(mock_addr, target).await.unwrap();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0].id, NodeId::from_bytes(&[1; 20]));
        assert_eq!(nodes[1].id, NodeId::from_bytes(&[2; 20]));

        // 响应者应被加入路由表（至少 1 个——响应者自身；
        // 返回的假节点可能被分到同一 bucket 导致部分被拒）
        let table = dht.table.read().await;
        assert!(!table.is_empty(), "路由表不应为空");
    }

    #[tokio::test]
    async fn dht_get_peers_returns_peers() {
        let mock_id = node_id_from_seed(b"mock-node-peers");
        let mock_socket = spawn_mock_krpc_node(mock_id, 0).await;
        let mock_addr = mock_socket.local_addr().unwrap();

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-dht-peers")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();

        let ih = InfoHash::from_bytes(&[0x42; 20]);
        let resp = dht.get_peers_query(mock_addr, ih).await.unwrap();
        assert!(resp.peers.is_some());
        assert_eq!(resp.peers.as_ref().unwrap()[0].addr.port(), 51413);
        assert_eq!(resp.token, b"mock_tok".to_vec());
    }

    #[tokio::test]
    async fn dht_iterative_get_peers() {
        // 设置 3 个 mock 节点
        let mut mock_addrs = Vec::new();
        for i in 0..3u8 {
            let mut seed = b"mock".to_vec();
            seed.push(i);
            let id = node_id_from_seed(&seed);
            let s = spawn_mock_krpc_node(id, 0).await;
            mock_addrs.push(s.local_addr().unwrap());
        }

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-iter")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();

        // 预填路由表
        {
            let mut table = dht.table.write().await;
            for (i, addr) in mock_addrs.iter().enumerate() {
                let mut seed = b"mock".to_vec();
                seed.push(i as u8);
                table.add(NodeEntry {
                    id: node_id_from_seed(&seed),
                    addr: *addr,
                });
            }
        }

        let ih = InfoHash::from_bytes(&[0x42; 20]);
        let result = dht.get_peers(ih).await.unwrap();
        assert!(!result.peers.is_empty());
        assert!(result.peers.contains(&"127.0.0.1:51413".parse().unwrap()));
    }

    /// 构造「peers 与 nodes 同时返回」的 get_peers 响应。
    ///
    /// 这是真实 DHT 的常态，但 `encode_get_peers_response_with_peers` 只
    /// 编 values/token，没有 nodes —— 测试里单独拼一份。
    fn encode_peers_and_nodes(
        tid: &[u8],
        id: &NodeId,
        peers: &[std::net::Ipv4Addr],
        nodes: &[NodeEntry],
    ) -> Vec<u8> {
        use std::collections::BTreeMap;
        use xfer_bencode::encode;
        let mut r = BTreeMap::new();
        r.insert(b"id".to_vec(), Value::Bytes(id.as_bytes().to_vec()));
        let values: Vec<Value> = peers
            .iter()
            .map(|ip| {
                let mut b = Vec::with_capacity(6);
                b.extend_from_slice(&ip.octets());
                b.extend_from_slice(&51413u16.to_be_bytes());
                Value::Bytes(b)
            })
            .collect();
        if !values.is_empty() {
            r.insert(b"values".to_vec(), Value::List(values));
        }
        let mut nb = Vec::new();
        for n in nodes {
            if let SocketAddr::V4(a) = n.addr {
                nb.extend_from_slice(n.id.as_bytes());
                nb.extend_from_slice(&a.ip().octets());
                nb.extend_from_slice(&a.port().to_be_bytes());
            }
        }
        if !nb.is_empty() {
            r.insert(b"nodes".to_vec(), Value::Bytes(nb));
        }
        r.insert(b"token".to_vec(), Value::Bytes(b"tok".to_vec()));
        let mut top = BTreeMap::new();
        top.insert(b"t".to_vec(), Value::Bytes(tid.to_vec()));
        top.insert(b"y".to_vec(), Value::Bytes(b"r".to_vec()));
        top.insert(b"r".to_vec(), Value::Dict(r));
        encode(&Value::Dict(top))
    }

    /// 模拟一个「回 N 个 peer（可选指路到更近节点）」的 get_peers 节点。
    async fn spawn_mock_get_peers_node(
        id: NodeId,
        port: u16,
        peers: u8,
        ip_base: u8,
        nodes: Vec<NodeEntry>,
    ) -> Arc<UdpSocket> {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", port)).await.unwrap());
        let s = socket.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            while let Ok((n, from)) = s.recv_from(&mut buf).await {
                let data = &buf[..n];
                let Ok(IncomingQuery::GetPeers { tid, .. }) = parse_query(data) else {
                    continue;
                };
                let addrs: Vec<std::net::Ipv4Addr> = (0..peers)
                    .map(|i| std::net::Ipv4Addr::new(127, 0, 1, ip_base.wrapping_add(i)))
                    .collect();
                let resp = encode_peers_and_nodes(&tid, &id, &addrs, &nodes);
                let _ = s.send_to(&resp, from).await;
            }
        });
        socket
    }

    /// 命中后必须**很快**返回：调用方要等整个 get_peers 结束才拨号，
    /// 死等满 8s 会把「第一个 peer 到手」推到预算尽头。
    #[test]
    fn get_peers_stops_soon_after_first_hit() {
        // 还没有 peer：可以用满总预算
        assert!(!get_peers_should_stop(0, Duration::from_secs(7), None));
        assert!(get_peers_should_stop(0, GET_PEERS_BUDGET, None));
        // 有 1 个 peer（冷门种子）：命中后 2s 必须收工，不能等满 8s
        assert!(!get_peers_should_stop(
            1,
            Duration::from_secs(1),
            Some(Duration::from_secs(1))
        ));
        assert!(get_peers_should_stop(
            1,
            Duration::from_secs(3),
            Some(GET_PEERS_POST_HIT_BUDGET)
        ));
        // 凑够最小批量：立刻收工（热门种子的常态）
        assert!(get_peers_should_stop(
            GET_PEERS_ENOUGH_PEERS,
            Duration::ZERO,
            None
        ));
        // 「命中后收紧」必须真的更紧，否则这条逻辑名不副实
        assert!(GET_PEERS_POST_HIT_BUDGET < GET_PEERS_BUDGET);
        assert!(GET_PEERS_ENOUGH_PEERS > 0);
    }

    /// 冷门种子：**第一个回 peers 的节点不能终止迭代**。
    ///
    /// 旧实现有两个叠加缺陷：
    /// 1. 把 `values` 与 `nodes` 当互斥（`if peers {..} else {nodes}`），
    ///    回了 peers 的节点附带的更近节点被整包丢掉；
    /// 2. 一见到 peers 就 break。
    /// 于是「A 有 1 个 peer 且指路到 B，B 还有 2 个 peer」只能拿到 1 个 ——
    /// 冷门种子恰恰全是这种形状。
    #[tokio::test]
    async fn dht_get_peers_keeps_exploring_after_first_hit() {
        let b_id = node_id_from_seed(b"rare-b");
        let b_sock = spawn_mock_get_peers_node(b_id, 0, 2, 40, Vec::new()).await;
        let b_addr = b_sock.local_addr().unwrap();
        // A：1 个 peer + 指路到 B
        let a_id = node_id_from_seed(b"rare-a");
        let a_sock = spawn_mock_get_peers_node(
            a_id,
            0,
            1,
            30,
            vec![NodeEntry {
                id: b_id,
                addr: b_addr,
            }],
        )
        .await;
        let a_addr = a_sock.local_addr().unwrap();

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-rare")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();
        {
            let mut table = dht.table.write().await;
            table.add(NodeEntry {
                id: a_id,
                addr: a_addr,
            });
        }

        let ih = InfoHash::from_bytes(&[0x77; 20]);
        let result = dht.get_peers(ih).await.unwrap();
        assert!(
            result.peers.len() >= 3,
            "回 peers 的节点指路后必须继续迭代（应拿到 3 个），实际 {}: {:?}",
            result.peers.len(),
            result.peers
        );
        assert!(result.peers.contains(&"127.0.1.30:51413".parse().unwrap()));
        assert!(result.peers.contains(&"127.0.1.40:51413".parse().unwrap()));
        // 两个节点都答过 → 都可作为 announce 目标（冷门种子要靠它挂名）
        assert_eq!(result.announce_nodes.len(), 2, "回 peers 的节点也要记进 announce 目标");

        dht.shutdown();
    }

    #[tokio::test]
    async fn dht_responds_to_ping() {
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"responder")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let dht_addr = dht.local_addr().unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tid = gen_tid();
        let our_id = NodeId::random();
        let wire = encode_ping(&tid, &our_id);
        client.send_to(&wire, dht_addr).await.unwrap();

        let mut buf = vec![0u8; 1024];
        let (n, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .expect("超时")
            .unwrap();
        let resp = parse_response(&buf[..n], &tid).unwrap();
        assert_eq!(resp.responder_id, dht.our_id());

        dht.shutdown();
    }

    #[tokio::test]
    async fn dht_token_roundtrip() {
        // 验证 announce_peer 的 token 校验
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"token-test")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let dht_addr = dht.local_addr().unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let remote_id = NodeId::random();

        // 1. get_peers 获取 token
        let ih = InfoHash::from_bytes(&[0x55; 20]);
        let tid = gen_tid();
        let wire = encode_get_peers(&tid, &remote_id, &ih);
        client.send_to(&wire, dht_addr).await.unwrap();

        let mut buf = vec![0u8; 2048];
        let (n, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp = parse_get_peers_response(&buf[..n], &tid).unwrap();
        assert!(!resp.token.is_empty());

        // 2. 用正确 token announce_peer
        let tid2 = gen_tid();
        let client_port = client.local_addr().unwrap().port();
        let wire = encode_announce_peer(&tid2, &remote_id, &ih, client_port, &resp.token, false);
        client.send_to(&wire, dht_addr).await.unwrap();

        let (n, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        let resp2 = parse_response(&buf[..n], &tid2).unwrap();
        assert_eq!(resp2.responder_id, dht.our_id());

        // 3. 用错误 token announce_peer → 应收到错误
        let tid3 = gen_tid();
        let wire = encode_announce_peer(&tid3, &remote_id, &ih, client_port, b"wrong", false);
        client.send_to(&wire, dht_addr).await.unwrap();

        let (n, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        match parse_response(&buf[..n], &tid3) {
            Err(KrpcError::Remote { .. }) => {} // 预期错误
            _ => panic!("错误 token 应返回错误"),
        }

        dht.shutdown();
    }

    // ------------------------------------------------------------------
    // DHT over IPv6（BEP 32）
    // ------------------------------------------------------------------

    /// 模拟 IPv6 KRPC 节点：响应 ping / find_node（回 nodes6）/ get_peers
    /// （回 peers6）。绑定失败（机器无 IPv6 栈）返回 None，测试跳过。
    async fn spawn_mock_krpc_node_v6(id: NodeId) -> Option<Arc<UdpSocket>> {
        let socket = Arc::new(UdpSocket::bind(("[::1]", 0)).await.ok()?);
        let s = socket.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            while let Ok((n, from)) = s.recv_from(&mut buf).await {
                let data = &buf[..n];
                match parse_query(data) {
                    Ok(IncomingQuery::Ping { tid, .. }) => {
                        let resp = encode_response(&tid, &id, &[], None);
                        let _ = s.send_to(&resp, from).await;
                    }
                    Ok(IncomingQuery::FindNode { tid, .. }) => {
                        // 回 IPv6 节点（nodes6 字段）
                        let nodes6 = vec![NodeEntry {
                            id: NodeId::from_bytes(&[0xA1; 20]),
                            addr: "[::1]:7001".parse().unwrap(),
                        }];
                        let resp = encode_response_v6(&tid, &id, &[], &nodes6, None);
                        let _ = s.send_to(&resp, from).await;
                    }
                    Ok(IncomingQuery::GetPeers { tid, .. }) => {
                        // 回 peers6（18 字节 compact）
                        let mut c = Vec::new();
                        c.extend_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
                        c.extend_from_slice(&51414u16.to_be_bytes());
                        let mut r = std::collections::BTreeMap::new();
                        r.insert(b"id".to_vec(), xfer_bencode::Value::Bytes(id.as_bytes().to_vec()));
                        r.insert(
                            b"token".to_vec(),
                            xfer_bencode::Value::Bytes(b"tok6".to_vec()),
                        );
                        r.insert(b"peers6".to_vec(), xfer_bencode::Value::Bytes(c));
                        let mut top = std::collections::BTreeMap::new();
                        top.insert(b"t".to_vec(), xfer_bencode::Value::Bytes(tid.to_vec()));
                        top.insert(b"y".to_vec(), xfer_bencode::Value::Bytes(b"r".to_vec()));
                        top.insert(b"r".to_vec(), xfer_bencode::Value::Dict(r));
                        let resp = xfer_bencode::encode(&xfer_bencode::Value::Dict(top));
                        let _ = s.send_to(&resp, from).await;
                    }
                    _ => {}
                }
            }
        });
        Some(socket)
    }

    #[tokio::test]
    async fn dht_ipv6_binds_and_queries_nodes6() {
        let mock_id = node_id_from_seed(b"mock-v6-node");
        let Some(mock) = spawn_mock_krpc_node_v6(mock_id).await else {
            // 环境无 IPv6：跳过（不算失败）
            return;
        };
        let mock_addr = mock.local_addr().unwrap();
        assert!(mock_addr.is_ipv6());

        // enable_ipv6 + 未显式指定 bind_addr → 默认绑双栈 "[::]"；
        // 这里为了不依赖全局 v6 地址，显式绑回环
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-dht-v6")),
            bind_addr: Some("[::1]".into()),
            listen_port: 0,
            routing_table_file: None,
            enable_ipv6: true,
        })
        .await
        .unwrap();
        dht.spawn_background();
        assert!(dht.local_addr().unwrap().is_ipv6());
        assert!(dht.enable_ipv6());

        // find_node：响应里的 nodes6 应被解析为 IPv6 节点
        let nodes = dht.find_node_query(mock_addr, NodeId::random()).await.unwrap();
        assert_eq!(nodes.len(), 1);
        assert!(nodes[0].addr.is_ipv6());
        assert_eq!(nodes[0].addr.port(), 7001);

        // get_peers：响应里的 peers6 应被解析为 IPv6 peer
        let ih = InfoHash::from_bytes(&[0x77; 20]);
        let resp = dht.get_peers_query(mock_addr, ih).await.unwrap();
        let peers = resp.peers.expect("应返回 peers6 解析出的 peer");
        assert_eq!(peers.len(), 1);
        assert!(peers[0].addr.is_ipv6());
        assert_eq!(peers[0].addr.port(), 51414);
        assert_eq!(resp.token, b"tok6".to_vec());

        dht.shutdown();
    }

    #[tokio::test]
    async fn dht_v6_requester_receives_nodes6() {
        let mock_id = node_id_from_seed(b"mock-v6-requester");
        let Some(mock) = spawn_mock_krpc_node_v6(mock_id).await else {
            return;
        };
        let _mock_addr = mock.local_addr().unwrap();

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-dht-v6-resp")),
            bind_addr: Some("[::1]".into()),
            listen_port: 0,
            routing_table_file: None,
            enable_ipv6: true,
        })
        .await
        .unwrap();
        dht.spawn_background();

        // 路由表里同时放 v4 与 v6 节点
        {
            let mut table = dht.table.write().await;
            table.add(NodeEntry {
                id: NodeId::from_bytes(&[1; 20]),
                addr: "127.0.0.1:7001".parse().unwrap(),
            });
            table.add(NodeEntry {
                id: NodeId::from_bytes(&[2; 20]),
                addr: "[::1]:7002".parse().unwrap(),
            });
        }

        // 模拟 IPv6 请求方发 find_node：应收到 nodes6（v6 节点）
        let client = UdpSocket::bind(("[::1]", 0)).await.unwrap();
        let client_id = node_id_from_seed(b"v6-client");
        let tid = gen_tid();
        let wire = crate::krpc::encode_find_node(&tid, &client_id, &NodeId::random());
        client.send_to(&wire, dht.local_addr().unwrap()).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let (n, from) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from, dht.local_addr().unwrap(), "回复应来自 DHT 自身");
        let resp = parse_response(&buf[..n], &tid).unwrap();
        assert!(
            resp.nodes.iter().any(|node| node.addr.is_ipv6()),
            "v6 请求方应收到 nodes6 中的 IPv6 节点"
        );

        dht.shutdown();
    }

    #[tokio::test]
    async fn dht_v4_only_requester_gets_no_v6_nodes() {
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"test-dht-v4-resp")),
            bind_addr: Some("127.0.0.1".into()),
            listen_port: 0,
            routing_table_file: None,
            enable_ipv6: true,
        })
        .await
        .unwrap();
        dht.spawn_background();
        {
            let mut table = dht.table.write().await;
            table.add(NodeEntry {
                id: NodeId::from_bytes(&[1; 20]),
                addr: "127.0.0.1:7001".parse().unwrap(),
            });
            table.add(NodeEntry {
                id: NodeId::from_bytes(&[2; 20]),
                addr: "[::1]:7002".parse().unwrap(),
            });
        }
        // IPv4 请求方：只回 nodes（v4），不塞 nodes6
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let client_id = node_id_from_seed(b"v4-client");
        let tid = gen_tid();
        let wire = crate::krpc::encode_find_node(&tid, &client_id, &NodeId::random());
        client.send_to(&wire, dht.local_addr().unwrap()).await.unwrap();
        let mut buf = vec![0u8; 4096];
        let (n, from) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from, dht.local_addr().unwrap(), "回复应来自 DHT 自身");
        let resp = parse_response(&buf[..n], &tid).unwrap();
        assert!(resp.nodes.iter().all(|node| node.addr.is_ipv4()));

        dht.shutdown();
    }

    /// 查询响应必须来自「被查询的那个地址」才会被采纳。
    ///
    /// 待响应表若只按 tid 索引，任意主机只要猜中 16 位事务 id 就能把
    /// 伪造响应注入本地查询（peers 会直接进 BT 连接队列）；一轮并发
    /// 查询数百个 tid 时，撞号也会把响应错投给另一个节点的等待者。
    #[tokio::test]
    async fn dht_response_requires_matching_source_addr() {
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"pending-key")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();
        let dht_addr = dht.local_addr().unwrap();

        // 被查询方（合法响应来源）与第三方（错配来源）
        let queried = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let queried_addr = queried.local_addr().unwrap();
        let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        let tid: [u8; 2] = [0xAB, 0xCD];
        let (tx, mut rx) = oneshot::channel();
        dht.pending.lock().await.insert((queried_addr, tid), tx);

        let resp = encode_response(&tid, &NodeId::random(), &[], None);

        // 第三方持有完全正确的 tid，但来源地址不是被查询方 → 不得采纳
        stranger.send_to(&resp, dht_addr).await.unwrap();
        assert!(
            timeout(Duration::from_millis(300), &mut rx).await.is_err(),
            "来自非被查询地址的响应被错误采纳（猜中 tid 即可注入）"
        );

        // 被查询方回同一个响应 → 正常投递
        queried.send_to(&resp, dht_addr).await.unwrap();
        let got = timeout(Duration::from_secs(2), rx)
            .await
            .expect("被查询方的响应应被投递")
            .unwrap();
        assert_eq!(got, resp);

        dht.shutdown();
    }

    /// announce_peer 必须显式声明 `implied_port=0`（BEP 5）。
    ///
    /// 回归点：此前恒传 `true`，而对端在 implied_port=1 时会**忽略
    /// port 参数**、改用 UDP 包的源端口。本端 announce 走的是 DHT
    /// socket（端口与 BT 监听端口通常不同），于是对端把 DHT 端口记成
    /// 我们的 BT 端口——别的节点拿到这个地址去连，那里没人监听。
    #[tokio::test]
    async fn announce_peer_declares_explicit_port() {
        let mock_id = node_id_from_seed(b"mock-announce");
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let mock_addr = socket.local_addr().unwrap();
        // (implied_port, port) 实际收到的宣告参数
        let captured: Arc<Mutex<Vec<(bool, Option<u16>)>>> = Arc::new(Mutex::new(Vec::new()));
        {
            let s = socket.clone();
            let cap = captured.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                while let Ok((n, from)) = s.recv_from(&mut buf).await {
                    match parse_query(&buf[..n]) {
                        Ok(IncomingQuery::GetPeers { tid, .. }) => {
                            // 提供 token（announce 前置条件）
                            let resp = crate::krpc::encode_get_peers_response_with_peers(
                                &tid,
                                &mock_id,
                                &[],
                                b"mock_tok",
                            );
                            let _ = s.send_to(&resp, from).await;
                        }
                        Ok(IncomingQuery::AnnouncePeer {
                            tid,
                            implied_port,
                            port,
                            ..
                        }) => {
                            cap.lock().await.push((implied_port, port));
                            let resp = encode_response(&tid, &mock_id, &[], None);
                            let _ = s.send_to(&resp, from).await;
                        }
                        _ => {}
                    }
                }
            });
        }

        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"announcer")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: None,
            enable_ipv6: false,
        })
        .await
        .unwrap();
        dht.spawn_background();

        let ih = InfoHash::from_bytes(&[0x77; 20]);
        dht.announce_peer(
            ih,
            51413,
            &[NodeEntry {
                id: mock_id,
                addr: mock_addr,
            }],
        )
        .await
        .unwrap();

        let got = captured.lock().await;
        assert_eq!(got.len(), 1, "应向 mock 节点发出一次 announce_peer");
        assert!(
            !got[0].0,
            "implied_port 必须为 0，否则对端按 DHT 源端口记录我们的 BT 端口"
        );
        assert_eq!(got[0].1, Some(51413), "port 必须是 BT 监听端口");

        dht.shutdown();
    }

    /// 路由表保存必须在异步上下文里可用。
    ///
    /// 回归点：此前两条路径都走 `blocking_read`，而定期保存任务跑在运行时
    /// 工作线程上、`shutdown` 也可能被异步调用方触发——`blocking_read`
    /// 在异步上下文直接 panic（"Cannot block the current thread from
    /// within a runtime"），即启用路由表持久化后引擎会崩。
    #[tokio::test]
    async fn routing_table_persist_survives_async_context() {
        let dir = std::env::temp_dir().join(format!("xfer-dht-rt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("rt.json");
        let dht = Dht::new(DhtConfig {
            node_id: Some(node_id_from_seed(b"rt-persist")),
            listen_port: 0,
            bind_addr: Some("127.0.0.1".into()),
            routing_table_file: Some(path.clone()),
            enable_ipv6: false,
        })
        .await
        .unwrap();
        {
            let mut t = dht.table.write().await;
            t.add(NodeEntry {
                id: NodeId::from_bytes(&[7; 20]),
                addr: "127.0.0.1:7001".parse().unwrap(),
            });
        }

        // 异步路径（定期保存）
        dht.save_routing_table_async().await;
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("127.0.0.1:7001"), "路由表应已落盘: {text}");
        // 同步路径（shutdown）在异步上下文里同样不得 panic
        dht.save_routing_table();
        // 锁被占用时同步路径只跳过，不阻塞
        {
            let _held = dht.table.write().await;
            dht.save_routing_table();
        }

        dht.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
