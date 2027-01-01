//! BT 下载引擎（M2/M3/M4/M5/M7）：
//! tracker announce（HTTP + UDP）+ 多 peer 并行下载 +
//! rarest-first 选片 + piece 校验落盘 + 阻塞语义（BEP 3）+ DHT peer 发现 +
//! MSE 加密集成（BEP 8）+ 精细调度（自适应流水线/冷启动突发/慢速节点淘汰/限速/seed 模式）。
//!
//! 设计：单控制器（TorrentEngine）+ 每 peer 一个 tokio 任务。
//! 一片同一时刻只分配给一个 peer（独占至完成/断开），rarest-first 选择；
//! 块级请求流水线自适应 16→256（按水位批量补齐，不是每块一条小包）；
//! 被 choke 时保留已收块与片归属一段时间（见 CHOKE_GRACE），超时才归还。
//! M5 新增：请求流水线自适应、30s 连接超时、冷启动突发连接、
//! 慢速节点淘汰、限速、seed 模式、MSE 集成、uTP-first 探测。
//! M7 新增：Fast Extension (BEP 6) 完整集成、Extension Protocol (BEP 10) + PEX (BEP 11)、
//! Choking 算法（Leecher/Seeder）、Keep-alive 定时优化、Have 广播、
//! 消息洪泛检测、非活跃连接断开、Allowed Fast Set 计算。

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use xfer_bencode::TorrentMeta;
use xfer_dht::{Dht, DhtConfig};
use xfer_discovery::lsd::{LSD_ANNOUNCE_INTERVAL, LSD_LISTEN_TIMEOUT};
use xfer_discovery::{Lsd, LsdConfig, PortMappingProtocol, UpnpClient, UdpTracker};
use xfer_storage::{
    PieceLayout, PieceMap, PieceStore, verify_piece,
};
use xfer_transport::{UtpManager, UtpManagerHandle, UtpStream};
use xfer_types::{InfoHash, PeerId, ENGINE_NAME, ENGINE_VERSION};

use crate::antileech::AntiLeechSnapshot;
use crate::message::{
    encode_handshake, supports_dht, supports_extension, supports_fast_extension,
    Handshake, Message, PeerReader, BLOCK_SIZE,
};
use crate::mse::EncryptedStream;
use crate::scheduler::{PeerSample, PeerScheduler, PeerSchedulerConfig, ScheduleAction};
use crate::tracker::{
    announce, announce_via_ipv6, has_global_ipv6_route, AnnounceRequest, AnnounceResponse,
};
use crate::weft::{self, WeftLeases};
use crate::weft_credit::{
    epoch_index, CreditLedger, PrefixKey, ServeDecision, CAP_CREDIT, CAP_RELAY,
};
use crate::weft_relay::{bitset_get, bitset_len, WeftMessage, WeftRelay, UT_WEFT_EXT_ID};

/// 统一 peer 流：明文 TCP 或 MSE 加密流。
/// EncryptedStream 已实现 AsyncRead + AsyncWrite，可直接传递给 PeerReader。
#[allow(clippy::large_enum_variant)]
pub enum PeerStream {
    Plain(TcpStream),
    Encrypted(EncryptedStream<TcpStream>),
    PlainUtp(UtpStream),
    EncryptedUtp(EncryptedStream<UtpStream>),
}

/// 对端连接的传输协议（PeerInfo.protocol 展示 + 拨号策略）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Tcp,
    Utp,
}

impl TransportKind {
    pub fn as_str(self) -> &'static str {
        match self {
            TransportKind::Tcp => "tcp",
            TransportKind::Utp => "utp",
        }
    }
}

/// 把具体传输（TcpStream / UtpStream）包装成统一的 [`PeerStream`]。
///
/// run_peer 泛型于传输类型，握手完成后经此 trait 收敛到 PeerStream 枚举，
/// 后续读写/消息循环对传输类型无感。
trait IntoPeerStream: Sized {
    const TRANSPORT: TransportKind;
    fn into_plain(self) -> PeerStream;
    fn into_encrypted(enc: EncryptedStream<Self>) -> PeerStream;
}

impl IntoPeerStream for TcpStream {
    const TRANSPORT: TransportKind = TransportKind::Tcp;
    fn into_plain(self) -> PeerStream {
        PeerStream::Plain(self)
    }
    fn into_encrypted(enc: EncryptedStream<Self>) -> PeerStream {
        PeerStream::Encrypted(enc)
    }
}

impl IntoPeerStream for UtpStream {
    const TRANSPORT: TransportKind = TransportKind::Utp;
    fn into_plain(self) -> PeerStream {
        PeerStream::PlainUtp(self)
    }
    fn into_encrypted(enc: EncryptedStream<Self>) -> PeerStream {
        PeerStream::EncryptedUtp(enc)
    }
}

/// 实现 AsyncRead：委托给内部流（加密流自动解密）。
impl AsyncRead for PeerStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            PeerStream::Plain(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            PeerStream::Encrypted(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            PeerStream::PlainUtp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            PeerStream::EncryptedUtp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl PeerStream {
    /// 写入数据（加密流自动加密）。
    pub async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match self {
            PeerStream::Plain(s) => s.write_all(data).await,
            PeerStream::Encrypted(s) => s.write_encrypted(data).await,
            PeerStream::PlainUtp(s) => s.write_all(data).await,
            PeerStream::EncryptedUtp(s) => s.write_encrypted(data).await,
        }
    }
}

/// BT 的控制消息（interested/request/cancel）很小且依赖 RTT 驱动；关闭
/// TCP Nagle，避免它们在已有未确认数据时被额外延迟。请求本身仍会在
/// [`TorrentEngine::fill_pipeline`] 中合并写入，因而不会退化为大量小包。
fn configure_tcp_low_latency(stream: &TcpStream) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(error = %error, "无法为 BT TCP 连接启用 TCP_NODELAY");
    }
}

/// 流水线保底深度（§7.8）。
const PIPELINE_MIN: usize = 16;
/// 自适应流水线冷启动深度。
///
/// 16 个标准块只有 256KiB 在途；在 100ms 以上 RTT 或高速 seed 上，首个
/// 窗口还没来得及按反馈扩张就已经浪费了一轮甚至多轮 RTT。以 256 个块（4MiB）
/// 起步仍远低于上限，却能在连接刚 unchoke 时立即覆盖常见的带宽时延积。
const PIPELINE_INITIAL: usize = 256;
/// 流水线最大深度（§7.8）。
const PIPELINE_MAX: usize = 256;
/// Weft W1：租约回收定时器间隔（租期本身 0.6–4s，200ms 粒度足够）。
const WEFT_LEASE_TICK: Duration = Duration::from_millis(200);
/// W2：对端拒绝微块请求且未启用 W3 信用平面时，暂停微块请求的退避时长；
/// 退避期间回退到标准 BEP 3 request，避免 `mg`/`mr` 无退避紧循环。
const WEFT_MICRO_REJECT_BACKOFF: Duration = Duration::from_secs(2);
/// 连接阶段短超时（§7.8：30s → 10s：冷启动时 tracker 返回的 peer 大量为死地址，
/// 缩短等待让连接槽快速周转，减少"占着槽等超时"的冷启动拖尾）。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// MSE/PE 握手超时：防止对端只连接不发数据时握手无限挂起。
/// 15s → 8s：多数 MSE 协商在 2~3 个 RTT 内完成，缩短让明文对端更快回退。
const MSE_TIMEOUT: Duration = Duration::from_secs(8);
/// uTP 拨号握手等待上限：超时/失败即回退 TCP（保证快速换路）。
/// 5s → 2s：对端不支持 uTP 时白等 5s 才回退 TCP，冷启动大量 peer 依次卡 5s。
const UTP_DIAL_TIMEOUT: Duration = Duration::from_secs(2);
/// 冷启动突发倍数（§7.8：首轮 3 倍突发）。
const COLD_START_BURST: usize = 3;
/// 冷启动抢节点窗口：窗口内按 3 倍连接上限并发握手，之后回落到正常上限。
const COLD_START_WINDOW: Duration = Duration::from_secs(10);
/// 冷启动爬坡周期（§7.8：1s）。
const COLD_START_RAMP: Duration = Duration::from_secs(1);
/// 慢速节点淘汰周期。
const SLOW_PEER_INTERVAL: Duration = Duration::from_secs(10);
/// 慢速节点淘汰阈值（bytes/s，低于此速率且有空闲候选时淘汰）。
/// 慢速 peer 绝对阈值：低于此速率且有候选时可能被淘汰。
/// 真实网络下 1KB/s 太低（正常低速 peer 也有 10-50KB/s），
/// 但作为"完全无贡献"的判据应稍高一些以避免误杀。
const SLOW_PEER_THRESHOLD: u64 = 1024;
/// peer 无活动超时（比 KEEPALIVE_INTERVAL 多 60s 余量，避免误杀正常 peer）。
const PEER_IDLE_TIMEOUT: Duration = Duration::from_secs(180);
/// 限速令牌桶 refill 间隔。
const RATE_LIMIT_INTERVAL: Duration = Duration::from_millis(100);
/// Keep-alive 间隔（BEP 3：建议 2 分钟）。
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(120);
/// Choking 算法执行间隔（BEP 3：10 秒一轮）。
const CHOKE_INTERVAL: Duration = Duration::from_secs(10);
/// 被对端 choke 后仍保留已收块与片归属的时长。
///
/// 对端 choking 每 10s 轮换，短时 choke 后往往很快 unchoke；这段时间里
/// 已收到的块仍然有效，旧实现一收到 Choke 就清空全部缓存，等于把刚下载
/// 的数据重下一遍。超过该时长仍不 unchoke 才把片归还给其它 peer。
const CHOKE_GRACE: Duration = Duration::from_secs(60);
/// 收尾阶段的宽限期（缩短版）。
///
/// 当「还缺的片」全部已有归属时，被 choke 的对端继续占着片就等于把其它
/// peer 唯一的活路堵死 —— 收尾阶段（只剩最后几片）尤其致命：唯一还愿意
/// 上传的 peer 无片可领，进度会硬停到宽限期结束。此时把宽限期压到一轮
/// choking 周期，宁可丢一点已收块也不能把尾巴钉死。
const CHOKE_GRACE_TAIL: Duration = Duration::from_secs(10);
/// 消息洪泛检测间隔。
const FLOODING_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// 消息洪泛阈值（检查区间内 choke/unchoke 或 keep-alive 次数）。
const FLOODING_THRESHOLD: u32 = 10;
/// 非活跃连接断开超时（无数据传输）。
const INACTIVE_TIMEOUT: Duration = Duration::from_secs(120);
/// 互不感兴趣断开超时。
const NO_INTEREST_TIMEOUT: Duration = Duration::from_secs(120);
/// 在途请求块重发超时：发出 request 后超过该时长未收到块，
/// 清空在途表触发重发（aria2 request slot 超时语义）。
/// 覆盖对端静默丢弃请求的场景（无 RejectRequest 可依赖）。
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// 流水线补请求水位分母：在途块降到窗口的 `1/DIVISOR` 才补齐。
const PIPELINE_REFILL_DIVISOR: usize = 2;
/// 续传控制文件节流间隔：片完成频繁时最多每秒写一次；暂停/停止强制写入。
const RESUME_SAVE_INTERVAL: Duration = Duration::from_secs(1);
/// PEX 发送间隔（BEP 11：约 1 分钟）。
const PEX_INTERVAL: Duration = Duration::from_secs(60);

/// 已断开 peer 快照保留上限（getPeers 的 disconnected 分组）。
const MAX_DISCONNECTED_PEERS: usize = 32;
/// Allowed Fast Set 大小。
const ALLOWED_FAST_SET_SIZE: usize = 10;
/// 同一地址连续拨号/会话失败的重试上限——超过后不再回填 pending，
/// 等 tracker/PEX/DHT 重新发现该地址时清零计数。
const MAX_DIAL_RETRIES: u32 = 3;

/// 一条 request 的 wire 长度：4 字节长度前缀 + 1 字节消息 ID + 3 个 u32。
const REQUEST_WIRE_LEN: usize = 17;

// ---- ut_metadata（BEP 9） ----
/// 本端为 ut_metadata 分配的扩展消息 ID（BEP 10 扩展握手 "m" 字典）。
const UT_METADATA_EXT_ID: u8 = 2;
/// 元数据分片大小（BEP 9：固定 16KB，最后一片可能不足）。
const METADATA_PIECE_SIZE: usize = 16 * 1024;
/// 磁力链接获取元数据的整体超时。
///
/// 60s 对冷门种子太短：DHT 收敛 + 等到一个持有元数据的对端往往要几分钟，
/// 到点就判失败等于「冷门种子永远下不了」。放宽到 10 分钟，期间仍在按
/// 2~5s 的节奏补 tracker/DHT（见 `fetch_metadata`）。
const METADATA_TIMEOUT: Duration = Duration::from_secs(600);
/// 元数据 total_size 上限（主流客户端元数据普遍 < 1MB，
/// 4MB 覆盖极端多文件种子的 info 字典；恶意声明更大会被直接拒绝）。
const MAX_METADATA_SIZE: usize = 4 * 1024 * 1024;
/// 磁力元数据获取阶段的 announce 补充间隔（秒）。
const METADATA_ANNOUNCE_INTERVAL: u64 = 5;
/// 已有活跃 peer 时的最大 announce 间隔（秒）。
///
/// tracker 的 `interval` 常见 1800s（30 分钟）；旧实现一旦连上几个 peer
/// 就半小时不再要新地址，被淘汰/断开的槽位只能靠 PEX（60s）和低频 DHT
/// 补，peer 池随时间持续劣化。主流客户端在此期间仍会定期补充候选。
/// 这个封顶只在 tracker 没声明 `min interval`（公开 tracker 的常态）时
/// 生效；声明了的话以 tracker 的要求为准，见 [`last_min_interval`]。
const MAX_ACTIVE_ANNOUNCE_INTERVAL: u64 = 300;
/// 元数据分片流水线深度：一次向同一 peer 在途请求多个分片（BEP 9 允许）。
/// 避免大 metadata 逐片串行请求（每片一个 RTT），冷启动大幅提速。
const METADATA_PIPELINE: usize = 8;

/// 请求是否已超时无应答（对端静默丢弃请求，应当放弃该连接换节点）。
///
/// 判据只看「有在途请求 + 多久没收到块」，**不看最后一次发包时间**：
/// 批量补请求之后，每收到一个块都会把发包时间清成 None，而下一次补请求
/// 要等窗口降到一半 —— 这段时间里它恒为 None，拿它当前置条件等于给对端
/// 留了一个「挑这个窗口静默」的免死金牌，片会被它占到底。
fn requests_timed_out(in_flight: usize, idle: Duration) -> bool {
    in_flight > 0 && idle > REQUEST_TIMEOUT
}

/// 校验收到的 Piece 响应长度是否与请求块完全一致（BEP 3 固定分块）。
///
/// 对端可以只回请求的一部分或回超长块；旧实现不做校验，畸形块会被
/// 写进邻近偏移或计入已收块数，轻则整片哈希失败反复重下，重则覆盖
/// 正常数据。这里要求 `begin` 落在合法块边界且长度恰为最后一块的预期值。
fn expected_block_len(piece_len: u32, begin: u32) -> Option<u32> {
    if begin >= piece_len || begin % BLOCK_SIZE != 0 {
        return None;
    }
    Some((piece_len - begin).min(BLOCK_SIZE))
}

/// 被 choke 的对端还能保留片归属多久（见 [`CHOKE_GRACE`] / [`CHOKE_GRACE_TAIL`]）。
/// 实际 announce 间隔（秒）的纯算法。
///
/// 输入全部来自调用方快照（连接数 / 是否冷启动 / tracker 回的 interval /
/// tracker 要求的 min interval），因此可以单测钉死；主循环触发与 tracker
/// 面板的「下次连接」都走这里，避免两处口径漂移。
fn announce_interval_secs(
    active: usize,
    cold: bool,
    tracker_interval: u64,
    min_interval: u64,
) -> u64 {
    let interval = tracker_interval.max(15);
    let eff = if active == 0 {
        if cold { 3 } else { 5 }
    } else {
        // 封顶 5 分钟：常见 interval 是 1800s，半小时不换血会让 peer 池劣化；
        // 按连接数加固定偏移，避免多任务同刻打 tracker。
        interval.min(MAX_ACTIVE_ANNOUNCE_INTERVAL) + (active as u64 % 17)
    };
    // tracker 明确要求的 min interval 优先（私有 tracker 超频会被警告/封禁）
    eff.max(min_interval)
}

fn choke_grace(has_unassigned: bool) -> Duration {
    if has_unassigned {
        CHOKE_GRACE
    } else {
        CHOKE_GRACE_TAIL
    }
}

/// 是否该批量补齐请求流水线。
///
/// 旧实现**每收到一个 16KiB 块**就跑一次完整的 `fill_pipeline`：克隆片队列、
/// 持全局 store 锁为每片重算 `request_blocks`、从队首扫全部 (片, 块) 找
/// 下一个待发块，最后单独 `write_all` 一条 17 字节 request。10MB/s 下约
/// 640 次/秒 —— 批量流水线被退化成「每块一条小包 + 一次全量扫描」，
/// CPU 耗在重复扫描/分配，网络耗在小包与延迟确认上。
///
/// 现在等窗口降到一半再一次性补满：窗口始终维持 50%~100%（平均 75%，
/// 不会断流），而扫描、分配与写请求次数下降约两个数量级。这是纯判定，
/// 便于单测钉住「窗口不会空」这一不变式。
fn refill_due(in_flight: usize, pipeline: usize) -> bool {
    in_flight <= pipeline / PIPELINE_REFILL_DIVISOR
}

/// ut_metadata 消息类型（BEP 9 msg_type 字段）。
const UT_METADATA_REQUEST: i64 = 0;
const UT_METADATA_DATA: i64 = 1;
const UT_METADATA_REJECT: i64 = 2;

// ---- ut_holepunch（libtorrent 事实标准扩展，与 qBittorrent / Deluge 等互通） ----
/// 本端为 ut_holepunch 分配的扩展消息 ID（ut_pex=1、ut_metadata=2 之后）。
/// BEP 10 语义：各端自报 ID，发消息用对端广告的 ID。
const UT_HOLEPUNCH_EXT_ID: u8 = 3;
/// 消息类型（报文首字节，与 libtorrent hp_message 枚举一致）。
const HP_RENDEZVOUS: u8 = 0;
const HP_CONNECT: u8 = 1;
const HP_FAILED: u8 = 2;
/// failed 错误码（4 字节大端，与 libtorrent hp_error 枚举一致）。
/// 本端只会回 not_connected / no_support / no_self（no_such_peer 语义
/// 由 not_connected 覆盖：查不到连接即视为不存在）。
const HP_ERR_NOT_CONNECTED: u32 = 2;
const HP_ERR_NO_SUPPORT: u32 = 3;
const HP_ERR_NO_SELF: u32 = 4;
/// 打洞整体超时。uTP SYN 内部重传提供周期性穿透尝试，
/// 太短会让「NAT 映射刚建立就被判失败」，太长则挂住任务。
const HOLEPUNCH_TIMEOUT: Duration = Duration::from_secs(15);
/// 单次 uTP 建链尝试的等待时间（含 SYN 重传）。
const HOLEPUNCH_UTP_TIMEOUT: Duration = Duration::from_secs(4);
///两次建链尝试之间的间隔。
const HOLEPUNCH_RETRY_INTERVAL: Duration = Duration::from_millis(500);
/// 同一地址每会话的打洞尝试上限（避免对一个死地址无限重试）。
const MAX_HOLEPUNCH_ATTEMPTS: u32 = 2;
/// 同一目标地址每会话的中介请求（rendezvous）轮数上限。
const MAX_HOLEPUNCH_RENDEZVOUS: u32 = 2;
/// 每轮中介请求最多询问的已连接 peer 数。
const HOLEPUNCH_RELAYS_PER_ROUND: usize = 2;

/// 打洞消息（libtorrent ut_holepunch 二进制报文的解析结果）。
///
/// 报文布局（与 libtorrent `bt_peer_connection::write_holepunch_msg` 一致）：
/// `msg_type(1) + addr_type(1) + addr(4/16) + port(2)`，
/// 仅 failed 追加 `err_code(4, u32 大端)`。addr_type 0 = IPv4 / 1 = IPv6。
/// 即 IPv4 rendezvous/connect 为 8 字节、failed 为 12 字节。
#[derive(Debug, Clone, PartialEq, Eq)]
enum HolepunchMsg {
    /// 请本端作中介：向两端各发 connect（含对方 endpoint）。
    Rendezvous { ip: std::net::IpAddr, port: u16 },
    /// 你应该对这个 endpoint 发起 uTP 连接（SYN 兼作打洞探测包）。
    Connect { ip: std::net::IpAddr, port: u16 },
    /// Rendezvous 无法执行；地址字段回显原请求，附错误码。
    Failed {
        ip: std::net::IpAddr,
        port: u16,
        err_code: u32,
    },
    /// 无法解析的消息（忽略但记录）。
    Invalid,
}

/// 解析 ut_holepunch 消息体（libtorrent 标准二进制格式）。
///
/// 宽容解析：rendezvous / connect 允许携带尾部多余字节（部分对端会额外
/// 补零）；failed 的 err_code 不全时视为无效。
fn parse_holepunch_msg(payload: &[u8]) -> HolepunchMsg {
    if payload.len() < 2 {
        return HolepunchMsg::Invalid;
    }
    let msg_type = payload[0];
    // addr_type：0 = IPv4（4 字节）/ 1 = IPv6（16 字节），其余无效。
    // 返回 (地址, 端口字段的起始偏移)。
    let (ip, port_off) = match payload[1] {
        0 => {
            if payload.len() < 8 {
                return HolepunchMsg::Invalid;
            }
            (
                std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                    payload[2],
                    payload[3],
                    payload[4],
                    payload[5],
                )),
                6usize,
            )
        }
        1 => {
            if payload.len() < 20 {
                return HolepunchMsg::Invalid;
            }
            let mut oct = [0u8; 16];
            oct.copy_from_slice(&payload[2..18]);
            (std::net::IpAddr::V6(std::net::Ipv6Addr::from(oct)), 18usize)
        }
        _ => return HolepunchMsg::Invalid,
    };
    let port = u16::from_be_bytes([payload[port_off], payload[port_off + 1]]);
    match msg_type {
        HP_RENDEZVOUS => HolepunchMsg::Rendezvous { ip, port },
        HP_CONNECT => HolepunchMsg::Connect { ip, port },
        HP_FAILED => {
            if payload.len() < port_off + 2 + 4 {
                return HolepunchMsg::Invalid;
            }
            HolepunchMsg::Failed {
                ip,
                port,
                err_code: u32::from_be_bytes([
                    payload[port_off + 2],
                    payload[port_off + 3],
                    payload[port_off + 4],
                    payload[port_off + 5],
                ]),
            }
        }
        _ => HolepunchMsg::Invalid,
    }
}

/// 构造 ut_holepunch 消息体（libtorrent 标准二进制格式）。
fn build_holepunch_msg(msg: &HolepunchMsg) -> Vec<u8> {
    let mut buf = Vec::with_capacity(24);
    let (msg_type, ip, port) = match msg {
        HolepunchMsg::Rendezvous { ip, port } => (HP_RENDEZVOUS, *ip, *port),
        HolepunchMsg::Connect { ip, port } => (HP_CONNECT, *ip, *port),
        HolepunchMsg::Failed { ip, port, .. } => (HP_FAILED, *ip, *port),
        HolepunchMsg::Invalid => return buf,
    };
    buf.push(msg_type);
    match ip {
        std::net::IpAddr::V4(v4) => {
            buf.push(0u8);
            buf.extend_from_slice(&v4.octets());
        }
        std::net::IpAddr::V6(v6) => {
            buf.push(1u8);
            buf.extend_from_slice(&v6.octets());
        }
    }
    buf.extend_from_slice(&port.to_be_bytes());
    if let HolepunchMsg::Failed { err_code, .. } = msg {
        buf.extend_from_slice(&err_code.to_be_bytes());
    }
    buf
}

/// 无元数据阶段（磁力链接）的元数据分片累积器。
#[derive(Debug, Default)]
struct MetadataAccum {
    /// 已收到的分片：piece 索引 → 原始字节。
    pieces: BTreeMap<usize, Vec<u8>>,
    /// 元数据总大小（第一个 data 消息的 total_size 提供）。
    expected_size: Option<usize>,
    /// 已请求过的分片索引（避免重复请求）。
    requested: HashSet<usize>,
}

impl MetadataAccum {
    /// 从期望大小计算分片数。
    fn piece_count(&self) -> Option<usize> {
        self.expected_size
            .map(|sz| sz.div_ceil(METADATA_PIECE_SIZE))
    }

    /// 清空累积器（解析失败 / info_hash 不匹配 / total_size 冲突时），
    /// 防止残留分片毒化后续会话的重新收集。
    fn reset(&mut self) {
        self.pieces.clear();
        self.expected_size = None;
        self.requested.clear();
    }

    /// 完整收集后拼接并返回元数据原始字节。
    fn assemble(&self) -> Option<Vec<u8>> {
        let count = self.piece_count()?;
        if self.pieces.len() != count {
            return None;
        }
        let mut out = Vec::with_capacity(self.expected_size.unwrap_or(0));
        for i in 0..count {
            out.extend_from_slice(self.pieces.get(&i)?);
        }
        Some(out)
    }
}

/// 由引擎配置派生 BT 智能调度器配置（预分配连接数即调度上限）。
fn scheduler_config(cfg: &TorrentConfig) -> PeerSchedulerConfig {
    PeerSchedulerConfig {
        max_peers: cfg.max_peers.max(1),
        // **必须留 0**：`PeerScheduler::new` 只在 min_peers == 0 时按
        // max_peers 推导（max_peers/4，至少 8、至多一半）。这里曾经写死
        // `min_peers: 2`，于是「保底 2 条连接」的旧行为原封不动留在生产
        // 路径上 —— 单测覆盖的是 `Default`（0，会推导），生产走的是本函数
        // （2，不推导），两边脱节，改了半天连接数还是被压到 2 条。
        min_peers: 0,
        ..Default::default()
    }
}

/// 构造 ut_metadata 请求消息（BEP 9 msg_type=0），以对端协商的 ext_id 发送。
fn ut_metadata_request(peer_meta_id: u8, piece: usize) -> Vec<u8> {
    use std::collections::BTreeMap;
    use xfer_bencode::{encode, Value};
    let mut d = BTreeMap::new();
    d.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_REQUEST));
    d.insert(b"piece".to_vec(), Value::Int(piece as i64));
    Message::Extended {
        ext_id: peer_meta_id,
        payload: encode(&Value::Dict(d)),
    }
    .encode()
}

/// 判断 ut_metadata payload 是否为 REQUEST（BEP 9 msg_type=0）。
/// 元数据交换阶段收到 REQUEST 走 REJECT 回复而非报错断开。
fn payload_is_metadata_request(payload: &[u8]) -> bool {
    xfer_bencode::decode_prefix(payload)
        .ok()
        .and_then(|(v, _)| {
            v.as_dict().and_then(|d| {
                d.get(b"msg_type".as_slice())
                    .and_then(xfer_bencode::Value::as_int)
                    .map(|t| t == UT_METADATA_REQUEST)
            })
        })
        .unwrap_or(false)
}

/// 加密模式（PE/MSE 策略，对应 aria2 bt-force-encryption 语义扩展为三档）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EncryptionMode {
    /// 优先加密：先尝试 MSE，失败后回退明文（默认，等价旧 `enable_mse: true`）。
    PreferEncryption,
    /// 强制加密：出站不提供明文、失败不回退；入站拒绝明文握手。
    ForceEncryption,
    /// 仅明文：跳过 MSE（等价旧 `enable_mse: false`）。
    PlaintextOnly,
}

impl Default for EncryptionMode {
    fn default() -> Self {
        EncryptionMode::PreferEncryption
    }
}

impl EncryptionMode {
    /// 解析全局选项值：adaptive|prefer / force / plain|plaintext。
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "adaptive" | "prefer" | "auto" => Some(EncryptionMode::PreferEncryption),
            "force" | "forced" => Some(EncryptionMode::ForceEncryption),
            "plain" | "plaintext" | "none" => Some(EncryptionMode::PlaintextOnly),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            EncryptionMode::PreferEncryption => "adaptive",
            EncryptionMode::ForceEncryption => "force",
            EncryptionMode::PlaintextOnly => "plain",
        }
    }

    fn code(self) -> u8 {
        match self {
            EncryptionMode::PreferEncryption => 0,
            EncryptionMode::ForceEncryption => 1,
            EncryptionMode::PlaintextOnly => 2,
        }
    }

    fn from_code(c: u8) -> Self {
        match c {
            1 => EncryptionMode::ForceEncryption,
            2 => EncryptionMode::PlaintextOnly,
            _ => EncryptionMode::PreferEncryption,
        }
    }
}

/// BT peer 传输协议。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BtProtocol {
    /// TCP + uTP：出站 uTP 优先、TCP 兜底；入站两者都接受（默认）。
    TcpAndUtp,
    /// 仅 TCP。
    TcpOnly,
    /// 仅 uTP。
    UtpOnly,
}

impl Default for BtProtocol {
    fn default() -> Self {
        BtProtocol::TcpAndUtp
    }
}

impl BtProtocol {
    /// 解析全局选项值：tcp+utp|both / tcp / utp。
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "tcp+utp" | "utp+tcp" | "both" | "tcp,utp" => Some(BtProtocol::TcpAndUtp),
            "tcp" => Some(BtProtocol::TcpOnly),
            "utp" => Some(BtProtocol::UtpOnly),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            BtProtocol::TcpAndUtp => "tcp+utp",
            BtProtocol::TcpOnly => "tcp",
            BtProtocol::UtpOnly => "utp",
        }
    }

    pub fn allows_tcp(self) -> bool {
        self != BtProtocol::UtpOnly
    }

    pub fn allows_utp(self) -> bool {
        self != BtProtocol::TcpOnly
    }

    fn code(self) -> u8 {
        match self {
            BtProtocol::TcpAndUtp => 0,
            BtProtocol::TcpOnly => 1,
            BtProtocol::UtpOnly => 2,
        }
    }

    fn from_code(c: u8) -> Self {
        match c {
            1 => BtProtocol::TcpOnly,
            2 => BtProtocol::UtpOnly,
            _ => BtProtocol::TcpAndUtp,
        }
    }
}

/// UPnP/NAT-PMP 映射租期（秒，NAT-PMP 需周期续约）。
const PORT_MAPPING_LEASE_SECS: u32 = 7200;
/// 映射续期间隔（租期的 1/3，单次失败下个周期自动重试）。
const PORT_MAPPING_RENEW_SECS: u64 = 2400;

/// 引擎配置。
#[derive(Debug, Clone)]
pub struct TorrentConfig {
    /// 下载根目录。
    pub dir: PathBuf,
    /// 本端 peer id。
    pub peer_id: PeerId,
    /// 监听端口（0 = 不监听）。
    pub listen_port: u16,
    /// 最大并发 peer 连接数（预分配连接数，来自 `bt-max-peers`）。
    ///
    /// 与 HTTP 的 `split` 相互独立：BT 的连接对象是对等节点而非 Range 分片。
    pub max_peers: usize,
    /// 是否启用 BT 智能调度（自适应连接数，来自 `bt-adaptive`，默认开）。
    ///
    /// 启用后由 [`crate::scheduler::PeerScheduler`] 按吞吐边际收益动态增减目标
    /// 连接数；关闭则退化为「连满 max_peers + 固定阈值淘汰慢节点」。
    pub adaptive: bool,
    /// tracker announce 的 numwant。
    pub numwant: u32,
    /// HTTP tracker URL 列表（按顺序尝试）。
    pub announce_urls: Vec<String>,
    /// UDP tracker URL 列表（udp:// 前缀）。
    pub udp_announce_urls: Vec<String>,
    /// 单 peer 在途请求流水线深度（0 = 自适应 256）。
    pub pipeline: usize,
    /// 是否启用 DHT（磁力链接冷启动需要）。
    pub enable_dht: bool,
    /// DHT 是否启用 IPv6（BEP 32，引擎全局选项 `enable-dht6`）：
    /// 双栈 UDP socket + v6 bootstrap + nodes6/peers6。
    pub enable_dht_ipv6: bool,
    /// 是否启用 PEX（BEP 11 对等节点交换，引擎全局选项
    /// `enable-peer-exchange`）。关闭时不声明 ut_pex、不发不收 PEX 消息。
    pub enable_pex: bool,
    /// DHT 监听端口（0 = 系统分配）。
    pub dht_port: u16,
    /// 是否启用 LSD 本地发现（BEP 14，多播 239.192.0.0:6771，默认开）。
    pub enable_lpd: bool,
    /// 是否启用 UPnP/NAT-PMP 端口映射（TCP+UDP 双映射，默认开）。
    pub enable_port_mapping: bool,
    /// 加密模式（BEP 8 / PE 策略，默认优先加密）。
    pub encryption: EncryptionMode,
    /// peer 传输协议（TCP / uTP / 两者，默认两者）。
    pub bt_protocol: BtProtocol,
    /// 下载限速（bytes/s，0 = 不限制）。
    pub download_limit: u64,
    /// 上传限速（bytes/s，0 = 不限制）。
    pub upload_limit: u64,
    /// 下载完成后是否切换为 seed 模式（继续做种）。
    pub seed_mode: bool,
    /// seed 模式持续时间（秒，0 = 永久）。
    pub seed_duration: u64,
    /// 做种分享率上限（上传字节 / 数据总量；0 = 不限，做种到手动停止）。
    /// seed 模式下达到该值即正常退出做种（任务转完成）。
    pub seed_ratio: f64,
    /// 文件选择（None = 全部文件；Some = 仅下载这些文件索引）。
    /// 磁力链接解析出文件列表后由用户勾选，未选文件的片不请求。
    pub selected_files: Option<Vec<usize>>,
    /// 磁盘缓存（写回缓冲）上限字节数（全局选项 `disk-cache`，0 = 关闭直写）。
    /// 片数据先聚合在内存中按 FIFO 落盘，减少随机小写；读路径缓存命中不碰磁盘。
    pub disk_cache_bytes: u64,
    /// 磁力元数据到手后是否把种子保存为 `<下载目录>/<infohash>.torrent`
    /// （全局选项 `bt-save-metadata`）。
    pub save_metadata: bool,
    /// 磁力任务启动时是否尝试加载下载目录中已保存的 `<infohash>.torrent`
    /// （全局选项 `bt-load-saved-metadata`），免去从对端重新拉元数据。
    pub load_saved_metadata: bool,
}

impl Default for TorrentConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("."),
            peer_id: PeerId::azureus_prefix(&[0u8; 12]),
            listen_port: 0,
            max_peers: 50,
            adaptive: true,
            numwant: 50,
            announce_urls: Vec::new(),
            udp_announce_urls: Vec::new(),
            pipeline: 0, // 0 = 自适应
            enable_dht: false,
            enable_dht_ipv6: false,
            enable_pex: true,
            dht_port: 0,
            enable_lpd: true,
            enable_port_mapping: true,
            encryption: EncryptionMode::default(),
            bt_protocol: BtProtocol::default(),
            download_limit: 0,
            upload_limit: 0,
            seed_mode: false,
            seed_duration: 0,
            seed_ratio: 0.0,
            selected_files: None,
            disk_cache_bytes: 0,
            save_metadata: false,
            load_saved_metadata: false,
        }
    }
}

/// 对端运行时状态（共享于 peer 任务与分配器）。
#[derive(Debug)]
pub struct PeerState {
    pub peer_id: Option<PeerId>,
    /// 对端已拥有片集合。
    pub have: PieceMap,
    /// 磁力模式：元数据未就绪时暂存的对端 bitfield（就绪后应用到 `have`）。
    ///
    /// 元数据未就绪时 `have` 的片数为 0，无法承载 bitfield，必须先暂存，
    /// 否则转下载后对端"一片都没有"→ 选片失败 → 速度恒为 0。
    pub pending_bitfield: Option<Vec<u8>>,
    /// 磁力模式：元数据未就绪时收到的单点 Have 索引。
    pub pending_haves: Vec<u32>,
    /// 磁力模式：元数据未就绪时收到 HaveAll（对端是 seed）。
    pub pending_have_all: bool,
    /// 对端是否 choke 了我们。
    pub choked: bool,
    /// 我们是否已发送 interested。
    pub we_interested: bool,
    pub last_activity: Instant,
    pub is_seed: bool,
    /// 是否通过 MSE 加密连接。
    pub encrypted: bool,
    /// 连接建立时间（用于慢速节点淘汰评估）。
    pub connected_at: Instant,
    /// 最近一次下载速率采样（bytes/s）。
    pub recent_speed: u64,
    /// 我们是否 choke 了对端（seed 模式用）。
    pub we_choked: bool,
    /// 对端是否对我们 interested。
    pub peer_interested: bool,
    /// 对端是否支持 Fast Extension (BEP 6)。
    pub fast_extension: bool,
    /// 对端是否支持扩展协议 (BEP 10)。
    pub extended_messaging: bool,
    /// 对端是否支持 DHT (BEP 5)。
    pub dht_enabled: bool,
    /// 对端 ut_pex 扩展消息 ID（0 = 未协商）。
    pub ut_pex_id: u8,
    /// 本端为对端分配的 ut_pex 扩展消息 ID。
    pub our_ut_pex_id: u8,
    /// 对端 ut_metadata 扩展消息 ID（BEP 9，0 = 未协商）。
    pub ut_metadata_id: u8,
    /// 本端为对端分配的 ut_metadata 扩展消息 ID。
    pub our_ut_metadata_id: u8,
    /// 对端 ut_holepunch 扩展消息 ID（0 = 未协商/不支持）。
    pub ut_holepunch_id: u8,
    /// 本端为对端分配的 ut_holepunch 扩展消息 ID。
    pub our_ut_holepunch_id: u8,
    /// 对端 ut_weft（Weft W2 微片中继）扩展消息 ID（0 = 未协商/不支持）。
    pub ut_weft_id: u8,
    /// 本端为对端分配的 ut_weft 扩展消息 ID。
    pub our_ut_weft_id: u8,
    /// Weft W3：对端 BEP 10 扩展握手宣告的能力位（CAP_RELAY / CAP_CREDIT）。
    pub peer_weft_caps: u32,
    /// Allowed Fast 集合（对端允许我们快速下载的片索引）。
    pub allowed_fast_set: HashSet<u32>,
    /// 本端已向对端发送的 Allowed Fast 集合。
    pub am_allowed_fast_set: HashSet<u32>,
    /// 最近一次数据传输时间（用于非活跃检测）。
    pub last_data_transfer: Instant,
    /// 消息洪泛统计：choke/unchoke 切换次数。
    pub choke_unchoke_count: u32,
    /// 消息洪泛统计：keep-alive 次数。
    pub keepalive_count: u32,
    /// 洪泛检查的起始时间。
    pub flooding_check_at: Instant,
    /// 最近一次发送 keep-alive 的时间。
    pub last_keepalive: Instant,
    /// 最近一次被本端 unchoke 的时间（做种模式上传轮转的排序依据——
    /// 全员速率为 0 时按「最久未服务优先」选出常规 unchoke 集合）。
    pub last_unchoke: Instant,
    /// chokingRequired：choking 算法标记此 peer 应被 choke。
    pub choking_required: bool,
    /// optUnchoking：此 peer 被乐观 unchoke 选中。
    pub opt_unchoking: bool,
    /// 对端 BEP 10 扩展握手上报的客户端版本（"v" 字段，如
    /// "qBittorrent/4.6.0"）。比 peer_id 前缀解析更精确，显示优先。
    pub client_version: Option<String>,
}

/// Peer 来源（发现渠道）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum PeerSource {
    /// Tracker announce 获取的 peer。
    Tracker,
    /// DHT get_peers 获取的 peer。
    Dht,
    /// PEX（Peer Exchange，BEP 11）从其他 peer 交换获得。
    Pex,
    /// LSD 本地发现（BEP 14，同网段多播）。
    Lsd,
    /// 被动入站连接（对端主动连入）。
    Incoming,
    /// UDP 打洞建立（双方均在 NAT 后，经 ut_holepunch 介绍后走 uTP）。
    Holepunch,
}

impl PeerSource {
    pub fn as_str(self) -> &'static str {
        match self {
            PeerSource::Tracker => "tracker",
            PeerSource::Dht => "dht",
            PeerSource::Pex => "pex",
            PeerSource::Lsd => "lsd",
            PeerSource::Incoming => "incoming",
            PeerSource::Holepunch => "holepunch",
        }
    }
}

/// 乐观 unchoke 引擎级状态。
#[derive(Debug, Clone, Copy)]
struct OptimisticUnchoke {
    addr: SocketAddr,
    /// 选中时所处的 10s 窗口序号。每逢 `窗口 % 3 == 0` 且序号不同即重掷，
    /// lucky peer 保持 unchoke 约 30s（3 轮）后回收轮换。
    window: u64,
}

/// 出站拨号结果（失败地址回填 pending 重试语义）。
enum DialOutcome {
    /// 拨号失败（uTP+TCP 均未建立会话）或会话因错误中断——
    /// 引擎未停机且未主动淘汰时回填 pending 重试。
    Failed,
    /// 会话正常结束（含引擎停机 / 引擎主动淘汰）——不重试。
    Done,
}

/// 对端公开信息（RPC getPeers 用）。
#[derive(Debug, Clone, serde::Serialize)]
pub struct PeerInfo {
    pub addr: String,
    pub peer_id: Option<String>,
    /// 客户端及版本：BEP 10 "v" 字段优先（"qBittorrent/4.6.0"），
    /// 否则 peer_id 前缀解析（"qBittorrent 4.5.7"）。
    pub client: String,
    pub choked: bool,
    pub interested: bool,
    pub seed: bool,
    pub downloaded: u64,
    pub encrypted: bool,
    /// 是否当前在线（false = 本会话已断开，保留最后快照，参考 C++ 版
    /// Peer::releaseSessionResource 的 disconnected 分组语义）。
    pub connected: bool,
    /// peer 来源（tracker / dht / pex / incoming）。
    pub source: PeerSource,
    /// 本端已向该对端上传的字节数（serve_block 逐块累计）。
    pub uploaded: u64,
    /// 传输协议。当前引擎 peer 连接恒为 "tcp"，为将来 uTP 预留。
    pub protocol: String,
    /// 连接持续时长（秒）。断开快照中为断开时刻的时长。
    pub connected_secs: u64,
    /// 对端下载进度百分比（0-100）。磁力元数据未就绪、位图未知时为 None。
    pub progress: Option<f32>,
    /// 对端已拥有片的位图（wire 语义十六进制：每片 1 bit，字节内
    /// 高位在前，即 BEP 3 bitfield 的 hex 编码）。seed 为全 1；
    /// 位图未知（磁力元数据未就绪）为空串。
    pub bitfield: String,
    /// 当前在途请求数（诊断用：为 0 且未被 choke 说明选片/补请求卡住）。
    pub in_flight: usize,
    /// 当前自适应流水线深度。
    pub pipeline: usize,
    /// 该对端向本端的即时速率（B/s，1Hz 采样折算）。
    pub down_speed: u64,
    /// 本端向该对端的即时速率（B/s，1Hz 采样折算）。
    pub up_speed: u64,
    /// 本会话对该地址的 TCP 拨号失败次数（累计，成功不清零）。
    pub tcp_fails: u32,
    /// 本会话对该地址的 uTP 拨号失败次数（累计）。
    pub utp_fails: u32,
    /// UDP 打洞失败次数（预留，当前引擎无 UDP 打洞路径，恒 0）。
    pub udp_fails: u32,
    /// 正在尝试连接（pending 队列中、尚未建立会话）。
    pub attempting: bool,
}

struct PeerCell {
    addr: SocketAddr,
    state: Mutex<PeerState>,
    downloaded: AtomicU64,
    /// 本端已向该对端上传的字节数（与引擎级 `uploaded_bytes` 同步累计）。
    uploaded: AtomicU64,
    /// 上次速率采样时的 downloaded 快照。
    prev_downloaded: Mutex<u64>,
    /// RPC 展示用的 1Hz 速率采样（下载/上传）：peers_info 每次调用
    /// 计算与上次的字节差并按毫秒折算，代替调度器 10s 窗口的 recent_speed
    /// （那个窗口是给慢速淘汰用的，更新太慢，表格里速度会显得卡住）。
    disp_prev_down: AtomicU64,
    disp_prev_up: AtomicU64,
    disp_prev_ms: AtomicU64,
    /// 每个 peer 的在途/已完成工作由 Weft 块租约表统一跟踪，不再使用 per-cell 队列。
    /// 自适应流水线深度。
    pipeline: Mutex<usize>,
    /// 最近一次收到 block 的时间（用于 RTT 估算）。
    last_block_at: Mutex<Instant>,
    /// peer 来源（发现渠道）。
    source: PeerSource,
    /// 连接传输协议（TCP/uTP），连接建立时确定。
    transport: Mutex<TransportKind>,
    /// 待发送给该 peer 的 Have 片号队列：
    /// `broadcast_have` 入队，该 peer 的消息循环每轮出队发送。
    have_out_queue: Mutex<Vec<u32>>,
    /// 待发送给该 peer 的 BEP 10 扩展消息队列：(对端扩展 id, 消息体)。
    ///
    /// 供**其它会话**主动向该 peer 投递扩展消息（ut_holepunch 的中介转发：
    /// 收到 A 的 Rendezvous 后要把 Connect 转告 B，而 B 的 stream 由 B 自己
    /// 的消息循环持有）。由 1s 的 ext_timer 出队发送。
    ext_out_queue: Mutex<Vec<(u8, Vec<u8>)>>,
    /// 当前在途请求数（会话在每次补请求/收块后写入，仅供 RPC 诊断）。
    in_flight: std::sync::atomic::AtomicUsize,
    /// 有新 Have 待发送时的唤醒信号（`broadcast_have` 立即唤醒会话，
    /// 不再等 10s 的 choke tick —— 对端晚知道 10 秒会直接影响互惠上传）。
    out_kick: tokio::sync::Notify,
    /// 逐 peer 停机信号：淘汰/剪除/注销时置位，会话立即退出。
    /// 缺了它，被注销的会话仍在后台下载（选片不查 peers 表）——
    /// 淘汰只是"除名"不是"断开"，连接泄漏且调度换血全部空转。
    kill: CancellationToken,
}

/// 每 peer 任务持有的下载上下文。
struct PeerCtx {
    cell: Arc<PeerCell>,
    /// 在途请求集合：(片号, 块偏移)。
    in_flight: HashSet<(u32, u32)>,
    /// 跨界片的块数据：分段落在未选文件里的片没有句柄可写，只能攒在内存。
    /// Weft W1 下这类片按整片独占租约处理，其余普通片直接逐块写盘，不再
    /// 在每连接缓冲（内存只剩租约表与在途键集合）。
    block_buf: HashMap<(u32, u32), Vec<u8>>,
    /// 走内存路径的片号（见 `block_buf`）。
    buffered: HashSet<u32>,
    /// 连续无进展计数（用于检测卡死的 peer）。
    stale_count: u32,
    /// 进入「被对端 choke」状态的时间；Some 表示正在宽限期内保留已收块。
    choked_since: Option<Instant>,
    /// 全引擎共用的"已缓冲字节"计数器（跨界片缓冲的配额）。
    buffered_gauge: Arc<AtomicU64>,
    /// W2：经 ut_weft `mg` 发出、期望 `mb` 响应的 W1 租约块 `(片号, 字节偏移)`。
    weft_inflight: HashSet<(u32, u32)>,
    /// W2：根据对端 `bas` 位图发出的微块请求 `(片号, 块下标)` → 发出时间。
    /// 独立于 W1 租约表，用于抢在整片完成前从其他 leecher 的中继库存取块。
    relay_requests: HashMap<(u32, u32), Instant>,
    /// W2：对端各片的已验证块位图（`bas` 缓存）。
    relay_have: HashMap<u32, Vec<u8>>,
    /// W3：收到 `mr` 后对微块请求的短暂退避截止时刻（避免同 epoch 内
    /// 无信用被拒后立刻重发形成忙循环；到期后 weft_timer 自动恢复）。
    weft_micro_backoff_until: Option<Instant>,
}

impl PeerCtx {
    /// 丢弃某片的会话内缓冲并归还配额（片完成/校验失败/独占租约回收时）。
    fn drop_piece_buffers(&mut self, index: u32, gauge: &AtomicU64) {
        if !self.buffered.contains(&index) && !self.block_buf.keys().any(|(pi, _)| *pi == index) {
            return;
        }
        let freed: u64 = self
            .block_buf
            .iter()
            .filter(|((pi, _), _)| *pi == index)
            .map(|(_, b)| b.len() as u64)
            .sum();
        if freed > 0 {
            gauge.fetch_sub(freed.min(gauge.load(Ordering::Relaxed)), Ordering::Relaxed);
        }
        self.block_buf.retain(|&(pi, _), _| pi != index);
        self.buffered.remove(&index);
    }
}

impl Drop for PeerCtx {
    fn drop(&mut self) {
        // 会话结束/被淘汰时还没落盘的块要归还配额，否则配额只增不减，
        // 最终所有 peer 都退化成逐块直写。
        let bytes: u64 = self.block_buf.values().map(|b| b.len() as u64).sum();
        if bytes > 0 {
            self.buffered_gauge
                .fetch_sub(bytes, Ordering::Relaxed);
        }
    }
}

/// 进度快照。
#[derive(Debug, Clone, Copy)]
pub struct TorrentProgress {
    pub done: u64,
    pub total: u64,
}

/// 限速桶容量下限：桶容量 = max(rate, 该值)。
/// 块大小固定 16 KiB（下载）/ 请求上限 64 KiB（上传）；若桶容量 = rate，
/// 当 rate < 块长时 `try_consume(块长)` 永远凑不齐令牌 → 限速循环死循环
/// （容量至少能装下一个最大块）。
const RATE_LIMITER_MIN_BURST: u64 = 64 * 1024;

/// 令牌桶限速器。
struct RateLimiter {
    /// 每秒令牌数（bytes/s）。
    rate: u64,
    /// 当前可用令牌。
    tokens: u64,
    /// 上次 refill 时间。
    last_refill: Instant,
}

impl RateLimiter {
    fn new(rate: u64) -> Self {
        Self {
            rate,
            tokens: rate,
            last_refill: Instant::now(),
        }
    }

    /// 桶容量：保证不小于最大块长，否则低速率下永远无法消费整块。
    fn capacity(&self) -> u64 {
        self.rate.max(RATE_LIMITER_MIN_BURST)
    }

    /// 尝试消费 `n` 字节；若不足则返回需要等待的时间。
    fn try_consume(&mut self, n: u64) -> Option<Duration> {
        self.refill();
        if self.rate == 0 {
            return None; // 不限制
        }
        if self.tokens >= n {
            self.tokens -= n;
            None
        } else {
            // 计算等待时间
            let deficit = n - self.tokens;
            let wait_ms = (deficit * 1000) / self.rate;
            Some(Duration::from_millis(wait_ms.max(1)))
        }
    }

    /// 按时间流逝补充令牌。
    fn refill(&mut self) {
        let now = Instant::now();
        if self.rate == 0 {
            return;
        }
        let elapsed = now.duration_since(self.last_refill);
        if elapsed < RATE_LIMIT_INTERVAL {
            return;
        }
        let new_tokens = (self.rate as u128 * elapsed.as_millis()) / 1000;
        self.tokens = (self.tokens + new_tokens as u64).min(self.capacity());
        self.last_refill = now;
    }

    /// 运行时调整限速值（全局选项变更时下发到活动引擎）。
    fn set_rate(&mut self, rate: u64) {
        self.refill();
        self.rate = rate;
        self.tokens = self.tokens.min(self.capacity().max(1));
    }
}

/// BT 下载引擎。
/// 单个 tracker 的最近一次 announce 状态快照（`task.getTrackers` 输出，
/// 供任务详情 tracker 表展示）。
#[derive(Debug, Clone)]
pub struct TrackerStat {
    pub url: String,
    /// "http" / "https" / "udp" / "ws"（按 URL 前缀推导）。
    pub protocol: String,
    /// "working" / "not-working" / "waiting"（尚未 announce 过）。
    pub status: &'static str,
    /// tracker 报告的做种数（complete）。
    pub seeders: u64,
    /// tracker 报告的下载人数（incomplete）。
    pub leechers: u64,
    /// 最近一次 announce 尝试时刻（epoch 毫秒；从未尝试为 0）。
    pub last_announce_ms: u64,
    /// 预计下次 announce 时刻（epoch 毫秒；成功响应 interval 推算）。
    pub next_announce_ms: u64,
    /// 最近一次失败原因（正常响应被 tracker 拒绝也记入）。
    pub error: Option<String>,
}

impl TrackerStat {
    /// 按 URL 前缀推导协议名。
    pub fn protocol_of(url: &str) -> String {
        let lower = url.to_ascii_lowercase();
        if lower.starts_with("udp") {
            "udp".into()
        } else if lower.starts_with("https://") {
            "https".into()
        } else if lower.starts_with("wss://") || lower.starts_with("ws://") {
            "ws".into()
        } else {
            "http".into()
        }
    }
}

/// 当前 Unix 时间（epoch 毫秒）；系统时钟早于 epoch 时为 0。
fn epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 逐地址计数表的容量上限（拨号失败统计、打洞轮数/尝试数等）。
///
/// 这类表按"对端地址"累积，而 DHT/tracker/PEX 会持续喂进海量一次性
/// 地址（打过就再也不见）——只增不减就是慢性内存泄漏（每条约 40B，
/// 长会话攒到几十万条即数 MB）。到上限整体清空：表里全是软预算与
/// 展示统计，重新发现本来就会清零，清空只是重置历史与重试预算，
/// 不影响可用性。
const PER_ADDR_MAP_CAP: usize = 4096;

/// 插入前保证容量：达到上限即清空（见 [`PER_ADDR_MAP_CAP`]）。
fn cap_per_addr_map<K, V>(m: &mut HashMap<K, V>) {
    if m.len() >= PER_ADDR_MAP_CAP {
        m.clear();
    }
}

/// 自动封禁维度开关（来自设置页，四个维度各自独立）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct AutoBanConfig {
    /// 只下不上（纯吸血）
    pub leech: bool,
    /// 僵尸连接（连上不动）
    pub dead: bool,
    /// 消息洪泛
    pub flood: bool,
    /// 反复拨号失败
    pub dial: bool,
}

impl Default for AutoBanConfig {
    fn default() -> Self {
        Self { leech: true, dead: true, flood: true, dial: true }
    }
}

/// 自动封禁原因（写进封禁名单，任务详情的节点表按它显示）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoBanReason {
    Leech,
    Dead,
    Flood,
    Dial,
}

impl AutoBanReason {
    pub fn as_str(self) -> &'static str {
        match self {
            AutoBanReason::Leech => "leech",
            AutoBanReason::Dead => "dead",
            AutoBanReason::Flood => "flood",
            AutoBanReason::Dial => "dial",
        }
    }
}


/// 单 peer 的判定快照（在锁外做判定用）。
struct PeerSnapshot {
    ip: IpAddr,
    secs: u64,
    down: u64,
    up: u64,
    seed: bool,
    peer_interested: bool,
    we_choked: bool,
    unchoked_for: u64,
    choke_flips: u32,
    keepalives: u32,
    /// 对端已拥有片的位图（判定"有没有我们要的片"用，懒计算）
    have: PieceMap,
    /// 客户端描述（BEP 10 "v" 优先，其次 peer_id 前缀）：封禁后展示用
    client: String,
}
/// 只下不上：放行上传（unchoked）持续这么久、从它下了这么多、上传仍是 0 才判。
const LEECH_UNCHOKED_SECS: u64 = 120;
const LEECH_MIN_DOWN_BYTES: u64 = 16 * 1024 * 1024;
const LEECH_BAN_BASE: Duration = Duration::from_secs(15 * 60);
/// 僵尸连接：两个方向都没有字节持续这么久，**且它手里有我们缺的片**。
const DEAD_MIN_SECS: u64 = 300;
const DEAD_BAN_BASE: Duration = Duration::from_secs(10 * 60);
/// 消息洪泛：连接 2 分钟以上再判，按"每分钟次数"折算。
const FLOOD_MIN_SECS: u64 = 120;
const FLOOD_CHOKE_PER_MIN: u64 = 15;
const FLOOD_KEEPALIVE_PER_MIN: u64 = 4;
const FLOOD_BAN_BASE: Duration = Duration::from_secs(20 * 60);
/// 反复拨号失败：门槛 40 次、只短封（NAT 后的 peer 可能反过来连我们）。
const DIAL_MIN_FAILS: u32 = 40;
const DIAL_BAN_BASE: Duration = Duration::from_secs(10 * 60);

pub struct TorrentEngine {
    /// 元数据（磁力模式在 ut_metadata 获取后从 None 变为 Some）。
    meta: RwLock<Option<TorrentMeta>>,
    config: TorrentConfig,
    client: reqwest::Client,
    peer_id: PeerId,
    /// 固定的 info_hash（磁力模式来自链接解析；.torrent 模式来自元信息）。
    info_hash: [u8; 20],
    /// BEP 27 私有种子标记：一旦为真，禁止 DHT / PEX / LSD。
    /// 磁力链接在元数据到手前不知道是否私有，安装元数据时若发现 private=1
    /// 会置位本标记并关闭已经启动的 DHT、停用 PEX/LSD。
    private_torrent: AtomicBool,
    /// 实际监听端口（spawn_listener 后从 bind 获取，0 = 未监听）。
    actual_listen_port: std::sync::atomic::AtomicU16,
    /// 文件存储（元数据就绪前为 None）。
    store: Mutex<Option<PieceStore>>,
    /// 本次启动时从已有磁盘文件校验通过的片位图（wire 字节）：
    /// 续接控制文件恢复或新增任务磁盘哈希校验的结果，供状态展示"已验证大小"。
    verified_bitfield: Mutex<Vec<u8>>,
    /// 已有数据校验的实时进度（任务启动校验时供状态接口读取）。
    verify_progress: Arc<VerifyProgress>,
    /// 新任务已有数据、需要在本轮启动前做一次磁盘哈希校验。
    verify_existing: AtomicBool,
    /// 哈希校验进行中：暂时不允许选片/请求，避免校验期间 peer 写入同一批片。
    verifying: AtomicBool,
    /// 磁力模式的元数据分片累积器。
    metadata: Mutex<MetadataAccum>,
    /// Weft W1 块级租约表（替代旧的整片独占 `assigned` 集合）。
    weft: Mutex<WeftLeases>,
    /// W2：已验证微块的中继库存（供 ut_weft `mb` 转发）。
    weft_relay: Mutex<WeftRelay>,
    /// W2：满片块哈希缓存（片号 → 各 16KiB 块 SHA-256），用于按需生成
    /// `mb` 的 Merkle 证明；片完成/重置/库存淘汰时清理，最多缓存 64 片。
    relay_piece_hashes: Mutex<HashMap<u32, Arc<Vec<[u8; 32]>>>>,
    /// W2：待广播 BAS 的片号集合。微块到达时只登记，由 200ms 的
    /// weft_timer 合并成一次整片位图广播，避免每 16 KiB 块向所有 peer
    /// 重复发送同一片位图。
    pending_bas: Mutex<HashSet<u32>>,
    /// Weft W3：字节信用微槽开关（实验性，默认关闭；运行时 API 开启）。
    weft_credit_enabled: AtomicBool,
    /// W3 双边信用账本（按对端地址隔离，连接级生命周期）。
    weft_credit: Mutex<CreditLedger>,
    /// W3：因无信用/starter/公平槽而拒绝的微块请求计数（诊断/测试）。
    weft_credit_denied: AtomicU64,
    /// 待连接 peer 地址及其来源。
    pending: Mutex<HashMap<SocketAddr, PeerSource>>,
    peers: RwLock<HashMap<SocketAddr, Arc<PeerCell>>>,
    done_bytes: AtomicU64,
    total_bytes: AtomicU64,
    finished: AtomicBool,
    /// 最近一次成功 announce 的 interval（秒）。
    last_interval: AtomicU64,
    /// tracker 明确要求的最小 announce 间隔（秒，0 = 未声明）。
    ///
    /// 私有 tracker 会用它限制超频 announce（违反会被警告/封禁）。
    /// 本引擎在有活跃 peer 时把 interval 封顶到
    /// [`MAX_ACTIVE_ANNOUNCE_INTERVAL`]，若无条件封顶就会以数倍频率打
    /// tracker，因此这个下限必须参与钳制。
    last_min_interval: AtomicU64,
    /// 最近一次**真正发起** announce 的时刻（epoch ms，0 = 还没发过）。
    ///
    /// tracker 面板的「下次连接」= 这个时刻 + 当前实际间隔：所有 tracker 是
    /// 一起 announce 的，各 tracker 自己回的 interval 只是它的建议值。
    last_announce_at_ms: AtomicU64,
    /// 全局下载限速器。
    rate_limiter: Mutex<RateLimiter>,
    /// 全局上传限速器（响应 peer 请求发送块前消费令牌）。
    upload_limiter: Mutex<RateLimiter>,
    /// 当前下载限速值（bytes/s，0 = 不限）：运行时可经
    /// [`Self::set_rate_limits`] 调整，热路径无锁读。
    dl_limit: AtomicU64,
    /// 当前上传限速值（bytes/s，0 = 不限）。
    ul_limit: AtomicU64,
    /// 累计上传字节数（实际发出的 piece 数据）。
    uploaded_bytes: AtomicU64,
    /// 经 ut_weft 微块路径**接收并验真落盘**的块数（W2 诊断/测试）。
    weft_micro_received: AtomicU64,
    /// 经 ut_weft 微块路径**发出**的块数（W2 诊断/测试）。
    weft_micro_served: AtomicU64,
    /// 本轮运行累计**接收**的字节数（实际收到的 piece 块，含未落盘）。
    /// 任务级瞬时速度采样源：BT 按片落盘（done_bytes 片级粒度），
    /// 低速率下某秒可能 0 片完成 → 按完成字节采样会把速度窗口
    /// 污染成 0（peer 明明在传输）。字节级计数与 peer 级 disp 采样
    /// 同源，任务速度不再归零。
    received_bytes: AtomicU64,
    /// peer 发现唤醒：tracker / DHT / PEX / LSD 新节点入池时立即拨号，
    /// 不再等主循环的 1s tick。
    peer_kick: Notify,
    /// 后台 announce 是否在跑：避免定时器与元数据循环重复发起。
    announce_busy: AtomicBool,
    /// DHT get_peers 是否在途：单次查询可能十几秒，冷启动 2s 重试若
    /// 不设闸会同时叠出多个查询，白耗 DHT 流量/节点配额。
    dht_lookup_busy: AtomicBool,
    /// 引擎启动时刻：前 `COLD_START_WINDOW` 用 3 倍连接上限抢节点。
    cold_start_at: Instant,
    /// BT 智能调度器（按吞吐边际收益动态调整目标连接数）。
    scheduler: Mutex<PeerScheduler>,
    /// choking 决策纪元（轮次由墙钟推导 `(elapsed/10s)%3`，所有会话在
    /// 同一 10s 窗口内看到一致的轮次——原先的全局计数器会被每个 peer 的
    /// 10s tick 各推一次（50 peer = 每 10s 推 50 次），乐观 unchoke 节奏失真）。
    choke_epoch: Instant,
    /// 乐观 unchoke 当前选中项（引擎级共享状态。lucky peer 自己的 tick
    /// 算出的 unchoke_set 必然包含自己 → 由其会话真正发出 Unchoke——原先
    /// 只写 `opt_unchoking` 标志却无任何代码读取，乐观 unchoke 名存实亡）。
    optimistic_unchoke: Mutex<Option<OptimisticUnchoke>>,
    /// 出站拨号失败/会话异常中断计数（失败地址回填 pending 重试，
    /// 超过次数放弃，等 tracker/PEX 重新发现时清零）。
    dial_failures: Mutex<HashMap<SocketAddr, u32>>,
    /// 逐地址拨号失败统计（tcp, utp, udp 打洞），getPeers 展示用。
    /// 与上面的 dial_failures（重试预算，重新发现/成功后清零）分开：
    /// 展示计数会话期累计、成功连接不清零，否则连上后历史失败就看不到了。
    dial_fail_stats: Mutex<HashMap<SocketAddr, (u32, u32, u32)>>,
    /// 打洞在途目标（同一地址同时只允许一个打洞任务）。
    holepunch_inflight: Mutex<HashSet<SocketAddr>>,
    /// 逐地址打洞尝试次数（上限 [`MAX_HOLEPUNCH_ATTEMPTS`]）。
    holepunch_attempts: Mutex<HashMap<SocketAddr, u32>>,
    /// 逐地址已发起的中介请求轮数（上限 [`MAX_HOLEPUNCH_RENDEZVOUS`]）。
    holepunch_rp_sent: Mutex<HashMap<SocketAddr, u32>>,
    /// 打洞成功次数（建链成功；展示与调试用）。
    holepunch_successes: AtomicU64,
    /// 本会话已断开 peer 的最后快照（getPeers 的 disconnected 分组），
    /// 上限 [`MAX_DISCONNECTED_PEERS`]，超出淘汰最旧。
    disconnected_peers: Mutex<Vec<PeerInfo>>,
    /// 被封禁的对端 IP → 过期时刻（None = 永久）。封禁作用于
    /// 拨号、TCP/uTP 入站两条路径，封禁时立即断开该 IP 现有连接。
    banned: Mutex<HashMap<IpAddr, Option<Instant>>>,
    /// 自动封禁的屡犯计数（每次自动封禁 +1，时长按它翻倍）。
    ban_strikes: Mutex<HashMap<IpAddr, u32>>,
    /// 整片写缓冲的已用字节（配额见 MAX_BUFFERED_BYTES）。
    buffered_bytes: Arc<AtomicU64>,
    /// 上一次对端画像时的累计下载/上传字节（60s 差值 = 瞬时速率）。
    last_stats_down: AtomicU64,
    last_stats_up: AtomicU64,
    /// 反吸血快照（IP 区间 + 客户端规则）。订阅刷新后整体替换（`Arc`），
    /// 读路径只取读锁做二分/前缀匹配，不写任何状态。
    /// **与 `banned` 分开存**：`banned_ips()` 只上报临时/永久封禁，
    /// 不把订阅列表里的海量区间回灌给管理器。
    antileech: RwLock<Arc<AntiLeechSnapshot>>,
    /// 续传控制文件上次写入时间（节流：片完成时最多 1s 写一次）。
    last_resume_save: Mutex<Instant>,
    /// 引擎级停机信号：暂停/取消/完成时置位，所有后台任务
    /// （peer 会话、监听器、连接派发）必须监听它立即退出，
    /// 否则暂停后僵尸任务继续下载并更新续传文件 → 恢复时进度跳变。
    shutdown: CancellationToken,
    /// run() 中创建的 DHT 实例（停机时同步关闭，避免跨暂停泄漏）。
    dht: Mutex<Option<Arc<Dht>>>,
    /// uTP 管理器（与 TCP 同端口监听，出站拨号 + 入站连接复用）。
    utp: Mutex<Option<UtpManagerHandle>>,
    /// 当前加密模式（运行时可经 [`Self::set_bt_modes`] 热切换，拨号/握手路径无锁读）。
    encryption_mode: std::sync::atomic::AtomicU8,
    /// 当前传输协议模式（运行时可热切换，拨号路径无锁读）。
    bt_protocol_mode: std::sync::atomic::AtomicU8,
    /// 运行时动态注入的 announce URL（订阅源刷新 / 用户热添加）：
    /// 与 `config` 的静态列表合并去重后使用。引擎启动后 announce
    /// 列表被克隆进配置快照，若无此机制，新增 tracker 只能等
    /// 暂停/恢复重建引擎后才生效。
    dynamic_announces: Mutex<DynamicAnnounces>,
    /// 各 tracker 最近一次 announce 的状态（getTrackers 输出；
    /// announce_all 聚合结果的同时逐 URL 记录）。
    tracker_stats: Mutex<Vec<TrackerStat>>,
    /// 运行时文件选择（None = 全部文件；Some = 仅下载这些文件索引）。
    /// 初始值来自 [`TorrentConfig::selected_files`]，可经
    /// [`Self::set_selected_files`] 热更新。
    selected_files: Mutex<Option<Vec<usize>>>,
    /// 是否处于做种阶段（下载完成、seed 模式运行中）。
    /// 管理器据此上报"做种中"状态并豁免下载并发槽。
    seeding: AtomicBool,
    /// 做种时长（秒，0 = 不限时）：`bt-seed-time` 的运行时镜像，
    /// 可经 [`Self::set_seed_duration`] 热更新（初值来自 config）。
    seed_duration_secs: AtomicU64,
    /// 由 `selected_files` 推导的所需片位图（None = 全量）。
    /// 元数据就绪 / 文件选择变更时重算。
    wanted: Mutex<Option<PieceMap>>,
    /// 边下边播的播放头（字节偏移；`u64::MAX` = 未设置）。
    /// 由 [`Self::set_playhead`] 写入、`assign_piece` 无锁读 —— 播放头会随
    /// 播放推进/seek 频繁变化，选片路径上不能为它再抢一把锁。
    playhead: AtomicU64,
}

/// 动态 announce 列表：按协议分流（http / udp）。
#[derive(Default)]
struct DynamicAnnounces {
    http: Vec<String>,
    udp: Vec<String>,
}

impl TorrentEngine {
    /// 创建引擎：解析布局、打开存储、续传标记。
    pub fn new(meta: TorrentMeta, config: TorrentConfig) -> Result<Arc<Self>, String> {
        Self::new_with_preverified(meta, config, None)
    }

    /// 创建引擎，并复用添加前预览校验得到的片位图（跳过再次整盘 SHA-1）。
    pub fn new_with_preverified(
        meta: TorrentMeta,
        config: TorrentConfig,
        preverified_bitfield: Option<Vec<u8>>,
    ) -> Result<Arc<Self>, String> {
        let files: Vec<(Vec<String>, u64)> = meta
            .info
            .files
            .iter()
            .map(|f| (f.path.clone(), f.length))
            .collect();
        // BEP 47 对齐填充标记：片布局必须保留它们（参与偏移与 SHA-1），
        // 但内容大小 / 进度 / 文件列表都要排除（与 qB 同口径）
        let padding_flags: Vec<bool> = meta.info.files.iter().map(|f| f.is_padding).collect();
        // 单文件/多文件由种子结构位决定（`files.len()==1` 无法区分
        // 「单文件种子」与「只有 1 个文件的多文件种子」）
        let layout =
            PieceLayout::new(meta.info.piece_length, files).with_multi_file(meta.info.multi_file);
        let layout = layout.with_padding_flags(&padding_flags);
        // 分母口径 = 所选文件的**内容**长度（不含 padding），与
        // `done_bytes_of` 的分子同源
        let total_bytes = layout.selected_length(config.selected_files.as_deref());
        // 已有数据判定必须在建库/预分配**之前**：预分配会把新文件补到最终
        // 长度，之后再 stat 会把空文件误判成"已有数据"并白跑一遍校验。
        let existing_before = has_existing_data(&config.dir, &meta.info.name, &layout);
        // 按文件选择建库：None 全量；Some(索引) 只建所选文件；
        // Some(空) = 磁力等待勾选占位，不创建任何数据文件
        let mut store = PieceStore::open(
            &config.dir,
            &meta.info.name,
            layout,
            config.selected_files.as_deref(),
        )
        .map_err(|e| format!("打开 piece 存储失败: {e}"))?;
        // 磁盘缓存（disk-cache 全局选项）：片写回缓冲上限，0 = 关闭直写
        store
            .set_write_cache_limit(config.disk_cache_bytes)
            .map_err(|e| format!("设置磁盘缓存失败: {e}"))?;

        // 续传：优先从续传控制文件恢复已校验片位图（暂停/重启续传）；
        // 无控制文件但文件已全部完整（手动拷贝/旧任务）→ 按长度全部标记完成。
        let data_path = config.dir.join(&meta.info.name);
        let restored = restore_resume(
            &xfer_storage::ctrl_path(&data_path),
            &meta.info_hash,
            &config.dir,
            &meta.info.name,
            &mut store,
        );
        // 添加前的预览已经逐片校验过同一目录的数据：直接继承校验位图，
        // 不再在 run() 里重复整盘 SHA-1。长度不符视为失效（防御坏缓存）。
        let preverified = if restored {
            None
        } else {
            let expected_len = store.piece_count().div_ceil(8) as usize;
            preverified_bitfield.filter(|bf| bf.len() == expected_len)
        };
        if let Some(bf) = &preverified {
            store.set_bitfield(bf);
        }
        // 续传恢复之后再预分配：让"磁盘空间不足"在联网前暴露，同时不破坏
        // restore_resume 依据真实文件长度剔除失效片的判断。
        store
            .preallocate()
            .map_err(|e| format!("预分配磁盘空间失败: {e}"))?;
        // 有续传控制文件：位图是上次逐片校验过的结果，直接继承。
        // 没有控制文件但目录里已有数据：run() 启动网络前先做一次磁盘 SHA-1
        // 校验，能继承多少继承多少（不再按文件长度盲标全部完成）。
        let (verified_bitfield, verify_existing) = if restored {
            (store.bitfield(), false)
        } else if let Some(bf) = preverified {
            (bf, false)
        } else {
            (Vec::new(), existing_before)
        };

        let peer_id = config.peer_id;
        let download_limit = config.download_limit;
        let upload_limit = config.upload_limit;
        let selected_files_init = config.selected_files.clone();
        let seed_duration_init = config.seed_duration;
        let info_hash = meta.info_hash;
        let sched_cfg = scheduler_config(&config);
        let encryption_code = config.encryption.code();
        let protocol_code = config.bt_protocol.code();
        let private_init = meta.info.private;
        let engine = Arc::new(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .connect_timeout(Duration::from_secs(10))
                .user_agent(concat!("XferRust/", env!("CARGO_PKG_VERSION")))
                .build()
                .map_err(|e| format!("HTTP 客户端构建失败: {e}"))?,
            meta: RwLock::new(Some(meta)),
            config,
            peer_id,
            info_hash,
            private_torrent: AtomicBool::new(private_init),
            actual_listen_port: std::sync::atomic::AtomicU16::new(0),
            store: Mutex::new(Some(store)),
            verified_bitfield: Mutex::new(verified_bitfield),
            verify_progress: Arc::new(VerifyProgress::default()),
            verify_existing: AtomicBool::new(verify_existing),
            verifying: AtomicBool::new(verify_existing),
            metadata: Mutex::new(MetadataAccum::default()),
            weft: Mutex::new(WeftLeases::new()),
            weft_relay: Mutex::new(WeftRelay::default()),
            relay_piece_hashes: Mutex::new(HashMap::new()),
            pending_bas: Mutex::new(HashSet::new()),
            weft_credit_enabled: AtomicBool::new(false),
            weft_credit: Mutex::new(CreditLedger::new()),
            weft_credit_denied: AtomicU64::new(0),
            pending: Mutex::new(HashMap::new()),
            peers: RwLock::new(HashMap::new()),
            done_bytes: AtomicU64::new(0),
            total_bytes: AtomicU64::new(total_bytes),
            finished: AtomicBool::new(false),
            last_interval: AtomicU64::new(60),
            last_min_interval: AtomicU64::new(0),
            last_announce_at_ms: AtomicU64::new(0),
            rate_limiter: Mutex::new(RateLimiter::new(download_limit)),
            upload_limiter: Mutex::new(RateLimiter::new(upload_limit)),
            dl_limit: AtomicU64::new(download_limit),
            ul_limit: AtomicU64::new(upload_limit),
            uploaded_bytes: AtomicU64::new(0),
            weft_micro_received: AtomicU64::new(0),
            weft_micro_served: AtomicU64::new(0),
            received_bytes: AtomicU64::new(0),
            peer_kick: Notify::new(),
            announce_busy: AtomicBool::new(false),
            dht_lookup_busy: AtomicBool::new(false),
            cold_start_at: Instant::now(),
            scheduler: Mutex::new(PeerScheduler::new(sched_cfg)),
            choke_epoch: Instant::now(),
            optimistic_unchoke: Mutex::new(None),
            dial_failures: Mutex::new(HashMap::new()),
            dial_fail_stats: Mutex::new(HashMap::new()),
            holepunch_inflight: Mutex::new(HashSet::new()),
            holepunch_attempts: Mutex::new(HashMap::new()),
            holepunch_rp_sent: Mutex::new(HashMap::new()),
            holepunch_successes: AtomicU64::new(0),
            disconnected_peers: Mutex::new(Vec::new()),
            banned: Mutex::new(HashMap::new()),
            ban_strikes: Mutex::new(HashMap::new()),
            buffered_bytes: Arc::new(AtomicU64::new(0)),
            last_stats_down: AtomicU64::new(0),
            last_stats_up: AtomicU64::new(0),
            antileech: RwLock::new(Arc::new(AntiLeechSnapshot::default())),
            last_resume_save: Mutex::new(Instant::now() - Duration::from_secs(60)),
            shutdown: CancellationToken::new(),
            dht: Mutex::new(None),
            utp: Mutex::new(None),
            encryption_mode: std::sync::atomic::AtomicU8::new(encryption_code),
            bt_protocol_mode: std::sync::atomic::AtomicU8::new(protocol_code),
            dynamic_announces: Mutex::new(DynamicAnnounces::default()),
            tracker_stats: Mutex::new(Vec::new()),
            selected_files: Mutex::new(selected_files_init),
            seeding: AtomicBool::new(false),
            seed_duration_secs: AtomicU64::new(seed_duration_init),
            wanted: Mutex::new(None),
            playhead: AtomicU64::new(u64::MAX),
        });
        engine.refresh_done_bytes();
        engine.apply_selection();
        engine.reset_weft_from_store();
        Ok(engine)
    }

    /// 从磁力链接（仅 info_hash）创建引擎：无元数据，先经 ut_metadata（BEP 9）
    /// 从 peer 获取元数据，再初始化存储进入正常下载。
    pub fn new_magnet(info_hash: [u8; 20], config: TorrentConfig) -> Result<Arc<Self>, String> {
        let peer_id = config.peer_id;
        let download_limit = config.download_limit;
        let upload_limit = config.upload_limit;
        let selected_files_init = config.selected_files.clone();
        let seed_duration_init = config.seed_duration;
        let sched_cfg = scheduler_config(&config);
        let encryption_code = config.encryption.code();
        let protocol_code = config.bt_protocol.code();
        let engine = Arc::new(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .connect_timeout(Duration::from_secs(10))
                .user_agent(concat!("XferRust/", env!("CARGO_PKG_VERSION")))
                .build()
                .map_err(|e| format!("HTTP 客户端构建失败: {e}"))?,
            meta: RwLock::new(None),
            config,
            peer_id,
            info_hash,
            private_torrent: AtomicBool::new(false),
            actual_listen_port: std::sync::atomic::AtomicU16::new(0),
            store: Mutex::new(None),
            verified_bitfield: Mutex::new(Vec::new()),
            verify_progress: Arc::new(VerifyProgress::default()),
            verify_existing: AtomicBool::new(false),
            verifying: AtomicBool::new(false),
            metadata: Mutex::new(MetadataAccum::default()),
            weft: Mutex::new(WeftLeases::new()),
            weft_relay: Mutex::new(WeftRelay::default()),
            relay_piece_hashes: Mutex::new(HashMap::new()),
            pending_bas: Mutex::new(HashSet::new()),
            weft_credit_enabled: AtomicBool::new(false),
            weft_credit: Mutex::new(CreditLedger::new()),
            weft_credit_denied: AtomicU64::new(0),
            pending: Mutex::new(HashMap::new()),
            peers: RwLock::new(HashMap::new()),
            done_bytes: AtomicU64::new(0),
            total_bytes: AtomicU64::new(0),
            finished: AtomicBool::new(false),
            last_interval: AtomicU64::new(60),
            last_min_interval: AtomicU64::new(0),
            last_announce_at_ms: AtomicU64::new(0),
            rate_limiter: Mutex::new(RateLimiter::new(download_limit)),
            upload_limiter: Mutex::new(RateLimiter::new(upload_limit)),
            dl_limit: AtomicU64::new(download_limit),
            ul_limit: AtomicU64::new(upload_limit),
            uploaded_bytes: AtomicU64::new(0),
            weft_micro_received: AtomicU64::new(0),
            weft_micro_served: AtomicU64::new(0),
            received_bytes: AtomicU64::new(0),
            peer_kick: Notify::new(),
            announce_busy: AtomicBool::new(false),
            dht_lookup_busy: AtomicBool::new(false),
            cold_start_at: Instant::now(),
            scheduler: Mutex::new(PeerScheduler::new(sched_cfg)),
            choke_epoch: Instant::now(),
            optimistic_unchoke: Mutex::new(None),
            dial_failures: Mutex::new(HashMap::new()),
            dial_fail_stats: Mutex::new(HashMap::new()),
            holepunch_inflight: Mutex::new(HashSet::new()),
            holepunch_attempts: Mutex::new(HashMap::new()),
            holepunch_rp_sent: Mutex::new(HashMap::new()),
            holepunch_successes: AtomicU64::new(0),
            disconnected_peers: Mutex::new(Vec::new()),
            banned: Mutex::new(HashMap::new()),
            ban_strikes: Mutex::new(HashMap::new()),
            buffered_bytes: Arc::new(AtomicU64::new(0)),
            last_stats_down: AtomicU64::new(0),
            last_stats_up: AtomicU64::new(0),
            antileech: RwLock::new(Arc::new(AntiLeechSnapshot::default())),
            last_resume_save: Mutex::new(Instant::now() - Duration::from_secs(60)),
            shutdown: CancellationToken::new(),
            dht: Mutex::new(None),
            utp: Mutex::new(None),
            encryption_mode: std::sync::atomic::AtomicU8::new(encryption_code),
            bt_protocol_mode: std::sync::atomic::AtomicU8::new(protocol_code),
            dynamic_announces: Mutex::new(DynamicAnnounces::default()),
            tracker_stats: Mutex::new(Vec::new()),
            selected_files: Mutex::new(selected_files_init),
            seeding: AtomicBool::new(false),
            seed_duration_secs: AtomicU64::new(seed_duration_init),
            wanted: Mutex::new(None),
            playhead: AtomicU64::new(u64::MAX),
        });
        // 磁力启动：尝试加载已保存的种子（bt-load-saved-metadata）
        engine.try_load_saved_torrent();
        Ok(engine)
    }

    /// BEP 27：私有种子禁止 DHT / PEX / LSD。
    pub fn is_private_torrent(&self) -> bool {
        self.private_torrent.load(Ordering::SeqCst)
    }

    /// 当前是否允许 PEX（全局开关 && 非私有种子）。
    fn pex_enabled(&self) -> bool {
        self.config.enable_pex && !self.is_private_torrent()
    }

    /// Weft 的 BEP 10 扩展只对公开种子启用；私有种子不宣告、不接受 `ut_weft`。
    fn weft_extension_enabled(&self) -> bool {
        !self.is_private_torrent()
    }

    /// 合并静态 + 动态 announce 列表：去掉 ws/wss（本引擎不走 websocket tracker）、
    /// 去重并保持原顺序。不去重时同一 URL 可能出现在 announce-urls /
    /// announce-list 多档里，每轮都会对同一个 tracker 重复 announce。
    fn merged_announce_urls(static_urls: &[String], dynamic: &[String]) -> Vec<String> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for url in static_urls.iter().chain(dynamic.iter()) {
            if url.starts_with("ws://") || url.starts_with("wss://") {
                continue;
            }
            if seen.insert(url.as_str()) {
                out.push(url.clone());
            }
        }
        out
    }

    /// 元数据是否已就绪。
    pub fn has_metadata(&self) -> bool {
        self.meta.read().unwrap().is_some()
    }

    /// 元数据就绪后安装：初始化 piece 存储与总大小，续传标记。
    pub fn install_metadata(&self, meta: TorrentMeta) -> Result<(), String> {
        // 校验 info_hash 与磁力链接一致
        if meta.info_hash != self.info_hash {
            return Err("元数据 info_hash 与磁力链接不一致".into());
        }
        // BEP 27：磁力链接在拿到元数据前不知道 private 标记。若这里发现是
        // 私有种子，立刻停掉此前启动的 DHT，并让 PEX/LSD 在后续路径失效
        // （PEX 是否声明/收发由 pex_enabled() 实时判断）。
        if meta.info.private {
            self.private_torrent.store(true, Ordering::SeqCst);
            if let Some(dht) = self.dht.lock().unwrap().take() {
                dht.shutdown();
                tracing::info!("私有种子：已关闭 DHT / PEX / LSD");
            }
        }
        let files: Vec<(Vec<String>, u64)> = meta
            .info
            .files
            .iter()
            .map(|f| (f.path.clone(), f.length))
            .collect();
        // BEP 47 对齐填充标记（与 TorrentEngine::new 同口径）
        let padding_flags: Vec<bool> = meta.info.files.iter().map(|f| f.is_padding).collect();
        // 单文件/多文件由种子结构位决定（`files.len()==1` 无法区分
        // 「单文件种子」与「只有 1 个文件的多文件种子」）
        let layout =
            PieceLayout::new(meta.info.piece_length, files).with_multi_file(meta.info.multi_file);
        let layout = layout.with_padding_flags(&padding_flags);
        let total_bytes = layout.selected_length(self.selected_files.lock().unwrap().as_deref());
        // 按文件选择建库（与 TorrentEngine::new 同语义）：
        // 磁力等待勾选期间 selected_files=Some(空) → 不创建任何数据文件，
        // 目录与文件等用户勾选完成、下次启动带真实选择时才创建
        let wanted_files = self.selected_files.lock().unwrap().clone();
        // 同 TorrentEngine::new：已有数据判定必须早于预分配
        let selected_has_files = !matches!(&wanted_files, Some(v) if v.is_empty());
        let existing_before = selected_has_files
            && has_existing_data(&self.config.dir, &meta.info.name, &layout);
        let mut store =
            PieceStore::open(&self.config.dir, &meta.info.name, layout, wanted_files.as_deref())
                .map_err(|e| format!("打开 piece 存储失败: {e}"))?;
        // 磁盘缓存（disk-cache 全局选项）：片写回缓冲上限，0 = 关闭直写
        store
            .set_write_cache_limit(self.config.disk_cache_bytes)
            .map_err(|e| format!("设置磁盘缓存失败: {e}"))?;

        // 续传：优先从续传控制文件恢复已校验片位图；
        // 无控制文件但文件已全部完整 → 按长度全部标记完成。
        let data_path = self.config.dir.join(&meta.info.name);
        let restored = restore_resume(
            &xfer_storage::ctrl_path(&data_path),
            &meta.info_hash,
            &self.config.dir,
            &meta.info.name,
            &mut store,
        );
        // 同 TorrentEngine::new：续传恢复之后再预分配
        store
            .preallocate()
            .map_err(|e| format!("预分配磁盘空间失败: {e}"))?;
        let (verified_bitfield, needs_verify) = if restored {
            (store.bitfield(), false)
        } else {
            // 等待文件勾选（空选择）时没有任何落盘文件，等用户选完重启
            // 引擎后再按真实选择校验。其余情况只要磁盘已有数据，就在 run()
            // 进入下载前做逐片 SHA-1 校验。
            (Vec::new(), existing_before)
        };
        if needs_verify {
            self.verify_existing.store(true, Ordering::SeqCst);
            self.verifying.store(true, Ordering::SeqCst);
        }
        *self.verified_bitfield.lock().unwrap() = verified_bitfield;
        *self.store.lock().unwrap() = Some(store);
        self.reset_weft_from_store();
        self.total_bytes.store(total_bytes, Ordering::Relaxed);
        // 磁力保存为种子（bt-save-metadata）：元数据到手即写
        // `<下载目录>/<infohash>.torrent`（aria2 语义），方便后续
        // 直接以种子文件添加或由 bt-load-saved-metadata 复用。
        self.save_torrent_file(&meta);
        {
            let mut m = self.meta.write().unwrap();
            *m = Some(meta);
        }
        // 片数已知后，把各 peer 在元数据阶段暂存的 bitfield/have 落到 have，
        // 否则这些 peer 的片集合仍为空 → 选片失败 → "有节点无速度"。
        self.apply_pending_peer_bitfields();
        self.refresh_done_bytes();
        // 文件选择（磁力解析后勾选）：就绪后立即生效
        self.apply_selection();
        tracing::info!(total_bytes, "磁力元数据就绪，进入正常下载");
        Ok(())
    }

    /// 磁力保存为种子（bt-save-metadata）：把元数据写为 `.torrent` 文件。
    ///
    /// 文件名 = `<16 进制 infohash>.torrent`，放在任务下载目录；已存在则
    /// 覆盖（元数据可能与首次不同）。写失败只告警不中断下载（种子保存是
    /// 附加能力，不应成为任务失败的原因）。非磁力任务（从 .torrent 文件
    /// 创建）不重复保存——原始文件已在。
    ///
    /// 注意：不能用 `xfer_bencode::encode` 把 info 编码为字节串——那样
    /// info 字段会带长度前缀成为「字符串」而非嵌套字典，.torrent 将无法
    /// 被标准解析器解析且 info_hash 错位。这里手工拼接顶层字典：info 直接
    /// 使用元数据的原始字典字节（d…e），字符串字段（announce/comment 等）
    /// 按 `len:value` 编码，保证保存的种子与标准 .torrent 完全一致。
    fn save_torrent_file(&self, meta: &TorrentMeta) {
        if !self.config.save_metadata {
            return;
        }
        let Some(info_bytes) = meta.raw_info.clone() else {
            return;
        };
        // 顶层字典手工编码（字段名按 bencode 规范，字典键无需长度前缀）
        let mut out = Vec::with_capacity(info_bytes.len() + 64);
        out.extend_from_slice(b"d4:info");
        out.extend_from_slice(&info_bytes); // info 字典原始字节（d…e）
        if let Some(a) = &meta.announce {
            let v = a.as_bytes();
            out.extend_from_slice(b"8:announce");
            out.extend_from_slice(format!("{}:", v.len()).as_bytes());
            out.extend_from_slice(v);
        }
        if let Some(c) = &meta.comment {
            let v = c.as_bytes();
            out.extend_from_slice(b"7:comment");
            out.extend_from_slice(format!("{}:", v.len()).as_bytes());
            out.extend_from_slice(v);
        }
        if let Some(c) = &meta.created_by {
            let v = c.as_bytes();
            out.extend_from_slice(b"10:created by");
            out.extend_from_slice(format!("{}:", v.len()).as_bytes());
            out.extend_from_slice(v);
        }
        out.push(b'e'); // 顶层字典结束
        let path = self.config.dir.join(format!("{}.torrent", hex::encode(self.info_hash)));
        // 原子写：临时文件 + rename，避免半截文件被 bt-load-saved-metadata 读到
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("torrent.tmp");
        if std::fs::write(&tmp, &out).is_ok() && std::fs::rename(&tmp, &path).is_ok() {
            tracing::info!(path = %path.display(), "磁力元数据已保存为种子文件");
        } else {
            tracing::warn!(path = %path.display(), "磁力种子文件保存失败");
            let _ = std::fs::remove_file(&tmp);
        }
    }

    /// 磁力启动时尝试加载已保存的种子（bt-load-saved-metadata）：
    /// 命中 `<下载目录>/<infohash>.torrent` 且 info_hash 匹配时直接
    /// 安装元数据（免去从对端重新拉取，磁力任务秒变种子任务）。
    fn try_load_saved_torrent(&self) -> bool {
        if !self.config.load_saved_metadata {
            return false;
        }
        let path = self.config.dir.join(format!("{}.torrent", hex::encode(self.info_hash)));
        let Ok(bytes) = std::fs::read(&path) else {
            return false;
        };
        match xfer_bencode::parse_torrent(&bytes) {
            Ok(meta) if meta.info_hash == self.info_hash => {
                match self.install_metadata(meta) {
                    Ok(()) => {
                        tracing::info!(path = %path.display(), "已从保存的种子恢复磁力元数据");
                        true
                    }
                    Err(e) => {
                        tracing::warn!(path = %path.display(), error = %e, "保存的种子无法安装，改走网络获取");
                        false
                    }
                }
            }
            _ => false,
        }
    }

    /// 按当前 `selected_files` 重算所需片位图、总量与已完成字节数。
    ///
    /// None（全量）时位图保持 None、总量为全部文件长度；有选择时总量
    /// 收缩为所选文件长度，未覆盖文件的片不参与选片/完成判定。
    fn apply_selection(&self) {
        let sel = self.selected_files.lock().unwrap().clone();
        let mask = {
            let guard = self.store.lock().unwrap();
            match guard.as_ref() {
                Some(store) => store.layout().wanted_piece_mask(sel.as_deref()),
                None => return,
            }
        };
        let total = {
            let guard = self.store.lock().unwrap();
            guard
                .as_ref()
                .map(|s| s.layout().selected_length(sel.as_deref()))
                .unwrap_or(0)
        };
        *self.wanted.lock().unwrap() = mask;
        self.total_bytes.store(total, Ordering::Relaxed);
        self.refresh_done_bytes();
    }

    /// 某片是否需要下载（无选择 = 全部需要）。
    fn piece_wanted(&self, idx: u32) -> bool {
        if self.verifying.load(Ordering::Relaxed) {
            return false;
        }
        match self.wanted.lock().unwrap().as_ref() {
            None => true,
            Some(m) => m.is_set(idx),
        }
    }

    /// 用当前 PieceStore 的分片信息重建 Weft W1 租约表。
    ///
    /// 元数据就绪（磁力安装）与续传恢复后调用；表为空时 `assign_blocks`
    /// 不会分配任何块，因此必须在开始下载前完成。
    fn reset_weft_from_store(&self) {
        let specs: Vec<(u32, bool, bool)> = {
            let guard = self.store.lock().unwrap();
            let Some(store) = guard.as_ref() else {
                return;
            };
            (0..store.piece_count())
                .map(|i| {
                    let plen = store.piece_len(i) as u32;
                    let blocks = plen.div_ceil(BLOCK_SIZE);
                    (
                        blocks,
                        store.piece_needs_buffer(i),
                        store.have_piece(i),
                    )
                })
                .collect()
        };
        *self.weft.lock().unwrap() = WeftLeases::from_specs(specs);
    }

    /// 是否还有「需要但没被任何连接领走」的块所属的片。
    ///
    /// 用于判断是否已进入收尾阶段（见 [`CHOKE_GRACE_TAIL`]）：返回 false
    /// 表示还缺的片全部块都已被某些 peer 租走（或在途），此刻唯一能推进的
    /// 方式就是把被 choke 连接占着的租约收回来重新分配。
    fn has_unassigned_wanted(&self) -> bool {
        let (count, have) = {
            let guard = self.store.lock().unwrap();
            let Some(store) = guard.as_ref() else {
                return false;
            };
            (store.piece_count(), store.map().clone())
        };
        let wanted = self.wanted.lock().unwrap().clone();
        let weft = self.weft.lock().unwrap();
        (0..count).any(|i| {
            !have.is_set(i)
                && wanted.as_ref().is_none_or(|m| m.is_set(i))
                && weft.has_unleased_blocks(i)
        })
    }

    /// 所需片是否全部完成（文件选择下的完成判定）。
    fn all_wanted_done(&self) -> bool {
        let guard = self.store.lock().unwrap();
        let Some(store) = guard.as_ref() else {
            return false;
        };
        self.all_wanted_done_with(store)
    }

    /// [`Self::all_wanted_done`] 的无 store 加锁版本：调用方已持 store 锁时
    /// 使用（std Mutex 不可重入，重复加锁自死锁）。
    fn all_wanted_done_with(&self, store: &PieceStore) -> bool {
        let wanted = self.wanted.lock().unwrap();
        match wanted.as_ref() {
            None => store.map().all_done(),
            Some(m) => {
                // 空所需片集合（磁力等待勾选的占位选择）≠ 下载完成：
                // 否则任务一启动就被判完成、以 0 字节收尾
                if m.done_count() == 0 {
                    return false;
                }
                (0..m.count()).all(|i| !m.is_set(i) || store.map().is_set(i))
            }
        }
    }

    /// 运行时更新文件选择（None = 全部文件）。
    ///
    /// 立即重算位图/总量/已完成字节数；已在途的未选片请求会自然完成
    /// 落盘（幂等无害），后续选片不再分配未选文件的片。
    pub fn set_selected_files(&self, files: Option<Vec<usize>>) {
        *self.selected_files.lock().unwrap() = files;
        self.apply_selection();
    }

    /// 设置/清除**播放头**（边下边播）。
    ///
    /// `Some(offset)` = "本地正在播这个字节位置"，选片会把这一带提到最前
    /// （档位与窗口见 [`crate::playhead`]）；`None` = 播放结束，退回纯 rarest-first。
    ///
    /// 播放头是**运行时的瞬时状态**，刻意不进续传文件：暂停/恢复、重启后
    /// 重新播放会再设一次；把它持久化只会让"上次播过的地方"长期压着
    /// 别的片不让下。偏移超出种子范围是安全的（谁都不在窗口里 ⇒ 全量 rarest-first）。
    pub fn set_playhead(&self, offset: Option<u64>) {
        self.playhead
            .store(offset.unwrap_or(u64::MAX), Ordering::Relaxed);
        if let Some(offset) = offset {
            // 边下边播：之前完成的片可能还在写回缓存里（磁盘上仍是零），
            // 媒体引擎用独立句柄读文件会读到空洞；开始播放时立即刷出。
            let mut guard = self.store.lock().unwrap();
            if let Some(store) = guard.as_mut() {
                if let Err(e) = store.flush_write_cache() {
                    tracing::warn!(error = %e, "播放头激活：刷出写回缓存失败");
                }
            }
        }
    }

    /// 存储句柄是否覆盖给定文件选择（热切换可行性检查）。
    ///
    /// 引擎按创建时的选择打开文件句柄（磁力等待勾选阶段为占位空选择，
    /// 未打开任何句柄）。若运行时切换到创建时未打开的文件，写入会静默
    /// 跳过 → 片被标记完成但数据未落盘。调用方必须先经此检查，
    /// 未覆盖时走"暂停→重启引擎"路径（下次启动带真实选择打开句柄）。
    pub fn store_files_cover(&self, sel: &[usize]) -> bool {
        let guard = self.store.lock().unwrap();
        let Some(store) = guard.as_ref() else {
            return false;
        };
        let opened = store.opened_indices();
        if opened.len() == store.layout().files.len() {
            return true; // 全量打开（创建时无选择）
        }
        let set: std::collections::HashSet<usize> = opened.into_iter().collect();
        sel.iter().all(|i| set.contains(i))
    }

    /// 启动监听（端口 0 = 系统自动分配）。
    ///
    /// TCP 优先双栈 `[::]`（同一 socket 兼顾 IPv6 与 IPv4-mapped），并按需
    /// 补一个纯 IPv4 监听；配置端口被其他任务/进程占用时回退系统分配端口，
    /// 保证任务可用（多任务共享同一配置端口时，仅首个任务能绑到该端口）。
    async fn spawn_listener(self: &Arc<Self>) -> Result<(), String> {
        let listeners = bind_bt_listeners(self.config.listen_port).await?;
        let port = listeners
            .first()
            .and_then(|l| l.local_addr().ok())
            .map(|a| a.port())
            .unwrap_or(0);
        self.actual_listen_port.store(port, Ordering::Relaxed);
        for listener in listeners {
            self.spawn_accept_loop(listener);
        }
        tracing::info!(port, "BT 监听已启动");

        // uTP 同端口监听（§7.6）。始终绑定，模式只决定是否接受/拨号，
        // 以便运行时热切换协议；UDP 绑定失败则本引擎禁用 uTP。
        // 优先双栈：纯 IPv4 的 uTP socket 在 IPv6 主机上无法启动，
        // 且向 IPv6 对端发送必然 EINVAL。
        let utp_bound = match UtpManager::bind("[::]", port).await {
            Ok(v) => Ok(v),
            Err(e) => {
                tracing::debug!(error = %e, "uTP 双栈绑定失败，回退纯 IPv4");
                UtpManager::bind("0.0.0.0", port).await
            }
        };
        match utp_bound {
            Ok((handle, incoming_rx)) => {
                *self.utp.lock().unwrap() = Some(handle);
                let engine = self.clone();
                let shutdown = self.shutdown.clone();
                tokio::spawn(async move {
                    engine.utp_incoming_loop(incoming_rx, shutdown).await;
                });
                tracing::info!(port, "uTP 监听已启动");
            }
            Err(e) => {
                tracing::warn!(error = %e, "uTP 端口绑定失败，本引擎禁用 uTP");
            }
        }
        Ok(())
    }

    /// 为一个已绑定的 TCP 监听 socket 启动 accept 循环。
    fn spawn_accept_loop(self: &Arc<Self>, listener: TcpListener) {
        let engine = self.clone();
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            loop {
                // 停机信号优先：暂停/完成后不再接受新连接
                let accepted = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    r = listener.accept() => r,
                };
                match accepted {
                    Ok((stream, addr)) => {
                        // 双栈监听的 IPv4 入站连接源地址是 v4-mapped 形式，
                        // 统一还原为 IPv4——封禁名单、peer 登记与
                        // tracker/DHT 提供的 IPv4 字面量必须是同一形态，
                        // 否则同一对端会出现 v4 / v4-mapped 两条记录
                        let addr = canonical_peer_addr(addr);
                        if engine.is_banned(&addr.ip()) || engine.is_antileech_blocked(&addr.ip()) {
                            tracing::debug!(peer = %addr, "拒绝来自封禁 / 反吸血名单 IP 的入站连接");
                            continue;
                        }
                        configure_tcp_low_latency(&stream);
                        let e = engine.clone();
                        tokio::spawn(async move {
                            if let Err(e2) = e.run_peer(addr, stream, false, None).await {
                                tracing::debug!(peer = %addr, error = %e2, "被动连接结束");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "accept 失败");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        });
    }

    /// UPnP/NAT-PMP 端口映射：TCP+UDP 双映射、周期续期、停机时尽力撤销。
    ///
    /// 使用 `spawn_listener` 确定的实际端口（配置端口被占回退后仍正确）。
    /// 映射失败仅记录日志——入站不可达时出站连接仍可下载（可能受运营商
    /// NAT 限速影响），不阻断任务。
    fn spawn_port_mapping(self: &Arc<Self>) {
        let port = self.actual_listen_port.load(Ordering::Relaxed);
        if port == 0 {
            return;
        }
        let engine = self.clone();
        tokio::spawn(async move {
            let client = UpnpClient::new();
            // 首次映射（lease 2 小时，NAT-PMP 要求租约续期）
            for r in client.map_port(port, port, PORT_MAPPING_LEASE_SECS).await {
                match r {
                    Ok(m) => tracing::info!(
                        protocol = %m.protocol,
                        external_ip = %m.external_ip,
                        external_port = m.external_port,
                        source = %m.source,
                        "端口映射成功"
                    ),
                    Err(e) => {
                        tracing::debug!(error = %e, "端口映射失败（出站下载不受影响）")
                    }
                }
            }
            // 续期 + 停机撤销
            let mut iv = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_secs(PORT_MAPPING_RENEW_SECS),
                Duration::from_secs(PORT_MAPPING_RENEW_SECS),
            );
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = engine.shutdown.cancelled() => {
                        // 尽力撤销映射（短超时，不阻塞停机；失败时租约自然过期）
                        for proto in [PortMappingProtocol::Tcp, PortMappingProtocol::Udp] {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(5),
                                client.unmap_port(port, proto),
                            )
                            .await;
                        }
                        tracing::debug!(port, "端口映射已撤销");
                        break;
                    }
                    _ = iv.tick() => {
                        for r in client.map_port(port, port, PORT_MAPPING_LEASE_SECS).await {
                            if let Err(e) = r {
                                tracing::debug!(error = %e, "端口映射续期失败");
                            }
                        }
                    }
                }
            }
        });
    }

    /// LSD 本地发现（BEP 14）：周期多播 announce + 监听发现的本地 peer。
    ///
    /// 6771 端口同一主机只能绑定一个（未用 SO_REUSEADDR）：多任务并发时
    /// 首个任务收发兼备，后续任务退化为仅发送——对端收到 announce 后会
    /// 主动连入，本端发现能力交给首个任务的监听，整体发现不受影响。
    fn spawn_lsd(self: &Arc<Self>) {
        let engine = self.clone();
        tokio::spawn(async move {
            let info_hash = InfoHash::from_bytes(&engine.info_hash);
            let listen_port = engine.actual_listen_port.load(Ordering::Relaxed);
            let cfg = LsdConfig {
                listen_port,
                ..Default::default()
            };
            let lsd = match Lsd::new(cfg.clone()).await {
                Ok(l) => Arc::new(l),
                Err(e) => {
                    tracing::debug!(error = %e, "LSD 多播绑定失败（多任务并发？），退化为仅发送");
                    match Lsd::sender_only(cfg).await {
                        Ok(l) => Arc::new(l),
                        Err(e2) => {
                            tracing::debug!(error = %e2, "LSD 不可用，本任务跳过本地发现");
                            return;
                        }
                    }
                }
            };
            // interval 首个 tick 立即触发：启动即 announce 一次
            let mut iv = tokio::time::interval(LSD_ANNOUNCE_INTERVAL);
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                if engine.is_private_torrent() {
                    break; // 元数据确认私有后停止 LSD
                }
                tokio::select! {
                    _ = engine.shutdown.cancelled() => break,
                    _ = iv.tick() => {
                        if engine.is_private_torrent() {
                            break;
                        }
                        if let Err(e) = lsd.announce(&info_hash).await {
                            tracing::debug!(error = %e, "LSD announce 失败");
                            continue;
                        }
                        // 监听 5s 收集发现的 peer（期间停机即时退出）
                        let found = tokio::select! {
                            _ = engine.shutdown.cancelled() => break,
                            found = lsd.listen(&info_hash, LSD_LISTEN_TIMEOUT) => found,
                        };
                        if !found.is_empty() {
                            if engine.is_private_torrent() {
                                break; // 私有种子：已发现的本地 peer 也不能入池
                            }
                            tracing::debug!(count = found.len(), "LSD 发现本地 peer");
                            engine.add_peers(found, PeerSource::Lsd).await;
                        }
                    }
                }
            }
        });
    }

    /// uTP 入站连接循环：从管理器接收新连接，按当前协议模式过滤后交给
    /// [`Self::run_peer`]（与 TCP accept 路径等价）。
    async fn utp_incoming_loop(
        self: Arc<Self>,
        mut incoming_rx: tokio::sync::mpsc::Receiver<UtpStream>,
        shutdown: CancellationToken,
    ) {
        loop {
            let stream = tokio::select! {
                _ = shutdown.cancelled() => break,
                s = incoming_rx.recv() => s,
            };
            let Some(stream) = stream else { break };
            // 协议模式不含 uTP 时不接受入站（热切换实时生效）
            if !self.bt_protocol().allows_utp() {
                continue;
            }
            let addr = stream.remote_addr();
            // 封禁名单过滤（run_peer 内亦有兜底，这里提前丢弃省去任务开销）
            if self.is_banned(&addr.ip()) || self.is_antileech_blocked(&addr.ip()) {
                tracing::debug!(peer = %addr, "拒绝来自封禁 / 反吸血名单 IP 的 uTP 入站连接");
                continue;
            }
            let e = self.clone();
            tokio::spawn(async move {
                if let Err(e2) = e.run_peer(addr, stream, false, None).await {
                    tracing::debug!(peer = %addr, error = %e2, "uTP 被动连接结束");
                }
            });
        }
    }

    /// 按当前配置启动一个 DHT 节点（含 IPv6 回退）。
    ///
    /// `enable_dht_ipv6` 时优先尝试双栈/纯 v6 绑定（[`DhtConfig::new`] 在
    /// bind_addr 为 None 且 enable_ipv6 时默认绑 "[::]"）；绑定失败（多为
    /// 机器没有可用的 IPv6 地址）则退回纯 IPv4，保证 DHT 可用性。
    async fn start_dht(&self, port: u16) -> Result<Arc<Dht>, String> {
        let ipv6 = self.config.enable_dht_ipv6;
        match Dht::new(DhtConfig {
            listen_port: port,
            bind_addr: if ipv6 { None } else { Some("0.0.0.0".into()) },
            enable_ipv6: ipv6,
            ..Default::default()
        })
        .await
        {
            Ok(d) => Ok(d),
            Err(e) if ipv6 => {
                tracing::warn!(error = %e, "DHT IPv6 初始化失败，回退纯 IPv4");
                Dht::new(DhtConfig {
                    listen_port: port,
                    bind_addr: Some("0.0.0.0".into()),
                    enable_ipv6: false,
                    ..Default::default()
                })
                .await
            }
            Err(e) => Err(e),
        }
    }

    /// 运行直到下载完成或取消。
    pub async fn run(self: Arc<Self>, cancel: CancellationToken) -> Result<(), String> {
        // 新任务且磁盘已有数据：先逐片哈希校验，再开监听/发现。校验期间
        // 不拉 peer，避免边校验边写造成读到的数据与位图不一致。
        self.verify_existing_data().await;
        self.spawn_listener().await?;

        // UPnP/NAT-PMP 端口映射（TCP+UDP 双映射；实际端口在 bind 后确定）
        if self.config.enable_port_mapping {
            self.spawn_port_mapping();
        }
        // LSD 本地发现（BEP 14）
        if self.config.enable_lpd && !self.is_private_torrent() {
            self.spawn_lsd();
        }

        // DHT 初始化（如果启用）。配置端口被占时回退系统分配端口重试，
        // 避免多任务共享同一 dht-listen-port 时后续任务整个失去 DHT。
        // enable-dht6（BEP 32）：绑定双栈 socket + v6 bootstrap；机器无
        // IPv6 栈导致绑定失败时自动回退纯 IPv4，不影响 DHT 主功能。
        let dht = if self.config.enable_dht && !self.is_private_torrent() {
            let mut attempted = self.start_dht(self.config.dht_port).await;
            if attempted.is_err() && self.config.dht_port != 0 {
                tracing::warn!(
                    port = self.config.dht_port,
                    "DHT 监听端口被占用，回退系统分配端口"
                );
                attempted = self.start_dht(0).await;
            }
            match attempted {
                Ok(dht) => {
                    *self.dht.lock().unwrap() = Some(dht.clone());
                    dht.spawn_background();
                    tracing::info!("DHT 已启动，后台 bootstrap");
                    let dht_clone = dht.clone();
                    tokio::spawn(async move {
                        if let Err(e) = dht_clone.ensure_bootstrapped().await {
                            tracing::warn!(error = %e, "DHT bootstrap 失败");
                        }
                    });
                    Some(dht)
                }
                Err(e) => {
                    tracing::warn!(error = %e, "DHT 初始化失败，将仅依赖 tracker");
                    None
                }
            }
        } else {
            None
        };

        // 首次 DHT get_peers：立即后台执行（bootstrap 本身也在后台），
        // 不再排在 tracker announce 后面。
        let mut last_dht = Instant::now();
        if let Some(d) = dht.as_ref() {
            self.spawn_dht_lookup(d);
        }

        // 首次 tracker announce：种子任务放后台，peers 一到即 add_peers 并唤醒拨号；
        // 磁力任务由 fetch_metadata 负责（它开头就会 announce），避免双重 announce。
        // 旧实现这里 await 最多 3 秒，IPv6 附加路径还会更久——冷启动首连被硬生生拖住。
        if self.has_metadata() {
            self.spawn_announce(Some("started"));
        }

        // 磁力模式：元数据未就绪时先经 ut_metadata 获取（DHT/tracker 已在后台跑）
        if !self.has_metadata() {
            if let Err(e) = self.fetch_metadata(&cancel).await {
                self.stop_background();
                return Err(e);
            }
        }
        // 磁力元数据从 peer 拿到后才第一次具备文件布局：在进入主循环前
        // 对磁盘已有数据做哈希校验；torrent 任务在上方的首次调用已处理。
        self.verify_existing_data().await;
        // 元数据阶段的 announce 可能已经跑过；从此刻重新计时周期 announce
        let mut last_announce = Instant::now();

        let mut tick = tokio::time::interval(COLD_START_RAMP);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut slow_peer_timer = Instant::now();
        let mut last_stats = Instant::now();
        let mut speed_sample_timer = Instant::now();

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    // 先停掉所有后台任务（peer 会话/监听器/连接派发），
                    // 再落缓存、最后持久化续传控制文件：否则僵尸任务在暂停
                    // 后继续下载、更新控制文件 → 恢复时进度凭空跳变。
                    // flush_all 必须在 save_resume 之前：先把写回缓存里的片
                    // 真正落盘，续传位图才能完整声明它们（顺序颠倒时干净的
                    // 暂停也会按"缓存里的片未落盘"少记进度，恢复后重下）。
                    self.stop_background();
                    if let Some(store) = self.store.lock().unwrap().as_mut() {
                        store.flush_all().ok();
                    }
                    self.save_resume(true);
                    self.announce_all_sync(Some("stopped"));
                    return Err("BT 任务已取消".into());
                }
                _ = self.peer_kick.notified() => {
                    // tracker/DHT/PEX/LSD 新节点入池：马上拨号，不等 1s tick
                    self.connect_pending().await;
                }
                _ = tick.tick() => {
                    if self.is_done() {
                        self.finish();
                        // seed 模式：下载完成后继续做种（分享率达标 /
                        // 时长已到 / 手动停止 才退出，任务随即转完成）
                        if self.config.seed_mode {
                            self.seeding.store(true, Ordering::Relaxed);
                            let r = self.run_seed_mode(&cancel).await;
                            self.seeding.store(false, Ordering::Relaxed);
                            if let Err(e) = r {
                                self.stop_background();
                                return Err(e);
                            }
                        }
                        self.stop_background();
                        return Ok(());
                    }
                    // 低水位重试：无活跃 peer 时缩短 announce 间隔。
                    // 有活跃 peer 时也不能直接采用 tracker 的 interval：
                    // 常见值 1800s 会让 peer 池半小时不换血（见
                    // MAX_ACTIVE_ANNOUNCE_INTERVAL）。封顶 5 分钟，
                    // 并按连接数加一点固定偏移，避免多任务同刻打 tracker。
                    // 具体算法在 effective_announce_interval 里 —— tracker
                    // 面板的「下次连接」用的是同一份，不能各写一份。
                    let eff = self.effective_announce_interval();
                    if last_announce.elapsed() >= Duration::from_secs(eff) {
                        // announce 全程后台执行：tracker 再慢也不阻塞拨号/选片/调度；
                        // 新 peer 由 add_peers 唤醒主循环立即连接。
                        if self.spawn_announce(None) {
                            last_announce = Instant::now();
                        }
                    }
                    // 每 60s 打一条对端画像：真实 swarm 里"速度上不去"到底卡在
                    // 连接数、被 choke 比例，还是 seed 数量，一行就能看出来。
                    if last_stats.elapsed() >= Duration::from_secs(60) {
                        last_stats = Instant::now();
                        let total: usize;
                        let mut choked = 0usize;
                        let mut seeds = 0usize;
                        let mut interested = 0usize;
                        {
                            let peers = self.peers.read().unwrap();
                            total = peers.len();
                            for cell in peers.values() {
                                let st = cell.state.lock().unwrap();
                                if st.choked {
                                    choked += 1;
                                }
                                if st.is_seed {
                                    seeds += 1;
                                }
                                if st.we_interested {
                                    interested += 1;
                                }
                            }
                        }
                        tracing::info!(
                            peers = total,
                            choked_by_remote = choked,
                            seeds,
                            we_interested = interested,
                            down_bps = self
                                .done_bytes
                                .load(Ordering::Relaxed)
                                .saturating_sub(self.last_stats_down.load(Ordering::Relaxed)),
                            up_bps = self
                                .uploaded()
                                .saturating_sub(self.last_stats_up.load(Ordering::Relaxed)),
                            "BT 对端画像"
                        );
                        self.last_stats_down.store(
                            self.done_bytes.load(Ordering::Relaxed),
                            Ordering::Relaxed,
                        );
                        self.last_stats_up
                            .store(self.uploaded(), Ordering::Relaxed);
                    }
                    // DHT get_peers 重试（无 peer 2s/5s、少量 peer 10s、充足 120s）
                    if let Some(dht) = &dht {
                        let active = self.active_peer_count();
                        let cold = self.cold_start_at.elapsed() < COLD_START_WINDOW;
                        let dht_interval = if active == 0 {
                            if cold { 2 } else { 5 }
                        } else if active < 5 {
                            // 连接数很少说明这是冷门种子（或对端都在 choke）：
                            // 不能按「已经有人了」把补充间隔放到 30s，否则
                            // 剩下的持有者永远凑不齐。
                            10
                        } else {
                            120
                        };
                        if last_dht.elapsed() >= Duration::from_secs(dht_interval) {
                            // 后台执行，不阻塞主循环；在途查询未结束则跳过
                            self.spawn_dht_lookup(dht);
                            last_dht = Instant::now();
                        }
                    }
                    self.connect_pending().await;

                    // 速度采样（10s 窗口）+ 慢速节点淘汰 / 智能调度
                    if speed_sample_timer.elapsed() >= Duration::from_secs(10) {
                        self.sample_peer_speeds();
                        speed_sample_timer = Instant::now();
                    }
                    if slow_peer_timer.elapsed() >= SLOW_PEER_INTERVAL {
                        if self.config.adaptive {
                            self.run_peer_schedule().await;
                        } else {
                            self.evict_slow_peers();
                        }
                        slow_peer_timer = Instant::now();
                    }
                    self.prune_dead_peers();
                }
            }
        }
    }

    /// 磁力模式：持续 announce + 连接候选 peer，等待 ut_metadata 就绪。
    ///
    /// 后台各 run_peer 任务在元数据未就绪时只做元数据交换，
    /// 收集完成后由 `install_metadata` 置位，本循环随即返回。
    ///
    /// 取消必须被及时响应：元数据就绪后任务管理器会在同一个 1Hz 上报
    /// tick 里回填元数据并下发暂停意图（等待用户勾选文件），若本循环此刻
    /// 正卡在 announce（最长可阻塞到 tracker 超时）或 1s 睡眠里，任务要等
    /// 这一轮走完才会真正落到 paused——表现为"真实任务名已经显示，但
    /// 「待选择文件」要过一会才出现"。因此与下载阶段一样按取消优先处理。
    async fn fetch_metadata(self: &Arc<Self>, cancel: &CancellationToken) -> Result<(), String> {
        let deadline = Instant::now() + METADATA_TIMEOUT;
        tracing::info!(
            "磁力模式：等待从 peer 获取元数据（上限 {:?}）",
            METADATA_TIMEOUT
        );
        // announce 节流：每轮循环都发会形成 tracker 洪水，统一按 5s 间隔补充
        let mut last_announce = Instant::now() - Duration::from_secs(METADATA_ANNOUNCE_INTERVAL);
        // 元数据阶段也要持续补 DHT：首次 get_peers 可能在 bootstrap 未完成时
        // 返回空，旧实现此后直到元数据到手都不再查 DHT，磁力冷启动因此干等。
        let mut last_dht = Instant::now();
        loop {
            if cancel.is_cancelled() {
                return Err("BT 任务已取消".into());
            }
            if self.has_metadata() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("获取元数据超时：无法从 peer 获取 .torrent 元数据".into());
            }
            // 补充 announce 拿新 peer（低水位加速）。announce 最长可阻塞
            // 到 tracker 超时，取消优先，暂停不被 tracker I/O 挡住
            if last_announce.elapsed() >= Duration::from_secs(METADATA_ANNOUNCE_INTERVAL) {
                // 后台 announce；不阻塞元数据循环（peer_kick 唤醒拨号）
                if self.spawn_announce(None) {
                    last_announce = Instant::now();
                }
            }
            self.connect_pending().await;
            if let Some(dht) = self.dht.lock().unwrap().clone() {
                let active = self.active_peer_count();
                // 无 peer 时 2s 一轮，有少量 peer 时 5s，足够多后放慢
                let interval = if active == 0 { 2 } else if active < 5 { 5 } else { 30 };
                if last_dht.elapsed() >= Duration::from_secs(interval) {
                    self.spawn_dht_lookup(&dht);
                    last_dht = Instant::now();
                }
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("BT 任务已取消".into()),
                // 新 peer 入池立即重连；500ms 仅作 announce/超时的兜底
                _ = self.peer_kick.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
    }

    /// 后台发起一轮 announce（不阻塞下载/元数据循环）。
    /// 返回 false 表示上一轮还没结束，本次跳过。
    fn spawn_announce(self: &Arc<Self>, event: Option<&str>) -> bool {
        if self.announce_busy.swap(true, Ordering::Relaxed) {
            return false;
        }
        // 「下次连接」的计时基准：以**真正发起**这一轮的时刻算（而不是
        // tracker 应答时刻），否则倒计时要等网络回来才开始。
        self.last_announce_at_ms.store(epoch_ms(), Ordering::Relaxed);
        let engine = self.clone();
        let event = event.map(str::to_string);
        tokio::spawn(async move {
            if let Some(r) = engine.announce_all(event.as_deref()).await {
                engine.add_peers(r.peers, PeerSource::Tracker).await;
            }
            engine.announce_busy.store(false, Ordering::Relaxed);
        });
        true
    }

    /// 并发 announce 全部 tracker（HTTP + UDP），聚合所有成功响应的 peers。
    ///
    /// 对 `stopped`/`completed` 事件，只需首个成功响应（避免重复状态报告）；
    /// `started` 与周期性 announce（None）则聚合全部 tracker 的 peers ——
    /// 冷启动首轮必须尽量拿全 peer 池，只取第一个 tracker 会显著缩小候选集。
    ///
    /// 所有 tracker 请求并发发送，总体超时 15 秒，避免串行等待不可用的 tracker 阻塞主循环。
    /// 继续接收并处理已脱离主聚合流程的后台 tracker 结果（补充节点与状态统计）。
    async fn drain_tracker_results(
        self: Arc<Self>,
        mut join_set: tokio::task::JoinSet<
            Result<(String, AnnounceResponse), (String, String)>,
        >,
    ) {
        while let Some(task_result) = join_set.join_next().await {
            match task_result {
                Ok(Ok((url, r))) => {
                    if r.failure.is_none() {
                        self.record_tracker_success(&url, &r);
                    } else {
                        tracing::warn!(reason = %r.failure.clone().unwrap_or_default(), "tracker 拒绝");
                        self.record_tracker_failure(&url, r.failure);
                    }
                }
                Ok(Err((url, e))) => {
                    tracing::warn!(url, error = %e, "tracker announce 失败");
                    self.record_tracker_failure(&url, Some(e));
                }
                Err(join_err) => {
                    tracing::warn!(error = %join_err, "tracker announce 任务异常");
                }
            }
        }
    }

    async fn announce_all(self: &Arc<Self>, event: Option<&str>) -> Option<AnnounceResponse> {
        let done = self.done_bytes.load(Ordering::Relaxed);
        let left = self
            .total_bytes
            .load(Ordering::Relaxed)
            .saturating_sub(done);
        let info_hash = InfoHash::from_bytes(&self.info_hash);
        // 仅 stopped/completed 需要"首个成功即返回"；started/周期 announce 聚合全部
        let first_only = matches!(event, Some("stopped") | Some("completed"));
        let mut all_peers: Vec<SocketAddr> = Vec::new();
        let mut best_interval: u64 = 0;
        let mut best_min_interval: u64 = 0;
        let mut any_success = false;

        // 并发 HTTP tracker announce：静态配置 + 运行时动态注入（合并去重）
        let http_urls: Vec<String> = {
            let dyn_list = self.dynamic_announces.lock().unwrap();
            Self::merged_announce_urls(&self.config.announce_urls, &dyn_list.http)
        };

        // 并发 announce 全部 tracker（HTTP + UDP 同一 JoinSet，总超时 15 秒）。
        // UDP 原先串行（每个最长 ~10s），多 tracker 时冷启动被逐个阻塞。
        let mut join_set: tokio::task::JoinSet<
            Result<(String, AnnounceResponse), (String, String)>,
        > = tokio::task::JoinSet::new();

        for url in &http_urls {
            let url = url.clone();
            let client = self.client.clone();
            let peer_id = self.peer_id;
            let port = self.actual_listen_port.load(Ordering::Relaxed);
            let numwant = self.config.numwant;
            let event_owned = event.map(|s| s.to_string());
            // 引擎统计了 uploaded_bytes 却上报 0 —— 私有 tracker 的
            // 分享率恒为 0 可能被判作弊封号
            let uploaded_now = self.uploaded_bytes.load(Ordering::Relaxed);
            // IPv6 附加 announce 放到后台：tracker 只把 IPv6 peer 回给 IPv6
            // 来源（BEP 7），这路能补到公网 IPv6 seeder；但它经常比 IPv4 慢
            // 得多（DNS + 客户端构建），不能拖着 IPv4 结果一起等。
            if !first_only && has_global_ipv6_route() {
                let engine = self.clone();
                let url6 = url.clone();
                let info_hash6 = info_hash;
                let peer_id6 = peer_id;
                let event6 = event.map(|s| s.to_string());
                tokio::spawn(async move {
                    let req = AnnounceRequest {
                        info_hash: &info_hash6,
                        peer_id: &peer_id6,
                        port,
                        uploaded: uploaded_now,
                        downloaded: done,
                        left,
                        event: event6.as_deref(),
                        numwant,
                    };
                    match announce_via_ipv6(&url6, &req).await {
                        Ok(r6) if r6.failure.is_none() => {
                            engine.record_tracker_success(&url6, &r6);
                            if !r6.peers.is_empty() {
                                engine.add_peers(r6.peers, PeerSource::Tracker).await;
                            }
                        }
                        Ok(_) => {}
                        Err(e) => tracing::debug!(url = %url6, error = %e, "IPv6 附加 announce 失败"),
                    }
                });
            }
            let engine = self.clone();
            join_set.spawn(async move {
                let req = AnnounceRequest {
                    info_hash: &info_hash,
                    peer_id: &peer_id,
                    port,
                    uploaded: uploaded_now,
                    downloaded: done,
                    left,
                    event: event_owned.as_deref(),
                    numwant,
                };
                match announce(&client, &url, &req).await {
                    Ok(resp) => {
                        // 每拿到一个 tracker 的 peer 就先入池并唤醒拨号，
                        // 不等其余慢 tracker 聚合完成（冷启动关键）。
                        if !first_only && !resp.peers.is_empty() {
                            engine.add_peers(resp.peers.clone(), PeerSource::Tracker).await;
                        }
                        Ok((url, resp))
                    }
                    Err(e) => Err((url, e)),
                }
            });
        }

        // UDP tracker（§7.7：5s 重发 / 10s 超时；与 HTTP 并行）：
        // 静态配置 + 运行时动态注入
        let udp_urls: Vec<String> = {
            let dyn_list = self.dynamic_announces.lock().unwrap();
            Self::merged_announce_urls(&self.config.udp_announce_urls, &dyn_list.udp)
        };
        for url in &udp_urls {
            let url = url.clone();
            let peer_id = self.peer_id;
            let port = self.actual_listen_port.load(Ordering::Relaxed);
            let numwant = self.config.numwant;
            let uploaded_now = self.uploaded_bytes.load(Ordering::Relaxed);
            let udp_event = match event {
                Some("started") => xfer_discovery::udp_tracker::UdpEvent::Started,
                Some("completed") => xfer_discovery::udp_tracker::UdpEvent::Completed,
                Some("stopped") => xfer_discovery::udp_tracker::UdpEvent::Stopped,
                _ => xfer_discovery::udp_tracker::UdpEvent::None,
            };
            let engine = self.clone();
            join_set.spawn(async move {
                let Some(addr) = resolve_udp_tracker_url(&url).await else {
                    return Err((url, "URL 无法解析（缺端口或域名解析失败）".into()));
                };
                let mut tracker = UdpTracker::new()
                    .await
                    .map_err(|e| (url.clone(), format!("初始化失败: {e}")))?;
                let req = xfer_discovery::udp_tracker::UdpAnnounceRequest {
                    info_hash,
                    peer_id,
                    port,
                    uploaded: uploaded_now,
                    downloaded: done,
                    left,
                    event: udp_event,
                    numwant,
                };
                match tracker.announce(addr, &req).await {
                    Ok(r) => {
                        if !first_only && !r.peers.is_empty() {
                            engine.add_peers(r.peers.clone(), PeerSource::Tracker).await;
                        }
                        Ok((
                            url,
                            AnnounceResponse {
                                interval: r.interval as u64,
                                min_interval: None,
                                peers: r.peers,
                                failure: None,
                                complete: Some(r.seeders as u64),
                                incomplete: Some(r.leechers as u64),
                            },
                        ))
                    }
                    Err(e) => Err((url, format!("announce 失败: {e}"))),
                }
            });
        }

        // 并发等待所有 tracker：stopped/completed 首个成功即返回；
        // started/周期 announce 聚合，但 started 用 3s 短窗口——冷启动不能被
        // 某个慢 tracker 拖住（慢 tracker 12s 响应会让冷启动整体卡 12s）。
        let overall_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let started_agg = matches!(event, Some("started"));
        let agg_deadline = if started_agg {
            Some(tokio::time::Instant::now() + Duration::from_secs(3))
        } else {
            None
        };
        loop {
            // 聚合模式下每轮重新取 min(整体截止, 聚合窗口)；首轮窗口到期即收尾
            let deadline = match (agg_deadline, overall_deadline) {
                (Some(agg), overall) => {
                    if tokio::time::Instant::now() >= agg && any_success {
                        // 首轮 3s 窗口已过且有成功响应 → 带已收集 peers 返回。
                        // 其余仍在途的 tracker 不能随 JoinSet drop 被取消：慢
                        // tracker 往往响应里节点最多，取消它们等于白等冷启动。
                        // 转入后台继续收尾（任务内部已在返回前 add_peers）。
                        let engine = self.clone();
                        tokio::spawn(async move {
                            engine.drain_tracker_results(join_set).await;
                        });
                        break;
                    }
                    agg.min(overall)
                }
                (None, overall) => overall,
            };
            match tokio::time::timeout_at(deadline, join_set.join_next()).await {
                Ok(Some(task_result)) => match task_result {
                    Ok(Ok((url, r))) => {
                        if r.failure.is_none() {
                            tracing::debug!(
                                peers = r.peers.len(),
                                interval = r.interval,
                                "tracker announce 成功"
                            );
                            self.record_tracker_success(&url, &r);
                            // tracker 间隔与 min interval 统一在整轮结束后取
                            // 所有成功 tracker 的最大值再写入：逐个写入会被最后
                            // 到达的响应覆盖，短 interval 的公共 tracker 会让私有
                            // tracker 也被高频打点（有被封风险）。
                            if r.interval > best_interval {
                                best_interval = r.interval;
                            }
                            best_min_interval =
                                best_min_interval.max(r.min_interval.unwrap_or(0));
                            any_success = true;
                            if first_only {
                                self.last_interval
                                    .store(r.interval.max(1), Ordering::Relaxed);
                                self.last_min_interval
                                    .store(r.min_interval.unwrap_or(0), Ordering::Relaxed);
                                return Some(r);
                            }
                            all_peers.extend(r.peers);
                        } else {
                            tracing::warn!(reason = %r.failure.clone().unwrap_or_default(), "tracker 拒绝");
                            self.record_tracker_failure(&url, r.failure.clone());
                        }
                    }
                    Ok(Err((url, e))) => {
                        tracing::warn!(url, error = %e, "tracker announce 失败");
                        self.record_tracker_failure(&url, Some(e));
                    }
                    Err(join_err) => {
                        tracing::warn!(error = %join_err, "tracker announce 任务异常");
                    }
                },
                Ok(None) => break, // JoinSet 已空
                Err(_) => {
                    // 整体超时：不取消剩余 tracker，转后台继续收尾
                    let engine = self.clone();
                    tokio::spawn(async move {
                        engine.drain_tracker_results(join_set).await;
                    });
                    break;
                }
            }
        }

        if any_success {
            self.last_interval
                .store(best_interval.max(1), Ordering::Relaxed);
            self.last_min_interval
                .store(best_min_interval, Ordering::Relaxed);
            // 去重
            all_peers.sort();
            all_peers.dedup();
            Some(AnnounceResponse {
                interval: best_interval.max(1),
                min_interval: (best_min_interval > 0).then_some(best_min_interval),
                peers: all_peers,
                failure: None,
                complete: None,
                incomplete: None,
            })
        } else {
            None
        }
    }

    /// 后台发起一次 DHT get_peers；上一轮未结束时跳过（防查询叠加）。
    fn spawn_dht_lookup(self: &Arc<Self>, dht: &Arc<Dht>) {
        if self.is_private_torrent() {
            return;
        }
        if self.dht_lookup_busy.swap(true, Ordering::Relaxed) {
            return;
        }
        let engine = self.clone();
        let dht = dht.clone();
        tokio::spawn(async move {
            // 单次查询内部已有超时；这里再兜底，避免异常路径把闸门卡死
            let _ = tokio::time::timeout(Duration::from_secs(45), engine.dht_get_peers(&dht)).await;
            engine.dht_lookup_busy.store(false, Ordering::Relaxed);
        });
    }

    /// 通过 DHT get_peers 获取 peer 列表。
    async fn dht_get_peers(&self, dht: &Arc<Dht>) {
        if self.is_private_torrent() {
            return;
        }
        let info_hash = InfoHash::from_bytes(&self.info_hash);
        match dht.get_peers(info_hash).await {
            Ok(result) => {
                if self.is_private_torrent() {
                    return;
                }
                if !result.peers.is_empty() {
                    tracing::info!(peers = result.peers.len(), "DHT get_peers 返回 peer");
                    self.add_peers(result.peers, PeerSource::Dht).await;
                } else {
                    tracing::debug!("DHT get_peers 未找到 peer");
                }
                // **一个 peer 都没找到也要 announce**：冷门种子只有把自己
                // 挂进 info_hash 的 peer 表，别的下载者查这个 hash 时才会
                // 拿到我们的地址。旧实现只在「找到 peer」时才宣告 —— 于是
                // 冷门种子永远互相看不见，两边都在空等。
                let port = self.actual_listen_port.load(Ordering::Relaxed);
                if port != 0 && !result.announce_nodes.is_empty() {
                    let dht_clone = dht.clone();
                    tokio::spawn(async move {
                        let _ = dht_clone
                            .announce_peer(info_hash, port, &result.announce_nodes)
                            .await;
                    });
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, "DHT get_peers 失败");
            }
        }
    }

    /// 记录一次 announce 成功（tracker_stats 表，getTrackers 输出）。
    fn record_tracker_success(&self, url: &str, r: &AnnounceResponse) {
        let now = epoch_ms();
        let next = now + r.interval.max(1) * 1000;
        let mut stats = self.tracker_stats.lock().unwrap();
        match stats.iter_mut().find(|s| s.url == url) {
            Some(s) => {
                s.status = "working";
                if let Some(c) = r.complete {
                    s.seeders = c;
                }
                if let Some(i) = r.incomplete {
                    s.leechers = i;
                }
                s.last_announce_ms = now;
                s.next_announce_ms = next;
                s.error = None;
            }
            None => {
                stats.push(TrackerStat {
                    url: url.to_string(),
                    protocol: TrackerStat::protocol_of(url),
                    status: "working",
                    seeders: r.complete.unwrap_or(0),
                    leechers: r.incomplete.unwrap_or(0),
                    last_announce_ms: now,
                    next_announce_ms: next,
                    error: None,
                });
            }
        }
    }

    /// 记录一次 announce 失败（网络错误或 tracker 拒绝）。
    fn record_tracker_failure(&self, url: &str, error: Option<String>) {
        let now = epoch_ms();
        // 失败后按引擎当前 interval 保守安排重试时刻
        let next = now + self.last_interval.load(Ordering::Relaxed).max(60) * 1000;
        let mut stats = self.tracker_stats.lock().unwrap();
        match stats.iter_mut().find(|s| s.url == url) {
            Some(s) => {
                s.status = "not-working";
                s.last_announce_ms = now;
                s.next_announce_ms = next;
                s.error = error;
            }
            None => {
                stats.push(TrackerStat {
                    url: url.to_string(),
                    protocol: TrackerStat::protocol_of(url),
                    status: "not-working",
                    seeders: 0,
                    leechers: 0,
                    last_announce_ms: now,
                    next_announce_ms: next,
                    error,
                });
            }
        }
    }

    /// 各 tracker 最近一次 announce 状态快照（引擎管理器 getTrackers 合并）。
    pub fn tracker_stats(&self) -> Vec<TrackerStat> {
        let mut stats = self.tracker_stats.lock().unwrap().clone();
        // 「下次连接」按**实际调度**算，而不是各 tracker 自己回的 interval：
        // 所有 tracker 是一起 announce 的，且我们会把 interval 封顶到
        // MAX_ACTIVE_ANNOUNCE_INTERVAL（冷启动更是 3~5s）。直接用 1800s
        // 算出来的倒计时会一直停在半小时、永远走不到 0。
        let started = self.last_announce_at_ms.load(Ordering::Relaxed);
        if started > 0 {
            let next = started + self.effective_announce_interval() * 1000;
            for s in stats.iter_mut() {
                s.next_announce_ms = next;
            }
        }
        stats
    }

    /// 已完成握手且仍存活的 peer 数。
    ///
    /// peers 表同时容纳拨号中/等待超时的条目（没有 peer_id），它们随时可能
    /// 消失。发现节奏若按表长判断，几十个连不上的死地址会让引擎误以为
    /// 「已经有足够多节点」，把 tracker/DHT 补节点间隔拖到 120s 甚至 5 分钟，
    /// 新节点进不来、速度自然上不去。这里只数真正握手成功且未被注销的连接。
    fn active_peer_count(&self) -> usize {
        self.peers
            .read()
            .unwrap()
            .values()
            .filter(|c| {
                if c.kill.is_cancelled() {
                    return false;
                }
                c.state.lock().unwrap().peer_id.is_some()
            })
            .count()
    }

    /// 当前实际使用的 announce 间隔（秒）。
    ///
    /// 主循环的触发条件与 tracker 面板的「下次连接」必须共用这一份算法：
    /// 两处各写一份的话，界面倒计时会和真实调度各说各话。
    fn effective_announce_interval(&self) -> u64 {
        announce_interval_secs(
            self.active_peer_count(),
            self.cold_start_at.elapsed() < COLD_START_WINDOW,
            self.last_interval.load(Ordering::Relaxed),
            self.last_min_interval.load(Ordering::Relaxed),
        )
    }

    /// 异步派发的 stopped/completed announce（run 结束后尽力通知）。
    fn announce_all_sync(&self, event: Option<&'static str>) {
        let client = self.client.clone();
        let peer_id = self.peer_id;
        let info_hash = InfoHash::from_bytes(&self.info_hash);
        let port = self.actual_listen_port.load(Ordering::Relaxed);
        let done = self.done_bytes.load(Ordering::Relaxed);
        let total = self.total_bytes.load(Ordering::Relaxed);
        // 分享率统计必须包含上传量
        let uploaded = self.uploaded_bytes.load(Ordering::Relaxed);
        let urls: Vec<String> = {
            let dyn_list = self.dynamic_announces.lock().unwrap();
            Self::merged_announce_urls(&self.config.announce_urls, &dyn_list.http)
        };
        // 原先只拼 HTTP 列表，UDP tracker 收不到 stopped/completed
        // ——部分 tracker 记 incomplete 不释放。与 announce_all 相同的分流逻辑。
        let udp_urls: Vec<String> = {
            let dyn_list = self.dynamic_announces.lock().unwrap();
            Self::merged_announce_urls(&self.config.udp_announce_urls, &dyn_list.udp)
        };
        let udp_event = match event {
            Some("started") => xfer_discovery::udp_tracker::UdpEvent::Started,
            Some("completed") => xfer_discovery::udp_tracker::UdpEvent::Completed,
            Some("stopped") => xfer_discovery::udp_tracker::UdpEvent::Stopped,
            _ => xfer_discovery::udp_tracker::UdpEvent::None,
        };
        tokio::spawn(async move {
            for url in urls {
                let req = AnnounceRequest {
                    info_hash: &info_hash,
                    peer_id: &peer_id,
                    port,
                    uploaded,
                    downloaded: done,
                    left: total.saturating_sub(done),
                    event,
                    numwant: 0,
                };
                let _ = announce(&client, &url, &req).await;
            }
            // UDP tracker（fire-and-forget，尽力通知）
            for url in udp_urls {
                let Some(addr) = resolve_udp_tracker_url(&url).await else {
                    continue;
                };
                let Ok(mut tracker) = UdpTracker::new().await else {
                    continue;
                };
                let req = xfer_discovery::udp_tracker::UdpAnnounceRequest {
                    info_hash,
                    peer_id,
                    port,
                    uploaded,
                    downloaded: done,
                    left: total.saturating_sub(done),
                    event: udp_event,
                    numwant: 0,
                };
                let _ = tracker.announce(addr, &req).await;
            }
        });
    }

    /// 去重加入待连接 peers。
    ///
    /// 过滤回环地址、本端监听端口和不可路由地址——tracker/DHT/PEX 会把
    /// 本端自己的地址回传给 announce（自连），自连 peer 拥有本端自己的
    /// 空 have 位图，永远无法贡献数据却占用连接槽，还会被调度器当成
    /// "慢节点"引发误判换血。
    /// 待连接候选池的上限：连接中的 peers 也占资源，pending 只作为候选
    /// 缓冲区，给足多来源候选空间（tracker + DHT + PEX + LSD 可能同时
    /// 涌来上百个地址，旧上限 max_peers*2 在冷启动时很容易被一批死地址
    /// 占满，后续真正有速度的新节点被直接丢弃）。
    fn pending_pool_limit(&self) -> usize {
        self.config.max_peers.saturating_mul(4).max(64)
    }

    /// 是否为明确指向自身的本地监听地址。
    ///
    /// 旧实现用「端口 == 本端监听端口」一刀切过滤，会把所有恰好使用
    /// 同一端口的远端 peer（真实 swarm 中 6881/51413 等默认端口撞端口
    /// 非常常见）全部误杀，直接掐断节点发现。回环 IP + 同端口必定是
    /// 本机自己的监听器（同机无法二次绑定），可以安全过滤；其他主机
    /// 的同端口地址是正常 peer，必须保留。公网/局域网自连回声由握手
    /// 后 `peer_id == our_id` 检查兜底断开。
    fn is_own_loopback_listener(&self, addr: &SocketAddr) -> bool {
        let port = self.actual_listen_port.load(Ordering::Relaxed);
        port != 0 && addr.port() == port && addr.ip().is_loopback()
    }

    async fn add_peers(&self, addrs: Vec<SocketAddr>, source: PeerSource) {
        let mut fresh: Vec<SocketAddr> = Vec::new();
        // 失败计数快照：用于满池时淘汰高失败次数的死地址，给新地址腾位。
        // 快照在 pending 锁外获取，避免与其他路径形成锁顺序反转。
        let fails_snapshot: HashMap<SocketAddr, u32> = {
            let fails = self.dial_failures.lock().unwrap();
            fails.iter().map(|(a, n)| (*a, *n)).collect()
        };
        {
            let limit = self.pending_pool_limit();
            let mut pending = self.pending.lock().unwrap();
            for a in addrs {
                // v4-mapped（`::ffff:a.b.c.d`）统一还原为 IPv4：部分 tracker /
                // PEX 实现用映射形式传 IPv4 地址，不还原就会与 v4 字面量形成
                // 两条对端记录，并且在无 IPv6 路由的环境里拨号必然失败。
                let a = canonical_peer_addr(a);
                // 过滤不可路由地址与 0 端口（部分 tracker 会返回，永远连不通）。
                // 回环地址保留：本机可能有 seed（本地测试/同机部署），
                // 本机同端口监听器由 is_own_loopback_listener 排除。
                if is_unroutable(&a) || a.port() == 0 {
                    continue;
                }
                if self.is_own_loopback_listener(&a) {
                    continue;
                }
                if pending.contains_key(&a) || self.peers.read().unwrap().contains_key(&a) {
                    continue;
                }
                if pending.len() >= limit {
                    // 满池：优先淘汰已经多次拨号失败的 pending 死地址，
                    // 旧实现直接 break 丢弃新的 tracker/PEX/DHT 候选。
                    let victim = pending
                        .iter()
                        .filter_map(|(pa, _)| {
                            let n = fails_snapshot.get(pa).copied().unwrap_or(0);
                            (n > 0).then_some((*pa, n))
                        })
                        .max_by_key(|(pa, n)| (*n, *pa))
                        .map(|(pa, _)| pa);
                    match victim {
                        Some(victim) => {
                            pending.remove(&victim);
                        }
                        None => break,
                    }
                }
                pending.insert(a, source);
                fresh.push(a);
            }
        }
        // 重新发现 = 新的重试预算（清零失败计数；注意 dial_failures 与
        // pending 不嵌套持锁，与 retry_later 的加锁顺序一致避免 AB-BA）
        if !fresh.is_empty() {
            let mut fails = self.dial_failures.lock().unwrap();
            for a in fresh {
                fails.remove(&a);
            }
            // 新节点入池：立即唤醒主循环/元数据等待，马上拨号（不等 1s tick）
            self.peer_kick.notify_one();
        }
    }

    /// 从 pending 取出最多 `need` 个候选，优先从未失败过/失败次数少的
    /// 地址（旧实现按 HashMap 任意顺序 take，死地址可能排在新鲜节点
    /// 前面占满本轮拨号名额，表现为「tracker 刚返回一堆 peer 却一直
    /// 连不上/速度上不去」）。封禁与反吸血地址在取之前清除。
    fn take_pending_candidates(&self, need: usize) -> Vec<(SocketAddr, PeerSource)> {
        if need == 0 {
            return Vec::new();
        }
        let fails_snapshot: HashMap<SocketAddr, u32> = {
            let fails = self.dial_failures.lock().unwrap();
            fails.iter().map(|(a, n)| (*a, *n)).collect()
        };
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|a, _| !self.is_banned(&a.ip()) && !self.is_antileech_blocked(&a.ip()));
        let mut candidates: Vec<(SocketAddr, PeerSource, u32)> = pending
            .iter()
            .filter(|(a, _)| !is_unroutable(a) && a.port() != 0)
            .map(|(a, s)| (*a, *s, fails_snapshot.get(a).copied().unwrap_or(0)))
            .collect();
        candidates.sort_by_key(|(a, _, fails)| (*fails, *a));
        let taken: Vec<(SocketAddr, PeerSource)> = candidates
            .into_iter()
            .take(need)
            .map(|(a, s, _)| (a, s))
            .collect();
        for (a, _) in &taken {
            pending.remove(a);
        }
        taken
    }

    /// 建立新连接直至达到 max_peers（§7.8：30s 连接超时）。
    /// 建立新连接直到达到连接上限。
    async fn connect_pending(self: &Arc<Self>) {
        self.connect_pending_limited(usize::MAX).await
    }

    /// 建立新连接，本轮最多连 `limit` 条（智能调度按决策值限流）。
    async fn connect_pending_limited(self: &Arc<Self>, limit: usize) {
        // 连接上限：启用智能调度时取调度器目标（不超过预分配连接数），
        // 否则直接用预分配连接数（旧行为：连满为止）。
        let base_cap = if self.config.adaptive {
            self.scheduler
                .lock()
                .unwrap()
                .target()
                .min(self.config.max_peers)
        } else {
            self.config.max_peers
        };
        // 冷启动窗口内多拨 3 倍候选，尽快筛出快节点；窗口结束后回到正常上限。
        // 候选池本身有 max_peers*2 的上限，不会无限膨胀。
        let cold = self.cold_start_at.elapsed() < COLD_START_WINDOW;
        let cap = if cold {
            self.config
                .max_peers
                .saturating_mul(COLD_START_BURST)
                .max(base_cap)
        } else {
            base_cap
        };
        let limit = if cold { usize::MAX } else { limit };
        let mut new_peers: Vec<(SocketAddr, Arc<PeerCell>)> = Vec::new();
        {
            let connected = self.peers.read().unwrap().len();
            let need = cap.saturating_sub(connected).min(limit);
            if need == 0 {
                return;
            }
            let taken = self.take_pending_candidates(need);
            for (a, source) in taken {
                // 期间可能已被入站连接/其他路径登记为活跃 peer：不覆盖旧会话
                if let Some(cell) = self.try_register_peer(a, source) {
                    new_peers.push((a, cell));
                }
            }
        }
        for (addr, cell) in new_peers {
            let e2 = self.clone();
            let e3 = self.clone();
            tokio::spawn(async move {
                let outcome = e2.dial_and_run(addr, cell.clone()).await;
                e3.unregister_peer(&addr, cell.clone());
                // 失败地址回填 pending 重试（引擎主动淘汰不重试）
                if matches!(outcome, DialOutcome::Failed) && !cell.kill.is_cancelled() {
                    e3.retry_later(addr, cell.source);
                }
            });
        }
    }

    /// 尝试为对端创建共享状态；若该地址已有未终止的活跃会话则返回 `None`。
    ///
    /// 拨号期间同一地址可能已有入站连接登记：旧实现直接覆盖 `peers` 表中的
    /// 旧 cell，旧会话结束后 `unregister_peer` 因 `Arc::ptr_eq` 不匹配而无法
    /// 删除新登记，且同时跑两条会话共享片分配/管道，造成重复连接与泄漏。
    fn try_register_peer(&self, addr: SocketAddr, source: PeerSource) -> Option<Arc<PeerCell>> {
        let cell = self.new_peer_cell(addr, source);
        let mut peers = self.peers.write().unwrap();
        if let Some(cur) = peers.get(&addr) {
            if !cur.kill.is_cancelled() {
                return None;
            }
        }
        peers.insert(addr, cell.clone());
        Some(cell)
    }

    /// 为对端创建共享状态（单测/无并发场景便捷入口）。
    fn register_peer(&self, addr: SocketAddr, source: PeerSource) -> Arc<PeerCell> {
        self.try_register_peer(addr, source).unwrap_or_else(|| {
            self.peers
                .read()
                .unwrap()
                .get(&addr)
                .cloned()
                .expect("register_peer 失败且无已有 peer")
        })
    }

    /// 构建一条新的 peer 共享状态（不写入 peers 表）。
    fn new_peer_cell(&self, addr: SocketAddr, source: PeerSource) -> Arc<PeerCell> {
        let now = Instant::now();
        // 无元数据阶段（磁力）piece_count 为 0，元数据就绪后按需重建
        let piece_count = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.piece_count())
            .unwrap_or(0);
        let cell = Arc::new(PeerCell {
            addr,
            state: Mutex::new(PeerState {
                peer_id: None,
                have: PieceMap::new(piece_count),
                pending_bitfield: None,
                pending_haves: Vec::new(),
                pending_have_all: false,
                choked: true,
                we_interested: false,
                last_activity: now,
                is_seed: false,
                encrypted: false,
                connected_at: now,
                recent_speed: 0,
                we_choked: true,
                peer_interested: false,
                fast_extension: false,
                extended_messaging: false,
                dht_enabled: false,
                ut_pex_id: 0,
                our_ut_pex_id: 0,
                ut_metadata_id: 0,
                our_ut_metadata_id: UT_METADATA_EXT_ID,
                ut_holepunch_id: 0,
                our_ut_holepunch_id: UT_HOLEPUNCH_EXT_ID,
            ut_weft_id: 0,
            our_ut_weft_id: UT_WEFT_EXT_ID,
            peer_weft_caps: 0,
                allowed_fast_set: HashSet::new(),
                am_allowed_fast_set: HashSet::new(),
                last_data_transfer: now,
                choke_unchoke_count: 0,
                keepalive_count: 0,
                flooding_check_at: now,
                last_keepalive: now,
                last_unchoke: now,
                choking_required: true,
                opt_unchoking: false,
                client_version: None,
            }),
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
            prev_downloaded: Mutex::new(0),
            disp_prev_down: AtomicU64::new(0),
            disp_prev_up: AtomicU64::new(0),
            disp_prev_ms: AtomicU64::new(0),
            // `pipeline = 0` 才表示自适应：不能从 16 个块开始，否则高 RTT
            // 链路在窗口反馈到来前就被 256KiB 的初始在途量卡住。显式配置
            // 则保持用户指定的固定窗口，并钳制到协议安全范围内。
            pipeline: Mutex::new(if self.config.pipeline == 0 {
                PIPELINE_INITIAL
            } else {
                self.config.pipeline.clamp(PIPELINE_MIN, PIPELINE_MAX)
            }),
            last_block_at: Mutex::new(now),
            source,
            transport: Mutex::new(TransportKind::Tcp),
            have_out_queue: Mutex::new(Vec::new()),
            ext_out_queue: Mutex::new(Vec::new()),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            out_kick: tokio::sync::Notify::new(),
            kill: CancellationToken::new(),
        });
        cell
    }

    fn unregister_peer(&self, addr: &SocketAddr, cell: Arc<PeerCell>) {
        // 停机信号先行：淘汰/剪除必须真正终止会话——选片不查 peers 表，
        // 只除名不断开的"淘汰"会继续下载，连接只增不减，换血全部空转。
        cell.kill.cancel();
        // 释放占用的片
        self.release_all_pieces(&cell);
        // 只移除属于本次会话的登记项：同地址可能已注册新会话
        // （重连/入站并发），按地址盲删会把新登记误删。
        let was_present = {
            let mut peers = self.peers.write().unwrap();
            match peers.get(addr) {
                Some(cur) if Arc::ptr_eq(cur, &cell) => peers.remove(addr).is_some(),
                _ => false,
            }
        };
        if was_present {
            // W3 连接级信用：断开即清理该 peer 的余额与未提交 pending。
            self.weft_credit.lock().unwrap().on_peer_disconnect(*addr);
            let st = cell.state.lock().unwrap();
            tracing::info!(
                peer = %addr,
                peer_id = ?st.peer_id,
                choked = st.choked,
                interested = st.we_interested,
                downloaded = cell.downloaded.load(Ordering::Relaxed),
                "peer 已断开注册"
            );
        }
        // 保留断开前的最后快照（getPeers 的 disconnected 分组，参考 C++ 版语义）
        let st = cell.state.lock().unwrap();
        let (tcp_fails, utp_fails, udp_fails) = fail_stats_of(&self.dial_fail_stats, &cell.addr);
        let info = PeerInfo {
            addr: cell.addr.to_string(),
            peer_id: st
                .peer_id
                .map(|p| String::from_utf8_lossy(&p.0).to_string()),
            client: peer_client_desc(&st),
            choked: st.choked,
            interested: st.we_interested,
            seed: st.is_seed,
            downloaded: cell.downloaded.load(Ordering::Relaxed),
            encrypted: st.encrypted,
            connected: false,
            source: cell.source,
            uploaded: cell.uploaded.load(Ordering::Relaxed),
            protocol: cell.transport.lock().unwrap().as_str().to_string(),
            connected_secs: st.connected_at.elapsed().as_secs(),
            progress: peer_progress(&st),
            bitfield: peer_bitfield_hex(&st),
            down_speed: 0,
            up_speed: 0,
            tcp_fails,
            utp_fails,
            udp_fails,
            attempting: false,
                    in_flight: 0,
            pipeline: 0,
};
        drop(st);
        let mut dc = self.disconnected_peers.lock().unwrap();
        if let Some(pos) = dc.iter().position(|p| p.addr == info.addr) {
            dc[pos] = info;
        } else {
            dc.push(info);
            while dc.len() > MAX_DISCONNECTED_PEERS {
                dc.remove(0);
            }
        }
    }

    /// 清理长时间无活动 peer（§7.8：缩短为 60s）。
    fn prune_dead_peers(&self) {
        let dead: Vec<(SocketAddr, Arc<PeerCell>)> = self
            .peers
            .read()
            .unwrap()
            .iter()
            .filter(|(_, c)| c.state.lock().unwrap().last_activity.elapsed() > PEER_IDLE_TIMEOUT)
            .map(|(a, c)| (*a, c.clone()))
            .collect();
        for (addr, cell) in dead {
            self.unregister_peer(&addr, cell);
        }
    }

    /// 采样所有 peer 的下载速率（用于慢速节点淘汰）。
    fn sample_peer_speeds(&self) {
        let peers = self.peers.read().unwrap();
        for c in peers.values() {
            let downloaded = c.downloaded.load(Ordering::Relaxed);
            let mut prev = c.prev_downloaded.lock().unwrap();
            let delta = downloaded.saturating_sub(*prev);
            *prev = downloaded;
            // 10 秒采样窗口（原 5s 波动太大：BT 突发式传输在 5s 窗口内
            // 可能恰好赶上空闲间隙 → recent_speed=0 → 调度器误判为死节点）
            let instant = delta / 10;
            let mut st = c.state.lock().unwrap();
            // 指数平滑（0.6×历史 + 0.4×本轮）：对端 choking 每 10s 轮换，
            // 单个窗口可能正好落在空档里，瞬时 0 速率会让调度把正常
            // 节点当死节点淘汰、并触发目标连接数收缩。首个样本直接采用，
            // 保证刚起速的 peer 不会被平滑拖慢识别。
            st.recent_speed = if st.recent_speed == 0 {
                instant
            } else {
                st.recent_speed
                    .saturating_mul(3)
                    .saturating_add(instant.saturating_mul(2))
                    / 5
            };
        }
    }

    /// BT 智能调度一轮：按吞吐边际收益决定扩张 / 换血 / 维持。
    ///
    /// 与 HTTP 的自适应调度同思路：加连接还能换来吞吐增长就扩张，
    /// 停滞则停止扩张并淘汰慢节点换血，始终不超过预分配连接数。
    async fn run_peer_schedule(self: &Arc<Self>) {
        let samples: Vec<PeerSample> = {
            let peers = self.peers.read().unwrap();
            peers
                .values()
                .map(|c| {
                    let st = c.state.lock().unwrap();
                    PeerSample {
                        addr: c.addr,
                        speed: st.recent_speed,
                        connected_for: st.connected_at.elapsed(),
                    }
                })
                .collect()
        };
        let pending = self.pending.lock().unwrap().len();
        let action = self.scheduler.lock().unwrap().evaluate(&samples, pending);
        match action {
            ScheduleAction::Expand(n) => {
                if n > 0 {
                    tracing::debug!(n, target = %self.scheduler.lock().unwrap().target(), "智能调度：扩张连接");
                    self.connect_pending_limited(n).await;
                }
            }
            ScheduleAction::Replace(victims) => {
                for addr in &victims {
                    let cell = self.peers.read().unwrap().get(addr).cloned();
                    if let Some(cell) = cell {
                        tracing::info!(peer = %addr, "智能调度：淘汰慢节点换血");
                        self.unregister_peer(addr, cell);
                    }
                }
                // 腾出的槽位立即用候选补上
                self.connect_pending_limited(victims.len()).await;
            }
            ScheduleAction::Hold => {}
        }
    }

    /// 慢速节点淘汰：当有空闲连接槽时，淘汰速率低于阈值的 peer。
    fn evict_slow_peers(&self) {
        let peers = self.peers.read().unwrap();
        let mut candidates: Vec<(SocketAddr, Arc<PeerCell>, u64, Instant)> = peers
            .values()
            .map(|c| {
                let st = c.state.lock().unwrap();
                (c.addr, c.clone(), st.recent_speed, st.connected_at)
            })
            .collect();
        drop(peers);

        // 按速率升序排序
        candidates.sort_by_key(|(_, _, speed, _)| *speed);

        // 只有当有空闲连接槽可被新 peer 填补时才淘汰
        let active = self.peers.read().unwrap().len();
        let pending = self.pending.lock().unwrap().len();
        if active == 0 || pending == 0 {
            return;
        }

        // 淘汰底部 10% 的慢速 peer（至少留一个）。
        // 先按"真正可淘汰"（过了宽限期且确实低于阈值）过滤再截取名额：
        // 旧实现先 take(evict_count) 再在循环里跳过新连接，若最低的 10%
        // 恰好都是刚连上的 peer，后面同样慢的老 peer 一个也不会被换掉。
        let evict_count = (active / 10).max(1).min(candidates.len().saturating_sub(1));
        let now = Instant::now();
        let mut evicted = 0usize;
        for (addr, cell, speed, connected_at) in candidates.iter() {
            if evicted >= evict_count {
                break;
            }
            // 新连接给 40s 宽限期（与调度器 grace_period 一致）：
            // 真实网络下 peer 从连接到首个块到达需要 20-40s
            if now.duration_since(*connected_at) < Duration::from_secs(40) {
                continue;
            }
            if *speed < SLOW_PEER_THRESHOLD {
                tracing::info!(
                    peer = %addr,
                    speed_bytes = speed,
                    "淘汰慢速节点"
                );
                self.unregister_peer(addr, cell.clone());
                evicted += 1;
            }
        }
    }

    pub fn is_done(&self) -> bool {
        self.all_wanted_done()
    }

    /// 是否处于做种阶段（下载完成、seed 模式运行中）。
    pub fn is_seeding(&self) -> bool {
        self.seeding.load(Ordering::Relaxed)
    }

    fn finish(&self) {
        self.finished.store(true, Ordering::Relaxed);
        {
            let mut guard = self.store.lock().unwrap();
            if let Some(store) = guard.as_mut() {
                store.flush_all().ok();
            }
        }
        // 下载完成后控制文件即失效：删除（aria2 .aria2 语义）。
        // 但做种模式保留完整位图：暂停做种再继续时可直接恢复，
        // 不必启动后重跑一遍全文件校验（否则进度先归零再爬回 100%）。
        if !self.config.seed_mode {
            self.remove_resume_ctrl();
        }
        self.announce_all_sync(Some("completed"));
        tracing::info!("BT 下载完成");
    }

    pub fn progress(&self) -> TorrentProgress {
        TorrentProgress {
            done: self.done_bytes.load(Ordering::Relaxed),
            total: self.total_bytes.load(Ordering::Relaxed),
        }
    }

    /// 本端已完成片位图（wire 语义：每片 1 bit，字节内高位在前）。
    /// 元数据未就绪（磁力解析阶段）返回 None。供 RPC 分片展示
    /// （aria2 兼容 bitfield 字段）使用。
    pub fn bitfield(&self) -> Option<Vec<u8>> {
        let guard = self.store.lock().unwrap();
        guard.as_ref().map(|s| s.bitfield())
    }

    /// 当前片数（元数据未就绪为 0）。
    pub fn piece_count(&self) -> u32 {
        self.store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.piece_count())
            .unwrap_or(0)
    }

    // ------------------------------------------------------------------
    // IP 封禁
    // ------------------------------------------------------------------

    /// 封禁 IP：`expires` 为过期时刻（None = 永久）。立即断开该 IP 的
    /// 现有连接并清出 pending；此后拨号与入站路径全部拒之门外。
    /// 重复封禁以最后一次为准（可延长/缩短）。
    pub fn ban_ip(&self, ip: IpAddr, expires: Option<Instant>) {
        self.banned.lock().unwrap().insert(ip, expires);
        // 断开该 IP 的现有连接（kill 令牌 → 会话循环退出 → 正常注销）
        let victims: Vec<Arc<PeerCell>> = {
            let peers = self.peers.read().unwrap();
            peers
                .iter()
                .filter(|(a, _)| a.ip() == ip)
                .map(|(_, c)| c.clone())
                .collect()
        };
        let peer_count = victims.len();
        for cell in victims {
            cell.kill.cancel();
        }
        // pending 中同一 IP 的待连地址一并剔除
        self.pending.lock().unwrap().retain(|a, _| a.ip() != ip);
        tracing::info!(
            ip = %ip,
            permanent = expires.is_none(),
            peers = peer_count,
            "IP 已封禁"
        );
    }

    /// 解封 IP。返回是否确有记录被移除。
    pub fn unban_ip(&self, ip: &IpAddr) -> bool {
        let removed = self.banned.lock().unwrap().remove(ip).is_some();
        if removed {
            tracing::info!(ip = %ip, "IP 已解封");
        }
        removed
    }

    /// IP 是否处于封禁状态（惰性清理：过期条目在读路径移除）。
    pub fn is_banned(&self, ip: &IpAddr) -> bool {
        let mut banned = self.banned.lock().unwrap();
        match banned.get(ip).copied() {
            None => false,
            Some(Some(t)) if Instant::now() >= t => {
                banned.remove(ip);
                false
            }
            Some(_) => true,
        }
    }

    /// 当前未过期的封禁名单（管理器侧全量同步名单时对比用）。
    pub fn banned_ips(&self) -> Vec<IpAddr> {
        let now = Instant::now();
        let mut banned = self.banned.lock().unwrap();
        banned.retain(|_, e| e.map(|t| t > now).unwrap_or(true));
        banned.keys().copied().collect()
    }

    // ------------------------------------------------------------------
    // 反吸血（订阅 IP 区间 + 客户端规则）
    // ------------------------------------------------------------------

    /// 整体替换反吸血快照，并断开命中新快照的现有 peer。
    ///
    /// 与 [`Self::ban_ip`] 同一语义：规则一变立即生效，不等对端重连。
    /// 空快照 = 关闭拦截（调用方在总开关关闭时下发空快照）。
    pub fn set_antileech(&self, snapshot: Arc<AntiLeechSnapshot>) {
        {
            let mut guard = self.antileech.write().unwrap();
            *guard = snapshot.clone();
        }
        // 先取下 (地址, cell) 快照再逐个判定：不在持 `peers` 读锁时再去锁
        // `cell.state`——握手/扩展消息路径会单独锁 state，嵌套锁虽然目前
        // 不冲突，但没有必要冒锁序反转的风险。
        let cells: Vec<(SocketAddr, Arc<PeerCell>)> = self
            .peers
            .read()
            .unwrap()
            .iter()
            .map(|(addr, cell)| (*addr, cell.clone()))
            .collect();
        let victims: Vec<Arc<PeerCell>> = cells
            .into_iter()
            .filter(|(addr, cell)| {
                if snapshot.blocks_ip(&addr.ip()) {
                    return true;
                }
                let st = cell.state.lock().unwrap();
                if let Some(pid) = st.peer_id {
                    if snapshot.blocks_peer_id(&pid.0) {
                        return true;
                    }
                }
                st.client_version
                    .as_deref()
                    .map(|v| snapshot.blocks_client_name(v))
                    .unwrap_or(false)
            })
            .map(|(_, cell)| cell)
            .collect();
        let peer_count = victims.len();
        for cell in &victims {
            cell.kill.cancel();
        }
        // pending 中命中的地址一并剔除，避免继续占用连接名额
        self.pending
            .lock()
            .unwrap()
            .retain(|a, _| !snapshot.blocks_ip(&a.ip()));
        tracing::info!(
            ranges = snapshot.ips.len(),
            rules = snapshot.rules.len(),
            peers = peer_count,
            "反吸血规则已更新"
        );
    }

    /// IP 是否命中反吸血订阅列表。
    ///
    /// 2026-12-13：预设 IP 订阅名单**不再参与拦截**——大段 IP 会把正常 peer
    /// 一起拒掉（用户实测开启后 13MB/s 掉到 2MB/s）。反吸血改为运行时按行为
    /// 判定（见 [`TorrentEngine::auto_ban`]），此函数保留只为兼容既有调用点。
    pub fn is_antileech_blocked(&self, _ip: &IpAddr) -> bool {
        false
    }

    /// peer_id 是否命中反吸血客户端规则（默认规则表为空，用户自己加的才生效）。
    fn antileech_blocks_peer_id(&self, peer_id: &[u8]) -> bool {
        self.antileech.read().unwrap().blocks_peer_id(peer_id)
    }

    /// 扩展握手自报的客户端名是否命中规则。
    fn antileech_blocks_client_name(&self, name: &str) -> bool {
        self.antileech.read().unwrap().blocks_client_name(name)
    }

    // ------------------------------------------------------------------
    // 实时反吸血：按行为判定，命中即封（不看任何预设 IP 名单）
    // ------------------------------------------------------------------

    /// 扫描全部 peer 与拨号失败记录，按已开启的维度判定并**立即封禁**。
    ///
    /// 返回这一轮新封禁的 (IP, 原因)。阈值都是**保守值**：宁可少封，
    /// 也不要把正常 peer 一起封掉（封错一个种子会直接掉速）。
    pub fn auto_ban(&self, cfg: AutoBanConfig) -> Vec<(IpAddr, AutoBanReason, Option<Instant>, String)> {
        let now = Instant::now();
        let mut out: Vec<(IpAddr, AutoBanReason, Option<Instant>, String)> = Vec::new();

        // 没有 peer 就没有可判定的对象：冷启动阶段每轮都空跑一遍毫无意义
        if self.peers.read().unwrap().is_empty() {
            return out;
        }

        // 先在锁外收集判定所需的数据，避免持 peers 读锁时再锁 state
        let peers: Vec<PeerSnapshot> = self
            .peers
            .read()
            .unwrap()
            .iter()
            .filter_map(|(addr, cell)| {
                let st = cell.state.lock().unwrap();
                let secs = st.connected_at.elapsed().as_secs();
                // 冷启动阶段（新连上的对端）一条维度都判不了：最短的门槛是 120s，
                // 直接跳过可以省掉整张位图的克隆与后续判定。
                if secs < FLOOD_MIN_SECS {
                    return None;
                }
                Some(PeerSnapshot {
                    ip: addr.ip(),
                    secs,
                    down: cell.downloaded.load(Ordering::Relaxed),
                    up: cell.uploaded.load(Ordering::Relaxed),
                    seed: st.is_seed,
                    peer_interested: st.peer_interested,
                    we_choked: st.we_choked,
                    unchoked_for: st.last_unchoke.elapsed().as_secs(),
                    choke_flips: st.choke_unchoke_count,
                    keepalives: st.keepalive_count,
                    have: st.have.clone(),
                    client: peer_client_desc(&st),
                })
            })
            .collect();

        // 只有已经通过"时间/字节"门槛的候选才去比对位图：`holds_missing` 是
        // O(片数) 的，放在每个 peer 上都跑一遍会把 15s 巡检变成重活（RPC 会被拖慢）。
        let holds_missing = |peer: &PeerSnapshot| -> bool {
            let store = self.store.lock().unwrap();
            let Some(st) = store.as_ref() else {
                return true; // 磁力元数据未就绪：不因此排除
            };
            let ours = st.map();
            (0..st.piece_count()).any(|i| !ours.is_set(i) && peer.have.is_set(i))
        };

        // 做种（已完成）时不能按下载侧判据封人：
        // - `leech` 要"从它下了 16MB 却上传 0"，做种时我们根本不下载，必然误伤；
        // - `dead` 要"双向 0 字节"，做种时对端只取不给同样满足，也会误伤。
        // 只保留 flood / dial 两个与方向无关的维度。
        let seeding = self.is_done();

        for peer in peers {
            if self.is_banned(&peer.ip) {
                continue;
            }
            // ① 只下不上：必须**已经放行上传 ≥120s**（unchoked 且此后没再 choke），
            //    对方也还 interested——否则"上传为 0"只是因为它没被放行、没请求，不是吸血。
            if cfg.leech
                && !seeding
                && !peer.seed
                && peer.peer_interested
                && !peer.we_choked
                && peer.unchoked_for >= LEECH_UNCHOKED_SECS
                && peer.down >= LEECH_MIN_DOWN_BYTES
                && peer.up == 0
                && holds_missing(&peer)
            {
                let until = Some(now + self.ban_ttl(peer.ip, LEECH_BAN_BASE));
                self.ban_ip(peer.ip, until);
                out.push((peer.ip, AutoBanReason::Leech, until, peer.client.clone()));
                continue;
            }
            // ② 僵尸连接：连上很久、双向 0 字节，**且它手里有我们缺的片**。
            //    没有缺失片的对端只是"暂时用不上"，不该封——后面可能还要靠它。
            if cfg.dead
                && !seeding
                && peer.secs >= DEAD_MIN_SECS
                && peer.down == 0
                && peer.up == 0
                && holds_missing(&peer)
            {
                let until = Some(now + self.ban_ttl(peer.ip, DEAD_BAN_BASE));
                self.ban_ip(peer.ip, until);
                out.push((peer.ip, AutoBanReason::Dead, until, peer.client.clone()));
                continue;
            }
            // ③ 消息洪泛：连接满 2 分钟后才判，按"每分钟次数"折算。
            if cfg.flood && peer.secs >= FLOOD_MIN_SECS {
                let per_min = |n: u32| (n as u64) * 60 / peer.secs.max(1);
                if per_min(peer.choke_flips) >= FLOOD_CHOKE_PER_MIN
                    || per_min(peer.keepalives) >= FLOOD_KEEPALIVE_PER_MIN
                {
                    let until = Some(now + self.ban_ttl(peer.ip, FLOOD_BAN_BASE));
                    self.ban_ip(peer.ip, until);
                    out.push((peer.ip, AutoBanReason::Flood, until, peer.client.clone()));
                }
            }
        }

        // ④ 反复拨号失败：门槛 40 次、只短封。NAT 后的 peer 连不上很常见，
        //    但它可能反过来连我们——封久了等于自己关掉一扇门。
        if cfg.dial {
            let fails: Vec<(IpAddr, u32)> = self
                .dial_fail_stats
                .lock()
                .unwrap()
                .iter()
                .map(|(addr, (tcp, utp, _))| (addr.ip(), tcp + utp))
                .collect();
            for (ip, n) in fails {
                if n >= DIAL_MIN_FAILS && !self.is_banned(&ip) {
                    let until = Some(now + self.ban_ttl(ip, DIAL_BAN_BASE));
                    self.ban_ip(ip, until);
                    out.push((ip, AutoBanReason::Dial, until, String::new()));
                }
            }
        }

        for (ip, reason, _, _) in &out {
            tracing::info!(ip = %ip, reason = reason.as_str(), "反吸血：已自动封禁");
        }
        // 诊断用：整轮耗时明显偏高时留一条（它会和 RPC 抢同一批锁）
        let ms = now.elapsed().as_millis();
        if ms >= 200 {
            tracing::warn!(ms, banned = out.len(), "反吸血巡检耗时偏高");
        }
        out
    }

    /// 屡犯递增：同一 IP 每被自动封一次，下次时长翻倍（上限 4 小时）。
    ///
    /// 首封只有 10~20 分钟，误封的代价小；反复吸血的节点几次之后就被按到几小时。
    fn ban_ttl(&self, ip: IpAddr, base: Duration) -> Duration {
        let mut strikes = self.ban_strikes.lock().unwrap();
        let n = strikes.entry(ip).or_insert(0);
        let factor = 1u32 << (*n).min(4);
        *n = n.saturating_add(1);
        base.saturating_mul(factor).min(Duration::from_secs(4 * 60 * 60))
    }

    /// 累计上传字节数（实际发出的 piece 数据）。
    pub fn uploaded(&self) -> u64 {
        self.uploaded_bytes.load(Ordering::Relaxed)
    }

    /// 注入此前运行/上一次会话累计的上传字节基数。
    ///
    /// 暂停恢复或重启续传会新建引擎，内部 `uploaded_bytes` 从 0 开始计数；
    /// 不继承历史累计会导致已上传量和分享率清零重算。
    pub fn add_uploaded_base(&self, base: u64) {
        if base > 0 {
            self.uploaded_bytes.fetch_add(base, Ordering::Relaxed);
        }
    }

    /// Weft W2：经 ut_weft 微块路径接收并验真落盘的块数（诊断/测试）。
    pub fn weft_micro_received(&self) -> u64 {
        self.weft_micro_received.load(Ordering::Relaxed)
    }

    /// Weft W2：经 ut_weft 微块路径发出的块数（诊断/测试）。
    pub fn weft_micro_served(&self) -> u64 {
        self.weft_micro_served.load(Ordering::Relaxed)
    }

    /// 开启/关闭 Weft W3 字节信用微槽（实验特性，默认关闭）。
    ///
    /// 需在连接建立（扩展握手）之前设置：开启后本端扩展握手宣告
    /// `CAP_CREDIT`，仅当对端也宣告 `CAP_CREDIT` 且本端尚未完成下载/处于
    /// 做种模式时，才会对 ut_weft `mg` 请求执行信用/微槽门控。
    pub fn set_weft_credit_enabled(&self, enabled: bool) {
        self.weft_credit_enabled.store(enabled, Ordering::Relaxed);
    }

    /// 当前是否开启 Weft W3 信用账本。
    pub fn weft_credit_enabled(&self) -> bool {
        self.weft_credit_enabled.load(Ordering::Relaxed)
    }

    /// W3：某对端在本端账本里的可花费信用余额（字节；诊断/测试）。
    pub fn weft_credit_balance(&self, peer: SocketAddr) -> u64 {
        self.weft_credit.lock().unwrap().credit_of(peer)
    }

    /// W3：因无信用/starter/公平槽被拒绝的微块请求数（诊断/测试）。
    pub fn weft_credit_denied(&self) -> u64 {
        self.weft_credit_denied.load(Ordering::Relaxed)
    }

    /// 本轮运行累计接收字节数（实际收到的 piece 块，字节级实时）。
    pub fn received_total(&self) -> u64 {
        self.received_bytes.load(Ordering::Relaxed)
    }

    /// 实际监听端口（0 = 监听器尚未就绪）。
    pub fn listen_port(&self) -> u16 {
        self.actual_listen_port.load(Ordering::Relaxed)
    }

    /// 运行时调整上传/下载限速（bytes/s，0 = 不限制）。
    /// 全局选项变更时由 Manager 下发，立即生效，无需重启任务。
    pub fn set_rate_limits(&self, download: u64, upload: u64) {
        self.dl_limit.store(download, Ordering::Relaxed);
        self.ul_limit.store(upload, Ordering::Relaxed);
        self.rate_limiter.lock().unwrap().set_rate(download);
        self.upload_limiter.lock().unwrap().set_rate(upload);
    }

    /// 运行时调整做种时长（秒，0 = 不限时）。
    /// 全局选项 `bt-seed-time` 变更时由 Manager 下发：正在做种的任务
    /// 以新时长重新计时，下载中的任务完成进入做种时按新时长计时。
    pub fn set_seed_duration(&self, secs: u64) {
        self.seed_duration_secs.store(secs, Ordering::Relaxed);
    }

    /// 当前做种时长（秒，0 = 不限时）。
    pub fn seed_duration(&self) -> u64 {
        self.seed_duration_secs.load(Ordering::Relaxed)
    }

    /// 当前加密模式（无锁读，拨号/握手热路径用）。
    pub fn encryption(&self) -> EncryptionMode {
        EncryptionMode::from_code(self.encryption_mode.load(Ordering::Relaxed))
    }

    /// 当前传输协议模式。
    pub fn bt_protocol(&self) -> BtProtocol {
        BtProtocol::from_code(self.bt_protocol_mode.load(Ordering::Relaxed))
    }

    /// 运行时热切换加密/协议模式（None 项保持不变）。
    ///
    /// 新值对后续拨号与新建连接立即生效；已建立的连接不受影响。
    pub fn set_bt_modes(
        &self,
        encryption: Option<EncryptionMode>,
        protocol: Option<BtProtocol>,
    ) -> Result<(), String> {
        if let Some(p) = protocol {
            self.bt_protocol_mode.store(p.code(), Ordering::Relaxed);
        }
        if let Some(e) = encryption {
            self.encryption_mode.store(e.code(), Ordering::Relaxed);
        }
        Ok(())
    }

    /// 运行时注入 announce URL（订阅源刷新 / 用户热添加）：
    /// 按 scheme 分流（`udp://` → UDP 列表，`ws://`/`wss://` 暂不支持，
    /// 其余 → HTTP 列表），与静态配置列表去重。下一轮 announce 立即
    /// 生效，无需暂停/恢复重建引擎。
    pub fn add_announce_urls(&self, urls: &[String]) {
        let mut dyn_list = self.dynamic_announces.lock().unwrap();
        for url in urls {
            let url = url.trim();
            if url.is_empty() {
                continue;
            }
            if url.starts_with("udp://") {
                if !dyn_list.udp.iter().any(|u| u == url)
                    && !self.config.udp_announce_urls.iter().any(|u| u == url)
                {
                    dyn_list.udp.push(url.to_string());
                }
            } else if url.starts_with("ws://") || url.starts_with("wss://") {
                // WebSocket tracker 暂不支持（与静态列表过滤一致）
            } else if !dyn_list.http.iter().any(|u| u == url)
                && !self.config.announce_urls.iter().any(|u| u == url)
            {
                dyn_list.http.push(url.to_string());
            }
        }
    }

    /// 对端列表（getPeers 用）：当前在线 + 本会话已断开的最后快照。
    pub fn peers_info(&self) -> Vec<PeerInfo> {
        // store 片数先取（避免在 peers 读锁内再锁 store 的顺序耦合）
        let store_pieces = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.piece_count())
            .unwrap_or(0);
        // 拨号失败展示统计（tcp, utp）——只读锁，随函数结束释放
        let fail_stats = self.dial_fail_stats.lock().unwrap();
        let mut out: Vec<PeerInfo> = self
            .peers
            .read()
            .unwrap()
            .values()
            .map(|c| {
                let st = c.state.lock().unwrap();
                let progress = peer_progress(&st);
                let bitfield = peer_bitfield_hex_with(&st, store_pieces);
                // 拨号失败历史（展示统计）
                let (tcp_fails, utp_fails, udp_fails) =
                    fail_stats.get(&c.addr).copied().unwrap_or((0, 0, 0));
                // RPC 展示速率：1Hz 采样折算（B/s）。peers_info 每 1s 被
                // 进度上报调用一次，正好充当采样节拍；调度器用的 10s 窗口
                // recent_speed 更新太慢，不适合直接展示。
                let now_ms = unix_millis();
                let prev_ms = c.disp_prev_ms.swap(now_ms, Ordering::Relaxed);
                let down_now = c.downloaded.load(Ordering::Relaxed);
                let up_now = c.uploaded.load(Ordering::Relaxed);
                let prev_down = c.disp_prev_down.swap(down_now, Ordering::Relaxed);
                let prev_up = c.disp_prev_up.swap(up_now, Ordering::Relaxed);
                let (down_speed, up_speed) = if prev_ms > 0 && now_ms > prev_ms {
                    let dt = now_ms - prev_ms;
                    (
                        down_now.saturating_sub(prev_down) * 1000 / dt,
                        up_now.saturating_sub(prev_up) * 1000 / dt,
                    )
                } else {
                    (0, 0)
                };
                PeerInfo {
                    addr: c.addr.to_string(),
                    peer_id: st
                        .peer_id
                        .map(|p| String::from_utf8_lossy(&p.0).to_string()),
                    client: peer_client_desc(&st),
                    choked: st.choked,
                    interested: st.we_interested,
                    seed: st.is_seed,
                    downloaded: c.downloaded.load(Ordering::Relaxed),
                    encrypted: st.encrypted,
                    connected: true,
                    source: c.source,
                    uploaded: c.uploaded.load(Ordering::Relaxed),
                    protocol: c.transport.lock().unwrap().as_str().to_string(),
                    connected_secs: st.connected_at.elapsed().as_secs(),
                    progress,
                    bitfield,
                    in_flight: c.in_flight.load(Ordering::Relaxed),
                    pipeline: *c.pipeline.lock().unwrap(),
                    down_speed,
                    up_speed,
                    tcp_fails,
                    utp_fails,
                    udp_fails,
                    attempting: false,
                }
            })
            .collect();
        let dc = self.disconnected_peers.lock().unwrap();
        for info in dc.iter() {
            if !out.iter().any(|p| p.addr == info.addr) {
                out.push(info.clone());
            }
        }
        drop(dc);
        drop(fail_stats);
        // 尝试中：pending 队列里尚未建立会话的地址（attempting 分组）
        let pending = self.pending.lock().unwrap();
        for (addr, source) in pending.iter() {
            if out.iter().any(|p| p.addr == addr.to_string()) {
                continue;
            }
            let (tcp_fails, utp_fails, udp_fails) = fail_stats_of(&self.dial_fail_stats, addr);
            out.push(PeerInfo {
                addr: addr.to_string(),
                peer_id: None,
                client: String::new(),
                choked: false,
                interested: false,
                seed: false,
                downloaded: 0,
                encrypted: false,
                connected: false,
                source: *source,
                uploaded: 0,
                protocol: String::new(),
                connected_secs: 0,
                progress: None,
                bitfield: String::new(),
                in_flight: 0,
                pipeline: 0,
                down_speed: 0,
                up_speed: 0,
                tcp_fails,
                utp_fails,
                udp_fails,
                attempting: true,
            });
        }
        out
    }

    pub fn info_hash(&self) -> InfoHash {
        InfoHash::from_bytes(&self.info_hash)
    }

    /// 当前元数据（磁力模式在 ut_metadata 获取完成前为 None）。
    pub fn meta(&self) -> Option<TorrentMeta> {
        self.meta.read().unwrap().clone()
    }

    /// 重新统计 done_bytes（启动/续传后/文件选择变更）。
    /// 有文件选择时只统计所选文件一侧的字节（总量同口径收缩）。
    fn refresh_done_bytes(&self) {
        // 先取选择再取 store：apply_selection 是「selected_files → store」
        // 的加锁顺序，此处反向嵌套会与之形成 ABBA 死锁
        let selected = self.selected_files.lock().unwrap().clone();
        let guard = self.store.lock().unwrap();
        let Some(store) = guard.as_ref() else {
            return;
        };
        let wanted = self.wanted.lock().unwrap().clone();
        let n = done_bytes_of(store, wanted.as_ref(), selected.as_deref());
        self.done_bytes.store(n, Ordering::Relaxed);
    }


    // ------------------------------------------------------------------
    // seed 模式
    // ------------------------------------------------------------------

    /// seed 模式：下载完成后继续做种。
    async fn run_seed_mode(self: &Arc<Self>, cancel: &CancellationToken) -> Result<(), String> {
        tracing::info!("进入 seed 模式");

        // 保存完整位图：暂停做种后再开始时 TorrentEngine::new 直接 restore_resume，
        // 不再重跑全文件哈希校验（校验期间 done=0 会让进度条先归零，也拖慢重连）。
        if let Some(store) = self.store.lock().unwrap().as_mut() {
            store.flush_all().ok();
        }
        self.save_resume(true);

        // seed 时长（秒，0 = 不限时）每 tick 从原子镜像读取：
        // `bt-seed-time` 全局选项热更新立即生效（含正在做种的任务）。
        let started_at = Instant::now();
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        // 进入做种后立即取一轮 peer：finish() 的 completed announce 数值为
        // numwant=0，不带候选节点。否则恢复做种后要等 tracker 常规间隔
        // （可达数十分钟）才会重新发现节点，表现为「开始后不连接任何节点」。
        let mut last_announce = Instant::now();
        self.spawn_announce(None);
        let mut last_dht = Instant::now();
        if let Some(dht) = self.dht.lock().unwrap().clone() {
            self.spawn_dht_lookup(&dht);
        }

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // 与下载阶段同一收尾纪律：停后台 → flush 缓存 → 写控制文件，
                    // 最后通知 tracker stopped。控制文件保留完整位图，恢复时
                    // 不再重校验，进度条也不会掉落。
                    self.stop_background();
                    if let Some(store) = self.store.lock().unwrap().as_mut() {
                        store.flush_all().ok();
                    }
                    self.save_resume(true);
                    self.announce_all_sync(Some("stopped"));
                    return Err("seed 模式已取消".into());
                }
                _ = self.peer_kick.notified() => {
                    // tracker / DHT / PEX 发现新节点：立即拨号，不等整秒 tick
                    self.connect_pending_seed().await;
                }
                _ = tick.tick() => {
                    // 定期 announce 保持在线并持续发现新节点（复用下载阶段的
                    // 间隔计算，不再被 tracker 返回的长 interval 卡住）
                    let interval = self.effective_announce_interval();
                    if last_announce.elapsed() >= Duration::from_secs(interval) {
                        if self.spawn_announce(None) {
                            last_announce = Instant::now();
                        }
                    }
                    // 做种期间继续 DHT get_peers：只靠 DHT 的种子也能连到新节点
                    if let Some(dht) = self.dht.lock().unwrap().clone() {
                        if last_dht.elapsed() >= Duration::from_secs(60) {
                            self.spawn_dht_lookup(&dht);
                            last_dht = Instant::now();
                        }
                    }
                    // 接受新连接（被动连接由 spawn_listener 处理）
                    // 主动连接待连接队列中的 peer
                    self.connect_pending_seed().await;
                    self.prune_dead_peers();
                    // 检查分享率上限：上传字节 / 数据总量 达标即正常退出
                    // 做种（任务由管理器转完成）；0 = 不限
                    if self.config.seed_ratio > 0.0 {
                        let total = self.total_bytes.load(Ordering::Relaxed);
                        let uploaded = self.uploaded_bytes.load(Ordering::Relaxed);
                        if total > 0 && uploaded as f64 >= total as f64 * self.config.seed_ratio {
                            tracing::info!(
                                uploaded,
                                total,
                                ratio = self.config.seed_ratio,
                                "做种分享率达标，正常退出做种"
                            );
                            self.remove_resume_ctrl();
                            self.announce_all_sync(Some("stopped"));
                            return Ok(());
                        }
                    }
                    // 检查 seed 超时：到时正常退出（stopped announce 由
                    // 调用方 stop_background 前后的收尾路径处理）；
                    // 时长每 tick 读镜像，bt-seed-time 热更新立即生效
                    let seed_secs = self.seed_duration_secs.load(Ordering::Relaxed);
                    if seed_secs > 0 && started_at.elapsed() >= Duration::from_secs(seed_secs) {
                        tracing::info!(
                            secs = seed_secs,
                            "seed 时长已到，正常退出做种"
                        );
                        self.remove_resume_ctrl();
                        self.announce_all_sync(Some("stopped"));
                        return Ok(());
                    }
                }
            }
        }
    }

    /// seed 模式下主动连接 peer（作为 seeder 主动提供数据）。
    async fn connect_pending_seed(self: &Arc<Self>) {
        // 只在有空闲槽时连接
        let connected = self.peers.read().unwrap().len();
        if connected >= self.config.max_peers {
            return;
        }
        let need = self.config.max_peers - connected;
        let mut new_peers: Vec<(SocketAddr, Arc<PeerCell>)> = Vec::new();
        {
            let taken = self.take_pending_candidates(need);
            for (a, source) in taken {
                // 期间可能已被入站连接/其他路径登记为活跃 peer：不覆盖旧会话
                if let Some(cell) = self.try_register_peer(a, source) {
                    new_peers.push((a, cell));
                }
            }
        }
        for (addr, cell) in new_peers {
            let e2 = self.clone();
            let e3 = self.clone();
            tokio::spawn(async move {
                let outcome = e2.dial_and_run(addr, cell.clone()).await;
                e3.unregister_peer(&addr, cell.clone());
                // 失败地址回填 pending 重试（引擎主动淘汰不重试）
                if matches!(outcome, DialOutcome::Failed) && !cell.kill.is_cancelled() {
                    e3.retry_later(addr, cell.source);
                }
            });
        }
    }

    // ------------------------------------------------------------------
    // peer 会话
    // ------------------------------------------------------------------

    /// 按协议模式拨号并运行会话：uTP 优先（握手等待 [`UTP_DIAL_TIMEOUT`]），
    /// 失败/超时回退 TCP；`TcpOnly` 直连 TCP，`UtpOnly` 仅 uTP。
    /// 内联 await `run_peer`，调用方在返回后再 `unregister_peer`。
    ///
    /// 返回 [`DialOutcome`]：调用方据此决定是否把地址回填 pending 重试
    /// （uTP 会话夭折/拨号失败后原先要等下一轮 announce/PEX——
    /// interval 可能 30 分钟——才有重试机会）。
    async fn dial_and_run(self: &Arc<Self>, addr: SocketAddr, cell: Arc<PeerCell>) -> DialOutcome {
        let proto = self.bt_protocol();
        // 磁力冷启动：元数据未就绪时优先 TCP —— uTP 探测（最多 2s）对
        // metadata 交换无增益，反而让每个不支持 uTP 的对端白等一轮；
        // metadata 就绪后再走 uTP 优先（出站拨号路径无锁读原子量）。
        let prefer_tcp_cold_start = !self.has_metadata();
        // uTP 优先
        if proto.allows_utp() && !prefer_tcp_cold_start {
            let handle_opt = self.utp.lock().unwrap().clone();
            if let Some(handle) = handle_opt {
                match handle.connect_established(addr, UTP_DIAL_TIMEOUT).await {
                    Ok(stream) => {
                        if !self.shutdown.is_cancelled() {
                            if let Err(err) =
                                self.clone().run_peer(addr, stream, true, Some(cell)).await
                            {
                                tracing::debug!(peer = %addr, error = %err, "uTP 出站连接结束");
                                // 会话错误中断（非停机）→ 可重试；调用方会再
                                // 过滤 kill（引擎主动淘汰）的情况
                                return DialOutcome::Failed;
                            }
                            self.dial_failures.lock().unwrap().remove(&addr);
                            return DialOutcome::Done;
                        }
                        return DialOutcome::Done;
                    }
                    Err(err) => {
                        tracing::debug!(peer = %addr, error = %err, "uTP 拨号失败，回退 TCP");
                        self.note_dial_fail(addr, false);
                    }
                }
            }
        }
        // TCP 回退（或仅 TCP）
        if proto.allows_tcp() {
            match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    configure_tcp_low_latency(&stream);
                    if !self.shutdown.is_cancelled() {
                        if let Err(err) = self.clone().run_peer(addr, stream, true, Some(cell)).await {
                            tracing::debug!(peer = %addr, error = %err, "TCP 出站连接结束");
                            return DialOutcome::Failed;
                        }
                        self.dial_failures.lock().unwrap().remove(&addr);
                        return DialOutcome::Done;
                    }
                    return DialOutcome::Done;
                }
                Ok(Err(err)) => {
                    tracing::debug!(peer = %addr, error = %err, "TCP 拨号失败");
                    self.note_dial_fail(addr, true);
                }
                Err(_) => {
                    tracing::debug!(peer = %addr, "TCP 拨号超时({:?})", CONNECT_TIMEOUT);
                    self.note_dial_fail(addr, true);
                }
            }
        }
        DialOutcome::Failed
    }

    /// 会话失败后的地址回填——计入失败次数并塞回 pending，
    /// 给地址有限次数的重试机会（超过即放弃，等 tracker/PEX 重新发现，
    /// 重新发现会清零计数）。引擎停机或主动淘汰（kill）不回填。
    /// 记录一次拨号失败（展示统计，会话期累计；连接成功不清零——
    /// 用户可以看到"这个 peer 连了几次才连上"的完整历史）。
    fn note_dial_fail(&self, addr: SocketAddr, is_tcp: bool) {
        let mut stats = self.dial_fail_stats.lock().unwrap();
        cap_per_addr_map(&mut stats);
        let e = stats.entry(addr).or_insert((0, 0, 0));
        if is_tcp {
            e.0 += 1;
        } else {
            e.1 += 1;
        }
    }

    /// 记录一次 UDP 打洞失败（展示统计第三分量）。
    fn note_udp_punch_fail(&self, addr: SocketAddr) {
        let mut stats = self.dial_fail_stats.lock().unwrap();
        cap_per_addr_map(&mut stats);
        stats.entry(addr).or_insert((0, 0, 0)).2 += 1;
    }

    // ------------------------------------------------------------------
    // ut_holepunch：UDP 打洞（NAT 穿透，libtorrent 事实标准）
    // ------------------------------------------------------------------

    /// 处理对端发来的 ut_holepunch 消息（libtorrent 标准扩展）。
    ///
    /// 三种消息的落地动作：
    /// - **Rendezvous**：本端被请求作中介——向发起方与目标各发一条
    ///   connect（各含对方的 endpoint），无法执行时回 failed（地址字段回显）。
    /// - **Connect**：要求本端对指定 endpoint 发起 uTP 连接（SYN 兼作
    ///   打洞探测包，多次重传即周期性穿透尝试）。
    /// - **Failed**：记录原因（1=NoSuchPeer 2=NotConnected 3=NoSupport 4=NoSelf）。
    ///
    /// 语义与 libtorrent `bt_peer_connection::on_holepunch` 一致：
    /// 先解析目标连接，再决定回 failed 还是双向 connect；未在扩展握手中
    /// 广告 ut_holepunch 的对端发来的消息直接忽略（libtorrent 同款防线）。
    fn handle_holepunch_message(self: &Arc<Self>, payload: &[u8], cell: &Arc<PeerCell>) {
        // 对端未广告 ut_holepunch → 不接收（避免与不支持的对端无意义互动）
        if cell.state.lock().unwrap().ut_holepunch_id == 0 {
            tracing::debug!(peer = %cell.addr, "对端未广告 ut_holepunch，忽略其消息");
            return;
        }
        match parse_holepunch_msg(payload) {
            HolepunchMsg::Rendezvous { ip, port } => {
                let target = SocketAddr::new(ip, port);
                let requester = cell.addr;
                // 中介收到的目标地址端口来自发起方的 announce/PEX 视角，
                // 与本端观察到的连接源端口可能不同：先精确匹配，再同 IP 回退。
                let Some(relay_cell) = self.find_connected_peer(&target) else {
                    // 封禁 IP 同样视为不存在（不会向封禁对端转发任何消息）
                    self.queue_holepunch_to(
                        &requester,
                        &HolepunchMsg::Failed {
                            ip,
                            port,
                            err_code: HP_ERR_NOT_CONNECTED,
                        },
                    );
                    return;
                };
                // 目标即发起方自身连接 → NoSelf
                if relay_cell.addr == requester {
                    self.queue_holepunch_to(
                        &requester,
                        &HolepunchMsg::Failed {
                            ip,
                            port,
                            err_code: HP_ERR_NO_SELF,
                        },
                    );
                    return;
                }
                // 目标连接存在但不支持 ut_holepunch → 无法转告 → NoSupport
                if relay_cell.state.lock().unwrap().ut_holepunch_id == 0 {
                    self.queue_holepunch_to(
                        &requester,
                        &HolepunchMsg::Failed {
                            ip,
                            port,
                            err_code: HP_ERR_NO_SUPPORT,
                        },
                    );
                    return;
                }
                // 与 libtorrent 相同的双向 connect：
                // 发起方 → 对 rp 里的目标地址打洞；目标 → 对发起方的
                // endpoint（本端观察到的外部地址）打洞。
                self.queue_holepunch_to(
                    &requester,
                    &HolepunchMsg::Connect {
                        ip: target.ip(),
                        port: target.port(),
                    },
                );
                self.queue_holepunch_to(
                    &relay_cell.addr,
                    &HolepunchMsg::Connect {
                        ip: requester.ip(),
                        port: requester.port(),
                    },
                );
            }
            HolepunchMsg::Connect { ip, port } => {
                // 收到 connect：对指定 endpoint 发起 uTP 连接（打洞）。
                let target = SocketAddr::new(ip, port);
                self.spawn_holepunch(target);
            }
            HolepunchMsg::Failed {
                ip,
                port,
                err_code,
            } => {
                tracing::debug!(
                    peer = %cell.addr,
                    target = %SocketAddr::new(ip, port),
                    err_code,
                    "对端拒绝 UDP 打洞（1=NoSuchPeer 2=NotConnected 3=NoSupport 4=NoSelf）"
                );
            }
            HolepunchMsg::Invalid => {
                tracing::debug!(peer = %cell.addr, "无法解析的 ut_holepunch 消息");
            }
        }
    }

    /// 查找与目标 endpoint 的既有连接：先精确匹配（libtorrent `find_peer`
    /// 语义），再按同 IP 回退——中介视角的连接源端口常与发起方 announce
    /// 的端口不一致（NAT），按 IP 匹配可显著提高中介成功率。
    fn find_connected_peer(&self, target: &SocketAddr) -> Option<Arc<PeerCell>> {
        let peers = self.peers.read().unwrap();
        if let Some(c) = peers.get(target) {
            return Some(c.clone());
        }
        peers
            .values()
            .find(|c| c.addr.ip() == target.ip())
            .cloned()
    }

    /// 请求已连接且支持 ut_holepunch 的 peer 作中介，向 target 发起
    /// 标准打洞介绍（libtorrent 语义：A→C rp(B) → C→A connect(B) +
    /// C→B connect(A)）。libtorrent 询问 PEX 介绍人；本端无介绍人
    /// 记录，询问任意支持该扩展的已连接 peer（不超过 [`HOLEPUNCH_RELAYS_PER_ROUND`]）。
    fn request_holepunch_rendezvous(self: &Arc<Self>, target: &SocketAddr) {
        // 每目标会话期最多 MAX_HOLEPUNCH_RENDEZVOUS 轮，防止反复失败刷屏
        let round = {
            let mut m = self.holepunch_rp_sent.lock().unwrap();
            cap_per_addr_map(&mut m);
            let n = m.entry(*target).or_insert(0);
            *n += 1;
            *n
        };
        if round > MAX_HOLEPUNCH_RENDEZVOUS {
            return;
        }
        let relays: Vec<SocketAddr> = {
            let peers = self.peers.read().unwrap();
            peers
                .values()
                .filter(|c| {
                    c.addr != *target && c.state.lock().unwrap().ut_holepunch_id != 0
                })
                .take(HOLEPUNCH_RELAYS_PER_ROUND)
                .map(|c| c.addr)
                .collect()
        };
        for relay in relays {
            let sent = self.queue_holepunch_to(
                &relay,
                &HolepunchMsg::Rendezvous {
                    ip: target.ip(),
                    port: target.port(),
                },
            );
            tracing::debug!(
                relay = %relay,
                target = %target,
                sent,
                "请求 ut_holepunch 中介（rendezvous）"
            );
        }
    }

    /// 向指定 peer 投递一条 ut_holepunch 消息（跨会话，由对端自己的
    /// 消息循环尽快发出）。对端未协商该扩展时静默失败。
    fn queue_holepunch_to(&self, target: &SocketAddr, msg: &HolepunchMsg) -> bool {
        let cell = {
            let peers = self.peers.read().unwrap();
            match peers.get(target) {
                Some(c) => c.clone(),
                None => return false,
            }
        };
        // 用**对端广告的** ext_id 发送（BEP 10 语义：各用各的编号）
        let ext_id = cell.state.lock().unwrap().ut_holepunch_id;
        if ext_id == 0 {
            return false;
        }
        cell.ext_out_queue
            .lock()
            .unwrap()
            .push((ext_id, build_holepunch_msg(msg)));
        true
    }

    /// 对目标地址发起一次 UDP 打洞（后台任务，立即返回）。
    ///
    /// 同一地址同时只允许一个在途打洞；每地址最多 [`MAX_HOLEPUNCH_ATTEMPTS`]
    /// 次。判定失败时计入展示统计（`udpFails`），失败原因不阻断其它 peer。
    fn spawn_holepunch(self: &Arc<Self>, target: SocketAddr) {
        // 已连接 / 已封禁 / 引擎停机 → 无需打洞
        if self.peers.read().unwrap().contains_key(&target) {
            return;
        }
        if self.is_banned(&target.ip()) || self.is_antileech_blocked(&target.ip()) {
            return;
        }
        if self.shutdown.is_cancelled() {
            return;
        }
        if !self.holepunch_inflight.lock().unwrap().insert(target) {
            return;
        }
        {
            let mut attempts = self.holepunch_attempts.lock().unwrap();
            cap_per_addr_map(&mut attempts);
            let n = attempts.entry(target).or_insert(0);
            *n += 1;
            if *n > MAX_HOLEPUNCH_ATTEMPTS {
                drop(attempts);
                self.holepunch_inflight.lock().unwrap().remove(&target);
                tracing::debug!(peer = %target, "打洞尝试次数已达上限，放弃");
                return;
            }
        }
        let me = self.clone();
        tokio::spawn(async move {
            let ok = me.clone().holepunch_attempt(target).await;
            me.holepunch_inflight.lock().unwrap().remove(&target);
            if ok {
                me.holepunch_successes.fetch_add(1, Ordering::Relaxed);
                tracing::info!(peer = %target, "UDP 打洞成功（uTP 握手完成）");
            } else {
                me.note_udp_punch_fail(target);
                tracing::debug!(peer = %target, "UDP 打洞失败");
            }
        });
    }

    /// 打洞主体：反复发起 uTP 连接，直到成功或超时。
    ///
    /// uTP SYN 自身就是探测包：每次尝试让本端 NAT 为「uTP 端口 ↔ 目标」
    /// 建立映射，SYN 重传提供周期性穿透；对端同时也在打洞时，任一侧
    /// SYN 穿透即握手完成。无需额外的裸 UDP 报文。
    async fn holepunch_attempt(self: Arc<Self>, target: SocketAddr) -> bool {
        let Some(handle) = self.utp.lock().unwrap().clone() else {
            return false;
        };
        let deadline = Instant::now() + HOLEPUNCH_TIMEOUT;
        loop {
            if self.shutdown.is_cancelled() || Instant::now() >= deadline {
                return false;
            }
            if let Ok(stream) = handle.connect_established(target, HOLEPUNCH_UTP_TIMEOUT).await {
                return self.adopt_holepunched(target, stream);
            }
            if Instant::now() + HOLEPUNCH_RETRY_INTERVAL >= deadline {
                return false;
            }
            tokio::select! {
                _ = self.shutdown.cancelled() => return false,
                _ = tokio::time::sleep(HOLEPUNCH_RETRY_INTERVAL) => {}
            }
        }
    }

    /// 打洞成功后的接线：注册为 Holepunch 来源的 peer 并跑常规 BT 会话。
    fn adopt_holepunched(self: &Arc<Self>, target: SocketAddr, stream: UtpStream) -> bool {
        if self.shutdown.is_cancelled() {
            return false;
        }
        let me = self.clone();
        tokio::spawn(async move {
            // 走 run_peer 的自注册/自注销路径（source 由 Holepunch 标记）：旧实现
            // 先 register 一个 cell，却给 run_peer 传 None 让它再注册覆盖，
            // 两个 cell 交替注销导致泄漏/误取消。
            let result = me.clone().run_peer(target, stream, true, None).await;
            if let Err(e) = result {
                tracing::debug!(peer = %target, error = %e, "打洞建立的会话结束");
            }
        });
        true
    }

    fn retry_later(self: &Arc<Self>, addr: SocketAddr, source: PeerSource) {
        if self.shutdown.is_cancelled() {
            return;
        }
        let attempts = {
            let mut fails = self.dial_failures.lock().unwrap();
            cap_per_addr_map(&mut fails);
            let e = fails.entry(addr).or_insert(0);
            *e += 1;
            *e
        };
        if attempts > MAX_DIAL_RETRIES {
            tracing::debug!(peer = %addr, attempts, "连续失败放弃重试，等待重新发现");
            // 打洞兜底：TCP/uTP 直连都失败，且配置允许 uTP 时：
            // 1) 直接对目标发起 uTP 打洞（对端同时也在打洞时直接成功）；
            // 2) 请求已连接且支持 ut_holepunch 的 peer 作中介（libtorrent
            //    标准语义，可穿透双 NAT：C→A connect(B) + C→B connect(A)）。
            if self.bt_protocol().allows_utp() && self.utp.lock().unwrap().is_some() {
                self.spawn_holepunch(addr);
                self.request_holepunch_rendezvous(&addr);
            }
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if pending.len() < self.pending_pool_limit()
            && !pending.contains_key(&addr)
            && !self.peers.read().unwrap().contains_key(&addr)
        {
            pending.insert(addr, source);
        }
    }

    /// 运行一个 peer 会话（主动或被动）。
    ///
    /// 收尾纪律：
    /// - 主动连接：调用方先 `register_peer` 并在返回后负责 `unregister_peer`；
    /// - 被动连接：本方法在此注册，会话结束（含握手早退）后**必须**注销，
    ///   否则死 peer 残留 peers 表 + 占用的片留在全局 assigned 集合，
    ///   其他 peer 拿不到这些片，最长停滞 PEER_IDLE_TIMEOUT。
    async fn run_peer<S>(
        self: Arc<Self>,
        addr: SocketAddr,
        stream: S,
        we_initiate: bool,
        existing_cell: Option<Arc<PeerCell>>,
    ) -> Result<(), String>
    where
        S: IntoPeerStream
            + tokio::io::AsyncReadExt
            + tokio::io::AsyncWriteExt
            + Unpin
            + Send
            + 'static,
    {
        // 封禁名单过滤（出站拨号与 TCP/uTP 入站的统一关卡）：
        // 主动连接在此拒连，被动连接直接丢弃流（socket 随 drop 关闭）。
        // 反吸血订阅名单与临时封禁同一关卡、分开判定（见 `antileech` 字段说明）。
        if self.is_banned(&addr.ip()) {
            tracing::debug!(peer = %addr, "拒绝来自封禁 IP 的连接");
            return Err("IP 已封禁".into());
        }
        if self.is_antileech_blocked(&addr.ip()) {
            tracing::debug!(peer = %addr, "拒绝来自反吸血名单 IP 的连接");
            return Err("IP 在反吸血订阅名单中".into());
        }
        match existing_cell {
            // 主动连接：cell 由调用方持有，收尾也由调用方执行
            Some(cell) => {
                self.run_peer_inner(addr, stream, we_initiate, cell)
                    .await
            }
            // 被动连接：自注册 + 会话结束后自注销（与出站路径对称的收尾）
            None => {
                let Some(cell) = self.try_register_peer(addr, PeerSource::Incoming) else {
                    return Err("同地址已有活跃连接，忽略重复会话".into());
                };
                let result = self
                    .clone()
                    .run_peer_inner(addr, stream, we_initiate, cell.clone())
                    .await;
                self.unregister_peer(&addr, cell);
                result
            }
        }
    }

    /// M6：MSE 加密流完整集成 — 握手成功后后续所有 I/O 走 EncryptedStream。
    ///
    /// `cell`：会话登记项（主动连接由调用方注册，被动连接由 [`Self::run_peer`] 注册）。
    async fn run_peer_inner<S>(
        self: Arc<Self>,
        addr: SocketAddr,
        stream: S,
        we_initiate: bool,
        cell: Arc<PeerCell>,
    ) -> Result<(), String>
    where
        S: IntoPeerStream
            + tokio::io::AsyncReadExt
            + tokio::io::AsyncWriteExt
            + Unpin
            + Send
            + 'static,
    {
        *cell.transport.lock().unwrap() = S::TRANSPORT;
        let info_hash = InfoHash::from_bytes(&self.info_hash);
        let our_id = self.peer_id;

        // MSE/PE 加密握手（如果启用）：真实标准线格式，可与任意主流客户端互通。
        // PeerReader 提前创建：明文回退时需把已识别字节回填读缓冲。
        let mut reader = PeerReader::new();
        // 加密模式运行时可热切换：握手时刻读原子量
        let enc_mode = self.encryption();
        let (mut peer_stream, peer_hs_opt, encrypted) = if enc_mode == EncryptionMode::PlaintextOnly
        {
            (S::into_plain(stream), None, false)
        } else {
            let outcome = match timeout(
                MSE_TIMEOUT,
                self.mse_handshake(stream, &info_hash, we_initiate, enc_mode),
            )
            .await
            {
                Ok(res) => res,
                Err(_) => Err("MSE 握手超时".to_string()),
            };
            match outcome {
                Ok(crate::mse::PeOutcome::Encrypted {
                    stream: enc_stream,
                    peer_ia,
                }) => {
                    cell.state.lock().unwrap().encrypted = true;
                    tracing::debug!(peer = %addr, "MSE 加密连接已建立");
                    // 从 peer_ia 解析 BT 握手
                    let peer_hs = if peer_ia.len() >= 68 {
                        Some(
                            crate::message::decode_handshake(&peer_ia)
                                .map_err(|e| format!("MSE 捎带 BT 握手解析失败: {e}"))?,
                        )
                    } else {
                        None
                    };
                    (S::into_encrypted(enc_stream), peer_hs, true)
                }
                Ok(crate::mse::PeOutcome::Plaintext {
                    stream,
                    pending,
                    peer_ia,
                }) => {
                    if peer_ia.len() >= 68 {
                        // 加密握手后协商为明文流：BT 握手已经过 IA 互换
                        let peer_hs = Some(
                            crate::message::decode_handshake(&peer_ia)
                                .map_err(|e| format!("MSE 明文流 BT 握手解析失败: {e}"))?,
                        );
                        // 握手扫描越界读入的对端早期数据必须回注，否则丢包
                        if !pending.is_empty() {
                            reader.preload(pending);
                        }
                        (S::into_plain(stream), peer_hs, false)
                    } else {
                        // 被动方识别到明文 BT 握手：回填已读字节，走标准握手路径
                        reader.preload(pending);
                        (S::into_plain(stream), None, false)
                    }
                }
                Err(e) => {
                    if we_initiate && enc_mode == EncryptionMode::PreferEncryption {
                        // 对端可能不支持加密：重连一次走明文（libtorrent pe_enabled 语义）；
                        // 强制加密模式不重连，直接失败
                        tracing::debug!(peer = %addr, error = %e, "MSE 协商失败，尝试明文重连");
                        match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
                            Ok(Ok(s)) => {
                                configure_tcp_low_latency(&s);
                                (PeerStream::Plain(s), None, false)
                            }
                            Ok(Err(e2)) => return Err(format!("明文重连失败: {e2}")),
                            Err(_) => return Err("明文重连超时".into()),
                        }
                    } else {
                        tracing::warn!(peer = %addr, error = %e, "MSE 握手失败");
                        return Err(e);
                    }
                }
            }
        };

        // BT 握手（如果 MSE 未捎带或未启用 MSE）
        // 握手后 reader 传递给 peer_message_loop，避免丢失对端握手后已发送的消息
        let peer_hs: Handshake = if let Some(hs) = peer_hs_opt {
            // MSE 捎带已获取对端 BT 握手
            hs
        } else {
            // 明文模式：执行标准 BT 握手
            if we_initiate {
                peer_stream
                    .write_all(&encode_handshake(&info_hash, &our_id))
                    .await
                    .map_err(|e| format!("握手发送失败: {e}"))?;
            }
            let hs: Handshake = match timeout(
                Duration::from_secs(8),
                reader.read_handshake(&mut peer_stream),
            )
            .await
            {
                Ok(Ok(Some(hs))) => hs,
                Ok(Ok(None)) => return Err("对端关闭连接（握手阶段）".into()),
                Ok(Err(e)) => return Err(format!("握手读取失败: {e}")),
                Err(_) => return Err("握手超时".into()),
            };
            // 回显己方握手前先校验：不向无效种子泄露握手
            if hs.info_hash != info_hash {
                tracing::warn!(peer = %addr, "对端 info_hash 不匹配，断开");
                return Err("对端 info_hash 不匹配".into());
            }
            if !we_initiate {
                peer_stream
                    .write_all(&encode_handshake(&info_hash, &our_id))
                    .await
                    .map_err(|e| format!("握手发送失败: {e}"))?;
            }
            hs
        };

        if peer_hs.info_hash != info_hash {
            tracing::warn!(peer = %addr, "对端 info_hash 不匹配，断开");
            return Err("对端 info_hash 不匹配".into());
        }
        // 自连接检测：tracker/DHT/PEX/LSD 都可能把本端自己的公网地址回传，
        // 自连握手会成功但永远没有数据，占着连接槽与调度名额。旧实现
        // 仅靠监听端口一刀切（误杀远端同端口 peer）且无法识别公网自连；
        // 握手后比对 peer_id 是可靠且无副作用的最终关卡（覆盖明文与 MSE）。
        if peer_hs.peer_id == our_id {
            tracing::debug!(peer = %addr, "连接到自身（peer_id 相同），断开");
            return Err("对端 peer_id 与本端相同（自连接）".into());
        }

        tracing::info!(
            peer = %addr,
            fast_ext = supports_fast_extension(&peer_hs.reserved),
            ext_msg = supports_extension(&peer_hs.reserved),
            "BT 握手成功"
        );

        {
            let mut st = cell.state.lock().unwrap();
            st.peer_id = Some(peer_hs.peer_id);
            st.last_activity = Instant::now();
            st.encrypted = encrypted;
            // 检测对端能力（从 reserved bytes）
            st.fast_extension = supports_fast_extension(&peer_hs.reserved);
            st.extended_messaging = supports_extension(&peer_hs.reserved);
            st.dht_enabled = supports_dht(&peer_hs.reserved);
        }

        // 客户端规则：peer_id 前缀命中就在任何数据交换前断开（IP 名单不再参与）。
        if self.antileech_blocks_peer_id(&peer_hs.peer_id.0) {
            tracing::info!(peer = %addr, "反吸血：peer_id 命中客户端规则，断开");
            return Err("客户端标识命中反吸血规则".into());
        }

        // 注意：tracing 字段中不能多次 lock 同一个 Mutex（参数临时值存活到语句末尾，重入死锁），
        // 先块内取出快照再记录。
        let (fast_ext, ext_msg, dht_enabled) = {
            let st = cell.state.lock().unwrap();
            (st.fast_extension, st.extended_messaging, st.dht_enabled)
        };
        tracing::debug!(
            peer = %addr,
            fast_ext,
            ext_msg,
            dht = dht_enabled,
            "对端能力协商完成"
        );

        // Fast Extension (BEP 6)：握手后的**第一条**消息必须是
        // HaveAll / HaveNone / Bitfield。磁力任务还没有元数据（片数为 0）时
        // 发 HaveNone；此前这段在 ut_metadata 之后才发，真实客户端会把
        // 先到的扩展握手当成协议违规并立即断开（表现为握手成功 → Broken pipe）。
        let fast_ext = cell.state.lock().unwrap().fast_extension;
        if self.has_metadata() {
            let (all_done, any_done) = {
                let guard = self.store.lock().unwrap();
                let store = guard.as_ref().unwrap();
                let count = store.piece_count();
                let all = count > 0 && store.map().all_done();
                let any = count > 0 && (0..count).any(|p| store.have_piece(p));
                (all, any)
            };
            if fast_ext {
                if all_done {
                    peer_stream
                        .write_all(&Message::HaveAll.encode())
                        .await
                        .map_err(|e| format!("HaveAll 发送失败: {e}"))?;
                } else if !any_done {
                    peer_stream
                        .write_all(&Message::HaveNone.encode())
                        .await
                        .map_err(|e| format!("HaveNone 发送失败: {e}"))?;
                } else {
                    let bf = self.store.lock().unwrap().as_ref().unwrap().bitfield();
                    peer_stream
                        .write_all(&Message::Bitfield(bf).encode())
                        .await
                        .map_err(|e| format!("bitfield 发送失败: {e}"))?;
                }
            } else if any_done {
                // 非 Fast Extension: 仅在有片时发送 bitfield
                let bf = self.store.lock().unwrap().as_ref().unwrap().bitfield();
                peer_stream
                    .write_all(&Message::Bitfield(bf).encode())
                    .await
                    .map_err(|e| format!("bitfield 发送失败: {e}"))?;
            }
        } else if fast_ext {
            // 磁力任务元数据未就绪：store 还不存在，准确的首条消息就是 HaveNone
            peer_stream
                .write_all(&Message::HaveNone.encode())
                .await
                .map_err(|e| format!("HaveNone 发送失败: {e}"))?;
        }
        // 磁力模式：元数据未就绪时先用本连接获取元数据。
        // 成功后 **继续** 常规下载流程复用该连接 —— 不能在此断开，否则真实网络下
        // 必须重新 announce 并等下一轮 tracker interval 才能重连（长时间无速度）。
        let mut ext_handshake_sent = false;
        if !self.has_metadata() {
            if let Err(e) = self
                .run_metadata_exchange(&mut peer_stream, &mut reader, &cell)
                .await
            {
                // 本连接请求过但未收到的分片必须释放，否则永久占用全局
                // requested 集合 → 其他 peer 永不重试 → metadata 收不齐。
                // 释放只会造成重复请求（幂等覆盖），不会造成数据丢失。
                self.release_unreceived_metadata_pieces();
                return Err(e);
            }
            if !self.has_metadata() {
                self.release_unreceived_metadata_pieces();
                return Err("元数据获取失败".into());
            }
            // 元数据交换阶段已发过扩展握手，下面不再重复发送
            ext_handshake_sent = true;
        }

        // BEP 10: 扩展协议握手（对端支持扩展协议且元数据阶段未发送过）
        if cell.state.lock().unwrap().extended_messaging && !ext_handshake_sent {
            let ext_handshake = self.build_extension_handshake();
            peer_stream
                .write_all(&ext_handshake)
                .await
                .map_err(|e| format!("扩展握手发送失败: {e}"))?;
        }

        // 磁力模式：对端的 Unchoke 可能已在元数据阶段被消费掉，主循环不会再收到，
        // 若不在此时主动声明感兴趣，连接会一直空转（表现为有节点但速度恒为 0）。
        if ext_handshake_sent {
            self.ensure_interested(&mut peer_stream, &cell).await?;
        }

        // BEP 5: DHT Port 消息（双方都支持 DHT 时通告本端 DHT 端口）。
        //
        // 消息 id 9（Port）与 BEP 6 Fast Extension 不冲突（Fast Extension
        // 占用 13..=17：SuggestPiece/HaveAll/HaveNone/RejectRequest/AllowedFast），
        // 旧实现误以为冲突而加上 `!fast_ext`，导致几乎所有现代客户端（都
        // 声明 Fast Extension）永远收不到我们的 DHT Port，少了一条让别人
        // 主动来我们 DHT/回传节点的通路。端口取实际绑定端口（dht_port=0
        // 时系统分配），旧实现用 config.dht_port 导致系统分配端口时恒为 0
        // 而从不发送。
        let actual_dht_port = {
            let guard = self.dht.lock().unwrap();
            guard
                .as_ref()
                .and_then(|d| d.local_addr().ok())
                .map(|a| a.port())
                .unwrap_or(self.config.dht_port)
        };
        if cell.state.lock().unwrap().dht_enabled && actual_dht_port > 0 {
            peer_stream
                .write_all(&Message::Port(actual_dht_port).encode())
                .await
                .map_err(|e| format!("DHT port 消息发送失败: {e}"))?;
        }

        // BEP 6: Allowed Fast Set（对端支持 Fast Extension 时发送）
        if cell.state.lock().unwrap().fast_extension {
            let fast_set = self.compute_allowed_fast_set(&addr);
            if !fast_set.is_empty() {
                {
                    let mut st = cell.state.lock().unwrap();
                    for &idx in &fast_set {
                        st.am_allowed_fast_set.insert(idx);
                    }
                }
                for idx in fast_set {
                    peer_stream
                        .write_all(&Message::AllowedFast(idx).encode())
                        .await
                        .map_err(|e| format!("AllowedFast 发送失败: {e}"))?;
                }
            }
        }

        let mut ctx = PeerCtx::new(cell.clone(), self.buffered_bytes.clone());
        self.peer_message_loop(&mut peer_stream, &mut ctx, &mut reader)
            .await
    }

    /// MSE/PE 握手包装器：按主动/被动角色调用对应协商。
    ///
    /// 返回 `PeOutcome::Encrypted` 表示 RC4 加密流建立成功；
    /// `PeOutcome::Plaintext` 表示被动方识别到明文 BT 握手，
    /// 或加密握手后协商为明文流。
    async fn mse_handshake<S>(
        &self,
        stream: S,
        info_hash: &InfoHash,
        we_initiate: bool,
        mode: EncryptionMode,
    ) -> Result<crate::mse::PeOutcome<S>, String>
    where
        S: tokio::io::AsyncReadExt + tokio::io::AsyncWriteExt + Unpin,
    {
        // BT 握手作为 PE 的初始载荷（发起方 IA / 响应方回复）
        let bt_handshake = encode_handshake(info_hash, &self.peer_id);
        let result = if we_initiate {
            // 强制加密只提供 RC4；优先加密两者皆可（响应方仍优选 RC4）
            let provide = if mode == EncryptionMode::ForceEncryption {
                xfer_crypto::CRYPTO_RC4
            } else {
                xfer_crypto::CRYPTO_RC4 | xfer_crypto::CRYPTO_PLAINTEXT
            };
            crate::mse::pe_handshake_initiator(stream, info_hash, &bt_handshake, provide).await
        } else {
            crate::mse::pe_handshake_responder(
                stream,
                info_hash,
                &bt_handshake,
                mode == EncryptionMode::ForceEncryption,
            )
            .await
        };
        result.map_err(|e| format!("MSE 握手失败: {e}"))
    }

    /// peer 消息主循环。
    /// M7：集成 Fast Extension、Extension Protocol、PEX、Choking、Flooding 检测。
    ///
    /// `reader` 由调用方传入（复用握手阶段的 PeerReader，保留握手后对端可能已发送的 bitfield 等消息）。
    async fn peer_message_loop(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
        reader: &mut PeerReader,
    ) -> Result<(), String> {
        // BEP 3：keep-alive 间隔 120s
        let mut keepalive = tokio::time::interval(KEEPALIVE_INTERVAL);
        keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Choking 算法每 10s 执行一轮
        let mut choke_timer = tokio::time::interval(CHOKE_INTERVAL);
        choke_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // PEX 周期 60s，但首次在握手后 5s 尽快发送一轮：interval 默认
        // 立即首 tick，此时往往只有本连接、收集不到其它 peer，白等一轮后
        // 要再等 60s 才能把已连接节点交换出去。
        let mut pex_timer = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(5),
            PEX_INTERVAL,
        );
        pex_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // ut_holepunch 中介转发等跨会话扩展消息：1s 出队，避免依赖 10s 的 choke 轮
        let mut ext_timer = tokio::time::interval(Duration::from_secs(1));
        ext_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Weft W1 块租约回收：租期 0.6–4s，200ms 检查足够细且几乎无开销。
        let mut weft_timer = tokio::time::interval(WEFT_LEASE_TICK);
        weft_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let piece_count = self.store.lock().unwrap().as_ref().unwrap().piece_count();
        let mut pex_exchange = xfer_discovery::pex::PexExchange::new();

        // 建连后**立即**跑一次 choking 决策：不要等 10s 的第一次 tick 才
        // unchoke 对端 —— 冷启动前 10 秒里对端拿不到数据就不会回敬上传。
        // （`interval` 的首次 tick 虽然是立即的，但这里显式执行一次更确定，
        //  也不受 select 分支先后顺序影响。）
        self.decide_choking(stream, &ctx.cell).await?;
        self.flush_haves(stream, &ctx.cell).await?;

        // 进入循环前先灌一次请求流水线。
        // Unchoke / bitfield 可能在握手或磁力元数据阶段就已被消费掉，
        // 若只等循环内事件触发首次填充，连接会一直空转（有节点但速度恒为 0）。
        if !ctx.cell.state.lock().unwrap().choked {
            self.fill_pipeline(stream, ctx).await?;
        }

        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => {
                    // 引擎暂停/完成/取消：立即结束本会话，
                    // 不再请求块、不再写盘、不再更新续传文件
                    return Err("引擎已停止".into());
                }
                _ = ctx.cell.kill.cancelled() => {
                    // 被引擎淘汰/剪除（慢节点换血、空闲超时等）：立即断开
                    return Err("连接已被引擎终止".into());
                }
                _ = keepalive.tick() => {
                    // BEP 3：keep-alive
                    stream.write_all(&Message::KeepAlive.encode())
                        .await.map_err(|e| e.to_string())?;
                    let mut st = ctx.cell.state.lock().unwrap();
                    st.last_keepalive = Instant::now();
                    // 注意：不计入 keepalive_count，避免洪泛误判
                }
                // Weft W1：回收停滞 peer 的块租约并立即让其他 peer 接手。
                _ = weft_timer.tick() => {
                    let now = Instant::now();
                    let last_block_at = *ctx.cell.last_block_at.lock().unwrap();
                    let outcome = self
                        .weft
                        .lock()
                        .unwrap()
                        .expire_peer(ctx.cell.addr, now, last_block_at);
                    if !outcome.revoked.is_empty() || !outcome.reset_exclusive.is_empty() {
                        let mut cancel_batch: Vec<u8> = Vec::new();
                        for (piece, block) in &outcome.revoked {
                            let begin = *block * BLOCK_SIZE;
                            if ctx.in_flight.remove(&(*piece, begin)) {
                                ctx.weft_inflight.remove(&(*piece, begin));
                                let len = {
                                    let guard = self.store.lock().unwrap();
                                    guard
                                        .as_ref()
                                        .and_then(|store| {
                                            expected_block_len(
                                                store.piece_len(*piece) as u32,
                                                begin,
                                            )
                                        })
                                        .unwrap_or(BLOCK_SIZE)
                                };
                                cancel_batch.extend_from_slice(
                                    &Message::Cancel {
                                        index: *piece,
                                        begin,
                                        length: len,
                                    }
                                    .encode(),
                                );
                            }
                        }
                        ctx.cell
                            .in_flight
                            .store(ctx.in_flight.len(), Ordering::Relaxed);
                        for piece in &outcome.reset_exclusive {
                            ctx.drop_piece_buffers(*piece, &self.buffered_bytes);
                        }
                        if !cancel_batch.is_empty() {
                            // 对端可能已断开/停止读；取消失败不终止会话（租约已回收）。
                            let _ = stream.write_all(&cancel_batch).await;
                        }
                        if !ctx.cell.state.lock().unwrap().choked {
                            self.fill_pipeline(stream, ctx).await?;
                        }
                    }
                    // W2：清理超过 3s 未响应的 BAS 微块请求，避免槽位泄漏；
                    // 同时把本周期新验证的微块合并成每片一次 BAS 广播，再继续
                    // 从仍有效的 BAS 位图补发请求。
                    let now = Instant::now();
                    ctx.relay_requests
                        .retain(|_, sent| now.saturating_duration_since(*sent) <= Duration::from_secs(3));
                    self.flush_pending_bas();
                    self.pump_relay_requests(stream, ctx).await?;
                }
                // 片完成后 `broadcast_have` 立即唤醒：Have 立刻发出去，
                // 对端才能马上 interested/请求，互惠上传不至于延迟 10 秒。
                _ = ctx.cell.out_kick.notified() => {
                    self.flush_haves(stream, &ctx.cell).await?;
                    // 一并唤醒跨会话扩展消息队列（W2 bas 广播 / holepunch 转发）
                    self.flush_ext_queue(stream, &ctx.cell).await?;
                }
                _ = choke_timer.tick() => {
                    // Choking 算法决策
                    self.decide_choking(stream, &ctx.cell).await?;
                    // 兜底：tick 期间积攒的 Have 一并发出
                    self.flush_haves(stream, &ctx.cell).await?;
                    // 每轮兜底补发请求（aria2 的 decideInterest/每轮补请求语义）。
                    // 事件触发式 fill 存在漏触发场景：unchoke 时所有片都被其他
                    // peer 占用 → assign_piece 返回 None → 之后片被释放也无人
                    // 唤醒本连接 → 永久空转（有节点无速度）。每 10s 兜底一次。
                    // fill_pipeline 幂等（已有分配/在途请求时不会重复发请求）。
                    //
                    // 长期被 choke：宽限期已过，把片归还给其它 peer。
                    // 块表是 per-peer 的，片一旦易主这些块也无人能复用。
                    if let Some(since) = ctx.choked_since {
                        // 无片可领（收尾阶段）时用缩短的宽限期，见
                        // CHOKE_GRACE_TAIL：不能让被 choke 的对端把尾巴钉住。
                        // 只剩这一个连接时缩短没有意义 —— 没有别人能接手，
                        // 收回片只会白丢已收块，仍然按常规宽限期保留。
                        let grace = if self.peers.read().unwrap().len() > 1 {
                            choke_grace(self.has_unassigned_wanted())
                        } else {
                            CHOKE_GRACE
                        };
                        if since.elapsed() > grace {
                            self.release_all_pieces(&ctx.cell);
                            ctx.in_flight.clear();
                            ctx.weft_inflight.clear();
                            ctx.cell
                                .in_flight
                                .store(ctx.in_flight.len(), Ordering::Relaxed);
                            let freed: u64 =
                                ctx.block_buf.values().map(|b| b.len() as u64).sum();
                            if freed > 0 {
                                ctx.buffered_gauge.fetch_sub(freed, Ordering::Relaxed);
                            }
                            ctx.block_buf.clear();
                            ctx.buffered.clear();
                            ctx.choked_since = None;
                        }
                    }
                    // 停滞缩窗：有在途请求但长时间收不到块 → 递减窗口
                    // （旧实现的减半分支放在收块路径里，永远不会触发）
                    self.shrink_stalled_pipeline(ctx);
                    // 请求超时：有在途请求但 30s 收不到任何块（对端静默
                    // 丢弃请求，无 RejectRequest 可依赖）。旧实现只清在途表
                    // 让**同一个** peer 重发，而片仍被 assigned 独占，其它
                    // peer 接不了手 —— 于是每 30s 空转一轮，表现为「连了
                    // 一堆节点但速度是 0」。现在直接结束会话，
                    // unregister_peer 会归还全部片，候选池里的其它节点顶上。
                    //
                    // 判据只看「有在途 + 多久没收到块」，不看
                    // `last_request_at`：批量补请求后「每次收到块都会把它
                    // 清成 None」，而下一次补请求要等窗口降到一半 —— 中间
                    // 这段里 `last_request_at == None`，对端挑这个时机静默
                    // 的话超时判定会被永久解除武装（片被它占到底）。
                    {
                        let idle = ctx.cell.last_block_at.lock().unwrap().elapsed();
                        let timed_out = requests_timed_out(ctx.in_flight.len(), idle);
                        if timed_out {
                            tracing::info!(
                                peer = %ctx.cell.addr,
                                count = ctx.in_flight.len(),
                                "在途请求超时无应答，释放片并换节点"
                            );
                            return Err("请求超时无应答".into());
                        }
                    }
                    if !ctx.cell.state.lock().unwrap().choked {
                        self.fill_pipeline(stream, ctx).await?;
                    }
                }
                _ = pex_timer.tick() => {
                    // PEX 消息发送（BEP 11）
                    self.send_pex_message(stream, &ctx.cell, &mut pex_exchange).await?;
                }
                _ = ext_timer.tick() => {
                    // 跨会话投递的扩展消息出队发送（ut_holepunch 中介转发 Connect）
                    let pending: Vec<(u8, Vec<u8>)> =
                        std::mem::take(&mut *ctx.cell.ext_out_queue.lock().unwrap());
                    for (ext_id, payload) in pending {
                        stream
                            .write_all(&Message::Extended { ext_id, payload }.encode())
                            .await
                            .map_err(|e| format!("扩展消息发送失败: {e}"))?;
                    }
                }
                msg = reader.read_message(stream) => {
                    let Some(msg) = msg.map_err(|e| format!("读取失败: {e}"))? else {
                        return Err("连接关闭".into());
                    };
                    {
                        let mut st = ctx.cell.state.lock().unwrap();
                        st.last_activity = Instant::now();
                    }
                    match msg {
                        Message::Bitfield(bf) => {
                            // peer 若注册于元数据就绪前，have 尺寸可能仍为 0，
                            // 先重建位图再合并（否则 set 全部空转 → 零速度）
                            self.ensure_have_capacity(&ctx.cell);
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                st.have.set_from_bitfield(&bf);
                                st.is_seed = st.have.done_count() as usize >= piece_count as usize;
                            }
                            self.ensure_interested(stream, &ctx.cell).await?;
                            // bitfield 后若未被 choke，立即灌一次请求流水线
                            // （磁力路径对端 unchoke 可能已被元数据阶段消费）
                            if !ctx.cell.state.lock().unwrap().choked {
                                self.fill_pipeline(stream, ctx).await?;
                            }
                        }
                        Message::Have(p) => {
                            self.ensure_have_capacity(&ctx.cell);
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                st.have.set(p);
                                st.is_seed = st.have.done_count() as usize >= piece_count as usize;
                            }
                            self.ensure_interested(stream, &ctx.cell).await?;
                            // 与 Bitfield 分支同因：乐观 unchoke 场景下 Unchoke 可能
                            // 先于片信息到达（此时 fill 因 have 为空而无片可分），
                            // Have 到达后必须主动补发请求，否则连接空转（有节点无速度）。
                            if !ctx.cell.state.lock().unwrap().choked {
                                self.fill_pipeline(stream, ctx).await?;
                            }
                        }
                        // ---- Fast Extension (BEP 6) ----
                        Message::HaveAll => {
                            self.ensure_have_capacity(&ctx.cell);
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                if !st.fast_extension {
                                    tracing::warn!(peer = %ctx.cell.addr, "收到 HaveAll 但对端未声明 Fast Extension");
                                }
                                st.have.set_all();
                                st.is_seed = true;
                            }
                            self.ensure_interested(stream, &ctx.cell).await?;
                            // 如果双方都是 seeder，断开
                            if self.is_done() {
                                return Err("双方都是 seeder，断开连接".into());
                            }
                            // 与 Bitfield 分支同因：磁力路径 unchoke 可能已被
                            // 元数据阶段消费，此处立即灌一次请求流水线
                            if !ctx.cell.state.lock().unwrap().choked {
                                self.fill_pipeline(stream, ctx).await?;
                            }
                        }
                        Message::HaveNone => {
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                if !st.fast_extension {
                                    tracing::warn!(peer = %ctx.cell.addr, "收到 HaveNone 但对端未声明 Fast Extension");
                                }
                                st.have.clear();
                                st.is_seed = false;
                            }
                        }
                        Message::RejectRequest { index, begin, length: _ } => {
                            // Fast Extension: 对端拒绝了我们的请求。
                            // 只处理确实在途的请求：伪造的 Reject 不能
                            // 反复推高 stale_count 触发误判换节点。
                            if ctx.in_flight.remove(&(index, begin)) {
                                ctx.weft_inflight.remove(&(index, begin));
                                ctx.cell
                                    .in_flight
                                    .store(ctx.in_flight.len(), Ordering::Relaxed);
                                ctx.stale_count = ctx.stale_count.saturating_add(1);
                                // 被拒的块退回租约池，别让本连接占着块反复被拒；
                                // 其他 peer 可立即接手，或本连接下一轮重新租。
                                let block = begin / BLOCK_SIZE;
                                self.weft.lock().unwrap().release_block(
                                    ctx.cell.addr,
                                    index,
                                    block,
                                );
                            }
                            tracing::debug!(
                                peer = %ctx.cell.addr,
                                piece = index,
                                begin,
                                "请求被拒绝 (RejectRequest)"
                            );
                        }
                        Message::AllowedFast(index) => {
                            // Fast Extension: 对端允许我们快速下载该片
                            let mut st = ctx.cell.state.lock().unwrap();
                            st.allowed_fast_set.insert(index);
                            tracing::debug!(
                                peer = %ctx.cell.addr,
                                piece = index,
                                "收到 AllowedFast"
                            );
                        }
                        Message::SuggestPiece(index) => {
                            // Fast Extension: 对端建议我们下载该片。
                            // Weft W1 由块租约表统一做 rarest-first/播放头/完成度选片，
                            // 不再把 SuggestPiece 硬塞进 per-peer 独占队列（旧队列已移除）；
                            // 仅记录诊断信息，避免干扰块级公平分配。
                            tracing::debug!(
                                peer = %ctx.cell.addr,
                                piece = index,
                                "收到 SuggestPiece（Weft W1 忽略，由租约调度器选片）"
                            );
                        }
                        // ---- DHT (BEP 5) ----
                        Message::Port(port) => {
                            tracing::debug!(
                                peer = %ctx.cell.addr,
                                port,
                                "收到 DHT Port 消息"
                            );
                            // 记录对端 DHT 端口用于后续 DHT 操作
                            // （DHT 逻辑由 xfer-dht crate 独立处理）
                        }
                        // ---- Extension Protocol (BEP 10) ----
                        Message::Extended { ext_id, payload } => {
                            if ext_id == UT_METADATA_EXT_ID {
                                // 服务对端 ut_metadata 请求（我方在扩展握手中
                                // 广告了 ut_metadata=2 却从不响应 = 蜂群"坏公民"）
                                self.serve_ut_metadata(stream, &payload, &ctx.cell)
                                    .await?;
                            } else if ext_id == UT_HOLEPUNCH_EXT_ID {
                                // NAT 穿透打洞（对端用我方广告的 id 发来）
                                self.handle_holepunch_message(&payload, &ctx.cell);
                            } else if ext_id == UT_WEFT_EXT_ID {
                                // Weft W2：v2 微块 Merkle 证明中继（bas/mg/mb/mr）
                                self.handle_weft_message(stream, ctx, &payload).await?;
                            } else {
                                self.handle_extension_message(ext_id, &payload, &ctx.cell);
                            }
                        }
                        Message::Choke => {
                            let was_choked = {
                                let mut st = ctx.cell.state.lock().unwrap();
                                let was_choked = st.choked;
                                st.choked = true;
                                // 洪泛检测：仅当状态从 unchoke → choke 变化时计数
                                if !was_choked {
                                    st.choke_unchoke_count =
                                        st.choke_unchoke_count.saturating_add(1);
                                }
                                was_choked
                            };
                            // 不再丢弃已收到的块：对端 choking 每 10s 轮换，
                            // 短时 choke 后 unchoke 时这些块仍然有效。旧实现
                            // 一收到 Choke 就把 4~64 片的所有已收块清空，
                            // 等于把刚下载的带宽重下一遍，公网里每 10s
                            // 发生一次（典型的「有速度但进度不动」）。
                            // 只清在途表：这些请求对端已丢弃，unchoke 后
                            // fill_pipeline 会按 ctx.blocks 只补发缺失块。
                            // 片归属暂不释放，超过宽限期仍未 unchoke
                            // 才在 choke_timer 分支里归还给其它 peer。
                            ctx.in_flight.clear();
                            ctx.weft_inflight.clear();
                            ctx.cell
                                .in_flight
                                .store(ctx.in_flight.len(), Ordering::Relaxed);
                            // 宽限期只在「unchoke → choke」这次状态转变时
                            // 起算：已在 choke 状态下重复收到 Choke（不规范，
                            // 但对端确实会发）若每次都重置计时，片归属会被
                            // 无限延长，其它 peer 永远接不了手。
                            if !was_choked {
                                ctx.choked_since = Some(Instant::now());
                            }
                        }
                        Message::Unchoke => {
                            ctx.choked_since = None;
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                let was_choked = st.choked;
                                st.choked = false;
                                // 洪泛检测
                                if was_choked {
                                    st.choke_unchoke_count = st.choke_unchoke_count.saturating_add(1);
                                }
                                st.last_data_transfer = Instant::now();
                            }
                            self.ensure_interested(stream, &ctx.cell).await?;
                            self.fill_pipeline(stream, ctx).await?;
                        }
                        Message::Interested => {
                            ctx.cell.state.lock().unwrap().peer_interested = true;
                            // seed 模式或 choking 算法管理 unchoke
                            if self.finished.load(Ordering::Relaxed) {
                                self.maybe_unchoke_peer(stream, &ctx.cell).await?;
                            }
                        }
                        Message::NotInterested => {
                            ctx.cell.state.lock().unwrap().peer_interested = false;
                        }
                        Message::Request { index, begin, length } => {
                            // seed 模式或 choking：响应上传请求
                            let (we_choked, fast_ext, am_allowed) = {
                                let st = ctx.cell.state.lock().unwrap();
                                (st.we_choked, st.fast_extension, st.am_allowed_fast_set.contains(&index))
                            };
                            if !we_choked || am_allowed {
                                // 我们有该片 → 发送数据
                                self.serve_block(stream, &ctx.cell, index, begin, length).await?;
                            } else if fast_ext {
                                // Fast Extension: 发送 RejectRequest
                                stream.write_all(
                                    &Message::RejectRequest { index, begin, length }.encode()
                                ).await.map_err(|e| e.to_string())?;
                            }
                            // 非 Fast Extension 且被 choke：忽略请求
                        }
                        Message::Piece { index, begin, block } => {
                            // 只接受本连接确实发过请求的 (index, begin)：未请求块不能
                            // 计入进度，否则恶意/错乱对端塞入的假块会提前触发校验。
                            if !ctx.in_flight.contains(&(index, begin)) {
                                continue;
                            }
                            // 若该块此前用 ut_weft mg 请求，对端却回标准 Piece：
                            // 视为不支持扩展的降级路径，照常接收（无法中继但
                            // 最终仍由 v1 SHA-1 校验）；清掉微块标记即可。
                            ctx.weft_inflight.remove(&(index, begin));
                            let expected_len = {
                                let guard = self.store.lock().unwrap();
                                guard.as_ref().and_then(|store| {
                                    expected_block_len(store.piece_len(index) as u32, begin)
                                })
                            };
                            let Some(expected_len) = expected_len else {
                                tracing::warn!(peer = %ctx.cell.addr, piece = index, begin, "收到越界块响应，忽略");
                                ctx.in_flight.remove(&(index, begin));
                                ctx.weft_inflight.remove(&(index, begin));
                                ctx.cell
                                    .in_flight
                                    .store(ctx.in_flight.len(), Ordering::Relaxed);
                                continue;
                            };
                            if block.len() != expected_len as usize {
                                tracing::warn!(
                                    peer = %ctx.cell.addr,
                                    piece = index,
                                    begin,
                                    got = block.len(),
                                    expected = expected_len,
                                    "响应块长度与请求不符，断开对端"
                                );
                                return Err("响应块长度与请求不符".into());
                            }
                            // 限速检查（读动态限额，运行时可通过 set_rate_limits 调整）。
                            if self.dl_limit.load(Ordering::Relaxed) > 0 {
                                let block_len = block.len() as u64;
                                loop {
                                    let wait =
                                        self.rate_limiter.lock().unwrap().try_consume(block_len);
                                    match wait {
                                        None => break,
                                        Some(dur) => {
                                            if self.shutdown.is_cancelled() {
                                                break;
                                            }
                                            tokio::time::sleep(
                                                dur.min(Duration::from_millis(500)),
                                            )
                                            .await;
                                        }
                                    }
                                }
                            }
                            let blen = block.len() as u64;
                            // 请求已应答：先移出在途表（后续无论接受与否都释放槽位）
                            ctx.in_flight.remove(&(index, begin));
                            ctx.cell
                                .in_flight
                                .store(ctx.in_flight.len(), Ordering::Relaxed);

                            // Weft W1：块必须仍属于本 peer 的有效租约（未过期、未被
                            // 重置、不是重复块）。过期租约的迟到块直接忽略。
                            let block_idx = begin / BLOCK_SIZE;
                            let owner_ok = self
                                .weft
                                .lock()
                                .unwrap()
                                .is_leased_to(ctx.cell.addr, index, block_idx);
                            if !owner_ok {
                                tracing::debug!(
                                    peer = %ctx.cell.addr,
                                    piece = index,
                                    begin,
                                    "迟到/已撤销/重复块，忽略"
                                );
                                // 释放了一个流水线槽位：若已降到水位以下且仍 unchoked，
                                // 立即补请求（否则要等 10s 兜底 tick 才重新灌满）。
                                let pipeline = *ctx.cell.pipeline.lock().unwrap();
                                if refill_due(ctx.in_flight.len(), pipeline)
                                    && !ctx.cell.state.lock().unwrap().choked
                                {
                                    self.fill_pipeline(stream, ctx).await?;
                                }
                                continue;
                            }
                            // 数据本身收到即写盘（普通片逐块写，跨界片走 ctx 缓冲）；
                            // 写盘失败不标记已交付，租约块留给下一轮 fill 重下。
                            if !self.stage_block(ctx, index, begin, &block) {
                                continue;
                            }
                            let now = Instant::now();
                            let outcome = self
                                .weft
                                .lock()
                                .unwrap()
                                .on_block_delivered(ctx.cell.addr, index, block_idx, now);
                            if !outcome.accepted {
                                continue;
                            }
                            // W3：v1 标准块先记 pending，整片 SHA-1 通过后统一结算。
                            if self.weft_credit_enabled.load(Ordering::Relaxed) {
                                self.weft_credit.lock().unwrap().record_pending(
                                    ctx.cell.addr,
                                    index,
                                    blen,
                                );
                            }
                            // 累计该 peer 下载量：速度采样（sample_peer_speeds）、
                            // 慢节点淘汰/智能调度都依赖它。
                            ctx.cell.downloaded.fetch_add(blen, Ordering::Relaxed);
                            self.received_bytes.fetch_add(blen, Ordering::Relaxed);
                            *ctx.cell.last_block_at.lock().unwrap() = now;
                            ctx.stale_count = 0;
                            {
                                let mut st = ctx.cell.state.lock().unwrap();
                                st.last_data_transfer = now;
                            }

                            // 自适应流水线深度调整
                            self.adjust_pipeline(ctx);

                            let mut force_refill = false;
                            if outcome.piece_complete {
                                self.complete_piece_verification(ctx, index).await?;
                                force_refill = true;
                            }
                            // 水位批量补请求：普通收块只在窗口降到一半时一次性补满。
                            let pipeline = *ctx.cell.pipeline.lock().unwrap();
                            if force_refill || refill_due(ctx.in_flight.len(), pipeline) {
                                self.fill_pipeline(stream, ctx).await?;
                            }
                        }
                        Message::Cancel { index, begin, length } => {
                            // seed 模式：对端取消请求，忽略（已在发送中或已发送）
                            tracing::debug!(
                                peer = %ctx.cell.addr,
                                piece = index, begin, length,
                                "收到 Cancel"
                            );
                        }
                        Message::Unknown { id, .. } => {
                            tracing::debug!(id, peer = %ctx.cell.addr, "未知消息");
                        }
                        Message::KeepAlive => {
                            // 仅统计对端发来的 keep-alive（洪泛检测）
                            let mut st = ctx.cell.state.lock().unwrap();
                            st.keepalive_count = st.keepalive_count.saturating_add(1);
                        }
                    }

                    // 消息洪泛检测
                    self.detect_flooding(&ctx.cell)?;

                    // 非活跃连接检测
                    self.check_active_interaction(&ctx.cell)?;
                }
            }
        }
    }

    /// 构建 BEP 10 扩展协议握手消息（ext_id=0）。
    ///
    /// 消息体为 bencode 字典，包含:
    /// - "m": { "ut_pex": <id> } — 本端支持的扩展
    /// - "v": 客户端版本字符串
    /// - "p": 本端监听端口
    fn build_extension_handshake(&self) -> Vec<u8> {
        use std::collections::BTreeMap;
        use xfer_bencode::{encode, Value};

        let mut m = BTreeMap::new();
        // 分配 ut_pex ext_id = 1（PEX 关闭时不声明，对端也就不会发 PEX）
        if self.pex_enabled() {
            m.insert(b"ut_pex".to_vec(), Value::Int(1));
        }
        // 磁力链接支持：声明 ut_metadata（BEP 9）
        m.insert(
            b"ut_metadata".to_vec(),
            Value::Int(UT_METADATA_EXT_ID as i64),
        );
        // NAT 穿透：声明 ut_holepunch（libtorrent 标准），对端才会向我们发起打洞
        m.insert(
            b"ut_holepunch".to_vec(),
            Value::Int(UT_HOLEPUNCH_EXT_ID as i64),
        );
        // Weft W2：声明 ut_weft（v2 微块 Merkle 证明中继），对端据此决定
        // 是否能用 `mg`/`mb` 走微片请求。私有种子保持零 Weft 扩展（BEP 27）。
        let weft_enabled = self.weft_extension_enabled();
        if weft_enabled {
            m.insert(
                b"ut_weft".to_vec(),
                Value::Int(UT_WEFT_EXT_ID as i64),
            );
        }
        // Weft W3：能力位（RELAY 恒支持；CREDIT 仅在实验开关开启时宣告）。
        let caps = if self.weft_credit_enabled.load(Ordering::Relaxed) {
            CAP_RELAY | CAP_CREDIT
        } else {
            CAP_RELAY
        };
        let mut dict = BTreeMap::new();
        if weft_enabled {
            dict.insert(b"weft_caps".to_vec(), Value::Int(caps as i64));
        }
        dict.insert(b"m".to_vec(), Value::Dict(m));
        dict.insert(
            b"v".to_vec(),
            Value::Bytes(format!("{ENGINE_NAME}/{ENGINE_VERSION}").into_bytes()),
        );
        let port = self.actual_listen_port.load(Ordering::Relaxed);
        if port > 0 {
            dict.insert(b"p".to_vec(), Value::Int(port as i64));
        }
        let payload = encode(&Value::Dict(dict));
        Message::Extended {
            ext_id: 0, // ext_id=0 是握手消息
            payload,
        }
        .encode()
    }

    /// 处理收到的 BEP 10 扩展消息。
    fn handle_extension_message(self: &Arc<Self>, ext_id: u8, payload: &[u8], cell: &Arc<PeerCell>) {
        use xfer_bencode::Value;
        if ext_id == 0 {
            // 扩展握手响应：解析对端支持的扩展
            if let Ok(v) = xfer_bencode::decode(payload) {
                if let Some(d) = v.as_dict() {
                    // 解析 "v"：对端自报客户端版本（比 peer_id 前缀更精确）
                    if let Some(Value::Bytes(ver)) = d.get(b"v".as_slice()) {
                        let s = String::from_utf8_lossy(ver).trim().to_string();
                        if !s.is_empty() {
                            let blocked = self.antileech_blocks_client_name(&s);
                            cell.state.lock().unwrap().client_version = Some(s);
                            if blocked {
                                tracing::info!(
                                    peer = %cell.addr,
                                    "反吸血：客户端名命中规则，断开"
                                );
                                cell.kill.cancel();
                            }
                        }
                    }
                    // 解析 "m" 字典获取对端 ut_pex / ut_metadata ext_id
                    if let Some(Value::Dict(m)) = d.get(b"m".as_slice()) {
                        // PEX 关闭时不接受对端协商的 ut_pex（后续 PEX 消息一律忽略）
                        if let Some(Value::Int(id)) = m.get(b"ut_pex".as_slice()) {
                            if self.pex_enabled() {
                                let mut st = cell.state.lock().unwrap();
                                st.ut_pex_id = *id as u8;
                                st.our_ut_pex_id = 1; // 我们分配的 ut_pex id
                            }
                        }
                        if let Some(Value::Int(id)) = m.get(b"ut_metadata".as_slice()) {
                            let mut st = cell.state.lock().unwrap();
                            st.ut_metadata_id = *id as u8;
                            st.our_ut_metadata_id = UT_METADATA_EXT_ID;
                        }
                        if let Some(Value::Int(id)) = m.get(b"ut_holepunch".as_slice()) {
                            let mut st = cell.state.lock().unwrap();
                            st.ut_holepunch_id = *id as u8;
                            st.our_ut_holepunch_id = UT_HOLEPUNCH_EXT_ID;
                        }
                        if self.weft_extension_enabled() {
                            if let Some(Value::Int(id)) = m.get(b"ut_weft".as_slice()) {
                                // 只接受 1..=255 的合法扩展 id（0 保留给握手）
                                if *id > 0 && *id <= 255 {
                                    let newly = {
                                        let mut st = cell.state.lock().unwrap();
                                        let newly = st.ut_weft_id != *id as u8;
                                        st.ut_weft_id = *id as u8;
                                        st.our_ut_weft_id = UT_WEFT_EXT_ID;
                                        newly
                                    };
                                    if newly {
                                        // 把此前已收到的可中继块位图补给刚协商成功的对端。
                                        self.send_existing_bas_to(&cell, *id as u8);
                                    }
                                }
                            }
                        }
                        let st = cell.state.lock().unwrap();
                        tracing::debug!(
                            peer = %cell.addr,
                            ut_pex_id = st.ut_pex_id,
                            ut_metadata_id = st.ut_metadata_id,
                            ut_holepunch_id = st.ut_holepunch_id,
                            ut_weft_id = st.ut_weft_id,
                            "对端扩展握手完成"
                        );
                    }
                    // W3 能力位位于扩展握手顶层（与 "m"/"v"/"p" 同级），
                    // 不是 "m" 里的扩展名→id 映射。
                    if self.weft_extension_enabled() {
                        if let Some(Value::Int(caps)) = d.get(b"weft_caps".as_slice()) {
                            if *caps >= 0 {
                                let caps = (*caps as u64).min(u32::MAX as u64) as u32;
                                cell.state.lock().unwrap().peer_weft_caps = caps;
                            }
                        }
                    }
                }
            }
        } else {
            // 仅当 PEX 已启用、且该 ext_id 正是**本端**在扩展握手中
            // 分配给 ut_pex 的 id 时，才按 PEX 处理。旧实现硬编码
            // `ext_id == 1`：既在 PEX 关闭时仍接收 PEX，也会把对端发往
            // 我们其他扩展（如 ut_metadata）的消息误判为 PEX；且绕过了
            // add_peers 的统一过滤（v4-mapped 归一化、不可路由/0 端口/
            // 自连/去重/满池策略、peer_kick 唤醒与失败计数清零）。
            let expected_our_pex_id = {
                let st = cell.state.lock().unwrap();
                if self.pex_enabled() {
                    st.our_ut_pex_id
                } else {
                    0
                }
            };
            if expected_our_pex_id != 0 && ext_id == expected_our_pex_id {
                if let Ok(msg) = xfer_discovery::pex::PexMessage::decode(payload) {
                    let new_peers: Vec<SocketAddr> = msg
                        .added
                        .iter()
                        .map(|p| p.addr)
                        .filter(|a| !is_loopback(a))
                        .collect();
                    if !new_peers.is_empty() {
                        tracing::debug!(
                            peer = %cell.addr,
                            new_peers = new_peers.len(),
                            "PEX 收到新 peer"
                        );
                        // 统一走 add_peers 异步入库：过滤、去重、唤醒拨号
                        // 与 tracker/DHT 完全一致（同步直接插 pending 会
                        // 塞入假地址且不唤醒主循环）。
                        let engine = self.clone();
                        tokio::spawn(async move {
                            engine.add_peers(new_peers, PeerSource::Pex).await;
                        });
                    }
                }
            }
        }
    }

    /// 磁力模式：与单个 peer 交换 ut_metadata（BEP 9），成功即安装元数据。
    ///
    /// 本函数在 `run_peer` 能力协商后、元数据未就绪时被调用；
    /// 只做元数据请求/接收，不参与常规 piece 下载。
    /// 磁力模式：与单个 peer 交换 ut_metadata（BEP 9），成功即安装元数据。
    ///
    /// 返回 `Ok` 表示元数据已就绪（可能由**其他** peer 提供）。调用方应 **继续**
    /// 走常规下载流程复用本连接 —— 若在此处断开，真实网络下必须重新 announce
    /// 并等待下一轮 tracker interval 才能重连，表现为"有节点但长时间速度 0"。
    /// 注意：`reader` 必须是 run_peer 创建的**同一个**实例 —— 元数据阶段读到的
    /// 字节若留在另一个 reader 的缓冲里被丢弃，转入下载后主循环会读到错乱数据
    /// （表现为连接报错关闭、反复重连）。
    async fn run_metadata_exchange(
        self: &Arc<Self>,
        peer_stream: &mut PeerStream,
        reader: &mut PeerReader,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        // 元数据已由其他 peer 就绪 → 本连接直接转入常规下载流程
        if self.has_metadata() {
            return Ok(());
        }

        // 发送我方扩展握手（对端支持扩展协议时）
        if cell.state.lock().unwrap().extended_messaging {
            let ext_handshake = self.build_extension_handshake();
            peer_stream
                .write_all(&ext_handshake)
                .await
                .map_err(|e| format!("扩展握手发送失败: {e}"))?;
        }

        // 等待并解析对端扩展握手，取得对端 ut_metadata ext_id
        // （对端可能在 BT 握手后已先行发出，直接从读循环中取）
        let mut peer_meta_id = cell.state.lock().unwrap().ut_metadata_id;
        if peer_meta_id == 0 {
            // 8s：扩展握手只需 1~2 个 RTT，纯老客户端（不支持 BEP 10）不回包，
            // 缩短判定时间让冷启动更快放弃不支持 ut_metadata 的对端。
            let hs_deadline = Instant::now() + Duration::from_secs(8);
            while peer_meta_id == 0 {
                if self.shutdown.is_cancelled() {
                    return Err("引擎已停止".into());
                }
                if self.has_metadata() {
                    return Ok(());
                }
                if Instant::now() >= hs_deadline {
                    return Err("对端未协商 ut_metadata".into());
                }
                let msg = match timeout(Duration::from_secs(8), reader.read_message(peer_stream))
                    .await
                {
                    Ok(Ok(Some(m))) => m,
                    Ok(Ok(None)) => return Err("对端关闭连接（元数据交换阶段）".into()),
                    Ok(Err(e)) => return Err(format!("读取消息失败: {e}")),
                    Err(_) => return Err("扩展握手读超时".into()),
                };
                match msg {
                    Message::Extended { ext_id: 0, payload } => {
                        self.handle_extension_message(0, &payload, cell);
                    }
                    other => self.note_metadata_phase_message(&other, cell),
                }
                peer_meta_id = cell.state.lock().unwrap().ut_metadata_id;
            }
        }
        if peer_meta_id == 0 {
            return Err("对端不支持 ut_metadata".into());
        }

        let deadline = Instant::now() + METADATA_TIMEOUT;

        // 流水线请求：同一 peer 在途请求多个分片（BEP 9 允许并发请求）。
        // 大 metadata（几百 KB = 几十片）逐片串行要几十个 RTT，流水线后
        // 并行度上限为 METADATA_PIPELINE，冷启动等待大幅缩短。
        let mut in_flight: usize = 0;
        // 首片请求：未知 total_size 时从 piece 0 开始，收到 data 后计算分片数。
        // 0 未收到时总是请求——即使已在途也冗余请求：请求 0 的 peer 断开后，
        // requested 里的 0 不会自动释放，若非冗余则 0 永远没人再请求 → 卡死。
        // REJECT 分支会从 requested 移除 0，让后续 peer 可重试。
        {
            let mut md = self.metadata.lock().unwrap();
            if !md.pieces.contains_key(&0) {
                md.requested.insert(0);
                in_flight += 1;
            }
        }
        if in_flight > 0 {
            peer_stream
                .write_all(&ut_metadata_request(peer_meta_id, 0))
                .await
                .map_err(|e| format!("metadata 请求发送失败: {e}"))?;
        }
        // 已知道分片数则立即填满流水线
        while in_flight < METADATA_PIPELINE {
            if let Some(next) = self.next_metadata_piece() {
                peer_stream
                    .write_all(&ut_metadata_request(peer_meta_id, next))
                    .await
                    .map_err(|e| format!("metadata 请求发送失败: {e}"))?;
                in_flight += 1;
            } else {
                break;
            }
        }

        loop {
            if self.shutdown.is_cancelled() {
                return Err("引擎已停止".into());
            }
            if self.has_metadata() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("获取元数据超时".into());
            }
            let msg = match timeout(Duration::from_secs(15), reader.read_message(peer_stream)).await
            {
                Ok(Ok(Some(m))) => m,
                Ok(Ok(None)) => return Err("对端关闭连接（元数据交换阶段）".into()),
                Ok(Err(e)) => return Err(format!("读取消息失败: {e}")),
                Err(_) => return Err("元数据交换读超时".into()),
            };
            match msg {
                // BEP 10：对端用**我方**在扩展握手中广告的 ext_id 发送 ut_metadata
                // 数据（而非对端自己广告的 id——此前误用 peer_meta_id 匹配，
                // 仅当双方恰好都分配 2 时才能收到数据，属「双方都错」侥幸通过）。
                Message::Extended { ext_id, payload } if ext_id == UT_METADATA_EXT_ID => {
                    // 对端也可能向我们发 REQUEST（元数据交换阶段我方必然
                    // 还没有元数据）—— 回 REJECT 并继续等待，不再报错断开
                    // 会话（旧实现"非 data 消息"→ Err → 整条连接报废）。
                    if payload_is_metadata_request(&payload) {
                        let _ = self
                            .serve_ut_metadata(peer_stream, &payload, cell)
                            .await;
                        continue;
                    }
                    match self.handle_metadata_payload(&payload) {
                        Ok(()) => {
                            if self.has_metadata() {
                                return Ok(());
                            }
                            // 收到一片，流水线补发一片（保持 METADATA_PIPELINE 在途）
                            in_flight = in_flight.saturating_sub(1);
                            if in_flight < METADATA_PIPELINE {
                                if let Some(next) = self.next_metadata_piece() {
                                    peer_stream
                                        .write_all(&ut_metadata_request(peer_meta_id, next))
                                        .await
                                        .map_err(|e| format!("metadata 请求发送失败: {e}"))?;
                                    in_flight += 1;
                                }
                            }
                        }
                        Err(e) => {
                            tracing::debug!(
                                peer = %cell.addr,
                                error = %e,
                                "metadata 数据解析失败，放弃该 peer"
                            );
                            return Err(e);
                        }
                    }
                }
                // 其余消息不能丢弃：对端 bitfield/unchoke 决定后续能否选片下载
                other => self.note_metadata_phase_message(&other, cell),
            }
        }
    }

    /// 元数据获取阶段处理对端的非 Extended 消息。
    ///
    /// bitfield / have 需等元数据就绪（片数已知）才能落到 `have`，此刻先暂存；
    /// choke 状态与片数无关，即时生效。
    fn note_metadata_phase_message(&self, msg: &Message, cell: &Arc<PeerCell>) {
        // 元数据可能已被其他 peer 装好（竞态）：此时 have 若仍是 0 尺寸
        // 必须立即重建，否则消息被塞进 pending 后再无人应用
        // （install_metadata 只跑一次）→ 该 peer 永远"无片可分"→ 零速度。
        self.ensure_have_capacity(cell);
        let mut st = cell.state.lock().unwrap();
        match msg {
            Message::Bitfield(bf) => {
                if st.have.count() > 0 {
                    st.have.set_from_bitfield(bf);
                } else {
                    st.pending_bitfield = Some(bf.clone());
                }
            }
            Message::HaveAll => {
                st.is_seed = true;
                if st.have.count() > 0 {
                    st.have.set_all();
                } else {
                    st.pending_have_all = true;
                }
            }
            Message::HaveNone => {}
            Message::Have(idx) => {
                if *idx < st.have.count() {
                    st.have.set(*idx);
                } else {
                    st.pending_haves.push(*idx);
                }
            }
            Message::Unchoke => st.choked = false,
            Message::Choke => st.choked = true,
            _ => {}
        }
    }

    /// have 位图尺寸与真实片数不一致（peer 注册于元数据就绪前）时重建，
    /// 并顺带应用暂存的 bitfield/have/have_all。
    ///
    /// 典型竞态：peer A 装好元数据触发过一次 apply_pending（本 peer 当时
    /// 还没收到 bitfield），本 peer 之后才收到对端 bitfield——若不在此
    /// 重建尺寸，`set`/`is_set` 在 0 尺寸位图上全部空转，该 peer 有连接
    /// 但永远选不出片（表现为速度恒为 0）。
    fn ensure_have_capacity(&self, cell: &Arc<PeerCell>) {
        let piece_count = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.piece_count())
            .unwrap_or(0);
        if piece_count == 0 {
            return; // 元数据未就绪，继续走 pending 暂存
        }
        let mut st = cell.state.lock().unwrap();
        if st.have.count() == piece_count {
            return;
        }
        st.have = PieceMap::new(piece_count);
        if st.pending_have_all {
            st.have.set_all();
            st.is_seed = true;
        } else if let Some(bf) = st.pending_bitfield.take() {
            st.have.set_from_bitfield(&bf);
        }
        for idx in std::mem::take(&mut st.pending_haves) {
            if idx < piece_count {
                st.have.set(idx);
            }
        }
        st.pending_have_all = false;
    }

    /// 元数据就绪后，把各 peer 在元数据阶段暂存的片信息应用到 `have`。
    fn apply_pending_peer_bitfields(&self) {
        let piece_count = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.piece_count())
            .unwrap_or(0);
        if piece_count == 0 {
            return;
        }
        for cell in self.peers.read().unwrap().values() {
            let mut st = cell.state.lock().unwrap();
            if st.have.count() != piece_count {
                st.have = PieceMap::new(piece_count);
            }
            if st.pending_have_all {
                st.have.set_all();
            } else if let Some(bf) = st.pending_bitfield.take() {
                st.have.set_from_bitfield(&bf);
            }
            // 先取出再落盘，避免同一 &mut 上的重入借用
            let pending_haves = std::mem::take(&mut st.pending_haves);
            for idx in pending_haves {
                if idx < piece_count {
                    st.have.set(idx);
                }
            }
            st.pending_have_all = false;
        }
    }

    /// 处理收到的 ut_metadata data 消息（BEP 9 msg_type=1）。
    ///
    /// 分片收集完整后拼接 → 解析 info 字典 → [`Self::install_metadata`]。
    ///
    /// 
    /// - `total_size` 上限 [`MAX_METADATA_SIZE`]，且所有分片必须一致，
    ///   不一致即清空累积器重新收集（防止假 total_size 撑爆内存/毒化拼接）；
    /// - piece 索引必须 `< piece_count`（防任意大索引塞 BTreeMap）；
    /// - `parse_info_bytes` / info_hash 校验失败时**清空整个累积器** ——
    ///   否则分片残留，此后每个新会话补齐任意一片就再次 assemble →
    ///   再次失败 → 磁力任务在超时前永久无法拿到真元数据。
    fn handle_metadata_payload(&self, payload: &[u8]) -> Result<(), String> {
        use xfer_bencode::{decode_prefix, Value};
        let (v, consumed) =
            decode_prefix(payload).map_err(|e| format!("metadata 头解析失败: {e}"))?;
        let dict = v
            .as_dict()
            .ok_or_else(|| "metadata 头必须是字典".to_string())?;
        let msg_type = dict
            .get(b"msg_type".as_slice())
            .and_then(Value::as_int)
            .unwrap_or(-1);
        if msg_type == UT_METADATA_REJECT {
            // 流水线模式下，一片被拒后必须从 requested 集合移除，
            // 否则其他 peer 永远不会再请求该片 → metadata 永久收不齐。
            // 从拒绝消息中解析 piece 索引并解除占用。
            if let Some(p) = dict.get(b"piece".as_slice()).and_then(Value::as_int) {
                let mut md = self.metadata.lock().unwrap();
                md.requested.remove(&(p as usize));
            }
            return Err("对端拒绝提供元数据".into());
        }
        if msg_type != UT_METADATA_DATA {
            // 元数据交换阶段对端可能发来 REQUEST（我们还没有元数据），
            // 旧实现在此报错断开会话；非 data 消息一律忽略（REJECT 由
            // run_metadata_exchange 显式回复）。
            return Ok(());
        }
        let piece = dict
            .get(b"piece".as_slice())
            .and_then(Value::as_int)
            .ok_or_else(|| "缺少 piece".to_string())? as usize;
        let total_size = dict
            .get(b"total_size".as_slice())
            .and_then(Value::as_int)
            .ok_or_else(|| "缺少 total_size".to_string())? as usize;
        // total_size 上限校验（恶意 peer 可声明 16MB 撑爆 with_capacity）
        if total_size == 0 || total_size > MAX_METADATA_SIZE {
            return Err(format!("元数据总大小非法: {total_size}"));
        }
        let info_bytes = &payload[consumed..];
        if info_bytes.is_empty() {
            return Err("空元数据分片".into());
        }
        let piece_count = total_size.div_ceil(METADATA_PIECE_SIZE);
        // piece 索引无界校验
        if piece >= piece_count {
            return Err(format!("元数据分片索引越界: {piece} >= {piece_count}"));
        }
        // 分片长度必须与 piece 位置一致（最后一片除外）——
        // 短分片会在 assemble 时拼出小于 expected_size 的数据
        let expected_len = METADATA_PIECE_SIZE.min(total_size - piece * METADATA_PIECE_SIZE);
        if info_bytes.len() != expected_len {
            return Err(format!(
                "元数据分片长度错误: {} != {expected_len}",
                info_bytes.len()
            ));
        }
        {
            let mut md = self.metadata.lock().unwrap();
            // 所有分片的 total_size 必须一致，不一致说明 peer 声明冲突
            // （可能被投毒）—— 清空重置，从声明一致的 peer 重新收集
            if md.expected_size != Some(total_size) {
                md.expected_size = Some(total_size);
                md.pieces.clear();
                md.requested.clear();
            }
            md.pieces.insert(piece, info_bytes.to_vec());
            if let Some(assembled) = md.assemble() {
                drop(md);
                let meta = match xfer_bencode::parse_info_bytes(&assembled) {
                    Ok(m) => m,
                    // 解析失败必须清空累积器，否则残留分片毒化后续会话
                    Err(e) => {
                        self.metadata.lock().unwrap().reset();
                        return Err(format!("元数据解析失败: {e}"));
                    }
                };
                // info_hash 不匹配（拼出的是别的内容）同样清空
                if meta.info_hash != self.info_hash {
                    self.metadata.lock().unwrap().reset();
                    return Err("元数据 info_hash 不匹配".into());
                }
                self.install_metadata(meta)?;
                return Ok(());
            }
        }
        Ok(())
    }

    /// 服务对端的 ut_metadata 请求（BEP 9 服务端语义）。
    ///
    /// 我方在扩展握手中声明 `ut_metadata=2`，对端（尤其磁力用户）可能向我们
    /// 请求元数据。store 就绪时按 16 KiB 分片回 DATA（携带 info 字典原始字节，
    /// [`TorrentMeta::raw_info`]）；未就绪或索引越界回 REJECT。
    /// 回复必须使用**对端**广告的 ut_metadata ext_id（BEP 10 语义）。
    async fn serve_ut_metadata(
        &self,
        stream: &mut PeerStream,
        payload: &[u8],
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        use std::collections::BTreeMap;
        use xfer_bencode::{decode_prefix, encode, Value};

        let reply_ext_id = cell.state.lock().unwrap().ut_metadata_id;
        if reply_ext_id == 0 {
            // 对端未在扩展握手中声明 ut_metadata：无法构造它能识别的回复
            return Ok(());
        }

        let v = match decode_prefix(payload) {
            Ok((v, _)) => v,
            Err(_) => return Ok(()),
        };
        let dict = match v.as_dict() {
            Some(d) => d,
            None => return Ok(()),
        };
        let msg_type = dict
            .get(b"msg_type".as_slice())
            .and_then(Value::as_int)
            .unwrap_or(-1);
        // 只处理 REQUEST；data/reject 属客户端路径，不在此响应
        if msg_type != UT_METADATA_REQUEST {
            return Ok(());
        }
        let piece = match dict.get(b"piece".as_slice()).and_then(Value::as_int) {
            Some(p) if p >= 0 => p as usize,
            _ => return Ok(()),
        };

        let mut d = BTreeMap::new();
        let info = self
            .meta
            .read()
            .unwrap()
            .as_ref()
            .and_then(|m| m.raw_info.clone());
        match info {
            Some(info) => {
                let count = info.len().div_ceil(METADATA_PIECE_SIZE);
                if piece < count {
                    let start = piece * METADATA_PIECE_SIZE;
                    let end = (start + METADATA_PIECE_SIZE).min(info.len());
                    d.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_DATA));
                    d.insert(b"piece".to_vec(), Value::Int(piece as i64));
                    d.insert(b"total_size".to_vec(), Value::Int(info.len() as i64));
                    let mut body = encode(&Value::Dict(d));
                    body.extend_from_slice(&info[start..end]);
                    stream
                        .write_all(
                            &Message::Extended {
                                ext_id: reply_ext_id,
                                payload: body,
                            }
                            .encode(),
                        )
                        .await
                        .map_err(|e| format!("metadata DATA 发送失败: {e}"))?;
                } else {
                    // 索引越界：REJECT
                    d.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_REJECT));
                    d.insert(b"piece".to_vec(), Value::Int(piece as i64));
                    stream
                        .write_all(
                            &Message::Extended {
                                ext_id: reply_ext_id,
                                payload: encode(&Value::Dict(d)),
                            }
                            .encode(),
                        )
                        .await
                        .map_err(|e| format!("metadata REJECT 发送失败: {e}"))?;
                }
            }
            None => {
                // 元数据未就绪（磁力模式自身还在收集）：REJECT
                d.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_REJECT));
                d.insert(b"piece".to_vec(), Value::Int(piece as i64));
                stream
                    .write_all(
                        &Message::Extended {
                            ext_id: reply_ext_id,
                            payload: encode(&Value::Dict(d)),
                        }
                        .encode(),
                    )
                    .await
                    .map_err(|e| format!("metadata REJECT 发送失败: {e}"))?;
            }
        }
        Ok(())
    }

    /// 下一个缺失且未请求的元数据分片索引（全部已请求则 None）。
    fn next_metadata_piece(&self) -> Option<usize> {
        let mut md = self.metadata.lock().unwrap();
        let count = md.piece_count()?;
        for i in 0..count {
            if !md.requested.contains(&i) && !md.pieces.contains_key(&i) {
                md.requested.insert(i);
                return Some(i);
            }
        }
        None
    }

    /// 释放「已请求但未收到」的元数据分片占用：peer 会话失败/断开时调用。
    ///
    /// 流水线模式下，本连接请求过的分片若在收到 data 前断开，会永久留在全局
    /// `requested` 集合 → 其他 peer 的 `next_metadata_piece` 永远不会再选它 →
    /// metadata 收不齐直到整体超时。释放只可能造成重复请求（幂等覆盖），
    /// 不会丢失已收到的分片，因此多 peer 并发下也是安全的。
    fn release_unreceived_metadata_pieces(&self) {
        let mut md = self.metadata.lock().unwrap();
        let Some(count) = md.piece_count() else {
            // 未知 total_size（首片未收到）：此时只有 piece 0 可能在途，
            // 全部释放（0 会由后续 peer 的冗余首片请求重新拾起）。
            if !md.pieces.contains_key(&0) {
                md.requested.remove(&0);
            }
            return;
        };
        for i in 0..count {
            if md.requested.contains(&i) && !md.pieces.contains_key(&i) {
                md.requested.remove(&i);
            }
        }
    }

    /// 计算 Allowed Fast Set (BEP 6)。
    ///
    /// 基于 BEP 6 规范：使用对端 IP + info_hash 计算 SHA1 哈希链，
    /// 取前 N 个不同的片索引。
    fn compute_allowed_fast_set(&self, peer_addr: &SocketAddr) -> Vec<u32> {
        let ip = match peer_addr.ip() {
            IpAddr::V4(v4) => v4.octets(),
            IpAddr::V6(_) => return Vec::new(), // Fast Set 仅支持 IPv4
        };
        let num_pieces = self.store.lock().unwrap().as_ref().unwrap().piece_count();
        if num_pieces == 0 {
            return Vec::new();
        }
        let fast_set_size = (ALLOWED_FAST_SET_SIZE as u32).min(num_pieces);
        let info_hash = &self.info_hash;

        // 构造初始输入: 4 bytes IP (masked) + 20 bytes info_hash = 24 bytes
        let mut tx = [0u8; 24];
        tx[0..4].copy_from_slice(&ip);
        // BEP 6: mask last bytes of IP
        if (tx[0] & 0x80) == 0 || (tx[0] & 0x40) == 0 {
            tx[2] = 0;
            tx[3] = 0;
        } else {
            tx[3] = 0;
        }
        tx[4..24].copy_from_slice(info_hash);

        let mut x = [0u8; 20];
        // SHA1(tx) → x
        use sha1::{Digest, Sha1};
        let mut hasher = Sha1::new();
        hasher.update(tx);
        x.copy_from_slice(&hasher.finalize());

        let mut fast_set = Vec::new();
        while fast_set.len() < fast_set_size as usize {
            for i in 0..5 {
                if fast_set.len() >= fast_set_size as usize {
                    break;
                }
                let j = i * 4;
                let ny = u32::from_be_bytes([x[j], x[j + 1], x[j + 2], x[j + 3]]);
                let index = ny % num_pieces;
                if !fast_set.contains(&index) {
                    fast_set.push(index);
                }
            }
            // SHA1(x) → x (hash chain)
            let mut h2 = Sha1::new();
            h2.update(x);
            x.copy_from_slice(&h2.finalize());
        }
        fast_set
    }

    /// 把该 peer 的待发 Have 队列清空并写出去。
    async fn flush_haves(
        &self,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        loop {
            let haves: Vec<u32> = {
                let mut q = cell.have_out_queue.lock().unwrap();
                if q.is_empty() {
                    return Ok(());
                }
                std::mem::take(&mut *q)
            };
            for p in haves {
                stream
                    .write_all(&Message::Have(p).encode())
                    .await
                    .map_err(|e| format!("Have 发送失败: {e}"))?;
            }
        }
    }

    /// 广播 Have 消息给所有已连接的对端（BEP 3）。
    ///
    /// 每 peer 有独立 stream，无法在此直接写出。这里把片号入队各 peer 的
    /// `have_out_queue`，由各自消息循环在下一轮（choke_timer）出队发送。
    /// 不发送 Have 会导致对端永远不知道我们完成了哪些片 → 无法回传兴趣/请求。
    fn broadcast_have(&self, piece: u32) {
        let peers = self.peers.read().unwrap();
        for cell in peers.values() {
            cell.have_out_queue.lock().unwrap().push(piece);
            // 立刻唤醒该会话把 Have 发出去（原来只在 10s 的 choke tick 出队）
            cell.out_kick.notify_one();
        }
    }

    /// Choking 算法决策（BEP 3 Choking Algorithm）。
    ///
    /// 每 peer 会话在自己的 10s tick 里调用，但决策所需的全局状态
    /// （轮次、乐观 unchoke 选中项）由墙钟 + 引擎级共享字段推导，
    /// 因此所有会话在同一窗口内得出一致的全局视角：
    /// - Leecher 模式：按下载速率 unchoke 前 3 + 1 个乐观 unchoke
    /// - Seeder 模式（全员速率为 0）：按「最久未服务优先」轮转
    ///
    /// 修复要点：① 轮次不再由 per-peer tick 推进全局计数器（50 peer =
    /// 每 10s 推 50 次，「每 3 轮一次乐观 unchoke」完全失真）；② 乐观
    /// unchoke 选中项改为引擎级共享状态，lucky peer 自己的 tick 必然
    /// 把自己算进 unchoke_set → 真正发出 Unchoke（原先只写标志无人读）；
    /// ③ 做种时全员速率 0，按速率排序退化为 HashMap 迭代序随机选——
    /// 改为 last_unchoke 升序轮转。
    async fn decide_choking(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        // 全局 choking 轮次：由墙钟推导，全局一致（0/1/2 循环，窗口 10s）
        let window = Instant::now().duration_since(self.choke_epoch).as_secs() / 10;
        let round = (window % 3) as u32;

        // 收集所有活跃 peer 的速率信息（addr, 速率, interested, we_choked, last_unchoke）
        let mut peer_entries: Vec<(SocketAddr, u64, bool, bool, Instant)> = {
            let peers = self.peers.read().unwrap();
            let mut entries: Vec<(SocketAddr, u64, bool, bool, Instant)> = Vec::new();
            for (addr, c) in peers.iter() {
                let st = c.state.lock().unwrap();
                entries.push((
                    *addr,
                    st.recent_speed,
                    st.peer_interested,
                    st.we_choked,
                    st.last_unchoke,
                ));
            }
            entries
        };

        // 排序：有下载贡献时按速率降序；全员速率为 0（做种/冷启动）时按
        // 「最近一次被 unchoke」升序——最久未服务的优先，上传轮转公平
        let total_download: u64 = peer_entries.iter().map(|e| e.1).sum();
        if total_download == 0 {
            peer_entries.sort_by_key(|e| e.4);
        } else {
            peer_entries.sort_by_key(|e| std::cmp::Reverse(e.1));
        }

        // 常规 unchoke：选择排序最前的 N 个 interested peer
        // 4 + 1（常规 4、乐观 1）：槽位太少会让对端长期 choke 我们，
        // 尤其在互传（tit-for-tat）的公共种子上直接体现为掉速。
        let regular_unchoke_count = 4;
        let mut unchoke_set: HashSet<SocketAddr> = HashSet::new();
        for (addr, _, interested, _, _) in peer_entries.iter() {
            if unchoke_set.len() >= regular_unchoke_count {
                break;
            }
            if *interested {
                unchoke_set.insert(*addr);
            }
        }

        // 乐观 unchoke（引擎级共享状态）：每逢 round==0 的窗口重掷一次，
        // 窗口间保持不变（lucky peer 保持 unchoke 约 30s 后回收轮换）
        {
            let mut opt = self.optimistic_unchoke.lock().unwrap();
            let peers = self.peers.read().unwrap();
            let current = opt.filter(|o| peers.contains_key(&o.addr));
            // 重掷条件：无有效选中项，或进入新的 round==0 窗口
            let should_roll = match current {
                Some(o) => round == 0 && o.window != window,
                None => true,
            };
            let mut entry = current;
            if should_roll {
                // 回收旧 lucky 的标志
                if let Some(o) = current {
                    if let Some(c) = peers.get(&o.addr) {
                        c.state.lock().unwrap().opt_unchoking = false;
                    }
                }
                // 从被 choke 的 interested peer 中随机选一个
                let candidates: Vec<SocketAddr> = peer_entries
                    .iter()
                    .filter(|(addr, _, interested, we_choked, _)| {
                        *interested && *we_choked && !unchoke_set.contains(addr)
                    })
                    .map(|(addr, _, _, _, _)| *addr)
                    .collect();
                entry = None;
                if !candidates.is_empty() {
                    let mut rand_buf = [0u8; 4];
                    let _ = getrandom::fill(&mut rand_buf);
                    let idx = u32::from_le_bytes(rand_buf) as usize % candidates.len();
                    let lucky = candidates[idx];
                    if let Some(c) = peers.get(&lucky) {
                        c.state.lock().unwrap().opt_unchoking = true;
                    }
                    entry = Some(OptimisticUnchoke {
                        addr: lucky,
                        window,
                    });
                }
                *opt = entry;
            }
            if let Some(o) = entry {
                unchoke_set.insert(o.addr);
            }
        }

        // 应用 choking 决策到当前 peer
        let should_choke = !unchoke_set.contains(&cell.addr);
        {
            let mut st = cell.state.lock().unwrap();
            st.choking_required = should_choke;
        }

        // 发送 choke/unchoke 消息
        let current_choked = cell.state.lock().unwrap().we_choked;
        if should_choke && !current_choked {
            cell.state.lock().unwrap().we_choked = true;
            stream
                .write_all(&Message::Choke.encode())
                .await
                .map_err(|e| e.to_string())?;
        } else if !should_choke && current_choked {
            cell.state.lock().unwrap().we_choked = false;
            cell.state.lock().unwrap().last_unchoke = Instant::now();
            stream
                .write_all(&Message::Unchoke.encode())
                .await
                .map_err(|e| e.to_string())?;
        }

        Ok(())
    }

    /// 发送 PEX 消息（BEP 11）。PEX 关闭时不做任何事。
    async fn send_pex_message(
        &self,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
        pex_exchange: &mut xfer_discovery::pex::PexExchange,
    ) -> Result<(), String> {
        if !self.pex_enabled() {
            return Ok(());
        }
        let ut_pex_id = cell.state.lock().unwrap().ut_pex_id;
        if ut_pex_id == 0 {
            return Ok(()); // 对端不支持 PEX
        }

        // 收集当前已连接的 peer 列表（过滤回环地址，不通过 PEX 通告给远端）
        let current_peers: Vec<(SocketAddr, PeerId, u8)> = {
            let peers = self.peers.read().unwrap();
            peers
                .values()
                .filter(|c| c.addr != cell.addr) // 不包含目标 peer 自身
                .filter(|c| !is_loopback(&c.addr)) // 不通告回环地址
                .filter(|c| !c.kill.is_cancelled())
                .filter_map(|c| {
                    let st = c.state.lock().unwrap();
                    // 只通告已完成握手、确实连通过的 peer：peers 表里的
                    // 拨号中/握手失败条目没有 peer_id，通告出去只会让对方
                    // 把拨号名额浪费在死地址上。
                    st.peer_id?;
                    // flags（BEP 11）：加密 / uTP / holepunch 能力位。
                    // holepunch 位让 libtorrent 系客户端把我们已连接的 peer
                    // 当作可用的中介候选；uTP 位标记该 peer 经 uTP 连接。
                    let mut flags = 0;
                    if st.encrypted {
                        flags |= xfer_discovery::pex::flags::ENCRYPTION;
                    }
                    if *c.transport.lock().unwrap() == TransportKind::Utp {
                        flags |= xfer_discovery::pex::flags::UTP;
                    }
                    if st.ut_holepunch_id != 0 {
                        flags |= xfer_discovery::pex::flags::HOLEPUNCH;
                    }
                    Some((c.addr, st.peer_id.unwrap_or(PeerId([0; 20])), flags))
                })
                .collect()
        };

        let pex_msg = pex_exchange.generate_message(&current_peers);
        if pex_msg.added.is_empty() && pex_msg.dropped.is_empty() {
            return Ok(());
        }

        let payload = pex_msg.encode();
        stream
            .write_all(
                &Message::Extended {
                    ext_id: ut_pex_id,
                    payload,
                }
                .encode(),
            )
            .await
            .map_err(|e| format!("PEX 发送失败: {e}"))?;
        Ok(())
    }

    /// 消息洪泛检测（参考 C++ detectMessageFlooding）。
    ///
    /// 在 5 秒区间内，如果 choke/unchoke 切换 ≥ 2 次或 keep-alive ≥ 2 次，
    /// 则判定为洪泛，断开连接。
    fn detect_flooding(&self, cell: &Arc<PeerCell>) -> Result<(), String> {
        let mut st = cell.state.lock().unwrap();
        let elapsed = Instant::now().duration_since(st.flooding_check_at);
        if elapsed >= FLOODING_CHECK_INTERVAL {
            if st.choke_unchoke_count >= FLOODING_THRESHOLD
                || st.keepalive_count >= FLOODING_THRESHOLD
            {
                return Err(format!(
                    "检测到消息洪泛 (choke/unchoke={}, keep-alive={})",
                    st.choke_unchoke_count, st.keepalive_count
                ));
            }
            st.choke_unchoke_count = 0;
            st.keepalive_count = 0;
            st.flooding_check_at = Instant::now();
        }
        Ok(())
    }

    /// 非活跃连接检测（参考 C++ checkActiveInteraction）。
    ///
    /// - 互不感兴趣超过 120s → 断开
    /// - 无数据传输超过 120s → 断开
    /// - 双方都是 seeder → 断开
    fn check_active_interaction(&self, cell: &Arc<PeerCell>) -> Result<(), String> {
        // 先在 state 锁内取快照并释放，再调用 is_done()（取 PieceStore 锁）。
        // 若持 state 锁调 is_done，会与「持 store 锁取 state 锁」的选片路径
        // 构成 AB-BA 环，整个 runtime 会在真实蜂群上数秒内冻死。
        let (we_interested, peer_interested, is_seed, inactive, connected_for) = {
            let st = cell.state.lock().unwrap();
            let now = Instant::now();
            (
                st.we_interested,
                st.peer_interested,
                st.is_seed,
                now.duration_since(st.last_data_transfer),
                now.duration_since(st.connected_at),
            )
        };

        // 互不感兴趣超时（仅在双方都不感兴趣时触发）
        if !we_interested && !peer_interested && inactive >= NO_INTEREST_TIMEOUT {
            return Err(format!("互不感兴趣超过 {NO_INTEREST_TIMEOUT:?}，断开连接"));
        }

        // 非活跃超时（仅在已连接足够久且无任何数据传输时触发）
        if inactive >= INACTIVE_TIMEOUT && connected_for >= INACTIVE_TIMEOUT {
            return Err(format!("无数据传输超过 {INACTIVE_TIMEOUT:?}，断开连接"));
        }

        // 双 seeder 检测。用 finished 原子而非 is_done()：本函数每条
        // 消息都执行，连上 seed 时每收一个块都会走这里，is_done()
        // 会与选片/落盘路径争抢 store 锁。finished 在 finish() 置位，
        // 语义等价（下载完成后才需要断开双 seeder）。
        if is_seed && self.finished.load(Ordering::Relaxed) {
            return Err("双方都是 seeder，断开连接".into());
        }

        Ok(())
    }

    /// 自适应流水线深度调整：窗口接近打满且刚收到新块 → 乘性扩容。
    ///
    /// 加法增长（+1）追不上带宽时延积；以窗口利用率作增长信号
    /// （类 TCP 慢启动），与 RTT 无关，高延迟链路同样有效。
    /// 只在新块到达时调用，因此只做增长；「停滞减半」由
    /// peer_message_loop 的 choke tick 检测（那里才可能观察到
    /// 长时间无新块——本函数被调用本身就意味着刚收到了块）。
    fn adjust_pipeline(&self, ctx: &mut PeerCtx) {
        // 非零配置是用户显式指定的固定窗口；不能在运行时悄悄把它扩到
        // PIPELINE_MAX，否则既违背配置语义，也可能让低内存设备意外积压数据。
        if self.config.pipeline != 0 {
            return;
        }
        let mut pl = ctx.cell.pipeline.lock().unwrap();
        let current = *pl;
        if ctx.in_flight.len() * 4 >= current * 3 {
            *pl = (current + (current / 4).max(1)).min(PIPELINE_MAX);
        }
    }

    /// 流水线停滞减半：有在途请求但长时间收不到块时递减窗口。
    ///
    /// 与请求超时重发（`REQUEST_TIMEOUT`）配合：先缩窗减少无效
    /// 在途，再由超时机制补发。仅在 choke tick 调用——那里才能
    /// 观察到「长时间无新块」。
    fn shrink_stalled_pipeline(&self, ctx: &mut PeerCtx) {
        if self.config.pipeline != 0 {
            return;
        }
        if ctx.in_flight.is_empty() {
            return;
        }
        if ctx.cell.last_block_at.lock().unwrap().elapsed() <= Duration::from_secs(5) {
            return;
        }
        ctx.stale_count += 1;
        if ctx.stale_count > 3 {
            let mut pl = ctx.cell.pipeline.lock().unwrap();
            *pl = (*pl / 2).max(PIPELINE_MIN);
            ctx.stale_count = 0;
        }
    }

    /// seed 模式：unchoke 对端（简单策略：立即 unchoke）。
    async fn maybe_unchoke_peer(
        &self,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        let should_unchoke = {
            let mut st = cell.state.lock().unwrap();
            if st.we_choked && st.peer_interested {
                st.we_choked = false;
                true
            } else {
                false
            }
        };
        if should_unchoke {
            stream
                .write_all(&Message::Unchoke.encode())
                .await
                .map_err(|e| format!("unchoke 发送失败: {e}"))?;
        }
        Ok(())
    }

    /// seed 模式：响应上传请求，从存储读取块并发送。
    ///
    /// 请求参数来自对端，必须校验：恶意构造的巨大 `length` 会触发
    /// 巨量分配（OOM）；64 KiB 是响应请求的生态上限（旧引擎 aria2
    /// MAX_BLOCK_LENGTH 语义，§7.11）。
    async fn serve_block(
        &self,
        stream: &mut PeerStream,
        cell: &PeerCell,
        index: u32,
        begin: u32,
        length: u32,
    ) -> Result<(), String> {
        const MAX_SERVE_BLOCK: u32 = 64 * 1024;
        if length == 0 || length > MAX_SERVE_BLOCK {
            tracing::debug!(
                peer = %cell.addr,
                index,
                begin,
                length,
                "拒绝非法请求长度"
            );
            return Ok(());
        }
        let data = {
            let mut guard = self.store.lock().unwrap();
            let store = guard.as_mut().unwrap();
            if !store.have_piece(index) {
                return Ok(()); // 我们没有这片
            }
            // 钳制到片内范围：越界请求不产生数据（对端容忍截断，
            // 但越界读可能 read_exact 失败）
            let plen = store.piece_len(index) as u32;
            if begin >= plen {
                return Ok(());
            }
            let length = length.min(plen - begin);
            store
                .read_block(index, begin, length)
                .map_err(|e| format!("读取块失败: {e}"))?
        };
        // 上传限速：发送前消费令牌，循环直到扣减成功（与下载限速同语义；
        // 单次封顶 500ms 的旧实现对低限速值形同虚设）
        if self.ul_limit.load(Ordering::Relaxed) > 0 {
            let n = data.len() as u64;
            loop {
                let wait = self.upload_limiter.lock().unwrap().try_consume(n);
                match wait {
                    None => break,
                    Some(dur) => {
                        if self.shutdown.is_cancelled() {
                            break;
                        }
                        tokio::time::sleep(dur.min(Duration::from_millis(500))).await;
                    }
                }
            }
        }
        let sent = data.len() as u64;
        stream
            .write_all(
                &Message::Piece {
                    index,
                    begin,
                    block: data,
                }
                .encode(),
            )
            .await
            .map_err(|e| format!("piece 发送失败: {e}"))?;
        self.uploaded_bytes.fetch_add(sent, Ordering::Relaxed);
        cell.uploaded.fetch_add(sent, Ordering::Relaxed);
        Ok(())
    }

    /// 释放该 peer 的全部块租约（断开 / 长期被 choke / 淘汰）。
    ///
    /// 非独占片的已交付块保留（其他 peer 可继续补齐）；未交付块回到未分配池。
    /// 返回因独占片重置而需要调用方清理 ctx 缓冲的片号。
    fn release_all_pieces(&self, cell: &Arc<PeerCell>) -> Vec<u32> {
        self.weft.lock().unwrap().release_peer(cell.addr).reset_exclusive
    }

    /// 我们缺片且对端有 → 发送 interested（幂等）。
    async fn ensure_interested(
        &self,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        // 快速路径：兴趣已声明时直接返回。Have 密集的场景下每条消息都
        // 走本函数，不做此短路会每条消息锁 store + 全片表扫描。
        if cell.state.lock().unwrap().we_interested {
            return Ok(());
        }
        let (want, has, already) = {
            let guard = self.store.lock().unwrap();
            let store = guard.as_ref().unwrap();
            let count = store.piece_count();
            let want = !self.all_wanted_done_with(store);
            let mut st = cell.state.lock().unwrap();
            // 对端拥有的片中，存在我们尚未下载且需要下载的片
            let has = (0..count)
                .any(|p| st.have.is_set(p) && !store.have_piece(p) && self.piece_wanted(p));
            let already = st.we_interested;
            if want && has && !already {
                st.we_interested = true;
            }
            (want, has, already)
        };
        if want && has && !already {
            stream
                .write_all(&Message::Interested.encode())
                .await
                .map_err(|e| format!("interested 发送失败: {e}"))?;
        }
        Ok(())
    }

    /// 收块：能落盘就落盘（页缓存写），只有跨界片才留在会话内存里。
    ///
    /// 返回是否已成功保存（false = 写盘失败，调用方不标记该块，交给补请求重下）。
    ///
    /// 为什么按块落盘：块缓存原本挂在每条连接的会话上，`片长 × 连接数`
    /// 就是常驻内存（8MiB × 50 = 400MiB，且每条连接还要为整片分配 512 个
    /// 16KiB 的 `Vec`）。改成收到即写进目标文件后，内存只剩「哪些块到了」
    /// 的键集合（每条连接几十 KB），校验时从页缓存回读整片算 SHA-1。
    fn stage_block(&self, ctx: &mut PeerCtx, index: u32, begin: u32, block: &[u8]) -> bool {
        let mut guard = self.store.lock().unwrap();
        let Some(store) = guard.as_mut() else {
            return false;
        };
        // Weft W1：普通片直接逐块写盘（一页 16 KiB），这样同一片的不同块
        // 可以由不同 peer 交付、由最后到块的任一 peer 从磁盘回读整片校验。
        // 只有「跨选/未选文件边界」的片（piece_needs_buffer）没有完整文件
        // 句柄，才必须攒在**该独占租约持有者**的 ctx 缓冲里（整片独占租约
        // 保证只有这一个 peer 往缓冲写，校验时也由它拼整片）。
        let must_buffer = ctx.buffered.contains(&index) || store.piece_needs_buffer(index);
        if must_buffer {
            ctx.buffered.insert(index);
            if ctx
                .block_buf
                .insert((index, begin), block.to_vec())
                .is_none()
            {
                // 只对首次入库的块计费：重发的重复块是覆盖写，不新增占用
                self.buffered_bytes
                    .fetch_add(block.len() as u64, Ordering::Relaxed);
            }
            return true;
        }
        match store.write_block(index, begin, block) {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(piece = index, begin, error = %e, "块落盘失败，稍后重下");
                false
            }
        }
    }

    /// 取整片数据（校验用）：返回 (数据, 是否已在磁盘上)。
    ///
    /// - 跨界片走内存：其字节写不进未选文件的句柄，只能从会话缓存拼；
    /// - 其余片走磁盘：块收到时已写到目标位置，这里整片回读。
    fn piece_bytes(&self, ctx: &PeerCtx, index: u32) -> Option<(Vec<u8>, bool)> {
        if ctx.buffered.contains(&index) {
            let plen = self.store.lock().unwrap().as_ref()?.piece_len(index) as usize;
            let mut data = vec![0u8; plen];
            for (&(pi, off), blk) in &ctx.block_buf {
                if pi != index {
                    continue;
                }
                let off = off as usize;
                if off + blk.len() > data.len() {
                    tracing::warn!(piece = index, begin = off, "块越界，整片丢弃重下");
                    return None;
                }
                data[off..off + blk.len()].copy_from_slice(blk);
            }
            return Some((data, false));
        }
        let data = {
            let mut guard = self.store.lock().unwrap();
            let store = guard.as_mut()?;
            match store.read_piece_for_verify(index) {
                Ok(d) => d,
                Err(e) => {
                    // 长度不足 / 读失败：绝不能把短数据当片去校验（那只会
                    // 让 SHA-1 永远失败、无声重下），直接丢弃重来。
                    tracing::warn!(piece = index, error = %e, "整片回读失败，丢弃重下");
                    return None;
                }
            }
        };
        Some((data, true))
    }

    /// 校验并落盘一片（成功时更新进度）。
    ///
    /// `on_disk` 为真表示块已按块写进目标文件，这里只需校验 + 标记；
    /// 为假（跨界片）才需要整片写盘。
    ///
    /// SHA-1 校验在全局 store 锁外执行：哈希是 CPU 密集操作（每片
    /// 256KiB-1MiB），锁内计算会阻塞所有其他 peer 的 fill_pipeline /
    /// assign_piece。落盘仍需锁（独占文件句柄），但写入走 OS 页缓存，
    /// 耗时远小于哈希。语义与 PieceStore::accept_piece 一致：
    /// 校验失败不落盘、不标记。
    fn accept_piece_verified(&self, index: u32, data: &[u8], on_disk: bool) -> bool {
        {
            // 快速去重（锁内 O(1) 位查询）：同片已被其他连接完成时跳过，
            // 也避免为已拥有片白白计算一次 SHA-1。
            let guard = self.store.lock().unwrap();
            if guard.as_ref().unwrap().have_piece(index) {
                return false;
            }
        }
        // 选择先于 store 锁读取：apply_selection 为「selected_files →
        // store」顺序，反向嵌套会形成 ABBA 死锁
        let selected = self.selected_files.lock().unwrap().clone();
        let mut guard = self.store.lock().unwrap();
        let store = guard.as_mut().unwrap();
        // 双检去重（淘汰换血后同片被双路下载等竞态，含哈希计算窗口）：
        // 不去重会让 done_bytes 双计、进度虚高甚至提前报完成。
        if store.have_piece(index) {
            return false;
        }
        // 已在磁盘上的片只标记；跨界片（内存路径）才整片写盘。
        // 播放头激活期间绕过写回缓存：新完成的片必须立刻落到磁盘，
        // 否则外部媒体引擎读到的仍是零。
        let streaming = self.playhead.load(Ordering::Relaxed) != u64::MAX;
        let written = if on_disk {
            Ok(())
        } else if streaming {
            store.write_piece_uncached(index, data)
        } else {
            store.write_piece(index, data)
        };
        match written {
            Ok(()) => {
                store.mark_done(index);
                // 进度严格镜像位图（真相源）：位图置位前必经 SHA-1 校验
                // + 落盘，store 而非 fetch_add 从结构上杜绝计数器与
                // 位图/磁盘背离（进度虚报）。
                let done = {
                    let wanted = self.wanted.lock().unwrap();
                    done_bytes_of(store, wanted.as_ref(), selected.as_deref())
                };
                drop(guard);
                self.done_bytes.store(done, Ordering::Relaxed);
                tracing::debug!(piece = index, "片完成");
                self.save_resume(false);
                true
            }
            Err(e) => {
                tracing::warn!(piece = index, error = %e, "片落盘失败");
                false
            }
        }
    }

    /// 停止全部后台任务（peer 会话、监听器、连接派发、DHT）。
    ///
    /// run() 的每个退出路径都必须调用：否则僵尸任务在暂停后
    /// 继续下载、写盘并更新续传控制文件，恢复时进度会凭空跳变。
    fn stop_background(&self) {
        self.shutdown.cancel();
        if let Some(d) = self.dht.lock().unwrap().take() {
            d.shutdown();
        }
        if let Some(h) = self.utp.lock().unwrap().take() {
            // 管理器自带 1ms tick 任务，须显式停止避免跨暂停泄漏
            tokio::spawn(async move {
                h.shutdown().await;
            });
        }
    }

    /// 续传控制文件路径（磁力元数据未就绪时为 None）。
    /// 与任务管理器的 `ctrl_path(数据路径)` 键派生一致：
    /// 移除任务时的控制文件清理由此自动覆盖 BT。
    fn resume_ctrl_path(&self) -> Option<PathBuf> {
        let meta = self.meta.read().unwrap();
        let m = meta.as_ref()?;
        Some(xfer_storage::ctrl_path(&self.config.dir.join(&m.info.name)))
    }

    /// 删除续传控制文件（做种正常结束 / 非做种完成后调用）。
    fn remove_resume_ctrl(&self) {
        if let Some(ctrl) = self.resume_ctrl_path() {
            let _ = std::fs::remove_file(&ctrl);
        }
    }

    /// 启动前校验磁盘已有数据：只标记 SHA-1 通过且所需的分片。
    ///
    /// `.torrent` 新任务在 [`Self::run`] 拉起监听/发现之前执行；磁力任务在
    /// 元数据安装阶段（尚无 store/meta 对外可见时）执行，避免 peer 先开始写。
    async fn verify_existing_data(self: &Arc<Self>) {
        if !self.verify_existing.swap(false, Ordering::SeqCst) {
            self.verifying.store(false, Ordering::SeqCst);
            return;
        }
        let Some(meta) = self.meta.read().unwrap().clone() else {
            self.verifying.store(false, Ordering::SeqCst);
            return;
        };
        let Some(layout) = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .map(|store| store.layout().clone())
        else {
            self.verifying.store(false, Ordering::SeqCst);
            return;
        };
        let wanted = self.wanted.lock().unwrap().clone();
        if !has_existing_data(&self.config.dir, &meta.info.name, &layout) {
            self.verifying.store(false, Ordering::SeqCst);
            return;
        }
        let dir = self.config.dir.clone();
        let name = meta.info.name.clone();
        let hashes = meta.info.pieces.clone();
        let progress = self.verify_progress.clone();
        let selected = self.selected_files.lock().unwrap().clone();
        let check = tokio::task::spawn_blocking(move || {
            verify_existing_files_blocking(
                dir,
                name,
                layout,
                hashes,
                wanted,
                selected.as_deref(),
                Some(&progress),
            )
        })
        .await
        .unwrap_or_default();
        if check.pieces == 0 {
            self.verifying.store(false, Ordering::SeqCst);
            return;
        }
        if let Some(store) = self.store.lock().unwrap().as_mut() {
            store.set_bitfield(&check.bitfield);
        }
        *self.verified_bitfield.lock().unwrap() = check.bitfield;
        // 已有数据校验把片位图写进 store，租约表也要同步 Done 状态，
        // 否则这些片的块会被当成可租（虽然 store_have 过滤，但保持表一致）。
        self.reset_weft_from_store();
        self.refresh_done_bytes();
        self.save_resume(true);
        self.verifying.store(false, Ordering::SeqCst);
        tracing::info!(
            pieces = check.pieces,
            bytes = check.bytes,
            "已有文件校验完成，继承已下载数据"
        );
    }

    /// 本次启动时校验通过的已有片位图（wire 字节；供状态展示"已验证大小"）。
    pub fn verified_bitfield(&self) -> Vec<u8> {
        self.verified_bitfield.lock().unwrap().clone()
    }

    /// 已有数据校验的实时进度快照。
    pub fn verify_progress(&self) -> VerifyProgressSnapshot {
        self.verify_progress.snapshot()
    }

    /// 是否正在做已有数据校验（此期间不拉 peer、不请求片）。
    pub fn is_verifying(&self) -> bool {
        self.verifying.load(Ordering::Relaxed)
    }

    /// 持久化续传控制文件：片完成时节流写入，暂停/停止强制写入。
    ///
    /// 节流写入走阻塞线程池：同步 `std::fs` 直接在 async 上下文
    /// 执行会卡住 tokio 工作线程（巨种子位图可达几百 KB）。强制
    /// 写入保持同步，保证暂停/停止时控制文件一定落盘。
    fn save_resume(&self, force: bool) {
        let Some(ctrl) = self.resume_ctrl_path() else {
            return;
        };
        {
            let mut last = self.last_resume_save.lock().unwrap();
            if !force && last.elapsed() < RESUME_SAVE_INTERVAL {
                return;
            }
            *last = Instant::now();
        }
        let (bf, count) = {
            let guard = self.store.lock().unwrap();
            let Some(store) = guard.as_ref() else {
                return;
            };
            // durable_bitfield 而非 bitfield：开启 disk-cache 时已完成片
            // 可能还在内存回写缓冲里，位图不得领先于磁盘（崩溃后按位图
            // 恢复会重现"已完成的空洞"，产出静默损坏的文件）。
            (store.durable_bitfield(), store.piece_count())
        };
        let info_hash = self.info_hash;
        if force {
            if let Err(e) = crate::resume::save(&ctrl, &info_hash, count, &bf) {
                tracing::warn!(error = %e, "续传控制文件写入失败");
            }
        } else {
            tokio::task::spawn_blocking(move || {
                if let Err(e) = crate::resume::save(&ctrl, &info_hash, count, &bf) {
                    tracing::warn!(error = %e, "续传控制文件写入失败");
                }
            });
        }
    }

    /// 清理已经不属于本 peer 有效租约的在途请求键。
    ///
    /// 典型来源：租约超时被回收、片校验失败整片重置、块被别的 peer 先交付。
    /// 这些请求的迟到 `piece` 会被忽略；及时清掉键可以腾出流水线槽位。
    fn prune_stale_in_flight(&self, ctx: &mut PeerCtx) {
        let peer = ctx.cell.addr;
        let stale: Vec<(u32, u32)> = {
            let weft = self.weft.lock().unwrap();
            ctx.in_flight
                .iter()
                .filter(|&&(piece, begin)| {
                    let block = begin / BLOCK_SIZE;
                    !weft.is_leased_to(peer, piece, block)
                })
                .copied()
                .collect()
        };
        if !stale.is_empty() {
            for key in stale {
                ctx.in_flight.remove(&key);
                ctx.weft_inflight.remove(&key);
            }
            ctx.cell
                .in_flight
                .store(ctx.in_flight.len(), Ordering::Relaxed);
        }
    }

    /// 取该 peer 下一个「已租但尚未请求」的块：`(片号, 块起始字节偏移)`。
    fn next_leased_request(
        &self,
        peer: SocketAddr,
        in_flight: &HashSet<(u32, u32)>,
    ) -> Option<(u32, u32)> {
        let weft = self.weft.lock().unwrap();
        let (piece, block) = weft.next_unrequested_block(peer, in_flight)?;
        drop(weft);
        Some((piece, block * BLOCK_SIZE))
    }

    /// 估算 peer 的有效速率（bytes/s），用于租期计算；无样本时返回 0 让
    /// [`weft::lease_timeout`] 使用保底速率。
    fn peer_effective_rate_bps(cell: &Arc<PeerCell>) -> u64 {
        let st = cell.state.lock().unwrap();
        if st.recent_speed > 0 {
            return st.recent_speed;
        }
        let elapsed = st.connected_at.elapsed().as_secs_f64().max(1.0);
        let downloaded = cell.downloaded.load(Ordering::Relaxed);
        if downloaded > 0 {
            (downloaded as f64 / elapsed) as u64
        } else {
            0
        }
    }

    /// 完成一片的唯一校验流程：回读整片 → SHA-1 → 落库/广播或整片重置。
    ///
    /// 调用者必须已经通过 Weft 租约表把该片从 `Open` 切到 `Verifying`
    /// （即 `DeliveryOutcome::piece_complete == true`），保证同一片只有一个
    /// 校验者。W2 的微片路径与 W1 标准块路径共用本函数。
    async fn complete_piece_verification(
        self: &Arc<Self>,
        ctx: &mut PeerCtx,
        index: u32,
    ) -> Result<(), String> {
        let expected = self
            .meta
            .read()
            .unwrap()
            .as_ref()
            .expect("元数据未就绪")
            .info
            .pieces[index as usize];
        // 整片数据：跨界片从 ctx 缓冲拼，其余片从磁盘回读（刚写的块还在
        // 页缓存）。SHA-1 放 blocking 线程池，避免阻塞 tokio worker。
        let accepted = match self.piece_bytes(ctx, index) {
            Some((data, on_disk)) => {
                match tokio::task::spawn_blocking(move || {
                    let ok = verify_piece(&data, &expected);
                    (data, ok)
                })
                .await
                {
                    Ok((data, true)) => self.accept_piece_verified(index, &data, on_disk),
                    Ok((_, false)) => {
                        tracing::warn!(piece = index, "片哈希校验失败，重新下载");
                        false
                    }
                    Err(e) => {
                        tracing::warn!(piece = index, error = %e, "片校验任务失败，重新下载");
                        false
                    }
                }
            }
            None => false,
        };
        let already_have = {
            let guard = self.store.lock().unwrap();
            guard
                .as_ref()
                .is_some_and(|store| store.have_piece(index))
        };
        if self.weft_credit_enabled.load(Ordering::Relaxed) {
            let mut ledger = self.weft_credit.lock().unwrap();
            if accepted {
                let credited = ledger.commit_piece(index);
                if credited > 0 {
                    tracing::debug!(piece = index, credited, "W3 v1 片校验通过，结算对端信用");
                }
            } else {
                let dropped = ledger.rollback_piece(index);
                if dropped > 0 {
                    tracing::debug!(piece = index, dropped, "W3 v1 片校验失败，回滚 pending 信用");
                }
            }
        }
        if accepted || already_have {
            self.weft.lock().unwrap().finish_piece_ok(index);
            // 片已完成：微块中继库存与证明缓存不再需要（后续 mg 走整片磁盘路径）
            self.weft_relay.lock().unwrap().drop_piece(index);
            self.relay_piece_hashes.lock().unwrap().remove(&index);
            self.pending_bas.lock().unwrap().remove(&index);
            // 广播 Have 给所有 peer（BEP 3）
            self.broadcast_have(index);
        } else {
            tracing::warn!(piece = index, "片校验未通过，整片重置并重新租出");
            self.weft.lock().unwrap().reset_piece(index);
            self.weft_relay.lock().unwrap().drop_piece(index);
            self.relay_piece_hashes.lock().unwrap().remove(&index);
            self.pending_bas.lock().unwrap().remove(&index);
        }
        // 仅清理本连接上该片的在途与缓冲；其他连接的在途由租约所有权检查
        // 自然失效（迟到块会被忽略）。
        ctx.in_flight.retain(|&(pi, _)| pi != index);
        ctx.weft_inflight.retain(|&(pi, _)| pi != index);
        ctx.relay_requests.retain(|&(pi, _), _| pi != index);
        ctx.cell
            .in_flight
            .store(ctx.in_flight.len(), Ordering::Relaxed);
        ctx.drop_piece_buffers(index, &self.buffered_bytes);
        Ok(())
    }

    /// 请求流水线填充：为该 peer 当前租约按序补发块请求（保持 pipeline 在途）。
    ///
    /// Weft W1：每个 peer 的在途块来自它在引擎租约表里的块租约；同一片可以
    /// 同时有多个 peer 的不同块租约。请求仍是标准 BEP 3 `request`，旧 peer
    /// 完全无感。批量编码一次 `write_all`，避免逐条小包。
    async fn fill_pipeline(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
    ) -> Result<(), String> {
        let peer_weft_id = {
            let st = ctx.cell.state.lock().unwrap();
            if st.choked || !st.we_interested {
                return Ok(());
            }
            st.ut_weft_id
        };
        let pipeline = *ctx.cell.pipeline.lock().unwrap();
        if ctx.in_flight.len() >= pipeline {
            return Ok(());
        }
        // W3：对端在本 epoch 拒绝过微块请求（无信用/槽位）时短暂退避，
        // 期间不向它领新租约，避免被拒后立即重发形成忙循环；legacy peer
        // 不受影响（照旧走标准 request）。
        let micro_backed_off = ctx
            .weft_micro_backoff_until
            .is_some_and(|t| Instant::now() < t);
        if micro_backed_off && self.weft_credit_active(&ctx.cell) {
            return Ok(());
        }
        // 先清掉已失效的在途键（租约回收/片重置/重复交付），避免占着窗口空转。
        self.prune_stale_in_flight(ctx);

        let mut request_batch =
            Vec::with_capacity((pipeline - ctx.in_flight.len()) * REQUEST_WIRE_LEN);
        let mut sent = false;
        // 每轮 fill 最多做一次选片/稀有度快照并批量租约，避免原来按 16 块
        // 逐次调用 assign_blocks 反复克隆所有 peer 位图、重算 rarity。
        let mut assigned_once = false;

        loop {
            if ctx.in_flight.len() >= pipeline {
                break;
            }
            let next = match self.next_leased_request(ctx.cell.addr, &ctx.in_flight) {
                Some(v) => v,
                None => {
                    if assigned_once {
                        break;
                    }
                    assigned_once = true;
                    let remaining = pipeline.saturating_sub(ctx.in_flight.len());
                    if remaining == 0 {
                        break;
                    }
                    let leased = self.assign_blocks(&ctx.cell, remaining);
                    if leased.is_empty() {
                        break;
                    }
                    continue;
                }
            };
            let (piece, begin) = next;
            let len = {
                let guard = self.store.lock().unwrap();
                let Some(store) = guard.as_ref() else {
                    break;
                };
                expected_block_len(store.piece_len(piece) as u32, begin)
            };
            let Some(len) = len else {
                // 防御：租约里的块越界（元数据不同步等）。退回该块租约避免空转。
                self.weft
                    .lock()
                    .unwrap()
                    .release_block(ctx.cell.addr, piece, begin / BLOCK_SIZE);
                continue;
            };
            let block_idx = begin / BLOCK_SIZE;
            // W2：双方都支持 ut_weft 且该片是 v2 满片（有可信片哈希、可直写）
            // → 用 `mg` 请求微块，响应 `mb` 自带 Merkle 证明，校验后可立即
            // 进入中继库存。否则回退标准 BEP 3 request（旧 peer 完全无感）。
            let use_micro = self.weft_extension_enabled()
                && peer_weft_id != 0
                && !micro_backed_off
                && self.v2_piece_hash(piece).is_some()
                && self.micro_piece_eligible(piece);
            if use_micro {
                let payload = WeftMessage::Get {
                    piece,
                    block: block_idx,
                }
                .encode_payload();
                request_batch.extend_from_slice(
                    &Message::Extended {
                        ext_id: peer_weft_id,
                        payload,
                    }
                    .encode(),
                );
                ctx.weft_inflight.insert((piece, begin));
            } else {
                // Request: len=13, id=6, index/begin/length 三个 u32。
                request_batch.extend_from_slice(&13u32.to_be_bytes());
                request_batch.push(6);
                request_batch.extend_from_slice(&piece.to_be_bytes());
                request_batch.extend_from_slice(&begin.to_be_bytes());
                request_batch.extend_from_slice(&len.to_be_bytes());
            }
            ctx.in_flight.insert((piece, begin));
            sent = true;
        }
        if sent {
            ctx.cell
                .in_flight
                .store(ctx.in_flight.len(), Ordering::Relaxed);
            stream
                .write_all(&request_batch)
                .await
                .map_err(|e| format!("request 批量发送失败: {e}"))?;
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Weft W1 选片 + 块租约：为 `cell` 批量租最多 `max_blocks` 个 16 KiB 块，
    /// 返回 `(片号, 块起始偏移)`。
    ///
    /// 选片排序：播放头窗口（`crate::playhead::tier_of`）优先；窗口外/无播放头
    /// 时按 rarest-first；同稀有度下优先已收到更多块的片（closest-to-completion，
    /// 尽快收完已有片，减少尾部）。选中片后向全局租约表申请空闲块：
    /// - 普通片：默认 16 块/租约（256 KiB）；收尾（剩余所需片 ≤2）4 块；
    /// - 跨选/未选文件边界片（`piece_needs_buffer`）：整片独占租约，沿用
    ///   原有 ctx 内存缓冲校验路径；
    /// - 所有 peer 的租约申请在租约表锁内原子分配，绝不会把同一块租给两人。
    ///
    /// 一次调用可跨越多个候选片连续发租约，复用同一份 store/peer 位图快照
    /// 与 rarity 统计，直到租满 `max_blocks` 或没有可租块为止。
    fn assign_blocks(&self, cell: &Arc<PeerCell>, max_blocks: usize) -> Vec<(u32, u32)> {
        if max_blocks == 0 {
            return Vec::new();
        }
        let (count, store_have, piece_len, total_len) = {
            let guard = self.store.lock().unwrap();
            let Some(store) = guard.as_ref() else {
                return Vec::new();
            };
            (
                store.piece_count(),
                store.map().clone(),
                store.piece_len(0).max(1),
                store.total_length(),
            )
        };
        if count == 0 {
            return Vec::new();
        }
        let peer_addr = cell.addr;
        let peer_have = cell.state.lock().unwrap().have.clone();
        let peer_haves: Vec<PieceMap> = {
            let peers = self.peers.read().unwrap();
            peers
                .values()
                .map(|p| p.state.lock().unwrap().have.clone())
                .collect()
        };

        // 稀有度一次算齐（按字节累加置位，复杂度 O(置位片数)）。
        let mut rarity = vec![0u32; count as usize];
        for h in &peer_haves {
            h.accumulate_rarity(&mut rarity);
        }

        // 在进入租约锁之前把 wanted / 播放头快照好，避免锁序交叉。
        let verifying = self.verifying.load(Ordering::Relaxed);
        if verifying {
            return Vec::new();
        }
        let wanted = self.wanted.lock().unwrap().clone();
        let playhead = match self.playhead.load(Ordering::Relaxed) {
            u64::MAX => None,
            offset => Some(offset),
        };
        let (delivered_counts, done_flags) = {
            let w = self.weft.lock().unwrap();
            (
                (0..count).map(|i| w.delivered_count(i)).collect::<Vec<u32>>(),
                (0..count).map(|i| w.is_done(i)).collect::<Vec<bool>>(),
            )
        };

        let mut candidates: Vec<(u32, u32, u32)> = Vec::new();
        for idx in 0..count {
            if !peer_have.is_set(idx)
                || store_have.is_set(idx)
                || done_flags[idx as usize]
                || !wanted.as_ref().is_none_or(|m| m.is_set(idx))
            {
                continue;
            }
            candidates.push((idx, rarity[idx as usize], delivered_counts[idx as usize]));
        }
        if candidates.is_empty() {
            return Vec::new();
        }
        // 排序键：与 `playhead::order` 一致，另在稀有度后加「已收块数降序」。
        candidates.sort_unstable_by_key(|&(idx, rarity, delivered)| {
            let start = idx as u64 * piece_len;
            let end = (start + piece_len).min(total_len);
            match playhead {
                None => (0u8, rarity, std::cmp::Reverse(delivered), idx),
                Some(ph) => {
                    let tier = crate::playhead::tier_of(start, end, ph);
                    if tier == crate::playhead::Tier::Backfill {
                        (tier as u8, rarity, std::cmp::Reverse(delivered), idx)
                    } else {
                        (tier as u8, idx, std::cmp::Reverse(delivered), rarity)
                    }
                }
            }
        });

        let missing_wanted = (0..count)
            .filter(|&i| {
                !store_have.is_set(i)
                    && !done_flags[i as usize]
                    && wanted.as_ref().is_none_or(|m| m.is_set(i))
            })
            .count();
        let tail = missing_wanted <= 2;
        let rate_bps = Self::peer_effective_rate_bps(cell);
        let now = Instant::now();

        let mut w = self.weft.lock().unwrap();
        let mut out: Vec<(u32, u32)> = Vec::with_capacity(max_blocks.min(64));
        for (idx, _, _) in candidates {
            if out.len() >= max_blocks {
                break;
            }
            if !w.has_free_blocks(idx) {
                continue;
            }
            let exclusive = w.is_exclusive(idx);
            let remaining = (max_blocks - out.len()) as u32;
            let want = if exclusive {
                w.block_count(idx)
            } else if tail {
                weft::TAIL_LEASE_BLOCKS.min(remaining.max(1))
            } else {
                weft::DEFAULT_LEASE_BLOCKS.min(remaining.max(1))
            };
            if want == 0 {
                continue;
            }
            // 预估租约字节：普通片按本次 want；独占片按整片块数（与 want 相同）。
            let lease_bytes = want as u64 * BLOCK_SIZE as u64;
            let timeout = weft::lease_timeout(lease_bytes, rate_bps);
            let grant = w.lease_blocks(peer_addr, idx, want, now, timeout);
            if !grant.is_empty() {
                out.extend(
                    grant
                        .blocks
                        .into_iter()
                        .map(|b| (idx, b * BLOCK_SIZE)),
                );
            }
        }
        out
    }

    // ---- Weft W2：v2/hybrid 微片 Merkle 验证与 ut_weft 中继 ----

    /// 该 v1 片对应的可信 v2 整片 Merkle 根（仅 hybrid/v2 元数据可用时）。
    fn v2_piece_hash(&self, piece: u32) -> Option<[u8; 32]> {
        let guard = self.meta.read().unwrap();
        let meta = guard.as_ref()?;
        meta.v2.as_ref()?.piece_hash(piece)
    }

    /// 该片的 v2 满片块数（16 KiB 块；必须是 2 的幂）。
    fn v2_full_piece_blocks(&self, piece: u32) -> Option<u32> {
        self.v2_piece_hash(piece)?;
        let pl = {
            let guard = self.meta.read().unwrap();
            guard.as_ref()?.info.piece_length
        };
        if pl < BLOCK_SIZE as u64 || pl % BLOCK_SIZE as u64 != 0 {
            return None;
        }
        let blocks = (pl / BLOCK_SIZE as u64) as u32;
        if blocks == 0 || !blocks.is_power_of_two() || blocks > (1 << 24) {
            return None;
        }
        Some(blocks)
    }

    /// 该片当前是否适合走微片请求/中继：有可信 v2 满片哈希、未完成、
    /// 不需跨文件缓冲、且 v1 片长正好等于完整 piece_length。
    fn micro_piece_eligible(&self, piece: u32) -> bool {
        let Some(blocks) = self.v2_full_piece_blocks(piece) else {
            return false;
        };
        let expected_len = blocks as u64 * BLOCK_SIZE as u64;
        let guard = self.store.lock().unwrap();
        let Some(store) = guard.as_ref() else {
            return false;
        };
        if store.have_piece(piece) || store.piece_needs_buffer(piece) {
            return false;
        }
        store.piece_len(piece) == expected_len
    }

    /// 取/构建某满片的所有 16 KiB 块 SHA-256（供按需生成 Merkle 证明）。
    /// 返回 `(块哈希, 片根)`；片不在盘上 / 元数据不匹配 / 根不一致返回 None。
    fn piece_block_hashes(
        &self,
        piece: u32,
    ) -> Option<(Arc<Vec<[u8; 32]>>, [u8; 32])> {
        let root = self.v2_piece_hash(piece)?;
        if let Some(h) = self.relay_piece_hashes.lock().unwrap().get(&piece).cloned() {
            return Some((h, root));
        }
        let blocks = self.v2_full_piece_blocks(piece)? as usize;
        let data = {
            let mut guard = self.store.lock().unwrap();
            let store = guard.as_mut()?;
            if !store.have_piece(piece) {
                return None;
            }
            store.read_piece(piece).ok()?
        };
        if data.len() != blocks * BLOCK_SIZE as usize {
            return None;
        }
        let hashes: Vec<[u8; 32]> = data
            .chunks(BLOCK_SIZE as usize)
            .map(xfer_bencode::block_hash)
            .collect();
        if xfer_bencode::merkle_root(&hashes) != Some(root) {
            tracing::warn!(piece, "v2 片根与盘上数据不一致，拒绝提供微片证明");
            return None;
        }
        let arc = Arc::new(hashes);
        let mut cache = self.relay_piece_hashes.lock().unwrap();
        if cache.len() >= 64 {
            cache.clear();
        }
        cache.insert(piece, arc.clone());
        Some((arc, root))
    }

    /// 向一个刚协商 ut_weft 成功的 peer 补发当前中继库存里已有片的位图。
    fn send_existing_bas_to(&self, cell: &Arc<PeerCell>, peer_weft_id: u8) {
        if peer_weft_id == 0 || !self.weft_extension_enabled() {
            return;
        }
        let pieces: Vec<u32> = self.weft_relay.lock().unwrap().pieces();
        let mut queued_any = false;
        for piece in pieces {
            let Some(piece_blocks) = self.v2_full_piece_blocks(piece) else {
                continue;
            };
            let bits = self.weft_relay.lock().unwrap().bitset(piece, piece_blocks);
            if bits.is_empty() || bits.iter().all(|b| *b == 0) {
                continue;
            }
            let payload = WeftMessage::Bas { piece, bits }.encode_payload();
            let mut q = cell.ext_out_queue.lock().unwrap();
            if q.len() < 4096 {
                q.push((peer_weft_id, payload));
                queued_any = true;
            }
        }
        if queued_any {
            cell.out_kick.notify_one();
        }
    }

    /// 把某片的最新已验证块位图广播给所有协商了 ut_weft 的 peer。
    fn broadcast_bas(&self, piece: u32, piece_blocks: u32) {
        if !self.weft_extension_enabled() {
            return;
        }
        let bits = self.weft_relay.lock().unwrap().bitset(piece, piece_blocks);
        if bits.is_empty() || bits.iter().all(|b| *b == 0) {
            return;
        }
        let payload = WeftMessage::Bas { piece, bits }.encode_payload();
        let cells: Vec<Arc<PeerCell>> = {
            let peers = self.peers.read().unwrap();
            peers.values().cloned().collect()
        };
        for cell in cells {
            let (id, queued) = {
                let st = cell.state.lock().unwrap();
                if st.ut_weft_id == 0 {
                    continue;
                }
                let mut q = cell.ext_out_queue.lock().unwrap();
                let queued = q.len() < 4096;
                if queued {
                    q.push((st.ut_weft_id, payload.clone()));
                }
                (st.ut_weft_id, queued)
            };
            let _ = id;
            if queued {
                cell.out_kick.notify_one();
            }
        }
    }

    /// 登记某片有新的已验证微块；实际 BAS 广播由 200 ms 的 weft_timer 合并发送。
    fn queue_bas(&self, piece: u32) {
        if !self.weft_extension_enabled() {
            return;
        }
        self.pending_bas.lock().unwrap().insert(piece);
    }

    /// 把待广播的片合并为每片一次 BAS（最多每 200ms 一片一次）。
    fn flush_pending_bas(&self) {
        if !self.weft_extension_enabled() {
            self.pending_bas.lock().unwrap().clear();
            return;
        }
        let pieces: Vec<u32> = {
            let mut pending = self.pending_bas.lock().unwrap();
            if pending.is_empty() {
                return;
            }
            pending.drain().collect()
        };
        for piece in pieces {
            if let Some(piece_blocks) = self.v2_full_piece_blocks(piece) {
                self.broadcast_bas(piece, piece_blocks);
            }
        }
    }

    /// 发送跨会话扩展消息队列（out_kick / ext_timer 共用）。
    async fn flush_ext_queue(
        &self,
        stream: &mut PeerStream,
        cell: &Arc<PeerCell>,
    ) -> Result<(), String> {
        let pending: Vec<(u8, Vec<u8>)> = {
            let mut q = cell.ext_out_queue.lock().unwrap();
            std::mem::take(&mut *q)
        };
        for (ext_id, payload) in pending {
            stream
                .write_all(&Message::Extended { ext_id, payload }.encode())
                .await
                .map_err(|e| format!("扩展消息发送失败: {e}"))?;
        }
        Ok(())
    }

    /// W3：该连接是否协商启用信用微槽（本端开关开启且对端宣告 CAP_CREDIT）。
    fn weft_credit_active(&self, cell: &Arc<PeerCell>) -> bool {
        self.weft_credit_enabled.load(Ordering::Relaxed)
            && (cell.state.lock().unwrap().peer_weft_caps & CAP_CREDIT) != 0
    }

    /// W3 门控只作用于仍在下载的 leecher；已完成/做种模式的上传者按
    /// BitTorrent 惯例自由供块（种子不索取回报，否则新 swarm 无法启动）。
    fn weft_credit_upload_gated(&self) -> bool {
        self.weft_credit_enabled.load(Ordering::Relaxed)
            && !(self.finished.load(Ordering::Relaxed)
                || self.config.seed_mode
                || self.is_seeding())
    }

    /// 本地能否立即提供该微块（用于在扣信用前做廉价可用性检查）。
    fn weft_micro_block_available(&self, piece: u32, block: u32) -> bool {
        if self.weft_relay.lock().unwrap().contains(piece, block) {
            return true;
        }
        let Some(piece_blocks) = self.v2_full_piece_blocks(piece) else {
            return false;
        };
        if block >= piece_blocks {
            return false;
        }
        if let Some(hashes) = self.relay_piece_hashes.lock().unwrap().get(&piece) {
            return (block as usize) < hashes.len();
        }
        let guard = self.store.lock().unwrap();
        guard
            .as_ref()
            .is_some_and(|store| store.have_piece(piece))
    }

    /// 处理一条 ut_weft 扩展消息（bas / mg / mb / mr）。
    async fn handle_weft_message(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
        payload: &[u8],
    ) -> Result<(), String> {
        // 必须双方都协商了 ut_weft（对端扩展 id 非 0）；否则忽略。
        if !self.weft_extension_enabled() {
            return Ok(());
        }
        let peer_weft_id = ctx.cell.state.lock().unwrap().ut_weft_id;
        if peer_weft_id == 0 {
            return Ok(());
        }
        let Some(msg) = WeftMessage::decode_payload(payload) else {
            tracing::debug!(peer = %ctx.cell.addr, "无法解析的 ut_weft 消息");
            return Ok(());
        };
        match msg {
            WeftMessage::Bas { piece, bits } => {
                let Some(piece_blocks) = self.v2_full_piece_blocks(piece) else {
                    return Ok(());
                };
                if bits.len() != bitset_len(piece_blocks) || !self.micro_piece_eligible(piece) {
                    return Ok(());
                }
                ctx.relay_have.insert(piece, bits);
                self.pump_relay_requests(stream, ctx).await?;
            }
            WeftMessage::Get { piece, block } => {
                self.serve_weft_get(stream, ctx, piece, block).await?;
            }
            WeftMessage::Block {
                piece,
                block,
                data,
                proof,
            } => {
                self.handle_weft_block(stream, ctx, piece, block, data, proof)
                    .await?;
            }
            WeftMessage::Reject { piece, block } => {
                self.handle_weft_reject(stream, ctx, piece, block).await?;
            }
        }
        Ok(())
    }

    /// 依据对端 BAS 位图补发微块请求（每 peer 最多 8 个并发 relay 请求）。
    async fn pump_relay_requests(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
    ) -> Result<(), String> {
        const MAX_RELAY_INFLIGHT: usize = 8;
        if !self.weft_extension_enabled() {
            return Ok(());
        }
        if ctx
            .weft_micro_backoff_until
            .is_some_and(|t| Instant::now() < t)
        {
            return Ok(());
        }
        let peer_weft_id = ctx.cell.state.lock().unwrap().ut_weft_id;
        if peer_weft_id == 0 || ctx.relay_requests.len() >= MAX_RELAY_INFLIGHT {
            return Ok(());
        }
        let now = Instant::now();
        let mut batch: Vec<u8> = Vec::new();
        let entries: Vec<(u32, Vec<u8>)> = ctx
            .relay_have
            .iter()
            .map(|(p, b)| (*p, b.clone()))
            .collect();
        for (piece, bits) in entries {
            if ctx.relay_requests.len() >= MAX_RELAY_INFLIGHT {
                break;
            }
            let Some(piece_blocks) = self.v2_full_piece_blocks(piece) else {
                continue;
            };
            if bits.len() != bitset_len(piece_blocks) || !self.micro_piece_eligible(piece) {
                continue;
            }
            for block in 0..piece_blocks {
                if ctx.relay_requests.len() >= MAX_RELAY_INFLIGHT {
                    break;
                }
                if !bitset_get(&bits, block) {
                    continue;
                }
                let begin = block * BLOCK_SIZE;
                if ctx.in_flight.contains(&(piece, begin))
                    || ctx.relay_requests.contains_key(&(piece, block))
                {
                    continue;
                }
                {
                    let w = self.weft.lock().unwrap();
                    if w.is_delivered(piece, block) || w.block_owner(piece, block).is_some() {
                        continue;
                    }
                }
                let payload = WeftMessage::Get { piece, block }.encode_payload();
                batch.extend_from_slice(
                    &Message::Extended {
                        ext_id: peer_weft_id,
                        payload,
                    }
                    .encode(),
                );
                ctx.relay_requests.insert((piece, block), now);
            }
        }
        if !batch.is_empty() {
            stream
                .write_all(&batch)
                .await
                .map_err(|e| format!("发送 ut_weft mg 失败: {e}"))?;
        }
        Ok(())
    }

    /// 响应微块请求：优先用已验证中继库存，其次从完整片按需生成证明。
    async fn serve_weft_get(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
        piece: u32,
        block: u32,
    ) -> Result<(), String> {
        let peer_weft_id = ctx.cell.state.lock().unwrap().ut_weft_id;
        let available = self.weft_micro_block_available(piece, block);
        let allowed = if !available {
            false
        } else if self.weft_credit_active(&ctx.cell) && self.weft_credit_upload_gated() {
            let epoch = epoch_index(self.choke_epoch.elapsed().as_millis() as u64);
            let day = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() / 86_400)
                .unwrap_or(0);
            let prefix = PrefixKey::from_ip(ctx.cell.addr.ip());
            let decision = self.weft_credit.lock().unwrap().try_serve(
                ctx.cell.addr,
                BLOCK_SIZE as u64,
                epoch,
                day,
                prefix,
            );
            if decision == ServeDecision::Deny {
                self.weft_credit_denied.fetch_add(1, Ordering::Relaxed);
                false
            } else {
                true
            }
        } else {
            true
        };
        let payload = if !allowed {
            WeftMessage::Reject { piece, block }.encode_payload()
        } else if let Some((data, proof)) =
            self.weft_relay.lock().unwrap().get(piece, block)
        {
            WeftMessage::Block {
                piece,
                block,
                data,
                proof,
            }
            .encode_payload()
        } else if let Some(resp) = self.build_full_piece_micro_block(piece, block) {
            resp
        } else {
            WeftMessage::Reject { piece, block }.encode_payload()
        };
        // 服务微块也计入上传字节统计（与 serve_block 的 uploaded_bytes 同源）。
        if let Some(WeftMessage::Block { data, .. }) = WeftMessage::decode_payload(&payload) {
            let n = data.len() as u64;
            self.weft_micro_served.fetch_add(1, Ordering::Relaxed);
            self.uploaded_bytes.fetch_add(n, Ordering::Relaxed);
            ctx.cell.uploaded.fetch_add(n, Ordering::Relaxed);
        }
        stream
            .write_all(&Message::Extended {
                ext_id: peer_weft_id,
                payload,
            }
            .encode())
            .await
            .map_err(|e| format!("发送 ut_weft 响应失败: {e}"))?;
        Ok(())
    }

    /// 若本地已有完整片，读取指定块并生成到片根的 Merkle 证明。
    fn build_full_piece_micro_block(&self, piece: u32, block: u32) -> Option<Vec<u8>> {
        let (hashes, _root) = self.piece_block_hashes(piece)?;
        if block as usize >= hashes.len() {
            return None;
        }
        let proof = xfer_bencode::block_proof(&hashes, block as usize)?;
        let begin = block * BLOCK_SIZE;
        let data = {
            let mut guard = self.store.lock().unwrap();
            let store = guard.as_mut()?;
            if !store.have_piece(piece) {
                return None;
            }
            store.read_block(piece, begin, BLOCK_SIZE).ok()?
        };
        if xfer_bencode::block_hash(&data) != hashes[block as usize] {
            return None;
        }
        Some(
            WeftMessage::Block {
                piece,
                block,
                data,
                proof: xfer_bencode::encode_hashes(&proof),
            }
            .encode_payload(),
        )
    }

    /// 微块请求失败/被拒：清理在途槽位、退回租约，并做短退避。
    ///
    /// 非 W3 信用平面在退避期间会由 `fill_pipeline` 自动回退到标准 BEP 3
    /// `request`（`use_micro` 检查 `micro_backed_off`）；W3 信用平面保持
    /// 暂停到下一个微 epoch，避免无信用时反复触发的 `mg`/`mr` 忙循环。
    fn abort_weft_micro_request(
        &self,
        ctx: &mut PeerCtx,
        piece: u32,
        block: u32,
        leased: bool,
        relayed: bool,
        reason: &'static str,
    ) -> bool {
        let begin = block * BLOCK_SIZE;
        let mut changed = false;
        if leased {
            if ctx.in_flight.remove(&(piece, begin)) {
                changed = true;
            }
            if ctx.weft_inflight.remove(&(piece, begin)) {
                changed = true;
            }
            if changed {
                ctx.cell
                    .in_flight
                    .store(ctx.in_flight.len(), Ordering::Relaxed);
            }
            if self
                .weft
                .lock()
                .unwrap()
                .release_block(ctx.cell.addr, piece, block)
            {
                changed = true;
            }
        }
        if relayed && ctx.relay_requests.remove(&(piece, block)).is_some() {
            changed = true;
        }
        if changed {
            let backoff = if self.weft_credit_active(&ctx.cell) {
                Duration::from_millis(950)
            } else {
                WEFT_MICRO_REJECT_BACKOFF
            };
            ctx.weft_micro_backoff_until = Some(Instant::now() + backoff);
            tracing::debug!(
                peer = %ctx.cell.addr,
                piece,
                block,
                reason,
                "Weft 微块请求失败，进入退避"
            );
        }
        changed
    }

    /// 处理收到的微块 mb：核对请求 → 校验 Merkle 证明 → 写盘 → 交付租约
    /// 或外部交付 → 记录可转发库存并广播 BAS → 片收齐则 SHA-1 校验。
    async fn handle_weft_block(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
        piece: u32,
        block: u32,
        data: Vec<u8>,
        proof: Vec<u8>,
    ) -> Result<(), String> {
        let begin = block * BLOCK_SIZE;
        let leased = ctx.in_flight.contains(&(piece, begin))
            && ctx.weft_inflight.contains(&(piece, begin));
        let relayed = ctx.relay_requests.contains_key(&(piece, block));
        if !leased && !relayed {
            return Ok(());
        }
        let cleanup_missing = |ctx: &mut PeerCtx| {
            if leased {
                ctx.in_flight.remove(&(piece, begin));
                ctx.weft_inflight.remove(&(piece, begin));
                ctx.cell
                    .in_flight
                    .store(ctx.in_flight.len(), Ordering::Relaxed);
            }
            if relayed {
                ctx.relay_requests.remove(&(piece, block));
            }
        };

        let Some(piece_hash) = self.v2_piece_hash(piece) else {
            cleanup_missing(ctx);
            return Ok(());
        };
        let Some(piece_blocks) = self.v2_full_piece_blocks(piece) else {
            cleanup_missing(ctx);
            return Ok(());
        };
        if block >= piece_blocks || data.len() != BLOCK_SIZE as usize {
            tracing::warn!(
                peer = %ctx.cell.addr,
                piece,
                block,
                len = data.len(),
                "ut_weft mb 块号/长度非法"
            );
            self.abort_weft_micro_request(ctx, piece, block, leased, relayed, "mb-block-len");
            return Ok(());
        }
        let Some(proof_hashes) = xfer_bencode::decode_hashes(&proof) else {
            self.abort_weft_micro_request(ctx, piece, block, leased, relayed, "mb-proof-decode");
            return Ok(());
        };
        let expected_depth = piece_blocks.trailing_zeros() as usize;
        if proof_hashes.len() != expected_depth
            || !xfer_bencode::verify_block_proof(&data, block, piece_hash, &proof_hashes)
        {
            tracing::warn!(
                peer = %ctx.cell.addr,
                piece,
                block,
                "ut_weft mb Merkle 证明校验失败，忽略该块"
            );
            self.abort_weft_micro_request(ctx, piece, block, leased, relayed, "mb-proof-invalid");
            return Ok(());
        }
        if !self.micro_piece_eligible(piece) {
            cleanup_missing(ctx);
            return Ok(());
        }
        // 限速（与标准 Piece 路径同口径；动态限额 > 0 时才消费令牌）。
        if self.dl_limit.load(Ordering::Relaxed) > 0 {
            let block_len = data.len() as u64;
            loop {
                let wait = self.rate_limiter.lock().unwrap().try_consume(block_len);
                match wait {
                    None => break,
                    Some(dur) => {
                        if self.shutdown.is_cancelled() {
                            break;
                        }
                        tokio::time::sleep(dur.min(Duration::from_millis(500))).await;
                    }
                }
            }
        }
        let blen = data.len() as u64;
        // 数据直接逐块写盘（微片路径只对非跨界满片开放）。
        if !self.stage_block(ctx, piece, begin, &data) {
            cleanup_missing(ctx);
            return Ok(());
        }
        let now = Instant::now();
        if leased {
            ctx.in_flight.remove(&(piece, begin));
            ctx.weft_inflight.remove(&(piece, begin));
            ctx.cell
                .in_flight
                .store(ctx.in_flight.len(), Ordering::Relaxed);
        }
        if relayed {
            ctx.relay_requests.remove(&(piece, block));
        }
        let outcome = if leased {
            let out = self
                .weft
                .lock()
                .unwrap()
                .on_block_delivered(ctx.cell.addr, piece, block, now);
            if out.accepted {
                out
            } else {
                // 租约刚好过期/被撤销：块已通过 Merkle 证明且写盘，按外部交付
                // 尝试保留进度（不重复下载）。
                self.weft
                    .lock()
                    .unwrap()
                    .on_external_block_delivered(piece, block, now)
            }
        } else {
            self.weft
                .lock()
                .unwrap()
                .on_external_block_delivered(piece, block, now)
        };
        if !outcome.accepted {
            return Ok(());
        }
        self.weft_micro_received.fetch_add(1, Ordering::Relaxed);
        if self.weft_credit_enabled.load(Ordering::Relaxed) {
            // W2 微块已通过 Merkle 证明：立即可结算为对端信用。
            self.weft_credit
                .lock()
                .unwrap()
                .on_verified_upload_from(ctx.cell.addr, blen);
        }
        ctx.cell.downloaded.fetch_add(blen, Ordering::Relaxed);
        self.received_bytes.fetch_add(blen, Ordering::Relaxed);
        *ctx.cell.last_block_at.lock().unwrap() = now;
        ctx.stale_count = 0;
        {
            let mut st = ctx.cell.state.lock().unwrap();
            st.last_data_transfer = now;
        }
        self.adjust_pipeline(ctx);

        // 进入已验证中继库存；有新块只登记片号，由 weft_timer 合并广播 BAS，
        // 避免每个 16 KiB 块都向所有 ut_weft peer 重发整片位图。
        let is_new = self
            .weft_relay
            .lock()
            .unwrap()
            .record(piece, block, data, proof);
        if is_new {
            self.queue_bas(piece);
        }

        let mut force_refill = false;
        if outcome.piece_complete {
            self.complete_piece_verification(ctx, piece).await?;
            force_refill = true;
        }
        // 继续从对端 BAS 拉未请求块（保持中继流水线），再按 W1 水位补租约。
        self.pump_relay_requests(stream, ctx).await?;
        let pipeline = *ctx.cell.pipeline.lock().unwrap();
        if force_refill || refill_due(ctx.in_flight.len(), pipeline) {
            self.fill_pipeline(stream, ctx).await?;
        }
        Ok(())
    }

    /// 处理微块拒绝 mr：释放请求槽位（租约块退回租约池）并按需补管线。
    async fn handle_weft_reject(
        self: &Arc<Self>,
        stream: &mut PeerStream,
        ctx: &mut PeerCtx,
        piece: u32,
        block: u32,
    ) -> Result<(), String> {
        let begin = block * BLOCK_SIZE;
        let leased = ctx.in_flight.contains(&(piece, begin))
            || ctx.weft_inflight.contains(&(piece, begin));
        let relayed = ctx.relay_requests.contains_key(&(piece, block));
        let changed =
            self.abort_weft_micro_request(ctx, piece, block, leased, relayed, "mr");
        if changed {
            let pipeline = *ctx.cell.pipeline.lock().unwrap();
            if !ctx.cell.state.lock().unwrap().choked
                && refill_due(ctx.in_flight.len(), pipeline)
            {
                self.fill_pipeline(stream, ctx).await?;
            }
        }
        Ok(())
    }

}

/// 按位图统计已完成字节（可选按所需片掩码与文件选择收缩口径）。
///
/// 进度上报的唯一真相源是 piece 位图（每位置位前必经 SHA-1 校验 +
/// 落盘）；`done_bytes` 只做位图的缓存镜像，由落盘/续传/选片路径
/// 用本函数重算。此前用 `fetch_add` 逐片累加的计数器曾观测到与
/// 位图/磁盘实测背离（进度虚报，见 ANALYSIS_BT_SPEED.md 第六节）。
///
/// 口径与 `total_bytes` 严格配对：
/// - `selected = None`（全量下载）：总量 = 全部**内容**文件长度，已完成 =
///   每个已完成片的片长之和（非末片恒为 piece_length，末片查布局）；
/// - `selected = Some`（勾选部分文件）：总量 = 所选文件长度之和，已完成
///   只累计「已完成片落在所选文件内的段长」——跨选/未选边界的片必须
///   按段长归属拆分，否则未选文件一侧的字节会混入分子，出现
///   completedLength > totalLength 的 >100% 进度（曾观测到 100.08%）。
///
/// **BEP 47 对齐填充（padding）两侧都不计**：它的字节参与片校验、占全局
/// 偏移，但不是内容。若分子算了、分母没算（或反过来），进度会漂到
/// 100% 上下，所以这里与 [`PieceLayout::selected_length`] 必须同口径 ——
/// 后者已经排除了 padding，这里也要排除。
fn done_bytes_of(
    store: &PieceStore,
    wanted: Option<&PieceMap>,
    selected: Option<&[usize]>,
) -> u64 {
    let count = store.piece_count();
    if count == 0 {
        return 0;
    }
    let has_padding = store.layout().files.iter().any(|f| f.is_padding);
    if selected.is_none() && !has_padding {
        // 全量快路径：不查文件布局（避免每片重算 total_length 的
        // O(片数×文件数) 开销）。无 padding 时按片累加与按文件归属等价。
        let piece_length = store.layout().piece_length;
        let last = count - 1;
        let mut n = 0u64;
        for i in 0..count {
            let wanted_i = wanted.is_none_or(|m| m.is_set(i));
            if wanted_i && store.have_piece(i) {
                n += if i == last {
                    store.piece_len(i)
                } else {
                    piece_length
                };
            }
        }
        return n;
    }
    // 按段长归属统计（O(片数 + 文件数)）：padding 文件与未选文件的字节
    // 一律不计入分子。
    let set: Option<HashSet<usize>> = selected.map(|s| s.iter().copied().collect());
    let layout = store.layout();
    let per_file = layout.files_done_bytes(|i| wanted.is_none_or(|m| m.is_set(i)) && store.have_piece(i));
    per_file
        .iter()
        .enumerate()
        .filter(|(i, _)| {
            !layout.files[*i].is_padding && set.as_ref().is_none_or(|set| set.contains(i))
        })
        .map(|(_, v)| *v)
        .sum()
}

/// 已有文件校验结果：从磁盘实际读回并通过 SHA-1 的片。
#[derive(Debug, Default)]
struct ExistingVerification {
    bitfield: Vec<u8>,
    bytes: u64,
    pieces: u32,
}

/// 已有数据校验的实时进度（无锁原子计数，供预览轮询与任务状态读取）。
///
/// `checked` 是已处理的片/字节（含校验失败与磁盘未覆盖的片），
/// `verified` 是通过 SHA-1 的部分；前者用于进度条，后者用于"已验证大小"。
#[derive(Debug, Default)]
pub struct VerifyProgress {
    total_bytes: AtomicU64,
    checked_bytes: AtomicU64,
    total_pieces: AtomicU32,
    checked_pieces: AtomicU32,
    verified_bytes: AtomicU64,
    verified_pieces: AtomicU32,
    /// 逐文件进度（校验开始时按种子文件顺序建立）。
    files: Mutex<Option<Arc<FileVerifyProgress>>>,
}

/// 逐文件校验进度（文件内字节口径；`exists=false` 表示磁盘上没有该文件）。
#[derive(Debug, Default)]
struct FileVerifyProgress {
    lengths: Vec<u64>,
    exists: Vec<bool>,
    checked: Vec<AtomicU64>,
    verified: Vec<AtomicU64>,
}

impl FileVerifyProgress {
    fn new(lengths: Vec<u64>, exists: Vec<bool>) -> Self {
        let count = lengths.len();
        Self {
            lengths,
            exists,
            checked: (0..count).map(|_| AtomicU64::new(0)).collect(),
            verified: (0..count).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn record_segments(&self, segments: &[(usize, u64, u64)], verified: bool) {
        for (fi, _, len) in segments {
            if let Some(v) = self.checked.get(*fi) {
                v.fetch_add(*len, Ordering::Relaxed);
            }
            if verified {
                if let Some(v) = self.verified.get(*fi) {
                    v.fetch_add(*len, Ordering::Relaxed);
                }
            }
        }
    }

    fn snapshots(&self) -> Vec<FileVerifySnapshot> {
        (0..self.lengths.len())
            .map(|i| FileVerifySnapshot {
                length: self.lengths[i],
                exists: self.exists.get(i).copied().unwrap_or(false),
                checked_bytes: self.checked[i].load(Ordering::Relaxed),
                verified_bytes: self.verified[i].load(Ordering::Relaxed),
            })
            .collect()
    }
}

/// 单个文件的校验进度快照。
#[derive(Debug, Default, Clone)]
pub struct FileVerifySnapshot {
    pub length: u64,
    pub exists: bool,
    pub checked_bytes: u64,
    pub verified_bytes: u64,
}

/// [`VerifyProgress`] 的一次性快照。
#[derive(Debug, Default, Clone)]
pub struct VerifyProgressSnapshot {
    pub total_bytes: u64,
    pub checked_bytes: u64,
    pub total_pieces: u32,
    pub checked_pieces: u32,
    pub verified_bytes: u64,
    pub verified_pieces: u32,
    pub files: Vec<FileVerifySnapshot>,
}

impl VerifyProgress {
    fn reset(
        &self,
        total_bytes: u64,
        total_pieces: u32,
        files: Option<Arc<FileVerifyProgress>>,
    ) {
        self.total_bytes.store(total_bytes, Ordering::Relaxed);
        self.checked_bytes.store(0, Ordering::Relaxed);
        self.total_pieces.store(total_pieces, Ordering::Relaxed);
        self.checked_pieces.store(0, Ordering::Relaxed);
        self.verified_bytes.store(0, Ordering::Relaxed);
        self.verified_pieces.store(0, Ordering::Relaxed);
        *self.files.lock().unwrap() = files;
    }

    fn record(&self, piece_len: u64, verified: bool) {
        self.checked_bytes.fetch_add(piece_len, Ordering::Relaxed);
        self.checked_pieces.fetch_add(1, Ordering::Relaxed);
        if verified {
            self.verified_bytes.fetch_add(piece_len, Ordering::Relaxed);
            self.verified_pieces.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> VerifyProgressSnapshot {
        let files = self.files.lock().unwrap().clone();
        VerifyProgressSnapshot {
            total_bytes: self.total_bytes.load(Ordering::Relaxed),
            checked_bytes: self.checked_bytes.load(Ordering::Relaxed),
            total_pieces: self.total_pieces.load(Ordering::Relaxed),
            checked_pieces: self.checked_pieces.load(Ordering::Relaxed),
            verified_bytes: self.verified_bytes.load(Ordering::Relaxed),
            verified_pieces: self.verified_pieces.load(Ordering::Relaxed),
            files: files.map(|f| f.snapshots()).unwrap_or_default(),
        }
    }
}

/// 添加任务时的"已有数据"预览（只读，不建目录、不写盘）。
#[derive(Debug, Default, Clone)]
pub struct ExistingDataPreview {
    /// 种子总长度（全部文件）。
    pub total_bytes: u64,
    /// 数据目录里是否已有非空文件（false 时校验结果恒为空）。
    pub has_existing_data: bool,
    /// 已通过 SHA-1 的字节数。
    pub verified_bytes: u64,
    /// 已通过 SHA-1 的片数。
    pub verified_pieces: u32,
    /// 逐文件已验证字节数（与种子文件顺序一致）。
    pub file_verified: Vec<u64>,
    /// 逐文件在磁盘上是否存在（不存在/空文件为 false）。
    pub file_exists: Vec<bool>,
    /// 逐片校验通过位图（wire 字节序，与续传控制文件同一格式）。
    pub verified_bitfield: Vec<u8>,
}

/// 预览 `<dir>` 下某个种子的已有数据：逐片读盘校验，返回可继承的字节。
///
/// **只读**：不创建目录/文件，不做任何写入。大文件哈希耗时较长，
/// 调用方应放在阻塞线程上执行；`progress` 用于实时上报已处理字节。
pub fn preview_existing_data(
    dir: &Path,
    meta: &TorrentMeta,
    progress: Option<&VerifyProgress>,
) -> ExistingDataPreview {
    let files: Vec<(Vec<String>, u64)> = meta
        .info
        .files
        .iter()
        .map(|f| (f.path.clone(), f.length))
        .collect();
    let layout = PieceLayout::new(meta.info.piece_length, files)
        .with_multi_file(meta.info.multi_file);
    let total_bytes = layout.total_length();
    let file_count = layout.files.len();
    let paths = layout_paths(dir, &meta.info.name, &layout);
    let file_exists = file_exists_flags(&paths, &layout);
    if !has_existing_data(dir, &meta.info.name, &layout) {
        return ExistingDataPreview {
            total_bytes,
            has_existing_data: false,
            file_verified: vec![0; file_count],
            file_exists,
            ..Default::default()
        };
    }
    let check = verify_existing_files_blocking(
        dir.to_path_buf(),
        meta.info.name.clone(),
        layout.clone(),
        meta.info.pieces.clone(),
        None,
        None,
        progress,
    );
    let file_verified = layout.files_done_bytes(|i| {
        let bit = i as usize;
        check
            .bitfield
            .get(bit / 8)
            .is_some_and(|b| b & (0x80u8 >> (bit % 8)) != 0)
    });
    ExistingDataPreview {
        total_bytes,
        has_existing_data: true,
        verified_bytes: check.bytes,
        verified_pieces: check.pieces,
        file_verified,
        file_exists,
        verified_bitfield: check.bitfield,
    }
}

/// 数据目录里是否已有该种子的非空文件（只做 stat，不读内容）。
pub fn torrent_has_existing_data(dir: &Path, meta: &TorrentMeta) -> bool {
    let files: Vec<(Vec<String>, u64)> = meta
        .info
        .files
        .iter()
        .map(|f| (f.path.clone(), f.length))
        .collect();
    let layout = PieceLayout::new(meta.info.piece_length, files)
        .with_multi_file(meta.info.multi_file);
    has_existing_data(dir, &meta.info.name, &layout)
}

/// 读取 `<dir>/<hex(infohash)>.torrent`（磁力添加时预览已有数据）。
///
/// 文件不存在、解析失败或 info_hash 对不上都返回 None。
pub fn load_saved_torrent(dir: &Path, info_hash: &[u8; 20]) -> Option<TorrentMeta> {
    let path = dir.join(format!("{}.torrent", hex::encode(info_hash)));
    let bytes = std::fs::read(path).ok()?;
    let meta = xfer_bencode::parse_torrent(&bytes).ok()?;
    (meta.info_hash == *info_hash).then_some(meta)
}

/// 按布局生成每个文件的落盘路径（单文件为 `<dir>/<name>`）。
fn layout_paths(dir: &Path, name: &str, layout: &PieceLayout) -> Vec<PathBuf> {
    let base = dir.join(name);
    if layout.is_single_file() {
        return vec![base];
    }
    layout
        .files
        .iter()
        .map(|f| base.join(f.path.iter().collect::<PathBuf>()))
        .collect()
}

/// 每个文件在磁盘上是否“有数据”（不存在或空文件为 false；种子声明为 0 字节的算存在）。
fn file_exists_flags(paths: &[PathBuf], layout: &PieceLayout) -> Vec<bool> {
    paths
        .iter()
        .enumerate()
        .map(|(i, path)| {
            let expected = layout.files.get(i).map(|f| f.length).unwrap_or(0);
            if expected == 0 {
                return true;
            }
            std::fs::metadata(path).map(|m| m.len() > 0).unwrap_or(false)
        })
        .collect()
}

/// 数据目录里是否已经有该种子的非空文件（单文件或多文件布局）。
fn has_existing_data(dir: &Path, name: &str, layout: &PieceLayout) -> bool {
    let base = dir.join(name);
    if layout.is_single_file() {
        return std::fs::metadata(&base).map(|m| m.len() > 0).unwrap_or(false);
    }
    layout.files.iter().any(|f| {
        let path = base.join(f.path.iter().collect::<PathBuf>());
        std::fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false)
    })
}

/// 逐片读取磁盘已有文件并校验 SHA-1。
///
/// 只校验**所需片**（文件选择掩码）且所有分段都被现有文件长度完全覆盖的片；
/// 缺文件、短文件、跨文件分段不完整都按未完成处理。这样已有的一半数据
/// 可以直接继承，损坏/空洞片仍会重新下载。运行在 `spawn_blocking` 上，
/// 避免大种子哈希阻塞 async 运行时。
fn verify_existing_files_blocking(
    dir: PathBuf,
    name: String,
    layout: PieceLayout,
    hashes: Vec<[u8; 20]>,
    wanted: Option<PieceMap>,
    selected: Option<&[usize]>,
    progress: Option<&VerifyProgress>,
) -> ExistingVerification {
    let count = layout.piece_count();
    if count == 0 || hashes.len() != count as usize {
        return ExistingVerification::default();
    }
    let paths: Arc<[PathBuf]> = layout_paths(&dir, &name, &layout).into();
    let exists = file_exists_flags(&paths, &layout);
    let lengths: Vec<u64> = layout.files.iter().map(|f| f.length).collect();
    let file_progress = Arc::new(FileVerifyProgress::new(lengths, exists));
    let selected_set: Option<HashSet<usize>> =
        selected.map(|s| s.iter().copied().collect());

    let mut total_bytes = 0u64;
    let mut total_pieces = 0u32;
    for idx in 0..count {
        if wanted.as_ref().is_some_and(|m| !m.is_set(idx)) {
            continue;
        }
        total_bytes += layout.piece_len(idx);
        total_pieces += 1;
    }
    if let Some(p) = progress {
        p.reset(
            total_bytes,
            total_pieces,
            Some(file_progress.clone()),
        );
    }

    // 按片分段并行：每个线程拿一段**连续**片号，读盘尽量顺序、哈希互不等待。
    // 文件句柄按需打开并做小缓存（pread/seek_read 带偏移，不依赖游标）：
    // 种子文件可能成千上万个，一次性全开会触顶进程 FD 限制——后面的文件
    // 被当成缺失，表现为"明明下完了却只校验出一小部分"。
    let workers = verify_workers(count, total_bytes);
    let chunk = count.div_ceil(workers as u32);
    let wanted_ref = wanted.as_ref();
    let verified: Mutex<Vec<u32>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for worker in 0..workers {
            let verified = &verified;
            let layout = &layout;
            let hashes = &hashes;
            let paths = paths.clone();
            let file_progress = file_progress.clone();
            let selected_set = selected_set.as_ref();
            scope.spawn(move || {
                let start = worker as u32 * chunk;
                let end = (start + chunk).min(count);
                let mut cache = VerifyFileCache::new(paths, 8);
                let mut local = Vec::new();
                let mut buf = Vec::new();
                for idx in start..end {
                    if wanted_ref.is_some_and(|m| !m.is_set(idx)) {
                        continue;
                    }
                    let len = layout.piece_len(idx);
                    let segments = layout.piece_segments(idx);
                    let covered = read_piece_into(&mut cache, layout, idx, &mut buf);
                    let mut ok = covered && verify_piece(&buf, &hashes[idx as usize]);
                    if !covered {
                        // 只选了部分文件时，跨选/未选文件边界的片在未选文件一侧
                        // 没有句柄、不会落盘（PieceStore 不为未选文件建文件）。
                        // 这类片无法独立重算整片 SHA-1，只能要求已选文件一侧
                        // 被磁盘长度完整覆盖；否则每次重新添加任务都会把该边界片
                        // 判成未完成，进度退到 99.9x% 并反复重下同一片。
                        // 如果整片可读但哈希不符（真正损坏），仍按失败处理。
                        ok = selected_set.is_some_and(|set| {
                            boundary_piece_selected_covered(&mut cache, &segments, set)
                        });
                    }
                    if ok {
                        local.push(idx);
                    }
                    file_progress.record_segments(&segments, ok);
                    if let Some(p) = progress {
                        p.record(len, ok);
                    }
                }
                verified.lock().unwrap().extend(local);
            });
        }
    });

    let verified = verified.into_inner().unwrap();
    let mut bitfield = vec![0u8; (count as usize).div_ceil(8)];
    let mut bytes = 0u64;
    for idx in &verified {
        bitfield[*idx as usize / 8] |= 0x80u8 >> (*idx % 8);
        bytes += layout.piece_len(*idx);
    }
    ExistingVerification {
        bitfield,
        bytes,
        pieces: verified.len() as u32,
    }
}

/// 校验并行度：小数据单线程；大数据按 CPU 核数（上限 8，避免磁盘随机读打满）。
fn verify_workers(count: u32, total_bytes: u64) -> usize {
    if count < 4 || total_bytes < 2 * 1024 * 1024 {
        return 1;
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(2, 8)
        .min(count as usize)
}

/// 边界片是否可仅按已选文件覆盖判定：所有已选文件分段都必须存在且长度足够，
/// 同时至少有一个未选文件分段缺失（否则不会走到这里）；没有选中任何分段则返回 false。
fn boundary_piece_selected_covered(
    cache: &mut VerifyFileCache,
    segments: &[(usize, u64, u64)],
    selected: &HashSet<usize>,
) -> bool {
    let mut has_selected = false;
    let mut has_missing_unselected = false;
    for &(fi, off, len) in segments {
        let is_selected = selected.contains(&fi);
        match cache.file(fi, off + len) {
            Some(_) => {
                if is_selected {
                    has_selected = true;
                }
            }
            None => {
                if is_selected {
                    return false;
                }
                has_missing_unselected = true;
            }
        }
    }
    has_selected && has_missing_unselected
}

/// 读取一片的完整内容（跨文件分段按顺序拼接）。任一文件缺失/短于分段
/// 或读盘失败都返回 false（该片按未完成处理）。
fn read_piece_into(
    cache: &mut VerifyFileCache,
    layout: &PieceLayout,
    idx: u32,
    buf: &mut Vec<u8>,
) -> bool {
    buf.clear();
    let need = layout.piece_len(idx) as usize;
    buf.reserve(need);
    for (fi, off, len) in layout.piece_segments(idx) {
        let pos = buf.len();
        buf.resize(pos + len as usize, 0);
        let Some(file) = cache.file(fi as usize, off + len) else {
            return false;
        };
        if read_exact_at(file, &mut buf[pos..], off).is_err() {
            return false;
        }
    }
    buf.len() == need
}

/// 校验用的按需文件句柄缓存（每个工作线程独立）。
///
/// 只保留最近用到的少量句柄：种子可能有成千上万个文件，一次性全开会
/// 触顶进程 FD 限制，后续文件被当成缺失、校验结果偏小。连续片号通常
/// 落在同一个文件里，`limit=8` 足够避免反复开关同一文件。
struct VerifyFileCache {
    paths: Arc<[PathBuf]>,
    handles: HashMap<usize, (File, u64)>,
    order: VecDeque<usize>,
    limit: usize,
}

impl VerifyFileCache {
    fn new(paths: Arc<[PathBuf]>, limit: usize) -> Self {
        Self {
            paths,
            handles: HashMap::new(),
            order: VecDeque::new(),
            limit: limit.max(1),
        }
    }

    fn file(&mut self, fi: usize, need: u64) -> Option<&File> {
        if let Some((_, len)) = self.handles.get(&fi) {
            if *len < need {
                return None;
            }
            return self.handles.get(&fi).map(|(f, _)| f);
        }
        let path = self.paths.get(fi)?;
        let len = std::fs::metadata(path).ok()?.len();
        if len < need {
            return None;
        }
        let file = File::open(&path).ok()?;
        if self.handles.len() >= self.limit {
            if let Some(old) = self.order.pop_front() {
                self.handles.remove(&old);
            }
        }
        self.handles.insert(fi, (file, len));
        self.order.push_back(fi);
        self.handles.get(&fi).map(|(f, _)| f)
    }
}

/// 带偏移的精确读（不移动共享文件句柄的游标，多线程可同时读同一文件）。
#[cfg(unix)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.read_at(buf, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = file.try_clone()?;
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)
}

/// 从续传控制文件恢复已完成片位图。
///
/// 只信任「片的字节区间被磁盘现有长度完全覆盖」的位——
/// 防御控制文件写入后文件被截断/部分删除的情形。
/// 成功恢复（至少一片）时应用到 store 并返回 true。
fn restore_resume(
    ctrl: &Path,
    info_hash: &[u8; 20],
    dir: &Path,
    name: &str,
    store: &mut PieceStore,
) -> bool {
    let count = store.piece_count();
    let Some(mut bf) = crate::resume::load(ctrl, info_hash, count) else {
        return false;
    };
    // 各文件现有磁盘长度
    let opened: HashSet<usize> = store.opened_indices().into_iter().collect();
    if opened.is_empty() {
        return false;
    }
    let layout = store.layout();
    let single = layout.is_single_file();
    let base = dir.join(name);
    let lens: Vec<u64> = layout
        .files
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let path = if single && i == 0 {
                base.clone()
            } else {
                base.join(f.path.iter().collect::<PathBuf>())
            };
            std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0)
        })
        .collect();
    // 全局健全性（unix）：位图隐含的已完成字节不得显著超过磁盘实际
    // 占用。稀疏/被外部替换的数据文件逻辑长度虚高，若磁盘占用远低于
    // 位图隐含字节，说明这些片的数据并未真正在盘上（崩溃未回写、
    // 文件被外部替换），整份位图作废、按全量重下处理（宁多下不播坏）。
    #[cfg(unix)]
    {
        // 只统计已选/已打开文件一侧的字节：跨选/未选文件边界的片，
        // 未选文件一侧不落盘，按整片长度会虚高 implied 触发误判。
        let per_file = layout
            .files_done_bytes(|idx| bf[idx as usize / 8] & (0x80u8 >> (idx % 8)) != 0);
        let implied: u64 = per_file
            .iter()
            .enumerate()
            .filter(|(fi, _)| opened.contains(fi))
            .map(|(_, bytes)| *bytes)
            .sum();
        if implied > 0 {
            let on_disk: u64 = layout
                .files
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    let path = if single && i == 0 {
                        base.clone()
                    } else {
                        base.join(f.path.iter().collect::<PathBuf>())
                    };
                    xfer_storage::size_on_disk(&path).unwrap_or(0)
                })
                .sum();
            if (on_disk as f64) < implied as f64 * 0.85 {
                tracing::warn!(
                    implied, on_disk, count,
                    "续传控制文件与磁盘占用不符（数据可能稀疏或被替换），放弃恢复改为全量重下"
                );
                return false;
            }
        }
    }
    // 掩码：未完全覆盖的位清除
    let mut restored = 0u32;
    for idx in 0..count {
        let byte = (idx / 8) as usize;
        let mask = 0x80u8 >> (idx % 8);
        if bf[byte] & mask == 0 {
            continue;
        }
        // 只要求已选/已打开文件一侧被磁盘长度覆盖：跨选/未选文件边界
        // 的片，未选文件一侧本来就不创建、不落盘，若要求其覆盖会误清
        // 该片（表现为暂停后恢复进度退回 99.x%）。
        let covered = layout
            .piece_segments(idx)
            .iter()
            .all(|&(fi, off, len)| !opened.contains(&fi) || lens[fi] >= off + len);
        if covered {
            restored += 1;
        } else {
            bf[byte] &= !mask;
        }
    }
    if restored == 0 {
        return false;
    }
    store.set_bitfield(&bf);
    tracing::info!(pieces = restored, count, "续传控制文件恢复已完成片");
    true
}

impl PeerCtx {
    fn new(cell: Arc<PeerCell>, buffered_gauge: Arc<AtomicU64>) -> Self {
        Self {
            cell,
            buffered_gauge,
            in_flight: HashSet::new(),
            block_buf: HashMap::new(),
            buffered: HashSet::new(),
            weft_inflight: HashSet::new(),
            weft_micro_backoff_until: None,
            relay_requests: HashMap::new(),
            relay_have: HashMap::new(),
            stale_count: 0,
            choked_since: None,
        }
    }
}

/// 绑定 BT TCP 监听 socket（返回 1~2 个：双栈 + 按需的纯 IPv4）。
///
/// - 先绑 `[::]`：macOS / Linux 默认 `IPV6_V6ONLY=0`，一个双栈 socket
///   同时收 IPv6 与 IPv4-mapped 连接；
/// - 再试 `0.0.0.0` 同端口：`IPV6_V6ONLY=1` 的系统（如 Windows 默认）下
///   `[::]` 不收 IPv4 报文，缺这个监听就丢掉全部 IPv4 入站；双栈已覆盖
///   IPv4 时该绑定返回 EADDRINUSE，属预期（只记 debug）；
/// - 无 IPv6 的机器上 `[::]` 绑定失败，只剩纯 IPv4 监听（与旧行为一致）；
/// - 请求端口被占用时用系统分配端口重试一次，保证任务仍可启动。
///
/// 用 `SocketAddr` 而不是 `("[::]", port)` 元组绑定：元组的 host 会先按
/// IPv4/IPv6 字面量解析，`"[::]"` 带方括号解析失败后落入 DNS 解析，
/// macOS 上直接报 "nodename nor servname provided"。
async fn bind_bt_listeners(port: u16) -> Result<Vec<TcpListener>, String> {
    let mut last_err = String::new();
    let mut candidates = vec![port];
    if port != 0 {
        candidates.push(0);
    }
    for candidate in candidates {
        let mut bound: Vec<TcpListener> = Vec::new();
        let v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), candidate);
        match TcpListener::bind(v6).await {
            Ok(l) => bound.push(l),
            Err(e) => {
                tracing::debug!(addr = %v6, error = %e, "BT 监听 IPv6 绑定失败");
                last_err = e.to_string();
            }
        }
        // 纯 IPv4 监听与已绑定的双栈 socket 同端口（端口 0 时取实际分配值）
        let v4_port = bound
            .first()
            .and_then(|l| l.local_addr().ok())
            .map(|a| a.port())
            .unwrap_or(candidate);
        let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), v4_port);
        match TcpListener::bind(v4).await {
            Ok(l) => bound.push(l),
            Err(e) => {
                tracing::debug!(addr = %v4, error = %e, "BT 监听 IPv4 绑定跳过（多为双栈已覆盖）");
                if bound.is_empty() {
                    last_err = e.to_string();
                }
            }
        }
        if !bound.is_empty() {
            if candidate != port {
                tracing::warn!(
                    port,
                    error = %last_err,
                    "配置的 BT 监听端口不可用，回退系统分配端口"
                );
            }
            return Ok(bound);
        }
    }
    Err(format!("BT 监听端口绑定失败: {last_err}"))
}

/// 入站连接源地址规范化：双栈监听/收发路径上的 IPv4 对端是 v4-mapped
/// 形式（`::ffff:a.b.c.d`），统一还原为 IPv4。
fn canonical_peer_addr(addr: SocketAddr) -> SocketAddr {
    match addr {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() {
            Some(v4) => SocketAddr::new(IpAddr::V4(v4), v6.port()),
            None => addr,
        },
        v4 => v4,
    }
}

/// 解析 UDP tracker URL（`udp://host:port[/path]` → SocketAddr）。
///
/// 真实种子的 udp:// URL 几乎都带路径后缀（如
/// `udp://tracker.example.com:6969/announce`）且 host 多为域名；
/// 仅接受 `IP:port` 字面量会导致这些 tracker 全部被静默跳过（零 peer）。
/// BEP 15 compact peers 仅 IPv4，DNS 解析优先取 IPv4 结果。
async fn resolve_udp_tracker_url(url: &str) -> Option<SocketAddr> {
    let rest = url.strip_prefix("udp://")?;
    let hostport = rest.split('/').next()?;
    if hostport.is_empty() {
        return None;
    }
    if let Ok(addr) = hostport.parse::<SocketAddr>() {
        return Some(addr);
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(hostport).await.ok()?.collect();
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .copied()
        .or_else(|| addrs.first().copied())
}

/// 对端客户端描述（PeerInfo.client）：BEP 10 扩展握手自报的 "v"
/// 优先（如 "qBittorrent/4.6.0"），否则退回 peer_id 前缀解析
/// （带版本号，如 "qBittorrent 4.5.7"）。
fn peer_client_desc(st: &PeerState) -> String {
    if let Some(v) = &st.client_version {
        return v.clone();
    }
    client_name_from_peer_id(st.peer_id)
}

/// 读取某地址的拨号失败展示统计（tcp, utp, udp 打洞）。
fn fail_stats_of(
    stats: &Mutex<HashMap<SocketAddr, (u32, u32, u32)>>,
    addr: &SocketAddr,
) -> (u32, u32, u32) {
    stats.lock().unwrap().get(addr).copied().unwrap_or((0, 0, 0))
}

/// 当前 Unix 毫秒（getPeers 展示速率的采样时间戳）。
fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 对端下载进度百分比（PeerInfo.progress）。
///
/// - 对端是 seed（HaveAll/完成）→ 100；
/// - 位图已知（片数 > 0）→ done/count 百分比；
/// - 磁力元数据未就绪（位图 0 片）→ None（前端显示 "-"）。
fn peer_progress(st: &PeerState) -> Option<f32> {
    if st.is_seed {
        return Some(100.0);
    }
    let total = st.have.count();
    if total == 0 {
        return None;
    }
    Some(st.have.done_count() as f32 / total as f32 * 100.0)
}

/// 字节序列 → 小写十六进制（aria2 bitfield 兼容编码）。
fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// 对端位图 → hex（seed 填全 1 位图；`store_pieces` 为本端已知片数，
/// 用于 seed 在本端元数据尚未就绪时仍能产出正确长度的全 1 位图）。
fn peer_bitfield_hex_with(st: &PeerState, store_pieces: u32) -> String {
    if st.is_seed {
        let count = st.have.count().max(store_pieces);
        let mut full = PieceMap::new(count);
        full.set_all();
        return hex_encode(&full.to_bitfield());
    }
    hex_encode(&st.have.to_bitfield())
}

/// 对端位图 → hex（无本端片数上下文，seed 用对端自身位图长度）。
fn peer_bitfield_hex(st: &PeerState) -> String {
    peer_bitfield_hex_with(st, 0)
}

/// Azureus 前缀的版本段解析：`-qB4570-` → "4.5.7"。
/// 每字节一个数字（BEP 20），尾零省略。
fn azureus_version(b: &[u8]) -> Option<String> {
    if b.len() < 4 || !b[..4].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let digits: Vec<u32> = b[..4].iter().map(|&d| (d - b'0') as u32).collect();
    // 去掉尾部零（4.5.7.0 → 4.5.7；2.0.0.0 → 2）
    let mut end = digits.len();
    while end > 1 && digits[end - 1] == 0 {
        end -= 1;
    }
    let parts: Vec<String> = digits[..end].iter().map(|d| d.to_string()).collect();
    Some(parts.join("."))
}

/// 从 peer_id 解析 BT 客户端名称与版本（Azureus 风格前缀 `-XX####-`）。
///
/// 常见前缀映射参考 BEP 20 及各客户端文档；版本号取前缀中的 4 位数字。
fn client_name_from_peer_id(peer_id: Option<PeerId>) -> String {
    let Some(pid) = peer_id else {
        return String::new();
    };
    let b = &pid.0;
    // Azureus 风格：-XX####-  (2 字母 + 4 数字 + '-')
    if b.len() >= 8 && b[0] == b'-' && b[7] == b'-' {
        let code = &b[1..3];
        let name = match code {
            b"AZ" => "Azureus",
            b"BT" => "BitTorrent",
            b"qB" => "qBittorrent",
            b"TR" => "Transmission",
            b"UT" => "uTorrent",
            b"UM" => "uTorrent Mac",
            b"DE" => "Deluge",
            b"XL" => "Xunlei",
            b"XR" => "XferRust",
            b"lt" => "libtorrent (Rasterbar)",
            b"LT" => "libtorrent (Arvid)",
            b"BC" => "BitComet",
            b"BJ" => "BitJuggler",
            b"BM" => "BitMagnet",
            b"BO" => "BitOrb",
            b"BP" => "BitTorrent Pro",
            b"BS" => "BTSlave",
            b"BX" => "Bittorrent X",
            b"CB" => "Shareaza Plus",
            b"CO" => "Coincidence",
            b"CT" => "CTorrent",
            b"DP" => "Propagate Data Client",
            b"EB" => "EBit",
            b"FC" => "FileCroc",
            b"FG" => "FlashGet",
            b"FL" => "Folx",
            b"FT" => "FoxTorrent",
            b"FX" => "FreeBox BitTorrent",
            b"GS" => "BT Next",
            b"HK" => "Hekate",
            b"HL" => "Halite",
            b"HN" => "Hydranode",
            b"IL" => "ILCorum",
            b"JS" => "Justseed.it",
            b"JT" => "JavaTorrent",
            b"KG" => "KGet",
            b"KT" => "KTorrent",
            b"LC" => "LeechCraft",
            b"LH" => "LH-ABC",
            b"LP" => "Lphant",
            b"MK" => "Meerkat",
            b"MO" => "MonoTorrent",
            b"MP" => "MooPolice",
            b"MR" => "Miro",
            b"MT" => "MoonlightTorrent",
            b"NB" => "Net::BitTorrent",
            b"NE" => "BT Next",
            b"NX" => "Net Transport",
            b"OS" => "OspreyPermaseed",
            b"OT" => "OmegaTorrent",
            b"PB" => "Protocol::BitTorrent",
            b"PD" => "Pando",
            b"PE" => "PicoTorrent",
            b"PT" => "BT Next",
            b"QD" => "QQDownload",
            b"RT" => "Retriever",
            b"RZ" => "RezTorrent",
            b"SD" => "Thunder",
            b"SM" => "SoMud",
            b"SP" => "BitSpirit",
            b"SS" => "SwarmScope",
            b"ST" => "SymTorrent",
            b"st" => "sharktorrent",
            b"SZ" => "Shareaza",
            b"TB" => "Torch",
            b"TG" => "Tuge",
            b"TK" => "TorrentKeeper",
            b"TL" => "Tlcn",
            b"TN" => "TorrentDotNET",
            b"TS" => "Torrentstorm",
            b"TT" => "TuoTu",
            b"UE" => "uTorrent Embedded",
            b"UL" => "uLeecher",
            b"VG" => "Vagaa",
            b"WD" => "WebTorrent",
            b"WT" => "BitLet",
            b"WW" => "WebTorrent",
            b"WY" => "FireTorrent",
            b"XS" => "XSwifter",
            b"XT" => "XanTorrent",
            b"XX" => "Xtorrent",
            b"ZT" => "ZipTorrent",
            _ => "",
        };
        if !name.is_empty() {
            // Transmission 特殊：4 位数字是 major(2).minor(1).patch(1)，
            // 如 -TR0403- → 4.0.3（major 前导零省略）
            if code == b"TR" && b[3..7].iter().all(u8::is_ascii_digit) {
                let major = (b[3] - b'0') as u32 * 10 + (b[4] - b'0') as u32;
                let minor = (b[5] - b'0') as u32;
                let patch = (b[6] - b'0') as u32;
                return format!("{name} {major}.{minor}.{patch}");
            }
            // 版本段在 b[3..7]（如 -qB4570- → 4.5.7）
            if let Some(v) = azureus_version(&b[3..]) {
                return format!("{name} {v}");
            }
            return name.to_string();
        }
        // 未知前缀：显示原始 2 字母代码（带版本，若可解析）
        let code_str = String::from_utf8_lossy(code).to_string();
        if let Some(v) = azureus_version(&b[3..]) {
            return format!("Unknown({code_str} {v})");
        }
        return format!("Unknown({code_str})");
    }
    // Shadow's 风格：前 6 字节为大写 ASCII 客户端名
    if b.len() >= 6 && b[0].is_ascii_uppercase() {
        let name = String::from_utf8_lossy(&b[..6]);
        let name = name.trim_end();
        if !name.is_empty() {
            return name.to_string();
        }
    }
    String::new()
}

/// 判断地址是否不可路由（unspecified/broadcast），应从 peer 队列中过滤。
/// 注意：回环和私有地址在本地 BT 场景中可能有效，不全局过滤。
fn is_unroutable(addr: &SocketAddr) -> bool {
    let ip = addr.ip();
    match ip {
        std::net::IpAddr::V4(v4) => v4.is_unspecified() || v4.is_broadcast(),
        std::net::IpAddr::V6(v6) => v6.is_unspecified(),
    }
}

/// 判断地址是否为回环地址（PEX 通告中应过滤，避免远端 peer 误连本地）。
fn is_loopback(addr: &SocketAddr) -> bool {
    addr.ip().is_loopback()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::request_blocks;
    use xfer_bencode::{bytes, encode, int, Value};

    /// 构造单文件 info 字典原始字节（piece 哈希用占位，结构合法即可）。
    fn make_info_bytes(data_len: u64) -> Vec<u8> {
        let piece_length = 16_384u64;
        let pieces_count = data_len.div_ceil(piece_length).max(1) as usize;
        let mut d = BTreeMap::new();
        d.insert(b"name".to_vec(), bytes(b"magnet-test.bin"));
        d.insert(b"piece length".to_vec(), int(piece_length as i64));
        d.insert(b"length".to_vec(), int(data_len as i64));
        d.insert(b"pieces".to_vec(), bytes(vec![0u8; pieces_count * 20]));
        encode(&Value::Dict(d))
    }

    // ---- ut_holepunch：libtorrent 标准消息编解码 ----

    /// 构造标准 IPv4 rendezvous 报文（libtorrent 线格式 8 字节）。
    fn std_v4_rendezvous(ip: [u8; 4], port: u16) -> Vec<u8> {
        let mut buf = vec![HP_RENDEZVOUS, 0];
        buf.extend_from_slice(&ip);
        buf.extend_from_slice(&port.to_be_bytes());
        buf
    }

    #[test]
    fn holepunch_rendezvous_roundtrip_ipv4() {
        let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(203, 0, 113, 7));
        let msg = HolepunchMsg::Rendezvous { ip, port: 6881 };
        let encoded = build_holepunch_msg(&msg);
        // 标准报文：IPv4 rendezvous 固定 8 字节（type + addr_type + addr + port）
        assert_eq!(encoded.len(), 8, "IPv4 rendezvous 必须是 8 字节");
        assert_eq!(parse_holepunch_msg(&encoded), msg);
        // 与手工构造的标准字节序列逐字节一致（libtorrent 兼容性）
        assert_eq!(encoded, std_v4_rendezvous([203, 0, 113, 7], 6881));
        // ip 为 4 字节裸地址而非文本
        assert!(encoded.windows(4).any(|w| w == [203, 0, 113, 7]));
    }

    #[test]
    fn holepunch_connect_roundtrip() {
        let connect = HolepunchMsg::Connect {
            ip: std::net::IpAddr::V4(std::net::Ipv4Addr::new(198, 51, 100, 9)),
            port: 51413,
        };
        let encoded = build_holepunch_msg(&connect);
        assert_eq!(encoded.len(), 8, "IPv4 connect 必须是 8 字节");
        assert_eq!(parse_holepunch_msg(&encoded), connect);
        assert_eq!(encoded[0], HP_CONNECT);
    }

    #[test]
    fn holepunch_failed_roundtrip_with_error_code() {
        let failed = HolepunchMsg::Failed {
            ip: std::net::IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 3)),
            port: 6881,
            err_code: HP_ERR_NOT_CONNECTED,
        };
        let encoded = build_holepunch_msg(&failed);
        // 标准报文：failed = 8 字节头 + 4 字节错误码 = 12 字节
        assert_eq!(encoded.len(), 12);
        // 端口在 offset 6..8，错误码在 offset 8..12（libtorrent 布局）
        assert_eq!(&encoded[6..8], &6881u16.to_be_bytes());
        assert_eq!(&encoded[8..12], &HP_ERR_NOT_CONNECTED.to_be_bytes());
        assert_eq!(parse_holepunch_msg(&encoded), failed);
    }

    #[test]
    fn holepunch_roundtrip_ipv6() {
        let ip = std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST);
        let msg = HolepunchMsg::Rendezvous { ip, port: 51413 };
        let encoded = build_holepunch_msg(&msg);
        // 标准报文：IPv6 rendezvous 固定 20 字节
        assert_eq!(encoded.len(), 20);
        assert_eq!(parse_holepunch_msg(&encoded), msg);
        let failed = HolepunchMsg::Failed {
            ip,
            port: 51413,
            err_code: HP_ERR_NO_SUPPORT,
        };
        assert_eq!(build_holepunch_msg(&failed).len(), 24);
        assert_eq!(parse_holepunch_msg(&build_holepunch_msg(&failed)), failed);
    }

    #[test]
    fn holepunch_parses_invalid_payloads_as_invalid() {
        // 空 / 截断 / 未知 msg_type / 未知 addr_type 均不得 panic，一律 Invalid
        assert_eq!(parse_holepunch_msg(b""), HolepunchMsg::Invalid);
        assert_eq!(parse_holepunch_msg(&[HP_RENDEZVOUS]), HolepunchMsg::Invalid);
        assert_eq!(
            parse_holepunch_msg(&[HP_RENDEZVOUS, 0, 1, 2, 3]), // 不足 8 字节
            HolepunchMsg::Invalid
        );
        assert_eq!(
            parse_holepunch_msg(&[99, 0, 1, 2, 3, 4, 5, 6]),
            HolepunchMsg::Invalid
        );
        assert_eq!(
            parse_holepunch_msg(&[HP_RENDEZVOUS, 7, 1, 2, 3, 4, 5, 6]),
            HolepunchMsg::Invalid
        );
        // failed 缺错误码 → Invalid
        assert_eq!(
            parse_holepunch_msg(&[HP_FAILED, 0, 1, 2, 3, 4, 5, 6]),
            HolepunchMsg::Invalid
        );
        // IPv6 截断（不足 20 字节）→ Invalid
        assert_eq!(
            parse_holepunch_msg(&[HP_CONNECT, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            HolepunchMsg::Invalid
        );
    }

    #[test]
    fn holepunch_parses_standard_client_messages() {
        // qBittorrent/Deluge（libtorrent）发来的 rendezvous 就是 8 字节裸报文：
        // type(0) + addr_type(0) + ip(203.0.113.7) + port(6881)，端口在 offset 6..8
        let msg = std_v4_rendezvous([203, 0, 113, 7], 6881);
        assert_eq!(
            parse_holepunch_msg(&msg),
            HolepunchMsg::Rendezvous {
                ip: std::net::IpAddr::V4(std::net::Ipv4Addr::new(203, 0, 113, 7)),
                port: 6881,
            }
        );
        // rendezvous/connect 带尾部补零字节也应宽容解析
        let mut padded = msg.clone();
        padded.extend_from_slice(&[0, 0, 0, 0]);
        assert_eq!(
            parse_holepunch_msg(&padded),
            parse_holepunch_msg(&msg),
            "尾部多余字节应被忽略"
        );
    }

    #[test]
    fn holepunch_invalid_msg_encodes_empty() {
        // Invalid 不参与编码（返回空体，调用方不应发送）
        assert!(build_holepunch_msg(&HolepunchMsg::Invalid).is_empty());
    }

    /// 构造测试用 PeerCell（hp_id = 对端扩展握手广告的 ut_holepunch id）。
    fn make_holepunch_cell(addr: SocketAddr, hp_id: u8) -> Arc<PeerCell> {
        Arc::new(PeerCell {
            addr,
            state: Mutex::new(PeerState {
                ut_holepunch_id: hp_id,
                ..empty_peer_state()
            }),
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
            prev_downloaded: Mutex::new(0),
            disp_prev_down: AtomicU64::new(0),
            disp_prev_up: AtomicU64::new(0),
            disp_prev_ms: AtomicU64::new(0),
            pipeline: Mutex::new(0),
            last_block_at: Mutex::new(Instant::now()),
            source: PeerSource::Incoming,
            transport: Mutex::new(TransportKind::Tcp),
            have_out_queue: Mutex::new(Vec::new()),
            ext_out_queue: Mutex::new(Vec::new()),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            out_kick: tokio::sync::Notify::new(),
            kill: CancellationToken::new(),
        })
    }

    /// 取出 cell 的扩展消息队列并解析为 HolepunchMsg 列表。
    fn drain_holepunch_queue(cell: &Arc<PeerCell>) -> Vec<HolepunchMsg> {
        cell.ext_out_queue
            .lock()
            .unwrap()
            .drain(..)
            .map(|(_, payload)| parse_holepunch_msg(&payload))
            .collect()
    }

    #[test]
    fn holepunch_relay_forwards_connect_both_ways() {
        // 标准中介语义：A 请本端介绍 B → A 收 connect(B)，B 收 connect(A)
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell(
            "203.0.113.1:30000".parse().unwrap(),
            4, // 对端（libtorrent 系）广告的 ut_holepunch ext id
        );
        let b = make_holepunch_cell("203.0.113.2:6881".parse().unwrap(), 4);
        engine.peers.write().unwrap().insert(a.addr, a.clone());
        engine.peers.write().unwrap().insert(b.addr, b.clone());

        let rp = build_holepunch_msg(&HolepunchMsg::Rendezvous {
            ip: b.addr.ip(),
            port: b.addr.port(),
        });
        engine.handle_holepunch_message(&rp, &a);

        let to_a = drain_holepunch_queue(&a);
        assert_eq!(
            to_a,
            vec![HolepunchMsg::Connect {
                ip: b.addr.ip(),
                port: b.addr.port(),
            }],
            "发起方应收到 connect（目标地址）"
        );
        let to_b = drain_holepunch_queue(&b);
        assert_eq!(
            to_b,
            vec![HolepunchMsg::Connect {
                ip: a.addr.ip(),
                port: a.addr.port(),
            }],
            "目标应收到 connect（发起方地址）"
        );
    }

    #[test]
    fn holepunch_relay_fails_when_target_unknown() {
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 4);
        engine.peers.write().unwrap().insert(a.addr, a.clone());

        let rp = build_holepunch_msg(&HolepunchMsg::Rendezvous {
            ip: "192.0.2.50".parse().unwrap(),
            port: 6881,
        });
        engine.handle_holepunch_message(&rp, &a);
        assert_eq!(
            drain_holepunch_queue(&a),
            vec![HolepunchMsg::Failed {
                ip: "192.0.2.50".parse().unwrap(),
                port: 6881,
                err_code: HP_ERR_NOT_CONNECTED,
            }],
            "目标未连接应回 failed(not_connected)"
        );
    }

    #[test]
    fn holepunch_relay_no_support_when_target_lacks_extension() {
        // 目标已连接但未广告 ut_holepunch → failed(no_support)，不转发 connect
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 4);
        let b = make_holepunch_cell("203.0.113.2:6881".parse().unwrap(), 0);
        engine.peers.write().unwrap().insert(a.addr, a.clone());
        engine.peers.write().unwrap().insert(b.addr, b.clone());

        let rp = build_holepunch_msg(&HolepunchMsg::Rendezvous {
            ip: b.addr.ip(),
            port: b.addr.port(),
        });
        engine.handle_holepunch_message(&rp, &a);
        assert_eq!(
            drain_holepunch_queue(&a),
            vec![HolepunchMsg::Failed {
                ip: b.addr.ip(),
                port: b.addr.port(),
                err_code: HP_ERR_NO_SUPPORT,
            }],
        );
        assert!(
            drain_holepunch_queue(&b).is_empty(),
            "不支持扩展的目标不应收到任何消息"
        );
    }

    #[test]
    fn holepunch_relay_no_self() {
        // 目标就是发起方自身连接 → failed(no_self)
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 4);
        engine.peers.write().unwrap().insert(a.addr, a.clone());

        let rp = build_holepunch_msg(&HolepunchMsg::Rendezvous {
            ip: a.addr.ip(),
            port: a.addr.port(),
        });
        engine.handle_holepunch_message(&rp, &a);
        assert_eq!(
            drain_holepunch_queue(&a),
            vec![HolepunchMsg::Failed {
                ip: a.addr.ip(),
                port: a.addr.port(),
                err_code: HP_ERR_NO_SELF,
            }],
        );
    }

    #[test]
    fn holepunch_ignores_peers_without_extension() {
        // 未广告 ut_holepunch 的对端发来的消息一律忽略（libtorrent 同款防线）
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 0);
        let b = make_holepunch_cell("203.0.113.2:6881".parse().unwrap(), 4);
        engine.peers.write().unwrap().insert(a.addr, a.clone());
        engine.peers.write().unwrap().insert(b.addr, b.clone());

        let rp = build_holepunch_msg(&HolepunchMsg::Rendezvous {
            ip: b.addr.ip(),
            port: b.addr.port(),
        });
        engine.handle_holepunch_message(&rp, &a);
        assert!(drain_holepunch_queue(&a).is_empty());
        assert!(drain_holepunch_queue(&b).is_empty());
    }

    #[tokio::test]
    async fn holepunch_connect_message_triggers_punch() {
        // 收到 connect → 对目标地址发起一次打洞（计数 1）
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let a = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 4);
        engine.peers.write().unwrap().insert(a.addr, a.clone());

        let target: SocketAddr = "198.51.100.9:5000".parse().unwrap();
        let connect = build_holepunch_msg(&HolepunchMsg::Connect {
            ip: target.ip(),
            port: target.port(),
        });
        engine.handle_holepunch_message(&connect, &a);
        assert_eq!(
            engine.holepunch_attempts.lock().unwrap().get(&target),
            Some(&1),
            "connect 应触发对目标的一次打洞尝试"
        );
    }

    #[tokio::test]
    async fn holepunch_rendezvous_request_targets_capable_peers_only() {
        // 发起侧：直连失败后向支持 ut_holepunch 的已连 peer 请求中介，
        // 轮数受 MAX_HOLEPUNCH_RENDEZVOUS 限制
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let capable = make_holepunch_cell("203.0.113.1:30000".parse().unwrap(), 4);
        let incapable = make_holepunch_cell("203.0.113.2:30001".parse().unwrap(), 0);
        engine
            .peers
            .write()
            .unwrap()
            .insert(capable.addr, capable.clone());
        engine
            .peers
            .write()
            .unwrap()
            .insert(incapable.addr, incapable.clone());

        let target: SocketAddr = "192.0.2.99:6881".parse().unwrap();
        engine.request_holepunch_rendezvous(&target);
        assert_eq!(
            drain_holepunch_queue(&capable),
            vec![HolepunchMsg::Rendezvous {
                ip: target.ip(),
                port: target.port(),
            }],
        );
        assert!(drain_holepunch_queue(&incapable).is_empty());

        // 第二轮允许，第三轮封顶
        engine.request_holepunch_rendezvous(&target);
        assert_eq!(drain_holepunch_queue(&capable).len(), 1);
        engine.request_holepunch_rendezvous(&target);
        assert!(
            drain_holepunch_queue(&capable).is_empty(),
            "超过 MAX_HOLEPUNCH_RENDEZVOUS 轮后不再请求"
        );
        assert_eq!(
            engine.holepunch_rp_sent.lock().unwrap().get(&target),
            Some(&3)
        );
    }

    #[test]
    fn metadata_accum_piece_count_and_assemble() {
        let mut acc = MetadataAccum::default();
        assert_eq!(acc.piece_count(), None);
        acc.expected_size = Some(METADATA_PIECE_SIZE * 2 + 10);
        assert_eq!(acc.piece_count(), Some(3));
        let p0 = vec![0u8; METADATA_PIECE_SIZE];
        let p1 = vec![1u8; METADATA_PIECE_SIZE];
        let p2 = vec![2u8; 10];
        acc.pieces.insert(0, p0.clone());
        assert!(acc.assemble().is_none()); // 未收全
        acc.pieces.insert(1, p1.clone());
        acc.pieces.insert(2, p2.clone());
        let out = acc.assemble().unwrap();
        assert_eq!(out.len(), METADATA_PIECE_SIZE * 2 + 10);
        assert_eq!(&out[..METADATA_PIECE_SIZE], &p0[..]);
        assert_eq!(&out[METADATA_PIECE_SIZE..METADATA_PIECE_SIZE * 2], &p1[..]);
    }

    #[test]
    fn extension_handshake_declares_ut_metadata() {
        let engine = TorrentEngine::new_magnet([7u8; 20], TorrentConfig::default()).unwrap();
        let hs = engine.build_extension_handshake();
        // 握手体（bencode）应包含 ut_metadata 声明
        assert!(
            hs.windows(11).any(|w| w == b"ut_metadata"),
            "扩展握手应声明 ut_metadata"
        );
        assert!(
            hs.windows(6).any(|w| w == b"ut_pex"),
            "扩展握手应声明 ut_pex"
        );
        assert!(
            hs.windows(12).any(|w| w == b"ut_holepunch"),
            "扩展握手应声明 ut_holepunch（标准打洞互通前提）"
        );
    }

    #[tokio::test]
    async fn add_peers_keeps_remote_same_listen_port_but_drops_own_loopback() {
        let engine = TorrentEngine::new_magnet([9u8; 20], TorrentConfig::default()).unwrap();
        engine.actual_listen_port.store(6881, Ordering::Relaxed);
        let remote_same_port: SocketAddr = "198.51.100.7:6881".parse().unwrap();
        let own_loopback: SocketAddr = "127.0.0.1:6881".parse().unwrap();
        let mapped_v4: SocketAddr = "[::ffff:198.51.100.8]:6881".parse().unwrap();
        engine
            .add_peers(
                vec![remote_same_port, own_loopback, mapped_v4],
                PeerSource::Tracker,
            )
            .await;
        let pending = engine.pending.lock().unwrap();
        assert!(
            pending.contains_key(&remote_same_port),
            "远端同端口 peer 不得被监听端口过滤误杀"
        );
        assert!(
            !pending.contains_key(&own_loopback),
            "本机回环同端口监听器仍应过滤"
        );
        assert!(
            pending.contains_key(&"198.51.100.8:6881".parse().unwrap()),
            "v4-mapped 应归一化为 IPv4 后保留"
        );
    }

    #[tokio::test]
    async fn take_pending_candidates_prefers_never_failed_peers() {
        let engine = TorrentEngine::new_magnet([9u8; 20], TorrentConfig::default()).unwrap();
        let dead: SocketAddr = "198.51.100.9:6881".parse().unwrap();
        let fresh: SocketAddr = "198.51.100.10:6881".parse().unwrap();
        engine.dial_failures.lock().unwrap().insert(dead, 3);
        {
            let mut pending = engine.pending.lock().unwrap();
            pending.insert(dead, PeerSource::Tracker);
            pending.insert(fresh, PeerSource::Tracker);
        }
        let taken = engine.take_pending_candidates(1);
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].0, fresh, "应以失败次数升序优先取新鲜节点");
    }

    #[tokio::test]
    async fn pex_uses_our_negotiated_ext_id_and_goes_through_add_peers() {
        use xfer_discovery::pex::{PexMessage, PexPeer};
        let engine = TorrentEngine::new_magnet([9u8; 20], TorrentConfig::default()).unwrap();
        let cell = make_holepunch_cell("203.0.113.20:30001".parse().unwrap(), 0);
        {
            let mut st = cell.state.lock().unwrap();
            st.our_ut_pex_id = 1;
            st.ut_pex_id = 7;
        }
        let new_addr: SocketAddr = "198.51.100.21:6881".parse().unwrap();
        let msg = PexMessage {
            added: vec![PexPeer {
                addr: new_addr,
                flags: 0,
            }],
            dropped: vec![],
        };
        let payload = msg.encode();
        // 对端发往其他 ext_id（例如 ut_metadata=2）不得被当成 PEX
        engine.handle_extension_message(2, &payload, &cell);
        assert!(engine.pending.lock().unwrap().is_empty());
        // 发往本端分配的 ut_pex id 才处理，且异步经过 add_peers 入池
        engine.handle_extension_message(1, &payload, &cell);
        let mut inserted = false;
        for _ in 0..50 {
            if engine.pending.lock().unwrap().contains_key(&new_addr) {
                inserted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(inserted, "PEX 新 peer 应进入 pending");
    }

    /// 构造零值 PeerState（测试用）。
    fn empty_peer_state() -> PeerState {
        let now = Instant::now();
        PeerState {
            peer_id: None,
            have: PieceMap::new(0),
            pending_bitfield: None,
            pending_haves: Vec::new(),
            pending_have_all: false,
            choked: true,
            we_interested: false,
            last_activity: now,
            is_seed: false,
            encrypted: false,
            connected_at: now,
            recent_speed: 0,
            we_choked: true,
            peer_interested: false,
            fast_extension: false,
            extended_messaging: false,
            dht_enabled: false,
            ut_pex_id: 0,
            our_ut_pex_id: 0,
            ut_metadata_id: 0,
            our_ut_metadata_id: UT_METADATA_EXT_ID,
            ut_holepunch_id: 0,
            our_ut_holepunch_id: UT_HOLEPUNCH_EXT_ID,
            ut_weft_id: 0,
            our_ut_weft_id: 0,
            peer_weft_caps: 0,
            allowed_fast_set: HashSet::new(),
            am_allowed_fast_set: HashSet::new(),
            last_data_transfer: now,
            choke_unchoke_count: 0,
            keepalive_count: 0,
            flooding_check_at: now,
            last_keepalive: now,
            last_unchoke: now,
            choking_required: true,
            opt_unchoking: false,
            client_version: None,
        }
    }

    /// peer_id 前缀解析应带版本号（BEP 20 Azureus 风格）。
    #[test]
    fn client_name_includes_version() {
        let mk = |prefix: &[u8]| {
            let mut id = [0u8; 20];
            id[..8].copy_from_slice(prefix);
            PeerId(id)
        };
        assert_eq!(
            client_name_from_peer_id(Some(mk(b"-qB4570-"))),
            "qBittorrent 4.5.7"
        );
        assert_eq!(
            client_name_from_peer_id(Some(mk(b"-TR0403-"))),
            "Transmission 4.0.3"
        );
        // 尾零省略：-UT2200- → uTorrent 2.2
        assert_eq!(client_name_from_peer_id(Some(mk(b"-UT2200-"))), "uTorrent 2.2");
        // 版本段非数字 → 仅名称
        assert_eq!(
            client_name_from_peer_id(Some(mk(b"-AZxxxx-"))),
            "Azureus"
        );
        // PeerInfo 优先显示 BEP 10 v 字段
        let st = PeerState {
            peer_id: Some(mk(b"-qB4570-")),
            client_version: Some("qBittorrent/4.6.0".into()),
            ..empty_peer_state()
        };
        assert_eq!(peer_client_desc(&st), "qBittorrent/4.6.0");
    }

    #[test]
    fn magnet_metadata_install_via_payload() {
        let dir = std::env::temp_dir().join(format!("xfer-magnet-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let data_len = 100_000u64;
        let info_bytes = make_info_bytes(data_len);
        let info_hash: [u8; 20] = {
            use sha1::{Digest, Sha1};
            let mut h = Sha1::new();
            h.update(&info_bytes);
            h.finalize().into()
        };
        let cfg = TorrentConfig {
            dir: dir.clone(),
            ..Default::default()
        };
        let engine = TorrentEngine::new_magnet(info_hash, cfg).unwrap();
        assert!(!engine.has_metadata());

        // 单分片 data 消息（info < 16KB）：bencode 头 + info 原始字节
        let mut head = BTreeMap::new();
        head.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_DATA));
        head.insert(b"piece".to_vec(), Value::Int(0));
        head.insert(b"total_size".to_vec(), Value::Int(info_bytes.len() as i64));
        let mut payload = encode(&Value::Dict(head));
        payload.extend_from_slice(&info_bytes);

        engine.handle_metadata_payload(&payload).unwrap();
        assert!(engine.has_metadata());
        assert_eq!(engine.progress().total, data_len);
        let meta = engine.meta().unwrap();
        assert_eq!(meta.info.name, "magnet-test.bin");
        assert_eq!(meta.info_hash, info_hash);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 回归：磁力取元数据阶段必须及时响应取消（暂停不被 tracker I/O 拖住）。
    ///
    /// 曾有缺陷：`fetch_metadata` 只在每轮循环开头检查取消，轮内的 announce
    /// 不感知取消（HTTP tracker 单次超时 15s），循环末尾的 1s 睡眠同样不可
    /// 中断。元数据就绪后任务管理器会在同一个 1Hz 上报 tick 里回填元数据并
    /// 下发"等待文件选择"的暂停意图，若此时正卡在 announce，任务要等这一轮
    /// 走完才真正落到 paused —— 表现为"真实任务名已经显示，但「待选择文件」
    /// 还要过一会才出现"。
    #[tokio::test]
    async fn fetch_metadata_reacts_to_cancel_during_announce() {
        // 假 tracker：accept 后既不读也不回，把 announce 卡在响应等待上
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });

        let dir = std::env::temp_dir().join(format!("xfer-bt-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = TorrentConfig {
            dir: dir.clone(),
            announce_urls: vec![format!("http://{addr}/announce")],
            ..Default::default()
        };
        let engine = TorrentEngine::new_magnet([7u8; 20], cfg).unwrap();
        let cancel = CancellationToken::new();

        let e = engine.clone();
        let c = cancel.clone();
        let task = tokio::spawn(async move { e.fetch_metadata(&c).await });

        // last_announce 预置为"已过间隔"，首轮循环立刻发 announce；
        // 等它进入等待响应后再取消
        tokio::time::sleep(Duration::from_millis(300)).await;
        let t0 = Instant::now();
        cancel.cancel();

        let joined = tokio::time::timeout(Duration::from_secs(3), task).await;
        let elapsed = t0.elapsed();
        assert!(
            joined.is_ok(),
            "取消后 fetch_metadata 3s 内未返回（被 announce 拖住），耗时 {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(800),
            "取消响应过慢（应立刻返回），耗时 {elapsed:?}"
        );
        let err = joined.unwrap().unwrap().unwrap_err();
        assert!(err.contains("已取消"), "应返回取消错误，实际: {err}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 构造多文件 info 字典原始字节（测试用）：name=multi-test，
    /// 每个文件 `<根>/f<i>.bin`，长度取 sizes。
    fn make_multi_file_info_bytes(sizes: &[u64]) -> Vec<u8> {
        let piece_length = 16_384u64;
        let total: u64 = sizes.iter().sum();
        let pieces_count = total.div_ceil(piece_length).max(1) as usize;
        let files: Vec<Value> = sizes
            .iter()
            .enumerate()
            .map(|(i, &len)| {
                let mut fd = BTreeMap::new();
                fd.insert(
                    b"path".to_vec(),
                    Value::List(vec![bytes(format!("f{i}.bin").as_bytes())]),
                );
                fd.insert(b"length".to_vec(), int(len as i64));
                Value::Dict(fd)
            })
            .collect();
        let mut d = BTreeMap::new();
        d.insert(b"name".to_vec(), bytes(b"multi-test"));
        d.insert(b"piece length".to_vec(), int(piece_length as i64));
        d.insert(b"files".to_vec(), Value::List(files));
        d.insert(b"pieces".to_vec(), bytes(vec![0u8; pieces_count * 20]));
        encode(&Value::Dict(d))
    }

    #[test]
    fn file_selection_limits_pieces_and_totals() {
        use xfer_bencode::parse_info_bytes;

        let dir = std::env::temp_dir().join(format!("xfer-sel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 3 文件 × 40_000，片长 16_384 → 8 片；片 2、5 为跨文件边界片
        let info = make_multi_file_info_bytes(&[40_000, 40_000, 40_000]);
        let meta = parse_info_bytes(&info).unwrap();
        assert_eq!(meta.info.piece_count(), 8);

        let cfg = TorrentConfig {
            dir: dir.clone(),
            selected_files: Some(vec![1]),
            ..Default::default()
        };
        let engine = TorrentEngine::new(meta, cfg).unwrap();
        // 总量收缩为所选文件，完成判定为假（所选片未下载）
        assert_eq!(engine.progress().total, 40_000);
        assert!(!engine.is_done());

        // 模拟一个全量 seed：Weft assign_blocks 只应租出覆盖文件 1 的片
        // 片布局：0-1→f0；2=f0+f1 边界；3→f1；4=f1+f2 边界；5-7→f2
        let cell = engine
            .register_peer("127.0.0.1:59001".parse().unwrap(), PeerSource::Dht);
        {
            let mut st = cell.state.lock().unwrap();
            st.have.set_all();
        }
        let mut got = std::collections::HashSet::new();
        loop {
            let leased = engine.assign_blocks(&cell, 1024);
            if leased.is_empty() {
                break;
            }
            for (p, _) in leased {
                assert!((2..=4).contains(&p), "只应分配所选文件的片，实际 {p}");
                got.insert(p);
            }
            assert!(got.len() <= 3, "不应租出多于 3 个所需片");
        }
        assert_eq!(got.len(), 3, "应覆盖文件 1 的 3 个片");
        let _ = engine.release_all_pieces(&cell);

        // 热切换：改为选文件 0+2 → 分配范围随之变化，总量回升
        engine.set_selected_files(Some(vec![0, 2]));
        assert_eq!(engine.progress().total, 80_000);
        // 可分配片 = 0,1,2,4,5,6,7（片 3 只属于文件 1，不分配）
        let mut got2 = std::collections::HashSet::new();
        loop {
            let leased = engine.assign_blocks(&cell, 1024);
            if leased.is_empty() {
                break;
            }
            for (p, _) in leased {
                assert_ne!(p, 3, "文件 1 独占片不应再分配");
                got2.insert(p);
            }
            assert!(got2.len() <= 7, "不应租出多于 7 个所需片");
        }
        assert_eq!(got2.len(), 7, "应覆盖所选文件 0+2 的 7 个片");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Weft W1：两个 peer 可以租到**同一片**的不同块（16 KiB 块级租约），
    /// 这是旧「整片独占」调度做不到的核心行为。用 1 MiB 片 × 4 片，确保不在
    /// 收尾阈值（剩余 >2 片），走默认 16 块（256 KiB）租约。
    #[test]
    fn weft_two_peers_lease_disjoint_blocks_of_same_piece() {
        use xfer_bencode::parse_info_bytes;

        let dir = std::env::temp_dir().join(format!("xfer-weft-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let piece_length = 1024 * 1024u64;
        let data_len = 4 * piece_length;
        let mut d = BTreeMap::new();
        d.insert(b"name".to_vec(), bytes(b"weft-test.bin"));
        d.insert(b"piece length".to_vec(), int(piece_length as i64));
        d.insert(b"length".to_vec(), int(data_len as i64));
        d.insert(b"pieces".to_vec(), bytes(vec![0u8; 4 * 20]));
        let meta = parse_info_bytes(&encode(&Value::Dict(d))).unwrap();
        let engine = TorrentEngine::new(
            meta,
            TorrentConfig {
                dir: dir.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        let a = engine.register_peer("127.0.0.1:59101".parse().unwrap(), PeerSource::Dht);
        let b = engine.register_peer("127.0.0.1:59102".parse().unwrap(), PeerSource::Dht);
        for c in [&a, &b] {
            c.state.lock().unwrap().have.set_all();
        }

        let la = engine.assign_blocks(&a, weft::DEFAULT_LEASE_BLOCKS as usize);
        let lb = engine.assign_blocks(&b, weft::DEFAULT_LEASE_BLOCKS as usize);
        assert_eq!(la.len(), weft::DEFAULT_LEASE_BLOCKS as usize, "A 应拿到 16 块租约");
        assert_eq!(lb.len(), weft::DEFAULT_LEASE_BLOCKS as usize, "B 应拿到 16 块租约");
        let pa: HashSet<u32> = la.iter().map(|&(p, _)| p).collect();
        let pb: HashSet<u32> = lb.iter().map(|&(p, _)| p).collect();
        assert_eq!(pa, pb, "两个 peer 应能同时租到同一片");
        let sa: HashSet<u32> = la.iter().map(|&(_, begin)| begin).collect();
        let sb: HashSet<u32> = lb.iter().map(|&(_, begin)| begin).collect();
        assert!(sa.is_disjoint(&sb), "同一片的块租约不能重叠: {sa:?} vs {sb:?}");
        assert!(sa.iter().all(|b| b % BLOCK_SIZE == 0));
        assert!(sa.iter().max().unwrap() < sb.iter().min().unwrap(), "应依次租出空闲块");
        assert_eq!(engine.weft.lock().unwrap().lease_count(), 2);

        // A 释放后，它的 16 个块可被第三个 peer 接手；B 的租约不受影响
        let _ = engine.release_all_pieces(&a);
        let c = engine.register_peer("127.0.0.1:59103".parse().unwrap(), PeerSource::Dht);
        c.state.lock().unwrap().have.set_all();
        let lc = engine.assign_blocks(&c, weft::DEFAULT_LEASE_BLOCKS as usize);
        assert_eq!(lc.len(), weft::DEFAULT_LEASE_BLOCKS as usize);
        let sc: HashSet<u32> = lc.iter().map(|&(_, begin)| begin).collect();
        assert!(sc.is_disjoint(&sb));
        assert!(sc.iter().all(|b| sa.contains(b)), "C 应接手 A 释放的块");

        let _ = engine.release_all_pieces(&b);
        let _ = engine.release_all_pieces(&c);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn magnet_rejects_wrong_info_hash() {
        let dir = std::env::temp_dir().join(format!("xfer-magnet-{}-x", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let info_bytes = make_info_bytes(1024);
        let engine = TorrentEngine::new_magnet([9u8; 20], TorrentConfig::default()).unwrap();
        let mut head = BTreeMap::new();
        head.insert(b"msg_type".to_vec(), Value::Int(UT_METADATA_DATA));
        head.insert(b"piece".to_vec(), Value::Int(0));
        head.insert(b"total_size".to_vec(), Value::Int(info_bytes.len() as i64));
        let mut payload = encode(&Value::Dict(head));
        payload.extend_from_slice(&info_bytes);
        assert!(engine.handle_metadata_payload(&payload).is_err());
        assert!(!engine.has_metadata());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 构造仅用于 `peer_progress` 测试的最小 PeerState。
    fn test_peer_state(have: PieceMap, is_seed: bool) -> PeerState {
        let now = Instant::now();
        PeerState {
            peer_id: None,
            have,
            pending_bitfield: None,
            pending_haves: Vec::new(),
            pending_have_all: false,
            choked: true,
            we_interested: false,
            last_activity: now,
            is_seed,
            encrypted: false,
            connected_at: now,
            recent_speed: 0,
            we_choked: true,
            peer_interested: false,
            fast_extension: false,
            extended_messaging: false,
            dht_enabled: false,
            ut_pex_id: 0,
            our_ut_pex_id: 0,
            ut_metadata_id: 0,
            our_ut_metadata_id: 0,
            ut_holepunch_id: 0,
            our_ut_holepunch_id: 0,
            ut_weft_id: 0,
            our_ut_weft_id: 0,
            peer_weft_caps: 0,
            allowed_fast_set: HashSet::new(),
            am_allowed_fast_set: HashSet::new(),
            last_data_transfer: now,
            choke_unchoke_count: 0,
            keepalive_count: 0,
            flooding_check_at: now,
            last_keepalive: now,
            last_unchoke: now,
            choking_required: false,
            opt_unchoking: false,
            client_version: None,
        }
    }

    #[test]
    fn peer_progress_semantics() {
        // seed → 100%
        let st = test_peer_state(PieceMap::new(8), true);
        assert_eq!(peer_progress(&st), Some(100.0));
        // 位图未知（0 片，磁力元数据未就绪）→ None
        let st = test_peer_state(PieceMap::new(0), false);
        assert_eq!(peer_progress(&st), None);
        // 部分拥有 → 百分比
        let mut have = PieceMap::new(4);
        have.set(0);
        have.set(1);
        let st = test_peer_state(have, false);
        assert_eq!(peer_progress(&st), Some(50.0));
        // 全部拥有（非 seed 标记）→ 100%
        let mut have = PieceMap::new(4);
        have.set_all();
        let st = test_peer_state(have, false);
        assert_eq!(peer_progress(&st), Some(100.0));
    }
    /// 运行时注入 announce URL：按 scheme 分流、与静态配置去重、
    /// 批内去重、空白行忽略、ws/wss 不支持（跳过）。
    #[test]
    fn add_announce_urls_classifies_and_dedups() {
        let dir = std::env::temp_dir().join(format!("xfer-ann-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let cfg = TorrentConfig {
            dir: dir.clone(),
            announce_urls: vec!["http://static.example/announce".into()],
            udp_announce_urls: vec!["udp://static.example:80/announce".into()],
            ..Default::default()
        };
        let engine = TorrentEngine::new_magnet([1u8; 20], cfg).unwrap();

        engine.add_announce_urls(&[
            "http://dyn.example/a".into(),
            "http://dyn.example/a".into(),            // 批内重复
            "http://static.example/announce".into(),  // 与静态重复
            "udp://dyn.example:6969/a".into(),
            "wss://dyn.example/ws".into(),            // 暂不支持 → 跳过
            "  ".into(),                              // 空白 → 跳过
        ]);

        let dyn_list = engine.dynamic_announces.lock().unwrap();
        assert_eq!(
            dyn_list.http,
            vec!["http://dyn.example/a".to_string()],
            "HTTP 动态列表：仅新增一条（批内/静态去重）"
        );
        assert_eq!(
            dyn_list.udp,
            vec!["udp://dyn.example:6969/a".to_string()],
            "UDP 动态列表：仅新增一条"
        );
        drop(dyn_list);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 监听绑定：双栈可用时同时收 IPv6 与 IPv4（回环实测），
    /// 各监听共用同一端口（tracker announce 上报的端口必须一致）。
    #[tokio::test]
    async fn bt_listeners_bind_dual_stack_same_port() {
        let listeners = bind_bt_listeners(0).await.unwrap();
        assert!(!listeners.is_empty());
        let port = listeners[0].local_addr().unwrap().port();
        assert!(port > 0);
        for l in &listeners {
            assert_eq!(l.local_addr().unwrap().port(), port, "多个监听端口不一致");
        }
        // IPv4 回环必通（双栈 socket 或纯 IPv4 监听至少有一个覆盖）
        assert!(
            tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok(),
            "IPv4 回环连接失败：监听未覆盖 IPv4"
        );
        // IPv6 回环：机器有 IPv6 栈时必须通
        if listeners.iter().any(|l| l.local_addr().unwrap().is_ipv6()) {
            assert!(
                tokio::net::TcpStream::connect(("::1", port)).await.is_ok(),
                "IPv6 回环连接失败：监听未覆盖 IPv6"
            );
        }
    }

    /// 配置端口被占用（双栈均占）时回退系统分配端口，仍能启动。
    #[tokio::test]
    async fn bt_listeners_fallback_when_port_occupied() {
        let l6 = tokio::net::TcpListener::bind((Ipv6Addr::UNSPECIFIED, 0))
            .await
            .unwrap();
        let busy = l6.local_addr().unwrap().port();
        // 补一个纯 IPv4 占用：双栈系统上会 EADDRINUSE（无需断言），
        // v6only=1 的系统上补上后该端口两个族都被占
        let _l4 = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, busy)).await;

        let listeners = bind_bt_listeners(busy).await.unwrap();
        assert!(!listeners.is_empty());
        assert_ne!(
            listeners[0].local_addr().unwrap().port(),
            busy,
            "端口被占用时应回退系统分配端口"
        );
    }

    /// 已有文件校验：只认磁盘实际覆盖且 SHA-1 通过的片。
    #[test]
    fn existing_files_verify_partial_and_corrupt_pieces() {
        use sha1::{Digest, Sha1};

        let root = std::env::temp_dir().join(format!(
            "xfer-bt-existing-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let name = "payload.bin";
        let piece_len = 2u64;
        let total = 6u64;
        let layout = PieceLayout::new(
            piece_len,
            vec![(vec![name.to_string()], total)],
        )
        .with_multi_file(false);
        let hash = |chunk: &[u8]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(chunk);
            h.finalize().into()
        };
        let hashes = vec![hash(b"ab"), hash(b"cd"), hash(b"ef")];
        let path = root.join(name);

        // 只落了前两片：第三片因文件长度不足必须保持未完成。
        std::fs::write(&path, b"abcd").unwrap();
        let partial = verify_existing_files_blocking(
            root.clone(),
            name.to_string(),
            layout.clone(),
            hashes.clone(),
            None,
            None,
            None,
        );
        assert_eq!(partial.pieces, 2);
        assert_eq!(partial.bytes, 4);
        assert_eq!(partial.bitfield, vec![0b1100_0000]);

        // 文件完整但第一片内容损坏：只继承后两片。
        std::fs::write(&path, b"xbcdZZ").unwrap();
        let corrupt = verify_existing_files_blocking(
            root.clone(),
            name.to_string(),
            layout,
            hashes,
            None,
            None,
            None,
        );
        assert_eq!(corrupt.pieces, 1);
        assert_eq!(corrupt.bytes, 2);
        assert_eq!(corrupt.bitfield, vec![0b0100_0000]);

        std::fs::remove_dir_all(&root).ok();
    }

    /// 添加阶段预览：逐文件归属已验证字节，无数据时立即返回空结果。
    #[test]
    fn preview_existing_data_reports_per_file_verified() {
        use sha1::{Digest, Sha1};
        use xfer_bencode::{FileEntry, Info, TorrentMeta};

        let root = std::env::temp_dir().join(format!(
            "xfer-bt-preview-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(root.join("pack")).unwrap();
        let hash = |chunk: &[u8]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(chunk);
            h.finalize().into()
        };
        let meta = TorrentMeta {
            info: Info {
                name: "pack".into(),
                piece_length: 2,
                pieces: vec![hash(b"ab"), hash(b"cd"), hash(b"ef"), hash(b"gh")],
                files: vec![
                    FileEntry {
                        is_padding: false,
                        path: vec!["a.bin".into()],
                        length: 4,
                    },
                    FileEntry {
                        is_padding: false,
                        path: vec!["b.bin".into()],
                        length: 4,
                    },
                ],
                multi_file: true,
                private: false,
            },
            info_hash: [7; 20],
            v2: None,
            announce: None,
            announce_list: Vec::new(),
            comment: None,
            created_by: None,
            creation_date: None,
            raw_bencode: None,
            raw_info: None,
        };

        // 没有数据：总长已知，但没有任何已验证字节（无需进入校验）。
        let empty = preview_existing_data(&root, &meta, None);
        assert!(!empty.has_existing_data);
        assert_eq!(empty.total_bytes, 8);
        assert_eq!(empty.verified_bytes, 0);
        assert_eq!(empty.file_verified, vec![0, 0]);

        // a.bin 完整、b.bin 只有前 2 字节：只继承前 3 片，并按文件归属。
        std::fs::write(root.join("pack/a.bin"), b"abcd").unwrap();
        std::fs::write(root.join("pack/b.bin"), b"ef").unwrap();
        assert!(torrent_has_existing_data(&root, &meta));
        let preview = preview_existing_data(&root, &meta, None);
        assert!(preview.has_existing_data);
        assert_eq!(preview.verified_pieces, 3);
        assert_eq!(preview.verified_bytes, 6);
        assert_eq!(preview.file_verified, vec![4, 2]);
        assert_eq!(preview.verified_bitfield, vec![0b1110_0000]);

        std::fs::remove_dir_all(&root).ok();
    }

    /// 复用添加前预览得到的片位图：引擎启动即视为已验证，不再进入二次校验。
    #[test]
    fn preverified_bitfield_reuses_preview_result_without_rescan() {
        use sha1::{Digest, Sha1};
        use xfer_bencode::{FileEntry, Info, TorrentMeta};

        let root = std::env::temp_dir().join(format!(
            "xfer-bt-preverified-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(root.join("pack")).unwrap();
        std::fs::write(root.join("pack/a.bin"), b"abcd").unwrap();
        std::fs::write(root.join("pack/b.bin"), b"ef").unwrap();
        let hash = |chunk: &[u8]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(chunk);
            h.finalize().into()
        };
        let meta = TorrentMeta {
            info: Info {
                name: "pack".into(),
                piece_length: 2,
                pieces: vec![hash(b"ab"), hash(b"cd"), hash(b"ef"), hash(b"gh")],
                files: vec![
                    FileEntry {
                        is_padding: false,
                        path: vec!["a.bin".into()],
                        length: 4,
                    },
                    FileEntry {
                        is_padding: false,
                        path: vec!["b.bin".into()],
                        length: 4,
                    },
                ],
                multi_file: true,
                private: false,
            },
            info_hash: [8; 20],
            v2: None,
            announce: None,
            announce_list: Vec::new(),
            comment: None,
            created_by: None,
            creation_date: None,
            raw_bencode: None,
            raw_info: None,
        };
        let config = TorrentConfig {
            dir: root.clone(),
            ..Default::default()
        };
        let engine = TorrentEngine::new_with_preverified(
            meta,
            config,
            Some(vec![0b1110_0000]),
        )
        .unwrap();
        assert!(!engine.is_verifying());
        assert_eq!(engine.verified_bitfield(), vec![0b1110_0000]);
        assert_eq!(engine.bitfield(), Some(vec![0b1110_0000]));
        assert_eq!(engine.progress().done, 6);

        std::fs::remove_dir_all(&root).ok();
    }

    /// 跨文件片：分段分别落在两个文件里，必须拼起来校验并按文件归属。
    #[test]
    fn verify_existing_data_handles_cross_file_pieces() {
        use sha1::{Digest, Sha1};
        use xfer_bencode::{FileEntry, Info, TorrentMeta};

        let root = std::env::temp_dir().join(format!(
            "xfer-bt-cross-file-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(root.join("pack")).unwrap();
        let hash = |chunk: &[u8]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(chunk);
            h.finalize().into()
        };
        // a 文件 6 字节、b 文件 6 字节，片长 4：片 0 全在 a，片 1 跨
        // a[4..6]+b[0..2]，片 2 全在 b[2..6]。
        let meta = TorrentMeta {
            info: Info {
                name: "pack".into(),
                piece_length: 4,
                pieces: vec![hash(b"abcd"), hash(b"efgh"), hash(b"ijkl")],
                files: vec![
                    FileEntry {
                        is_padding: false,
                        path: vec!["a.bin".into()],
                        length: 6,
                    },
                    FileEntry {
                        is_padding: false,
                        path: vec!["b.bin".into()],
                        length: 6,
                    },
                ],
                multi_file: true,
                private: false,
            },
            info_hash: [8; 20],
            v2: None,
            announce: None,
            announce_list: Vec::new(),
            comment: None,
            created_by: None,
            creation_date: None,
            raw_bencode: None,
            raw_info: None,
        };
        std::fs::write(root.join("pack/a.bin"), b"abcdef").unwrap();
        std::fs::write(root.join("pack/b.bin"), b"gh").unwrap();

        let progress = VerifyProgress::default();
        let preview = preview_existing_data(&root, &meta, Some(&progress));
        assert_eq!(preview.verified_pieces, 2);
        assert_eq!(preview.verified_bytes, 8);
        assert_eq!(preview.file_verified, vec![6, 2]);
        let p = progress.snapshot();
        assert_eq!(p.checked_bytes, 12);
        assert_eq!(p.checked_pieces, 3);
        assert_eq!(p.total_bytes, 12);
        assert_eq!(p.total_pieces, 3);
        assert_eq!(p.verified_bytes, 8);
        // 逐文件进度：a 全部检查且通过；b 检查了 6 字节（含缺失片），只通过 2 字节
        assert_eq!(p.files.len(), 2);
        assert_eq!(p.files[0].length, 6);
        assert_eq!(p.files[0].checked_bytes, 6);
        assert_eq!(p.files[0].verified_bytes, 6);
        assert!(p.files[0].exists);
        assert_eq!(p.files[1].length, 6);
        assert_eq!(p.files[1].checked_bytes, 6);
        assert_eq!(p.files[1].verified_bytes, 2);
        assert!(p.files[1].exists);

        std::fs::remove_dir_all(&root).ok();
    }

    /// 暂停恢复：只选了跨文件边界的前一个文件时，边界片里属于未选文件
    /// 的那段本来就不落盘，不能因此把整片清掉（否则进度从 100% 退回 99.x%）。
    #[test]
    fn restore_resume_keeps_boundary_piece_with_unselected_file() {
        let root = std::env::temp_dir().join(format!(
            "xfer-bt-resume-selected-boundary-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(root.join("pack")).unwrap();
        // a=600、b=600、片长 400：片 1 跨 a[400..600]+b[0..200]。
        // 只选 a 时片 1 属于 a 的最后一片，b 不存在。
        let layout = PieceLayout::new(
            400,
            vec![
                (vec!["a.bin".into()], 600),
                (vec!["b.bin".into()], 600),
            ],
        )
        .with_multi_file(true);
        std::fs::write(root.join("pack/a.bin"), vec![0u8; 600]).unwrap();
        let ctrl = root.join("resume.xfer");
        let ih = [7u8; 20];
        crate::resume::save(&ctrl, &ih, 3, &[0b1100_0000]).unwrap();

        let mut store = PieceStore::open(&root, "pack", layout.clone(), Some(&[0])).unwrap();
        assert!(restore_resume(&ctrl, &ih, &root, "pack", &mut store));
        assert_eq!(store.bitfield(), vec![0b1100_0000]);
        assert_eq!(done_bytes_of(&store, None, Some(&[0])), 600);
        drop(store);

        // 已选文件被截断：边界片仍必须按覆盖检查清掉。
        std::fs::write(root.join("pack/a.bin"), vec![0u8; 599]).unwrap();
        let mut store = PieceStore::open(&root, "pack", layout, Some(&[0])).unwrap();
        assert!(restore_resume(&ctrl, &ih, &root, "pack", &mut store));
        assert_eq!(store.bitfield(), vec![0b1000_0000]);
        drop(store);

        std::fs::remove_dir_all(&root).ok();
    }

    /// 已有数据校验：只选了部分文件时，跨边界片在未选文件一侧没有落盘，
    /// 不能因此把整片判失败（否则每次重新添加任务都退回 99.9x% 并重下同一片）；
    /// 但整片可读且 SHA-1 不符时仍必须判失败，已选文件短于边界分段时也不能放行。
    #[test]
    fn verify_selected_file_trusts_boundary_without_unselected_file() {
        use sha1::{Digest, Sha1};
        let root = std::env::temp_dir().join(format!(
            "xfer-bt-verify-selected-boundary-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(root.join("pack")).unwrap();
        let hash = |chunk: &[u8]| -> [u8; 20] {
            let mut h = Sha1::new();
            h.update(chunk);
            h.finalize().into()
        };
        let layout = PieceLayout::new(
            4,
            vec![(vec!["a.bin".into()], 6), (vec!["b.bin".into()], 6)],
        )
        .with_multi_file(true);
        let hashes = vec![hash(b"abcd"), hash(b"efgh"), hash(b"ijkl")];
        let wanted = layout.wanted_piece_mask(Some(&[0]));
        let selected = [0usize];

        // 只选 a.bin，b.bin 不存在：片 1 是跨边界片，a 侧覆盖完整 → 继承两片。
        std::fs::write(root.join("pack/a.bin"), b"abcdef").unwrap();
        let check = verify_existing_files_blocking(
            root.clone(),
            "pack".into(),
            layout.clone(),
            hashes.clone(),
            wanted.clone(),
            Some(&selected),
            None,
        );
        assert_eq!(check.pieces, 2);
        assert_eq!(check.bytes, 8);
        assert_eq!(check.bitfield, vec![0b1100_0000]);

        // 未选文件存在但内容损坏：整片可读，SHA-1 失败，不能走边界片兜底。
        std::fs::write(root.join("pack/b.bin"), b"ZZ").unwrap();
        let corrupt = verify_existing_files_blocking(
            root.clone(),
            "pack".into(),
            layout.clone(),
            hashes.clone(),
            wanted.clone(),
            Some(&selected),
            None,
        );
        assert_eq!(corrupt.pieces, 1);
        assert_eq!(corrupt.bytes, 4);
        assert_eq!(corrupt.bitfield, vec![0b1000_0000]);

        // 已选文件在边界片内的分段长度不足：不能判定该片通过。
        std::fs::remove_file(root.join("pack/b.bin")).unwrap();
        std::fs::write(root.join("pack/a.bin"), b"abcde").unwrap();
        let truncated = verify_existing_files_blocking(
            root,
            "pack".into(),
            layout,
            hashes,
            wanted,
            Some(&selected),
            None,
        );
        assert_eq!(truncated.pieces, 1);
        assert_eq!(truncated.bytes, 4);
        assert_eq!(truncated.bitfield, vec![0b1000_0000]);
    }

    /// 大数据走并行校验：坏一片不影响其余片，进度计数覆盖全部片。
    #[test]
    fn verify_existing_data_parallel_keeps_accuracy_and_progress() {
        use sha1::{Digest, Sha1};
        use xfer_bencode::{FileEntry, Info, TorrentMeta};

        const PIECE: usize = 512 * 1024;
        const PIECES: usize = 8;
        let root = std::env::temp_dir().join(format!(
            "xfer-bt-parallel-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let data: Vec<u8> = (0..PIECE * PIECES).map(|i| (i % 251) as u8).collect();
        let pieces: Vec<[u8; 20]> = data
            .chunks(PIECE)
            .map(|chunk| {
                let mut h = Sha1::new();
                h.update(chunk);
                h.finalize().into()
            })
            .collect();
        let mut on_disk = data.clone();
        on_disk[PIECE * 3 + 17] ^= 0xFF; // 第 4 片损坏
        std::fs::write(root.join("big.bin"), &on_disk).unwrap();

        let meta = TorrentMeta {
            info: Info {
                name: "big.bin".into(),
                piece_length: PIECE as u64,
                pieces,
                files: vec![FileEntry {
                    is_padding: false,
                    path: vec!["big.bin".into()],
                    length: data.len() as u64,
                }],
                multi_file: false,
                private: false,
            },
            info_hash: [9; 20],
            v2: None,
            announce: None,
            announce_list: Vec::new(),
            comment: None,
            created_by: None,
            creation_date: None,
            raw_bencode: None,
            raw_info: None,
        };

        let progress = VerifyProgress::default();
        let preview = preview_existing_data(&root, &meta, Some(&progress));
        assert_eq!(preview.verified_pieces, (PIECES - 1) as u32);
        assert_eq!(preview.verified_bytes, (PIECE * (PIECES - 1)) as u64);
        let p = progress.snapshot();
        assert_eq!(p.checked_bytes, (PIECE * PIECES) as u64);
        assert_eq!(p.checked_pieces, PIECES as u32);
        assert_eq!(p.verified_pieces, (PIECES - 1) as u32);
        assert_eq!(p.total_bytes, (PIECE * PIECES) as u64);
        assert_eq!(p.files.len(), 1);
        assert!(p.files[0].exists);
        assert_eq!(p.files[0].checked_bytes, (PIECE * PIECES) as u64);
        assert_eq!(p.files[0].verified_bytes, (PIECE * (PIECES - 1)) as u64);

        std::fs::remove_dir_all(&root).ok();
    }

    /// v4-mapped 源地址统一还原为 IPv4（双栈监听/收发路径的公共形态）。
    #[test]
    fn canonical_peer_addr_unwraps_v4_mapped() {
        let mapped: SocketAddr = "[::ffff:203.0.113.7]:6881".parse().unwrap();
        assert_eq!(
            canonical_peer_addr(mapped),
            "203.0.113.7:6881".parse::<SocketAddr>().unwrap()
        );
        // 纯 IPv6 与 IPv4 原样返回
        let v6: SocketAddr = "[2001:db8::1]:6881".parse().unwrap();
        assert_eq!(canonical_peer_addr(v6), v6);
        let v4: SocketAddr = "203.0.113.7:6881".parse().unwrap();
        assert_eq!(canonical_peer_addr(v4), v4);
    }

    #[test]
    fn refill_due_batches_requests_without_empty_window() {
        let p = PIPELINE_INITIAL.min(PIPELINE_MAX);
        // 窗口满 / 只掉了几块 → 不补（这正是旧实现白白重算的地方）
        assert!(!refill_due(p, p));
        assert!(!refill_due(200, p));
        assert!(!refill_due(129, p));
        // 降到一半 → 一次性补满
        assert!(refill_due(128, p));
        assert!(refill_due(1, p));
        assert!(refill_due(0, p));
        // 保底窗口同样成立
        assert!(!refill_due(9, PIPELINE_MIN));
        assert!(refill_due(8, PIPELINE_MIN));

        // 模拟连续收到 256 个块：窗口始终不低于水位，且只需补 1~2 次。
        // 旧实现要跑 256 次完整 fill_pipeline + 256 次单条小包写入。
        let mut in_flight = p;
        let mut refills = 0;
        for _ in 0..p {
            if refill_due(in_flight, p) {
                in_flight = p; // 一次补满
                refills += 1;
            }
            in_flight -= 1; // 收到一个块
            assert!(in_flight >= p / 2 - 1, "窗口不得被抽空");
        }
        assert!(refills <= 2, "256 个块最多补 2 次请求，实际 {refills}");
        assert!(refills >= 1, "窗口降到水位时应当补请求");
    }

    #[test]
    fn expected_block_len_matches_request_blocks() {
        // 完整片：每个 16KiB 块起点都返回 BLOCK_SIZE
        for (begin, len) in request_blocks(4 * BLOCK_SIZE, BLOCK_SIZE) {
            assert_eq!(expected_block_len(4 * BLOCK_SIZE, begin), Some(len));
        }
        // 末片不足一块：最后一块长度按实际剩余字节
        let last_len = BLOCK_SIZE + 123;
        assert_eq!(expected_block_len(last_len, 0), Some(BLOCK_SIZE));
        assert_eq!(expected_block_len(last_len, BLOCK_SIZE), Some(123));
        // 越界 / 非块边界 / 空片一律拒绝
        assert_eq!(expected_block_len(last_len, last_len), None);
        assert_eq!(expected_block_len(last_len, last_len + 1), None);
        assert_eq!(expected_block_len(last_len, 1024), None);
        assert_eq!(expected_block_len(0, 0), None);
        // 收到的长度必须精确等于预期，短包或超长包都不能写盘
        assert_ne!(expected_block_len(last_len, BLOCK_SIZE), Some(122));
        assert_ne!(expected_block_len(last_len, BLOCK_SIZE), Some(124));
    }

    /// 调度器的保底连接数必须由 `max_peers` 推导，不能在上游写死。
    ///
    /// 这条曾是真实事故：`scheduler_config` 里写死 `min_peers: 2`，而
    /// `PeerScheduler::new` 只在 0 时推导 —— 单测覆盖的是 `Default`（0），
    /// 生产走的是 `scheduler_config`（2），于是「连接数被压到 2 条」的
    /// 缺陷在测试全绿的情况下原封不动留在真机上。
    #[test]
    fn engine_scheduler_config_derives_min_peers() {
        let cfg = TorrentConfig {
            max_peers: 50,
            ..Default::default()
        };
        let sched_cfg = scheduler_config(&cfg);
        assert_eq!(
            sched_cfg.min_peers, 0,
            "上游不得写死保底连接数，否则 PeerScheduler::new 的自动推导永远不生效"
        );

        // 端到端：吞吐单调下滑（每一轮都负增长，模拟对端持续限速）
        // 目标只能收敛到动态保底（50/4 = 12），而不是旧行为的 2。
        let mut s = PeerScheduler::new(sched_cfg);
        let peers: Vec<PeerSample> = (0..12)
            .map(|i| PeerSample {
                addr: format!("203.0.113.{}:6881", i + 1).parse().unwrap(),
                speed: 1_000_000,
                connected_for: Duration::from_secs(120),
            })
            .collect();
        let _ = s.evaluate(&peers, 40);
        let mut speed = 1_000_000u64;
        for _ in 0..60 {
            // 每轮 -10%：gain 恒为负 → 连续下滑计数持续累积
            speed = (speed * 9 / 10).max(1);
            let samples: Vec<PeerSample> = peers
                .iter()
                .map(|p| PeerSample { speed, ..*p })
                .collect();
            let _ = s.evaluate(&samples, 40);
        }
        assert!(
            s.target() >= 12,
            "保底必须是 max_peers/4，实际目标 {}",
            s.target()
        );
    }

    /// 超时判据不得依赖「最后一次发包时间」：批量补请求后它会被清成
    /// None 且长期不恢复，拿它做前置条件会让静默的对端永久占住片。
    #[test]
    fn request_timeout_ignores_last_send_time() {
        // 有在途 + 长时间没块 → 换节点
        assert!(requests_timed_out(1, REQUEST_TIMEOUT + Duration::from_secs(1)));
        assert!(requests_timed_out(256, Duration::from_secs(45)));
        // 没有在途请求 → 不算超时（被 choke 时在途表已被清空）
        assert!(!requests_timed_out(0, Duration::from_secs(600)));
        // 仍在收块 → 不算超时
        assert!(!requests_timed_out(200, Duration::from_secs(5)));
        assert!(!requests_timed_out(200, REQUEST_TIMEOUT));
    }

    /// 收尾阶段（还缺的片全部已有归属）必须用缩短的宽限期，
    /// 否则被 choke 的对端会把最后几片钉住整整一个 CHOKE_GRACE。
    #[test]
    fn choke_grace_shrinks_when_no_piece_left_to_assign() {
        assert_eq!(choke_grace(true), CHOKE_GRACE);
        assert_eq!(choke_grace(false), CHOKE_GRACE_TAIL);
        assert!(
            CHOKE_GRACE_TAIL < CHOKE_GRACE,
            "收尾宽限期必须短于常规宽限期"
        );
        assert!(
            CHOKE_GRACE_TAIL >= CHOKE_INTERVAL,
            "收尾宽限期不该短于一轮 choking，否则每次轮换都白丢已收块"
        );
    }

    /// announce 间隔：冷启动 / 有 peer / tracker 下限三种情形。
    ///
    /// tracker 面板的「下次连接」= 最近一次发起 announce 的时刻 + 这个间隔，
    /// 所以这里钉的就是界面上倒计时的分母。
    #[test]
    fn announce_interval_uses_cold_start_and_respects_tracker_floor() {
        // 无 peer：冷启动 3s，否则 5s（与 tracker 的 interval 无关）
        assert_eq!(announce_interval_secs(0, true, 1800, 0), 3);
        assert_eq!(announce_interval_secs(0, false, 1800, 0), 5);
        // 有 peer：tracker interval 封顶 300s + 按连接数偏移
        assert_eq!(announce_interval_secs(50, false, 1800, 0), 300 + 50 % 17);
        assert_eq!(announce_interval_secs(1, false, 120, 0), 120 + 1);
        // 下限极小的 interval 会被抬到 15s，避免把 tracker 打爆
        assert_eq!(announce_interval_secs(0, true, 0, 0), 3);
        assert_eq!(announce_interval_secs(10, false, 1, 0), 15 + 10 % 17);
        // tracker 明确要求的最小间隔优先（私有 tracker 超频会被封）
        assert_eq!(announce_interval_secs(50, false, 1800, 1800), 1800);
    }
    /// BEP 27：private 种子必须禁用 PEX/DHT/LSD；磁力在元数据到手前不知道，
    /// 安装 private 元数据后也要立即生效。
    #[test]
    fn private_torrent_disables_pex_including_magnet_metadata_arrival() {
        use sha1::{Digest, Sha1};
        use xfer_bencode::{FileEntry, Info, TorrentMeta};

        let root = std::env::temp_dir().join(format!(
            "xfer-bt-private-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let mut h = Sha1::new();
        h.update(b"a");
        let hash: [u8; 20] = h.finalize().into();
        let meta = TorrentMeta {
            info: Info {
                name: "secret.bin".into(),
                piece_length: 4,
                pieces: vec![hash],
                files: vec![FileEntry {
                    is_padding: false,
                    path: vec!["secret.bin".into()],
                    length: 1,
                }],
                multi_file: false,
                private: true,
            },
            info_hash: [3; 20],
            v2: None,
            announce: None,
            announce_list: Vec::new(),
            comment: None,
            created_by: None,
            creation_date: None,
            raw_bencode: None,
            raw_info: None,
        };

        let cfg = TorrentConfig {
            dir: root.clone(),
            enable_pex: true,
            ..Default::default()
        };
        let engine = TorrentEngine::new(meta.clone(), cfg).unwrap();
        assert!(engine.is_private_torrent());
        assert!(!engine.pex_enabled(), "私有 .torrent 不得启用 PEX");
        assert!(!handshake_advertises_ut_pex(&engine));
        assert!(!handshake_mentions(&engine, b"ut_weft"));
        assert!(!handshake_mentions(&engine, b"weft_caps"));

        // 磁力：未知阶段允许 PEX，拿到 private 元数据后立即禁止
        let cfg = TorrentConfig {
            dir: root.clone(),
            enable_pex: true,
            ..Default::default()
        };
        let magnet = TorrentEngine::new_magnet([3; 20], cfg).unwrap();
        assert!(!magnet.is_private_torrent());
        assert!(magnet.pex_enabled());
        magnet.install_metadata(meta.clone()).unwrap();
        assert!(magnet.is_private_torrent());
        assert!(!magnet.pex_enabled(), "private 元数据到手后必须立刻禁用 PEX");
        assert!(!handshake_advertises_ut_pex(&magnet));
        assert!(!handshake_mentions(&magnet, b"ut_weft"));
        assert!(!handshake_mentions(&magnet, b"weft_caps"));

        // 公开种子仍正常宣告 Weft 扩展与能力位。
        let mut public_meta = meta;
        public_meta.info.private = false;
        let public_dir = root.join("public");
        std::fs::create_dir_all(&public_dir).unwrap();
        let public_engine = TorrentEngine::new(
            public_meta,
            TorrentConfig {
                dir: public_dir,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(handshake_mentions(&public_engine, b"ut_weft"));
        assert!(handshake_mentions(&public_engine, b"weft_caps"));
        std::fs::remove_dir_all(&root).ok();
    }

    fn handshake_advertises_ut_pex(e: &TorrentEngine) -> bool {
        handshake_mentions(e, b"ut_pex")
    }

    fn handshake_mentions(e: &TorrentEngine, key: &[u8]) -> bool {
        let raw = e.build_extension_handshake();
        raw.windows(key.len()).any(|w| w == key)
    }

    #[test]
    fn weft_pending_bas_coalesces_and_drains() {
        let root = std::env::temp_dir().join(format!(
            "xfer-bt-pending-bas-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let engine = TorrentEngine::new_magnet(
            [5; 20],
            TorrentConfig {
                dir: root.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        engine.queue_bas(7);
        engine.queue_bas(7);
        engine.queue_bas(9);
        assert_eq!(
            engine.pending_bas.lock().unwrap().len(),
            2,
            "同一片多次到达只登记一次"
        );
        engine.flush_pending_bas();
        assert!(engine.pending_bas.lock().unwrap().is_empty());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn merged_announce_urls_dedup_and_drop_websocket() {
        let statics = vec![
            "http://a/announce".to_string(),
            "wss://ws/announce".to_string(),
            "http://a/announce".to_string(),
        ];
        let dyns = vec!["http://b/announce".to_string(), "http://a/announce".to_string()];
        assert_eq!(
            TorrentEngine::merged_announce_urls(&statics, &dyns),
            vec!["http://a/announce".to_string(), "http://b/announce".to_string()]
        );
    }

}
