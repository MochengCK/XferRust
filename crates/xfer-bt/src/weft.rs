//! Weft（纬流）W1：BitTorrent 16 KiB 块级工作租约调度器（纯客户端，兼容旧 peer）。
//!
//! 传统 BitTorrent 客户端把一片（piece）独占分配给一个 peer，直到完成/断开才
//! 释放。Weft W1 把"工作"的最小单位降到 16 KiB 块：
//!
//! - 同一片的不同块可以同时租给多个 peer（BEP 3 的 `request` 本来就以块为单位）；
//! - 每个租约有独立的超时，停滞时按块回收并重新租给其他 peer；
//! - 旧 peer 无需任何改动——它只会看到标准的 `request` / `piece` / `cancel`；
//! - 跨「已选/未选文件」边界的片（`piece_needs_buffer`）无法逐块写盘，仍按
//!   **整片独占租约** 处理，保证与原有内存缓冲校验路径完全兼容。
//!
//! 本模块是纯状态机（不碰网络/磁盘/异步），便于单元测试钉住租约、回收、
//! 完成判定与失败重置行为。引擎侧只负责把租约翻译成标准消息。

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::message::BLOCK_SIZE;

/// 默认每租约块数：16 × 16 KiB = 256 KiB。
pub const DEFAULT_LEASE_BLOCKS: u32 = 16;
/// 收尾阶段（剩余所需片 ≤ 2）的租约块数：4 × 16 KiB = 64 KiB，缩小锁死粒度。
pub const TAIL_LEASE_BLOCKS: u32 = 4;
/// 租期公式的下限。
pub const LEASE_TIMEOUT_MIN: Duration = Duration::from_millis(600);
/// 租期公式的上限。
pub const LEASE_TIMEOUT_MAX: Duration = Duration::from_secs(4);
/// 租期相对预期交付时间的倍数（覆盖抖动/重传）。
pub const LEASE_TIMEOUT_MULT: f64 = 2.5;
/// 租期公式的固定余量（覆盖一个短 RTT 的请求往返）。
pub const LEASE_TIMEOUT_EXTRA: Duration = Duration::from_millis(150);
/// 新 peer 尚无速率样本时的保底速率（bytes/s），避免租期过长把块钉死。
pub const LEASE_RATE_FALLBACK_BPS: u64 = 256 * 1024;

/// 片级阶段：正常下载 / 正在 SHA-1 校验 / 已完成（已写入 PieceStore）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PiecePhase {
    Open,
    Verifying,
    Done,
}

/// 一次 `lease_blocks` 的结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeaseGrant {
    /// 租给该 peer 的块下标（片内 16 KiB 块序号，不是字节偏移）。
    pub blocks: Vec<u32>,
    /// 是否为整片独占租约（跨选/未选文件边界片）。
    pub exclusive: bool,
}

impl LeaseGrant {
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }
}

/// `on_block_delivered` 的结果。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryOutcome {
    /// 块是否被接受（属于该 peer 的有效租约且尚未交付）。
    pub accepted: bool,
    /// 该块使片收齐，并且本调用把片从 `Open` 切到了 `Verifying`：
    /// 调用方获得唯一的校验权。
    pub piece_complete: bool,
    /// 该片是否为独占片（调用方据此知道校验数据在哪个 ctx 缓冲里）。
    pub exclusive: bool,
}

/// `expire_peer` 的结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpireOutcome {
    /// 被回收的未交付块 `(片号, 块下标)`。
    pub revoked: Vec<(u32, u32)>,
    /// 因独占租约过期而整片重置的片号（调用方需清掉该 peer 的块缓冲）。
    pub reset_exclusive: Vec<u32>,
}

/// `release_peer` 的结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReleaseOutcome {
    /// 因独占租约释放而整片重置的片号（调用方需清掉该 peer 的块缓冲）。
    pub reset_exclusive: Vec<u32>,
}

#[derive(Debug, Clone)]
pub struct Lease {
    pub id: u64,
    pub peer: SocketAddr,
    pub piece: u32,
    /// 尚未交付的块下标集合（交付/回收时移除）。
    pub blocks: Vec<u32>,
    pub granted_at: Instant,
    pub last_progress: Instant,
    pub timeout: Duration,
    pub exclusive: bool,
}

#[derive(Debug, Clone)]
struct PieceState {
    blocks: u32,
    exclusive: bool,
    delivered: Vec<bool>,
    /// 每块当前租约 id（None = 未租出/已交付）。
    owners: Vec<Option<u64>>,
    delivered_count: u32,
    phase: PiecePhase,
}

impl PieceState {
    fn new(blocks: u32, exclusive: bool, done: bool) -> Self {
        let phase = if done || blocks == 0 {
            PiecePhase::Done
        } else {
            PiecePhase::Open
        };
        let delivered_count = if phase == PiecePhase::Done { blocks } else { 0 };
        Self {
            blocks,
            exclusive,
            delivered: vec![phase == PiecePhase::Done; blocks as usize],
            owners: vec![None; blocks as usize],
            delivered_count,
            phase,
        }
    }

    fn reset_open(&mut self) {
        if self.phase == PiecePhase::Done {
            return;
        }
        self.phase = PiecePhase::Open;
        self.delivered.fill(false);
        self.owners.fill(None);
        self.delivered_count = 0;
    }
}

/// 块级租约表。
#[derive(Debug, Default)]
pub struct WeftLeases {
    pieces: Vec<PieceState>,
    leases: HashMap<u64, Lease>,
    /// peer → 该 peer 当前持有的租约 id（避免每块请求全表扫描）。
    peer_leases: HashMap<SocketAddr, Vec<u64>>,
    next_id: u64,
}

impl WeftLeases {
    pub fn new() -> Self {
        Self::default()
    }

    /// 用 `(块数, 是否独占, 是否已完成)` 初始化。元数据就绪/续传恢复后调用。
    pub fn from_specs(specs: impl IntoIterator<Item = (u32, bool, bool)>) -> Self {
        let pieces = specs
            .into_iter()
            .map(|(blocks, exclusive, done)| PieceState::new(blocks, exclusive, done))
            .collect();
        Self {
            pieces,
            leases: HashMap::new(),
            peer_leases: HashMap::new(),
            next_id: 1,
        }
    }

    pub fn piece_count(&self) -> u32 {
        self.pieces.len() as u32
    }

    pub fn block_count(&self, piece: u32) -> u32 {
        self.pieces
            .get(piece as usize)
            .map(|p| p.blocks)
            .unwrap_or(0)
    }

    pub fn phase(&self, piece: u32) -> Option<PiecePhase> {
        self.pieces.get(piece as usize).map(|p| p.phase)
    }

    pub fn is_done(&self, piece: u32) -> bool {
        self.phase(piece) == Some(PiecePhase::Done)
    }

    pub fn is_exclusive(&self, piece: u32) -> bool {
        self.pieces
            .get(piece as usize)
            .map(|p| p.exclusive)
            .unwrap_or(false)
    }

    pub fn delivered_count(&self, piece: u32) -> u32 {
        self.pieces
            .get(piece as usize)
            .map(|p| p.delivered_count)
            .unwrap_or(0)
    }

    /// 该片是否还有可租的未交付块（Open 状态）。
    pub fn has_free_blocks(&self, piece: u32) -> bool {
        let Some(ps) = self.pieces.get(piece as usize) else {
            return false;
        };
        if ps.phase != PiecePhase::Open {
            return false;
        }
        if ps.exclusive {
            return ps.delivered_count == 0 && ps.owners.iter().all(|o| o.is_none());
        }
        (0..ps.blocks as usize).any(|b| !ps.delivered[b] && ps.owners[b].is_none())
    }

    /// 该片是否存在「未交付且未被任何 peer 租用」的块（`has_unassigned_wanted`
    /// 用于判断是否进入收尾、是否需要回收被 choke 连接占着的片）。
    pub fn has_unleased_blocks(&self, piece: u32) -> bool {
        self.has_free_blocks(piece)
    }

    /// 当前租约总数（测试/指标用）。
    pub fn lease_count(&self) -> usize {
        self.leases.len()
    }

    /// 给 `peer` 在 `piece` 上租最多 `want` 个块。
    ///
    /// 独占片必须整片租给同一个 peer；若已有其他租约或已有交付块则返回空。
    pub fn lease_blocks(
        &mut self,
        peer: SocketAddr,
        piece: u32,
        want: u32,
        now: Instant,
        timeout: Duration,
    ) -> LeaseGrant {
        if want == 0 {
            return LeaseGrant::default();
        }
        let Some(idx) = self.pieces.get(piece as usize).map(|_| piece as usize) else {
            return LeaseGrant::default();
        };
        let (exclusive, blocks_to_lease) = {
            let ps = &mut self.pieces[idx];
            if ps.phase != PiecePhase::Open || ps.blocks == 0 {
                return LeaseGrant::default();
            }
            if ps.exclusive {
                // 独占片：只允许整片从零开始租给一个 peer；已有租约/交付块
                // 说明别的 peer 正在下，直接返回空（绝不能抢走或重置）。
                if ps.delivered_count != 0 || ps.owners.iter().any(|o| o.is_some()) {
                    return LeaseGrant::default();
                }
                (true, (0..ps.blocks).collect::<Vec<u32>>())
            } else {
                let mut picked = Vec::with_capacity(want.min(ps.blocks) as usize);
                for b in 0..ps.blocks {
                    let bi = b as usize;
                    if !ps.delivered[bi] && ps.owners[bi].is_none() {
                        picked.push(b);
                        if picked.len() >= want as usize {
                            break;
                        }
                    }
                }
                (false, picked)
            }
        };
        if blocks_to_lease.is_empty() {
            return LeaseGrant::default();
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        {
            let ps = &mut self.pieces[idx];
            for &b in &blocks_to_lease {
                ps.owners[b as usize] = Some(id);
            }
        }
        let lease = Lease {
            id,
            peer,
            piece,
            blocks: blocks_to_lease.clone(),
            granted_at: now,
            last_progress: now,
            timeout,
            exclusive,
        };
        self.leases.insert(id, lease);
        self.peer_leases.entry(peer).or_default().push(id);
        LeaseGrant {
            blocks: blocks_to_lease,
            exclusive,
        }
    }

    /// 某块当前是否租给 `peer`（且尚未交付）。
    pub fn is_leased_to(&self, peer: SocketAddr, piece: u32, block: u32) -> bool {
        let Some(ps) = self.pieces.get(piece as usize) else {
            return false;
        };
        if ps.phase != PiecePhase::Open || block >= ps.blocks {
            return false;
        }
        let Some(id) = ps.owners[block as usize] else {
            return false;
        };
        self.leases
            .get(&id)
            .is_some_and(|l| l.peer == peer && !l.blocks.is_empty())
    }

    /// 该 peer 当前已租、但尚未进入在途请求的下一块。
    /// 返回 `(片号, 块下标)`；`in_flight` 的键是 `(片号, 字节偏移)`。
    pub fn next_unrequested_block(
        &self,
        peer: SocketAddr,
        in_flight: &HashSet<(u32, u32)>,
    ) -> Option<(u32, u32)> {
        let ids = self.peer_leases.get(&peer)?;
        for &id in ids {
            let Some(lease) = self.leases.get(&id) else {
                continue;
            };
            for &block in &lease.blocks {
                let begin = block * BLOCK_SIZE;
                if !in_flight.contains(&(lease.piece, begin)) {
                    return Some((lease.piece, block));
                }
            }
        }
        None
    }

    /// 某块是否已经交付（v1 整片校验前也视为"已收到"）。
    pub fn is_delivered(&self, piece: u32, block: u32) -> bool {
        self.pieces
            .get(piece as usize)
            .is_some_and(|ps| ps.delivered.get(block as usize).copied().unwrap_or(false))
    }

    /// 某块当前是否被某个 peer 的 W1 租约占用（None = 未租出或已交付）。
    pub fn block_owner(&self, piece: u32, block: u32) -> Option<SocketAddr> {
        let ps = self.pieces.get(piece as usize)?;
        if ps.phase != PiecePhase::Open || block >= ps.blocks {
            return None;
        }
        let id = ps.owners[block as usize]?;
        self.leases.get(&id).map(|l| l.peer)
    }

    /// 外部微片中继交付一个**已通过 v2 Merkle 证明**的块。
    ///
    /// 与 [`Self::on_block_delivered`] 的差别：不要求本端把该块租给了某个
    /// peer。若该块正被某个 W1 租约占用，会从该租约里撤销此块（其他 peer
    /// 之后对它的响应会因所有权失效被忽略；租约空则删除）。独占片（跨文件
    /// 边界走 ctx 缓冲）不支持外部交付，返回 `accepted = false`。
    pub fn on_external_block_delivered(
        &mut self,
        piece: u32,
        block: u32,
        now: Instant,
    ) -> DeliveryOutcome {
        let Some(ps) = self.pieces.get_mut(piece as usize) else {
            return DeliveryOutcome::default();
        };
        if ps.phase != PiecePhase::Open || ps.exclusive || block >= ps.blocks {
            return DeliveryOutcome::default();
        }
        let bi = block as usize;
        if ps.delivered[bi] {
            return DeliveryOutcome::default();
        }
        let owner_id = ps.owners[bi].take();
        let mut remove_lease_id = None;
        if let Some(id) = owner_id {
            if let Some(l) = self.leases.get_mut(&id) {
                l.blocks.retain(|&b| b != block);
                l.last_progress = now;
                if l.blocks.is_empty() {
                    remove_lease_id = Some(id);
                }
            }
        }
        ps.delivered[bi] = true;
        ps.delivered_count = ps.delivered_count.saturating_add(1);
        let now_complete = ps.delivered_count >= ps.blocks && ps.phase == PiecePhase::Open;
        if now_complete {
            ps.phase = PiecePhase::Verifying;
        }
        if let Some(id) = remove_lease_id {
            self.remove_lease(id);
        }
        DeliveryOutcome {
            accepted: true,
            piece_complete: now_complete,
            exclusive: false,
        }
    }

    /// 收到一个块：校验它属于 `peer` 的租约且未交付，标记已交付。
    ///
    /// 当收齐整片时把阶段从 `Open` 切到 `Verifying`，且只有完成这次切换的调用
    /// 返回 `piece_complete = true`（同一片只会有一个校验者）。
    pub fn on_block_delivered(
        &mut self,
        peer: SocketAddr,
        piece: u32,
        block: u32,
        now: Instant,
    ) -> DeliveryOutcome {
        let Some(ps) = self.pieces.get_mut(piece as usize) else {
            return DeliveryOutcome::default();
        };
        if ps.phase != PiecePhase::Open || block >= ps.blocks {
            return DeliveryOutcome::default();
        }
        let bi = block as usize;
        if ps.delivered[bi] {
            return DeliveryOutcome::default();
        }
        let Some(id) = ps.owners[bi] else {
            return DeliveryOutcome::default();
        };
        let Some(lease) = self.leases.get(&id) else {
            return DeliveryOutcome::default();
        };
        if lease.peer != peer {
            return DeliveryOutcome::default();
        }
        let exclusive = ps.exclusive;
        // 1) 更新片状态
        ps.owners[bi] = None;
        ps.delivered[bi] = true;
        ps.delivered_count = ps.delivered_count.saturating_add(1);
        let now_complete = ps.delivered_count >= ps.blocks && ps.phase == PiecePhase::Open;
        if now_complete {
            ps.phase = PiecePhase::Verifying;
        }
        // 2) 更新租约：移除已交付块，空租约删除
        let mut lease_empty = false;
        if let Some(l) = self.leases.get_mut(&id) {
            l.blocks.retain(|&b| b != block);
            l.last_progress = now;
            lease_empty = l.blocks.is_empty();
        }
        if lease_empty {
            self.remove_lease(id);
        }
        DeliveryOutcome {
            accepted: true,
            piece_complete: now_complete,
            exclusive,
        }
    }

    /// 回收该 peer 上已停滞超时的租约。
    ///
    /// 判据：`now - max(lease.last_progress, peer_last_block_at) > lease.timeout`。
    /// 用 `peer_last_block_at` 兜底是因为同一 peer 可能同时持有多个租约/在途块，
    /// 只要连接还在持续出块（TCP 顺序流），这些租约就不应被误回收。
    pub fn expire_peer(
        &mut self,
        peer: SocketAddr,
        now: Instant,
        peer_last_block_at: Instant,
    ) -> ExpireOutcome {
        let Some(ids) = self.peer_leases.get(&peer).cloned() else {
            return ExpireOutcome::default();
        };
        let mut out = ExpireOutcome::default();
        for id in ids {
            let Some(lease) = self.leases.get(&id).cloned() else {
                continue;
            };
            let last = lease.last_progress.max(peer_last_block_at);
            if now.saturating_duration_since(last) <= lease.timeout {
                continue;
            }
            // 回收未交付块
            if let Some(ps) = self.pieces.get_mut(lease.piece as usize) {
                for &b in &lease.blocks {
                    if ps.owners[b as usize] == Some(id) {
                        ps.owners[b as usize] = None;
                        out.revoked.push((lease.piece, b));
                    }
                }
                if lease.exclusive && ps.phase == PiecePhase::Open {
                    // 独占片：一旦中途换手，旧 peer 的块缓冲会随 ctx 清理，
                    // 必须整片重来，不能保留部分 delivered。
                    ps.reset_open();
                    out.reset_exclusive.push(lease.piece);
                }
            }
            self.remove_lease(id);
        }
        out
    }

    /// 释放该 peer 的全部租约（断开 / 长期被 choke / 淘汰）。
    ///
    /// 非独占片的已交付块保留（由其他 peer 继续补齐）；未交付块回到未分配池。
    /// 独占片若尚未完成则整片重置（块缓冲在旧 ctx 里，无法交给新 peer 复用）。
    pub fn release_peer(&mut self, peer: SocketAddr) -> ReleaseOutcome {
        let Some(ids) = self.peer_leases.get(&peer).cloned() else {
            return ReleaseOutcome::default();
        };
        let mut out = ReleaseOutcome::default();
        for id in ids {
            let Some(lease) = self.leases.get(&id).cloned() else {
                continue;
            };
            if let Some(ps) = self.pieces.get_mut(lease.piece as usize) {
                for &b in &lease.blocks {
                    if ps.owners[b as usize] == Some(id) {
                        ps.owners[b as usize] = None;
                    }
                }
                if lease.exclusive && ps.phase == PiecePhase::Open && ps.delivered_count > 0 {
                    ps.reset_open();
                    out.reset_exclusive.push(lease.piece);
                }
            }
            self.remove_lease(id);
        }
        self.peer_leases.remove(&peer);
        out.reset_exclusive.sort_unstable();
        out.reset_exclusive.dedup();
        out
    }

    /// 释放该 peer 对某一片的租约（例如 Fast Extension RejectRequest 单块退回时用）。
    pub fn release_block(&mut self, peer: SocketAddr, piece: u32, block: u32) -> bool {
        let Some(ps) = self.pieces.get_mut(piece as usize) else {
            return false;
        };
        if ps.phase != PiecePhase::Open || block >= ps.blocks {
            return false;
        }
        let Some(id) = ps.owners[block as usize] else {
            return false;
        };
        let Some(lease) = self.leases.get(&id) else {
            return false;
        };
        if lease.peer != peer {
            return false;
        }
        ps.owners[block as usize] = None;
        let mut empty = false;
        if let Some(l) = self.leases.get_mut(&id) {
            l.blocks.retain(|&b| b != block);
            empty = l.blocks.is_empty();
        }
        if empty {
            self.remove_lease(id);
        }
        true
    }

    /// 校验通过：片进入 `Done`，清掉该片所有残留租约。
    pub fn finish_piece_ok(&mut self, piece: u32) {
        let Some(ps) = self.pieces.get_mut(piece as usize) else {
            return;
        };
        let blocks = ps.blocks;
        ps.phase = PiecePhase::Done;
        ps.delivered.fill(true);
        ps.owners.fill(None);
        ps.delivered_count = blocks;
        self.remove_leases_for_piece(piece);
    }

    /// 校验失败/落盘失败：整片重置为 `Open`，所有块重新可租。
    pub fn reset_piece(&mut self, piece: u32) {
        let Some(ps) = self.pieces.get_mut(piece as usize) else {
            return;
        };
        if ps.phase == PiecePhase::Done {
            return;
        }
        ps.reset_open();
        self.remove_leases_for_piece(piece);
    }

    fn remove_lease(&mut self, id: u64) {
        if let Some(lease) = self.leases.remove(&id) {
            if let Some(ids) = self.peer_leases.get_mut(&lease.peer) {
                ids.retain(|&x| x != id);
                if ids.is_empty() {
                    self.peer_leases.remove(&lease.peer);
                }
            }
        }
    }

    fn remove_leases_for_piece(&mut self, piece: u32) {
        let ids: Vec<u64> = self
            .leases
            .iter()
            .filter(|(_, l)| l.piece == piece)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            if let Some(ps) = self.pieces.get_mut(piece as usize) {
                for owner in ps.owners.iter_mut() {
                    if *owner == Some(id) {
                        *owner = None;
                    }
                }
            }
            self.remove_lease(id);
        }
    }
}

/// 按租约大小与 peer 速率估算租期（与报告 §3.1.3 公式一致）。
///
/// `lease_bytes` 为本次租约预计字节数；`peer_rate_bps` 为 peer 近期有效速率
/// （0 时使用 `LEASE_RATE_FALLBACK_BPS`）。结果限制在
/// `[LEASE_TIMEOUT_MIN, LEASE_TIMEOUT_MAX]`。
pub fn lease_timeout(lease_bytes: u64, peer_rate_bps: u64) -> Duration {
    let rate = peer_rate_bps.max(LEASE_RATE_FALLBACK_BPS).max(1) as f64;
    let expected_s = lease_bytes as f64 / rate;
    let secs = (expected_s * LEASE_TIMEOUT_MULT).max(LEASE_TIMEOUT_MIN.as_secs_f64())
        + LEASE_TIMEOUT_EXTRA.as_secs_f64();
    let secs = secs.clamp(LEASE_TIMEOUT_MIN.as_secs_f64(), LEASE_TIMEOUT_MAX.as_secs_f64());
    Duration::from_secs_f64(secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn table(pieces: &[(u32, bool)]) -> WeftLeases {
        WeftLeases::from_specs(pieces.iter().map(|&(b, ex)| (b, ex, false)))
    }

    #[test]
    fn two_peers_lease_disjoint_blocks_of_same_piece() {
        let mut w = table(&[(4, false)]);
        let now = Instant::now();
        let a = w.lease_blocks(addr(1), 0, 2, now, Duration::from_secs(2));
        let b = w.lease_blocks(addr(2), 0, 2, now, Duration::from_secs(2));
        assert_eq!(a.blocks, vec![0, 1]);
        assert_eq!(b.blocks, vec![2, 3]);
        assert_eq!(w.lease_count(), 2);
        // 再租没有空闲块
        assert!(w.lease_blocks(addr(3), 0, 2, now, Duration::from_secs(2)).is_empty());
    }

    #[test]
    fn delivery_from_other_peer_is_rejected_and_not_counted() {
        let mut w = table(&[(2, false)]);
        let now = Instant::now();
        let a = w.lease_blocks(addr(1), 0, 1, now, Duration::from_secs(2));
        assert_eq!(a.blocks, vec![0]);
        let bad = w.on_block_delivered(addr(2), 0, 0, now);
        assert!(!bad.accepted);
        assert_eq!(w.delivered_count(0), 0);
        let ok = w.on_block_delivered(addr(1), 0, 0, now);
        assert!(ok.accepted);
        assert!(!ok.piece_complete);
        assert_eq!(w.delivered_count(0), 1);
    }

    #[test]
    fn piece_completes_only_once_across_peers() {
        let mut w = table(&[(2, false)]);
        let now = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 1, now, Duration::from_secs(2));
        let _ = w.lease_blocks(addr(2), 0, 1, now, Duration::from_secs(2));
        let d1 = w.on_block_delivered(addr(1), 0, 0, now);
        assert!(d1.accepted && !d1.piece_complete);
        let d2 = w.on_block_delivered(addr(2), 0, 1, now);
        assert!(d2.accepted && d2.piece_complete);
        assert_eq!(w.phase(0), Some(PiecePhase::Verifying));
        // 重复/越权交付不再被接受
        assert!(!w.on_block_delivered(addr(2), 0, 1, now).accepted);
        w.finish_piece_ok(0);
        assert_eq!(w.phase(0), Some(PiecePhase::Done));
        assert_eq!(w.lease_count(), 0);
    }

    #[test]
    fn next_unrequested_skips_in_flight() {
        let mut w = table(&[(4, false)]);
        let now = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 3, now, Duration::from_secs(2));
        let mut in_flight = HashSet::new();
        assert_eq!(w.next_unrequested_block(addr(1), &in_flight), Some((0, 0)));
        in_flight.insert((0, 0));
        assert_eq!(w.next_unrequested_block(addr(1), &in_flight), Some((0, 1)));
        in_flight.insert((0, 1 * BLOCK_SIZE));
        in_flight.insert((0, 2 * BLOCK_SIZE));
        assert_eq!(w.next_unrequested_block(addr(1), &in_flight), None);
    }

    #[test]
    fn expiry_releases_stalled_peer_blocks_for_others() {
        let mut w = table(&[(2, false)]);
        let t0 = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 2, t0, Duration::from_millis(500));
        let t1 = t0 + Duration::from_millis(400);
        // 未超过 timeout：不回收
        assert!(w.expire_peer(addr(1), t1, t0).revoked.is_empty());
        let t2 = t0 + Duration::from_millis(600);
        let ex = w.expire_peer(addr(1), t2, t0);
        assert_eq!(ex.revoked, vec![(0, 0), (0, 1)]);
        assert_eq!(w.lease_count(), 0);
        let grant = w.lease_blocks(addr(2), 0, 2, t2, Duration::from_secs(1));
        assert_eq!(grant.blocks, vec![0, 1]);
    }

    #[test]
    fn active_peer_keeps_leases_alive_via_last_block_time() {
        let mut w = table(&[(2, false)]);
        let t0 = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 2, t0, Duration::from_millis(500));
        // 同一 peer 半秒前刚交付过别的块（或本片另一块）→ 不回收其租约
        let t1 = t0 + Duration::from_millis(700);
        let last_block = t0 + Duration::from_millis(600);
        let ex = w.expire_peer(addr(1), t1, last_block);
        assert!(ex.revoked.is_empty());
        // 真正停滞超过 timeout 才回收
        let t2 = t0 + Duration::from_millis(1200);
        let ex = w.expire_peer(addr(1), t2, last_block);
        assert_eq!(ex.revoked.len(), 2);
    }

    #[test]
    fn delivered_blocks_survive_peer_release_and_others_finish() {
        let mut w = table(&[(2, false)]);
        let now = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 1, now, Duration::from_secs(2));
        let _ = w.lease_blocks(addr(2), 0, 1, now, Duration::from_secs(2));
        assert!(w.on_block_delivered(addr(1), 0, 0, now).accepted);
        // peer1 断开：块 0 保留；peer2 的租约保留
        let rel = w.release_peer(addr(1));
        assert!(rel.reset_exclusive.is_empty());
        assert!(w.is_delivered(0, 0));
        assert!(w.is_leased_to(addr(2), 0, 1));
        let d = w.on_block_delivered(addr(2), 0, 1, now);
        assert!(d.accepted && d.piece_complete);
    }

    #[test]
    fn exclusive_piece_is_granted_whole_and_reset_on_release() {
        let mut w = table(&[(4, true)]);
        let now = Instant::now();
        let a = w.lease_blocks(addr(1), 0, 16, now, Duration::from_secs(2));
        assert!(a.exclusive);
        assert_eq!(a.blocks, vec![0, 1, 2, 3]);
        // 独占片未完成前其他 peer 拿不到
        assert!(w.lease_blocks(addr(2), 0, 16, now, Duration::from_secs(2)).is_empty());
        let d = w.on_block_delivered(addr(1), 0, 0, now);
        assert!(d.accepted && d.exclusive && !d.piece_complete);
        let rel = w.release_peer(addr(1));
        assert_eq!(rel.reset_exclusive, vec![0]);
        assert_eq!(w.delivered_count(0), 0);
        assert_eq!(w.phase(0), Some(PiecePhase::Open));
        let b = w.lease_blocks(addr(2), 0, 16, now, Duration::from_secs(2));
        assert_eq!(b.blocks, vec![0, 1, 2, 3]);
    }

    #[test]
    fn exclusive_piece_reset_on_expiry_and_reports_to_caller() {
        let mut w = table(&[(2, true)]);
        let t0 = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 16, t0, Duration::from_millis(300));
        let _ = w.on_block_delivered(addr(1), 0, 0, t0);
        let t1 = t0 + Duration::from_millis(400);
        let ex = w.expire_peer(addr(1), t1, t0);
        assert_eq!(ex.reset_exclusive, vec![0]);
        assert_eq!(w.delivered_count(0), 0);
        assert_eq!(w.phase(0), Some(PiecePhase::Open));
    }

    #[test]
    fn reset_piece_after_hash_failure_restarts_all_blocks() {
        let mut w = table(&[(2, false)]);
        let now = Instant::now();
        let _ = w.lease_blocks(addr(1), 0, 2, now, Duration::from_secs(2));
        assert!(w.on_block_delivered(addr(1), 0, 0, now).accepted);
        assert!(w.on_block_delivered(addr(1), 0, 1, now).piece_complete);
        w.reset_piece(0);
        assert_eq!(w.phase(0), Some(PiecePhase::Open));
        assert_eq!(w.delivered_count(0), 0);
        assert_eq!(w.lease_count(), 0);
        let g = w.lease_blocks(addr(2), 0, 2, now, Duration::from_secs(2));
        assert_eq!(g.blocks, vec![0, 1]);
    }

    #[test]
    fn tail_lease_size_constant_is_smaller_than_default() {
        assert!(TAIL_LEASE_BLOCKS < DEFAULT_LEASE_BLOCKS);
    }

    #[test]
    fn lease_timeout_bounds_and_scaling() {
        // 256 KiB @ 1 MB/s：预期 0.25s * 2.5 + 0.15 = 0.775s
        let t = lease_timeout(256 * 1024, 1024 * 1024);
        assert!(t >= Duration::from_millis(770) && t <= Duration::from_millis(780), "{t:?}");
        // 极高速：max(0.6s, ~0) + 0.15s = 750ms（公式下限）
        assert_eq!(
            lease_timeout(256 * 1024, 100 * 1024 * 1024),
            LEASE_TIMEOUT_MIN + LEASE_TIMEOUT_EXTRA
        );
        // 极低速/零速率：钳到上限 4s
        assert_eq!(lease_timeout(4 * 1024 * 1024, 0), LEASE_TIMEOUT_MAX);
    }

    #[test]
    fn external_block_delivery_revokes_owner_and_completes_piece() {
        let mut w = table(&[(4, false)]);
        let now = Instant::now();
        let a = w.lease_blocks(addr(1), 0, 2, now, Duration::from_secs(2));
        assert_eq!(a.blocks, vec![0, 1]);
        let _ = w.lease_blocks(addr(2), 0, 2, now, Duration::from_secs(2));
        assert_eq!(w.block_owner(0, 0), Some(addr(1)));

        // 外部中继交来块 0：租给 peer1 的块 0 必须被撤销，其后的
        // 标准交付因所有权失效被拒绝，不能重复计数。
        let d0 = w.on_external_block_delivered(0, 0, now);
        assert!(d0.accepted && !d0.piece_complete);
        assert_eq!(w.block_owner(0, 0), None);
        assert!(!w.on_block_delivered(addr(1), 0, 0, now).accepted);
        assert_eq!(w.delivered_count(0), 1);

        assert!(!w.on_external_block_delivered(0, 1, now).piece_complete);
        assert!(!w.on_external_block_delivered(0, 2, now).piece_complete);
        let last = w.on_external_block_delivered(0, 3, now);
        assert!(last.accepted && last.piece_complete);
        assert_eq!(w.phase(0), Some(PiecePhase::Verifying));
        // 完成后重复中继交付必须被拒绝
        assert!(!w.on_external_block_delivered(0, 3, now).accepted);
    }

    #[test]
    fn external_block_delivery_rejected_for_exclusive_and_leaves_lease_intact() {
        let mut w = table(&[(2, true)]);
        let now = Instant::now();
        let a = w.lease_blocks(addr(1), 0, 2, now, Duration::from_secs(2));
        assert_eq!(a.blocks, vec![0, 1]);
        let d = w.on_external_block_delivered(0, 0, now);
        assert!(!d.accepted);
        assert_eq!(w.block_owner(0, 0), Some(addr(1)));
        assert_eq!(w.delivered_count(0), 0);
        assert_eq!(w.phase(0), Some(PiecePhase::Open));
    }

    #[test]
    fn external_block_delivery_without_leases_completes_piece() {
        let mut w = table(&[(2, false)]);
        let now = Instant::now();
        let d0 = w.on_external_block_delivered(0, 0, now);
        assert!(d0.accepted && !d0.piece_complete);
        let d1 = w.on_external_block_delivered(0, 1, now);
        assert!(d1.accepted && d1.piece_complete);
        assert_eq!(w.phase(0), Some(PiecePhase::Verifying));
    }
}
