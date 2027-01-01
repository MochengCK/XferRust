//! Weft W3：双边、不可转让、按已验证字节计价的信用账本 + 1 秒微槽。
//!
//! 设计要点（对应 docs/weft-bt-acceleration.md §3.3）：
//! - **只记已验证字节**：W2 微块通过 Merkle 证明后立即结算；v1 标准块先进入
//!   `pending`，整片 SHA-1 通过后由引擎调用 [`CreditLedger::commit_piece`] 一次性
//!   结算，失败则 [`CreditLedger::rollback_piece`] 回滚，绝不奖励坏数据。
//! - **不可转让、按对端隔离**：余额只属于 `(本端, 对端地址)`，上限
//!   [`CREDIT_CAP`]（默认 16 MiB），饱和计数，不能转给第三个 peer。
//! - **先有信用才服务**：`try_serve` 依次尝试 ①已有信用（扣减）→ ②每个新 peer
//!   一次性 starter grant（1 块 = 16 KiB，且按 IP 前缀 [/24 或 /64] 每日封顶
//!   [`PREFIX_STARTER_DAILY_CAP`] 防女巫农场）→ ③每个 1 秒 epoch 一次的公平
//!   微槽（1 块）→ ④拒绝（`Deny`）。没有"负余额"，不能预支未来 epoch。
//! - **连接级生命周期**：断开连接后清理该 peer 状态（跨连接信用暂不持久化），
//!   前缀 starter 配额独立保留到自然日切换。
//!
//! 本模块是纯状态机（不碰网络/时钟/磁盘），引擎只负责传入 epoch / day /
//! 前缀并翻译 `mg`/`mb`/`mr`。

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

use crate::message::BLOCK_SIZE;

/// BEP 10 扩展握手能力位：支持 W2 微片中继（`bas`/`mg`/`mb`/`mr`）。
pub const CAP_RELAY: u32 = 0x01;
/// BEP 10 扩展握手能力位：支持 W3 字节信用微槽（本模块）。
pub const CAP_CREDIT: u32 = 0x02;

/// 单对端信用余额上限（字节）。超过则饱和，防止长期囤积与状态膨胀。
pub const CREDIT_CAP: u64 = 16 * 1024 * 1024;
/// 新 peer 一次性 starter grant：1 个 16 KiB 块。
pub const STARTER_GRANT_BYTES: u64 = BLOCK_SIZE as u64;
/// 每个 peer 每个 epoch 可用的公平/乐观微槽：1 个 16 KiB 块。
pub const FAIR_SLOT_BYTES: u64 = BLOCK_SIZE as u64;
/// 同一 IP 前缀（IPv4 /24、IPv6 /64）每日 starter 总量上限：256 KiB。
pub const PREFIX_STARTER_DAILY_CAP: u64 = 256 * 1024;
/// W3 默认微 epoch 长度（毫秒）。
pub const EPOCH_MS: u64 = 1000;

/// 防女巫聚合用的 IP 前缀：IPv4 取 /24，IPv6 取 /64。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrefixKey {
    V4([u8; 3]),
    V6([u8; 8]),
}

impl PrefixKey {
    pub fn from_ip(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(v4) => {
                let o = v4.octets();
                PrefixKey::V4([o[0], o[1], o[2]])
            }
            IpAddr::V6(v6) => {
                let o = v6.octets();
                let mut p = [0u8; 8];
                p.copy_from_slice(&o[..8]);
                PrefixKey::V6(p)
            }
        }
    }
}

/// `try_serve` 的授权结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeDecision {
    /// 消耗对端此前积累的已验证字节信用。
    Credit,
    /// 该 peer 的首次 starter grant（受前缀每日封顶约束）。
    Starter,
    /// 本 epoch 的公平/乐观微槽（每 peer 每 epoch 一块）。
    Fair,
    /// 无信用、无 starter、本 epoch 公平槽已用：本块拒绝（`mr`）。
    Deny,
}

/// 单个对端的信用与微槽状态（只在当前连接内有效）。
#[derive(Debug, Clone, Default)]
pub struct PeerCredit {
    /// 对端在本端可花费的已验证字节信用。
    pub credit: u64,
    /// 对端累计向本端贡献并通过验证的字节数（统计）。
    pub verified_from_peer: u64,
    /// 本端累计向对端提供并已结算的字节数（统计）。
    pub served_to_peer: u64,
    /// starter grant 是否已用掉（每连接一次）。
    pub starter_used: bool,
    /// 最近一次使用公平微槽的 epoch；同 epoch 不重复给。
    pub last_fair_epoch: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default)]
struct PrefixQuota {
    day: u64,
    used: u64,
}

/// 双边信用账本（上传者/下载者各自本地维护，不信任对端上报）。
#[derive(Debug, Default)]
pub struct CreditLedger {
    peers: HashMap<SocketAddr, PeerCredit>,
    /// v1 标准块 pending：`(peer, piece) -> bytes`，整片 SHA-1 通过才结算。
    pending: HashMap<(SocketAddr, u32), u64>,
    prefixes: HashMap<PrefixKey, PrefixQuota>,
    cap: u64,
    prefix_daily_cap: u64,
}

impl CreditLedger {
    pub fn new() -> Self {
        Self::with_limits(CREDIT_CAP, PREFIX_STARTER_DAILY_CAP)
    }

    pub fn with_limits(cap: u64, prefix_daily_cap: u64) -> Self {
        Self {
            peers: HashMap::new(),
            pending: HashMap::new(),
            prefixes: HashMap::new(),
            cap,
            prefix_daily_cap,
        }
    }

    /// 对端向本端上传的块已验证通过：给对端记入可花费信用（饱和到 cap）。
    /// 返回增加后的余额。
    pub fn on_verified_upload_from(&mut self, peer: SocketAddr, bytes: u64) -> u64 {
        if bytes == 0 {
            return self.credit_of(peer);
        }
        let e = self.peers.entry(peer).or_default();
        e.verified_from_peer = e.verified_from_peer.saturating_add(bytes);
        e.credit = e.credit.saturating_add(bytes).min(self.cap);
        e.credit
    }

    /// v1 标准块：先记 pending，等整片 SHA-1 校验通过再结算。
    pub fn record_pending(&mut self, peer: SocketAddr, piece: u32, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let e = self.pending.entry((peer, piece)).or_insert(0);
        *e = e.saturating_add(bytes);
    }

    /// 某片 SHA-1 通过：把该片所有贡献者的 pending 一次性结算为信用。
    /// 返回本次总结算字节数。
    pub fn commit_piece(&mut self, piece: u32) -> u64 {
        let keys: Vec<(SocketAddr, u32)> = self
            .pending
            .keys()
            .copied()
            .filter(|(_, p)| *p == piece)
            .collect();
        let mut total = 0u64;
        for key in keys {
            if let Some(bytes) = self.pending.remove(&key) {
                total = total.saturating_add(bytes);
                self.on_verified_upload_from(key.0, bytes);
            }
        }
        total
    }

    /// 某片 SHA-1 失败/重置：丢弃该片全部 pending（不结算），返回丢弃字节数。
    pub fn rollback_piece(&mut self, piece: u32) -> u64 {
        let keys: Vec<(SocketAddr, u32)> = self
            .pending
            .keys()
            .copied()
            .filter(|(_, p)| *p == piece)
            .collect();
        let mut total = 0u64;
        for key in keys {
            if let Some(bytes) = self.pending.remove(&key) {
                total = total.saturating_add(bytes);
            }
        }
        total
    }

    /// 尝试授权向 `peer` 发送 `bytes` 字节的已验证微块。
    ///
    /// - `epoch`：当前 1 秒微周期序号（调用方可用单调时钟毫秒 / [`EPOCH_MS`]）；
    /// - `day`：自然日序号（用于前缀 starter 日配额重置）；
    /// - `prefix`：对端 IP 前缀（IPv4 /24 或 IPv6 /64）。
    ///
    /// 成功时立即扣信用/消耗 starter 或公平槽（授权即成交，防同一余额双花）；
    /// 失败返回 [`ServeDecision::Deny`] 且不修改任何状态。
    pub fn try_serve(
        &mut self,
        peer: SocketAddr,
        bytes: u64,
        epoch: u64,
        day: u64,
        prefix: PrefixKey,
    ) -> ServeDecision {
        if bytes == 0 {
            return ServeDecision::Deny;
        }
        let cap = self.cap;
        let prefix_cap = self.prefix_daily_cap;

        // 先处理已有信用（不依赖 epoch/前缀；余额足够才扣）。
        let has_credit = self
            .peers
            .get(&peer)
            .map(|e| e.credit >= bytes)
            .unwrap_or(false);
        if has_credit {
            let e = self.peers.get_mut(&peer).unwrap();
            e.credit -= bytes;
            e.served_to_peer = e.served_to_peer.saturating_add(bytes);
            return ServeDecision::Credit;
        }

        // starter：每连接一次 + 前缀每日封顶。
        let starter_available = self
            .peers
            .get(&peer)
            .map(|e| !e.starter_used)
            .unwrap_or(true)
            && bytes <= STARTER_GRANT_BYTES;
        if starter_available {
            let q = self.prefixes.entry(prefix).or_insert(PrefixQuota {
                day,
                used: 0,
            });
            if q.day != day {
                q.day = day;
                q.used = 0;
            }
            if q.used.saturating_add(bytes) <= prefix_cap {
                q.used = q.used.saturating_add(bytes);
                let e = self.peers.entry(peer).or_default();
                e.starter_used = true;
                e.served_to_peer = e.served_to_peer.saturating_add(bytes);
                // 说明：cap 仅限制余额上限，单块 starter 本身 ≤16 KiB。
                let _ = cap;
                return ServeDecision::Starter;
            }
        }

        // 公平/乐观微槽：每 peer 每 epoch 最多一块（避免新 peer 永久饥饿，
        // 但也不能靠重建连接无限领 starter）。
        if bytes <= FAIR_SLOT_BYTES {
            let e = self.peers.entry(peer).or_default();
            if e.last_fair_epoch != Some(epoch) {
                e.last_fair_epoch = Some(epoch);
                e.served_to_peer = e.served_to_peer.saturating_add(bytes);
                return ServeDecision::Fair;
            }
        }
        ServeDecision::Deny
    }

    /// 当前对端信用余额。
    pub fn credit_of(&self, peer: SocketAddr) -> u64 {
        self.peers.get(&peer).map(|e| e.credit).unwrap_or(0)
    }

    /// 对端累计贡献并通过验证的字节（统计）。
    pub fn verified_from_peer(&self, peer: SocketAddr) -> u64 {
        self.peers
            .get(&peer)
            .map(|e| e.verified_from_peer)
            .unwrap_or(0)
    }

    /// 本端累计向对端结算的字节（统计）。
    pub fn served_to_peer(&self, peer: SocketAddr) -> u64 {
        self.peers
            .get(&peer)
            .map(|e| e.served_to_peer)
            .unwrap_or(0)
    }

    pub fn starter_used(&self, peer: SocketAddr) -> bool {
        self.peers
            .get(&peer)
            .map(|e| e.starter_used)
            .unwrap_or(false)
    }

    pub fn pending_bytes(&self) -> u64 {
        self.pending.values().copied().sum()
    }

    /// 某前缀在指定自然日已用 starter 字节（测试/诊断）。
    pub fn prefix_used(&self, prefix: PrefixKey, day: u64) -> u64 {
        self.prefixes
            .get(&prefix)
            .filter(|q| q.day == day)
            .map(|q| q.used)
            .unwrap_or(0)
    }

    pub fn tracked_peers(&self) -> usize {
        self.peers.len()
    }

    /// 连接断开：清理该对端的账本与 pending（连接级信用，不跨连接转让）。
    pub fn on_peer_disconnect(&mut self, peer: SocketAddr) {
        self.peers.remove(&peer);
        self.pending.retain(|(p, _), _| *p != peer);
    }
}

/// 把单调毫秒换算成 W3 微 epoch 序号。
pub fn epoch_index(now_ms: u64) -> u64 {
    now_ms / EPOCH_MS
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn peer(last: u8) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::new(198, 51, 100, last), 6881))
    }

    fn pfx(last: u8) -> PrefixKey {
        PrefixKey::from_ip(IpAddr::V4(Ipv4Addr::new(198, 51, 100, last)))
    }

    #[test]
    fn verified_credit_is_capped_and_pending_not_spendable_until_commit() {
        let mut l = CreditLedger::with_limits(40_000, PREFIX_STARTER_DAILY_CAP);
        let a = peer(1);
        // pending 未提交前不算可花费信用：starter/fair 之外的第三块必须被拒。
        l.record_pending(a, 0, STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(a), 0);
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, 1, 1, pfx(1)),
            ServeDecision::Starter
        );
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, 1, 1, pfx(1)),
            ServeDecision::Fair
        );
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, 1, 1, pfx(1)),
            ServeDecision::Deny
        );
        // 提交后获得信用，可立即消费（即使同一 epoch 且 starter/fair 已用）。
        assert_eq!(l.commit_piece(0), STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(a), STARTER_GRANT_BYTES);
        assert_eq!(l.pending_bytes(), 0);
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, 1, 1, pfx(1)),
            ServeDecision::Credit
        );
        assert_eq!(l.credit_of(a), 0);
        // 饱和上限：持续贡献不超 cap。
        for _ in 0..10 {
            l.on_verified_upload_from(a, 30_000);
        }
        assert_eq!(l.credit_of(a), 40_000);
        assert_eq!(l.verified_from_peer(a), STARTER_GRANT_BYTES + 300_000);
    }

    #[test]
    fn rollback_discards_pending_without_credit() {
        let mut l = CreditLedger::new();
        let a = peer(2);
        l.record_pending(a, 3, 2 * STARTER_GRANT_BYTES);
        l.record_pending(a, 4, STARTER_GRANT_BYTES);
        assert_eq!(l.rollback_piece(3), 2 * STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(a), 0);
        assert_eq!(l.pending_bytes(), STARTER_GRANT_BYTES);
        assert_eq!(l.commit_piece(4), STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(a), STARTER_GRANT_BYTES);
    }

    #[test]
    fn commit_piece_credits_each_contributing_peer_separately() {
        let mut l = CreditLedger::new();
        let a = peer(3);
        let b = peer(4);
        let c = peer(5);
        l.record_pending(a, 0, 2 * STARTER_GRANT_BYTES);
        l.record_pending(b, 0, STARTER_GRANT_BYTES);
        l.record_pending(c, 1, STARTER_GRANT_BYTES);
        assert_eq!(l.commit_piece(0), 3 * STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(a), 2 * STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(b), STARTER_GRANT_BYTES);
        assert_eq!(l.credit_of(c), 0);
        assert_eq!(l.pending_bytes(), STARTER_GRANT_BYTES);
    }

    #[test]
    fn fair_slot_resets_next_epoch_but_credit_is_not_needed_repeatedly() {
        let mut l = CreditLedger::new();
        let a = peer(6);
        let e0 = epoch_index(1_999);
        let e1 = epoch_index(2_000);
        assert_eq!(e0, 1);
        assert_eq!(e1, 2);
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, e0, 7, pfx(6)),
            ServeDecision::Starter
        );
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, e0, 7, pfx(6)),
            ServeDecision::Fair
        );
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, e0, 7, pfx(6)),
            ServeDecision::Deny
        );
        // 下一个 epoch 公平槽恢复；但 starter 不会再次发放。
        assert_eq!(
            l.try_serve(a, STARTER_GRANT_BYTES, e1, 7, pfx(6)),
            ServeDecision::Fair
        );
        assert_eq!(l.starter_used(a), true);
    }

    #[test]
    fn starter_prefix_daily_cap_limits_sybil_farm_and_resets_next_day() {
        // 前缀 cap 设 2 块，便于验证 /24 聚合封顶。
        let mut l = CreditLedger::with_limits(CREDIT_CAP, 2 * STARTER_GRANT_BYTES);
        let p = pfx(9);
        assert_eq!(
            l.try_serve(peer(9), STARTER_GRANT_BYTES, 0, 100, p),
            ServeDecision::Starter
        );
        assert_eq!(
            l.try_serve(peer(10), STARTER_GRANT_BYTES, 0, 100, p),
            ServeDecision::Starter
        );
        // 同 /24 第 3 个地址：starter 配额耗尽，但作为新 peer 仍可拿公平槽，
        // 不会被直接拒绝（防止新 peer 零服务），但拿不到 Starter。
        assert_eq!(
            l.try_serve(peer(11), STARTER_GRANT_BYTES, 0, 100, p),
            ServeDecision::Fair
        );
        assert_eq!(l.prefix_used(p, 100), 2 * STARTER_GRANT_BYTES);
        // 不同 /24 前缀不受影响（203.0.113.0/24 是另一个前缀）。
        let other_peer = SocketAddr::from((Ipv4Addr::new(203, 0, 113, 11), 6881));
        let other_pfx =
            PrefixKey::from_ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 11)));
        assert_eq!(
            l.try_serve(other_peer, STARTER_GRANT_BYTES, 0, 100, other_pfx),
            ServeDecision::Starter
        );
        // 次日配额重置，可再拿 Starter。
        assert_eq!(
            l.try_serve(peer(12), STARTER_GRANT_BYTES, 0, 101, p),
            ServeDecision::Starter
        );
        assert_eq!(l.prefix_used(p, 101), STARTER_GRANT_BYTES);
    }

    #[test]
    fn oversized_request_is_not_authorized() {
        let mut l = CreditLedger::new();
        let a = peer(20);
        // 单次请求超过 starter/fair 单块上限：无信用时只能 Deny。
        assert_eq!(
            l.try_serve(a, 2 * STARTER_GRANT_BYTES, 0, 1, pfx(20)),
            ServeDecision::Deny
        );
        l.on_verified_upload_from(a, 2 * STARTER_GRANT_BYTES);
        assert_eq!(
            l.try_serve(a, 2 * STARTER_GRANT_BYTES, 0, 1, pfx(20)),
            ServeDecision::Credit
        );
        assert_eq!(l.credit_of(a), 0);
    }

    #[test]
    fn prefix_keys_group_ipv4_24_and_ipv6_64() {
        let v4a = PrefixKey::from_ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10)));
        let v4b = PrefixKey::from_ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 250)));
        let v4c = PrefixKey::from_ip(IpAddr::V4(Ipv4Addr::new(192, 0, 3, 10)));
        assert_eq!(v4a, v4b);
        assert_ne!(v4a, v4c);
        let v6a = PrefixKey::from_ip(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 1, 0, 0, 1)));
        let v6b = PrefixKey::from_ip(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 1, 0, 0, 2)));
        let v6c = PrefixKey::from_ip(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 2, 1, 0, 0, 1)));
        assert_eq!(v6a, v6b);
        assert_ne!(v6a, v6c);
    }

    #[test]
    fn disconnect_clears_peer_credit_and_pending() {
        let mut l = CreditLedger::new();
        let a = peer(30);
        let b = peer(31);
        l.on_verified_upload_from(a, STARTER_GRANT_BYTES);
        l.record_pending(a, 0, STARTER_GRANT_BYTES);
        l.record_pending(b, 0, STARTER_GRANT_BYTES);
        l.on_peer_disconnect(a);
        assert_eq!(l.credit_of(a), 0);
        assert_eq!(l.pending_bytes(), STARTER_GRANT_BYTES);
        assert_eq!(l.tracked_peers(), 0, "只挂 pending 的 b 尚未进入 peers 表");
        assert_eq!(l.commit_piece(0), STARTER_GRANT_BYTES);
        assert_eq!(l.tracked_peers(), 1);
        assert_eq!(l.credit_of(b), STARTER_GRANT_BYTES);
    }
}
