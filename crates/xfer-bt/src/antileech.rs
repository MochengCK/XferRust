//! BT 反吸血匹配：IP/CIDR 区间集合 + 客户端标识规则。
//!
//! 由上层（xfer-engine）负责订阅抓取、解析与持久化，这里只做**纯匹配**：
//! - [`IpSet`]：IPv4 / IPv6 闭区间集合，构造时排序合并，查询走二分；
//! - [`ClientRule`]：peer_id 前缀或 BEP 10 `v` 客户端名的包含匹配；
//! - [`AntiLeechSnapshot`]：两者合一，引擎以 `Arc` 整体替换实现热更新。
//!
//! 读路径（每个入站/出站连接、每个 peer 会话）都只做只读查询，
//! 不分配、不写锁。

use std::net::IpAddr;

/// IPv4 / IPv6 闭区间集合。
#[derive(Debug, Clone, Default)]
pub struct IpSet {
    /// 已排序、已合并的闭区间（u32 形式）。
    v4: Vec<(u32, u32)>,
    /// 已排序、已合并的闭区间（u128 形式）。
    v6: Vec<(u128, u128)>,
}

impl IpSet {
    /// 由原始区间构造：排序并合并重叠/相邻区间。
    ///
    /// 相邻（`next.start == cur.end + 1`）也合并 —— 订阅列表里常见
    /// 把一段网段拆成多条写，合并后二分层次更少。
    pub fn new(v4: Vec<(u32, u32)>, v6: Vec<(u128, u128)>) -> Self {
        Self {
            v4: merge_ranges(v4, |v: u32| v.checked_add(1)),
            v6: merge_ranges(v6, |v: u128| v.checked_add(1)),
        }
    }

    /// 区间条数（展示用；不是 IP 数量）。
    pub fn len(&self) -> usize {
        self.v4.len() + self.v6.len()
    }

    pub fn is_empty(&self) -> bool {
        self.v4.is_empty() && self.v6.is_empty()
    }

    /// IP 是否落在任一区间内。
    pub fn contains(&self, ip: &IpAddr) -> bool {
        match ip {
            IpAddr::V4(v4) => contains_in(&self.v4, u32::from(*v4)),
            IpAddr::V6(v6) => contains_in(&self.v6, u128::from(*v6)),
        }
    }
}

/// 排序 + 合并重叠与相邻区间。
///
/// `next` 给出「紧邻的下一个值」（`checked_add(1)`）：`start` 等于
/// `last_end + 1` 时也合并，否则相邻区间会在二分里多出一层。
fn merge_ranges<T: Copy + Ord>(
    mut ranges: Vec<(T, T)>,
    next: impl Fn(T) -> Option<T>,
) -> Vec<(T, T)> {
    // 先剔除空区间（start > end），再按起点排序
    ranges.retain(|(s, e)| s <= e);
    ranges.sort_unstable();
    let mut merged: Vec<(T, T)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        match merged.last_mut() {
            Some((_, last_end)) => {
                let touching = start <= *last_end || next(*last_end).map_or(false, |n| start <= n);
                if touching {
                    if end > *last_end {
                        *last_end = end;
                    }
                } else {
                    merged.push((start, end));
                }
            }
            None => merged.push((start, end)),
        }
    }
    merged
}

/// 二分查找：区间按起点有序且互不重叠。
fn contains_in<T: Copy + Ord>(ranges: &[(T, T)], value: T) -> bool {
    let mut lo = 0usize;
    let mut hi = ranges.len();
    while lo < hi {
        let mid = (lo + hi) / 2;
        let (start, end) = ranges[mid];
        if value < start {
            hi = mid;
        } else if value > end {
            lo = mid + 1;
        } else {
            return true;
        }
    }
    false
}

/// 客户端规则匹配目标。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientRuleTarget {
    /// BT 握手里的 20 字节 peer_id 前缀（区分大小写）。
    PeerId,
    /// BEP 10 扩展握手的 `v` 客户端名（ASCII 小写后包含匹配）。
    ClientName,
}

impl ClientRuleTarget {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PeerId => "peer_id",
            Self::ClientName => "client_name",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "peer_id" | "peerid" => Some(Self::PeerId),
            "client_name" | "clientname" | "name" => Some(Self::ClientName),
            _ => None,
        }
    }
}

/// 单条客户端拦截规则。
#[derive(Debug, Clone)]
pub struct ClientRule {
    pub target: ClientRuleTarget,
    pub pattern: String,
}

impl ClientRule {
    pub fn new(target: ClientRuleTarget, pattern: impl Into<String>) -> Self {
        Self {
            target,
            pattern: pattern.into(),
        }
    }

    /// peer_id 前缀匹配（仅 `PeerId` 目标）。
    pub fn matches_peer_id(&self, peer_id: &[u8]) -> bool {
        if self.target != ClientRuleTarget::PeerId || self.pattern.is_empty() {
            return false;
        }
        if peer_id.len() < self.pattern.len() {
            return false;
        }
        peer_id[..self.pattern.len()] == *self.pattern.as_bytes()
    }

    /// 客户端名包含匹配（仅 `ClientName` 目标，大小写不敏感）。
    pub fn matches_client_name(&self, name: &str) -> bool {
        if self.target != ClientRuleTarget::ClientName || self.pattern.is_empty() {
            return false;
        }
        name.to_ascii_lowercase()
            .contains(&self.pattern.to_ascii_lowercase())
    }
}

/// 一次下发给 BT 引擎的完整反吸血快照。
#[derive(Debug, Clone, Default)]
pub struct AntiLeechSnapshot {
    pub ips: IpSet,
    pub rules: Vec<ClientRule>,
}

impl AntiLeechSnapshot {
    pub fn new(ips: IpSet, rules: Vec<ClientRule>) -> Self {
        Self { ips, rules }
    }

    pub fn is_empty(&self) -> bool {
        self.ips.is_empty() && self.rules.is_empty()
    }

    pub fn blocks_ip(&self, ip: &IpAddr) -> bool {
        self.ips.contains(ip)
    }

    pub fn blocks_peer_id(&self, peer_id: &[u8]) -> bool {
        self.rules.iter().any(|r| r.matches_peer_id(peer_id))
    }

    pub fn blocks_client_name(&self, name: &str) -> bool {
        self.rules.iter().any(|r| r.matches_client_name(name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn v4(a: [u8; 4], b: [u8; 4]) -> (u32, u32) {
        (u32::from(Ipv4Addr::from(a)), u32::from(Ipv4Addr::from(b)))
    }

    #[test]
    fn ipset_merges_overlapping_and_adjacent_ranges() {
        let set = IpSet::new(
            vec![
                v4([10, 0, 0, 0], [10, 0, 0, 9]),
                v4([10, 0, 0, 10], [10, 0, 0, 19]),
                v4([10, 0, 0, 30], [10, 0, 0, 39]),
                v4([10, 0, 0, 35], [10, 0, 0, 36]),
            ],
            vec![],
        );
        // 前三段（0-9、10-19 相邻）并为一段，后两段重叠并为一段
        assert_eq!(set.len(), 2);
        assert!(set.contains(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))));
        assert!(set.contains(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 19))));
        assert!(set.contains(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 37))));
        assert!(!set.contains(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 25))));
        assert!(!set.contains(&IpAddr::V4(Ipv4Addr::new(10, 0, 0, 40))));
    }

    #[test]
    fn ipset_handles_single_ip_and_ipv6() {
        let set = IpSet::new(
            vec![v4([1, 2, 3, 4], [1, 2, 3, 4])],
            vec![(
                u128::from(std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0)),
                u128::from(std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0xff)),
            )],
        );
        assert!(set.contains(&IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4))));
        assert!(!set.contains(&IpAddr::V4(Ipv4Addr::new(1, 2, 3, 5))));
        assert!(set.contains(&IpAddr::V6(std::net::Ipv6Addr::new(
            0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x80
        ))));
    }

    #[test]
    fn client_rule_matches_peer_id_prefix_only() {
        let rule = ClientRule::new(ClientRuleTarget::PeerId, "-XL");
        assert!(rule.matches_peer_id(b"-XL0012-abcdefghijkl"));
        assert!(!rule.matches_peer_id(b"-qB4600-abcdefghijkl"));
        // 名称规则不参与 peer_id 匹配
        let name_rule = ClientRule::new(ClientRuleTarget::ClientName, "xunlei");
        assert!(!name_rule.matches_peer_id(b"-XL0012-abcdefghijkl"));
    }

    #[test]
    fn client_rule_matches_name_case_insensitively() {
        let rule = ClientRule::new(ClientRuleTarget::ClientName, "XunLei");
        assert!(rule.matches_client_name("xunlei 5.9"));
        assert!(rule.matches_client_name("XunLei/1.0"));
        assert!(!rule.matches_client_name("qBittorrent/4.6.0"));
    }

    #[test]
    fn snapshot_checks_both_dimensions() {
        let snap = AntiLeechSnapshot::new(
            IpSet::new(vec![v4([192, 0, 2, 0], [192, 0, 2, 255])], vec![]),
            vec![ClientRule::new(ClientRuleTarget::PeerId, "-SD")],
        );
        assert!(snap.blocks_ip(&IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10))));
        assert!(snap.blocks_peer_id(b"-SD0100-xxxxxxxxxxxx"));
        assert!(!snap.blocks_client_name("qBittorrent/4.6.0"));
        assert!(!snap.is_empty());
    }
}
