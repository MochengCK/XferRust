//! BT 反吸血订阅：抓取、解析、缓存与合并。
//!
//! 职责边界：
//! - **本模块**：把一份订阅文本（纯文本 / CIDR / 区间 / ipfilter.dat /
//!   PeerGuardian，可 gzip）解析成 IP 区间；把多份结果合并成 [`IpSet`]；
//!   维护 `~/.xfer/antileech/` 下的原始响应缓存，供断网启动时使用。
//! - **manager**：配置与持久化、调度刷新、向 BT 引擎下发快照。
//!
//! 解析遵循「坏行跳过、不整体失败」：订阅列表常混入表头、注释与半截行，
//! 一行不合法不应让整份列表作废。

use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};

use xfer_bt::{AntiLeechSnapshot, ClientRule, IpSet};

/// 单源响应体上限：正常列表（含 gzip）远小于此值，超过视为异常。
pub const MAX_SOURCE_BYTES: usize = 64 * 1024 * 1024;

/// 单源抓取超时。
pub const FETCH_TIMEOUT_SECS: u64 = 30;

/// 一份订阅文本的解析结果（未合并）。
#[derive(Debug, Clone, Default)]
pub struct ParsedList {
    pub v4: Vec<(u32, u32)>,
    pub v6: Vec<(u128, u128)>,
    /// 解析成功的区间条数（合并前）。
    pub entries: usize,
    /// 跳过的坏行数（展示与排查用）。
    pub bad_lines: usize,
}

impl ParsedList {
    pub fn is_empty(&self) -> bool {
        self.v4.is_empty() && self.v6.is_empty()
    }
}

/// 不参与拦截的 IPv4 段：回环、私网、链路本地、CGNAT、组播与保留段。
///
/// 公开列表常夹带这些命名块（IANA 的 Loopback / Link Local / Bogon），
/// 但按原样生效只会误封同机、局域网与内网 peer —— 与局域网直传冲突，
/// 对真正的吸血客户端也毫无作用，因此在解析阶段就剔除。
const RESERVED_V4: [(u128, u128); 10] = [
    (0x0000_0000, 0x00FF_FFFF), // 0.0.0.0/8
    (0x0A00_0000, 0x0AFF_FFFF), // 10.0.0.0/8
    (0x6440_0000, 0x647F_FFFF), // 100.64.0.0/10（CGNAT）
    (0x7F00_0000, 0x7FFF_FFFF), // 127.0.0.0/8
    (0xA9FE_0000, 0xA9FE_FFFF), // 169.254.0.0/16
    (0xAC10_0000, 0xAC1F_FFFF), // 172.16.0.0/12
    (0xC000_0000, 0xC000_00FF), // 192.0.0.0/24
    (0xC0A8_0000, 0xC0A8_FFFF), // 192.168.0.0/16
    (0xC612_0000, 0xC613_FFFF), // 198.18.0.0/15
    (0xE000_0000, 0xFFFF_FFFF), // 224.0.0.0/4 组播 + 240.0.0.0/4 保留
];

/// 不参与拦截的 IPv6 段（与 [`RESERVED_V4`] 同义）。
const RESERVED_V6: [(u128, u128); 4] = [
    (0, 1),                                         // :: 与 ::1
    (0xfc00_0000_0000_0000_0000_0000_0000_0000, 0xfdff_ffff_ffff_ffff_ffff_ffff_ffff_ffff), // fc00::/7
    (0xfe80_0000_0000_0000_0000_0000_0000_0000, 0xfebf_ffff_ffff_ffff_ffff_ffff_ffff_ffff), // fe80::/10
    (0xff00_0000_0000_0000_0000_0000_0000_0000, 0xffff_ffff_ffff_ffff_ffff_ffff_ffff_ffff), // ff00::/8
];

/// 从闭区间里挖掉保留段，返回剩余的公网子区间。
fn subtract_reserved<const N: usize>(
    start: u128,
    end: u128,
    reserved: &[(u128, u128); N],
) -> Vec<(u128, u128)> {
    let mut parts = vec![(start, end)];
    for &(rs, re) in reserved.iter() {
        let mut next = Vec::with_capacity(parts.len() + 1);
        for (s, e) in parts {
            if re < s || rs > e {
                next.push((s, e));
                continue;
            }
            if s < rs {
                next.push((s, rs - 1));
            }
            if e > re {
                next.push((re + 1, e));
            }
        }
        parts = next;
        if parts.is_empty() {
            break;
        }
    }
    parts
}

/// 解析一份订阅文本。
pub fn parse_blocklist(text: &str) -> ParsedList {
    let mut out = ParsedList::default();
    for raw in text.lines() {
        let line = raw.trim().trim_start_matches('\u{feff}').trim();
        if line.is_empty()
            || line.starts_with('#')
            || line.starts_with("//")
            || line.starts_with(';')
        {
            continue;
        }
        match parse_line(line) {
            Some(parsed) => {
                for (start, end) in parsed {
                    match (start, end) {
                        (IpAddr::V4(a), IpAddr::V4(b)) => {
                            for (s, e) in subtract_reserved(
                                u128::from(u32::from(a)),
                                u128::from(u32::from(b)),
                                &RESERVED_V4,
                            ) {
                                out.v4.push((s as u32, e as u32));
                                out.entries += 1;
                            }
                        }
                        (IpAddr::V6(a), IpAddr::V6(b)) => {
                            for (s, e) in subtract_reserved(
                                u128::from(a),
                                u128::from(b),
                                &RESERVED_V6,
                            ) {
                                out.v6.push((s, e));
                                out.entries += 1;
                            }
                        }
                        // 混合族（v4 起点 + v6 终点）不合法
                        _ => out.bad_lines += 1,
                    }
                }
            }
            None => out.bad_lines += 1,
        }
    }
    out
}

/// 解析单行，返回一个或多个闭区间。
fn parse_line(line: &str) -> Option<Vec<(IpAddr, IpAddr)>> {
    // ipfilter.dat：`001.002.003.000 - 001.002.003.255 , 000 , name`
    // 逗号之后是级别/名称，直接截断
    let body = line.split(',').next().unwrap_or(line).trim();
    if body.is_empty() {
        return None;
    }

    // PeerGuardian `.p2p`：`Some Name:1.2.3.0-1.2.3.255`
    // 取最后一个冒号之后的部分；只在右侧确实能解析成区间时采用
    if let Some((_, right)) = body.rsplit_once(':') {
        if right.contains('-') {
            if let Some(range) = parse_range(right) {
                return Some(vec![range]);
            }
        }
    }

    // 区间：`A.B.C.D - E.F.G.H`（两侧都必须是合法 IP）
    if body.contains('-') {
        if let Some(range) = parse_range(body) {
            return Some(vec![range]);
        }
    }

    // CIDR：`1.2.3.0/24`
    if let Some((ip_part, prefix_part)) = body.split_once('/') {
        let ip = parse_ip_literal(ip_part)?;
        let prefix: u32 = prefix_part.trim().parse().ok()?;
        return cidr_range(ip, prefix).map(|r| vec![r]);
    }

    // 单个 IP
    let ip = parse_ip_literal(body)?;
    Some(vec![(ip, ip)])
}

/// 解析 `start-end`（允许两侧空白）。
fn parse_range(raw: &str) -> Option<(IpAddr, IpAddr)> {
    let (left, right) = raw.split_once('-')?;
    let start = parse_ip_literal(left)?;
    let end = parse_ip_literal(right)?;
    if std::mem::discriminant(&start) != std::mem::discriminant(&end) {
        return None;
    }
    Some((start, end))
}

/// 解析 IP 字面量，兼容 ipfilter.dat 的零填充八位组。
///
/// `001.002.003.000` 是 ipfilter.dat 的标准写法，但 std 的 IPv4 解析
/// **拒绝前导零**（避免八进制歧义），所以这里按十进制逐段解析再组装。
fn parse_ip_literal(raw: &str) -> Option<IpAddr> {
    let s = raw.trim();
    if let Ok(ip) = s.parse::<IpAddr>() {
        return Some(ip);
    }
    if s.contains('.') && !s.contains(':') {
        let parts: Vec<&str> = s.split('.').collect();
        if parts.len() == 4 {
            let mut octets = [0u8; 4];
            for (i, part) in parts.iter().enumerate() {
                if part.is_empty() || part.len() > 3 {
                    return None;
                }
                let value: u32 = part.parse().ok()?;
                if value > 255 {
                    return None;
                }
                octets[i] = value as u8;
            }
            return Some(IpAddr::V4(Ipv4Addr::from(octets)));
        }
    }
    None
}

/// CIDR → 闭区间。
fn cidr_range(ip: IpAddr, prefix: u32) -> Option<(IpAddr, IpAddr)> {
    match ip {
        IpAddr::V4(v4) => {
            if prefix > 32 {
                return None;
            }
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            let value = u32::from(v4);
            let start = value & mask;
            let end = start | !mask;
            Some((
                IpAddr::V4(Ipv4Addr::from(start)),
                IpAddr::V4(Ipv4Addr::from(end)),
            ))
        }
        IpAddr::V6(v6) => {
            if prefix > 128 {
                return None;
            }
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            let value = u128::from(v6);
            let start = value & mask;
            let end = start | !mask;
            Some((
                IpAddr::V6(Ipv6Addr::from(start)),
                IpAddr::V6(Ipv6Addr::from(end)),
            ))
        }
    }
}

/// 解压（如需要）并转成文本。
///
/// 订阅常见 `.gz`；服务器一般不带 `Content-Encoding`，因此必须自己按
/// 魔数判断，不能依赖 HTTP 层的自动解压。
pub fn decode_body(bytes: &[u8]) -> Result<String, String> {
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut decoder = flate2::read::GzDecoder::new(bytes);
        let mut text = String::new();
        decoder
            .read_to_string(&mut text)
            .map_err(|e| format!("gzip 解压失败: {e}"))?;
        return Ok(text);
    }
    // 非 UTF-8 的列表（罕见）用有损转换：坏字节不该让整份列表失败
    Ok(String::from_utf8_lossy(bytes).into_owned())
}

/// 合并多份解析结果（区间排序、重叠/相邻合并由 [`IpSet::new`] 完成）。
pub fn merge_lists(lists: &[ParsedList]) -> IpSet {
    let mut v4 = Vec::new();
    let mut v6 = Vec::new();
    for list in lists {
        v4.extend_from_slice(&list.v4);
        v6.extend_from_slice(&list.v6);
    }
    IpSet::new(v4, v6)
}

/// 组装下发给 BT 引擎的快照。
pub fn build_snapshot(ips: IpSet, rules: Vec<ClientRule>) -> AntiLeechSnapshot {
    AntiLeechSnapshot::new(ips, rules)
}

/// 订阅缓存目录（与 session.json 同级的 `.xfer/antileech`）。
pub fn default_cache_dir() -> PathBuf {
    xfer_types::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".xfer")
        .join("antileech")
}

/// 单个订阅源的缓存文件路径：URL 的 FNV-1a 64 十六进制。
///
/// 不用 URL 本身做文件名：URL 含 `:` `/` `?`，在 Windows 上无法落盘。
/// FNV 只是稳定分桶，碰撞概率可忽略；缓存内容还会按订阅列表头重新校验。
pub fn cache_path(dir: &Path, url: &str) -> PathBuf {
    dir.join(format!("{:016x}.cache", fnv1a64(url.as_bytes())))
}

fn fnv1a64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// 抓取单个订阅源（限时 + 限体积）。
pub async fn fetch_source(client: &reqwest::Client, url: &str) -> Result<Vec<u8>, String> {
    use futures_util::StreamExt;

    let response = tokio::time::timeout(
        std::time::Duration::from_secs(FETCH_TIMEOUT_SECS),
        client.get(url).send(),
    )
    .await
    .map_err(|_| format!("订阅请求超时（{FETCH_TIMEOUT_SECS}s）"))?
    .map_err(|e| format!("订阅请求失败: {e}"))?;

    if !response.status().is_success() {
        return Err(format!("订阅返回 HTTP {}", response.status().as_u16()));
    }
    if let Some(len) = response.content_length() {
        if len as usize > MAX_SOURCE_BYTES {
            return Err(format!("订阅体积过大（{len} 字节）"));
        }
    }

    let mut stream = response.bytes_stream();
    let mut body: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("读取订阅内容失败: {e}"))?;
        if body.len() + chunk.len() > MAX_SOURCE_BYTES {
            return Err(format!("订阅体积超过上限（{} 字节）", MAX_SOURCE_BYTES));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_cidr_range_and_ipfilter() {
        let text = "\u{feff}# comment\n\
                    // another\n\
                    \n\
                    1.2.3.4\n\
                    203.0.113.0/24\n\
                    198.51.100.10 - 198.51.100.20\n\
                    005.006.007.000 - 005.006.007.255 , 000 , bad\n\
                    Microsoft:4.4.4.0-4.4.4.255\n\
                    garbage line\n";
        let parsed = parse_blocklist(text);
        assert_eq!(parsed.entries, 5);
        assert_eq!(parsed.bad_lines, 1);
        let set = merge_lists(&[parsed]);
        assert!(set.contains(&"1.2.3.4".parse().unwrap()));
        assert!(set.contains(&"203.0.113.255".parse().unwrap()));
        assert!(!set.contains(&"203.0.114.0".parse().unwrap()));
        assert!(set.contains(&"198.51.100.15".parse().unwrap()));
        assert!(set.contains(&"5.6.7.200".parse().unwrap()));
        assert!(set.contains(&"4.4.4.1".parse().unwrap()));
    }

    #[test]
    fn drops_reserved_and_private_ranges() {
        let text = "127.0.0.1\n\
                    10.0.0.0/8\n\
                    172.16.5.0/24\n\
                    192.168.0.0/16\n\
                    169.254.1.0\n\
                    ::1\n\
                    fe80::/10\n\
                    8.8.8.8\n";
        let parsed = parse_blocklist(text);
        // 只有 8.8.8.8 是可拦截的公网地址
        assert_eq!(parsed.entries, 1);
        let set = merge_lists(&[parsed]);
        assert!(set.contains(&"8.8.8.8".parse().unwrap()));
        for blocked in ["127.0.0.1", "10.1.2.3", "172.16.5.5", "192.168.1.1", "169.254.1.1"] {
            assert!(
                !set.contains(&blocked.parse().unwrap()),
                "{blocked} 属保留段，不应进入拦截集合"
            );
        }
        assert!(!set.contains(&"::1".parse().unwrap()));
        assert!(!set.contains(&"fe80::1".parse().unwrap()));
    }

    #[test]
    fn splits_public_range_around_reserved_block() {
        // 大段区间中间夹着 10/8、100.64/10、127/8：应被切开，其余仍生效
        let parsed = parse_blocklist("1.0.0.0 - 130.255.255.255\n");
        assert!(parsed.entries > 1, "跨越保留段的区间应被切开");
        let set = merge_lists(&[parsed]);
        assert!(set.contains(&"1.1.1.1".parse().unwrap()));
        assert!(set.contains(&"9.255.255.255".parse().unwrap()));
        assert!(!set.contains(&"10.0.0.1".parse().unwrap()), "10/8 必须被挖掉");
        assert!(!set.contains(&"100.64.0.1".parse().unwrap()), "CGNAT 必须被挖掉");
        assert!(!set.contains(&"127.0.0.1".parse().unwrap()), "127/8 必须被挖掉");
        assert!(set.contains(&"126.255.255.255".parse().unwrap()));
        assert!(set.contains(&"130.0.0.1".parse().unwrap()));
    }

    #[test]
    fn merges_adjacent_ranges_across_lines() {
        // 用公网段验证相邻合并（10/8 会被保留段过滤掉，不能再用）
        let parsed = parse_blocklist("2001:db8:1::/64\n2001:db8:1:1::/64\n");
        assert_eq!(parsed.entries, 2);
        let set = merge_lists(&[parsed]);
        // 相邻两段合并成一段
        assert_eq!(set.len(), 1);
        assert!(set.contains(&"2001:db8:1::5".parse().unwrap()));
        assert!(set.contains(&"2001:db8:1:1::1".parse().unwrap()));
    }

    #[test]
    fn parses_ipv6_cidr() {
        let parsed = parse_blocklist("2001:db8::/48\n");
        assert_eq!(parsed.entries, 1);
        let set = merge_lists(&[parsed]);
        assert!(set.contains(&"2001:db8::1".parse().unwrap()));
        assert!(!set.contains(&"2001:db9::1".parse().unwrap()));
    }

    #[test]
    fn decodes_gzip_body() {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(b"1.2.3.0/24\n").unwrap();
        let compressed = encoder.finish().unwrap();
        let text = decode_body(&compressed).unwrap();
        assert!(text.contains("1.2.3.0/24"));
    }

    #[test]
    fn cache_path_is_stable_and_filename_safe() {
        let dir = Path::new("/tmp/antileech");
        let a = cache_path(dir, "https://example.com/list.gz");
        let b = cache_path(dir, "https://example.com/list.gz");
        assert_eq!(a, b);
        let name = a.file_name().unwrap().to_string_lossy().to_string();
        // 16 位小写 hex + `.cache`：不含路径分隔符，Windows 也能落盘
        assert_eq!(name.len(), 16 + ".cache".len());
        assert!(name.ends_with(".cache"));
        assert!(name[..16].chars().all(|c| c.is_ascii_hexdigit()));
    }
}
