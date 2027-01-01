//! BEP 52（BitTorrent v2 / hybrid）元数据解析与 Merkle 块证明。
//!
//! 只实现「hybrid 种子（同时含 v1 pieces 与 v2 file tree / piece layers）」
//! 所需的解析与校验；v2-only 种子目前仍由上层拒绝（引擎数据面仍按 v1 片
//! 位图调度）。核心产物是 [`V2Meta::piece_hashes`]：把 v1 片索引映射到
//! 该片对应的 v2 片级 Merkle 根，供 W2 微片（16 KiB 块）逐块校验与中继。
//!
//! Merkle 规则严格按 BEP 52 参考实现：
//! - 叶子 = SHA-256(实际块字节)，最后一块可不足 16 KiB（直接哈希实际字节）；
//! - 超出文件末尾的叶子用 32 字节全零占位（不是 SHA-256(zeros)）；
//! - 每片（piece_length，2 的幂且 ≥16 KiB）的块数 = piece_length / 16 KiB；
//! - 文件根 = 片哈希补齐到 2 的幂（补 `root_hash(repeat(0, blocks_per_piece))`）
//!   后的 Merkle 根；
//! - `piece layers` 只收录文件长度 > piece_length 的文件，值为该文件全部
//!   非填充片哈希顺序拼接（每片 32 字节）。
//!
//! 注意：本模块的 `verify_block_proof` 只校验「块 → 片哈希」这一段；
//! 片哈希本身是否可信由 [`V2Meta`] 在解析 `.torrent` 时根校验保证。

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::{Info, Value};

/// BEP 52 固定叶子大小：16 KiB。
pub const V2_BLOCK_SIZE: usize = 16 * 1024;
/// SHA-256 摘要长度。
pub const V2_HASH_LEN: usize = 32;

/// 计算单个数据块的 v2 叶子哈希（SHA-256(块实际字节)）。
pub fn block_hash(block: &[u8]) -> [u8; V2_HASH_LEN] {
    let mut h = Sha256::new();
    h.update(block);
    h.finalize().into()
}

/// 计算 2 的幂个叶子的二叉 Merkle 根（父 = SHA-256(left || right)）。
pub fn merkle_root(leaves: &[[u8; V2_HASH_LEN]]) -> Option<[u8; V2_HASH_LEN]> {
    if leaves.is_empty() || !leaves.len().is_power_of_two() {
        return None;
    }
    let mut cur = leaves.to_vec();
    while cur.len() > 1 {
        let mut next = Vec::with_capacity(cur.len() / 2);
        for pair in cur.chunks_exact(2) {
            let mut h = Sha256::new();
            h.update(pair[0]);
            h.update(pair[1]);
            next.push(h.finalize().into());
        }
        cur = next;
    }
    Some(cur[0])
}

/// 将叶子用 `pad` 补到下一个 2 的幂后求 Merkle 根。
pub fn merkle_root_padded(
    leaves: &[[u8; V2_HASH_LEN]],
    pad: [u8; V2_HASH_LEN],
) -> Option<[u8; V2_HASH_LEN]> {
    if leaves.is_empty() {
        return None;
    }
    let n = leaves.len().next_power_of_two();
    let mut v = leaves.to_vec();
    v.resize(n, pad);
    merkle_root(&v)
}

/// 给定完整的 2 的幂个叶子哈希，计算 `block_index` 的 Merkle 证明（自底向上
/// 的兄弟哈希序列，长度 = log2(leaves)）。
pub fn block_proof(
    block_hashes: &[[u8; V2_HASH_LEN]],
    block_index: usize,
) -> Option<Vec<[u8; V2_HASH_LEN]>> {
    let n = block_hashes.len();
    if n == 0 || !n.is_power_of_two() || block_index >= n {
        return None;
    }
    let depth = n.trailing_zeros() as usize;
    let mut proof = Vec::with_capacity(depth);
    let mut idx = block_index;
    let mut cur = block_hashes.to_vec();
    while cur.len() > 1 {
        proof.push(cur[idx ^ 1]);
        let mut next = Vec::with_capacity(cur.len() / 2);
        for pair in cur.chunks_exact(2) {
            let mut h = Sha256::new();
            h.update(pair[0]);
            h.update(pair[1]);
            next.push(h.finalize().into());
        }
        cur = next;
        idx >>= 1;
    }
    Some(proof)
}

/// 校验一个 16 KiB 块到片级 Merkle 根的证明。
///
/// `proof` 长度决定片内叶子数（2^proof.len()）；`block_index` 必须落在
/// 叶子范围内。对最后一个不足 16 KiB 的块，调用方应传入**实际字节**。
pub fn verify_block_proof(
    block: &[u8],
    block_index: u32,
    piece_hash: [u8; V2_HASH_LEN],
    proof: &[[u8; V2_HASH_LEN]],
) -> bool {
    // 防御异常深证明（2^24 叶子 × 16KiB = 256GiB 单片，远超实际种子）。
    if proof.len() > 24 {
        return false;
    }
    let leaf_count = 1u64 << proof.len();
    if block_index as u64 >= leaf_count {
        return false;
    }
    let mut cur = block_hash(block);
    let mut idx = block_index;
    for sib in proof {
        let mut h = Sha256::new();
        if idx & 1 == 0 {
            h.update(cur);
            h.update(*sib);
        } else {
            h.update(*sib);
            h.update(cur);
        }
        cur = h.finalize().into();
        idx >>= 1;
    }
    cur == piece_hash
}

/// 把哈希数组编码为紧凑二进制（每项 32 字节，wire / piece layers 用）。
pub fn encode_hashes(hashes: &[[u8; V2_HASH_LEN]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(hashes.len() * V2_HASH_LEN);
    for h in hashes {
        out.extend_from_slice(h);
    }
    out
}

/// 解析每项 32 字节的哈希串；长度不是 32 的倍数返回 None。
pub fn decode_hashes(bytes: &[u8]) -> Option<Vec<[u8; V2_HASH_LEN]>> {
    if bytes.len() % V2_HASH_LEN != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / V2_HASH_LEN);
    for chunk in bytes.chunks_exact(V2_HASH_LEN) {
        let mut h = [0u8; V2_HASH_LEN];
        h.copy_from_slice(chunk);
        out.push(h);
    }
    Some(out)
}

/// v2 文件树里的单个非空文件（或零字节文件）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2File {
    /// 相对 torrent 根目录的路径段（已清洗路径穿越字符）。
    pub path: Vec<String>,
    pub length: u64,
    /// `pieces root`（非空文件必须存在）。
    pub pieces_root: Option<[u8; V2_HASH_LEN]>,
    /// 该文件的逐片哈希；仅当 `piece layers` 可用且通过根校验时完整。
    pub piece_hashes: Vec<[u8; V2_HASH_LEN]>,
}

/// BEP 52 v2 / hybrid 元数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2Meta {
    pub meta_version: u32,
    pub files: Vec<V2File>,
    /// v1 片索引 → 可在 16 KiB 块粒度做 Merkle 校验的**整片**哈希。
    ///
    /// 只映射「整片全部是真实文件数据（文件长度覆盖整片）」的片：跨文件、
    /// 末尾含 padding 或不足一片的 v2 片留 `None`，引擎回退 v1 SHA-1 完整性
    /// 校验，不参与微片中继。这样每个可映射片恰好有 `piece_length / 16KiB`
    /// 个完整 16 KiB 块，块索引与 v1 `begin / 16KiB` 一一对应。
    pub piece_hashes: Vec<Option<[u8; V2_HASH_LEN]>>,
}

impl V2Meta {
    /// 该 v1 片是否具备可信的 v2 整片哈希（可做微片校验/中继）。
    pub fn piece_hash(&self, piece_index: u32) -> Option<[u8; V2_HASH_LEN]> {
        self.piece_hashes
            .get(piece_index as usize)
            .copied()
            .flatten()
    }

    /// 具备 v2 整片哈希的片数（诊断/测试用）。
    pub fn mapped_piece_count(&self) -> usize {
        self.piece_hashes.iter().filter(|h| h.is_some()).count()
    }
}

/// 解析 info 字典里的 `file tree`，得到路径 / 长度 / pieces root。
fn parse_file_tree(root: &Value) -> Result<Vec<V2File>, String> {
    let root_dict = root
        .as_dict()
        .ok_or_else(|| "file tree 必须是字典".to_string())?;
    if root_dict.contains_key(b"".as_slice()) {
        return Err("file tree 根不能直接是文件".into());
    }
    let mut out = Vec::new();
    let mut path = Vec::new();
    walk_file_tree(root_dict, &mut path, &mut out)?;
    if out.is_empty() {
        return Err("file tree 为空".into());
    }
    Ok(out)
}

fn walk_file_tree(
    dict: &BTreeMap<Vec<u8>, Value>,
    path: &mut Vec<String>,
    out: &mut Vec<V2File>,
) -> Result<(), String> {
    if let Some(meta) = dict.get(b"".as_slice()) {
        // 叶子：只允许 "" 这一个键
        if dict.len() != 1 {
            return Err("file tree 叶子节点不能有兄弟项".into());
        }
        let fd = meta
            .as_dict()
            .ok_or_else(|| "file tree 文件属性必须是字典".to_string())?;
        let length = fd
            .get(b"length".as_slice())
            .and_then(Value::as_int)
            .filter(|&n| n >= 0)
            .ok_or_else(|| "file tree 文件缺少合法 length".to_string())? as u64;
        let pieces_root = match fd.get(b"pieces root".as_slice()) {
            Some(Value::Bytes(b)) => {
                if b.len() != V2_HASH_LEN {
                    return Err(format!(
                        "pieces root 长度 {} 不是 32 字节",
                        b.len()
                    ));
                }
                let mut h = [0u8; V2_HASH_LEN];
                h.copy_from_slice(b);
                Some(h)
            }
            Some(_) => return Err("pieces root 必须是字符串".into()),
            None => None,
        };
        if length > 0 && pieces_root.is_none() {
            return Err("非空文件缺少 pieces root".into());
        }
        if path.is_empty() {
            return Err("file tree 文件路径为空".into());
        }
        out.push(V2File {
            path: path.clone(),
            length,
            pieces_root,
            piece_hashes: Vec::new(),
        });
        return Ok(());
    }

    for (key, child) in dict {
        if key.is_empty() {
            return Err("file tree 存在空路径键".into());
        }
        let seg = crate::torrent::sanitize_segment(&xfer_types::text::decode_text(key));
        path.push(seg);
        let child_dict = child
            .as_dict()
            .ok_or_else(|| "file tree 节点必须是字典".to_string())?;
        walk_file_tree(child_dict, path, out)?;
        path.pop();
    }
    Ok(())
}

/// 解析并校验 v2/hybrid 元数据。
///
/// - `info_dict`：info 字典原值；
/// - `info`：已解析的 v1 信息（必须存在以便映射片索引）；
/// - `piece_layers`：顶层 `piece layers` 字典；`None` 表示当前只有 info
///   （例如 ut_metadata 磁力获取阶段）；
/// - `require_layers`：`.torrent` 解析时为 true，要求 v2 顶层字段完整；
///   磁力 info-only 时为 false，仅解析文件树与单片文件哈希。
pub(crate) fn parse_v2_meta(
    info_dict: &BTreeMap<Vec<u8>, Value>,
    info: &Info,
    piece_layers: Option<&BTreeMap<Vec<u8>, Value>>,
    require_layers: bool,
) -> Result<V2Meta, String> {
    let meta_version = match info_dict.get(b"meta version".as_slice()) {
        Some(Value::Int(v)) => *v,
        Some(_) => return Err("meta version 必须是整数".into()),
        None => return Err("缺少 meta version".into()),
    };
    if meta_version != 2 {
        return Err(format!("不支持的 meta version: {meta_version}"));
    }
    if meta_version == 2 && info_dict.get(b"meta version".as_slice()).is_some() {
        // 后续若出现 v3+，上面已拒绝。
    }
    let file_tree_val = info_dict
        .get(b"file tree".as_slice())
        .ok_or_else(|| "meta version 2 缺少 file tree".to_string())?;
    let mut files = parse_file_tree(file_tree_val)?;

    // 片长必须是 ≥16KiB 的 2 的幂（BEP 52 硬性要求），且是 16KiB 的整数倍。
    let pl = info.piece_length;
    if pl < V2_BLOCK_SIZE as u64 || !pl.is_power_of_two() || pl % V2_BLOCK_SIZE as u64 != 0 {
        return Err(format!(
            "v2 piece length {pl} 不是 ≥16KiB 的 2 的幂（且为 16KiB 倍数）"
        ));
    }
    let blocks_per_piece = (pl / V2_BLOCK_SIZE as u64) as usize;
    if !blocks_per_piece.is_power_of_two() || blocks_per_piece == 0 {
        return Err("v2 每片块数不是 2 的幂".into());
    }
    // 每片缺失块用零叶子占位后，一个满片的哈希（用于文件根补位）。
    let zero_leaves = vec![[0u8; V2_HASH_LEN]; blocks_per_piece];
    let pad_piece_hash =
        merkle_root(&zero_leaves).ok_or_else(|| "计算 pad_piece_hash 失败".to_string())?;

    let layers_dict = match piece_layers {
        Some(d) => Some(
            d.iter()
                .map(|(k, v)| {
                    if k.len() != V2_HASH_LEN {
                        return Err("piece layers 键长度不是 32 字节".to_string());
                    }
                    let mut root = [0u8; V2_HASH_LEN];
                    root.copy_from_slice(k);
                    let bytes = v
                        .as_bytes()
                        .ok_or_else(|| "piece layers 值必须是字符串".to_string())?;
                    if bytes.len() % V2_HASH_LEN != 0 {
                        return Err("piece layers 值长度不是 32 的倍数".into());
                    }
                    Ok((root, bytes.to_vec()))
                })
                .collect::<Result<BTreeMap<[u8; V2_HASH_LEN], Vec<u8>>, String>>()?,
        ),
        None => None,
    };
    if require_layers && layers_dict.is_none() {
        return Err("v2 torrent 缺少顶层 piece layers".into());
    }

    // 先校验每个文件的 piece layers / pieces root，再和 v1 files 对齐。
    for f in &mut files {
        if f.length == 0 {
            f.piece_hashes.clear();
            continue;
        }
        let root = f
            .pieces_root
            .ok_or_else(|| "非空文件缺少 pieces root".to_string())?;
        if f.length <= pl {
            // 文件不超过一片：pieces root 自身就是唯一片哈希。
            f.piece_hashes = vec![root];
            continue;
        }
        let n = f.length.div_ceil(pl) as usize;
        match &layers_dict {
            Some(map) => {
                let raw = map.get(&root).ok_or_else(|| {
                    format!("piece layers 缺少文件 {:?} 的根条目", f.path)
                })?;
                if raw.len() != n * V2_HASH_LEN {
                    return Err(format!(
                        "文件 {:?} 的 piece layers 长度 {} != 32×{n}",
                        f.path,
                        raw.len()
                    ));
                }
                let hashes = decode_hashes(raw)
                    .ok_or_else(|| "piece layers 编码非法".to_string())?;
                let computed = merkle_root_padded(&hashes, pad_piece_hash)
                    .ok_or_else(|| "计算文件 Merkle 根失败".to_string())?;
                if computed != root {
                    return Err(format!(
                        "文件 {:?} 的 piece layers 与 pieces root 不一致",
                        f.path
                    ));
                }
                f.piece_hashes = hashes;
            }
            None => {
                // info-only（磁力）：没有 piece layers，无法验证/获取多片文件的片哈希。
                f.piece_hashes.clear();
            }
        }
    }

    // 与 v1 文件表对齐：按路径/长度匹配真实文件（跳过 padding），建立
    // v1 片索引 → 满片 v2 片哈希 的映射。
    let mut v1_real: BTreeMap<Vec<String>, (u64, u64)> = BTreeMap::new();
    let mut cursor = 0u64;
    for fe in &info.files {
        let start = cursor;
        cursor += fe.length;
        if !fe.is_padding {
            v1_real.insert(fe.path.clone(), (start, fe.length));
        }
    }
    let mut matched_paths = std::collections::HashSet::new();
    let mut piece_hashes: Vec<Option<[u8; V2_HASH_LEN]>> =
        vec![None; info.piece_count() as usize];
    for f in &files {
        if f.length == 0 {
            // 空文件：v1 里可存在同路径 0 长度条目；不占片。
            if let Some((_, len)) = v1_real.get(&f.path) {
                if *len != 0 {
                    return Err(format!("v2/v1 文件长度不一致: {:?}", f.path));
                }
                matched_paths.insert(f.path.clone());
            }
            continue;
        }
        let (offset, v1_len) = *v1_real.get(&f.path).ok_or_else(|| {
            format!("v2 文件 {:?} 在 v1 文件列表里不存在（不是合法 hybrid）", f.path)
        })?;
        if v1_len != f.length {
            return Err(format!(
                "v2/v1 文件长度不一致: {:?} (v2={} v1={})",
                f.path, f.length, v1_len
            ));
        }
        if offset % pl != 0 {
            return Err(format!(
                "v2 文件 {:?} 起始偏移 {offset} 未按片边界 {pl} 对齐",
                f.path
            ));
        }
        matched_paths.insert(f.path.clone());
        if f.piece_hashes.is_empty() {
            // info-only 且多片文件：没有片哈希可映射；仍须通过上面的对齐检查。
            continue;
        }
        let start_piece = (offset / pl) as usize;
        for (i, hash) in f.piece_hashes.iter().enumerate() {
            let file_remain = f.length - (i as u64) * pl;
            // 只有整片都是真实文件数据时才进入微片映射；文件末尾不足一片的
            // 部分（可能叠加 v1 padding）交给 v1 SHA-1 校验。
            if file_remain < pl {
                continue;
            }
            let Some(slot) = piece_hashes.get_mut(start_piece + i) else {
                return Err(format!("v2 片索引越界: {:?} piece {}", f.path, i));
            };
            if slot.is_some() {
                return Err("v2 文件在 v1 片空间里发生重叠".into());
            }
            *slot = Some(*hash);
        }
    }
    // v1 侧的每个真实文件都必须能在 v2 文件树中找到对应项。
    for path in v1_real.keys() {
        if !matched_paths.contains(path) {
            return Err(format!("v1 文件 {path:?} 未出现在 v2 file tree（不是合法 hybrid）"));
        }
    }
    Ok(V2Meta {
        meta_version: 2,
        files,
        piece_hashes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bytes, dict, encode, int, list};
    use std::collections::BTreeMap;

    fn sha256(data: &[u8]) -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(data);
        h.finalize().into()
    }

    #[test]
    fn merkle_root_and_proof_roundtrip() {
        let blocks: Vec<Vec<u8>> = (0..8u8)
            .map(|i| vec![i.wrapping_mul(31); V2_BLOCK_SIZE])
            .collect();
        let leaves: Vec<[u8; 32]> = blocks.iter().map(|b| block_hash(b)).collect();
        let root = merkle_root(&leaves).unwrap();
        for (i, b) in blocks.iter().enumerate() {
            let proof = block_proof(&leaves, i).unwrap();
            assert_eq!(proof.len(), 3);
            assert!(verify_block_proof(b, i as u32, root, &proof));
            // 容忍不了任何字节篡改
            let mut bad = b.clone();
            bad[0] ^= 0xFF;
            assert!(!verify_block_proof(&bad, i as u32, root, &proof));
            // 也容忍不了索引/兄弟哈希篡改
            assert!(!verify_block_proof(b, (i as u32 + 1) % 8, root, &proof));
            let mut bad_proof = proof.clone();
            bad_proof[0][0] ^= 1;
            assert!(!verify_block_proof(b, i as u32, root, &bad_proof));
        }
    }

    #[test]
    fn last_short_block_hashes_actual_bytes_and_zero_leaves_pad() {
        // 单块文件：根 = SHA256(实际字节)
        let b = b"hello v2";
        let h = block_hash(b);
        assert_eq!(h, sha256(b));
        assert!(verify_block_proof(b, 0, h, &[]));
        assert!(!verify_block_proof(b"hello v3", 0, h, &[]));
        // 3 个真实块 + 1 个零叶子（下一 2 的幂）
        let leaves = vec![block_hash(b"a"), block_hash(b"b"), block_hash(b"c"), [0u8; 32]];
        let root = merkle_root(&leaves).unwrap();
        for i in 0..3 {
            let proof = block_proof(&leaves, i).unwrap();
            let blk = [b"a", b"b", b"c"][i];
            assert!(verify_block_proof(blk, i as u32, root, &proof));
        }
    }

    #[test]
    fn merkle_root_requires_power_of_two() {
        assert!(merkle_root(&[]).is_none());
        assert!(merkle_root(&[[0u8; 32]; 3]).is_none());
        assert_eq!(merkle_root(&[[7u8; 32]]).unwrap(), [7u8; 32]);
        assert!(block_proof(&[[0u8; 32]; 2], 2).is_none());
        assert!(!verify_block_proof(b"x", 4, [0u8; 32], &[[0u8; 32], [0u8; 32]]));
    }

    #[test]
    fn encode_decode_hashes() {
        let hs = vec![[1u8; 32], [2u8; 32]];
        let raw = encode_hashes(&hs);
        assert_eq!(raw.len(), 64);
        assert_eq!(decode_hashes(&raw).unwrap(), hs);
        assert!(decode_hashes(&raw[..63]).is_none());
    }

    // ---- hybrid 元数据构造辅助 ----
    fn build_hybrid_torrent(file_name: &str, data: &[u8], piece_len: usize, include_layers: bool) -> Vec<u8> {
        let blocks_per_piece = piece_len / V2_BLOCK_SIZE;
        let mut v1_pieces = Vec::new();
        let mut piece_hashes = Vec::new();
        for chunk in data.chunks(piece_len) {
            // v1 SHA1
            let mut h = sha1::Sha1::new();
            use sha1::Digest as _;
            h.update(chunk);
            v1_pieces.extend_from_slice(&h.finalize());
            // v2 piece root：块哈希补零到 blocks_per_piece（多片文件）或下一个 2 的幂
            let mut leaves: Vec<[u8; 32]> = chunk.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
            let need = if data.len() <= piece_len {
                leaves.len().next_power_of_two()
            } else {
                blocks_per_piece
            };
            leaves.resize(need, [0u8; 32]);
            piece_hashes.push(merkle_root(&leaves).unwrap());
        }
        let pad_piece = merkle_root(&vec![[0u8; 32]; blocks_per_piece]).unwrap();
        let root = merkle_root_padded(&piece_hashes, pad_piece).unwrap();
        let layers = if data.len() > piece_len {
            encode_hashes(&piece_hashes)
        } else {
            Vec::new()
        };
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes(file_name)),
            (b"piece length".to_vec(), int(piece_len as i64)),
            (b"length".to_vec(), int(data.len() as i64)),
            (b"pieces".to_vec(), bytes(v1_pieces)),
            (b"meta version".to_vec(), int(2)),
            (
                b"file tree".to_vec(),
                dict(BTreeMap::from([(
                    file_name.as_bytes().to_vec(),
                    dict(BTreeMap::from([(
                        b"".to_vec(),
                        dict(BTreeMap::from([
                            (b"length".to_vec(), int(data.len() as i64)),
                            (b"pieces root".to_vec(), bytes(root)),
                        ])),
                    )])),
                )])),
            ),
        ]));
        let mut top = BTreeMap::from([
            (b"announce".to_vec(), bytes("http://t.example/announce")),
            (b"info".to_vec(), info),
        ]);
        if include_layers {
            top.insert(
                b"piece layers".to_vec(),
                dict(BTreeMap::from([(root.to_vec(), bytes(layers))])),
            );
        }
        encode(&Value::Dict(top))
    }

    #[test]
    fn hybrid_two_full_pieces_maps_both_piece_hashes() {
        let piece_len = 64 * 1024usize;
        let data: Vec<u8> = (0..(2 * piece_len)).map(|i| (i * 7 % 251) as u8).collect();
        let tb = build_hybrid_torrent("movie.bin", &data, piece_len, true);
        let meta = crate::parse_torrent(&tb).unwrap();
        let v2 = meta.v2.expect("hybrid 应解析出 v2 元数据");
        assert_eq!(v2.meta_version, 2);
        assert_eq!(v2.files.len(), 1);
        assert_eq!(v2.files[0].length, data.len() as u64);
        assert_eq!(v2.piece_hashes.len(), 2);
        assert_eq!(v2.mapped_piece_count(), 2);
        assert!(v2.piece_hash(0).is_some());
        assert!(v2.piece_hash(1).is_some());
        // 对照手工计算的片哈希
        for (pi, chunk) in data.chunks(piece_len).enumerate() {
            let leaves: Vec<[u8; 32]> = chunk.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
            let expect = merkle_root(&leaves).unwrap();
            assert_eq!(v2.piece_hash(pi as u32).unwrap(), expect);
        }
    }

    #[test]
    fn hybrid_partial_last_piece_not_mapped_but_full_first_mapped() {
        let piece_len = 64 * 1024usize;
        let data: Vec<u8> = vec![9u8; piece_len + 1234];
        let tb = build_hybrid_torrent("part.bin", &data, piece_len, true);
        let meta = crate::parse_torrent(&tb).unwrap();
        let v2 = meta.v2.unwrap();
        assert_eq!(v2.piece_hashes.len(), 2);
        assert!(v2.piece_hash(0).is_some(), "完整第一片可映射");
        assert!(v2.piece_hash(1).is_none(), "不足一片的尾片回退 v1");
    }

    #[test]
    fn hybrid_piece_layers_tamper_rejected() {
        let piece_len = 64 * 1024usize;
        let data = vec![3u8; 2 * piece_len];
        let tb = build_hybrid_torrent("x.bin", &data, piece_len, true);
        // 篡改 piece layers 里第一个哈希的一个字节：解析阶段必须拒绝
        let top = crate::decode(&tb).unwrap();
        let mut top_dict = top.as_dict().unwrap().clone();
        let layers = top_dict.get_mut(b"piece layers".as_slice()).unwrap();
        if let Value::Dict(map) = layers {
            let (_, v) = map.iter_mut().next().unwrap();
            if let Value::Bytes(b) = v {
                b[0] ^= 0xFF;
            }
        }
        let bad = encode(&Value::Dict(top_dict));
        let err = crate::parse_torrent(&bad).unwrap_err();
        assert!(err.contains("piece layers 与 pieces root 不一致"), "err={err}");
    }

    #[test]
    fn hybrid_missing_piece_layers_rejected() {
        let data = vec![1u8; 128 * 1024];
        let tb = build_hybrid_torrent("x.bin", &data, 64 * 1024, false);
        assert!(crate::parse_torrent(&tb).is_err());
    }

    #[test]
    fn v2_meta_only_has_root_piece_for_single_piece_file() {
        let data = vec![5u8; 64 * 1024];
        let tb = build_hybrid_torrent("tiny.bin", &data, 64 * 1024, true);
        let full = crate::parse_torrent(&tb).unwrap();
        let info_bytes = full.raw_info.clone().unwrap();
        let meta = crate::parse_info_bytes(&info_bytes).unwrap();
        let v2 = meta.v2.unwrap();
        assert_eq!(v2.mapped_piece_count(), 1);
        assert_eq!(v2.piece_hash(0), full.v2.unwrap().piece_hash(0));
    }
}
