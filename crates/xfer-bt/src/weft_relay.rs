//! Weft W2：v2/hybrid 微片（16 KiB 已验证块）中继协议与本地库存。
//!
//! 通过 BEP 10 扩展 `ut_weft` 承载四类 bencode 消息（均带 `"t"` 类型字段）：
//!
//! - `bas`：Block Availability Sketch，广播「某片中哪些块已通过 v2
//!   Merkle 证明」的位图（高位在前，与 Bitfield 同序）；
//! - `mg`：Micro Get，请求某片的某个已验证块；
//! - `mb`：Micro Block，返回块数据 + 到片根的 Merkle 证明（兄弟哈希拼接）；
//! - `mr`：Micro Reject，无法提供该块（没有数据/没有证明/被限流）。
//!
//! 只有经过 [`xfer_bencode::verify_block_proof`] 校验的块才会进入
//! [`WeftRelay`] 库存并出现在 `bas` 中，因此转发库存中的块无需等整片
//! 完成即可安全中继。库存有固定字节上限，超出时整体清空（实验阶段最
//! 简策略；不会无限吃内存）。

use std::collections::HashMap;

use xfer_bencode::{bytes, encode, int, Value};

/// 本端在 BEP 10 扩展握手 `m` 字典里为 ut_weft 声明的扩展消息 ID。
/// （ut_pex=1 / ut_metadata=2 / ut_holepunch=3 之后。）
pub const UT_WEFT_EXT_ID: u8 = 4;

/// 微片库存上限（默认 8 MiB；实验阶段超出整体清空）。
pub const WEFT_RELAY_MAX_BYTES: usize = 8 * 1024 * 1024;

/// ut_weft 协议消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WeftMessage {
    /// 已通过 Merkle 证明的块位图（按片）。
    Bas { piece: u32, bits: Vec<u8> },
    /// 请求一个微块。
    Get { piece: u32, block: u32 },
    /// 返回一个微块及其到片根的 Merkle 证明（proof 为 32 字节兄弟哈希串）。
    Block {
        piece: u32,
        block: u32,
        data: Vec<u8>,
        proof: Vec<u8>,
    },
    /// 拒绝/无法提供该微块。
    Reject { piece: u32, block: u32 },
}

fn get_int(d: &std::collections::BTreeMap<Vec<u8>, Value>, key: &[u8]) -> Option<u32> {
    match d.get(key) {
        Some(Value::Int(v)) if *v >= 0 && *v <= u32::MAX as i64 => Some(*v as u32),
        _ => None,
    }
}

fn get_bytes<'a>(d: &'a std::collections::BTreeMap<Vec<u8>, Value>, key: &[u8]) -> Option<&'a [u8]> {
    match d.get(key) {
        Some(Value::Bytes(b)) => Some(b.as_slice()),
        _ => None,
    }
}

impl WeftMessage {
    /// 编码为 ut_weft 扩展消息体（bencode 字典）。
    pub fn encode_payload(&self) -> Vec<u8> {
        let mut m = std::collections::BTreeMap::new();
        match self {
            WeftMessage::Bas { piece, bits } => {
                m.insert(b"t".to_vec(), bytes(b"bas".to_vec()));
                m.insert(b"p".to_vec(), int(*piece as i64));
                m.insert(b"b".to_vec(), bytes(bits.clone()));
            }
            WeftMessage::Get { piece, block } => {
                m.insert(b"t".to_vec(), bytes(b"mg".to_vec()));
                m.insert(b"p".to_vec(), int(*piece as i64));
                m.insert(b"i".to_vec(), int(*block as i64));
            }
            WeftMessage::Block {
                piece,
                block,
                data,
                proof,
            } => {
                m.insert(b"t".to_vec(), bytes(b"mb".to_vec()));
                m.insert(b"p".to_vec(), int(*piece as i64));
                m.insert(b"i".to_vec(), int(*block as i64));
                m.insert(b"d".to_vec(), bytes(data.clone()));
                m.insert(b"s".to_vec(), bytes(proof.clone()));
            }
            WeftMessage::Reject { piece, block } => {
                m.insert(b"t".to_vec(), bytes(b"mr".to_vec()));
                m.insert(b"p".to_vec(), int(*piece as i64));
                m.insert(b"i".to_vec(), int(*block as i64));
            }
        }
        encode(&Value::Dict(m))
    }

    /// 解析 ut_weft 扩展消息体；未知类型/字段非法返回 None。
    pub fn decode_payload(payload: &[u8]) -> Option<Self> {
        let v = xfer_bencode::decode(payload).ok()?;
        let d = v.as_dict()?;
        let t = get_bytes(d, b"t")?;
        match t {
            b"bas" => Some(WeftMessage::Bas {
                piece: get_int(d, b"p")?,
                bits: get_bytes(d, b"b")?.to_vec(),
            }),
            b"mg" => Some(WeftMessage::Get {
                piece: get_int(d, b"p")?,
                block: get_int(d, b"i")?,
            }),
            b"mb" => Some(WeftMessage::Block {
                piece: get_int(d, b"p")?,
                block: get_int(d, b"i")?,
                data: get_bytes(d, b"d")?.to_vec(),
                proof: get_bytes(d, b"s")?.to_vec(),
            }),
            b"mr" => Some(WeftMessage::Reject {
                piece: get_int(d, b"p")?,
                block: get_int(d, b"i")?,
            }),
            _ => None,
        }
    }
}

/// 位图位置 1（高位在前，和 BitTorrent Bitfield 约定一致）。
pub fn bitset_set(bits: &mut [u8], block: u32) {
    let i = (block / 8) as usize;
    if i < bits.len() {
        bits[i] |= 1 << (7 - (block % 8));
    }
}

/// 读取位图位置；越界返回 false。
pub fn bitset_get(bits: &[u8], block: u32) -> bool {
    let i = (block / 8) as usize;
    i < bits.len() && (bits[i] & (1 << (7 - (block % 8)))) != 0
}

/// 按片块数生成空位图长度。
pub fn bitset_len(piece_blocks: u32) -> usize {
    piece_blocks.div_ceil(8) as usize
}

/// 每个 16 KiB 已验证微块对应的协议证明与数据库存。
#[derive(Debug)]
pub struct WeftRelay {
    blocks: HashMap<(u32, u32), (Vec<u8>, Vec<u8>)>,
    bytes: usize,
    max_bytes: usize,
}

impl Default for WeftRelay {
    fn default() -> Self {
        Self::with_capacity(WEFT_RELAY_MAX_BYTES)
    }
}

impl WeftRelay {
    pub fn with_capacity(max_bytes: usize) -> Self {
        Self {
            blocks: HashMap::new(),
            bytes: 0,
            max_bytes,
        }
    }

    /// 记录一个已通过 Merkle 验证的微块。重复块覆盖更新；超出容量时清空重来。
    /// 返回该 (片, 块) 是否为本库存中的新条目。
    pub fn record(&mut self, piece: u32, block: u32, data: Vec<u8>, proof: Vec<u8>) -> bool {
        let add = data.len() + proof.len();
        if add > self.max_bytes {
            return false;
        }
        if self.bytes + add > self.max_bytes {
            self.blocks.clear();
            self.bytes = 0;
        }
        let key = (piece, block);
        let is_new = !self.blocks.contains_key(&key);
        if let Some((old_data, old_proof)) = self.blocks.insert(key, (data, proof)) {
            self.bytes = self.bytes.saturating_sub(old_data.len() + old_proof.len());
            // 恢复被覆盖条目的计费长度（insert 已把新条目放进去）
            let (d, p) = self.blocks.get(&key).unwrap();
            let _ = (d, p);
        }
        // 重新按新条目累计（上面的 insert 覆盖后，bytes 只减了旧条目，需加新条目）
        let (d, p) = self.blocks.get(&key).unwrap();
        self.bytes += d.len() + p.len();
        is_new
    }

    /// 是否已有该块的已验证库存（不克隆数据，供热路径前置检查）。
    pub fn contains(&self, piece: u32, block: u32) -> bool {
        self.blocks.contains_key(&(piece, block))
    }

    /// 取已验证微块（数据, 证明）。
    pub fn get(&self, piece: u32, block: u32) -> Option<(Vec<u8>, Vec<u8>)> {
        self.blocks.get(&(piece, block)).cloned()
    }

    /// 某片当前库存的位图（长度为 `bitset_len(piece_blocks)`）。
    pub fn bitset(&self, piece: u32, piece_blocks: u32) -> Vec<u8> {
        let mut bits = vec![0u8; bitset_len(piece_blocks)];
        for &(p, b) in self.blocks.keys() {
            if p == piece && b < piece_blocks {
                bitset_set(&mut bits, b);
            }
        }
        bits
    }

    /// 删除某片全部库存（片完成/校验失败时调用，释放内存）。
    pub fn drop_piece(&mut self, piece: u32) {
        let keys: Vec<(u32, u32)> = self
            .blocks
            .keys()
            .copied()
            .filter(|(p, _)| *p == piece)
            .collect();
        for k in keys {
            if let Some((d, p)) = self.blocks.remove(&k) {
                self.bytes = self.bytes.saturating_sub(d.len() + p.len());
            }
        }
    }

    /// 当前库存中出现的片号集合（诊断/补发 BAS 用）。
    pub fn pieces(&self) -> Vec<u32> {
        let mut set = std::collections::BTreeSet::new();
        for &(piece, _) in self.blocks.keys() {
            set.insert(piece);
        }
        set.into_iter().collect()
    }

    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_roundtrip() {
        let msgs = vec![
            WeftMessage::Bas {
                piece: 3,
                bits: vec![0b1010_0000, 0b0000_0001],
            },
            WeftMessage::Get { piece: 7, block: 15 },
            WeftMessage::Block {
                piece: 1,
                block: 2,
                data: vec![9u8; 32],
                proof: vec![7u8; 64],
            },
            WeftMessage::Reject { piece: 0, block: 0 },
        ];
        for m in msgs {
            let raw = m.encode_payload();
            assert_eq!(WeftMessage::decode_payload(&raw), Some(m));
        }
        assert!(WeftMessage::decode_payload(b"li1ee").is_none());
        assert!(WeftMessage::decode_payload(b"d1:t2:xxe").is_none());
        assert!(WeftMessage::decode_payload(b"d1:ti-1e1:pi1ee").is_none());
    }

    #[test]
    fn bitset_high_bit_first() {
        let mut b = vec![0u8; 2];
        bitset_set(&mut b, 0);
        bitset_set(&mut b, 2);
        bitset_set(&mut b, 15);
        assert_eq!(b, vec![0b1010_0000, 0b0000_0001]);
        assert!(bitset_get(&b, 0));
        assert!(!bitset_get(&b, 1));
        assert!(bitset_get(&b, 2));
        assert!(bitset_get(&b, 15));
        assert!(!bitset_get(&b, 16));
    }

    #[test]
    fn relay_inventory_bitset_get_drop_and_cap() {
        let mut r = WeftRelay::with_capacity(1024);
        assert!(r.record(2, 0, vec![1; 100], vec![0; 32]));
        assert!(r.record(2, 5, vec![2; 100], vec![0; 32]));
        assert!(!r.record(2, 5, vec![3; 100], vec![0; 32]), "重复块不是新条目");
        assert_eq!(r.len(), 2);
        assert_eq!(r.get(2, 5).unwrap().0, vec![3; 100]);
        let bits = r.bitset(2, 16);
        assert_eq!(bits.len(), 2);
        assert!(bitset_get(&bits, 0) && bitset_get(&bits, 5));
        assert!(!bitset_get(&bits, 1));
        assert_eq!(r.bytes(), 200 + 64);
        r.drop_piece(2);
        assert!(r.is_empty());
        assert_eq!(r.bytes(), 0);

        // 超上限：加入会触发整体清空；单条大于上限直接拒绝
        let mut r = WeftRelay::with_capacity(300);
        r.record(0, 0, vec![0; 100], vec![0; 32]);
        r.record(0, 1, vec![0; 100], vec![0; 32]);
        r.record(0, 2, vec![0; 100], vec![0; 32]); // 396 > 300 → 清空再存这一条
        assert_eq!(r.len(), 1);
        assert!(r.get(0, 2).is_some());
        assert!(!r.record(0, 3, vec![0; 400], vec![]));
    }
}
