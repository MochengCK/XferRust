//! .torrent 文件解析（BEP 3）。
//!
//! 关键正确性点：info_hash 必须对 **info 字典的原始编码字节** 计算 SHA-1
//! （不能对解析后的值重新编码——非规范编码的种子会哈希错位导致全网不识别）。

use sha1::{Digest, Sha1};

use crate::{Parser, Value};

/// 解析后的 .torrent 元信息。
#[derive(Debug, Clone)]
pub struct TorrentMeta {
    pub info: Info,
    /// info 字典原始字节的 SHA-1（20 字节）。
    pub info_hash: [u8; 20],
    pub announce: Option<String>,
    /// announce-list（BEP 12），tier 顺序保留。
    pub announce_list: Vec<Vec<String>>,
    pub comment: Option<String>,
    pub created_by: Option<String>,
    pub creation_date: Option<i64>,
    /// 原始 bencode 字节（会话持久化用：重启后直接重新 parse 恢复 bt_meta）。
    pub raw_bencode: Option<Vec<u8>>,
    /// info 字典的原始编码字节。
    ///
    /// ut_metadata（BEP 9）服务端用：对端请求元数据时必须返回 info 字典的
    /// **原始字节**（重新编码可能哈希错位），因此解析时保留原文。
    pub raw_info: Option<Vec<u8>>,
    /// BEP 52 v2/hybrid 元数据（仅 `meta version == 2` 时存在）。
    pub v2: Option<crate::V2Meta>,
}

/// info 字典解析结果。
#[derive(Debug, Clone)]
pub struct Info {
    /// 顶层目录名（多文件）/ 单文件名。
    pub name: String,
    /// 每片字节数（最后一片可能不足）。
    pub piece_length: u64,
    /// 各片 SHA-1（每项 20 字节）。
    pub pieces: Vec<[u8; 20]>,
    /// 文件列表（单文件种子为 1 项）。
    pub files: Vec<FileEntry>,
    /// BEP 3 多文件模式（info 里有 `files` 列表）。
    ///
    /// 必须保留这一结构位：`files` 列表长度无法区分「单文件种子」与
    /// 「只有 1 个文件的多文件种子」——前者的落盘路径是 `<name>`，
    /// 后者是 `<name>/<path>`。用 `files.len() == 1` 当判据会把后者的
    /// 文件直接写成 `<name>`（占了目录名，且路径段被丢掉）。
    pub multi_file: bool,
    /// private 标记（禁止 DHT/PEX）。
    pub private: bool,
}

/// 单个文件条目。
#[derive(Debug, Clone)]
pub struct FileEntry {
    /// 相对路径各部分（多文件时 ≥1 段；单文件时仅 name）。
    pub path: Vec<String>,
    pub length: u64,
    /// BEP 47 对齐填充文件（`attr` 含 `p`，或旧式 `_____padding_file_N` 命名）。
    ///
    /// 它的字节**是种子的一部分**（参与片 SHA-1 校验、占全局偏移），
    /// 但**不是用户要的内容**：qB / libtorrent 都不把它算进"大小"、
    /// 不在文件列表里显示。此前完全没解析 `attr`，padding 被当成普通文件，
    /// 于是总大小偏大（实测 5.02GB vs qB 的 4.67GB）、文件列表里混进
    /// 一堆 `.pad` 条目（用户按 qB 的印象勾选就会勾错，勾中纯 padding
    /// 的文件则永远下不到真实数据 —— 表现成"选完文件没速度"）。
    pub is_padding: bool,
}

/// 解析 .torrent 字节。
pub fn parse_torrent(bytes: &[u8]) -> Result<TorrentMeta, String> {
    let mut p = Parser::new(bytes);
    let (top, ranges) = p
        .parse_root()
        .map_err(|e| format!("bencode 解析失败: {e}"))?;
    let dict = top
        .as_dict()
        .ok_or_else(|| "torrent 顶层必须是字典".to_string())?;

    let info_bytes_range = ranges
        .get(b"info".as_slice())
        .ok_or_else(|| "缺少 info 字典".to_string())?;
    let info_bytes = &bytes[info_bytes_range.0..info_bytes_range.1];
    let info_hash: [u8; 20] = {
        let mut h = Sha1::new();
        h.update(info_bytes);
        h.finalize().into()
    };

    let info_val = dict
        .get(b"info".as_slice())
        .ok_or_else(|| "缺少 info 字典".to_string())?;
    let info = parse_info(info_val)?;
    let info_dict = info_val
        .as_dict()
        .ok_or_else(|| "info 必须是字典".to_string())?;
    // BEP 52：只有 meta version == 2 才解析 v2/hybrid 元数据；v1 种子保持 None。
    let v2 = if info_dict.contains_key(b"meta version".as_slice()) {
        let layers = match dict.get(b"piece layers".as_slice()) {
            Some(Value::Dict(d)) => Some(d),
            Some(_) => return Err("piece layers 必须是字典".into()),
            None => None,
        };
        Some(crate::v2::parse_v2_meta(info_dict, &info, layers, true)?)
    } else {
        None
    };

    let announce = dict
        .get(b"announce".as_slice())
        .and_then(Value::as_str)
        .map(String::from);
    let announce_list = dict
        .get(b"announce-list".as_slice())
        .and_then(Value::as_list)
        .map(|tiers| {
            tiers
                .iter()
                .filter_map(|t| {
                    t.as_list().map(|urls| {
                        urls.iter()
                            .filter_map(Value::as_str)
                            .map(String::from)
                            .collect::<Vec<_>>()
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    let comment = dict
        .get(b"comment".as_slice())
        .and_then(Value::as_str)
        .map(String::from);
    let created_by = dict
        .get(b"created by".as_slice())
        .and_then(Value::as_str)
        .map(String::from);
    let creation_date = dict
        .get(b"creation date".as_slice())
        .and_then(Value::as_int);

    Ok(TorrentMeta {
        info,
        info_hash,
        announce,
        announce_list,
        comment,
        created_by,
        creation_date,
        raw_bencode: Some(bytes.to_vec()),
        raw_info: Some(info_bytes.to_vec()),
        v2,
    })
}

/// 从 info 字典的原始编码字节构造 [`TorrentMeta`]（ut_metadata / 磁力链接用）。
///
/// 磁力链接只有 info_hash，元数据经 BEP 9 ut_metadata 交换获得——对端返回的
/// 是 **info 字典**（非完整 .torrent），此处直接解析并对其原始字节计算 info_hash。
pub fn parse_info_bytes(bytes: &[u8]) -> Result<TorrentMeta, String> {
    let (top, consumed) = crate::decode_prefix(bytes).map_err(|e| format!("info 解析失败: {e}"))?;
    // 必须是完整字典（无尾随字节）
    if consumed != bytes.len() {
        return Err("info 字典后存在尾随数据".into());
    }
    let info_hash: [u8; 20] = {
        let mut h = Sha1::new();
        h.update(bytes);
        h.finalize().into()
    };
    let info = parse_info(&top)?;
    let info_dict = top
        .as_dict()
        .ok_or_else(|| "info 必须是字典".to_string())?;
    // info-only（磁力 ut_metadata）没有顶层 piece layers：允许解析 v2 文件树
    // 与单片文件根，但多片文件要等顶层 piece layers 才能建立片哈希映射。
    let v2 = if info_dict.contains_key(b"meta version".as_slice()) {
        Some(crate::v2::parse_v2_meta(info_dict, &info, None, false)?)
    } else {
        None
    };
    Ok(TorrentMeta {
        info,
        info_hash,
        announce: None,
        announce_list: Vec::new(),
        comment: None,
        created_by: None,
        creation_date: None,
        raw_bencode: None,
        raw_info: Some(bytes.to_vec()),
        v2,
    })
}

/// 清洗种子内单个路径段 —— 防路径穿越写任意文件。
///
/// 恶意 .torrent / 磁力元数据可用 `name="../x"`、path 段 `"../.."` 把文件写到
/// 下载目录外（`PieceStore` 用 `root.join(name)` / `base.join(path…)` 拼路径）。
/// 采用 qBittorrent/aria2 的**替换**语义而非整体拒绝：个别段奇怪的合法种子
/// 仍可下载，危险字节被中和——
/// - `/` 与 `\`（路径分隔符，段内出现时中和为字面字符，无法再构造层级）；
/// - `:`（Windows 盘符 "C:" 与 NTFS 备用数据流）；
/// - 整段为空 / `.` / `..` / 含 NUL → 整段替换为 `_`（穿越只对整段成立）。
pub(crate) fn sanitize_segment(seg: &str) -> String {
    if seg.contains('\0') {
        return "_".to_string();
    }
    let cleaned: String = seg
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' => '_',
            _ => c,
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "_".to_string()
    } else {
        cleaned
    }
}

fn parse_info(v: &Value) -> Result<Info, String> {
    let dict = v.as_dict().ok_or_else(|| "info 必须是字典".to_string())?;
    // name 由字节按字符集探测解码：老中文种子普遍用 GBK 写 name，
    // `Value::as_str` 要求合法 UTF-8，会直接判为"info 缺少 name"而整包拒收；
    // lossy 则会得到一串 U+FFFD。两种都不对，用 xfer-types 的探测解码。
    let name = sanitize_segment(
        &dict
            .get(b"name.utf-8".as_slice())
            .or_else(|| dict.get(b"name".as_slice()))
            .and_then(Value::as_bytes)
            .map(xfer_types::text::decode_text)
            .ok_or_else(|| "info 缺少 name".to_string())?,
    );
    let piece_length = dict
        .get(b"piece length".as_slice())
        .and_then(Value::as_int)
        .filter(|&n| n > 0)
        .ok_or_else(|| "info 缺少合法的 piece length".to_string())? as u64;
    let pieces_raw = dict
        .get(b"pieces".as_slice())
        .and_then(Value::as_bytes)
        .ok_or_else(|| {
            if dict
                .get(b"meta version".as_slice())
                .and_then(Value::as_int)
                == Some(2)
            {
                "v2-only 种子（无 v1 pieces）暂不支持；当前支持 hybrid（同时含 v1/v2）".to_string()
            } else {
                "info 缺少 pieces".to_string()
            }
        })?;
    if pieces_raw.len() % 20 != 0 {
        return Err(format!("pieces 长度 {} 不是 20 的倍数", pieces_raw.len()));
    }
    let pieces: Vec<[u8; 20]> = pieces_raw
        .chunks_exact(20)
        .map(|c| {
            let mut a = [0u8; 20];
            a.copy_from_slice(c);
            a
        })
        .collect();
    let private = dict
        .get(b"private".as_slice())
        .and_then(Value::as_int)
        .map(|n| n != 0)
        .unwrap_or(false);

    // 单文件模式：length + name
    let (files, multi_file) =
        if let Some(len) = dict.get(b"length".as_slice()).and_then(Value::as_int) {
            if len < 0 {
                return Err("文件长度不能为负".into());
            }
            (
                vec![FileEntry {
                    path: vec![name.clone()],
                    length: len as u64,
                    is_padding: false,
                }],
                false,
            )
        } else {
            let list = dict
                .get(b"files".as_slice())
                .and_then(Value::as_list)
                .ok_or_else(|| "info 既无 length 也无 files".to_string())?;
            let mut out = Vec::with_capacity(list.len());
            for f in list {
                let fd = f
                    .as_dict()
                    .ok_or_else(|| "files 条目必须是字典".to_string())?;
                let length =
                    fd.get(b"length".as_slice())
                        .and_then(Value::as_int)
                        .filter(|&n| n >= 0)
                        .ok_or_else(|| "文件条目缺少合法 length".to_string())? as u64;
                let path_raw: Vec<u8> = fd
                    .get(b"path.utf-8".as_slice())
                    .or_else(|| fd.get(b"path".as_slice()))
                    .and_then(Value::as_list)
                    .map(|parts| {
                        parts
                            .iter()
                            .filter_map(Value::as_bytes)
                            .flat_map(|b| {
                                let mut v = b.to_vec();
                                v.push(0); // 分隔占位，下面按 0 分组
                                v
                            })
                            .collect()
                    })
                    .ok_or_else(|| "文件条目缺少 path".to_string())?;
                let parts: Vec<String> = path_raw
                    .split(|&b| b == 0)
                    .filter(|s| !s.is_empty())
                    // 与 name 同理：路径段可能是 GBK 字节，探测解码而不是 lossy
                    .map(|s| sanitize_segment(&xfer_types::text::decode_text(s)))
                    .collect();
                if parts.is_empty() {
                    return Err("文件条目 path 为空".into());
                }
                // BEP 47：`attr` 里的 `p` 表示对齐填充文件；老式种子（BEP 47
                // 之前）用 `_____padding_file_N` 这种命名表达同一件事。
                // 两者都要认，否则大小/文件列表都会把 padding 算成内容。
                let attr_pad = fd
                    .get(b"attr".as_slice())
                    .and_then(Value::as_bytes)
                    .map(|b| b.contains(&b'p'))
                    .unwrap_or(false);
                let name_pad = parts
                    .iter()
                    .any(|seg| seg.starts_with("_____padding_file_"));
                out.push(FileEntry {
                    path: parts,
                    length,
                    is_padding: attr_pad || name_pad,
                });
            }
            (out, true)
        };

    Ok(Info {
        name,
        piece_length,
        pieces,
        files,
        multi_file,
        private,
    })
}

impl Info {
    /// 文件总长度（**含** BEP 47 对齐填充文件）。
    ///
    /// 片数、片偏移、片校验都必须按它算 —— padding 的字节是种子数据的一部分。
    /// 给用户显示的大小请用 [`Self::content_length`]。
    pub fn total_length(&self) -> u64 {
        self.files.iter().map(|f| f.length).sum()
    }

    /// 内容总长度（**不含** BEP 47 对齐填充文件）。
    ///
    /// qB / libtorrent 的"大小"列就是这个口径：padding 是为了把文件对齐到
    /// 片边界而插入的填充，不是用户要的内容。
    pub fn content_length(&self) -> u64 {
        self.files
            .iter()
            .filter(|f| !f.is_padding)
            .map(|f| f.length)
            .sum()
    }

    /// 是否存在对齐填充文件（尺寸/进度口径需要区分时才用）。
    pub fn has_padding(&self) -> bool {
        self.files.iter().any(|f| f.is_padding)
    }

    /// **所选文件**的内容总长度（不含 padding），用作进度分母。
    ///
    /// `None` = 全部文件，等价于 [`Self::content_length`]。这是任务级
    /// `totalLength` 的唯一正确口径：单文件种子与它恰好相等，所以历史上
    /// 一直没暴露问题；多文件种子一旦勾选部分文件，若分母仍按「全部文件」
    /// 或「含 padding 的总长」算，进度会永远到不了 100%（界面表现为
    /// 「有速度但进度几乎不动」），而分子是严格按所选文件统计的。
    ///
    /// 与 [`xfer_storage::PieceLayout::selected_length`] 同口径 ——
    /// 那一个是按磁盘布局算的，这里按种子元信息算，用于引擎未启动时
    /// （等待文件选择 / 暂停）也能给出正确的分母。
    pub fn selected_content_length(&self, selected: Option<&[usize]>) -> u64 {
        match selected {
            None => self.content_length(),
            Some(sel) => {
                let set: std::collections::HashSet<usize> = sel.iter().copied().collect();
                self.files
                    .iter()
                    .enumerate()
                    .filter(|(i, f)| set.contains(i) && !f.is_padding)
                    .map(|(_, f)| f.length)
                    .sum()
            }
        }
    }

    /// 某文件相对任务下载目录的路径（`/` 分隔），与磁盘布局一致。
    ///
    /// - 多文件种子：`<name>/<path 段拼接>`；
    /// - 单文件种子：`<name>`（此时 `FileEntry::path` 就是 `[name]`，
    ///   不能再前置一次 `name`，否则得到 `<name>/<name>` 这种不存在的路径）。
    ///
    /// 详情页文件列表、`task.verifyFiles` 的校验路径都取自这里，必须与
    /// `PieceStore::open` 的落盘位置同口径。
    pub fn file_rel_path(&self, f: &FileEntry) -> String {
        let joined = f.path.join("/");
        if self.multi_file {
            format!("{}/{}", self.name, joined)
        } else {
            joined
        }
    }

    /// 片数（按总长与片长推导；对 pieces 数组不一致的种子取较小者防御）。
    pub fn piece_count(&self) -> u32 {
        let total = self.total_length();
        let by_len = if self.piece_length == 0 {
            0
        } else {
            total.div_ceil(self.piece_length)
        };
        by_len.min(self.pieces.len() as u64) as u32
    }

    /// 第 index 片的实际长度（最后一片可能不足 piece_length）。
    pub fn piece_len(&self, index: u32) -> u64 {
        let total = self.total_length();
        let start = index as u64 * self.piece_length;
        if start >= total {
            return 0;
        }
        (total - start).min(self.piece_length)
    }

    /// 第 index 片在文件布局中的分片段落：
    /// (文件索引, 该文件内偏移, 长度)，按文件顺序排列（跨文件片被切分）。
    pub fn piece_segments(&self, index: u32) -> Vec<(usize, u64, u64)> {
        let piece_start = index as u64 * self.piece_length;
        let piece_end = (piece_start + self.piece_length).min(self.total_length());
        let mut segs = Vec::new();
        let mut cursor = 0u64; // 当前文件全局起始偏移
        for (fi, f) in self.files.iter().enumerate() {
            let f_start = cursor;
            let f_end = cursor + f.length;
            cursor = f_end;
            if piece_end <= f_start || piece_start >= f_end {
                continue;
            }
            let seg_start = piece_start.max(f_start) - f_start;
            let seg_end = piece_end.min(f_end) - f_start;
            segs.push((fi, seg_start, seg_end - seg_start));
        }
        segs
    }

    /// 全局字节偏移 → (文件索引, 文件内偏移)。
    pub fn locate(&self, global_offset: u64) -> (usize, u64) {
        let mut cursor = 0u64;
        for (fi, f) in self.files.iter().enumerate() {
            if global_offset < cursor + f.length {
                return (fi, global_offset - cursor);
            }
            cursor += f.length;
        }
        (self.files.len() - 1, 0)
    }

    /// 各文件在文件布局中的全局起始偏移。
    pub fn file_offsets(&self) -> Vec<u64> {
        let mut out = Vec::with_capacity(self.files.len());
        let mut cursor = 0u64;
        for f in &self.files {
            out.push(cursor);
            cursor += f.length;
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use crate::{bytes, dict, encode, int, list};

    fn single_file_torrent_bytes() -> Vec<u8> {
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("file.txt")),
            (b"piece length".to_vec(), int(16)),
            (b"length".to_vec(), int(40)),
            (
                b"pieces".to_vec(),
                bytes(vec![0xAA; 60]), // 3 片 × 20 字节
            ),
        ]));
        let top = dict(BTreeMap::from([
            (b"announce".to_vec(), bytes("http://t.example/announce")),
            (b"info".to_vec(), info),
        ]));
        encode(&top)
    }

    #[test]
    fn parse_single_file() {
        let meta = parse_torrent(&single_file_torrent_bytes()).unwrap();
        assert_eq!(meta.announce.as_deref(), Some("http://t.example/announce"));
        assert_eq!(meta.info.name, "file.txt");
        assert_eq!(meta.info.piece_length, 16);
        assert_eq!(meta.info.piece_count(), 3);
        assert_eq!(meta.info.total_length(), 40);
        assert_eq!(meta.info.files.len(), 1);
        assert_eq!(meta.info.files[0].path, vec!["file.txt".to_string()]);
        // 带 length 的是单文件种子：落盘路径就是 `<name>`（不是 `<name>/<name>`）
        assert!(!meta.info.multi_file);
        // 最后一片只有 8 字节
        assert_eq!(meta.info.piece_len(2), 8);
        // info_hash 与重新编码的 info 一致
        let re_enc = encode(&dict(BTreeMap::from([
            (b"name".to_vec(), bytes("file.txt")),
            (b"piece length".to_vec(), int(16)),
            (b"length".to_vec(), int(40)),
            (b"pieces".to_vec(), bytes(vec![0xAA; 60])),
        ])));
        let mut h = Sha1::new();
        h.update(&re_enc);
        let expect: [u8; 20] = h.finalize().into();
        assert_eq!(meta.info_hash, expect);
    }

    /// 只有 1 个文件的**多文件**种子必须与单文件种子区分开。
    ///
    /// 回归点：两者都是 1 项 `files`，`files.len() == 1` 分不出来，落盘时
    /// 会把多文件种子的 `<name>/<file>` 写成 `<name>`（占了目录名、路径段
    /// 被丢掉）。判据只能来自 info 里写的是 `length` 还是 `files` 列表。
    #[test]
    fn parse_single_entry_multi_file_keeps_flag() {
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("Best Movie")),
            (b"piece length".to_vec(), int(16)),
            (
                b"files".to_vec(),
                list(vec![dict(BTreeMap::from([
                    (b"length".to_vec(), int(40)),
                    (b"path".to_vec(), list(vec![bytes("movie.mkv")])),
                ]))]),
            ),
            (b"pieces".to_vec(), bytes(vec![0xAA; 60])),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();
        assert!(
            meta.info.multi_file,
            "有 files 列表就是多文件种子，哪怕只有 1 项"
        );
        assert_eq!(meta.info.name, "Best Movie");
        assert_eq!(meta.info.files.len(), 1);
        assert_eq!(meta.info.files[0].path, vec!["movie.mkv".to_string()]);
    }

    #[test]
    fn piece_segments_cross_file() {
        let info = Info {
            name: "d".into(),
            piece_length: 10,
            pieces: vec![[0u8; 20]; 4],
            multi_file: true,
            files: vec![
                FileEntry {
                    path: vec!["a".into()],
                    length: 15,
                    is_padding: false,
                },
                FileEntry {
                    path: vec!["b".into()],
                    length: 10,
                    is_padding: false,
                },
                FileEntry {
                    path: vec!["c".into()],
                    length: 5,
                    is_padding: false,
                },
            ],
            private: false,
        };
        // 总长 30，片长 10 → 3 片
        assert_eq!(info.piece_count(), 3);
        // piece 0: [0,10) 全在文件 0
        assert_eq!(info.piece_segments(0), vec![(0, 0, 10)]);
        // piece 1: [10,20) 跨文件 0(尾 5) 和文件 1(头 5)
        assert_eq!(info.piece_segments(1), vec![(0, 10, 5), (1, 0, 5)]);
        // piece 2: [20,30) 跨文件 1(尾 5) 和文件 2(全 5)
        assert_eq!(info.piece_segments(2), vec![(1, 5, 5), (2, 0, 5)]);
        // 定位
        assert_eq!(info.locate(0), (0, 0));
        assert_eq!(info.locate(15), (1, 0));
        assert_eq!(info.locate(25), (2, 0));
        assert_eq!(info.locate(29), (2, 4));
    }

    /// 进度分母口径：**所选文件的内容长度**（排除 BEP 47 对齐填充）。
    ///
    /// 回归点：多文件种子一旦勾选部分文件，分母若仍按「全部文件」或
    /// 「含 padding 的总长」算，进度就永远到不了 100%（单文件种子两者
    /// 恰好相等，所以只有多文件会暴露这个错误）。
    #[test]
    fn selected_content_length_excludes_padding_and_unselected() {
        let info = Info {
            name: "pack".into(),
            piece_length: 10,
            pieces: vec![[0u8; 20]; 2],
            multi_file: true,
            files: vec![
                FileEntry {
                    path: vec!["a.bin".into()],
                    length: 6,
                    is_padding: false,
                },
                FileEntry {
                    path: vec!["pad.bin".into()],
                    length: 4,
                    is_padding: true,
                },
                FileEntry {
                    path: vec!["sub".into(), "b.bin".into()],
                    length: 6,
                    is_padding: false,
                },
            ],
            private: false,
        };
        // 片布局必须含 padding（偏移与 SHA-1 都按它算）
        assert_eq!(info.total_length(), 16);
        assert_eq!(info.piece_count(), 2);
        // 显示 / 进度分母只算内容
        assert_eq!(info.content_length(), 12);
        assert_eq!(info.selected_content_length(None), 12);
        // 只选一个文件：分母必须跟着收缩
        assert_eq!(info.selected_content_length(Some(&[0])), 6);
        assert_eq!(info.selected_content_length(Some(&[2])), 6);
        assert_eq!(info.selected_content_length(Some(&[0, 2])), 12);
        // padding 永远不进分母（只选它 → 0，而不是 4）
        assert_eq!(info.selected_content_length(Some(&[1])), 0);
        assert_eq!(info.selected_content_length(Some(&[0, 1])), 6);
    }

    #[test]
    fn parse_multiple_files() {
        let files = list(vec![
            dict(BTreeMap::from([
                (b"length".to_vec(), int(10)),
                (b"path".to_vec(), list(vec![bytes("dir"), bytes("f1.bin")])),
            ])),
            dict(BTreeMap::from([
                (b"length".to_vec(), int(20)),
                (b"path".to_vec(), list(vec![bytes("f2.bin")])),
            ])),
        ]);
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("root")),
            (b"piece length".to_vec(), int(16)),
            (b"pieces".to_vec(), bytes(vec![0x11; 20])),
            (b"files".to_vec(), files),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();
        assert_eq!(meta.info.files.len(), 2);
        assert_eq!(
            meta.info.files[0].path,
            vec!["dir".to_string(), "f1.bin".to_string()]
        );
        assert_eq!(meta.info.total_length(), 30);
    }

    #[test]
    fn rejects_invalid() {
        // 顶层不是字典
        assert!(parse_torrent(b"li1ee").is_err());
        // 缺少 info
        let top = dict(BTreeMap::from([(b"announce".to_vec(), bytes("x"))]));
        assert!(parse_torrent(&encode(&top)).is_err());
        // pieces 长度非法
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("x")),
            (b"piece length".to_vec(), int(16)),
            (b"length".to_vec(), int(40)),
            (b"pieces".to_vec(), bytes(vec![0xAA; 21])),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        assert!(parse_torrent(&encode(&top)).is_err());
    }

    // 路径穿越清洗 —— 恶意 name/path 段不得逃出下载目录
    #[test]
    fn sanitizes_path_traversal() {
        // name 带穿越段
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("../evil")),
            (b"piece length".to_vec(), int(16)),
            (b"length".to_vec(), int(40)),
            (b"pieces".to_vec(), bytes(vec![0xAA; 20])),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();
        // "/"" 被中和为字面字符："../evil" → ".._evil"（单段，不再含层级）
        assert_eq!(meta.info.name, ".._evil");

        // 整段就是 ".." / "." / 绝对路径
        assert_eq!(super::sanitize_segment(".."), "_");
        assert_eq!(super::sanitize_segment("."), "_");
        assert_eq!(super::sanitize_segment("/etc/passwd"), "_etc_passwd");
        // ':' 与 '\' 各替换一次
        assert_eq!(super::sanitize_segment("C:\\Windows\\evil"), "C__Windows_evil");
        // 反斜杠 / 冒号（Windows 盘符、备用数据流）
        assert_eq!(super::sanitize_segment("a\\..\\..\\b"), "a_.._.._b");
        assert_eq!(super::sanitize_segment("name:stream"), "name_stream");
        // NUL
        assert_eq!(super::sanitize_segment("a\0b"), "_");
        assert_eq!(super::sanitize_segment(""), "_");
        // 正常名不受影响
        assert_eq!(super::sanitize_segment("Ubuntu 24.04 LTS"), "Ubuntu 24.04 LTS");
        assert_eq!(super::sanitize_segment("a..b"), "a..b");

        // 多文件种子的 path 段同样清洗
        let files = list(vec![dict(BTreeMap::from([
            (b"length".to_vec(), int(10)),
            (
                b"path".to_vec(),
                list(vec![bytes(".."), bytes("sub"), bytes("f.bin")]),
            ),
        ]))]);
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("root")),
            (b"piece length".to_vec(), int(16)),
            (b"pieces".to_vec(), bytes(vec![0x11; 20])),
            (b"files".to_vec(), files),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();
        assert_eq!(
            meta.info.files[0].path,
            vec!["_".to_string(), "sub".to_string(), "f.bin".to_string()]
        );
    }

    /// 单个文件字典（BEP 3 / BEP 47）。
    fn file_entry(name: &str, len: i64, attr: Option<&str>) -> crate::Value {
        let mut m = BTreeMap::new();
        m.insert(b"length".to_vec(), int(len));
        m.insert(b"path".to_vec(), list(vec![bytes(name)]));
        if let Some(a) = attr {
            m.insert(b"attr".to_vec(), bytes(a));
        }
        dict(m)
    }

    /// BEP 47：`attr` 含 `p` 的对齐填充文件必须被标记，且**不计入内容大小**。
    ///
    /// 修这个之前 `attr` 完全没解析：padding 被当成普通文件 → 总大小比
    /// qB 偏大（实测 5.02GB vs 4.67GB）、文件列表里混进一堆 `.pad` 条目。
    #[test]
    fn padding_files_flagged_and_excluded_from_content_length() {
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("d")),
            (b"piece length".to_vec(), int(10)),
            // 总长 6+4+6=16 → 2 片
            (b"pieces".to_vec(), bytes(vec![0u8; 40])),
            (
                b"files".to_vec(),
                list(vec![
                    file_entry("a.bin", 6, None),
                    file_entry("pad-1", 4, Some("p")),
                    file_entry("b.bin", 6, None),
                ]),
            ),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();

        assert_eq!(meta.info.files.len(), 3);
        assert!(!meta.info.files[0].is_padding);
        assert!(meta.info.files[1].is_padding, "attr=p 必须标记为 padding");
        assert!(!meta.info.files[2].is_padding);
        // 片布局/校验仍按含 padding 的总长
        assert_eq!(meta.info.total_length(), 16);
        // 用户看到的大小排除 padding
        assert_eq!(meta.info.content_length(), 12);
        assert!(meta.info.has_padding());
    }

    /// 旧式种子（BEP 47 之前）用 `_____padding_file_N` 命名表达同一件事，
    /// 没有 `attr` 也要认出来。
    #[test]
    fn legacy_padding_file_name_is_detected() {
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("d")),
            (b"piece length".to_vec(), int(10)),
            (b"pieces".to_vec(), bytes(vec![0u8; 40])),
            (
                b"files".to_vec(),
                list(vec![
                    file_entry("a.bin", 6, None),
                    file_entry("_____padding_file_0_xyz", 4, None),
                    file_entry("b.bin", 6, None),
                ]),
            ),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        let meta = parse_torrent(&encode(&top)).unwrap();
        assert!(meta.info.files[1].is_padding, "旧式命名也要识别");
        assert_eq!(meta.info.content_length(), 12);
    }
}
