//! 任务管理器：状态机、并发调度、断点续传、事件广播。
//!
//! 所有对外方法为同步短临界区（供 RPC 直接调用）；
//! 下载由独立的 tokio 任务驱动，`fill_slots` 按并发槽拉起。

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;
use xfer_bencode::{parse_magnet, parse_torrent, TorrentMeta};
use xfer_bt::{
    AntiLeechSnapshot, ClientRule, ClientRuleTarget, ExistingDataPreview, TorrentConfig,
    TorrentEngine,
};
use xfer_types::{Gid, PeerId};

use crate::antileech::{
    build_snapshot, cache_path, decode_body, fetch_source, merge_lists, parse_blocklist,
    ParsedList,
};

// M6: catch_unwind for async futures
use futures_util::future::FutureExt;

use crate::task::{
    detect_kind, filter_keys, snapshot, status_json, status_json_native, Intent, Status, Task,
    TaskFailure, TaskKind,
};
use xfer_storage::{existing_len, file_digest_hex, verify_file_hash, FileSink, HashAlgo};

/// 事件负载：(事件名, gid)，RPC 层拼装线上通知帧。
pub type EngineEvent = (String, String);

/// 内存中保留的停止结果条数上限。
const MAX_RESULTS: usize = 1000;

/// 反吸血订阅"刷新中"计数的释放守卫：
/// 与 `begin_antileech_refresh` 配对使用，成功、报错、panic 等所有退出路径
/// 都会把计数减一，UI 不会永久停在刷新中；用计数而不是布尔值，
/// 手动刷新与定时刷新重叠时也不会被先结束的那个误清。
struct AntiLeechRefreshFlag<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for AntiLeechRefreshFlag<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// HTTP 分片下载默认参数（前端未配置时的引擎默认）。
/// 连接数取 split 与 max-connection-per-server 的较小者。
/// 导出给 TUI 设置页用于直接显示默认值。
pub const DEFAULT_SPLIT_CONNECTIONS: usize = 16;
pub const DEFAULT_MIN_SPLIT_SIZE: u64 = 4 * 1024 * 1024;

/// BT 预分配连接数默认与上限。
///
/// 与 HTTP 的 `split` **完全独立**：BT 连接的对象是对等节点（peer），
/// 不是同一服务器上的 Range 分片，两者的最优并发度没有可比性。
/// 单任务默认连接数：50 对热门种子明显不够（qBittorrent 默认 200/任务），
/// 实测官方镜像只有 3~4MB/s、换其它客户端能到 13~14MB/s，主要差在连接数。
/// 单任务默认连接数：实测热门种子里「被 seed unchoke 的比例」约 1/4，
/// 每个被 unchoke 的 seed 约 600KB/s —— 想跑到 13MB/s 需要 20+ 个 unchoke，
/// 也就是 300 条以上连接。50/128 的默认值在热门种子上明显不够。
const DEFAULT_BT_MAX_PEERS: usize = 300;
const MAX_BT_MAX_PEERS: usize = 800;

/// HLS 分片并发上限。
///
/// 分片下载的并发单位是"整个分片"（通常 1~6MiB），不像 HTTP 分片那样可以
/// 细到几十 KB 一段，所以默认只开 16 路。用户显式调高（"每服务器最大连接
/// 数" / `split` / `hls-concurrency`）时就照着来，而不是被内部默认值吃掉 ——
/// 之前一律取 `min(split, max-connection-per-server)`，两个键都没设置时各取
/// 默认 16，于是把它调到 128 实际仍只跑 16 路。
///
/// 但**不跟着无上限**：实测国内视频站（单连接被限速到几十 KB/s）上，32 / 64 /
/// 128 路的总吞吐基本相当（2~3MB/s，瓶颈在站点或代理的总带宽），而路数越高
/// 每个分片分到的带宽越少 —— 顺序拼接意味着"第一个分片落盘"要等更久，内存
/// 占用也线性上涨（每路都在攒整个分片）。64 是这两者之间的平衡点：显式调高
/// 有实质效果，又不会出现"128 路把首段拖到半分钟、吃掉几百 MB 内存"。
const MAX_HLS_CONNECTIONS: usize = 64;

/// HLS 分片并发的默认值（用户没有显式设置任何连接数选项时）。
const DEFAULT_HLS_CONNECTIONS: usize = 16;

/// 直播录制停滞判定的默认秒数（`hls-live-stall-timeout` 未设置时）：
/// 清单连续这么久没有新增分片且已录到窗口末尾 ⇒ 视为直播结束、正常收尾。
/// 两分钟的依据：真实直播的分片间隔在 2~10 秒量级；而"不带 ENDLIST 的点播
/// 列表"（占线上"假直播"的大头）也靠这一档收尾 —— 设 0 可关掉。
const HLS_LIVE_STALL_DEFAULT_SECS: u64 = 120;

/// HTTP-FLV 直播录制停滞判定的默认秒数（`flv-live-stall-timeout` 未设置时）。
///
/// 比 HLS 短得多（60s vs 120s）：FLV 是**一条连续的数据流**，正常时每秒
/// 都有多个 tag 在流动，连续一分钟没有任何字节只可能是流死了；而 HLS 的
/// 分片间隔本身就可以到 10 秒量级，"没有新分片"要多给几倍宽容。设 0 可关掉
/// （一直录到地址下线或用户暂停）。
const FLV_LIVE_STALL_DEFAULT_SECS: u64 = 60;

/// 生成 16 字符 hex ID（用于订阅源标识）。
fn generate_id() -> String {
    let mut buf = [0u8; 8];
    getrandom::fill(&mut buf).expect("系统随机源不可用");
    hex::encode(buf)
}

/// 当前 Unix 秒。
fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// 当前 Unix 毫秒（任务完成/错误时间戳）。
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// 任务优先度上限（与前端输入框一致；0 = 普通任务）。
const MAX_TASK_PRIORITY: u64 = 999;

/// GitHub 路由探测超时：直连优先，3 秒内无法建立可用连接就转代理/镜像，
/// 避免在 GitHub 受限网络里卡在长连接超时上。
const GITHUB_DIRECT_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const GITHUB_PROXY_PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// 归一镜像站点：允许用户输入 `https://host/` 这种带协议/斜杠的形式。
fn normalize_mirror_host(raw: &str) -> String {
    let mut s = raw.trim();
    let lower = s.to_ascii_lowercase();
    if lower.starts_with("https://") {
        s = s[8..].trim();
    } else if lower.starts_with("http://") {
        s = s[7..].trim();
    }
    s.trim_end_matches('/').trim().to_string()
}

/// 解析 `github-mirror-urls`：支持 JSON 数组字符串或换行/逗号/分号分隔文本。
fn parse_github_mirror_hosts(raw: &str) -> Vec<String> {
    let text = raw.trim();
    if text.is_empty() {
        return Vec::new();
    }
    let items: Vec<String> = if text.starts_with('[') {
        serde_json::from_str::<Vec<String>>(text).unwrap_or_default()
    } else {
        text.split(|c| c == '\n' || c == '\r' || c == ',' || c == ';')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };
    items
        .into_iter()
        .map(|s| normalize_mirror_host(&s))
        .filter(|s| !s.is_empty())
        .collect()
}

/// 判断主机名是否为 GitHub 官方域名（做精确域名/后缀匹配，避免
/// `evilgithub.com`、`github.com.example.com` 这类地址被误判为 GitHub）。
fn is_github_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    host == "github.com"
        || host.ends_with(".github.com")
        || host == "raw.githubusercontent.com"
        || host == "github.io"
        || host.ends_with(".github.io")
}

/// 判断 URL 是否 GitHub 原始资源（与桌面端 shared/utils/github-mirror.js 同口径）。
///
/// 注意不能对整条 URL 做子串匹配：镜像地址形如
/// `https://gh-proxy.com/https://github.com/...`，整串里也包含 `github.com`，
/// 只有解析 host 才能区分原始 GitHub 地址与镜像地址。
fn is_github_url(url: &str) -> bool {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(is_github_host))
        .unwrap_or(false)
}

/// 判断 URL 是否是由 GitHub 地址转换出的镜像地址（用于镜像兜底时选择访问路径）。
fn is_github_mirror_url(url: &str, mirrors: &[String]) -> bool {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return false;
    };
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    if is_github_host(&host) {
        return false;
    }
    let host_matches_config = mirrors.iter().any(|mirror| {
        let normalized = normalize_mirror_host(mirror).to_ascii_lowercase();
        let mirror_host = normalized.split('/').next().unwrap_or("");
        !mirror_host.is_empty() && host == mirror_host
    });
    if host_matches_config {
        return true;
    }
    // 兼容恢复的旧会话里已经展开过、但当前镜像配置已变化的地址。
    let path = parsed.path().to_ascii_lowercase();
    path.starts_with("/https://github.com/")
        || path.starts_with("/https://raw.githubusercontent.com/")
        || (path.starts_with("/https://") && path.contains(".github.io/"))
}

/// 将 GitHub URL 重写为镜像 URL（与桌面端转换规则保持一致）。
fn convert_to_github_mirror_url(url: &str, mirror: &str) -> String {
    let clean = normalize_mirror_host(mirror);
    if clean.is_empty() {
        return url.to_string();
    }
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return url.to_string();
    };
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    let mut tail = parsed.path().to_string();
    if let Some(q) = parsed.query() {
        tail.push('?');
        tail.push_str(q);
    }
    if let Some(f) = parsed.fragment() {
        tail.push('#');
        tail.push_str(f);
    }
    if host == "github.com" {
        if parsed.path().contains("/releases/download/") {
            return format!("https://{clean}/{url}");
        }
        return format!("https://{clean}/https://github.com{tail}");
    }
    if host == "raw.githubusercontent.com" {
        return format!("https://{clean}/https://raw.githubusercontent.com{tail}");
    }
    if host.ends_with(".github.io") {
        return format!("https://{clean}/https://{host}{tail}");
    }
    url.to_string()
}

/// 展开单条 URI：GitHub 资源始终把原始地址排在首位（由下载驱动按
/// 「直连 → 代理 → 镜像」选择访问路径），镜像地址仅作为原始地址不可达
/// 时的兜底；非 GitHub 地址原样返回。
fn expand_github_mirror_urls(url: &str, use_mirror: bool, mirrors: &[String]) -> Vec<String> {
    if !is_github_url(url) {
        return vec![url.to_string()];
    }
    let mut urls = vec![url.to_string()];
    if use_mirror {
        for mirror in mirrors {
            let converted = convert_to_github_mirror_url(url, mirror);
            if converted != url && !urls.contains(&converted) {
                urls.push(converted);
            }
        }
    }
    urls
}

/// 尝试顺序：原始 GitHub 地址优先于镜像地址（修复旧版会话里镜像排在前面的
/// 持久化列表），其余非 GitHub 地址保持原相对顺序。返回的是索引，保证
/// `uri_idx` 与任务 URI 状态列表仍一一对应。
fn ordered_uri_indices(uris: &[String], mirrors: &[String]) -> Vec<usize> {
    let mut direct = Vec::new();
    let mut fallback = Vec::new();
    for (idx, uri) in uris.iter().enumerate() {
        if is_github_url(uri) || !is_github_mirror_url(uri, mirrors) {
            direct.push(idx);
        } else {
            fallback.push(idx);
        }
    }
    direct.extend(fallback);
    direct
}

/// GitHub 镜像展开后给多源任务补默认并发参数（等价旧桌面端在收尾前套用的
/// multimirror 默认值）：连接数 16、每服务器连接数上限按全局设置封顶、
/// 最小分片 4M。仅补齐/提升低于默认值的项，不覆盖用户显式调的更高值。
fn apply_github_mirror_defaults(
    task_opts: &mut HashMap<String, String>,
    global_max_per_server: Option<usize>,
) {
    if !task_opts.contains_key("uri-selector") {
        task_opts.insert("uri-selector".into(), "multimirror".into());
    }
    let split = task_opts
        .get("split")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let split = if split < 8 {
        task_opts.insert("split".into(), "16".into());
        16
    } else {
        split
    };
    let mut max_per = (split / 2).max(4);
    if let Some(cap) = global_max_per_server.filter(|n| *n > 0) {
        max_per = max_per.min(cap);
    }
    let existing_max = task_opts
        .get("max-connection-per-server")
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    if existing_max < max_per {
        task_opts.insert("max-connection-per-server".into(), max_per.to_string());
    }
    let has_min_split = task_opts
        .get("min-split-size")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);
    if !has_min_split {
        task_opts.insert("min-split-size".into(), "4M".into());
    }
}

fn parse_task_priority(raw: &str) -> Option<u64> {
    raw.trim()
        .parse::<u64>()
        .ok()
        .map(|n| n.min(MAX_TASK_PRIORITY))
}

/// 下载中文件后缀归一：空串表示不启用；含路径分隔符/NUL 的后缀非法（忽略）。
fn sanitize_download_suffix(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() || s.contains('/') || s.contains('\\') || s.contains('\0') {
        return String::new();
    }
    s.to_string()
}

/// 解析布尔型全局选项：false/0/no/off 视为关闭，其余非空值视为开启。
fn option_is_enabled(v: Option<&String>) -> bool {
    match v {
        None => false,
        Some(s) => {
            let t = s.trim().to_ascii_lowercase();
            !(t.is_empty() || t == "false" || t == "0" || t == "no" || t == "off")
        }
    }
}

/// 自动分类规则（全局选项 `file-categories` 解析结果）。
#[derive(Debug, Clone)]
struct CategoryRule {
    key: String,
    folder: String,
    extensions: Vec<String>,
}

fn category_rule(key: &str, folder: &str, exts: &[&str]) -> CategoryRule {
    CategoryRule {
        key: key.to_string(),
        folder: folder.to_string(),
        extensions: exts.iter().map(|s| s.to_string()).collect(),
    }
}

/// 与桌面端设置页默认分类一致（未下发 `file-categories` 时的兜底）。
fn default_file_category_rules() -> Vec<CategoryRule> {
    vec![
        category_rule("images", "image-files", &["jpg", "jpeg", "png", "gif", "bmp", "webp", "svg"]),
        category_rule("documents", "document-files", &["pdf", "doc", "docx", "txt", "rtf", "xls", "xlsx", "ppt", "pptx"]),
        category_rule("audio", "audio-files", &["mp3", "wav", "flac", "aac", "ogg", "wma"]),
        category_rule("video", "video-files", &["mp4", "avi", "mkv", "mov", "wmv", "flv", "webm"]),
        category_rule("archives", "archive-files", &["zip", "rar", "7z", "tar", "gz"]),
        category_rule("programs", "program-files", &["exe", "msi", "dmg", "pkg", "deb", "rpm"]),
        category_rule("others", "other-files", &[]),
    ]
}

fn parse_file_category_rules(raw: &str) -> Vec<CategoryRule> {
    let text = raw.trim();
    if text.is_empty() {
        return default_file_category_rules();
    }
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(text) else {
        return default_file_category_rules();
    };
    let mut rules = Vec::new();
    for (key, val) in map {
        let Some(obj) = val.as_object() else {
            continue;
        };
        let folder = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&key)
            .to_string();
        let extensions = obj
            .get("extensions")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<String>>()
            })
            .unwrap_or_default();
        rules.push(CategoryRule {
            key,
            folder,
            extensions,
        });
    }
    if rules.is_empty() {
        default_file_category_rules()
    } else {
        rules
    }
}

fn is_safe_category_folder(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && Path::new(name).components().count() == 1
}

fn category_folder_for(path: &Path, rules: &[CategoryRule]) -> Option<String> {
    let file_name = path.file_name()?.to_string_lossy();
    let ext = match file_name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && !ext.is_empty() => ext.to_ascii_lowercase(),
        _ => String::new(),
    };
    if !ext.is_empty() {
        for rule in rules {
            if rule.extensions.iter().any(|e| e == &ext) {
                return Some(rule.folder.clone());
            }
        }
    }
    if let Some(rule) = rules.iter().find(|r| r.key == "others") {
        return Some(rule.folder.clone());
    }
    Some("others".to_string())
}

fn is_known_category_folder(name: &str, rules: &[CategoryRule]) -> bool {
    name == "others" || rules.iter().any(|r| r.folder == name)
}

/// 单个文件按规则移入同级的分类文件夹；已位于分类目录或目标重名时不动。
fn categorize_file_with_rules(path: &Path, rules: &[CategoryRule]) -> Option<PathBuf> {
    if !path.is_file() {
        return None;
    }
    let parent = path.parent()?;
    let parent_name = parent
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    if is_known_category_folder(&parent_name, rules) {
        return None;
    }
    let folder = category_folder_for(path, rules)?;
    if !is_safe_category_folder(&folder) {
        tracing::warn!(folder = %folder, "自动分类文件夹名非法，已跳过");
        return None;
    }
    let dest_dir = parent.join(&folder);
    let file_name = path.file_name()?;
    let dest = dest_dir.join(file_name);
    if dest.exists() {
        tracing::warn!(from = %path.display(), to = %dest.display(), "自动分类目标已存在，保持原文件");
        return None;
    }
    if let Err(e) = std::fs::create_dir_all(&dest_dir) {
        tracing::warn!(dir = %dest_dir.display(), error = %e, "创建分类目录失败");
        return None;
    }
    match std::fs::rename(path, &dest) {
        Ok(()) => Some(dest),
        Err(e) => {
            tracing::warn!(from = %path.display(), to = %dest.display(), error = %e, "移动文件到分类目录失败");
            None
        }
    }
}

/// 路径去掉末尾的下载中后缀（仅文件名部分），不合法返回 None。
fn strip_download_suffix_from_path(path: &Path, suffix: &str) -> Option<PathBuf> {
    if suffix.is_empty() {
        return None;
    }
    let name = path.file_name()?.to_string_lossy().to_string();
    if !name.ends_with(suffix) || name.len() <= suffix.len() {
        return None;
    }
    let trimmed = &name[..name.len() - suffix.len()];
    if trimmed.is_empty() {
        return None;
    }
    Some(path.with_file_name(trimmed))
}

/// 完成产物重名时按桌面端习惯生成 `name (1).ext` 的可用路径。
fn unique_completed_path(path: &Path) -> PathBuf {
    if !path.exists() {
        return path.to_path_buf();
    }
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let Some(name_os) = path.file_name() else {
        return path.to_path_buf();
    };
    let name = name_os.to_string_lossy().to_string();
    let (stem, ext) = match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem.to_string(), format!(".{ext}")),
        _ => (name.clone(), String::new()),
    };
    for n in 1..1000 {
        let candidate = parent.join(format!("{stem} ({n}){ext}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    path.to_path_buf()
}

/// 清理旧（带后缀）路径旁遗留的控制文件/分片目录。
fn cleanup_old_control_files(path: &Path) {
    let _ = std::fs::remove_file(xfer_http::ctrl_path(path));
    let _ = std::fs::remove_file(xfer_sftp::ctrl_path(path));
    let seg = xfer_http::playlist_seg_dir(path);
    if seg.is_dir() {
        let _ = std::fs::remove_dir_all(&seg);
    }
}

/// 将文件修改时间设为当前时刻（即下载完成时刻）。
fn set_file_mtime_now(path: &Path) -> bool {
    if !path.exists() {
        return false;
    }
    let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) else {
        return false;
    };
    let now = std::time::SystemTime::now();
    file.set_times(std::fs::FileTimes::new().set_accessed(now).set_modified(now))
        .is_ok()
}

/// 在 PATH 中查找可执行文件（Windows 额外尝试常见扩展名）。
fn find_in_path(program: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&paths) {
        let candidate = dir.join(program);
        if candidate.is_file() {
            return Some(candidate);
        }
        if cfg!(target_os = "windows") {
            for ext in ["exe", "cmd", "bat"] {
                let c = dir.join(format!("{program}.{ext}"));
                if c.is_file() {
                    return Some(c);
                }
            }
        }
    }
    None
}

fn security_scan_result(
    status: &str,
    file_path: &str,
    reason: Option<&str>,
    code: Option<i32>,
    error: Option<String>,
) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("status".into(), json!(status));
    obj.insert("filePath".into(), json!(file_path));
    if let Some(r) = reason {
        obj.insert("reason".into(), json!(r));
    }
    if let Some(c) = code {
        obj.insert("code".into(), json!(c));
    }
    if let Some(e) = error {
        if !e.is_empty() {
            obj.insert("error".into(), json!(e));
        }
    }
    Value::Object(obj)
}

/// 构建扫描命令；工具缺失/平台不支持时直接返回 skipped 结果。
fn build_security_scan_command(
    path: &Path,
    tool: &str,
    custom: &str,
) -> Result<(std::process::Command, &'static str), Value> {
    let file_path = path.to_string_lossy().to_string();
    if tool == "custom" {
        let custom_trim = custom.trim();
        let custom_path = Path::new(custom_trim);
        if custom_trim.is_empty() || !custom_path.exists() {
            return Err(security_scan_result(
                "failed",
                &file_path,
                Some("custom-tool-not-found"),
                None,
                None,
            ));
        }
        let ext = custom_path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();
        let cmd = if cfg!(target_os = "windows") && (ext == "bat" || ext == "cmd") {
            let mut c = std::process::Command::new("cmd");
            c.arg("/C").arg(custom_path).arg(path);
            c
        } else {
            let mut c = std::process::Command::new(custom_path);
            c.arg(path);
            c
        };
        return Ok((cmd, "custom"));
    }
    if cfg!(target_os = "windows") {
        let candidates = [
            r"C:/Program Files/Windows Defender/MpCmdRun.exe",
            r"C:/Program Files (x86)/Windows Defender/MpCmdRun.exe",
        ];
        let Some(mp) = candidates.iter().find(|p| Path::new(p).is_file()) else {
            return Err(security_scan_result(
                "skipped",
                &file_path,
                Some("defender-tool-not-found"),
                None,
                None,
            ));
        };
        let mut cmd = std::process::Command::new(*mp);
        cmd.args(["-Scan", "-ScanType", "3", "-File"]).arg(path);
        Ok((cmd, "windows"))
    } else if cfg!(target_os = "macos") {
        let mut cmd = std::process::Command::new("xattr");
        cmd.args(["-p", "com.apple.quarantine"]).arg(path);
        Ok((cmd, "macos"))
    } else if cfg!(target_os = "linux") {
        let Some(clam) = find_in_path("clamscan") else {
            return Err(security_scan_result(
                "skipped",
                &file_path,
                Some("clamscan-not-installed"),
                None,
                None,
            ));
        };
        let mut cmd = std::process::Command::new(clam);
        cmd.arg("--no-summary").arg(path);
        Ok((cmd, "linux"))
    } else {
        Err(security_scan_result(
            "skipped",
            &file_path,
            Some("unsupported-platform"),
            None,
            None,
        ))
    }
}

/// 同步执行安全扫描命令并归一化为状态对象（放 blocking 线程池调用）。
fn run_security_scan_command(path: &Path, tool: &str, custom: &str) -> Value {
    let file_path = path.to_string_lossy().to_string();
    if !path.exists() {
        return security_scan_result(
            "failed",
            &file_path,
            Some("file-not-found"),
            None,
            None,
        );
    }
    let (mut cmd, kind) = match build_security_scan_command(path, tool, custom) {
        Ok(v) => v,
        Err(v) => return v,
    };
    let output = match cmd.output() {
        Ok(o) => o,
        Err(e) => {
            if kind == "linux" && e.kind() == std::io::ErrorKind::NotFound {
                return security_scan_result(
                    "skipped",
                    &file_path,
                    Some("clamscan-not-installed"),
                    None,
                    None,
                );
            }
            return security_scan_result(
                "failed",
                &file_path,
                Some("process-error"),
                None,
                Some(e.to_string()),
            );
        }
    };
    let code = output.status.code();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let (status, reason) = match kind {
        "custom" => match code {
            Some(0) => ("success", None),
            Some(1) => ("failed", Some("virus-detected")),
            _ => ("failed", Some("scan-error")),
        },
        "macos" => {
            if code == Some(0) {
                ("failed", Some("quarantine-flag"))
            } else {
                ("success", None)
            }
        }
        "windows" => match code {
            Some(0) => ("success", None),
            Some(2) => ("failed", Some("virus-detected")),
            _ => ("failed", Some("scan-error")),
        },
        _ => match code {
            Some(0) => ("success", None),
            Some(1) => ("failed", Some("virus-detected")),
            _ => ("failed", Some("scan-error")),
        },
    };
    let error = if matches!(reason, Some("scan-error") | Some("process-error")) && !stderr.is_empty()
    {
        Some(stderr)
    } else {
        None
    };
    security_scan_result(status, &file_path, reason, code, error)
}

/// 订阅源刷新的同步语义（调用方持有 Inner 锁）：
/// 远程列表 `remote` 与该订阅源在全局列表中的现状对齐。
///
/// - 新增（远程有、全局无）：追加并标记来源；
/// - 认领（远程有、全局已有）：补标记来源（此前可能是其他来源
///   引入的），使该订阅源后续能同步移除它；
/// - 遗弃（该订阅源曾贡献、远程已无）：
///   - 仍被其他启用的订阅源上次提供，或手动添加 → 保留；
///   - 否则 → 从全局剔除（被遗弃的服务器自动移除）。
///
/// 返回 (新增的 URL, 从全局列表移除的 URL)。
fn sync_trackers_locked(
    inner: &mut Inner,
    sub_id: &str,
    remote: &[String],
) -> (Vec<String>, Vec<String>) {
    // 本订阅源曾贡献、但本次远程已遗弃的 tracker
    let dropped: Vec<String> = inner
        .tracker_sources
        .iter()
        .filter(|(_, srcs)| srcs.contains(sub_id))
        .map(|(url, _)| url.clone())
        .filter(|url| !remote.iter().any(|r| r == url))
        .collect();

    let mut removed = Vec::new();
    for url in dropped {
        if release_tracker_claim(inner, sub_id, &url) {
            removed.push(url);
        }
    }

    // 新增与认领
    let mut added = Vec::new();
    for url in remote {
        if !inner.global_trackers.contains(url) {
            inner.global_trackers.push(url.clone());
            added.push(url.clone());
        }
        inner
            .tracker_sources
            .entry(url.clone())
            .or_default()
            .insert(sub_id.to_string());
    }
    (added, removed)
}

/// 解除订阅源对单个 tracker 的认领；若之后不再被任何来源需要
/// （其他启用订阅源上次仍提供 / 手动添加），从全局列表移除。
///
/// 返回是否已从全局列表移除。
fn release_tracker_claim(inner: &mut Inner, sub_id: &str, url: &str) -> bool {
    if let Some(srcs) = inner.tracker_sources.get_mut(url) {
        srcs.remove(sub_id);
    }
    // 仍有其他来源（含手动）认领 → 保留
    let srcs_empty = inner.tracker_sources.get(url).is_none_or(|s| s.is_empty());
    if !srcs_empty {
        return false;
    }
    // 无认领：若其他启用订阅源上次仍提供 → 保留（暂处无来源态，
    // 由提供方下次刷新重新认领）
    let other_provides = inner
        .tracker_subscriptions
        .iter()
        .any(|s| s.id != sub_id && s.enabled && s.last_trackers.iter().any(|t| t == url));
    if other_provides {
        return false;
    }
    inner.tracker_sources.remove(url);
    inner.global_trackers.retain(|t| *t != url);
    true
}

/// 解除订阅源对其全部 tracker 的认领，不再被任何来源需要的从全局
/// 列表移除。用于禁用 / 移除订阅源。
/// 返回实际从全局列表移除的 URL。
fn unclaim_trackers_locked(inner: &mut Inner, sub_id: &str) -> Vec<String> {
    let candidates: Vec<String> = inner
        .tracker_sources
        .iter()
        .filter(|(_, srcs)| srcs.contains(sub_id))
        .map(|(url, _)| url.clone())
        .collect();
    let mut removed = Vec::new();
    for url in candidates {
        if release_tracker_claim(inner, sub_id, &url) {
            removed.push(url);
        }
    }
    removed
}

struct Inner {
    tasks: HashMap<Gid, Arc<Task>>,
    /// 等待队列（队首优先）。
    queue: VecDeque<Gid>,
    active: HashSet<Gid>,
    /// 停止结果（旧→新；查询时倒序输出）。
    stopped_order: Vec<Gid>,
    stopped_total: u64,
    max_concurrent: usize,
    /// 活任务（waiting/active/paused）占用的目标文件路径。
    claims: HashSet<PathBuf>,
    global_options: HashMap<String, String>,
    download_dir: PathBuf,
    /// 会话文件路径（Some 时开启持久化）。
    session: Option<PathBuf>,
    /// 全局 BT tracker 列表（设置页配置，所有 BT 任务自动注入）。
    global_trackers: Vec<String>,
    /// tracker 来源标记：URL → 贡献它的订阅源 id 集合（含 "manual"
    /// 表示用户手动添加）。订阅同步语义的依据：订阅源刷新时，其
    /// 曾贡献而远程已移除的 tracker 会被剔除；手动添加或其他订阅源
    /// 仍提供的保留。会话恢复时缺失来源的旧 tracker 视同手动。
    tracker_sources: HashMap<String, HashSet<String>>,
    /// Tracker 订阅源（远程 URL，定期获取更新 tracker 列表）。
    tracker_subscriptions: Vec<TrackerSubscription>,
    /// 是否启用 Tracker 订阅自动更新（默认 true）。
    auto_update_trackers: bool,
    /// 全局 BT 封禁名单：IP → 封禁条目。作用于所有
    /// BT 任务（aria2 banPeer 的全局语义），随会话持久化。
    bt_bans: HashMap<IpAddr, BtBanEntry>,
    /// 反吸血总开关（默认开）。
    anti_leech_enabled: bool,
    /// 订阅刷新周期（秒，默认 24h）。
    anti_leech_interval_sec: u64,
    /// 反吸血订阅源（内置 + 自定义）。
    anti_leech_sources: Vec<AntiLeechSource>,
    /// 反吸血客户端规则。
    anti_leech_rules: Vec<AntiLeechRule>,
    /// 内置源/规则是否已注入：只在**首次**（旧会话无该标记）注入，
    /// 用户删光后不再补回。
    anti_leech_seeded: bool,
    /// 实时检测维度（四个维度各自独立开关）。
    auto_ban_dims: xfer_bt::AutoBanConfig,
    // 全局下载限速不再用共享令牌桶承载：每个任务持有自己的限速器，
    // rate 由 apply_task_rate_limits 按 eff_limit（单任务优先，未设置跟随全局）合成同步。
}

/// BT IP 封禁条目（全局封禁名单的一项）。
#[derive(Debug, Clone)]
struct BtBanEntry {
    /// 过期时刻；None = 永久封禁。
    expires: Option<Instant>,
    /// 是否由用户手动封禁（`task.banPeer`）。
    manual: bool,
    /// 封禁原因：`manual` / `leech` / `dead` / `flood` / `dial` / `ban_list`（旧版名单）。
    /// 任务详情的节点表按它显示"为什么被封"。
    reason: &'static str,
    /// 该节点被封前最后使用的客户端（BEP 10 "v" 或 peer_id 前缀）；
    /// 名单类封禁没有连接过，留空。
    client: String,
}

impl BtBanEntry {
    /// 是否仍在封禁期（None = 永久，恒为真）。
    fn is_active(&self, now: Instant) -> bool {
        self.expires.map(|t| t > now).unwrap_or(true)
    }
}

/// Tracker 订阅源：远程 URL 返回纯文本（每行一个 tracker URL）。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TrackerSubscription {
    /// 唯一标识（UUID 短格式）。
    pub id: String,
    /// 订阅名称（用户自定义）。
    pub name: String,
    /// 远程 URL（HTTP/HTTPS），返回纯文本 tracker 列表。
    pub url: String,
    /// 是否启用自动更新。
    pub enabled: bool,
    /// 上次成功更新时间（Unix 秒；0 = 从未）。
    pub last_updated: u64,
    /// 上次更新获取的 tracker 数量。
    pub last_count: usize,
    /// 上次更新错误信息（空 = 成功）。
    pub last_error: String,
    /// 上次成功获取的 tracker 列表。跨订阅源同步的依据：某订阅源
    /// 遗弃某 tracker 时，若其他启用的订阅源上次仍提供它，则保留
    /// （等提供方下次刷新重新认领）。旧会话缺失时回退空列表。
    #[serde(default)]
    pub last_trackers: Vec<String>,
}

/// BT 反吸血订阅源（IP/CIDR 列表）。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AntiLeechSource {
    /// 唯一标识（内置源固定 id，自定义源随机）。
    pub id: String,
    /// 订阅名称（用户可改；空时前端回退显示 URL）。
    pub name: String,
    /// 远程 URL（HTTP/HTTPS），返回 IP/CIDR 列表（可 gzip）。
    pub url: String,
    /// 是否启用该源。
    pub enabled: bool,
    /// 内置源标记（仅用于展示；删除后不会自动补回）。
    pub builtin: bool,
    /// 上次成功更新时间（Unix 秒；0 = 从未）。
    pub last_updated: u64,
    /// 上次成功解析的区间条数。
    pub last_count: usize,
    /// 上次刷新错误（空 = 成功）。
    pub last_error: String,
}

/// BT 反吸血客户端规则（peer_id 前缀 / BEP 10 客户端名）。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AntiLeechRule {
    /// 唯一标识。
    pub id: String,
    /// 展示名（内置规则带名称；自定义可留空，前端回退显示 pattern）。
    pub label: String,
    /// 匹配目标：`peer_id` 或 `client_name`。
    pub target: String,
    /// 匹配模式（peer_id 前缀区分大小写；客户端名包含匹配、忽略大小写）。
    pub pattern: String,
    pub enabled: bool,
    pub builtin: bool,
}

// 反吸血内置订阅源与内置客户端规则**由应用层持有**：引擎默认不内置任何来源，
// 桌面端 / Android 端在连接后通过 `bt.seedAntiLeech` 传入（见
// [`TaskManager::seed_antileech_defaults`]）。

/// 反吸血订阅默认刷新周期（秒）：24 小时。
const DEFAULT_ANTILEECH_INTERVAL_SEC: u64 = 24 * 3600;

/// 引擎核心：任务生命周期管理。
/// HTTP 客户端后台构建期间置位"忙碌"的标志守卫。
///
/// 析构时清除标志——包括构建 panic 的 unwind 路径，否则任务驱动会永久
/// 等在 [`TaskManager::wait_client_ready`] 上。
struct ClientBuildGuard(tokio::sync::watch::Sender<bool>);

impl Drop for ClientBuildGuard {
    fn drop(&mut self) {
        // 用 `send_replace` 而不是 `send`：`watch::Sender::send` 在"当前没有
        // 接收者"时会失败**且不更新值**（初始化时 Receiver 已被丢弃），
        // 那样标志会永远停在 true、任务永久等在门口。
        self.0.send_replace(false);
    }
}

/// 添加任务弹窗的已有数据预览任务状态。
#[derive(Clone)]
enum PreviewJobState {
    /// 校验进行中：轮询时读取其中的实时进度。
    Running(Arc<xfer_bt::VerifyProgress>),
    Done(PreviewDone),
    Failed(String),
}

/// 已完成的预览结果：前端展示 JSON + 可直接复用的已验证片位图。
#[derive(Clone)]
struct PreviewDone {
    json: Value,
    verified_bitfield: Vec<u8>,
}

struct PreviewJob {
    state: PreviewJobState,
    updated: Instant,
}

pub struct TaskManager {
    inner: Mutex<Inner>,
    /// `task.previewBt` 的后台校验结果（key = 目录 + info_hash）。
    ///
    /// 校验要逐片读盘哈希，放在 RPC 线程上做会卡住整条 WebSocket 连接
    /// （进度轮询/事件推送全停）。首次请求起后台任务并返回 `verifying`，
    /// 前端轮询同一参数取结果。
    preview_jobs: Arc<Mutex<HashMap<String, PreviewJob>>>,
    /// 预览校验串行执行：一次只读一份数据，避免批量粘贴磁力时磁盘被并发哈希打满。
    preview_sem: Arc<tokio::sync::Semaphore>,
    /// 活动 BT 引擎注册表（gid → 引擎）：全局限速变更时下发
    /// [`TorrentEngine::set_rate_limits`]，任务结束时移除。
    bt_engines: Mutex<HashMap<Gid, Arc<TorrentEngine>>>,
    /// 调度器唤醒信号。
    kick: Notify,
    /// 订阅源立即刷新信号：新增/启用订阅源时通知后台刷新循环。
    sub_kick: Notify,
    /// 待立即刷新的订阅源 id（与 sub_kick 配对使用，唤醒时整体取走）。
    sub_pending: Mutex<Vec<String>>,
    /// 反吸血订阅立即刷新信号（增删/启用来源、手动刷新）。
    antileech_kick: Notify,
    /// 当前反吸血快照（从缓存 + 规则构建）：BT 引擎启动时直接下发，
    /// 免去每个任务重复读盘解析；配置/缓存变化时整体替换。
    antileech_snapshot: Mutex<Arc<AntiLeechSnapshot>>,
    /// 反吸血订阅刷新串行锁：定时 tick、配置变更 kick 与手动刷新
    /// 可能同时到达，重复抓取同一 URL 既浪费流量，也会让「临时文件 +
    /// rename」互相踩（后到的 rename 找不到已被前一个移走的临时文件）。
    antileech_refresh_lock: tokio::sync::Mutex<()>,
    /// 正在进行的反吸血订阅刷新数：手动刷新改为后台执行后，
    /// 前端靠它轮询"什么时候结束"，避免 RPC 长时间挂起。
    /// 用计数是因为手动与定时刷新可能重叠。
    antileech_refreshing: std::sync::atomic::AtomicUsize,
    /// 反吸血巡检是否在跑（防重入；巡检是同步重活，跑在 blocking 线程池）
    auto_ban_inflight: std::sync::atomic::AtomicBool,
    events: broadcast::Sender<EngineEvent>,
    /// HTTP 客户端（按 `user-agent` / `all-proxy` 全局选项构建，变更时重建）。
    client: std::sync::RwLock<reqwest::Client>,
    /// `client` **当前生效**的 `(user-agent, all-proxy, no-proxy)` 签名。
    ///
    /// 两个用途，都与"构建 reqwest 客户端很慢"有关（启用了
    /// `rustls-tls-native-roots`，每次构建都要读系统证书库——macOS 上是
    /// 钥匙串，实测 0.5~2.5s）：
    ///
    /// 1. **跳过无变化的重建**：应用端启动时会连续推送多次全局配置
    ///    （`changeGlobalOption`），每次都带 `user-agent`；无条件重建等于
    ///    每次白等 1~2 秒。
    /// 2. 重建改为后台执行时，用它在构建完成前就认领新值（见
    ///    [`Self::rebuild_http_client`]）。
    client_sig: Mutex<Option<(Option<String>, Option<String>, Option<String>)>>,
    /// 逐任务 HTTP 客户端缓存：key = 任务级 `(user-agent, all-proxy, no-proxy)`
    /// 签名。任务级 `all-proxy` / `allProxy` 覆盖全局代理时使用；未设置任务级
    /// 代理的任务直接复用 `client`，不会在这里留下缓存项。
    task_clients: Mutex<HashMap<String, reqwest::Client>>,
    /// 强制直连客户端缓存（忽略用户代理与环境变量代理），key = `user-agent`。
    /// 用于 GitHub 路由探测：先确认本机网络能否直接访问 GitHub，再决定是否
    /// 走用户代理或镜像，不能复用带代理的 `client`。
    direct_clients: Mutex<HashMap<String, reqwest::Client>>,
    /// 客户端**重建进行中**的标志（`true` = 后台正在构建）。
    ///
    /// 任务驱动开跑前会等它就绪：引擎启动时由 CLI 注入 `all-proxy` /
    /// `user-agent` 会触发一次后台重建，而会话恢复的任务在 `serve` 之后
    /// 立刻开跑——正好落在重建窗口里，拿到旧客户端直连，于是"配置里明明
    /// 填了代理，下载却仍 403"。用 `watch` 而不是 `Notify`：等待方可能
    /// 晚于通知方注册，`watch` 始终能读到当前值，不会漏掉唤醒。
    client_busy: tokio::sync::watch::Sender<bool>,
    /// 上次落盘会话内容的哈希：内容未变化时跳过写盘（30s 定期保存此前
    /// 无条件重写整份会话——分片位图可达数百 KB，空闲时纯属重复 IO）。
    session_hash: std::sync::atomic::AtomicU64,
    /// 会话写盘的互斥锁。
    ///
    /// [`TaskManager::save_session_now`] 会被**多个后台任务同时**调用：30s 定期保存
    /// （`tokio::time::interval` 的**首个 tick 立即触发**，所以它与启动后的任何一次
    /// 业务保存都可能撞上）、订阅源刷新循环、任务终局收尾……
    ///
    /// 而写盘是"写临时文件 + `rename`"，且临时文件名是**固定**的
    /// （`session.json.tmp`）。两次并发保存会共用同一个临时文件：A 写完、B 打开
    /// 时截断、A 把它 `rename` 成正式文件 —— 落盘的结果是**一个半截的、两段内容
    /// 拼起来的 JSON**。下一次启动读它必然解析失败，于是整份会话（订阅源、tracker
    /// 列表、任务）一起丢失，表现为"重启后什么都没恢复"。慢机器 / CI 上后台任务
    /// 更容易与业务保存重叠，本地反而几乎撞不上。
    session_save_lock: Mutex<()>,
    /// RPC shutdown 触发的整体退出令牌。
    shutdown_token: CancellationToken,
}

impl TaskManager {
    /// 构造任务管理器（不启动调度器，无 runtime 亲和性要求）。
    pub fn new(download_dir: PathBuf, max_concurrent: usize) -> Arc<Self> {
        let (tx, _rx) = broadcast::channel(256);
        let download_dir = normalize_dir(&download_dir.to_string_lossy());
        Arc::new(Self {
            inner: Mutex::new(Inner {
                tasks: HashMap::new(),
                queue: VecDeque::new(),
                active: HashSet::new(),
                stopped_order: Vec::new(),
                stopped_total: 0,
                max_concurrent: max_concurrent.max(1),
                claims: HashSet::new(),
                global_options: HashMap::new(),
                download_dir,
                session: None,
                global_trackers: Vec::new(),
                tracker_sources: HashMap::new(),
                tracker_subscriptions: Vec::new(),
                auto_update_trackers: true,
                bt_bans: HashMap::new(),
                anti_leech_enabled: true,
                anti_leech_interval_sec: DEFAULT_ANTILEECH_INTERVAL_SEC,
                anti_leech_sources: Vec::new(),
                anti_leech_rules: Vec::new(),
                anti_leech_seeded: false,
                auto_ban_dims: xfer_bt::AutoBanConfig::default(),
            }),
            preview_jobs: Arc::new(Mutex::new(HashMap::new())),
            preview_sem: Arc::new(tokio::sync::Semaphore::new(1)),
            bt_engines: Mutex::new(HashMap::new()),
            kick: Notify::new(),
            sub_kick: Notify::new(),
            sub_pending: Mutex::new(Vec::new()),
            antileech_kick: Notify::new(),
            antileech_snapshot: Mutex::new(Arc::new(AntiLeechSnapshot::default())),
            antileech_refresh_lock: tokio::sync::Mutex::new(()),
            antileech_refreshing: std::sync::atomic::AtomicUsize::new(0),
            auto_ban_inflight: std::sync::atomic::AtomicBool::new(false),
            events: tx,
            client: std::sync::RwLock::new(xfer_http::build_client()),
            client_sig: Mutex::new(None),
            task_clients: Mutex::new(HashMap::new()),
            direct_clients: Mutex::new(HashMap::new()),
            client_busy: tokio::sync::watch::channel(false).0,
            session_hash: std::sync::atomic::AtomicU64::new(0),
            session_save_lock: Mutex::new(()),
            shutdown_token: CancellationToken::new(),
        })
    }

    /// 注入命令行携带的初始全局选项（与 engine.changeOptions 同一存储；
    /// 会话恢复的设置随后会覆盖同名键）。
    /// 注入命令行运行时选项（split / bt-* / all-proxy 等）。
    ///
    /// **`user-agent` / `all-proxy` / `no-proxy` 必须顺带重建 HTTP 客户端**：
    /// 客户端在构造时是用默认值建的（`build_client()`，无代理 + 引擎默认 UA），
    /// 只把这三个键写进 `global_options` 而不重建，CLI 传进来的代理与 UA 就
    /// 只被存下来、从不生效 —— 表现为"配置里明明填了代理，下载却仍是直连"，
    /// 对按地区/机房 IP 做拦截的 CDN 直接返回 403。桌面端每次启动都走这条
    /// 路径注入配置，所以这不是边角情况。
    pub fn set_initial_options(self: &Arc<Self>, opts: &[(String, String)]) {
        let client_changed = {
            let mut inner = self.inner.lock().unwrap();
            let mut changed = false;
            for (k, v) in opts {
                if k == "user-agent" || k == "all-proxy" || k == "no-proxy" {
                    changed = true;
                }
                inner.global_options.insert(k.clone(), v.clone());
            }
            changed
        };
        if client_changed {
            self.rebuild_http_client();
        }
    }

    /// 按当前全局 `user-agent` / `all-proxy` / `no-proxy` 重建 HTTP 客户端。
    ///
    /// 唯一实现：CLI 注入（[`Self::set_initial_options`]）与运行期热更新
    /// （`changeGlobalOption`）都必须走这里，否则两条路各写一份，迟早分叉。
    /// 返回 `true` 表示**确实触发了一次重建**（在后台线程进行）；`false` 表示
    /// 目标值与当前生效的一致、已跳过。返回值只为可测性：应用端启动会连续
    /// 推送多次全局配置，跳过与否直接决定这几次调用是否各白等 1~2 秒。
    fn rebuild_http_client(self: &Arc<Self>) -> bool {
        let sig = {
            let g = self.inner.lock().unwrap().global_options.clone();
            (
                g.get("user-agent").cloned(),
                g.get("all-proxy").cloned(),
                g.get("no-proxy").cloned(),
            )
        };
        {
            let mut cur = self.client_sig.lock().unwrap();
            if *cur == Some(sig.clone()) {
                // 当前客户端就是按这组值建的：跳过。应用端启动时会连续推送
                // 多次全局配置，每次都带 user-agent，不去重就是每次白等 1~2 秒。
                return false;
            }
            // 先认领新签名，避免并发触发重复构建
            *cur = Some(sig.clone());
        }
        // **必须离开调用线程**：构建 reqwest 客户端会加载系统根证书
        // （`rustls-tls-native-roots`，macOS 上读钥匙串），实测 0.5~2.5 秒。
        // 此前它在启动路径上同步执行，把「引擎可响应 RPC」推到 4 秒上下，
        // 而应用侧的 RPC 超时是 5 秒——叠加几次配置推送就报
        // `JSONRPC call timeout: engine.getVersion`（界面里引擎版本显示
        // Unknown、任务列表拉不出来）。这里用独立线程而非 tokio::spawn：
        // 它是纯阻塞调用，丢进 runtime 只会换个地方堵。
        // 标记重建进行中：任务驱动会等它就绪再开跑（`send_replace`：此刻
        // 可能还没有接收者，普通 `send` 会失败且不更新值）
        self.client_busy.send_replace(true);
        let me = self.clone();
        std::thread::spawn(move || {
            // 无论构建是否成功都要清标志（`build_client_with` 失败会 panic，
            // guard 在 unwind 时同样会清），否则任务会永久等在门口
            let _ready = ClientBuildGuard(me.client_busy.clone());
            let (ua, proxy, no_proxy) = sig;
            let client =
                xfer_http::build_client_with(ua.as_deref(), proxy.as_deref(), no_proxy.as_deref());
            *me.client.write().unwrap() = client;
            tracing::info!(
                proxy = proxy.as_deref().unwrap_or("(直连)"),
                user_agent = ua.as_deref().unwrap_or("(引擎默认)"),
                "HTTP 客户端已按 user-agent / all-proxy / no-proxy 重建"
            );
        });
        true
    }

    /// 等 HTTP 客户端重建完成。任务驱动在开跑前调用。
    ///
    /// 引擎启动时 CLI 注入 `all-proxy` / `user-agent` 会触发一次后台重建
    /// （构建 reqwest 客户端要读系统证书库，实测 0.5~2.5s），而会话恢复的
    /// 任务在 `serve` 之后立刻开跑——不等就会拿到旧客户端直连，表现为
    /// "配了代理仍 403"。代价是首个任务最多多等一次构建的时间。
    async fn wait_client_ready(&self) {
        let mut rx = self.client_busy.subscribe();
        while *rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                // 发送端已销毁（管理器正在释放）：不再等待
                break;
            }
        }
    }

    /// 任务级 HTTP 客户端：任务级 `all-proxy` / `allProxy`（以及可选
    /// `no-proxy`、`user-agent`）覆盖全局配置。
    ///
    /// 全局配置只在 `rebuild_http_client` 里重建共享 `client`；reqwest 的代理
    /// 只能挂在客户端实例上，无法按请求切换，因此带任务级代理的任务需要单独
    /// 建客户端并按其签名缓存。没有任务级代理时直接复用全局 `client`。
    ///
    /// 构建客户端会读取系统根证书（macOS 钥匙串，可能耗时数百毫秒到数秒），
    /// 放到阻塞线程池执行，避免占住 tokio worker。
    async fn task_http_client(&self, task: &Task) -> reqwest::Client {
        let (proxy, no_proxy, ua_override) = {
            let t = task.options.lock().unwrap();
            let proxy = t
                .get("all-proxy")
                .or_else(|| t.get("allProxy"))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let no_proxy = t
                .get("no-proxy")
                .or_else(|| t.get("noProxy"))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let ua = t
                .get("user-agent")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            (proxy, no_proxy, ua)
        };
        let Some(proxy) = proxy else {
            return self.client.read().unwrap().clone();
        };
        let (global_ua, global_no_proxy) = {
            let g = self.inner.lock().unwrap().global_options.clone();
            (g.get("user-agent").cloned(), g.get("no-proxy").cloned())
        };
        let ua = ua_override.or(global_ua);
        let no_proxy = no_proxy.or(global_no_proxy);
        let key = format!(
            "{}\n{}\n{}",
            proxy,
            no_proxy.as_deref().unwrap_or(""),
            ua.as_deref().unwrap_or("")
        );
        if let Some(client) = self.task_clients.lock().unwrap().get(&key).cloned() {
            return client;
        }
        let ua_for_build = ua.clone();
        let proxy_for_build = proxy.clone();
        let no_proxy_for_build = no_proxy.clone();
        let built = tokio::task::spawn_blocking(move || {
            xfer_http::build_client_with(
                ua_for_build.as_deref(),
                Some(proxy_for_build.as_str()),
                no_proxy_for_build.as_deref(),
            )
        })
        .await;
        let client = match built {
            Ok(client) => client,
            Err(err) => {
                tracing::warn!(error = %err, "构建任务级代理 HTTP 客户端失败，回退全局客户端");
                return self.client.read().unwrap().clone();
            }
        };
        self.task_clients
            .lock()
            .unwrap()
            .insert(key, client.clone());
        tracing::info!(proxy = %proxy, "已按任务级 all-proxy 构建 HTTP 客户端");
        client
    }

    /// 任务实际生效的代理配置：任务级 `all-proxy`/`allProxy` 优先于全局。
    fn effective_proxy(&self, task: &Task) -> Option<String> {
        {
            let t = task.options.lock().unwrap();
            if let Some(proxy) = t
                .get("all-proxy")
                .or_else(|| t.get("allProxy"))
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                return Some(proxy);
            }
        }
        let g = self.inner.lock().unwrap();
        g.global_options
            .get("all-proxy")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    /// 任务生效的 user-agent（任务级覆盖全局）。
    fn task_user_agent(&self, task: &Task) -> Option<String> {
        {
            let t = task.options.lock().unwrap();
            if let Some(ua) = t
                .get("user-agent")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                return Some(ua);
            }
        }
        let g = self.inner.lock().unwrap();
        g.global_options
            .get("user-agent")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    /// 强制直连客户端（忽略 `all-proxy` 与环境变量代理），按 UA 缓存。
    async fn direct_http_client(&self, task: &Task) -> reqwest::Client {
        let ua = self.task_user_agent(task);
        let key = ua.clone().unwrap_or_default();
        if let Some(client) = self.direct_clients.lock().unwrap().get(&key).cloned() {
            return client;
        }
        let ua_for_build = ua.clone();
        let built = tokio::task::spawn_blocking(move || {
            xfer_http::build_direct_client_with(ua_for_build.as_deref())
        })
        .await;
        let client = match built {
            Ok(client) => client,
            Err(err) => {
                tracing::warn!(error = %err, "构建直连 HTTP 客户端任务异常，改为同步构建");
                xfer_http::build_direct_client_with(ua.as_deref())
            }
        };
        self.direct_clients
            .lock()
            .unwrap()
            .insert(key, client.clone());
        client
    }

    /// 为一条 URI 选择候选 HTTP 客户端（按「直连 → 代理」顺序探测）。
    ///
    /// - GitHub 原始地址 / 镜像地址：先探测强制直连客户端，直连可达就用直连；
    ///   直连不可达且用户配置了代理，再探测代理客户端；二者都不可达返回空列表，
    ///   由调用方继续尝试下一个 URI（通常是下一个镜像）。
    /// - 普通非 GitHub 地址：保持原有行为，直接使用任务配置的标准客户端，不做探测。
    async fn route_clients_for_uri(
        &self,
        task: &Task,
        uri: &str,
        headers: &xfer_http::RequestHeaders,
        cancel: &CancellationToken,
        mirrors: &[String],
    ) -> Result<Vec<(reqwest::Client, &'static str)>, TaskFailure> {
        let is_github_original = is_github_url(uri);
        let is_github_mirror = !is_github_original && is_github_mirror_url(uri, mirrors);
        if !is_github_original && !is_github_mirror {
            let client = self.task_http_client(task).await;
            return Ok(vec![(client, "default")]);
        }

        let has_proxy = self.effective_proxy(task).is_some();
        let direct_client = self.direct_http_client(task).await;

        // 代理探测与直连探测并发启动：直连可达时立即丢弃代理探测，保持直连
        // 最高优先级；直连不可达时代理结果大多已经返回，不用再串联等待。
        let proxy_probe = if has_proxy {
            let proxy_client = self.task_http_client(task).await;
            let pc = proxy_client.clone();
            let uri_owned = uri.to_string();
            let headers_owned = headers.clone();
            let cancel_owned = cancel.clone();
            Some((
                proxy_client,
                tokio::spawn(async move {
                    probe_route_client(
                        &pc,
                        &uri_owned,
                        &headers_owned,
                        &cancel_owned,
                        GITHUB_PROXY_PROBE_TIMEOUT,
                    )
                    .await
                }),
            ))
        } else {
            None
        };

        match probe_route_client(
            &direct_client,
            uri,
            headers,
            cancel,
            GITHUB_DIRECT_PROBE_TIMEOUT,
        )
        .await
        {
            Ok(true) => {
                let mut clients = vec![(direct_client, "direct")];
                if let Some((proxy_client, handle)) = proxy_probe {
                    handle.abort();
                    // 直连探测成功仍保留代理作为下载期兜底：若直连在真实下载
                    // 阶段失效（瞬态断流等），会先尝试代理再退到镜像。
                    clients.push((proxy_client, "proxy"));
                }
                tracing::info!(
                    gid = %task.gid,
                    uri = %uri,
                    route = "direct",
                    "GitHub 直连可达，优先直接连接"
                );
                return Ok(clients);
            }
            Err(()) => {
                if let Some((_, handle)) = proxy_probe {
                    handle.abort();
                }
                return Err(TaskFailure::Http(xfer_http::HttpError::Cancelled));
            }
            Ok(false) => {
                tracing::info!(
                    gid = %task.gid,
                    uri = %uri,
                    "GitHub 直连不可达或超时"
                );
            }
        }

        if let Some((proxy_client, handle)) = proxy_probe {
            match handle.await {
                Ok(Ok(true)) => {
                    tracing::info!(
                        gid = %task.gid,
                        uri = %uri,
                        route = "proxy",
                        "GitHub 直连不可达，但代理可直连，使用代理下载"
                    );
                    return Ok(vec![(proxy_client, "proxy")]);
                }
                Ok(Err(())) => {
                    return Err(TaskFailure::Http(xfer_http::HttpError::Cancelled));
                }
                Ok(Ok(false)) => {
                    tracing::warn!(
                        gid = %task.gid,
                        uri = %uri,
                        "GitHub 代理同样不可达"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        gid = %task.gid,
                        uri = %uri,
                        error = %err,
                        "GitHub 代理探测任务异常"
                    );
                }
            }
        }

        tracing::warn!(
            gid = %task.gid,
            uri = %uri,
            is_mirror = is_github_mirror,
            "GitHub 直连与代理均不可达，尝试镜像兜底"
        );
        Ok(Vec::new())
    }

    /// 启动调度器循环（须在 tokio runtime 内调用，幂等性由调用方保证）。
    /// M6：同时启动定期会话保存（30s 间隔）。
    pub fn spawn_scheduler(self: &Arc<Self>) {
        let sched = self.clone();
        tokio::spawn(async move { sched.scheduler_loop().await });
        // M6：定期会话保存（防崩溃丢数据）
        let saver = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                saver.save_session_now();
            }
        });
        // Tracker 订阅源自动更新：新增/启用订阅源时立即刷新（sub_kick），
        // 每小时做一次 TTL 检查（距上次成功更新 ≥24h 的订阅源刷新）。
        let sub_refresher = self.clone();
        tokio::spawn(async move {
            // interval 首个 tick 立即触发 = 启动时做一次 TTL 检查
            // （只刷新 24h 未更新的订阅源，不做无谓的全量拉取）。
            let mut hour = tokio::time::interval(Duration::from_secs(3600));
            hour.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    // 新增/启用订阅源：立即拉取（Notify 许可保证
                    // 刷新进行中到达的请求不丢失，唤醒后整体取走）
                    _ = sub_refresher.sub_kick.notified() => {
                        sub_refresher.drain_pending_and_refresh().await;
                    }
                    // 周期 TTL 检查（订阅源每日更新）
                    _ = hour.tick() => {
                        if sub_refresher.should_auto_refresh() {
                            let _ = sub_refresher.refresh_expired_subscriptions().await;
                        }
                    }
                }
            }
        });
        // 反吸血订阅：每小时做一次 TTL 检查（默认 24h），
        // 新增/启用来源或手动刷新走 antileech_kick 立即处理。
        let al_refresher = self.clone();
        tokio::spawn(async move {
            // interval 首个 tick 立即触发 = 启动时检查一次：旧会话里
            // last_updated = 0 的来源（从未成功拉过）会立刻尝试联网
            let mut hour = tokio::time::interval(Duration::from_secs(3600));
            hour.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = al_refresher.antileech_kick.notified() => {
                        let _ = al_refresher.refresh_expired_antileech().await;
                    }
                    _ = hour.tick() => {
                        let _ = al_refresher.refresh_expired_antileech().await;
                    }
                }
            }
        });
        // 实时反吸血巡检：15s 一轮（行为检测，不依赖任何订阅名单）
        let ban_scanner = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(15));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                // 同步扫描放进 blocking 线程池：它要拿锁、遍历位图，占住 async worker
                // 会把同一 runtime 上的 RPC 处理拖住（线上出现过 task.tell 超时）。
                let scanner = ban_scanner.clone();
                let _ = tokio::task::spawn_blocking(move || scanner.run_auto_ban_tick()).await;
            }
        });
    }

    /// 实时反吸血：每 15s 扫一遍活动 BT 引擎里的 peer，命中维度即封禁，
    /// 并把「原因」写进全局封禁名单（任务详情的节点表按它显示）。
    ///
    /// 与订阅名单无关：只看**这一轮观测到的行为**，阈值在 `xfer-bt` 里
    /// （宁可少封，封错一个种子就会直接掉速）。
    fn run_auto_ban_tick(&self) {
        // 防重入：上一轮还没扫完就不再开一轮（扫描里有锁与位图遍历）
        if self
            .auto_ban_inflight
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        struct ClearOnDrop<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for ClearOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = ClearOnDrop(&self.auto_ban_inflight);
        let dims = {
            let inner = self.inner.lock().unwrap();
            inner.auto_ban_dims
        };
        // 四个维度全不勾 = 不做行为拦截
        if !(dims.leech || dims.dead || dims.flood || dims.dial) {
            return;
        }
        let engines: Vec<Arc<TorrentEngine>> =
            self.bt_engines.lock().unwrap().values().cloned().collect();
        for engine in engines {
            for (ip, reason, until, client) in engine.auto_ban(dims) {
                // 过期时刻由引擎给出（含"屡犯翻倍"），这里照抄，避免两处时长口径漂移
                let mut inner = self.inner.lock().unwrap();
                inner.bt_bans.insert(
                    ip,
                    BtBanEntry {
                        expires: until,
                        manual: false,
                        reason: reason.as_str(),
                        client,
                    },
                );
            }
        }
    }

    /// 构造并启动调度器（须在 tokio runtime 内调用）。
    pub fn start(download_dir: PathBuf, max_concurrent: usize) -> Arc<Self> {
        let mgr = Self::new(download_dir, max_concurrent);
        mgr.rebuild_antileech_snapshot();
        mgr.spawn_scheduler();
        mgr
    }

    /// 构造并启动带会话持久化的调度器：加载历史任务与设置，
    /// 状态转移时自动写回 `session` 文件。
    ///
    /// - `dir`/`conc` 为 None 时采用会话文件中的设置（再退默认值）；
    ///   显式传入时覆盖会话设置。
    /// - 重启恢复：waiting/active 任务重新入队（磁盘已有部分自动续传），
    ///   paused 恢复暂停态，终态任务进历史列表。
    pub fn start_with_session(
        dir: Option<PathBuf>,
        conc: Option<usize>,
        session: PathBuf,
    ) -> Arc<Self> {
        let mut session_value = read_session_file(&session);
        // 应用没开时 AI 经 MCP 下的任务写在独立会话里；启动时并进来，
        // 否则界面上完全看不到它们（详见 [`import_mcp_tasks`]）。
        import_mcp_tasks(&mut session_value, &session);
        let v = session_value;
        let saved_dir = v
            .as_ref()
            .and_then(|v| v["settings"]["dir"].as_str())
            .map(PathBuf::from);
        let saved_conc = v
            .as_ref()
            .and_then(|v| v["settings"]["max-concurrent-downloads"].as_u64())
            .map(|n| n as usize);
        let cli_dir = dir.clone();
        let cli_conc = conc;
        let dir = dir.or(saved_dir).unwrap_or_else(|| PathBuf::from("."));
        let conc = conc.or(saved_conc).unwrap_or(3).max(1);
        let mgr = Self::new(dir, conc);
        {
            let mut inner = mgr.inner.lock().unwrap();
            inner.session = Some(session);
            // 恢复全局选项（split / max-connection-per-server 等）
            if let Some(opts) = v
                .as_ref()
                .and_then(|v| v["settings"]["options"].as_object())
            {
                for (k, val) in opts {
                    if let Some(s) = val.as_str() {
                        inner.global_options.insert(k.clone(), s.to_string());
                    }
                }
            }
            // options 中的并发/目录是用户在界面里保存的最新设置；顶层数字
            // 字段可能被上次启动的命令行参数（-j/-d，临时覆盖）改写。
            // 命令行未显式指定时以 options map 为准恢复。
            if cli_conc.is_none() {
                if let Some(n) = inner
                    .global_options
                    .get("max-concurrent-downloads")
                    .and_then(|s| s.parse::<usize>().ok())
                {
                    inner.max_concurrent = n.max(1);
                }
            }
            if cli_dir.is_none() {
                if let Some(d) = inner.global_options.get("dir") {
                    if !d.is_empty() {
                        inner.download_dir = normalize_dir(d);
                    }
                }
            }
        }
        // 恢复全局 BT tracker 列表
        if let Some(trackers) = v
            .as_ref()
            .and_then(|v| v["settings"]["btTrackers"].as_array())
        {
            let gt: Vec<String> = trackers
                .iter()
                .filter_map(|t| t.as_str().map(String::from))
                .collect();
            if !gt.is_empty() {
                mgr.inner.lock().unwrap().global_trackers = gt;
            }
        }
        // 恢复 BT 封禁名单（过滤已过期条目；expires 为 Unix 秒，0 = 永久）
        if let Some(bans) = v
            .as_ref()
            .and_then(|v| v["settings"]["btIpBans"].as_array())
        {
            let now_unix = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let mut restored: HashMap<IpAddr, BtBanEntry> = HashMap::new();
            for entry in bans {
                let Some(ip) = entry
                    .get("ip")
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse().ok())
                else {
                    continue;
                };
                let expires = match entry.get("expires").and_then(Value::as_u64).unwrap_or(0) {
                    0 => None,
                    secs if secs > now_unix => {
                        Some(Instant::now() + Duration::from_secs(secs - now_unix))
                    }
                    _ => continue, // 已过期：丢弃
                };
                // 旧会话文件无 manual 字段：缺省视为名单下发（非手动）
                let manual = entry
                    .get("manual")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                // 旧会话没有 reason 字段：手动记 manual，其余记 ban_list（历史名单）
                restored.insert(
                    ip,
                    BtBanEntry {
                        expires,
                        manual,
                        reason: if manual { "manual" } else { "ban_list" },
                        // 旧会话没有客户端字段：留空，界面显示 "-"
                        client: entry
                            .get("client")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    },
                );
            }
            if !restored.is_empty() {
                mgr.inner.lock().unwrap().bt_bans = restored;
            }
        }
        // 恢复 Tracker 订阅源
        if let Some(subs) = v
            .as_ref()
            .and_then(|v| v["settings"]["trackerSubscriptions"].as_array())
        {
            let parsed: Vec<TrackerSubscription> = subs
                .iter()
                .filter_map(|s| serde_json::from_value(s.clone()).ok())
                .collect();
            if !parsed.is_empty() {
                mgr.inner.lock().unwrap().tracker_subscriptions = parsed;
            }
        }
        // 恢复 tracker 来源标记（订阅同步语义的依据）。
        // 旧会话缺失此字段：现有 tracker 无来源 → 视同手动（永不
        // 被订阅同步移除）；各订阅源下次成功刷新时会重新认领。
        if let Some(sources) = v
            .as_ref()
            .and_then(|v| v["settings"]["trackerSources"].as_object())
        {
            let parsed: HashMap<String, HashSet<String>> = sources
                .iter()
                .filter_map(|(url, ids)| {
                    let set: HashSet<String> = ids
                        .as_array()?
                        .iter()
                        .filter_map(|id| id.as_str().map(String::from))
                        .collect();
                    Some((url.clone(), set))
                })
                .collect();
            if !parsed.is_empty() {
                mgr.inner.lock().unwrap().tracker_sources = parsed;
            }
        }
        // 恢复自动更新开关
        if let Some(auto) = v
            .as_ref()
            .and_then(|v| v["settings"]["autoUpdateTrackers"].as_bool())
        {
            mgr.inner.lock().unwrap().auto_update_trackers = auto;
        }
        // 恢复反吸血配置（总开关 / 周期 / 来源 / 规则 / 内置项已注入标记）
        {
            let mut inner = mgr.inner.lock().unwrap();
            if let Some(enabled) = v
                .as_ref()
                .and_then(|v| v["settings"]["antiLeechEnabled"].as_bool())
            {
                inner.anti_leech_enabled = enabled;
            }
            if let Some(secs) = v
                .as_ref()
                .and_then(|v| v["settings"]["antiLeechIntervalSec"].as_u64())
            {
                inner.anti_leech_interval_sec = secs.max(3600);
            }
            // 注意与 Tracker 订阅不同：**空数组也要接受**——用户可能是
            // 主动把内置源全删了，退回默认会把它们又变出来
            if let Some(list) = v
                .as_ref()
                .and_then(|v| v["settings"]["antiLeechSources"].as_array())
            {
                inner.anti_leech_sources = list
                    .iter()
                    .filter_map(|s| serde_json::from_value(s.clone()).ok())
                    .collect();
            }
            if let Some(list) = v
                .as_ref()
                .and_then(|v| v["settings"]["antiLeechRules"].as_array())
            {
                inner.anti_leech_rules = list
                    .iter()
                    .filter_map(|r| serde_json::from_value(r.clone()).ok())
                    .collect();
            }
            if v.as_ref()
                .and_then(|v| v["settings"]["antiLeechSeeded"].as_bool())
                == Some(true)
            {
                inner.anti_leech_seeded = true;
            }
            // 四个维度：旧会话没有该字段 → 保持默认（全开）
            if let Some(dims) = v
                .as_ref()
                .and_then(|v| v["settings"]["antiLeechDims"].as_object())
            {
                let mut cfg = inner.auto_ban_dims;
                for (key, on) in dims.iter() {
                    let Some(on) = on.as_bool() else { continue };
                    match key.as_str() {
                        "leech" => cfg.leech = on,
                        "dead" => cfg.dead = on,
                        "flood" => cfg.flood = on,
                        "dial" => cfg.dial = on,
                        _ => {}
                    }
                }
                inner.auto_ban_dims = cfg;
            }
        }
        // 用本地缓存构建快照：随后启动的 BT 任务无需联网即可带上名单
        mgr.rebuild_antileech_snapshot();
        if let Some(v) = v {
            mgr.restore_tasks(&v);
        }
        mgr.spawn_scheduler();
        mgr
    }

    /// 从会话 JSON 恢复任务（调用方保证已持有 session 配置）。
    fn restore_tasks(&self, v: &Value) {
        let mut inner = self.inner.lock().unwrap();
        let Some(tasks) = v["tasks"].as_array() else {
            return;
        };
        let mut restored = 0usize;
        for t in tasks {
            let Some(gid_s) = t["gid"].as_str() else {
                continue;
            };
            let uris: Vec<String> = t["uris"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|u| u.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            let gid = Gid::from(gid_s);
            let dir = t["dir"]
                .as_str()
                .map(normalize_dir)
                .unwrap_or_else(|| inner.download_dir.clone());
            let out = t["out"].as_str().map(String::from);
            let checksum = t["checksum"].as_str().and_then(parse_checksum_option);
            let task_opts: HashMap<String, String> = t["options"]
                .as_object()
                .map(|o| {
                    o.iter()
                        .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                        .collect()
                })
                .unwrap_or_default();

            // 尝试恢复 BT torrent 元数据（.torrent 文件任务存完整种子；
            // 磁力任务存 info 字典 raw_info → 用 parse_info_bytes 解析）
            let bt_meta = t["btTorrentB64"].as_str().and_then(|b64| {
                use base64::Engine;
                base64::engine::general_purpose::STANDARD
                    .decode(b64.trim())
                    .ok()
                    .and_then(|bytes| {
                        parse_torrent(&bytes)
                            .ok()
                            .or_else(|| xfer_bencode::parse_info_bytes(&bytes).ok())
                    })
                    .map(Arc::new)
            });

            let kind = detect_kind(&uris, &task_opts);
            let task = Arc::new(Task::new(
                gid.clone(),
                kind,
                uris,
                dir,
                out,
                checksum,
                task_opts,
            ));
            // 恢复任务优先度（新会话有显式 priority 字段；旧会话由 options 派生）
            if let Some(p) = t["priority"].as_u64() {
                task.set_priority(p);
            }
            // 恢复完成收尾状态（下载中后缀 + 安全检测结果）
            if let Some(sfx) = t["appliedDownloadSuffix"].as_str().filter(|s| !s.is_empty()) {
                *task.applied_download_suffix.lock().unwrap() = Some(sfx.to_string());
            }
            if t["securityScan"].is_object() {
                *task.security_scan.lock().unwrap() = Some(t["securityScan"].clone());
            }
            // 恢复 BT 相关字段
            {
                let bt_trackers: Vec<String> = t["btTrackers"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|u| u.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                if !bt_trackers.is_empty() {
                    *task.bt_trackers.lock().unwrap() = bt_trackers;
                }
                // 恢复 info_hash（hex 编码）
                if let Some(hex) = t["btInfoHash"].as_str() {
                    let mut ih = [0u8; 20];
                    if hex.len() == 40 {
                        for i in 0..20 {
                            ih[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap_or(0);
                        }
                        *task.bt_info_hash.lock().unwrap() = Some(ih);
                    }
                }
            }
            // 恢复 bt_meta（.torrent 文件任务的完整元数据）
            if let Some(meta) = bt_meta {
                *task.bt_meta.lock().unwrap() = Some(meta);
            }
            // 恢复磁力解析流程状态：等待文件选择 + 用户勾选
            if t["awaitingSelection"].as_bool().unwrap_or(false) {
                task.awaiting_selection.store(true, Ordering::SeqCst);
            }
            if let Some(arr) = t["selectedFiles"].as_array() {
                let sel: Vec<usize> = arr
                    .iter()
                    .filter_map(|v| v.as_u64().map(|n| n as usize))
                    .collect();
                if !sel.is_empty() {
                    *task.selected_files.lock().unwrap() = Some(sel);
                }
            }
            // 恢复 BT 分片位图（hex → bytes）
            if let Some(hex) = t["btBitfield"].as_str() {
                let bytes: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .filter_map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
                    .collect();
                if !bytes.is_empty() {
                    *task.bt_bitfield.lock().unwrap() = bytes;
                }
            }
            // 恢复 HTTP 分片跟踪：用保存的 numPieces/pieceLen 重建 PieceTrack，
            // 并根据已下载字节回填全满位图（终态任务已完成）。
            let http_np = t["httpNumPieces"].as_u64().unwrap_or(0);
            let http_pl = t["httpPieceLen"].as_u64().unwrap_or(0);
            if http_np > 0 && http_pl > 0 {
                let total = t["totalLength"].as_u64().unwrap_or(0);
                let completed = t["completedLength"].as_u64().unwrap_or(0);
                if total > 0 {
                    let pieces = xfer_http::PieceTrack::new(total, http_pl);
                    if completed >= total {
                        // 已完成任务：全满位图
                        pieces.add_range(0, total);
                    } else if completed > 0 {
                        pieces.add_range(0, completed);
                    }
                    *task.http_pieces.write().unwrap() = Some(pieces);
                }
            }
            {
                let mut sh = task.shared.lock().unwrap();
                sh.completed = t["completedLength"].as_u64().unwrap_or(0);
                sh.total_len = t["totalLength"].as_u64();
                sh.file_len = sh.total_len.unwrap_or(0);
                // 恢复累计已上传字节（暂停做种/重启后恢复上传与分享率）
                let uploaded_length = t["uploadedLength"].as_u64().unwrap_or(0);
                sh.uploaded = uploaded_length;
                task.uploaded_atomic
                    .store(uploaded_length, Ordering::Relaxed);
                // 恢复累计活跃时长（暂停任务重启后已用时不丢）
                sh.active_ms = t["elapsedMs"].as_u64().unwrap_or(0);
                sh.active_since = None;
                // 空字符串 = 会话保存时还没解析出路径（新增后立刻退出）；
                // 必须当 None，否则恢复后会把 "" 当目标路径直接写入失败。
                sh.path = t["path"]
                    .as_str()
                    .filter(|p| !p.is_empty())
                    .map(PathBuf::from);
                sh.filename = sh.path.as_ref().map(|p| {
                    p.to_string_lossy()
                        .rsplit(['/', '\\'])
                        .next()
                        .unwrap_or("")
                        .to_string()
                });
                sh.error_code = t["errorCode"].as_i64().unwrap_or(0);
                sh.error_message = t["errorMessage"].as_str().unwrap_or("").to_string();
                // 恢复完成/错误时间戳（仅终态任务有意义；重新入队时保持 0）
                task.finished_at
                    .store(t["finishedAt"].as_u64().unwrap_or(0), Ordering::Relaxed);
                // 恢复平均速度累计（active 阶段字节与时长）
                task.avg_active_ms
                    .store(t["avgActiveMs"].as_u64().unwrap_or(0), Ordering::Relaxed);
                task.avg_bytes
                    .store(t["avgBytes"].as_u64().unwrap_or(0), Ordering::Relaxed);
                // 恢复"直播录制"身份与已录时长：暂停/完成的录制任务在重启后
                // 仍保持录制任务的卡片形态（不回落成普通任务）
                task.live
                    .store(t["isLive"].as_bool().unwrap_or(false), Ordering::Relaxed);
                task.live_recorded_ms
                    .store(t["liveRecordedMs"].as_u64().unwrap_or(0), Ordering::Relaxed);
                match t["status"].as_str().unwrap_or("waiting") {
                    "complete" => sh.status = Status::Complete,
                    "error" => sh.status = Status::Error,
                    "removed" => sh.status = Status::Removed,
                    // paused / waiting / active（旧版会话把下载中任务存为
                    // waiting）→ 一律恢复为暂停：重启后不自动开始下载
                    _ => sh.status = Status::Paused,
                }
            }
            // 恢复后的任务只会是暂停态或终态：暂停保持原样（不自动开始，
            // 由用户手动恢复），终态进入已停止列表
            if task.status().is_terminal() {
                inner.stopped_order.push(gid.clone());
            }
            inner.tasks.insert(gid, task);
            restored += 1;
        }
        inner.stopped_total = inner
            .stopped_total
            .max(v["stoppedTotal"].as_u64().unwrap_or(0))
            .max(inner.stopped_order.len() as u64);
        while inner.stopped_order.len() > MAX_RESULTS {
            let old = inner.stopped_order.remove(0);
            inner.tasks.remove(&old);
        }
        tracing::info!(count = restored, "会话任务恢复完成");
        drop(inner);
        self.kick();
    }

    /// 序列化当前会话（设置 + 全量任务快照）。
    fn session_json(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        let mut all: Vec<Arc<Task>> = inner.tasks.values().cloned().collect();
        all.sort_by_key(|t| t.created_at);
        let tasks: Vec<Value> = all
            .iter()
            .map(|t| {
                let s = snapshot(t);
                // active/seeding 序列化为 waiting：重启后重新入队（断点续传）
                let status = match t.status() {
                    Status::Active | Status::Seeding => "waiting",
                    st => st.as_str(),
                };
                let mut opts = serde_json::Map::new();
                for (k, v) in t.options.lock().unwrap().iter() {
                    opts.insert(k.clone(), Value::String(v.clone()));
                }
                // 分片位图快照：BT 来自 bt_bitfield；HTTP 来自 http_pieces。
                // 重启恢复后用于 UI 分片展示（已完成任务不再有写线程维护位图）。
                let bt_bf_hex: String = {
                    let bytes = t.bt_bitfield.lock().unwrap().clone();
                    bytes.iter().map(|b| format!("{b:02x}")).collect()
                };
                let (http_num_pieces, http_piece_len) =
                    t.http_pieces.read().unwrap().as_ref()
                        .map(|p| (p.num_pieces() as u64, p.piece_len()))
                        .unwrap_or((0, 0));
                json!({
                    "gid": s.gid,
                    "uris": t.uris.lock().unwrap().clone(),
                    "dir": s.dir,
                    "out": t.out,
                    "checksum": t.checksum.as_ref().map(|(a, e)| format!("{a:?}={e}").to_lowercase()),
                    "options": Value::Object(opts),
                    "status": status,
                    "completedLength": s.completed,
                    "totalLength": s.total_len.unwrap_or(0),
                    // 累计已上传字节：暂停做种/重启续传后恢复，分享率不从零重算
                    "uploadedLength": s.uploaded,
                    "elapsedMs": s.elapsed_ms,
                    "finishedAt": s.finished_at,
                    // 平均速度累计（active 阶段字节与时长），重启续传后均值不漂移
                    "avgActiveMs": t.avg_active_ms.load(Ordering::Relaxed),
                    "avgBytes": t.avg_bytes.load(Ordering::Relaxed),
                    "path": s.path,
                    "errorCode": s.error_code,
                    "errorMessage": s.error_message,
                    "btTrackers": t.bt_trackers.lock().unwrap().clone(),
                    "btInfoHash": t.bt_info_hash.lock().unwrap().map(|h| h.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                    "btTorrentB64": t.bt_meta.lock().unwrap().as_ref().and_then(|m| {
                        // 保存原始 bencode（.torrent 用 raw_bencode；磁力元
                        // 数据只有 info 字典 → 存 raw_info，恢复时按 info 解析）
                        let bytes = m.raw_bencode.as_ref().or(m.raw_info.as_ref())?;
                        use base64::Engine;
                        Some(base64::engine::general_purpose::STANDARD.encode(bytes))
                    }),
                    "awaitingSelection": t.awaiting_selection.load(Ordering::SeqCst),
                    "selectedFiles": t.selected_files.lock().unwrap().clone(),
                    "priority": t.priority(),
                    // 分片位图持久化：重启后 UI 分片展示不复丢失
                    "btBitfield": bt_bf_hex,
                    "httpNumPieces": http_num_pieces,
                    "httpPieceLen": http_piece_len,
                    // 完成收尾现场：下载中后缀（重启续传完成后据此剥离）与
                    // 安全检测结果（已完成任务重启后仍可显示检测标签）
                    "appliedDownloadSuffix": t.applied_download_suffix.lock().unwrap().clone(),
                    "securityScan": t.security_scan.lock().unwrap().clone().unwrap_or(Value::Null),
                    // 直播录制身份与已录时长：重启后卡片仍按"录制任务"呈现
                    // （保留录制图标 + 状态 + 已录制 横杠行；完成/暂停的录制
                    // 不会因为重启就回落到普通任务的形态）
                    "isLive": t.live.load(Ordering::Relaxed),
                    "liveRecordedMs": t.live_recorded_ms.load(Ordering::Relaxed),
                })
            })
            .collect();
        let mut global_opts = serde_json::Map::new();
        for (k, v) in &inner.global_options {
            global_opts.insert(k.clone(), Value::String(v.clone()));
        }
        // BT 封禁名单：过滤已过期条目，expires 为 Unix 秒（0 = 永久）
        let now = Instant::now();
        let bt_ip_bans: Vec<Value> = inner
            .bt_bans
            .iter()
            .filter(|(_, e)| e.is_active(now))
            .map(|(ip, e)| {
                json!({
                    "ip": ip.to_string(),
                    "expires": e.expires.map(|t| {
                        t.duration_since(Instant::now()).as_secs()
                            + std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0)
                    }).unwrap_or(0),
                    "manual": e.manual,
                })
            })
            .collect();
        json!({
            "version": 1,
            "settings": {
                "max-concurrent-downloads": inner.max_concurrent,
                "dir": inner.download_dir.to_string_lossy(),
                "options": Value::Object(global_opts),
                "btTrackers": inner.global_trackers.clone(),
                "trackerSubscriptions": inner.tracker_subscriptions.clone(),
                "trackerSources": inner.tracker_sources.clone(),
                "autoUpdateTrackers": inner.auto_update_trackers,
                "btIpBans": bt_ip_bans,
                "antiLeechEnabled": inner.anti_leech_enabled,
                "antiLeechIntervalSec": inner.anti_leech_interval_sec,
                "antiLeechSources": inner.anti_leech_sources.clone(),
                "antiLeechRules": inner.anti_leech_rules.clone(),
                // 实时检测的四个维度（旧会话缺失时按默认全开）
                "antiLeechDims": inner.auto_ban_dims,
                // 内置项是否已注入：用户删光后重启不再补回
                "antiLeechSeeded": inner.anti_leech_seeded,
            },
            "stoppedTotal": inner.stopped_total,
            "tasks": tasks,
        })
    }

    /// 立即保存会话（未开启持久化时为空操作）。
    ///
    /// 内容与上次落盘一致时跳过写盘：定期保存每 30s 触发一次，而分片位图
    /// 会让会话文件达到数百 KB，空闲（暂停/做种/无变化）时反复重写纯属
    /// 无谓磁盘 IO 与 SSD 写入量。
    ///
    /// **全程持 [`TaskManager::session_save_lock`]**：写盘是"写固定名的临时文件 +
    /// rename"，多路后台保存并发时会互相截断/抢 rename，落盘成半截 JSON（下一次
    /// 启动整份会话都读不出来）。锁在函数入口就取，连"读哈希再决定要不要写"
    /// 也在锁内 —— 否则两个线程可以同时通过检查、同时开写。
    fn save_session_now(&self) {
        let _save = self.session_save_lock.lock().unwrap();
        let path = self.inner.lock().unwrap().session.clone();
        let Some(path) = path else { return };
        let v = self.session_json();
        let text = match serde_json::to_string_pretty(&v) {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "会话序列化失败");
                return;
            }
        };
        let hash = {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            text.hash(&mut h);
            h.finish()
        };
        if self.session_hash.load(std::sync::atomic::Ordering::Relaxed) == hash {
            tracing::trace!(path = %path.display(), "会话内容未变化，跳过写入");
            return;
        }
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("json.tmp");
        match std::fs::write(&tmp, text)
            .map_err(|e| e.to_string())
            .and_then(|_| std::fs::rename(&tmp, &path).map_err(|e| e.to_string()))
        {
            Ok(()) => {
                // 写成功后才记账：写失败（磁盘满/权限）不能被当成已落盘，
                // 否则内容不变的后续保存会一直跳过，文件永远是旧的
                self.session_hash
                    .store(hash, std::sync::atomic::Ordering::Relaxed);
                tracing::debug!(path = %path.display(), "会话已保存");
            }
            Err(e) => tracing::warn!(path = %path.display(), error = %e, "会话保存失败"),
        }
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown_token.clone()
    }

    fn emit(&self, event: &str, gid: &Gid) {
        tracing::debug!(event, gid = %gid, "任务事件");
        let _ = self.events.send((event.to_string(), gid.0.clone()));
    }

    fn kick(&self) {
        self.kick.notify_one();
    }

    // ------------------------------------------------------------------
    // 调度
    // ------------------------------------------------------------------

    async fn scheduler_loop(self: Arc<Self>) {
        loop {
            self.kick.notified().await;
            self.fill_slots();
        }
    }

    /// 按空闲并发槽把等待队列头部任务拉起。
    fn fill_slots(self: &Arc<Self>) {
        let mut started: Vec<Arc<Task>> = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            while inner.active.len() < inner.max_concurrent {
                // 做种中的任务不占下载并发槽（豁免：已完成的 BT 任务在做种阶段
                // 不阻塞新下载任务启动）
                let downloading = inner
                    .active
                    .iter()
                    .filter_map(|g| inner.tasks.get(g))
                    .filter(|t| t.status() != Status::Seeding)
                    .count();
                if downloading >= inner.max_concurrent {
                    break;
                }
                // 等待队列按任务优先度挑选（高优先度先启动；同优先度保持入队顺序）。
                // `task-priority-enabled=false` 时退化为队首 FIFO。
                let priority_on = inner
                    .global_options
                    .get("task-priority-enabled")
                    .map(|v| {
                        !matches!(
                            v.trim().to_ascii_lowercase().as_str(),
                            "false" | "0" | "no" | "off"
                        )
                    })
                    .unwrap_or(true);
                let mut chosen: Option<(usize, Arc<Task>)> = None;
                let mut best_priority: u64 = 0;
                for (idx, gid) in inner.queue.iter().enumerate() {
                    let Some(task) = inner.tasks.get(gid).cloned() else {
                        continue;
                    };
                    if task.status() != Status::Waiting {
                        // 状态已被 pause/remove 转移，忽略残留队列项
                        continue;
                    }
                    let p = if priority_on { task.priority() } else { 0 };
                    if chosen.is_none() || p > best_priority {
                        best_priority = p;
                        chosen = Some((idx, task));
                        if !priority_on || best_priority >= MAX_TASK_PRIORITY {
                            break;
                        }
                    }
                }
                let Some((idx, task)) = chosen else {
                    break;
                };
                let Some(gid) = inner.queue.remove(idx) else {
                    break;
                };
                inner.active.insert(gid);
                task.set_status(Status::Active);
                started.push(task);
            }
        }
        for task in started {
            tracing::info!(gid = %task.gid, "任务开始");
            self.emit("start", &task.gid);
            let mgr = self.clone();
            tokio::spawn(async move { mgr.run_task(task).await });
        }
    }

    // ------------------------------------------------------------------
    // 下载工作者
    // ------------------------------------------------------------------

    async fn run_task(self: Arc<Self>, task: Arc<Task>) {
        let cancel = task.cancel.read().unwrap().clone();
        let ticker = tokio::spawn(speed_ticker(task.clone(), self.events.clone()));
        // M6：panic 隔离 — 任务级 panic 不应崩垮整个引擎
        // 种类优先按任务上的显式字段判定；BT 元信息作为兜底，保证旧会话
        // 恢复出来的任务（未记录种类）仍走同一条驱动。
        let kind = task.kind;
        let is_bt = matches!(kind, TaskKind::Bt)
            || task.bt_meta.lock().unwrap().is_some()
            || task.bt_info_hash.lock().unwrap().is_some();
        let failure = if is_bt {
            match std::panic::AssertUnwindSafe(drive_bt_download(&self, &task, &cancel))
                .catch_unwind()
                .await
            {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(e)) => Err(e),
                Err(panic) => Err(TaskFailure::Bt(format!(
                    "任务 panic: {}",
                    panic_downcast(panic)
                ))),
            }
        } else if matches!(kind, TaskKind::Playlist) {
            match std::panic::AssertUnwindSafe(drive_playlist(&self, &task, &cancel))
                .catch_unwind()
                .await
            {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(e)) => Err(e),
                Err(panic) => Err(TaskFailure::Http(xfer_http::HttpError::Protocol(format!(
                    "任务 panic: {}",
                    panic_downcast(panic)
                )))),
            }
        } else if matches!(kind, TaskKind::Sftp) {
            match std::panic::AssertUnwindSafe(drive_sftp(&self, &task, &cancel))
                .catch_unwind()
                .await
            {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(e)) => Err(e),
                Err(panic) => Err(TaskFailure::Sftp(xfer_sftp::SftpError::Protocol(format!(
                    "任务 panic: {}",
                    panic_downcast(panic)
                )))),
            }
        } else {
            match std::panic::AssertUnwindSafe(drive_download(&self, &task, &cancel))
                .catch_unwind()
                .await
            {
                Ok(Ok(r)) => Ok(r),
                Ok(Err(e)) => Err(e),
                Err(panic) => Err(TaskFailure::Bt(format!(
                    "任务 panic: {}",
                    panic_downcast(panic)
                ))),
            }
        };
        ticker.abort();

        // 引擎端完成收尾（下载中后缀剥离 / 自动分类 / 修改时间为完成时刻 /
        // 自动安全检测）：在状态转 Complete、发出完成事件之前落定，
        // 前端拿到的 task.files/path 即最终产物路径。
        let finalize_now = match &failure {
            Ok(()) => true,
            Err(f) if f.is_cancelled() => {
                matches!(*task.intent.lock().unwrap(), Intent::StopSeeding)
            }
            _ => false,
        };
        if finalize_now {
            self.finalize_completed_task(&task).await;
        }

        let (event, terminal) = {
            let mut sh = task.shared.lock().unwrap();
            sh.download_speed = 0;
            sh.upload_speed = 0;
            sh.connections = 0;
            // 清零原子计数器：避免终态后 snapshot/stat_raw 仍读到旧值
            task.speed_atomic.store(0, Ordering::Relaxed);
            task.upload_speed_atomic.store(0, Ordering::Relaxed);
            task.connections_atomic.store(0, Ordering::Relaxed);
            // 离开 active：冻结活跃计时（paused 冻结，终态定格）
            if let Some(since) = sh.active_since.take() {
                sh.active_ms += since.elapsed().as_millis() as u64;
            }
            match failure {
                Ok(()) => {
                    sh.status = Status::Complete;
                    sh.error_code = 0;
                    task.finished_at.store(now_millis(), Ordering::Relaxed);
                    ("complete", true)
                }
                Err(f) if f.is_cancelled() => {
                    let intent = *task.intent.lock().unwrap();
                    match intent {
                        Intent::Pause => {
                            sh.status = Status::Paused;
                            ("pause", false)
                        }
                        Intent::Restart => {
                            // 磁力单文件自动续下：无需用户选择，转回
                            // Waiting 重新入队（下方统一处理入队），
                            // 下次启动 selected_files=None 即全量下载
                            sh.status = Status::Waiting;
                            ("pause", false)
                        }
                        Intent::StopSeeding => {
                            // 做种中用户手动停止 → 任务转完成
                            sh.status = Status::Complete;
                            sh.error_code = 0;
                            task.finished_at.store(now_millis(), Ordering::Relaxed);
                            ("complete", true)
                        }
                        _ => {
                            sh.status = Status::Removed;
                            ("stop", true)
                        }
                    }
                }
                Err(f) => {
                    sh.status = Status::Error;
                    sh.error_code = f.error_code();
                    sh.error_message = f.to_string();
                    task.finished_at.store(now_millis(), Ordering::Relaxed);
                    tracing::warn!(gid = %task.gid, code = sh.error_code, "任务失败: {f}");
                    ("error", true)
                }
            }
        };
        self.emit(event, &task.gid);

        // active 移除路径：worker 已完全退出，安全执行删除收尾
        if task.status() == Status::Removed {
            if task.delete_files.load(Ordering::SeqCst) {
                delete_task_files(&task);
            } else {
                delete_task_ctrl(&task);
            }
        }

        {
            let mut inner = self.inner.lock().unwrap();
            inner.active.remove(&task.gid);
            if task.status() == Status::Removed {
                // 移除任务：彻底从 tasks 和 stopped_order 中删除，不留历史
                inner.tasks.remove(&task.gid);
                inner.stopped_order.retain(|g| g != &task.gid);
                if let Some(p) = task.shared.lock().unwrap().path.clone() {
                    inner.claims.remove(&p);
                }
            } else if task.status() == Status::Waiting {
                // Intent::Restart（磁力单文件自动续下）：确认意图未被
                // 并发的用户暂停覆盖后，替换取消令牌并重新入队
                let restart = matches!(*task.intent.lock().unwrap(), Intent::Restart);
                if restart {
                    *task.intent.lock().unwrap() = Intent::None;
                    *task.cancel.write().unwrap() = CancellationToken::new();
                    inner.queue.push_back(task.gid.clone());
                } else {
                    // 意图被并发用户暂停覆盖：按暂停收尾，避免遗留
                    // 不在队列中的游离 Waiting 任务
                    task.set_status(Status::Paused);
                }
            } else if terminal {
                inner.stopped_order.push(task.gid.clone());
                inner.stopped_total += 1;
                if let Some(p) = task.shared.lock().unwrap().path.clone() {
                    inner.claims.remove(&p);
                }
                // 上限淘汰最旧的停止结果
                while inner.stopped_order.len() > MAX_RESULTS {
                    let old = inner.stopped_order.remove(0);
                    inner.tasks.remove(&old);
                }
            }
        }
        self.kick();
        // 暂停也要立刻落盘：原先只在终态保存，暂停进度要等 30s 周期或
        // 客户端主动 saveSession；这期间进程退出会把"已下 8MiB"回退成
        // 会话里的旧值（重启后 UI 归零，虽然控制文件还能续传）。
        if terminal || task.status() == Status::Paused {
            self.save_session_now();
        }
    }

    // ------------------------------------------------------------------
    // 任务生命周期
    // ------------------------------------------------------------------

    pub fn add_uri(
        &self,
        uris: Vec<String>,
        options: &Value,
        position: Option<i64>,
    ) -> Result<Gid, String> {
        if uris.is_empty() {
            return Err("uris 为空".into());
        }
        // 磁力链接：整批按首个 magnet 转磁力任务
        if let Some(m) = uris.iter().find(|u| u.trim().starts_with("magnet:")) {
            return self.add_magnet(m, options, position);
        }
        // GitHub 镜像：引擎侧展开为「原始地址 + 镜像兜底」多源任务，运行时
        // 再按直连 → 代理 → 镜像选择实际路径；镜像启用时仍补齐多源并发默认值
        // （等价旧应用端在添加前的改写）。
        let (uris, mirror_expanded) = self.expand_github_mirror_uris(uris);
        let opts = options.as_object().cloned().unwrap_or_default();
        let dir = match opts.get("dir").and_then(Value::as_str) {
            Some(d) => normalize_dir(d),
            None => self.inner.lock().unwrap().download_dir.clone(),
        };
        let out = opts
            .get("out")
            .and_then(Value::as_str)
            .map(|s| s.to_string());
        let checksum = opts
            .get("checksum")
            .and_then(Value::as_str)
            .and_then(parse_checksum_option);
        // 任务级选项（split / min-split-size 等，下载时与全局合并）
        let mut task_opts = collect_task_options(&opts);
        if mirror_expanded {
            apply_github_mirror_defaults(&mut task_opts, self.global_max_connection_per_server());
        }
        // 任务种类：`.m3u8` / `.m3u` 走 HLS 播放列表驱动（可用 hls=false
        // 强制按普通 HTTP 下载），其余一律普通 HTTP。
        let kind = detect_kind(&uris, &task_opts);

        let gid = Gid::generate();
        let task = Arc::new(Task::new(
            gid.clone(),
            kind,
            uris,
            dir,
            out,
            checksum,
            task_opts,
        ));
        {
            let mut inner = self.inner.lock().unwrap();
            inner.tasks.insert(gid.clone(), task);
            match position {
                Some(pos) if pos >= 0 => {
                    let pos = (pos as usize).min(inner.queue.len());
                    inner.queue.insert(pos, gid.clone());
                }
                _ => inner.queue.push_back(gid.clone()),
            }
        }
        tracing::info!(gid = %gid, kind = kind.as_str(), "新增任务");
        self.kick();
        self.save_session_now();
        Ok(gid)
    }

    /// 新增 BT 任务：`torrent_b64` 为 .torrent 文件的 base64。
    pub fn add_torrent(
        &self,
        torrent_b64: &str,
        options: &Value,
        position: Option<i64>,
    ) -> Result<Gid, String> {
        use base64::Engine;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(torrent_b64.trim())
            .map_err(|e| format!("torrent base64 解码失败: {e}"))?;
        let meta = parse_torrent(&bytes).map_err(|e| format!("torrent 解析失败: {e}"))?;
        let opts = options.as_object().cloned().unwrap_or_default();
        let dir = match opts.get("dir").and_then(Value::as_str) {
            Some(d) if !d.trim().is_empty() => normalize_dir(d),
            _ => self.inner.lock().unwrap().download_dir.clone(),
        };
        // 新建任务弹窗刚做完的已有数据校验：消费缓存里的片位图，交给引擎
        // 首次启动直接继承，避免添加后再整盘 SHA-1 校验一遍。
        let preview_key = format!("{}|{}", dir.display(), hex::encode(meta.info_hash));
        let preverified_bitfield = {
            let mut jobs = self.preview_jobs.lock().unwrap();
            let bitfield = match jobs.get(&preview_key) {
                Some(job) if job.updated.elapsed() < Duration::from_secs(300) => match &job.state {
                    PreviewJobState::Done(done) => Some(done.verified_bitfield.clone()),
                    _ => None,
                },
                _ => None,
            };
            if bitfield.is_some() {
                jobs.remove(&preview_key);
            }
            bitfield
        };
        let gid = Gid::generate();
        let task = Arc::new(Task::new_torrent(
            gid.clone(),
            dir,
            Arc::new(meta),
            collect_task_options(&opts),
        ));
        if let Some(bitfield) = preverified_bitfield {
            *task.bt_preverified_bitfield.lock().unwrap() = Some(bitfield);
        }
        // 种子文件流程：元数据随添加即刻可得，置位后由 1Hz ticker
        // 自动暂停等 UI 勾选要下载的文件（与磁力流程同一状态机）。
        if opts
            .get("bt-file-selection")
            .and_then(Value::as_str)
            .map(|v| v == "true")
            .unwrap_or(false)
        {
            task.awaiting_selection.store(true, Ordering::SeqCst);
        }
        // select-file：新增时预选文件（aria2 语义，1 起算的逗号分隔序号；
        // 空 = 全选即默认，无需处理）。无效/越界取值降级为告警，不中断添加。
        if let Some(v) = opts.get("select-file").or_else(|| opts.get("selectFile")) {
            let raw = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            let indices: Vec<usize> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .filter_map(|s| s.parse::<usize>().ok())
                .filter(|n| *n >= 1)
                .map(|n| n - 1)
                .collect();
            if !indices.is_empty() {
                let count = task
                    .bt_meta
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|m| m.info.files.len())
                    .unwrap_or(0);
                let mut sel: Vec<usize> = indices.into_iter().filter(|i| *i < count).collect();
                if sel.is_empty() {
                    tracing::warn!(%raw, "select-file 全部越界，按全选处理");
                } else {
                    sel.sort_unstable();
                    sel.dedup();
                    *task.selected_files.lock().unwrap() = Some(sel);
                }
            }
        }
        {
            let mut inner = self.inner.lock().unwrap();
            inner.tasks.insert(gid.clone(), task);
            match position {
                Some(pos) if pos >= 0 => {
                    let pos = (pos as usize).min(inner.queue.len());
                    inner.queue.insert(pos, gid.clone());
                }
                _ => inner.queue.push_back(gid.clone()),
            }
        }
        tracing::info!(gid = %gid, "新增 BT 任务");
        self.kick();
        self.save_session_now();
        Ok(gid)
    }

    /// 新增磁力链接任务（BEP 9）：只有 info_hash，元数据经 ut_metadata 从 peer 获取。
    pub fn add_magnet(
        &self,
        magnet: &str,
        options: &Value,
        position: Option<i64>,
    ) -> Result<Gid, String> {
        let m = parse_magnet(magnet.trim()).map_err(|e| format!("磁力链接解析失败: {e}"))?;
        let opts = options.as_object().cloned().unwrap_or_default();
        let dir = match opts.get("dir").and_then(Value::as_str) {
            Some(d) => normalize_dir(d),
            None => self.inner.lock().unwrap().download_dir.clone(),
        };
        let gid = Gid::generate();
        let task = Arc::new(Task::new_magnet(
            gid.clone(),
            dir,
            m.info_hash,
            m.trackers,
            m.display_name,
            collect_task_options(&opts),
        ));
        // TUI 磁力流程：解析出文件列表后暂停，等用户勾选要下载的文件
        if opts
            .get("bt-file-selection")
            .and_then(Value::as_str)
            .map(|v| v == "true")
            .unwrap_or(false)
        {
            task.awaiting_selection.store(true, Ordering::SeqCst);
        }
        {
            let mut inner = self.inner.lock().unwrap();
            inner.tasks.insert(gid.clone(), task);
            match position {
                Some(pos) if pos >= 0 => {
                    let pos = (pos as usize).min(inner.queue.len());
                    inner.queue.insert(pos, gid.clone());
                }
                _ => inner.queue.push_back(gid.clone()),
            }
        }
        tracing::info!(gid = %gid, "新增磁力任务");
        self.kick();
        self.save_session_now();
        Ok(gid)
    }

    /// 暂停所有还会继续跑的任务（独立 MCP 引擎"让位"给应用时用）。
    ///
    /// 返回实际发出暂停的数量。`Active/Seeding` 先置意图再取消，工作者随后落到
    /// Paused；`Waiting` 直接从队列摘掉。调用方负责紧接着 `save_session()`
    /// （会话里 active 本来就序列化成 waiting，恢复时同样变暂停，不会丢状态）。
    pub fn pause_all(&self) -> usize {
        let gids: Vec<Gid> = {
            let inner = self.inner.lock().unwrap();
            inner
                .tasks
                .iter()
                .filter(|(_, task)| {
                    matches!(
                        task.status(),
                        Status::Waiting | Status::Active | Status::Seeding
                    )
                })
                .map(|(gid, _)| gid.clone())
                .collect()
        };
        let mut paused = 0;
        for gid in gids {
            if self.pause(&gid).is_ok() {
                paused += 1;
            }
        }
        paused
    }

    pub fn pause(&self, gid: &Gid) -> Result<(), String> {
        let task = self.task_of(gid)?;
        match task.status() {
            Status::Waiting => {
                self.inner.lock().unwrap().queue.retain(|g| g != gid);
                task.set_status(Status::Paused);
                self.emit("pause", gid);
                self.kick();
                self.save_session_now();
                Ok(())
            }
            Status::Active | Status::Seeding => {
                // 先设意图再取消：工作者据此转入 Paused
                *task.intent.lock().unwrap() = Intent::Pause;
                task.cancel.read().unwrap().cancel();
                Ok(())
            }
            Status::Paused => Err("任务已暂停".into()),
            _ => Err("任务已结束，无法暂停".into()),
        }
    }

    pub fn unpause(&self, gid: &Gid) -> Result<(), String> {
        let task = self.task_of(gid)?;
        // `Error` 也允许就地重跑 —— 这正是"重新下载"该有的语义。
        //
        // 任务的 `shared.path`、控制文件（`.aria2`）与乱序落盘的段目录
        // （`<产物>.hlseg/`）都还在，重跑会**从断点续传**而不是从零。
        //
        // 旧实现只认 `Paused`，于是界面上的"重新下载"只能退化成
        // 「删掉这条记录 + 用原地址新建一条任务」—— 而删除记录会连带清掉控制文件
        // （`delete_task_ctrl`），新任务既找不到续传现场、又因为目标文件已存在而
        // 改名成 `xxx.1.ts`，用户看到的就是"一出错，重新下载必定从零开始"。
        let status = task.status();
        // `Active` 也放进来：见下面"驱动还在跑"的特判（磁力 select-file 后
        // 应用紧接着 resume 的竞态）。真正的"不接受"仍是其他终态。
        if !matches!(status, Status::Paused | Status::Error | Status::Active) {
            return Err("任务未处于暂停或失败状态".into());
        }
        // 失败态重跑：清掉上一次的错误信息，否则界面上"下载中"还挂着旧错误。
        // 同时把它从"已停止结果"里摘掉 —— 终态任务本来就登记在那儿，重跑了还留着
        // 会变成重复条目（列表里同一条出现两次、numStopped 也算两遍）。
        if status == Status::Error {
            {
                let mut sh = task.shared.lock().unwrap();
                sh.error_code = 0;
                sh.error_message.clear();
            }
            task.finished_at.store(0, Ordering::Relaxed);
            self.inner
                .lock()
                .unwrap()
                .stopped_order
                .retain(|g| g != gid);
        }
        // 磁力解析流程：等待文件选择的任务必须先勾选文件
        // （元数据在重启后丢失时例外——恢复下载会重新解析并再次暂停）
        if task.awaiting_selection.load(Ordering::SeqCst)
            && task.selected_files.lock().unwrap().is_none()
            && task.bt_meta.lock().unwrap().is_some()
        {
            return Err("请先选择要下载的文件".into());
        }
        // 驱动**还在跑**（典型场景：磁力刚下发 select-file，select_files 里的
        // cancel 尚未收尾，应用紧接着就调了 resume）：
        //   · 直接入队 → 同一任务既在 active 又在 queue，会被调度两次；
        //   · 返回错误 → 前端把"选择文件"整体判成失败，任务永远停在暂停，
        //     表现就是"选完文件一直没有速度"（qB 是热切换，没有这段窗口）。
        // 置 Restart：本轮收尾会把任务转成 Waiting 并带上**新的**
        // selected_files 重新入队（见 run_task 的 Intent::Restart 分支），
        // 不用等应用重试，也不会重复入队。
        if status == Status::Active {
            *task.intent.lock().unwrap() = Intent::Restart;
            return Ok(());
        }
        // 令牌不可复用：替换为新令牌并重置意图，再入队等待调度
        *task.cancel.write().unwrap() = CancellationToken::new();
        *task.intent.lock().unwrap() = Intent::None;
        task.delete_files.store(false, Ordering::SeqCst);
        self.inner.lock().unwrap().queue.push_back(gid.clone());
        task.set_status(Status::Waiting);
        self.kick();
        self.save_session_now();
        Ok(())
    }

    /// 停止做种：BT 做种中的任务手动停止 → 任务转完成。
    /// 仅对 Seeding 状态有效（与 pause 不同：pause 保留做种可恢复性，
    /// stop_seeding 是彻底结束做种转为 Complete）。
    ///
    /// 兼容下载刚完成、进度轮询还没把状态写成 Seeding 的瞬时窗口：
    /// 此时任务仍为 Active 但数据已完整（seeder，前端已显示为做种中），
    /// 同样按 StopSeeding 收尾转 Complete，避免点「停止做种」反而报
    /// 「任务未处于做种状态」。
    pub fn stop_seeding(&self, gid: &Gid) -> Result<(), String> {
        let task = self.task_of(gid)?;
        let status = task.status();
        if status != Status::Seeding {
            let completed = {
                let sh = task.shared.lock().unwrap();
                sh.total_len.is_some_and(|t| t > 0 && sh.completed >= t)
            };
            let is_bt = task.bt_meta.lock().unwrap().is_some();
            if !(status == Status::Active && is_bt && completed) {
                return Err("任务未处于做种状态".into());
            }
        }
        *task.intent.lock().unwrap() = Intent::StopSeeding;
        task.cancel.read().unwrap().cancel();
        Ok(())
    }

    pub fn remove(&self, gid: &Gid) -> Result<(), String> {
        self.remove_with_files(gid, false)
    }

    /// 移除任务；`delete_files` 为 true 时连带删除已下载文件与控制文件。
    /// 各状态均可移除：waiting/paused/终态同步完成，active 异步
    /// （worker 退出后由 run_task 收尾执行删除）。
    pub fn remove_with_files(&self, gid: &Gid, delete_files: bool) -> Result<(), String> {
        let task = self.task_of(gid)?;
        task.delete_files.store(delete_files, Ordering::SeqCst);
        match task.status() {
            Status::Waiting => {
                self.inner.lock().unwrap().queue.retain(|g| g != gid);
                self.finish_removed(&task, gid);
                Ok(())
            }
            Status::Active | Status::Seeding => {
                *task.intent.lock().unwrap() = Intent::Remove;
                task.cancel.read().unwrap().cancel();
                Ok(())
            }
            Status::Paused => {
                self.finish_removed(&task, gid);
                Ok(())
            }
            _ => {
                self.finish_removed(&task, gid);
                Ok(())
            }
        }
    }

    fn finish_removed(&self, task: &Arc<Task>, gid: &Gid) {
        task.set_status(Status::Removed);
        {
            let mut inner = self.inner.lock().unwrap();
            // 彻底删除：从 tasks 和 stopped_order 中移除，不留历史记录
            inner.tasks.remove(gid);
            inner.stopped_order.retain(|g| g != gid);
            if let Some(p) = task.shared.lock().unwrap().path.clone() {
                inner.claims.remove(&p);
            }
        }
        // 移除时同步清理：勾选删文件 → 删数据文件；控制文件一律删除
        if task.delete_files.load(Ordering::SeqCst) {
            delete_task_files(task);
        } else {
            delete_task_ctrl(task);
        }
        self.emit("stop", gid);
        self.kick();
        self.save_session_now();
    }

    fn task_of(&self, gid: &Gid) -> Result<Arc<Task>, String> {
        self.inner
            .lock()
            .unwrap()
            .tasks
            .get(gid)
            .cloned()
            .ok_or_else(|| format!("GID {gid} 不存在"))
    }

    // ------------------------------------------------------------------
    // 查询
    // ------------------------------------------------------------------

    pub fn tell_status(&self, gid: &Gid, keys: Option<&[String]>) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        Ok(filter_keys(status_json(&task), keys))
    }

    /// 原生协议版状态查询（数值字段为真实 JSON 数值）。
    pub fn tell_status_native(&self, gid: &Gid, keys: Option<&[String]>) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        Ok(filter_keys(status_json_native(&task), keys))
    }

    /// 轻量进度快照：(status, completedLength, totalLength, downloadSpeed)。
    ///
    /// `task.progress` 推送（1Hz）专用，只读共享状态、不做完整状态序列化，
    /// 避免多文件 BT 任务在每秒每连接上重复序列化整个 files 数组。
    pub fn progress_snapshot(&self, gid: &Gid) -> Option<(String, u64, u64, u64)> {
        let task = self.task_of(gid).ok()?;
        // 无锁实时值先行（*_live 回退会锁 shared，不能持锁调用）
        let completed = task.completed_live();
        let speed = task.speed_live();
        let sh = task.shared.lock().unwrap();
        Some((
            sh.status.as_str().to_string(),
            completed,
            sh.total_len.unwrap_or(0),
            speed,
        ))
    }

    pub fn tell_active(&self, keys: Option<&[String]>) -> Value {
        let inner = self.inner.lock().unwrap();
        let mut actives: Vec<Arc<Task>> = inner
            .active
            .iter()
            .filter_map(|g| inner.tasks.get(g).cloned())
            .collect();
        drop(inner);
        // 按创建顺序稳定输出
        actives.sort_by_key(|t| t.created_at);
        Value::Array(
            actives
                .iter()
                .map(|t| filter_keys(status_json(t), keys))
                .collect(),
        )
    }

    pub fn tell_waiting(&self, offset: i64, num: i64, keys: Option<&[String]>) -> Value {
        let inner = self.inner.lock().unwrap();
        let ordered: Vec<Arc<Task>> = inner
            .queue
            .iter()
            .filter_map(|g| inner.tasks.get(g).cloned())
            .collect();
        drop(inner);
        slice_tasks(ordered, offset, num, keys)
    }

    pub fn tell_stopped(&self, offset: i64, num: i64, keys: Option<&[String]>) -> Value {
        let inner = self.inner.lock().unwrap();
        // 新→旧输出
        let ordered: Vec<Arc<Task>> = inner
            .stopped_order
            .iter()
            .rev()
            .filter_map(|g| inner.tasks.get(g).cloned())
            .collect();
        drop(inner);
        slice_tasks(ordered, offset, num, keys)
    }

    /// 原生协议版列表查询（scope: active|waiting|stopped|all）。
    pub fn list_native(
        &self,
        scope: &str,
        offset: i64,
        num: i64,
        keys: Option<&[String]>,
    ) -> Value {
        let inner = self.inner.lock().unwrap();
        let mut ordered: Vec<Arc<Task>> = Vec::new();
        if scope == "active" || scope == "all" {
            let mut actives: Vec<Arc<Task>> = inner
                .active
                .iter()
                .filter_map(|g| inner.tasks.get(g).cloned())
                .collect();
            actives.sort_by_key(|t| t.created_at);
            ordered.extend(actives);
        }
        if scope == "waiting" || scope == "all" {
            ordered.extend(
                inner
                    .queue
                    .iter()
                    .filter_map(|g| inner.tasks.get(g).cloned()),
            );
        }
        if scope == "stopped" || scope == "all" {
            // 暂停中的任务既不进 active/queue，也不进 stopped_order，
            // 需单独从 tasks 中捞出纳入列表。
            let mut paused: Vec<Arc<Task>> = inner
                .tasks
                .values()
                .filter(|t| t.status() == Status::Paused)
                .cloned()
                .collect();
            paused.sort_by_key(|t| t.created_at);
            ordered.extend(paused);
            ordered.extend(
                inner
                    .stopped_order
                    .iter()
                    .rev()
                    .filter_map(|g| inner.tasks.get(g).cloned()),
            );
        }
        drop(inner);
        let start = offset.max(0) as usize;
        if start >= ordered.len() {
            return Value::Array(vec![]);
        }
        let end = if num < 0 {
            ordered.len()
        } else {
            (start + num as usize).min(ordered.len())
        };
        Value::Array(
            ordered[start..end]
                .iter()
                .map(|t| filter_keys(status_json_native(t), keys))
                .collect(),
        )
    }

    pub fn global_stat(&self) -> Value {
        let (speed, upload, active, waiting, stopped, stopped_total) = self.stat_raw();
        serde_json::json!({
            "downloadSpeed": speed.to_string(),
            "uploadSpeed": upload.to_string(),
            "numActive": active.to_string(),
            "numWaiting": waiting.to_string(),
            "numStopped": stopped.to_string(),
            "numStoppedTotal": stopped_total.to_string(),
        })
    }

    /// 原生协议版全局统计（数值类型）。
    pub fn global_stat_native(&self) -> Value {
        let (speed, upload, active, waiting, stopped, stopped_total) = self.stat_raw();
        serde_json::json!({
            "downloadSpeed": speed,
            "uploadSpeed": upload,
            "numActive": active,
            "numWaiting": waiting,
            "numStopped": stopped,
            "numStoppedTotal": stopped_total,
        })
    }

    fn stat_raw(&self) -> (u64, u64, usize, usize, usize, u64) {
        let inner = self.inner.lock().unwrap();
        let mut speed = 0u64;
        let mut upload = 0u64;
        for gid in &inner.active {
            if let Some(t) = inner.tasks.get(gid) {
                // 无锁读速度：避免统计轮询与下载热路径争抢任务锁
                speed += t.speed_live();
                upload += t.upload_speed_live();
            }
        }
        (
            speed,
            upload,
            inner.active.len(),
            inner.queue.len(),
            inner.stopped_order.len(),
            inner.stopped_total,
        )
    }

    /// SFTP 任务选项：任务选项 > 全局选项 > 默认值。
    fn sftp_options(&self, task: &Task) -> xfer_sftp::SftpOptions {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let get = |k: &str| {
            t.get(k)
                .or_else(|| g.get(k))
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
        };
        let flag = |k: &str, d: bool| {
            get(k)
                .map(|v| {
                    !matches!(
                        v.to_ascii_lowercase().as_str(),
                        "false" | "0" | "no" | "off"
                    )
                })
                .unwrap_or(d)
        };
        let num = |k: &str, d: usize| {
            get(k)
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|n| *n > 0)
                .unwrap_or(d)
        };
        let connections =
            num("sftp-connections", num("split", DEFAULT_SPLIT_CONNECTIONS)).clamp(1, 8);
        let timeout_secs = num("sftp-timeout", 30).clamp(5, 300) as u64;
        let known_hosts = get("sftp-known-hosts")
            .map(normalize_dir)
            .unwrap_or_else(|| self.sftp_known_hosts_path());
        xfer_sftp::SftpOptions {
            user: get("sftp-user").map(String::from),
            password: get("sftp-password").map(String::from),
            private_key: get("sftp-private-key")
                .or_else(|| get("sftp-key"))
                .map(normalize_dir),
            private_key_passphrase: get("sftp-private-key-passphrase").map(String::from),
            known_hosts,
            strict_host_key: flag("sftp-strict-host-key", false),
            connections,
            timeout_secs,
        }
    }

    /// 引擎自己的 SFTP 信任库：默认与 session.json 同目录（应用 userData），
    /// 无会话文件时退回 `~/.xfer/sftp_known_hosts`。
    fn sftp_known_hosts_path(&self) -> PathBuf {
        let session = self.inner.lock().unwrap().session.clone();
        session
            .and_then(|p| p.parent().map(|d| d.join("sftp_known_hosts")))
            .unwrap_or_else(|| {
                xfer_types::home_dir()
                    .unwrap_or_else(|| PathBuf::from("."))
                    .join(".xfer")
                    .join("sftp_known_hosts")
            })
    }

    // ------------------------------------------------------------------
    // 目标路径解析（含 claims 冲突检查）
    // ------------------------------------------------------------------

    /// 任务的逐任务自定义请求头（任务选项优先于全局选项）。
    ///
    /// 探测、单连接下载、分片下载三条路径都必须用同一份：
    /// 见 [`parse_task_headers`]。
    fn task_headers(&self, task: &Task) -> xfer_http::RequestHeaders {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        parse_task_headers(&t, &g)
    }

    /// 计算 HTTP 分片下载参数：任务选项 > 全局选项 > 默认值。
    /// connections = min(split, max-connection-per-server)，上限 128。
    fn split_options(&self, task: &Task) -> xfer_http::SplitOptions {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let get = |k: &str| t.get(k).or_else(|| g.get(k));
        let num = |k: &str, d: usize| {
            get(k)
                .and_then(|v| v.trim().parse::<usize>().ok())
                .filter(|n| *n > 0)
                .unwrap_or(d)
        };
        let split = num("split", DEFAULT_SPLIT_CONNECTIONS);
        let max_conn = num("max-connection-per-server", DEFAULT_SPLIT_CONNECTIONS);
        let mut connections = split.min(max_conn).clamp(1, 128);
        // 任务优先度：高优先度按权重提升连接数（带上限），普通任务被压缩。
        if let Some(limit) = self.priority_connection_limit(task) {
            if task.priority() > 0 {
                connections = limit.clamp(1, 128);
            } else {
                connections = connections.min(limit).clamp(1, 128);
            }
        }
        let min_split = get("min-split-size")
            .and_then(|v| parse_size_bytes(v))
            .unwrap_or(DEFAULT_MIN_SPLIT_SIZE)
            .clamp(64 * 1024, 1 << 30);
        // 自适应调度：默认启用。
        // 用户设置的 split 值即为「预分配连接数」——以此并发度起步；
        // 慢/停滞连接退役减员、吞吐回升时重新扩充，不超过此上限。
        // 评估周期收紧到 1s：分段/减员决策对限速服务器越早生效越好。
        let adaptive_enabled = get("adaptive")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(true);
        let adaptive = if adaptive_enabled {
            Some(xfer_http::AdaptiveConfig {
                initial_connections: connections,
                max_connections: connections, // 上限 = 预分配连接数
                min_connections: 1,
                eval_interval: std::time::Duration::from_secs(1),
                ..Default::default()
            })
        } else {
            None
        };
        xfer_http::SplitOptions {
            connections,
            min_split_size: min_split,
            adaptive,
            limiter: Some(task.http_task_limiter()),
            headers: parse_task_headers(&t, &g),
        }
    }

    /// 计算 HLS 播放列表下载参数：任务选项 > 全局选项 > 默认值。
    ///
    /// 并发取 `hls-concurrency`，未设置时按用户**显式写过**的
    /// `max-connection-per-server` / `split` 推导（都不写则
    /// [`DEFAULT_HLS_CONNECTIONS`]），上限 [`MAX_HLS_CONNECTIONS`]；
    /// `hls-variant=worst` 取最低码率变体，`hls-probe-size=false`
    /// 关闭分片预探测（总长将未知），`hls-segment-retries` 覆盖单分片重试次数。
    fn playlist_options(
        &self,
        task: &Task,
        headers: &xfer_http::RequestHeaders,
    ) -> xfer_http::PlaylistOptions {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let get = |k: &str| t.get(k).or_else(|| g.get(k));
        // 只认"用户真的写过"的值：默认值不参与这个判断
        let explicit = |k: &str| {
            get(k)
                .and_then(|v| v.trim().parse::<usize>().ok())
                .filter(|n| *n > 0)
        };
        // 分片并发（在飞请求数）。
        //
        // HLS 的并发单位是**整个分片**，且所有分片都在同一台主机上：
        // - `max-connection-per-server`（对单台服务器的连接数上限）最贴语义；
        // - `split`（把一个文件切成几段下）对分片清单没有意义，但用户常拿它
        //   当总连接数调，所以也认；
        // - 两者都**只在用户显式设置时才参与**：它们的默认值都是 16，若一律
        //   取 min()，用户明确调高的 `max-connection-per-server=128` 会被
        //   "没人设过"的 split 默认值吃掉，实际只跑 16 路（实测并发 32 在
        //   CDN 限制单连接吞吐时明显更快）。
        let concurrency = explicit("hls-concurrency")
            .or_else(
                || match (explicit("split"), explicit("max-connection-per-server")) {
                    (Some(s), Some(m)) => Some(s.min(m)),
                    (Some(s), None) => Some(s),
                    (None, Some(m)) => Some(m),
                    (None, None) => None,
                },
            )
            .unwrap_or(DEFAULT_HLS_CONNECTIONS)
            .clamp(1, MAX_HLS_CONNECTIONS);
        let concurrency = match self.priority_connection_limit(task) {
            Some(limit) if task.priority() > 0 => limit.clamp(1, MAX_HLS_CONNECTIONS),
            Some(limit) => concurrency.min(limit.clamp(1, MAX_HLS_CONNECTIONS)),
            None => concurrency,
        };
        let retries = get("hls-segment-retries")
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(xfer_http::DEFAULT_SEGMENT_RETRIES)
            .clamp(1, 10);
        let probe_sizes = get("hls-probe-size")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(true);
        let prefer_worst = get("hls-variant")
            .map(|v| {
                let v = v.trim().to_ascii_lowercase();
                v == "worst" || v == "lowest" || v == "min"
            })
            .unwrap_or(false);
        xfer_http::PlaylistOptions {
            concurrency,
            retries,
            probe_sizes,
            prefer_worst,
            limiter: Some(task.http_task_limiter()),
            headers: headers.clone(),
            // 落盘方式：`hls-write-mode=ordered` 才走"边下边按序写产物"，
            // 其余（含未设置）都是**乱序落盘**（各段先落段文件、再按序拼接）——
            // 后者内存几乎不占、连接不会被队头慢分片拖停、进度与速度同步。
            ordered_write: get("hls-write-mode")
                .map(|v| {
                    let v = v.trim().to_ascii_lowercase();
                    v == "ordered" || v == "sequential" || v == "true"
                })
                .unwrap_or(false),
            // 片段下载：起止秒数（任务选项 > 全局选项）。只有 start/end 都有效、
            // 且 end > start 时才生效（见 PlaylistOptions::clip_window）。
            clip_start: get("clip-start")
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0),
            clip_end: get("clip-end")
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v > 0.0),
            // 直播录制的停滞判定（秒；0 = 不自动收尾）。默认两分钟：
            // 真实直播的分片间隔在 2~10 秒量级，两分钟没有新增足以判定
            // 源已停播；而"不带 ENDLIST 的点播列表"也靠它收尾。
            live_stall_timeout: {
                let secs = get("hls-live-stall-timeout")
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .unwrap_or(HLS_LIVE_STALL_DEFAULT_SECS);
                if secs == 0 {
                    Duration::ZERO
                } else {
                    Duration::from_secs(secs)
                }
            },
        }
    }

    /// 计算 HTTP-FLV 直播录制参数：任务选项 > 全局选项 > 默认值。
    ///
    /// 只有一个可调项（停滞收尾的秒数），其余（逐任务头 / 限速器）与
    /// HTTP 下载共用同一套来源。
    fn flv_options(
        &self,
        task: &Task,
        headers: &xfer_http::RequestHeaders,
    ) -> xfer_http::FlvOptions {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let secs = t
            .get("flv-live-stall-timeout")
            .or_else(|| g.get("flv-live-stall-timeout"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(FLV_LIVE_STALL_DEFAULT_SECS);
        xfer_http::FlvOptions {
            headers: headers.clone(),
            limiter: Some(task.http_task_limiter()),
            stall_timeout: if secs == 0 {
                Duration::ZERO
            } else {
                Duration::from_secs(secs)
            },
        }
    }

    /// HLS 任务的一次 URI 尝试：取清单 → 落位 → 并发拉分片顺序拼接。
    ///
    /// 与 [`try_uri`] 同构：探测（这里是取清单）→ 路径解析 → 进度基线
    /// （这里是控制文件记录的连续前缀）→ 下载 → 完成校验。
    async fn try_playlist(
        &self,
        task: &Arc<Task>,
        client: &reqwest::Client,
        uri: &str,
        uri_idx: usize,
        cancel: &CancellationToken,
        headers: &xfer_http::RequestHeaders,
    ) -> Result<(), TaskFailure> {
        self.apply_task_rate_limits(task);
        let mut opts = self.playlist_options(task, headers);
        // 产物路径上已经有**直播现场**（暂停后续录 / 重启恢复）：这一趟大概率
        // 走直播录制收尾，清单拉取跳过分片大小预探测 —— 录完的窗口通常只有
        // 几十段，逐个 1 字节探测纯属白打请求（录制器根本不用"总长"）。
        let resuming_live = task
            .shared
            .lock()
            .unwrap()
            .path
            .clone()
            .map(|p| xfer_http::playlist_has_live_ctrl(&p))
            .unwrap_or(false);
        if resuming_live {
            opts.probe_sizes = false;
        }
        let plan = match xfer_http::fetch_plan(client, uri, cancel, headers, &opts).await {
            Ok(p) => p,
            Err(e) => return Err(TaskFailure::Http(e)),
        };
        task.mark_uri_used(uri_idx);
        if !plan.chain.is_empty() {
            tracing::info!(
                gid = %task.gid, variant = %plan.source,
                segments = plan.segments.len(), "主清单选流完成"
            );
        }
        let path = self.resolve_playlist_path(task, &plan, uri);
        let min_split = self.split_options(task).min_split_size;

        // —— 直播录制判定 ——
        // ① 清单没有 `#EXT-X-ENDLIST`（且不是纯低延迟快照：那种没有稳定的
        //    跨快照身份）；
        // ② 产物旁边还有**直播现场** —— 录到一半的流后来结束了（清单带上
        //    ENDLIST），但断点还在：这里必须继续走录制路径把尾巴录完，
        //    不能当整片清单从头下。
        let live_ctrl = xfer_http::playlist_has_live_ctrl(&path);
        let live = (plan.live && !plan.parts_only) || live_ctrl;
        if live {
            task.live.store(true, Ordering::Relaxed);
            if plan.live && !live_ctrl {
                tracing::info!(
                    gid = %task.gid, segments = plan.segments.len(),
                    "直播清单（无 #EXT-X-ENDLIST）：开始持续录制"
                );
            }
            // 续传水位：产物字节 + 已录媒体时长（与录制器内部共用同一判定）
            let (resume_bytes, live_ms) =
                xfer_http::playlist_live_resume_point(&path, &plan).unwrap_or((0, 0));
            // 直播没有"总长"这个概念（流在生长）：total 留空，界面展示的是
            // "已录制大小"；分片格子同样不建（没有分母）。
            {
                let mut sh = task.shared.lock().unwrap();
                sh.completed = resume_bytes;
                sh.connections = 0;
                sh.total_len = None;
                sh.file_len = resume_bytes;
            }
            *task.http_pieces.write().unwrap() = None;
            task.completed_atomic.store(resume_bytes, Ordering::Relaxed);
            task.connections_atomic.store(0, Ordering::Relaxed);
            task.live_recorded_ms.store(live_ms, Ordering::Relaxed);

            let stats = xfer_http::PlaylistStats::new(resume_bytes);
            let sampler = spawn_playlist_sampler(task, &stats, false, None, false, min_split, true);
            let r =
                xfer_http::record_playlist(client, &path, &plan, uri, &opts, cancel, stats.clone())
                    .await;
            sampler.abort();
            // 无论成败都把"已录制时长"定格到任务上（卡片一直要显示它）
            task.live_recorded_ms
                .store(stats.live_recorded_ms(), Ordering::Relaxed);
            return match r {
                Ok(done) => {
                    {
                        let mut sh = task.shared.lock().unwrap();
                        sh.completed = done.bytes;
                        sh.connections = 0;
                        sh.file_len = done.bytes;
                        // 录完总长才定格为产物长度（录制期间不给百分比分母）
                        sh.total_len = Some(done.bytes.max(1));
                    }
                    task.completed_atomic.store(done.bytes, Ordering::Relaxed);
                    task.connections_atomic.store(0, Ordering::Relaxed);
                    tracing::info!(
                        gid = %task.gid, bytes = done.bytes, segments = done.segments,
                        file = %path.display(), "直播录制完成"
                    );
                    finish_http_task(task, &path).await
                }
                Err(e) => {
                    // 用 `progress()` 而不是 `completed`：段文件里的字节也算
                    // 已录制（取消/暂停都不会丢），只看产物长度会掉一大截
                    let completed = stats.progress();
                    {
                        let mut sh = task.shared.lock().unwrap();
                        sh.completed = completed;
                        sh.connections = 0;
                    }
                    task.completed_atomic.store(completed, Ordering::Relaxed);
                    task.connections_atomic.store(0, Ordering::Relaxed);
                    Err(TaskFailure::Http(e))
                }
            };
        }
        if plan.live {
            // 纯低延迟（只有 #EXT-X-PART）清单：分片身份不稳定，持续录制
            // 做不了 —— 明确按"当前窗口快照"处理，不装作是直播录制
            tracing::warn!(
                gid = %task.gid, segments = plan.segments.len(),
                "播放列表只有 #EXT-X-PART（低延迟快照），按当前窗口一次性下载"
            );
        }

        // 总长度回填：分片大小全部已知时进度条才有意义
        if let Some(total) = plan.total {
            let mut sh = task.shared.lock().unwrap();
            sh.total_len = Some(total);
            sh.file_len = total;
        }

        // 续传基线：控制文件记录的"已 fsync 连续前缀"
        let (resume_bytes, _) = xfer_http::playlist_resume_point(&path, &plan);
        // 分片位图：界面上的"分片格子"。总长取第一个可信来源 ——
        //   ① `plan.total`（小清单逐个探测过，精确）；
        //   ② 主清单的 `BANDWIDTH × 总时长`（大清单不预探测，但清单自带码率，
        //      下载第一秒就能画格子）。
        // 都没有（单层清单 + 时长未知）时留空，等采样器拿到实测估算再补建
        // （见 `spawn_playlist_sampler`）—— HLS 任务此前**一律**留空，用户
        // 看到的就是"M3U8 没有分片显示"。
        let total_hint = plan.total.filter(|t| *t > 0).or_else(|| {
            plan.bitrate
                .filter(|_| plan.duration_secs > 0.0)
                .map(|bw| ((bw as f64 / 8.0 * plan.duration_secs) as u64).max(1))
        });
        // 位图是不是拿"估算总长"建的（`plan.total` 缺失 → 只能是码率推算）：
        // 精确总长一到就得重建，否则格子数与最终产物对不上
        let pieces_from_estimate = plan.total.filter(|t| *t > 0).is_none();
        let mut pieces: Option<Arc<xfer_http::PieceTrack>> = None;
        if let Some(total) = total_hint {
            let p = xfer_http::PieceTrack::new(total.max(resume_bytes), min_split);
            if resume_bytes > 0 {
                p.add_range(0, resume_bytes);
            }
            *task.http_pieces.write().unwrap() = Some(p.clone());
            pieces = Some(p);
        } else {
            *task.http_pieces.write().unwrap() = None;
        }
        {
            let mut sh = task.shared.lock().unwrap();
            sh.completed = resume_bytes;
            sh.connections = 0;
        }
        task.completed_atomic.store(resume_bytes, Ordering::Relaxed);
        task.connections_atomic.store(0, Ordering::Relaxed);

        let stats = xfer_http::PlaylistStats::new(resume_bytes);
        let sampler = spawn_playlist_sampler(
            task,
            &stats,
            plan.total.is_none(),
            pieces,
            pieces_from_estimate,
            min_split,
            false,
        );
        let r =
            xfer_http::download_playlist(client, &path, &plan, &opts, cancel, stats.clone()).await;
        sampler.abort();
        match r {
            Ok(done) => {
                // 精确总长：① 清单自带的 `plan.total`；② 下载期间由响应头 +
                // 后台探测攒出来的 `stats.exact_total`（全部段长度确知）。两者
                // 都没有才是"真的不知道"，退回实际字节数。
                //
                // 注意 `exact_total` 只是**分片字节和**（清单里那些段），而
                // `done.bytes` 是产物实际长度 —— 产物 = 各段拼接，两者应当相等；
                // 万一对不上（如段被服务器改写、清单含 BYTERANGE 重叠），以**产物
                // 实际长度**为准，因为它是磁盘上的事实。
                let exact = plan.total.filter(|t| *t > 0).or_else(|| {
                    let e = stats.exact_total.load(Ordering::Relaxed);
                    (e > 0).then_some(e)
                });
                {
                    let mut sh = task.shared.lock().unwrap();
                    sh.completed = done.bytes;
                    sh.connections = 0;
                    sh.file_len = done.bytes;
                    // 总长定格：优先精确值，但绝不小于产物真实长度（否则百分比
                    // 会超过 100%）。`plan.total` 已知时启动前就填过，这里再写
                    // 一次是幂等的。
                    sh.total_len = Some(exact.map_or(done.bytes, |t| t.max(done.bytes)));
                }
                // 位图**无条件**定格为产物真实长度。产物长度是磁盘上的事实，
                // 用它重建能同时消掉两类偏差：估算偏大时剩下的"永远点不亮的
                // 格子"（进度 100%、分片图却不满），以及估算偏小时"格子不够"。
                //
                // 为什么必须无条件：采样器是**每 200ms 一跳**的后台任务，下载一
                // 结束就被 `abort()`；最后一帧可能落在末段拼接之前。若把"定格"
                // 交给采样器（只在有精确值时重建），位图就会停在"格数对、但最后
                // 几格没点亮"的中间态 —— 表现为间歇性的"完成后分片图不满"。
                // 这里重建一次是 O(1) 的内存操作（任务已在收尾），代价可忽略。
                {
                    let p = xfer_http::PieceTrack::new(done.bytes.max(1), min_split);
                    p.add_range(0, done.bytes);
                    *task.http_pieces.write().unwrap() = Some(p);
                }
                task.completed_atomic.store(done.bytes, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                tracing::info!(
                    gid = %task.gid, bytes = done.bytes, segments = done.segments,
                    file = %path.display(), "播放列表下载完成"
                );
                finish_http_task(task, &path).await
            }
            Err(e) => {
                // 用 `progress()` 而不是 `completed`：乱序落盘时各段文件里的
                // 字节也算已下载（取消/暂停都不会丢），只看产物长度会让界面
                // 在暂停的瞬间掉一大截
                let completed = stats.progress();
                {
                    let mut sh = task.shared.lock().unwrap();
                    sh.completed = completed;
                    sh.connections = 0;
                }
                task.completed_atomic.store(completed, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                Err(TaskFailure::Http(e))
            }
        }
    }

    /// HTTP-FLV 直播录制的一次 URI 尝试（探测已在调用方完成）。
    ///
    /// 与 [`Self::try_playlist`] 的直播分支同构：落位 → 续录水位 →
    /// 持续录制（[`xfer_http::record_flv`]）→ 收尾回填。区别只在产物
    /// 直接是一条连续文件（没有分片拼接、没有段目录）。
    ///
    /// 返回 [`xfer_http::HttpError::NotFlv`] 表示"看着像直播、内容不是
    /// FLV"（全新任务才会走到这里）：调用方回退普通 HTTP 下载。
    async fn try_flv(
        &self,
        task: &Arc<Task>,
        client: &reqwest::Client,
        uri: &str,
        uri_idx: usize,
        cancel: &CancellationToken,
        headers: &xfer_http::RequestHeaders,
    ) -> Result<(), TaskFailure> {
        self.apply_task_rate_limits(task);
        let path = self.resolve_flv_path(task, uri);
        // 产物旁边有没有**直播现场**（暂停后续录 / 重启恢复）
        let live_ctrl = xfer_http::flv_has_live_ctrl(&path);
        task.mark_uri_used(uri_idx);
        task.live.store(true, Ordering::Relaxed);
        // 续录水位：产物字节 + 已录媒体时长（与录制器内部共用同一判定）
        let (resume_bytes, live_ms) =
            xfer_http::flv_live_resume_point(&path, uri).unwrap_or((0, 0));
        {
            let mut sh = task.shared.lock().unwrap();
            sh.completed = resume_bytes;
            sh.connections = 0;
            // 直播没有"总长"（流在生长）：total 留空，界面展示"已录制大小"
            sh.total_len = None;
            sh.file_len = resume_bytes;
        }
        *task.http_pieces.write().unwrap() = None;
        task.completed_atomic.store(resume_bytes, Ordering::Relaxed);
        task.connections_atomic.store(0, Ordering::Relaxed);
        task.live_recorded_ms.store(live_ms, Ordering::Relaxed);
        if !live_ctrl {
            tracing::info!(gid = %task.gid, uri = %uri, "FLV 直播流：开始持续录制");
        }

        let opts = self.flv_options(task, headers);
        let stats = xfer_http::FlvStats::new(resume_bytes);
        let sampler = spawn_flv_sampler(task, &stats);
        let r = xfer_http::record_flv(client, &path, uri, &opts, cancel, stats.clone()).await;
        sampler.abort();
        // 无论成败都把"已录制时长"定格到任务上（卡片一直要显示它）
        task.live_recorded_ms
            .store(stats.live_recorded_ms(), Ordering::Relaxed);
        match r {
            Ok(done) => {
                {
                    let mut sh = task.shared.lock().unwrap();
                    sh.completed = done.bytes;
                    sh.connections = 0;
                    sh.file_len = done.bytes;
                    // 录完总长才定格为产物长度（录制期间不给百分比分母）
                    sh.total_len = Some(done.bytes.max(1));
                }
                task.completed_atomic.store(done.bytes, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                tracing::info!(
                    gid = %task.gid, bytes = done.bytes, live_ms = done.live_ms,
                    file = %path.display(), "FLV 直播录制完成"
                );
                finish_http_task(task, &path).await
            }
            Err(xfer_http::HttpError::NotFlv) if !live_ctrl && resume_bytes == 0 => {
                // 看着像直播、内容不是 FLV（全新任务）：撤回"直播"标记，
                // 交回普通 HTTP 下载（走本函数下方的主路径）
                task.live.store(false, Ordering::Relaxed);
                task.live_recorded_ms.store(0, Ordering::Relaxed);
                Err(TaskFailure::Http(xfer_http::HttpError::NotFlv))
            }
            Err(e) => {
                // 用 `progress()`：已在写出的字节取消/暂停都不会丢
                let completed = stats.progress();
                {
                    let mut sh = task.shared.lock().unwrap();
                    sh.completed = completed;
                    sh.connections = 0;
                }
                task.completed_atomic.store(completed, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                Err(TaskFailure::Http(e))
            }
        }
    }

    /// 计算 BT 下载参数：任务选项 > 全局选项 > 默认值。
    ///
    /// 返回 `(预分配连接数, 是否启用智能调度)`。BT 连接数独立于 HTTP 的 split。
    fn bt_options(&self, task: &Task) -> (usize, bool) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let get = |k: &str| t.get(k).or_else(|| g.get(k));

        let max_peers = get("bt-max-peers")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_BT_MAX_PEERS)
            .clamp(1, MAX_BT_MAX_PEERS);
        // 智能调度默认启用：按吞吐边际收益动态增减连接
        let adaptive = get("bt-adaptive")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(true);
        (max_peers, adaptive)
    }

    /// BT 加密模式与传输协议（`bt-encryption` / `bt-protocol`，任务级覆盖全局）。
    /// 非法取值退回默认（优先加密 / TCP+uTP），与白名单校验形成双保险。
    fn bt_modes(&self, task: &Task) -> (xfer_bt::EncryptionMode, xfer_bt::BtProtocol) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let t = task.options.lock().unwrap().clone();
        let get = |k: &str| t.get(k).or_else(|| g.get(k));
        let encryption = get("bt-encryption")
            .and_then(|v| xfer_bt::EncryptionMode::parse(v))
            .unwrap_or_default();
        let protocol = get("bt-protocol")
            .and_then(|v| xfer_bt::BtProtocol::parse(v))
            .unwrap_or_default();
        (encryption, protocol)
    }

    /// BT 做种配置：全局选项 `bt-seed-mode`（true=完成后做种）和
    /// `bt-seed-ratio`（分享率上限，0=不限/持续做种到手动停止）。
    fn bt_seed_config(&self) -> (bool, f64) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let seed_mode = g
            .get("bt-seed-mode")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(false);
        let seed_ratio = g
            .get("bt-seed-ratio")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|r| *r >= 0.0)
            .unwrap_or(0.0);
        (seed_mode, seed_ratio)
    }

    /// BT 做种时长（全局选项 `bt-seed-time`，分钟；0 = 不限时）。
    /// 到时后任务由引擎自动停止做种转为完成。
    fn bt_seed_time_minutes(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .global_options
            .get("bt-seed-time")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0)
    }

    /// BT/DHT 监听端口（全局选项 `bt-listen-port` / `dht-listen-port`；
    /// 0 = 系统分配）。端口被占时引擎侧自动回退临时端口。
    fn bt_listen_ports(&self) -> (u16, u16) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let listen_port = g
            .get("bt-listen-port")
            .and_then(|v| v.trim().parse::<u16>().ok())
            .unwrap_or(0);
        let dht_port = g
            .get("dht-listen-port")
            .and_then(|v| v.trim().parse::<u16>().ok())
            .unwrap_or(0);
        (listen_port, dht_port)
    }

    /// 发现渠道开关（全局选项）：
    /// - `enable-dht`（DHT，默认开；private 种子恒关）
    /// - `enable-dht6`（DHT over IPv6，BEP 32，默认关：无双栈 IPv6 的网络会拖死 IPv4 发现）
    /// - `enable-peer-exchange`（PEX，BEP 11，默认开）
    /// - `bt-enable-lpd`（LSD 本地发现，默认开）
    /// - `bt-port-mapping`（UPnP/NAT-PMP 端口映射，默认开）
    fn bt_network_flags(&self) -> (bool, bool, bool, bool, bool) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let on = |k: &str, default: bool| {
            g.get(k)
                .map(|v| v != "false" && v != "0")
                .unwrap_or(default)
        };
        (
            on("enable-dht", true),
            on("enable-dht6", false),
            on("enable-peer-exchange", true),
            on("bt-enable-lpd", true),
            on("bt-port-mapping", true),
        )
    }

    /// 磁盘缓存上限（全局选项 `disk-cache`，字节；0 = 关闭直写）。
    /// 解析失败（非法值）按关闭处理，设置页负责校验合法值。
    fn disk_cache_bytes(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .global_options
            .get("disk-cache")
            .and_then(|v| parse_size_bytes(v))
            .unwrap_or(0)
    }

    /// 磁力保存为种子（全局选项 `bt-save-metadata`，默认关）。
    fn save_metadata_enabled(&self) -> bool {
        let g = self.inner.lock().unwrap().global_options.clone();
        g.get("bt-save-metadata")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(false)
    }

    /// 磁力启动时加载已保存种子（全局选项 `bt-load-saved-metadata`，默认关）。
    fn load_saved_metadata_enabled(&self) -> bool {
        let g = self.inner.lock().unwrap().global_options.clone();
        g.get("bt-load-saved-metadata")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(false)
    }

    /// 全局「断点续传」开关（`continue` 选项，默认开）。
    fn continue_enabled(&self) -> bool {
        let g = self.inner.lock().unwrap().global_options.clone();
        g.get("continue")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(true)
    }

    /// GitHub 镜像配置：显式 `use-github-mirror` 优先，未设置时由镜像列表非空推断。
    fn github_mirror_settings(&self) -> (bool, Vec<String>) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let mirrors = g
            .get("github-mirror-urls")
            .map(|s| parse_github_mirror_hosts(s))
            .unwrap_or_default();
        let use_mirror = match g.get("use-github-mirror") {
            Some(v) => option_is_enabled(Some(v)),
            None => !mirrors.is_empty(),
        };
        (use_mirror, mirrors)
    }

    /// 把 URI 列表中的 GitHub 地址展开为「原始地址 + 镜像兜底」，原始地址始终在首位。
    /// 返回 (展开结果, 是否发生了多源展开)。
    fn expand_github_mirror_uris(&self, uris: Vec<String>) -> (Vec<String>, bool) {
        let (use_mirror, mirrors) = self.github_mirror_settings();
        if !use_mirror || mirrors.is_empty() {
            return (uris, false);
        }
        let original_len = uris.len();
        let mut out = Vec::new();
        for uri in uris {
            out.extend(expand_github_mirror_urls(&uri, true, &mirrors));
        }
        let expanded = out.len() > original_len;
        (out, expanded)
    }

    /// 全局「每服务器最大连接数」（用于给镜像多源任务的并发默认值封顶）。
    fn global_max_connection_per_server(&self) -> Option<usize> {
        let g = self.inner.lock().unwrap().global_options.clone();
        g.get("max-connection-per-server")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
    }

    /// 任务优先度连接数覆盖：开启（默认）且存在高优先度活动下载任务时，
    /// 高优先度任务按自身优先度权重瓜分 70% 连接预算，普通任务平分剩下
    /// 30%；没有高优先度活动任务时返回 None（完全沿用原连接参数）。
    fn priority_connection_limit(&self, task: &Task) -> Option<usize> {
        let (enabled, max_concurrent, max_per_server, active_tasks) = {
            let inner = self.inner.lock().unwrap();
            let enabled = inner
                .global_options
                .get("task-priority-enabled")
                .map(|v| {
                    !matches!(
                        v.trim().to_ascii_lowercase().as_str(),
                        "false" | "0" | "no" | "off"
                    )
                })
                .unwrap_or(true);
            let num = |k: &str, d: usize| {
                inner
                    .global_options
                    .get(k)
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .filter(|n| *n > 0)
                    .unwrap_or(d)
            };
            let active = inner
                .active
                .iter()
                .filter_map(|gid| inner.tasks.get(gid).cloned())
                .collect::<Vec<_>>();
            (
                enabled,
                inner.max_concurrent.max(1),
                num("max-connection-per-server", DEFAULT_SPLIT_CONNECTIONS),
                active,
            )
        };
        if !enabled {
            return None;
        }
        if matches!(task.kind, TaskKind::Bt)
            || task.bt_meta.lock().unwrap().is_some()
            || task.bt_info_hash.lock().unwrap().is_some()
        {
            return None;
        }
        let mut items: Vec<(String, u64)> = Vec::new();
        for t in &active_tasks {
            if matches!(t.kind, TaskKind::Bt)
                || t.bt_meta.lock().unwrap().is_some()
                || t.bt_info_hash.lock().unwrap().is_some()
            {
                continue;
            }
            if t.status() != Status::Active {
                continue;
            }
            items.push((t.gid.0.clone(), t.priority()));
        }
        if !items.iter().any(|(gid, _)| gid == &task.gid.0) {
            items.push((task.gid.0.clone(), task.priority()));
        }
        let high: Vec<u64> = items
            .iter()
            .map(|(_, p)| *p)
            .filter(|p| *p > 0)
            .collect();
        if high.is_empty() {
            return None;
        }
        let normal_count = items.iter().filter(|(_, p)| *p == 0).count().max(1);
        let total = max_concurrent.saturating_mul(max_per_server);
        let min_conn = (max_per_server / 4).clamp(1, 4);
        let high_share = total * 7 / 10;
        let normal_share = total.saturating_sub(high_share);
        let my_priority = task.priority();
        let allocated = if my_priority > 0 {
            let high_sum: u64 = high.iter().sum::<u64>().max(1);
            ((high_share as u128 * my_priority as u128) / high_sum as u128) as usize
        } else {
            normal_share / normal_count
        };
        Some(allocated.clamp(min_conn, max_per_server.max(1)).max(1))
    }

    /// 下载中文件后缀（全局选项 `downloading-file-suffix`；空 = 不启用）。
    fn downloading_file_suffix(&self) -> String {
        let g = self.inner.lock().unwrap().global_options.clone();
        sanitize_download_suffix(g.get("downloading-file-suffix").map(String::as_str).unwrap_or(""))
    }

    /// 下载完成后自动分类（`auto-categorize-files`，默认关）。
    fn auto_categorize_files_enabled(&self) -> bool {
        let g = self.inner.lock().unwrap().global_options.clone();
        option_is_enabled(g.get("auto-categorize-files"))
    }

    /// 下载完成后把文件修改时间设为完成时刻（`set-file-mtime-on-complete`）。
    fn set_file_mtime_on_complete_enabled(&self) -> bool {
        let g = self.inner.lock().unwrap().global_options.clone();
        option_is_enabled(g.get("set-file-mtime-on-complete"))
    }

    /// 自动分类规则（全局选项 `file-categories` JSON；缺失/非法用内置默认规则）。
    fn file_categories_rules(&self) -> Vec<CategoryRule> {
        let g = self.inner.lock().unwrap().global_options.clone();
        let raw = g
            .get("file-categories")
            .cloned()
            .unwrap_or_default();
        parse_file_category_rules(&raw)
    }

    /// 安全检测配置：(启用, 工具 system/custom, 自定义工具路径)。
    fn security_scan_options(&self) -> (bool, String, String) {
        let g = self.inner.lock().unwrap().global_options.clone();
        let enabled = option_is_enabled(g.get("enable-security-scan"));
        let tool = g
            .get("security-scan-tool")
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| s == "system" || s == "custom")
            .unwrap_or_else(|| "system".to_string());
        let custom = g
            .get("custom-security-scan-path")
            .cloned()
            .unwrap_or_default();
        (enabled, tool, custom)
    }

    /// 产物路径变化（剥后缀 / 自动分类）后同步路径占用与任务对外字段。
    fn remember_task_path_move(&self, task: &Arc<Task>, old: &Path, new: &Path) {
        {
            let mut inner = self.inner.lock().unwrap();
            inner.claims.remove(old);
            inner.claims.insert(new.to_path_buf());
        }
        {
            let mut sh = task.shared.lock().unwrap();
            sh.path = Some(new.to_path_buf());
            sh.filename = new.file_name().map(|s| s.to_string_lossy().to_string());
        }
        tracing::info!(
            gid = %task.gid,
            from = %old.display(),
            to = %new.display(),
            "完成产物已重定位"
        );
    }

    /// BT 任务的实际数据文件列表（单文件任务一项；多文件含种子顶层目录）。
    fn completed_data_files(&self, task: &Arc<Task>) -> Vec<PathBuf> {
        let meta = task.bt_meta.lock().unwrap().clone();
        let Some(meta) = meta else {
            return Vec::new();
        };
        if !meta.info.multi_file {
            return vec![task.dir.join(&meta.info.name)];
        }
        let root = task.dir.join(&meta.info.name);
        let mut out = Vec::new();
        for f in &meta.info.files {
            if f.is_padding {
                continue;
            }
            let mut p = root.clone();
            let mut safe = true;
            for seg in &f.path {
                if seg.is_empty() || seg == "." || seg == ".." || seg.contains('/') || seg.contains('\\') {
                    safe = false;
                    break;
                }
                p.push(seg);
            }
            if safe {
                out.push(p);
            }
        }
        out
    }

    /// 下载完成收尾（引擎端执行，成功后、转 Complete 之前调用）：
    /// ① 剥离下载中文件后缀；② 自动分类移动；③ 设置文件修改时间为完成时刻；
    /// ④ 按设置启动后台安全检测。任一步失败只告警，不影响任务完成。
    async fn finalize_completed_task(self: &Arc<Self>, task: &Arc<Task>) {
        let is_bt = matches!(task.kind, TaskKind::Bt)
            || task.bt_meta.lock().unwrap().is_some();
        let stored_suffix = task.applied_download_suffix.lock().unwrap().clone();
        let suffix = match stored_suffix {
            Some(s) => s,
            None => self.downloading_file_suffix(),
        };
        let auto_cat = self.auto_categorize_files_enabled();
        let rules = if auto_cat {
            self.file_categories_rules()
        } else {
            Vec::new()
        };
        let set_mtime = self.set_file_mtime_on_complete_enabled();

        if !is_bt {
            let current = task.shared.lock().unwrap().path.clone();
            if let Some(path) = current {
                let mut current_path = path;
                // ① 剥离下载中后缀（写入时带 suffix，完成后改回正式名）
                if !suffix.is_empty() {
                    if let Some(stripped) =
                        strip_download_suffix_from_path(&current_path, &suffix)
                    {
                        let target = unique_completed_path(&stripped);
                        match std::fs::rename(&current_path, &target) {
                            Ok(()) => {
                                cleanup_old_control_files(&current_path);
                                self.remember_task_path_move(task, &current_path, &target);
                                current_path = target;
                            }
                            Err(e) => {
                                tracing::warn!(
                                    gid = %task.gid,
                                    from = %current_path.display(),
                                    to = %target.display(),
                                    error = %e,
                                    "剥离下载中后缀重命名失败"
                                );
                            }
                        }
                    }
                }
                let _ = task.applied_download_suffix.lock().unwrap().take();
                // ② 自动分类
                if auto_cat && !rules.is_empty() {
                    if let Some(moved) = categorize_file_with_rules(&current_path, &rules) {
                        self.remember_task_path_move(task, &current_path, &moved);
                        current_path = moved;
                    }
                }
                // ③ 修改时间 = 完成时刻
                if set_mtime && !set_file_mtime_now(&current_path) {
                    tracing::warn!(
                        gid = %task.gid,
                        path = %current_path.display(),
                        "设置文件修改时间失败"
                    );
                }
            } else {
                let _ = task.applied_download_suffix.lock().unwrap().take();
            }
        } else {
            let single_file = !task
                .bt_meta
                .lock()
                .unwrap()
                .as_ref()
                .map(|m| m.info.multi_file)
                .unwrap_or(false);
            for path in self.completed_data_files(task) {
                if !path.exists() {
                    continue;
                }
                let original = path.clone();
                let mut current_path = path;
                if auto_cat && !rules.is_empty() {
                    if let Some(moved) = categorize_file_with_rules(&current_path, &rules) {
                        if single_file {
                            self.remember_task_path_move(task, &original, &moved);
                        }
                        current_path = moved;
                    }
                }
                if set_mtime && !set_file_mtime_now(&current_path) {
                    tracing::warn!(
                        gid = %task.gid,
                        path = %current_path.display(),
                        "设置文件修改时间失败"
                    );
                }
            }
        }

        // ④ 安全检测（启用时后台执行，不阻塞任务转完成）。
        // BT 进入做种时会先收尾一次、停止做种后还会再走到这里：已扫描过
        // 不再重复扫描。
        let already_scanned = task.security_scan.lock().unwrap().is_some();
        if !already_scanned {
            let scan_path = task.shared.lock().unwrap().path.clone();
            self.spawn_security_scan(task, scan_path);
        }
    }

    /// 启动后台安全扫描并把结果写入 `task.security_scan`（供 tellStatus 轮询）。
    fn spawn_security_scan(self: &Arc<Self>, task: &Arc<Task>, path: Option<PathBuf>) {
        let (enabled, tool, custom) = self.security_scan_options();
        if !enabled {
            *task.security_scan.lock().unwrap() = None;
            return;
        }
        let file_path = match path {
            Some(p) => p,
            None => {
                *task.security_scan.lock().unwrap() = Some(security_scan_result(
                    "failed",
                    "",
                    Some("file-not-found"),
                    None,
                    None,
                ));
                return;
            }
        };
        let display = file_path.to_string_lossy().to_string();
        *task.security_scan.lock().unwrap() =
            Some(security_scan_result("running", &display, None, None, None));
        let task_clone = task.clone();
        tokio::spawn(async move {
            let p = file_path.clone();
            let tool_for_task = tool.clone();
            let custom_for_task = custom.clone();
            let display_for_err = display.clone();
            let result = match tokio::task::spawn_blocking(move || {
                run_security_scan_command(&p, &tool_for_task, &custom_for_task)
            })
            .await
            {
                Ok(v) => v,
                Err(e) => security_scan_result(
                    "failed",
                    &display_for_err,
                    Some("process-error"),
                    None,
                    Some(e.to_string()),
                ),
            };
            *task_clone.security_scan.lock().unwrap() = Some(result);
            tracing::info!(gid = %task_clone.gid, "安全检测完成");
        });
    }

    fn resolve_path(&self, task: &Arc<Task>, probe: &xfer_http::Probe) -> PathBuf {
        // 暂停恢复：沿用已解析路径
        if let Some(p) = task.shared.lock().unwrap().path.clone() {
            return p;
        }
        let base_name = task
            .out
            .clone()
            .or_else(|| probe.filename.clone())
            .unwrap_or_else(|| "download".to_string());
        let continue_enabled = self.continue_enabled();
        // continue=false（设置页「断点续传」关闭）时即使服务器支持
        // Range 也强制重新下载：文件冲突按「重命名新文件」处理，
        // 已有文件保持不变（与 aria2 语义一致）。
        self.claim_path(task, base_name, |existing, _| {
            continue_enabled
                && probe.accepts_ranges
                && existing > 0
                && probe.total_len.is_none_or(|t| existing < t)
        })
    }

    /// HLS 任务的目标路径：默认文件名由**用户给出的清单地址**推导
    /// （末段去扩展名，通用名回退父目录名），扩展名按 fMP4 / TS 选择。
    ///
    /// 刻意不用最终变体地址（`plan.source`）：主清单会跳到
    /// `/1080p/index.m3u8` 这类目录，产物名会变成 `1080p.ts` 而不是
    /// 用户看到的那个名字。
    ///
    /// 同名文件只有在**存在分片控制文件**时才视为可续传；否则一律
    /// 重命名新文件——不能把别人完整的同名视频截断重写。
    fn resolve_playlist_path(
        &self,
        task: &Arc<Task>,
        plan: &xfer_http::PlaylistPlan,
        uri: &str,
    ) -> PathBuf {
        if let Some(p) = task.shared.lock().unwrap().path.clone() {
            return p;
        }
        let base_name = match task.out.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(out) => {
                let normalized = normalize_playlist_out(out, plan.fmp4);
                if normalized != out {
                    tracing::info!(
                        gid = %task.gid, from = out, to = %normalized,
                        "HLS 任务产物名按实际容器纠正扩展名"
                    );
                }
                normalized
            }
            None => xfer_http::playlist_default_filename(uri, plan.fmp4),
        };
        let continue_enabled = self.continue_enabled();
        self.claim_path(task, base_name, |existing, candidate| {
            continue_enabled
                && existing > 0
                && xfer_storage::ctrl_path(candidate).exists()
                && plan.total.is_none_or(|t| existing <= t)
        })
    }

    /// SFTP 任务的目标路径：显式 out 优先，否则用远端文件名。
    ///
    /// 同名文件只有在存在有效 SFTP 控制文件（且远端路径/大小一致）时才
    /// 就地续传；否则重命名新文件，避免覆盖别人完整的同名文件。
    fn resolve_sftp_path(&self, task: &Arc<Task>, probe: &xfer_sftp::SftpProbe) -> PathBuf {
        if let Some(p) = task
            .shared
            .lock()
            .unwrap()
            .path
            .clone()
            .filter(|p| !p.as_os_str().is_empty())
        {
            return p;
        }
        let base_name = task
            .out
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| probe.filename.clone());
        let continue_enabled = self.continue_enabled();
        self.claim_path(task, base_name, |_existing, candidate| {
            continue_enabled && xfer_sftp::can_resume(candidate, probe.size, &probe.remote_path)
        })
    }

    /// FLV 直播录制任务的目标路径：默认文件名由用户给出的地址推导
    /// （[`xfer_http::flv_default_filename`]：末段，扩展名归一为 `.flv`）。
    ///
    /// 显式 `out` 只有在**没有扩展名**时才补 `.flv`（用户点名要的名字
    /// 不动）；同名文件只有**存在 FLV 录制现场**时才视为可续录，否则
    /// 重命名新文件——不能把别人完整的同名视频截断重写。
    fn resolve_flv_path(&self, task: &Arc<Task>, uri: &str) -> PathBuf {
        if let Some(p) = task.shared.lock().unwrap().path.clone() {
            return p;
        }
        let base_name = match task.out.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(out) => normalize_flv_out(out),
            None => xfer_http::flv_default_filename(uri),
        };
        let continue_enabled = self.continue_enabled();
        self.claim_path(task, base_name, |existing, candidate| {
            continue_enabled && existing > 0 && xfer_storage::ctrl_path(candidate).exists()
        })
    }

    /// 占用一个不与磁盘/其他任务冲突的目标路径。
    ///
    /// `can_resume(existing, candidate)` 判定"同名文件是否可以就地续传"；
    /// 返回 false 且文件已存在 → 视为冲突，改用 `name.1.ext` 继续试。
    fn claim_path<F>(&self, task: &Arc<Task>, base_name: String, can_resume: F) -> PathBuf
    where
        F: Fn(u64, &Path) -> bool,
    {
        // 下载中文件后缀（`downloading-file-suffix`）：引擎落盘文件实际写到
        // `<正式名><suffix>`，完成收尾时再剥离回正式名。重名冲突按**正式名**
        // 判定（磁盘上已有的正式文件或正在写占用的文件名都算冲突）。
        let suffix = self.downloading_file_suffix();
        let mut n = 0usize;
        loop {
            let raw_name = if n == 0 {
                base_name.clone()
            } else {
                rename_with_counter(&base_name, n)
            };
            let (final_name, actual_name) = if suffix.is_empty() {
                (raw_name.clone(), raw_name.clone())
            } else if raw_name.len() > suffix.len() && raw_name.ends_with(suffix.as_str()) {
                // 旧调用方把后缀拼进了 out：不重复叠加，完成时剥掉
                (raw_name[..raw_name.len() - suffix.len()].to_string(), raw_name.clone())
            } else {
                (raw_name.clone(), format!("{raw_name}{suffix}"))
            };
            let final_path = task.dir.join(&final_name);
            let candidate = task.dir.join(&actual_name);
            let existing = existing_len(&candidate);
            let final_exists = candidate != final_path && existing_len(&final_path) > 0;
            let disk_conflict = final_exists || (!can_resume(existing, &candidate) && existing > 0);
            let claimed = {
                let mut inner = self.inner.lock().unwrap();
                let claimed = inner.claims.contains(&candidate)
                    || (candidate != final_path && inner.claims.contains(&final_path));
                if !claimed && !disk_conflict {
                    inner.claims.insert(candidate.clone());
                }
                claimed
            };
            if !claimed && !disk_conflict {
                let mut sh = task.shared.lock().unwrap();
                sh.path = Some(candidate.clone());
                sh.filename = Some(actual_name.clone());
                drop(sh);
                *task.applied_download_suffix.lock().unwrap() =
                    if actual_name != final_name {
                        Some(suffix.clone())
                    } else {
                        None
                    };
                return candidate;
            }
            n += 1;
        }
    }

    // ------------------------------------------------------------------
    // 全局选项
    // ------------------------------------------------------------------

    pub fn change_global_option(self: &Arc<Self>, options: &Value) -> Result<(), String> {
        let Some(opts) = options.as_object() else {
            return Err("options 必须是对象".into());
        };
        let mut inner = self.inner.lock().unwrap();
        let mut rate_changed = false;
        let mut bt_modes_changed = false;
        let mut seed_time_changed = false;
        let mut client_changed = false;
        // bt-trackers：全量替换语义（应用端每次推送完整列表），
        // 原始值可能是数组或换行/逗号分隔的字符串，需在字符串化前处理
        let mut tracker_replace: Option<Vec<String>> = None;
        // bt-ip-ban-list：永久封禁名单的全量替换（应用端 BT IP 封禁偏好）
        let mut ban_replace: Option<Vec<String>> = None;
        for (k, v) in opts {
            if k == "bt-trackers" {
                let list: Vec<String> = match v {
                    Value::Array(a) => a
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                    Value::String(s) => s
                        .split(|c| c == '\n' || c == ',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                    _ => return Err("bt-trackers 必须是字符串数组".into()),
                };
                tracker_replace = Some(list);
                continue;
            }
            if k == "bt-ip-ban-list" {
                let list: Vec<String> = match v {
                    Value::Array(a) => a
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                    Value::String(s) => s
                        .split(|c| c == '\n' || c == ',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect(),
                    _ => return Err("bt-ip-ban-list 必须是 IP 数组".into()),
                };
                for ip in &list {
                    if ip.parse::<IpAddr>().is_err() {
                        return Err(format!("bt-ip-ban-list 含非法 IP: {ip}"));
                    }
                }
                ban_replace = Some(list);
                continue;
            }
            if k == "auto-update-trackers" {
                // 订阅自动更新开关（布尔语义，"false"/"0" 均视为关闭）
                inner.auto_update_trackers = match v {
                    Value::Bool(b) => *b,
                    Value::String(s) => s != "false" && s != "0",
                    Value::Null => false,
                    _ => v.to_string() != "false" && v.to_string() != "0",
                };
                continue;
            }
            if k == "github-mirror-urls" {
                // GitHub 镜像列表：数组或文本（换行/逗号/JSON），归一为 host
                // 后按换行存盘（前端展示与启动参数读取同一份）。
                let hosts: Vec<String> = match v {
                    Value::Array(a) => a
                        .iter()
                        .filter_map(Value::as_str)
                        .map(normalize_mirror_host)
                        .filter(|s| !s.is_empty())
                        .collect(),
                    Value::String(s) => parse_github_mirror_hosts(s),
                    _ => {
                        tracing::warn!(option = %k, "github-mirror-urls 必须是数组或字符串，已忽略该键");
                        continue;
                    }
                };
                inner.global_options.insert(k.clone(), hosts.join("\n"));
                continue;
            }
            if k == "file-categories" {
                // 文件分类规则：前端下发 JSON 字符串（或对象），原样落盘；
                // 非法 JSON 告警跳过，不拖垮整批 changeOptions。
                let text = match v {
                    Value::String(s) => s.clone(),
                    Value::Object(_) => v.to_string(),
                    _ => {
                        tracing::warn!(option = %k, "file-categories 必须是 JSON 对象或字符串，已忽略该键");
                        continue;
                    }
                };
                if serde_json::from_str::<Value>(text.trim()).is_err() {
                    tracing::warn!(option = %k, "file-categories JSON 解析失败，已忽略该键");
                    continue;
                }
                inner.global_options.insert(k.clone(), text);
                continue;
            }
            let v = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            if k == "max-concurrent-downloads" {
                if let Ok(n) = v.parse::<usize>() {
                    inner.max_concurrent = n.max(1);
                }
            } else if k == "dir" {
                // 运行时改目录：仅影响后续新增任务，已入队任务保持原目录。
                if !v.is_empty() {
                    inner.download_dir = normalize_dir(&v);
                }
            } else if matches!(
                k.as_str(),
                "max-overall-download-limit" | "max-overall-upload-limit"
            ) {
                // 全局限速（bytes/s，0 = 不限制）：接受 aria2 风格值
                // （纯整数或 K/M/G 后缀，如 "1M"/"512K"），校验后存储
                // 并立即下发到活动 BT 引擎与 HTTP 共享限速器。
                // 非法值降级为告警并跳过该键：避免单键错误中断整批
                // changeOptions，导致其余设置项全部失效。
                match parse_size_bytes(&v) {
                    Some(_) => rate_changed = true,
                    None => {
                        tracing::warn!(option = %k, value = %v, "限速值无效，已忽略该键");
                        continue;
                    }
                }
            } else if k == "bt-encryption" {
                // 加密模式：adaptive（优先加密）/ force（强制）/ plain（仅明文）
                // 非法值告警跳过，不中断整批（语义同上）
                if xfer_bt::EncryptionMode::parse(&v).is_none() {
                    tracing::warn!(value = %v, "bt-encryption 取值无效，已忽略该键");
                    continue;
                }
                bt_modes_changed = true;
            } else if k == "bt-protocol" {
                // 传输协议：tcp+utp / tcp / utp（uTP 就绪前切 utp 会被引擎拒绝）
                if xfer_bt::BtProtocol::parse(&v).is_none() {
                    tracing::warn!(value = %v, "bt-protocol 取值无效，已忽略该键");
                    continue;
                }
                bt_modes_changed = true;
            } else if k == "bt-listen-port" || k == "dht-listen-port" {
                // BT/DHT 监听端口：0 = 系统分配；存储后在下载时生效
                if v.trim().parse::<u16>().is_err() {
                    tracing::warn!(option = %k, value = %v, "端口号无效，已忽略该键");
                    continue;
                }
            } else if matches!(
                k.as_str(),
                "split"
                    | "max-connection-per-server"
                    | "min-split-size"
                    | "bt-max-peers"
                    | "bt-adaptive"
                    | "bt-seed-mode"
                    | "bt-seed-ratio"
                    | "bt-seed-time"
                    | "bt-enable-lpd"
                    | "bt-port-mapping"
                    | "enable-dht"
                    | "enable-dht6"
                    | "enable-peer-exchange"
                    | "bt-save-metadata"
                    | "bt-load-saved-metadata"
                    | "disk-cache"
                    | "continue"
                    | "user-agent"
                    | "all-proxy"
                    | "no-proxy"
                    | "hls-variant"
                    | "hls-probe-size"
                    | "hls-segment-retries"
                    | "hls-concurrency"
                    | "hls-write-mode"
                    | "hls-live-stall-timeout"
                    | "flv-live-stall-timeout"
                    | "downloading-file-suffix"
                    | "auto-categorize-files"
                    | "set-file-mtime-on-complete"
                    | "enable-security-scan"
                    | "security-scan-tool"
                    | "custom-security-scan-path"
                    | "use-github-mirror"
                    | "task-priority-enabled"
            ) {
                // HTTP 分片参数 / BT 连接参数 / BT 做种配置 / 网络发现开关
                // / 磁力存种子 / 磁盘缓存 / HTTP 续传与客户端配置 / HLS
                // 选流与分片参数：存储后在下载时生效
                // （user-agent/all-proxy 变更时重建 HTTP 客户端）
                if k == "bt-seed-time" && v.trim().parse::<u64>().is_err() {
                    tracing::warn!(value = %v, "bt-seed-time 取值无效（应为分钟数），已忽略该键");
                    continue;
                }
                if k == "hls-concurrency" {
                    // 1..=64（引擎内部上限）；**空串 = 自动** —— 恢复默认由
                    // 「显式设置过的 split / max-connection-per-server」推导，
                    // 不能当成非法值跳过（跳过会让旧值留在配置里）。
                    let t = v.trim();
                    let ok = t.is_empty()
                        || t.parse::<usize>()
                            .map(|n| (1..=64).contains(&n))
                            .unwrap_or(false);
                    if !ok {
                        tracing::warn!(value = %v, "hls-concurrency 取值无效（应为 1-64 或留空），已忽略该键");
                        continue;
                    }
                }
                if k == "hls-write-mode" {
                    let m = v.trim().to_ascii_lowercase();
                    // 空串 = 恢复默认（乱序落盘）
                    if !m.is_empty() && !matches!(m.as_str(), "unordered" | "ordered") {
                        tracing::warn!(value = %v, "hls-write-mode 取值无效（应为 unordered / ordered 或留空），已忽略该键");
                        continue;
                    }
                }
                if k == "hls-live-stall-timeout" {
                    // 直播录制的停滞判定（秒）；空串 = 恢复默认（120 秒），
                    // 0 合法 = 不按停滞自动收尾（一直录到 ENDLIST / 持续不可用）
                    let t = v.trim();
                    if !t.is_empty() && t.parse::<u64>().is_err() {
                        tracing::warn!(value = %v, "hls-live-stall-timeout 取值无效（应为秒数或留空），已忽略该键");
                        continue;
                    }
                }
                if k == "flv-live-stall-timeout" {
                    // FLV 直播录制的停滞判定（秒）；空串 = 恢复默认（60 秒），
                    // 0 合法 = 不按停滞自动收尾（一直录到地址下线 / 用户暂停）
                    let t = v.trim();
                    if !t.is_empty() && t.parse::<u64>().is_err() {
                        tracing::warn!(value = %v, "flv-live-stall-timeout 取值无效（应为秒数或留空），已忽略该键");
                        continue;
                    }
                }
                if k == "disk-cache" && parse_size_bytes(&v).is_none() {
                    tracing::warn!(value = %v, "disk-cache 取值无效（应为字节数或 K/M/G 后缀），已忽略该键");
                    continue;
                }
                if k == "downloading-file-suffix" {
                    let cleaned = sanitize_download_suffix(&v);
                    if cleaned != v.trim() {
                        tracing::warn!(value = %v, "downloading-file-suffix 含非法字符，已按禁用处理");
                        inner.global_options.insert(k.clone(), cleaned);
                        continue;
                    }
                    inner.global_options.insert(k.clone(), cleaned);
                    continue;
                }
                if matches!(
                    k.as_str(),
                    "auto-categorize-files"
                        | "set-file-mtime-on-complete"
                        | "enable-security-scan"
                        | "use-github-mirror"
                        | "task-priority-enabled"
                ) && !matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "false" | "1" | "0" | "yes" | "no" | "on" | "off"
                ) {
                    tracing::warn!(option = %k, value = %v, "布尔选项取值无效，已忽略该键");
                    continue;
                }
                if k == "security-scan-tool"
                    && !matches!(v.trim().to_ascii_lowercase().as_str(), "system" | "custom")
                {
                    tracing::warn!(value = %v, "security-scan-tool 取值无效（应为 system/custom），已忽略该键");
                    continue;
                }
                if k == "bt-seed-time" {
                    seed_time_changed = true;
                }
                if k == "user-agent" || k == "all-proxy" || k == "no-proxy" {
                    client_changed = true;
                }
            } else {
                tracing::debug!(option = %k, "全局选项暂未支持，已忽略");
            }
            inner.global_options.insert(k.clone(), v);
        }
        drop(inner);
        // 全量替换全局 tracker：与 add/remove_global_tracker 相同的
        // 增量语义（新增注入活动任务与引擎，移除从任务同步剔除）
        if let Some(list) = tracker_replace {
            let (added, removed): (Vec<String>, Vec<String>) = {
                let mut inner = self.inner.lock().unwrap();
                let old: std::collections::HashSet<&String> =
                    inner.global_trackers.iter().collect();
                let new: std::collections::HashSet<&String> = list.iter().collect();
                let removed: Vec<String> = inner
                    .global_trackers
                    .iter()
                    .filter(|t| !new.contains(*t))
                    .cloned()
                    .collect();
                let added: Vec<String> =
                    list.iter().filter(|t| !old.contains(*t)).cloned().collect();
                inner.global_trackers = list;
                for url in &added {
                    inner
                        .tracker_sources
                        .entry(url.clone())
                        .or_default()
                        .insert("manual".into());
                }
                for url in &removed {
                    inner.tracker_sources.remove(url);
                }
                (added, removed)
            };
            if !added.is_empty() {
                self.apply_tracker_delta(&added, &[]);
            }
            if !removed.is_empty() {
                // 从所有非终态 BT 任务的 tracker 列表剔除
                let tasks: Vec<Arc<Task>> = {
                    let inner = self.inner.lock().unwrap();
                    inner
                        .tasks
                        .values()
                        .filter(|t| {
                            !t.status().is_terminal()
                                && (t.bt_meta.lock().unwrap().is_some()
                                    || t.bt_info_hash.lock().unwrap().is_some())
                        })
                        .cloned()
                        .collect()
                };
                for task in tasks {
                    let mut bt = task.bt_trackers.lock().unwrap();
                    bt.retain(|t| !removed.contains(t));
                }
            }
            tracing::info!(
                added = added.len(),
                removed = removed.len(),
                "全局 tracker 列表已全量更新"
            );
        }
        // 全量替换永久封禁名单：新增条目永久封禁，被移除的旧永久条目
        // 解封（限时封禁不受影响）；即时下发活动引擎
        if let Some(list) = ban_replace {
            let parsed: Vec<IpAddr> = list.iter().filter_map(|s| s.parse().ok()).collect();
            let parsed_set: std::collections::HashSet<IpAddr> = parsed.iter().copied().collect();
            {
                let mut inner = self.inner.lock().unwrap();
                inner
                    .bt_bans
                    .retain(|ip, e| !(e.expires.is_none() && !parsed_set.contains(ip)));
                for ip in &parsed {
                    inner.bt_bans.insert(
                        *ip,
                        BtBanEntry {
                            expires: None,
                            manual: false,
                            reason: "ban_list",
                            client: String::new(),
                        },
                    );
                }
            }
            self.apply_bans_to_running();
            tracing::info!(count = parsed.len(), "全局 BT IP 封禁名单已全量更新");
        }
        if rate_changed {
            self.apply_rate_limits();
        }
        if bt_modes_changed {
            self.apply_bt_modes()?;
        }
        if seed_time_changed {
            self.apply_seed_time();
        }
        // HTTP 客户端配置（user-agent / all-proxy / no-proxy）变更：重建
        // 客户端，后续新连接（含 tracker 订阅）即用新配置；进行中的连接
        // 不受影响（reqwest 连接池按需复用）。
        if client_changed {
            self.rebuild_http_client();
        }
        self.kick();
        self.save_session_now();
        Ok(())
    }

    /// 把当前全局 `bt-seed-time`（分钟）热下发到所有活动 BT 引擎，
    /// 使已处于做种 / 即将完成下载的任务也按新时长计时。
    fn apply_seed_time(&self) {
        let secs = self.bt_seed_time_minutes().saturating_mul(60);
        for engine in self.bt_engines.lock().unwrap().values() {
            engine.set_seed_duration(secs);
        }
    }

    /// 读取全局限速配置（下载/上传，bytes/s，0 = 不限制；缺失 = 0）。
    fn rate_limits(&self) -> (u64, u64) {
        let inner = self.inner.lock().unwrap();
        let dl = inner
            .global_options
            .get("max-overall-download-limit")
            .and_then(|v| parse_size_bytes(v))
            .unwrap_or(0);
        let ul = inner
            .global_options
            .get("max-overall-upload-limit")
            .and_then(|v| parse_size_bytes(v))
            .unwrap_or(0);
        (dl, ul)
    }

    /// 将当前全局限速下发到所有活动 BT 引擎与 HTTP 共享限速器
    /// （运行时立即生效）。任务级限速在 [`Self::apply_task_rate_limits`]
    /// 中与全局值合成，全局变更后逐任务重新同步。
    fn apply_rate_limits(&self) {
        let tasks: Vec<Arc<Task>> = self.inner.lock().unwrap().tasks.values().cloned().collect();
        for t in tasks {
            self.apply_task_rate_limits(&t);
        }
    }

    /// 把某任务的实际生效限速（单任务优先覆盖，未设置跟随全局）同步到
    /// 该任务的 HTTP 限速器与活动 BT 引擎。任务无活动传输路径时为
    /// 无操作（下次启动时会在驱动入口重新同步）。
    /// 全局变更经 [`Self::apply_rate_limits`] 逐任务重新同步。
    fn apply_task_rate_limits(&self, task: &Arc<Task>) {
        let (gdl, gul) = self.rate_limits();
        let eff_dl = eff_limit(task.task_dl_limit.load(Ordering::Relaxed), gdl);
        let eff_ul = eff_limit(task.task_ul_limit.load(Ordering::Relaxed), gul);
        task.http_task_limiter().set_rate(eff_dl);
        if let Some(engine) = self.bt_engines.lock().unwrap().get(&task.gid) {
            engine.set_rate_limits(eff_dl, eff_ul);
        }
    }

    /// 把当前全局 `bt-encryption` / `bt-protocol` 热下发到所有活动 BT 引擎。
    /// 引擎拒绝时（如 uTP 未就绪却切 utp）返回错误，选项本身已保存。
    fn apply_bt_modes(&self) -> Result<(), String> {
        let (encryption, protocol) = {
            let g = self.inner.lock().unwrap().global_options.clone();
            (
                g.get("bt-encryption")
                    .and_then(|v| xfer_bt::EncryptionMode::parse(v)),
                g.get("bt-protocol")
                    .and_then(|v| xfer_bt::BtProtocol::parse(v)),
            )
        };
        if encryption.is_none() && protocol.is_none() {
            return Ok(());
        }
        for engine in self.bt_engines.lock().unwrap().values() {
            engine.set_bt_modes(encryption, protocol)?;
        }
        Ok(())
    }

    pub fn get_global_option(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        let mut m = serde_json::Map::new();
        for (k, v) in &inner.global_options {
            m.insert(k.clone(), Value::String(v.clone()));
        }
        m.insert(
            "max-concurrent-downloads".into(),
            Value::String(inner.max_concurrent.to_string()),
        );
        m.insert(
            "dir".into(),
            Value::String(inner.download_dir.to_string_lossy().into()),
        );
        // 预分配连接数（split）：TUI 设置页显示与编辑
        let split_val = inner
            .global_options
            .get("split")
            .cloned()
            .unwrap_or_else(|| DEFAULT_SPLIT_CONNECTIONS.to_string());
        m.insert("split".into(), Value::String(split_val));
        // BT 预分配连接数（bt-max-peers）：与 HTTP split 独立，TUI 设置页显示与编辑
        let bt_peers_val = inner
            .global_options
            .get("bt-max-peers")
            .cloned()
            .unwrap_or_else(|| DEFAULT_BT_MAX_PEERS.to_string());
        m.insert("bt-max-peers".into(), Value::String(bt_peers_val));
        // BT 智能调度开关
        let bt_adaptive = inner
            .global_options
            .get("bt-adaptive")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(true);
        m.insert("bt-adaptive".into(), Value::String(bt_adaptive.to_string()));
        // BT 做种模式：完成后是否自动进入做种（true/false）
        let bt_seed_mode = inner
            .global_options
            .get("bt-seed-mode")
            .map(|v| v != "false" && v != "0")
            .unwrap_or(false);
        m.insert(
            "bt-seed-mode".into(),
            Value::String(bt_seed_mode.to_string()),
        );
        // BT 做种分享率上限（0 = 不限/持续做种到手动停止）
        let bt_seed_ratio = inner
            .global_options
            .get("bt-seed-ratio")
            .cloned()
            .unwrap_or_else(|| "0".to_string());
        m.insert("bt-seed-ratio".into(), Value::String(bt_seed_ratio));
        // BT/DHT 监听端口（0 = 系统分配）
        let bt_listen_port = inner
            .global_options
            .get("bt-listen-port")
            .cloned()
            .unwrap_or_else(|| "0".to_string());
        m.insert("bt-listen-port".into(), Value::String(bt_listen_port));
        let dht_listen_port = inner
            .global_options
            .get("dht-listen-port")
            .cloned()
            .unwrap_or_else(|| "0".to_string());
        m.insert("dht-listen-port".into(), Value::String(dht_listen_port));
        // 发现渠道开关：DHT / DHT6 / PEX / LSD 本地发现 / UPnP-NAT-PMP（默认开）
        let on_opt = |key: &str, default: bool| {
            inner
                .global_options
                .get(key)
                .map(|v| v != "false" && v != "0")
                .unwrap_or(default)
        };
        m.insert(
            "enable-dht".into(),
            Value::String(on_opt("enable-dht", true).to_string()),
        );
        m.insert(
            "enable-dht6".into(),
            Value::String(on_opt("enable-dht6", false).to_string()),
        );
        m.insert(
            "enable-peer-exchange".into(),
            Value::String(on_opt("enable-peer-exchange", true).to_string()),
        );
        m.insert(
            "bt-enable-lpd".into(),
            Value::String(on_opt("bt-enable-lpd", true).to_string()),
        );
        m.insert(
            "bt-port-mapping".into(),
            Value::String(on_opt("bt-port-mapping", true).to_string()),
        );
        // 任务优先性开关（默认开启；关闭后调度与连接分配忽略任务优先度）
        m.insert(
            "task-priority-enabled".into(),
            Value::String(on_opt("task-priority-enabled", true).to_string()),
        );
        // 磁盘缓存（字节；默认 0 = 关闭）与磁力存/载种子（默认关）
        m.insert(
            "disk-cache".into(),
            Value::String(
                inner
                    .global_options
                    .get("disk-cache")
                    .cloned()
                    .unwrap_or_else(|| "0".to_string()),
            ),
        );
        m.insert(
            "bt-save-metadata".into(),
            Value::String(on_opt("bt-save-metadata", false).to_string()),
        );
        m.insert(
            "bt-load-saved-metadata".into(),
            Value::String(on_opt("bt-load-saved-metadata", false).to_string()),
        );
        // HTTP 续传开关 / 客户端配置（UA / 代理）
        m.insert(
            "continue".into(),
            Value::String(on_opt("continue", true).to_string()),
        );
        m.insert(
            "user-agent".into(),
            Value::String(
                inner
                    .global_options
                    .get("user-agent")
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        m.insert(
            "all-proxy".into(),
            Value::String(
                inner
                    .global_options
                    .get("all-proxy")
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        m.insert(
            "no-proxy".into(),
            Value::String(
                inner
                    .global_options
                    .get("no-proxy")
                    .cloned()
                    .unwrap_or_default(),
            ),
        );
        // 全局 BT tracker 服务器列表
        m.insert(
            "bt-trackers".into(),
            Value::Array(
                inner
                    .global_trackers
                    .iter()
                    .map(|t| Value::String(t.clone()))
                    .collect(),
            ),
        );
        // Tracker 订阅源
        m.insert(
            "tracker-subscriptions".into(),
            serde_json::to_value(&inner.tracker_subscriptions).unwrap_or(Value::Array(vec![])),
        );
        m.insert(
            "auto-update-trackers".into(),
            Value::Bool(inner.auto_update_trackers),
        );
        if let Some(p) = &inner.session {
            m.insert(
                "session-path".into(),
                Value::String(p.to_string_lossy().into()),
            );
        }
        Value::Object(m)
    }
    // ------------------------------------------------------------------
    // 任务附加信息查询与维护
    // ------------------------------------------------------------------

    pub fn get_files(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        Ok(status_json(&task)
            .get("files")
            .cloned()
            .unwrap_or_else(|| Value::Array(vec![])))
    }

    /// 添加任务前预览已有数据（原生 task.previewBt）。
    ///
    /// 参数：`torrent`（.torrent base64）或 `magnet`（磁力链接）+ 可选 `dir`。
    /// 磁力链接优先读目标目录里保存的 `<infohash>.torrent`，其次复用仍在
    /// 任务列表里的同 info_hash 元数据；两者都没有时返回
    /// `state=no-metadata`（添加阶段无法凭空拿到文件布局）。
    ///
    /// 有已有数据时返回 `state=verifying` 并在后台逐片校验，前端用同一参数
    /// 轮询即可取到 `state=done` 的结果。
    pub fn preview_bt(self: &Arc<Self>, options: &Value) -> Result<Value, String> {
        let opts = options.as_object().cloned().unwrap_or_default();
        let dir = match opts.get("dir").and_then(Value::as_str) {
            Some(d) if !d.trim().is_empty() => normalize_dir(d),
            _ => self.inner.lock().unwrap().download_dir.clone(),
        };
        let meta = if let Some(b64) = opts.get("torrent").and_then(Value::as_str) {
            use base64::Engine;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(b64.trim())
                .map_err(|e| format!("torrent base64 解码失败: {e}"))?;
            parse_torrent(&bytes).map_err(|e| format!("torrent 解析失败: {e}"))?
        } else if let Some(magnet) = opts.get("magnet").and_then(Value::as_str) {
            let m = parse_magnet(magnet.trim()).map_err(|e| format!("磁力链接解析失败: {e}"))?;
            match xfer_bt::load_saved_torrent(&dir, &m.info_hash)
                .or_else(|| self.find_bt_meta_by_hash(&m.info_hash))
            {
                Some(meta) => meta,
                None => {
                    return Ok(json!({
                        "state": "no-metadata",
                        "hasMetadata": false,
                        "infoHash": hex::encode(m.info_hash),
                    }))
                }
            }
        } else {
            return Err("参数 torrent 或 magnet 缺失".into());
        };

        if !xfer_bt::torrent_has_existing_data(&dir, &meta) {
            return Ok(preview_done_json(&meta, None));
        }

        let key = format!("{}|{}", dir.display(), hex::encode(meta.info_hash));
        let progress = Arc::new(xfer_bt::VerifyProgress::default());
        {
            let mut jobs = self.preview_jobs.lock().unwrap();
            jobs.retain(|_, job| match &job.state {
                PreviewJobState::Running(_) => true,
                _ => job.updated.elapsed() < Duration::from_secs(300),
            });
            if let Some(job) = jobs.get(&key) {
                return Ok(match &job.state {
                    PreviewJobState::Running(progress) => {
                        preview_verifying_json(&meta, progress.snapshot())
                    }
                    PreviewJobState::Done(done) => done.json.clone(),
                    PreviewJobState::Failed(e) => {
                        json!({"state": "error", "hasMetadata": true, "error": e})
                    }
                });
            }
            jobs.insert(
                key.clone(),
                PreviewJob {
                    state: PreviewJobState::Running(progress.clone()),
                    updated: Instant::now(),
                },
            );
        }

        let jobs = self.preview_jobs.clone();
        let sem = self.preview_sem.clone();
        let check_dir = dir.clone();
        let check_meta = meta.clone();
        let result_meta = meta.clone();
        let check_progress = progress.clone();
        tokio::spawn(async move {
            let _permit = sem.acquire().await;
            let check = tokio::task::spawn_blocking(move || {
                xfer_bt::preview_existing_data(&check_dir, &check_meta, Some(&check_progress))
            })
            .await;
            let state = match check {
                Ok(preview) => {
                    let json = preview_done_json(&result_meta, Some(&preview));
                    PreviewJobState::Done(PreviewDone {
                        json,
                        verified_bitfield: preview.verified_bitfield,
                    })
                }
                Err(e) => PreviewJobState::Failed(format!("已有数据校验失败: {e}")),
            };
            if let Some(job) = jobs.lock().unwrap().get_mut(&key) {
                job.state = state;
                job.updated = Instant::now();
            }
        });

        Ok(preview_verifying_json(&meta, progress.snapshot()))
    }

    /// 按 info_hash 从仍在任务列表里的 BT 任务复用元数据（磁力预览兜底）。
    fn find_bt_meta_by_hash(&self, hash: &[u8; 20]) -> Option<TorrentMeta> {
        let tasks: Vec<Arc<Task>> = self.inner.lock().unwrap().tasks.values().cloned().collect();
        for task in tasks {
            let meta = task.bt_meta.lock().unwrap().clone();
            if let Some(meta) = meta {
                if meta.info_hash == *hash {
                    return Some((*meta).clone());
                }
            }
        }
        None
    }

    /// 单任务文件校验（原生 task.verifyFiles）。
    ///
    /// 下载完成后的完整性检查在引擎侧执行：存在性 / 大小 / 哈希（流式），
    /// 前端只负责交互（发起、提示、复制结果）。语义与旧前端实现一致：
    /// - 任一文件缺失 → status = "missing"（不再继续哈希）；
    /// - 任一文件大小与期望不符（期望 > 0 才检查）→ status = "sizeMismatch"；
    /// - 其余 → status = "ok"；algorithm = "size" 时不做哈希。
    /// `hashes[].path` 为展示用路径（BT 多文件为 "目录名/相对路径"），
    /// 绝对路径仅用于引擎本地读盘，不回传。
    ///
    /// 注意：包含阻塞 I/O 与哈希计算，调用方（RPC）需置于
    /// `tokio::task::block_in_place` 中。
    pub fn verify_task_files(&self, gid: &Gid, algorithm: &str) -> Result<Value, String> {
        enum Algo {
            Size,
            Hash(HashAlgo),
        }
        let algo = if algorithm.eq_ignore_ascii_case("size") {
            Algo::Size
        } else {
            Algo::Hash(
                HashAlgo::parse(algorithm)
                    .ok_or_else(|| format!("不支持的校验算法: {algorithm}"))?,
            )
        };

        let task = self.task_of(gid)?;
        let s = snapshot(&task);
        let sel = task.selected_files.lock().unwrap().clone();
        let is_selected = |i: usize| match &sel {
            None => true,
            Some(v) => v.contains(&i),
        };
        let dir = PathBuf::from(&s.dir);

        // (展示路径, 本地绝对路径, 期望大小)
        let entries: Vec<(String, PathBuf, u64)> =
            if let Some(meta) = &*task.bt_meta.lock().unwrap() {
                meta.info
                    .files
                    .iter()
                    .enumerate()
                    // 未选择的文件不属于本次下载，不参与校验
                    .filter(|(i, _)| is_selected(*i))
                    .map(|(_, f)| {
                        let label = meta.info.file_rel_path(f);
                        let abs = if Path::new(&label).is_absolute() {
                            PathBuf::from(&label)
                        } else {
                            dir.join(&label)
                        };
                        (label, abs, f.length)
                    })
                    .collect()
            } else {
                let label = s.path.clone();
                let abs = if Path::new(&label).is_absolute() {
                    PathBuf::from(&label)
                } else {
                    dir.join(&label)
                };
                vec![(label, abs, s.file_len)]
            };
        if entries.is_empty() {
            return Err("任务没有可校验的文件".into());
        }

        let mut missing: Vec<String> = Vec::new();
        let mut mismatched: Vec<String> = Vec::new();
        for (label, abs, expected) in &entries {
            let Ok(st) = std::fs::metadata(abs) else {
                missing.push(label.clone());
                continue;
            };
            if *expected > 0 && st.len() != *expected {
                mismatched.push(label.clone());
            }
        }
        let status = if !missing.is_empty() {
            "missing"
        } else if !mismatched.is_empty() {
            "sizeMismatch"
        } else {
            "ok"
        };

        let mut hashes: Vec<Value> = Vec::new();
        if status == "ok" {
            if let Algo::Hash(h) = algo {
                for (label, abs, _) in &entries {
                    let digest = file_digest_hex(abs, h)
                        .map_err(|e| format!("计算哈希失败（{label}）: {e}"))?;
                    hashes.push(json!({ "path": label, "digest": digest }));
                }
            }
        }

        Ok(json!({
            "status": status,
            "count": entries.len(),
            "missing": missing,
            "mismatched": mismatched,
            "hashes": hashes,
        }))
    }

    pub fn get_uris(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        Ok(status_json(&task)["files"][0]
            .get("uris")
            .cloned()
            .unwrap_or_else(|| Value::Array(vec![])))
    }

    /// BT 任务当前连接的 peer 列表（原生 task.getPeers）。
    pub fn get_peers(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        if task.bt_meta.lock().unwrap().is_none() && task.bt_info_hash.lock().unwrap().is_none() {
            return Err("非 BT 任务，无 peer 信息".into());
        }
        // 任务已结束（完成/失败/移除）：节点连接已断开，不再返回上一轮
        // 快照与全局封禁名单，详情页节点列表应为空。
        if matches!(
            task.status(),
            Status::Complete | Status::Error | Status::Removed
        ) {
            return Ok(Value::Array(vec![]));
        }
        let peers = task.bt_peers.lock().unwrap();
        let arr: Vec<Value> = peers
            .iter()
            .map(|p| {
                json!({
                    "addr": p.addr,
                    "peerId": p.peer_id,
                    "client": p.client,
                    "source": p.source.as_str(),
                    "choked": p.choked,
                    "interested": p.interested,
                    "seed": p.seed,
                    "downloaded": p.downloaded,
                    "connected": p.connected,
                    "encrypted": p.encrypted,
                    "uploaded": p.uploaded,
                    "protocol": p.protocol,
                    "connectedSecs": p.connected_secs,
                    "progress": p.progress,
                    "bitfield": p.bitfield,
                    "inFlight": p.in_flight,
                    "pipeline": p.pipeline,
                    "downSpeed": p.down_speed,
                    "upSpeed": p.up_speed,
                    "tcpFails": p.tcp_fails,
                    "utpFails": p.utp_fails,
                    "udpFails": p.udp_fails,
                    "attempting": p.attempting,
                })
            })
            .collect();
        // 全局封禁名单（banned 分组）：封禁按 IP 记录、无端口，因此
        // `addr` 只有地址、`port` 留空由界面按「无端口」渲染。
        // 一次 getPeers 同时给出在线/尝试中/已断开/已封禁四类。
        let mut arr = arr;
        for (ip, remaining, manual, reason, client) in self.banned_peer_list() {
            arr.push(json!({
                "addr": ip.to_string(),
                "client": client,
                "connected": false,
                "banned": true,
                "attempting": false,
                "remainingSecs": remaining,
                "source": if manual { "manual" } else { "auto" },
                "banReason": reason,
                "tcpFails": 0,
                "utpFails": 0,
                "udpFails": 0,
            }));
        }
        Ok(Value::Array(arr))
    }

    /// 设置任务的文件选择（磁力解析流程：用户勾选要下载的文件）。
    ///
    /// - BT 任务文件数来自元信息；HTTP/HTTPS 单文件任务恒为 1（仅
    ///   持久化选择状态，无多文件布局）；磁力元数据未就绪时报错；
    /// - 索引越界自动过滤，去重排序；
    /// - BT 运行中引擎实时热生效（重算所需片位图与总量）；
    /// - 暂停/等待中的任务在下次启动（unpause/调度）时生效。
    ///
    /// 索引为 `files[].index - 1`（0 起算的文件序号）。
    pub fn select_files(&self, gid: &Gid, indices: &[usize]) -> Result<(), String> {
        let task = self.task_of(gid)?;
        let count = match task
            .bt_meta
            .lock()
            .unwrap()
            .as_ref()
            .map(|m| m.info.files.len())
        {
            Some(c) => c,
            None if task.bt_info_hash.lock().unwrap().is_some() => {
                return Err("文件列表未就绪（磁力元数据解析中）".to_string());
            }
            // 非 BT 任务（HTTP/HTTPS）：单文件布局
            None => 1,
        };
        let mut sel: Vec<usize> = indices.iter().copied().filter(|i| *i < count).collect();
        sel.sort_unstable();
        sel.dedup();
        if sel.is_empty() {
            return Err("至少选择一个文件".into());
        }
        *task.selected_files.lock().unwrap() = Some(sel.clone());
        // 分母立即收缩到**所选文件的内容长度**（排除 padding）：
        // 「选择文件」发生在引擎暂停期间（磁力等待勾选 / 种子文件选文件），
        // 到引擎重启并接管可能还要几秒；这段时间界面若继续用「全部文件」
        // 当分母，进度会明显偏低甚至看着不动。引擎启动后会用它自己的
        // `selected_length` 覆盖同一个值，两处同源、不会来回跳。
        if let Some(total) = task
            .bt_meta
            .lock()
            .unwrap()
            .as_ref()
            .map(|m| m.info.selected_content_length(Some(&sel)))
        {
            let mut sh = task.shared.lock().unwrap();
            sh.total_len = Some(total);
            sh.file_len = total;
        }
        // 选择完成：解除磁力解析流程的等待标记。该标记只在"元数据就绪
        // 但用户尚未勾选"期间应保持置位；若不清除，下次运行的 1Hz
        // ticker 会再次触发"等待文件选择"自动暂停——任务开始后数秒即
        // 暂停、永远无法进入下载（速度恒为 0）。
        task.awaiting_selection.store(false, Ordering::SeqCst);
        // 运行中引擎热生效——但仅当引擎已打开所选文件的句柄时。
        // 磁力等待勾选阶段的占位引擎（空选择启动）没有文件句柄，直接
        // 热切换会造成"片标记完成但数据未落盘"的静默损坏；此时按暂停
        // 语义重启引擎，下次启动带真实选择打开句柄。
        if let Some(engine) = self.bt_engines.lock().unwrap().get(gid) {
            if engine.store_files_cover(&sel) {
                engine.set_selected_files(Some(sel.clone()));
            } else {
                tracing::info!(gid = %gid, "存储未覆盖新选择，暂停任务待重启生效");
                *task.intent.lock().unwrap() = Intent::Pause;
                task.cancel.read().unwrap().cancel();
            }
        }
        tracing::info!(gid = %gid, files = sel.len(), "已设置文件选择");
        self.save_session_now();
        Ok(())
    }

    /// 查询任务的文件选择（None = 全部文件）。
    pub fn get_selected_files(&self, gid: &Gid) -> Result<Option<Vec<usize>>, String> {
        let task = self.task_of(gid)?;
        let sel = task.selected_files.lock().unwrap().clone();
        Ok(sel)
    }

    /// 边下边播：把"播放头在这个字节位置"告诉 BT 任务（`None` = 停止播放）。
    ///
    /// 偏移是**种子总数据内的字节位置**（多文件种子要算上前面文件的长度），
    /// 引擎据此把播放头附近的片提到最前（档位与窗口见 `xfer_bt::playhead`）。
    ///
    /// 返回 `applied` 而不是对"作用不到引擎"报错：这是**尽力而为的提示**，
    /// 暂停中的任务、元数据还没就绪的磁力、非 BT 任务都没有在跑的引擎，
    /// 播放器宿主不该为此弹错（它只管把播放位置报过来）。任务不存在仍报错 ——
    /// 那是调用方参数错了，不该被静默吞掉。
    pub fn set_playhead(&self, gid: &Gid, offset: Option<u64>) -> Result<Value, String> {
        self.task_of(gid)?;
        let engines = self.bt_engines.lock().unwrap();
        let Some(engine) = engines.get(gid) else {
            return Ok(json!({
                "applied": false,
                "reason": "该任务没有在跑的 BT 引擎（非 BT / 暂停中 / 元数据未就绪）",
            }));
        };
        engine.set_playhead(offset);
        Ok(json!({ "applied": true }))
    }

    /// 向 BT 任务动态添加 tracker URL。
    ///
    /// - 等待/暂停/活动状态均可添加，新 tracker 立即参与下一轮 announce。
    /// - 重复 URL 自动去重；非 BT 任务返回错误。
    /// - 活动任务的引擎实例经 [`TorrentEngine::add_announce_urls`]
    ///   实时注入（引擎配置在启动时克隆，运行中必须显式下发）。
    pub fn add_trackers(&self, gid: &Gid, trackers: Vec<String>) -> Result<(), String> {
        let task = self.task_of(gid)?;
        if task.bt_meta.lock().unwrap().is_none() && task.bt_info_hash.lock().unwrap().is_none() {
            return Err("非 BT 任务，无法添加 tracker".into());
        }
        if task.status().is_terminal() {
            return Err("任务已结束，无法添加 tracker".into());
        }
        let added: Vec<String> = {
            let mut current = task.bt_trackers.lock().unwrap();
            let mut added = Vec::new();
            for url in trackers {
                let url = url.trim().to_string();
                if url.is_empty() {
                    continue;
                }
                if current.iter().any(|t| t == &url) {
                    continue;
                }
                current.push(url.clone());
                added.push(url);
            }
            added
        };
        if !added.is_empty() {
            // 运行中引擎实时注入 announce 列表
            if let Some(engine) = self.bt_engines.lock().unwrap().get(gid) {
                engine.add_announce_urls(&added);
            }
            tracing::info!(gid = %gid, count = added.len(), "已添加 tracker");
            self.save_session_now();
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // BT IP 封禁
    // ------------------------------------------------------------------

    /// 封禁 BT 对端 IP（原生 task.banPeer；aria2 banPeer 的全局语义，
    /// `gid` 仅作归属校验不限定作用域）。
    ///
    /// - `duration_secs <= 0` 视为永久封禁，否则到期自动解封；
    /// - 立即下发所有活动 BT 引擎（断开现有连接 + 拒绝后续连接）；
    /// - 随会话持久化，重启后继续生效。
    pub fn ban_peer_ip(&self, ip: &str, duration_secs: i64) -> Result<(), String> {
        let parsed: IpAddr = ip
            .trim()
            .parse()
            .map_err(|_| format!("IP 地址非法: {ip}"))?;
        let expires = if duration_secs > 0 {
            Some(Instant::now() + Duration::from_secs(duration_secs as u64))
        } else {
            None
        };
        // 手动封禁也尽量带上客户端名：从活动引擎的节点表里按 IP 找
        let client = {
            let engines: Vec<Arc<TorrentEngine>> =
                self.bt_engines.lock().unwrap().values().cloned().collect();
            engines
                .iter()
                .flat_map(|e| e.peers_info())
                .find(|p| p.addr.rsplit(':').next().is_some() && p.addr.starts_with(&parsed.to_string()))
                .map(|p| p.client)
                .unwrap_or_default()
        };
        {
            let mut inner = self.inner.lock().unwrap();
            inner.bt_bans.insert(
                parsed,
                BtBanEntry {
                    expires,
                    manual: true,
                    reason: "manual",
                    client,
                },
            );
            // 顺手清理其它已过期条目，避免名单无限增长
            let now = Instant::now();
            inner.bt_bans.retain(|_, e| e.is_active(now));
        }
        self.apply_bans_to_running();
        self.save_session_now();
        tracing::info!(ip = %parsed, secs = duration_secs, "封禁对端 IP");
        Ok(())
    }

    /// 解封 BT 对端 IP（原生 task.unbanPeer）。全局作用域。
    pub fn unban_peer_ip(&self, ip: &str) -> Result<(), String> {
        let parsed: IpAddr = ip
            .trim()
            .parse()
            .map_err(|_| format!("IP 地址非法: {ip}"))?;
        let existed = self.inner.lock().unwrap().bt_bans.remove(&parsed).is_some();
        // 无论名单里是否有记录都通知引擎解封：名单只在管理器侧保存，
        // 引擎侧可能存在任务启动前批量下发的旧条目
        {
            let engines: Vec<Arc<TorrentEngine>> =
                self.bt_engines.lock().unwrap().values().cloned().collect();
            for engine in engines {
                engine.unban_ip(&parsed);
            }
        }
        if existed {
            self.save_session_now();
        }
        tracing::info!(ip = %parsed, existed, "解封对端 IP");
        Ok(())
    }

    /// 当前未过期的封禁名单快照（新 BT 引擎启动时批量下发用）。
    fn bt_bans_snapshot(&self) -> Vec<(IpAddr, Option<Instant>)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.bt_bans.retain(|_, e| e.is_active(now));
        inner.bt_bans.iter().map(|(k, v)| (*k, v.expires)).collect()
    }

    /// 封禁名单的完整快照（含来源），供 getPeers 的 banned 分组展示。
    ///
    /// 返回 (IP, 剩余秒数（0 = 永久）, 是否手动封禁, 封禁原因)。
    pub fn banned_peer_list(&self) -> Vec<(IpAddr, u64, bool, &'static str, String)> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        inner.bt_bans.retain(|_, e| e.is_active(now));
        inner
            .bt_bans
            .iter()
            .map(|(ip, e)| {
                let remaining = e
                    .expires
                    .map(|t| t.saturating_duration_since(now).as_secs())
                    .unwrap_or(0);
                (*ip, remaining, e.manual, e.reason, e.client.clone())
            })
            .collect()
    }

    /// 把当前封禁名单下发到指定 BT 引擎（任务启动路径）。
    fn apply_bans_to_engine(&self, engine: &Arc<TorrentEngine>) {
        for (ip, expires) in self.bt_bans_snapshot() {
            engine.ban_ip(ip, expires);
        }
    }

    /// 把当前封禁名单下发到所有活动 BT 引擎（ban/unban RPC 路径）。
    fn apply_bans_to_running(&self) {
        let bans = self.bt_bans_snapshot();
        if bans.is_empty() {
            // 名单可能整体解空，仍需通知运行中的引擎清掉旧条目
            let engines: Vec<Arc<TorrentEngine>> =
                self.bt_engines.lock().unwrap().values().cloned().collect();
            for engine in engines {
                let banned: Vec<IpAddr> = engine.banned_ips();
                for ip in banned {
                    engine.unban_ip(&ip);
                }
            }
            return;
        }
        let engines: Vec<Arc<TorrentEngine>> =
            self.bt_engines.lock().unwrap().values().cloned().collect();
        for engine in engines {
            // 先解掉引擎侧不在最新名单中的条目，再全量下发
            let stale: Vec<IpAddr> = engine
                .banned_ips()
                .into_iter()
                .filter(|ip| !bans.iter().any(|(b, _)| b == ip))
                .collect();
            for ip in stale {
                engine.unban_ip(&ip);
            }
            for (ip, expires) in &bans {
                engine.ban_ip(*ip, *expires);
            }
        }
    }

    // ------------------------------------------------------------------
    // BT 反吸血（订阅 IP 区间 + 客户端规则）
    // ------------------------------------------------------------------

    /// 反吸血缓存目录：与会话文件同级的 `antileech/`（无会话时退 `~/.xfer/antileech`）。
    fn antileech_cache_dir(&self) -> PathBuf {
        let session = self.inner.lock().unwrap().session.clone();
        session
            .and_then(|p| p.parent().map(|d| d.join("antileech")))
            .unwrap_or_else(crate::antileech::default_cache_dir)
    }

    /// 应用层注入内置订阅源与内置客户端规则（`bt.seedAntiLeech`）。
    ///
    /// 引擎自身不内置任何来源：内置项由桌面端 / Android 端在连接后传入。
    /// 语义：
    /// - 从未注入过：把传入项作为内置项追加（同 id / 同规则已存在则跳过）；
    /// - 已经注入过：只校正**仍存在**的内置项名称与 URL（上游地址变了也能跟上），
    ///   用户删掉的内置项不会被补回；
    /// - 传入空数组是合法的：表示这一版应用没有内置项，不改动现有配置。
    pub fn seed_antileech_defaults(&self, partial: &Value) -> Result<Value, String> {
        let Some(obj) = partial.as_object() else {
            return Err("options 必须是对象".into());
        };
        let mut sources_changed = false;
        {
            let mut inner = self.inner.lock().unwrap();
            // 这条标记随会话持久化：一旦应用交付过内置项，用户删掉的就不补回
            let seeded = inner.anti_leech_seeded;
            if let Some(arr) = obj.get("sources").and_then(Value::as_array) {
                for item in arr {
                    let Some(id) = item
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let Some(url) = item
                        .get("url")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    if !url.starts_with("http://") && !url.starts_with("https://") {
                        continue;
                    }
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(url)
                        .to_string();
                    if let Some(existing) = inner
                        .anti_leech_sources
                        .iter_mut()
                        .find(|s| s.builtin && s.id == id)
                    {
                        if existing.url != url {
                            existing.url = url.to_string();
                            existing.name = name;
                            // 旧缓存按旧 URL 哈希，换地址后等于失效：清掉状态等下一轮重拉
                            existing.last_updated = 0;
                            existing.last_count = 0;
                            existing.last_error.clear();
                            sources_changed = true;
                        } else if existing.name != name {
                            existing.name = name;
                        }
                    } else if !seeded {
                        inner.anti_leech_sources.push(AntiLeechSource {
                            id: id.to_string(),
                            name,
                            url: url.to_string(),
                            enabled: true,
                            builtin: true,
                            last_updated: 0,
                            last_count: 0,
                            last_error: String::new(),
                        });
                        sources_changed = true;
                    }
                }
            }
            if let Some(arr) = obj.get("rules").and_then(Value::as_array) {
                for item in arr {
                    let Some(target_raw) = item.get("target").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(target) = ClientRuleTarget::parse(target_raw) else {
                        continue;
                    };
                    let Some(pattern) = item
                        .get("pattern")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    let label = item
                        .get("label")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("")
                        .to_string();
                    // 规则的稳定身份是 target + pattern（旧版注入的 id 是随机的）
                    if let Some(existing) = inner.anti_leech_rules.iter_mut().find(|r| {
                        r.builtin && r.target == target.as_str() && r.pattern == pattern
                    }) {
                        if !label.is_empty() && existing.label != label {
                            existing.label = label;
                        }
                    } else if !seeded {
                        inner.anti_leech_rules.push(AntiLeechRule {
                            id: generate_id(),
                            label,
                            target: target.as_str().to_string(),
                            pattern: pattern.to_string(),
                            enabled: true,
                            builtin: true,
                        });
                    }
                }
            }
            inner.anti_leech_seeded = true;
        }
        self.rebuild_antileech_and_apply();
        if sources_changed {
            // 新来源 last_updated = 0，会立刻被判为到期并拉取
            self.antileech_kick.notify_one();
        }
        self.save_session_now();
        Ok(self.antileech_config_json())
    }

    /// 从本地缓存重建快照（不联网）：启动、配置变更与刷新结束后调用。
    fn rebuild_antileech_snapshot(&self) -> Arc<AntiLeechSnapshot> {
        // 2026-12-14：总开关移除 —— 规则表里启用的规则始终生效，
        // 四条规则全空 = 不按客户端拦截（IP 名单早已不参与）。
        let (sources, rules) = {
            let inner = self.inner.lock().unwrap();
            (inner.anti_leech_sources.clone(), inner.anti_leech_rules.clone())
        };
        let snapshot = {
            let dir = self.antileech_cache_dir();
            let mut lists: Vec<ParsedList> = Vec::new();
            for source in sources.iter().filter(|s| s.enabled) {
                let path = cache_path(&dir, &source.url);
                if let Ok(bytes) = std::fs::read(&path) {
                    if let Ok(text) = decode_body(&bytes) {
                        lists.push(parse_blocklist(&text));
                    }
                }
            }
            let rules = rules
                .iter()
                .filter(|r| r.enabled)
                .filter_map(|r| {
                    ClientRuleTarget::parse(&r.target)
                        .map(|target| ClientRule::new(target, r.pattern.clone()))
                })
                .collect();
            Arc::new(build_snapshot(merge_lists(&lists), rules))
        };
        *self.antileech_snapshot.lock().unwrap() = snapshot.clone();
        snapshot
    }

    /// 重建快照并下发到所有活动 BT 引擎。
    fn rebuild_antileech_and_apply(&self) {
        self.rebuild_antileech_snapshot();
        self.apply_antileech_to_running();
    }

    /// 把当前快照下发到指定 BT 引擎（任务启动路径）。
    fn apply_antileech_to_engine(&self, engine: &Arc<TorrentEngine>) {
        let snapshot = self.antileech_snapshot.lock().unwrap().clone();
        engine.set_antileech(snapshot);
    }

    /// 把当前快照下发到所有活动 BT 引擎（配置/列表变化路径）。
    fn apply_antileech_to_running(&self) {
        let snapshot = self.antileech_snapshot.lock().unwrap().clone();
        let engines: Vec<Arc<TorrentEngine>> =
            self.bt_engines.lock().unwrap().values().cloned().collect();
        for engine in engines {
            engine.set_antileech(snapshot.clone());
        }
    }

    /// 当前反吸血封禁区间条数（RPC 展示用）。
    pub fn antileech_total_entries(&self) -> usize {
        self.antileech_snapshot.lock().unwrap().ips.len()
    }

    /// 反吸血配置 + 状态（`bt.getAntiLeech` 的输出）。
    pub fn antileech_config_json(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        let total = self.antileech_snapshot.lock().unwrap().ips.len();
        json!({
            // 总开关已移除：恒为 true，真正的开关是下面四个维度
            "enabled": true,
            "intervalSec": inner.anti_leech_interval_sec,
            "totalEntries": total,
            "refreshing": self.antileech_refreshing.load(Ordering::Relaxed) > 0,
            "sources": inner.anti_leech_sources,
            "rules": inner.anti_leech_rules,
            // 实时检测的四个维度（新设置页按这个渲染开关）
            "dimensions": inner.auto_ban_dims,
        })
    }

    /// 更新反吸血配置（部分更新；`sources` / `rules` 为全量替换）。
    pub fn set_antileech_config(&self, partial: &Value) -> Result<Value, String> {
        let Some(obj) = partial.as_object() else {
            return Err("options 必须是对象".into());
        };
        let mut sources_changed = false;
        {
            let mut inner = self.inner.lock().unwrap();
            // `enabled` 已废弃：接受但忽略（保留字段是为了旧客户端不报错）
            for (key, field) in [
                ("leech", 0),
                ("dead", 1),
                ("flood", 2),
                ("dial", 3),
            ] {
                if let Some(v) = obj.get(key).and_then(Value::as_bool) {
                    let slot = match field {
                        0 => &mut inner.auto_ban_dims.leech,
                        1 => &mut inner.auto_ban_dims.dead,
                        2 => &mut inner.auto_ban_dims.flood,
                        _ => &mut inner.auto_ban_dims.dial,
                    };
                    *slot = v;
                }
            }
            if let Some(secs) = obj.get("intervalSec").and_then(Value::as_u64) {
                // 下限 1 小时：订阅列表一天更新一次，再密没有意义且容易被限流
                inner.anti_leech_interval_sec = secs.max(3600);
            }
            if let Some(list) = obj.get("sources") {
                let arr = list.as_array().ok_or("sources 必须是数组")?;
                let mut next: Vec<AntiLeechSource> = Vec::with_capacity(arr.len());
                for item in arr {
                    let url = item
                        .get("url")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    if url.is_empty() {
                        return Err("订阅源 URL 不能为空".into());
                    }
                    if !url.starts_with("http://") && !url.starts_with("https://") {
                        return Err(format!("订阅源 URL 必须以 http:// 或 https:// 开头: {url}"));
                    }
                    // 同一 URL 只保留一条（编辑名称/启停时前端可能整表提交）
                    if next.iter().any(|s| s.url == url) {
                        continue;
                    }
                    // 同一 URL 的既有状态（上次更新 / 条数 / 错误）保留，
                    // 否则改名或切启停会把界面上的"上次更新"清空
                    let prev = inner.anti_leech_sources.iter().find(|s| s.url == url);
                    let id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .filter(|s| !s.is_empty())
                        .or_else(|| prev.map(|s| s.id.clone()))
                        .unwrap_or_else(generate_id);
                    let name = item
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| prev.map(|s| s.name.clone()))
                        .unwrap_or_else(|| url.clone());
                    next.push(AntiLeechSource {
                        id,
                        name,
                        url,
                        enabled: item.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                        builtin: item
                            .get("builtin")
                            .and_then(Value::as_bool)
                            .or_else(|| prev.map(|s| s.builtin))
                            .unwrap_or(false),
                        last_updated: prev.map(|s| s.last_updated).unwrap_or(0),
                        last_count: prev.map(|s| s.last_count).unwrap_or(0),
                        last_error: prev.map(|s| s.last_error.clone()).unwrap_or_default(),
                    });
                }
                // 列表有提交就按"可能变化"处理：是否真正重拉由后台的 TTL 判断
                // （新来源 last_updated = 0，必然到期；只改名/切启停不会白拉）
                sources_changed = true;
                inner.anti_leech_sources = next;
            }
            if let Some(list) = obj.get("rules") {
                let arr = list.as_array().ok_or("rules 必须是数组")?;
                let mut next: Vec<AntiLeechRule> = Vec::with_capacity(arr.len());
                for item in arr {
                    let target_raw = item
                        .get("target")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let target = ClientRuleTarget::parse(target_raw).ok_or_else(|| {
                        format!("规则 target 非法（只能是 peer_id / client_name）: {target_raw}")
                    })?;
                    let pattern = item
                        .get("pattern")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    if pattern.is_empty() {
                        return Err("规则 pattern 不能为空".into());
                    }
                    if next
                        .iter()
                        .any(|r| r.target == target.as_str() && r.pattern == pattern)
                    {
                        continue;
                    }
                    let prev = inner
                        .anti_leech_rules
                        .iter()
                        .find(|r| r.target == target.as_str() && r.pattern == pattern);
                    let id = item
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .filter(|s| !s.is_empty())
                        .or_else(|| prev.map(|r| r.id.clone()))
                        .unwrap_or_else(generate_id);
                    let label = item
                        .get("label")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| prev.map(|r| r.label.clone()))
                        .unwrap_or_default();
                    next.push(AntiLeechRule {
                        id,
                        label,
                        target: target.as_str().to_string(),
                        pattern,
                        enabled: item.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                        builtin: item
                            .get("builtin")
                            .and_then(Value::as_bool)
                            .or_else(|| prev.map(|r| r.builtin))
                            .unwrap_or(false),
                    });
                }
                inner.anti_leech_rules = next;
            }
            // 用户已经手动配置过：此后不再自动补内置项
            inner.anti_leech_seeded = true;
        }
        self.rebuild_antileech_and_apply();
        if sources_changed {
            // 新增/启用来源（或重新打开开关）时让后台按 TTL 立即检查一次：
            // 新来源 last_updated = 0，会被判为到期并立刻拉取
            self.antileech_kick.notify_one();
        }
        self.save_session_now();
        Ok(self.antileech_config_json())
    }

    /// 刷新反吸血订阅：`id=None` 表示全部启用源（忽略 TTL）。
    pub async fn refresh_antileech(&self, id: Option<&str>) -> Result<usize, String> {
        let targets: Vec<(String, String)> = {
            let inner = self.inner.lock().unwrap();
            inner
                .anti_leech_sources
                .iter()
                .filter(|s| s.enabled && id.map_or(true, |want| want == s.id))
                .map(|s| (s.id.clone(), s.url.clone()))
                .collect()
        };
        if targets.is_empty() {
            return Err(if id.is_some() {
                "订阅源不存在或未启用".to_string()
            } else {
                "没有启用的反吸血订阅源".to_string()
            });
        }
        // 在等串行锁之前就计数：RPC 已返回"已开始"，前端轮询要能立刻看到进度
        self.begin_antileech_refresh();
        let _refreshing = AntiLeechRefreshFlag(&self.antileech_refreshing);
        self.refresh_antileech_targets(targets).await
    }

    /// 后台刷新任务入队前同步计数：
    /// 手动刷新已返回"已开始"、后台任务还没被调度时，前端轮询也能立刻看到进度。
    pub fn begin_antileech_refresh(&self) {
        self.antileech_refreshing.fetch_add(1, Ordering::Relaxed);
    }

    /// RPC 手动刷新的后台任务体：无论成功、失败还是提前返回，
    /// 结束都会清掉"刷新中"标志（Drop 守卫）。
    pub async fn run_antileech_refresh(&self, id: Option<&str>) {
        let _refreshing = AntiLeechRefreshFlag(&self.antileech_refreshing);
        if let Err(err) = self.refresh_antileech(id).await {
            tracing::warn!(error = %err, "反吸血订阅刷新失败");
        }
    }

    /// 手动刷新前的同步校验：没有可刷新的源时立刻报错，
    /// 真正的联网抓取交给后台任务（RPC 立即返回，不再挂住前端）。
    pub fn check_antileech_refreshable(&self, id: Option<&str>) -> Result<(), String> {
        let has = {
            let inner = self.inner.lock().unwrap();
            inner
                .anti_leech_sources
                .iter()
                .any(|s| s.enabled && id.map_or(true, |want| want == s.id))
        };
        if has {
            Ok(())
        } else if id.is_some() {
            Err("订阅源不存在或未启用".to_string())
        } else {
            Err("没有启用的反吸血订阅源".to_string())
        }
    }

    /// 只刷新到期的源（定时 tick 用）。
    pub async fn refresh_expired_antileech(&self) -> Result<usize, String> {
        // 测试环境置位：自动刷新不联网（显式 bt.refreshAntiLeech 不受影响）。
        // 否则每个集成测试启动引擎都会顺手拉一份几十 MB 的订阅列表。
        if std::env::var_os("XFER_ANTILEECH_OFFLINE").is_some() {
            return Ok(0);
        }
        let now = now_unix();
        let targets: Vec<(String, String)> = {
            let inner = self.inner.lock().unwrap();
            inner
                .anti_leech_sources
                .iter()
                .filter(|s| {
                    s.enabled
                        && (s.last_updated == 0
                            || now.saturating_sub(s.last_updated)
                                >= inner.anti_leech_interval_sec)
                })
                .map(|s| (s.id.clone(), s.url.clone()))
                .collect()
        };
        if targets.is_empty() {
            return Ok(0);
        }
        self.begin_antileech_refresh();
        let _refreshing = AntiLeechRefreshFlag(&self.antileech_refreshing);
        self.refresh_antileech_targets(targets).await
    }

    /// 逐个抓取、解析并写缓存；单源失败只记录错误，不影响其它源。
    async fn refresh_antileech_targets(
        &self,
        targets: Vec<(String, String)>,
    ) -> Result<usize, String> {
        // 串行化：定时 / kick / 手动三条路径不并发抓同一批源
        let _serial = self.antileech_refresh_lock.lock().await;
        let mut total = 0usize;
        let mut errors: Vec<String> = Vec::new();
        for (sid, url) in targets {
            match self.refresh_one_antileech_source(&sid, &url).await {
                Ok(count) => {
                    total += count;
                    tracing::info!(id = %sid, url = %url, count, "反吸血订阅刷新完成");
                }
                Err(e) => {
                    tracing::warn!(id = %sid, url = %url, error = %e, "反吸血订阅刷新失败");
                    errors.push(format!("{sid}: {e}"));
                }
            }
        }
        self.rebuild_antileech_and_apply();
        self.save_session_now();
        if total == 0 && !errors.is_empty() {
            Err(errors.join("; "))
        } else {
            Ok(total)
        }
    }

    /// 抓取并解析单个订阅源：成功写缓存并更新状态，失败保留旧缓存。
    async fn refresh_one_antileech_source(&self, id: &str, url: &str) -> Result<usize, String> {
        let client = self.client.read().unwrap().clone();
        let result: Result<ParsedList, String> = async {
            let bytes = fetch_source(&client, url).await?;
            let text = decode_body(&bytes)?;
            let parsed = parse_blocklist(&text);
            if parsed.is_empty() {
                return Err("订阅源没有解析出任何 IP 区间".to_string());
            }
            // 写缓存：临时文件 + rename，避免中断留下半截文件
            let dir = self.antileech_cache_dir();
            std::fs::create_dir_all(&dir).map_err(|e| format!("创建缓存目录失败: {e}"))?;
            let path = cache_path(&dir, url);
            // 临时文件名带随机后缀：即便有并发写（例如未来去掉串行锁），
            // 也不会两个任务抢同一个临时文件
            let tmp = path.with_extension(format!("{}.tmp", generate_id()));
            std::fs::write(&tmp, &bytes).map_err(|e| format!("写入缓存失败: {e}"))?;
            std::fs::rename(&tmp, &path).map_err(|e| format!("替换缓存失败: {e}"))?;
            Ok(parsed)
        }
        .await;

        let mut inner = self.inner.lock().unwrap();
        match result {
            Ok(parsed) => {
                if let Some(source) = inner.anti_leech_sources.iter_mut().find(|s| s.id == id) {
                    source.last_updated = now_unix();
                    source.last_count = parsed.entries;
                    source.last_error = String::new();
                }
                Ok(parsed.entries)
            }
            Err(e) => {
                if let Some(source) = inner.anti_leech_sources.iter_mut().find(|s| s.id == id) {
                    source.last_error = e.clone();
                }
                Err(e)
            }
        }
    }

    // ------------------------------------------------------------------
    // HTTP 任务 URI 维护（changeUri / getServers）
    // ------------------------------------------------------------------

    /// 更新任务 URI（原生 task.changeUri，aria2 兼容语义）。
    ///
    /// 仅支持 waiting/paused 的 HTTP 任务（BT 任务无 URI 概念）：
    /// 从 `file_index` 对应文件（本引擎 HTTP 任务单文件）的 URI 列表
    /// 中删除 `del_uris`，追加 `add_uris`。active 状态返回错误
    /// （与 aria2 一致，应用端会回退为"暂停→重建任务"路径）。
    pub fn change_uri(
        &self,
        gid: &Gid,
        file_index: usize,
        del_uris: Vec<String>,
        add_uris: Vec<String>,
    ) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        if task.bt_meta.lock().unwrap().is_some() || task.bt_info_hash.lock().unwrap().is_some() {
            return Err(format!("Cannot change URI for BT GID#{}", gid.0));
        }
        if file_index != 1 {
            return Err(format!("fileIndex {} 不存在（单文件任务）", file_index));
        }
        match task.status() {
            Status::Waiting | Status::Paused => {}
            other => {
                return Err(format!(
                    "Cannot change URI for GID#{} (status={})",
                    gid.0,
                    other.as_str()
                ))
            }
        }
        let mut uris = task.uris.lock().unwrap().clone();
        // 删除待移除 URI（全部匹配项），空列表表示不删除
        for del in &del_uris {
            uris.retain(|u| u != del);
        }
        // 追加新 URI（与 aria2 一致：addUris 直接落表尾，调度时按序取用）
        let mut added = 0usize;
        for add in &add_uris {
            if !add.trim().is_empty() {
                uris.push(add.clone());
                added += 1;
            }
        }
        if uris.is_empty() {
            return Err("Cannot change URI: 结果 URI 列表为空".into());
        }
        *task.uris.lock().unwrap() = uris;
        // URI 状态重建为 Waiting：任务恢复后由 worker 重新取用
        *task.uri_states.lock().unwrap() =
            vec![crate::task::UriState::Waiting; task.uris.lock().unwrap().len()];
        tracing::info!(
            gid = %gid,
            deleted = del_uris.len(),
            added,
            "任务 URI 已更新"
        );
        self.save_session_now();
        Ok(json!({"ok": true, "added": added}))
    }

    /// 任务服务器列表（原生 task.getServers，aria2 getServers 兼容形状）。
    ///
    /// HTTP 任务：**逐连接**返回当前在飞的请求明细（主机 / 已收字节 /
    /// 实时速率）——分片下载同一条 URI 会开多条连接，界面"连接详情"
    /// 展示的连接数/每连接速度即来自这里；此前这里写死单条目，
    /// 界面上永远只看到 1 个连接。没有在飞连接（单连接路径、暂停中、
    /// 分片协程都在等段）时回退为一条汇总条目，速度取任务级实时值。
    /// BT 任务无服务器概念返回空数组。
    pub fn get_servers(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        if task.bt_meta.lock().unwrap().is_some() || task.bt_info_hash.lock().unwrap().is_some() {
            return Ok(Value::Array(vec![]));
        }
        let status = task.status();
        if status.is_terminal() {
            return Ok(Value::Array(vec![]));
        }
        let Some(uri) = task.uris.lock().unwrap().first().cloned() else {
            return Ok(Value::Array(vec![]));
        };
        let conns = task
            .http_split_stats
            .read()
            .unwrap()
            .as_ref()
            .map(|s| s.conn_snapshot())
            .unwrap_or_default();
        // 只上报**在飞**连接：连接表为防抖动保留了刚结束请求的残影
        // （TTL 内），全量上报会让界面"总连接数"虚高于真实并发
        // （实测 split=8 的下载可显示到 24 行）。无在飞连接时回退汇总条目。
        let live: Vec<xfer_http::ConnSnapshot> = conns.into_iter().filter(|c| c.active).collect();
        let servers: Vec<Value> = if live.is_empty() {
            vec![json!({
                "index": 1,
                "currentUri": uri.clone(),
                "uri": uri,
                "downloadSpeed": task.speed_live(),
                "downloadLength": task.completed_live(),
            })]
        } else {
            live.iter()
                .enumerate()
                .map(|(i, c)| {
                    json!({
                        "index": i + 1,
                        "currentUri": uri.clone(),
                        "uri": uri,
                        "downloadSpeed": c.speed,
                        "downloadLength": c.downloaded,
                    })
                })
                .collect()
        };
        let entry = json!({
            "index": 1,
            "servers": servers,
        });
        Ok(Value::Array(vec![entry]))
    }

    /// 查询 BT 任务的 tracker 列表。
    pub fn get_trackers(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        if task.bt_meta.lock().unwrap().is_none() && task.bt_info_hash.lock().unwrap().is_none() {
            return Err("非 BT 任务，无 tracker 信息".into());
        }
        // 任务已结束（完成/失败/移除）：不再返回 tracker 列表（含全局
        // tracker），详情页追踪器列表应为空。
        if matches!(
            task.status(),
            Status::Complete | Status::Error | Status::Removed
        ) {
            return Ok(Value::Array(vec![]));
        }
        // 合并：torrent 自带 tracker + 运行时添加的 + 全局 tracker（去重）
        let mut seen = std::collections::HashSet::new();
        let mut urls: Vec<String> = Vec::new();
        // 1. torrent 文件自带的 tracker
        if let Some(meta) = &*task.bt_meta.lock().unwrap() {
            if let Some(a) = &meta.announce {
                if seen.insert(a.clone()) {
                    urls.push(a.clone());
                }
            }
            for tier in &meta.announce_list {
                for url in tier {
                    if seen.insert(url.clone()) {
                        urls.push(url.clone());
                    }
                }
            }
        }
        // 2. 运行时添加的 tracker（含磁力链接 tr 参数）
        for url in task.bt_trackers.lock().unwrap().iter() {
            if seen.insert(url.clone()) {
                urls.push(url.clone());
            }
        }
        // 3. 全局 tracker
        for url in self.inner.lock().unwrap().global_trackers.iter() {
            if seen.insert(url.clone()) {
                urls.push(url.clone());
            }
        }
        let arr: Vec<Value> = {
            // per-tracker announce 状态：活动 BT 引擎持有的最近一次
            // 结果（未 announce 过的 URL 保持 waiting）
            let stats = self
                .bt_engines
                .lock()
                .unwrap()
                .get(gid)
                .map(|e| e.tracker_stats())
                .unwrap_or_default();
            urls.iter()
                .map(|t| match stats.iter().find(|s| s.url == *t) {
                    Some(s) => json!({
                        "url": s.url,
                        "protocol": s.protocol,
                        "status": s.status,
                        "seeders": s.seeders,
                        "leechers": s.leechers,
                        "peers": s.seeders + s.leechers,
                        "downloadCount": 0,
                        "lastAnnounceTime": s.last_announce_ms,
                        "nextAnnounceTime": s.next_announce_ms,
                        "error": s.error,
                    }),
                    None => json!({
                        "url": t,
                        "protocol": xfer_bt::TrackerStat::protocol_of(t),
                        "status": "waiting",
                        "seeders": 0,
                        "leechers": 0,
                        "peers": 0,
                        "downloadCount": 0,
                        "lastAnnounceTime": 0,
                        "nextAnnounceTime": 0,
                    }),
                })
                .collect()
        };
        Ok(Value::Array(arr))
    }

    // ------------------------------------------------------------------
    // 全局 Tracker 服务器管理（设置页配置，所有 BT 任务自动注入）
    // ------------------------------------------------------------------

    /// 查询全局 tracker 服务器列表。
    pub fn get_global_trackers(&self) -> Vec<String> {
        self.inner.lock().unwrap().global_trackers.clone()
    }

    /// 向全局列表添加 tracker（去重，标记为手动添加），并同步注入到
    /// 所有活动 BT 任务与运行中的引擎实例。
    pub fn add_global_tracker(&self, url: &str) -> Result<(), String> {
        let url = url.trim().to_string();
        if url.is_empty() {
            return Err("tracker URL 不能为空".into());
        }
        let added = {
            let mut inner = self.inner.lock().unwrap();
            if inner.global_trackers.iter().any(|t| t == &url) {
                return Err(format!("tracker 已存在: {url}"));
            }
            inner.global_trackers.push(url.clone());
            // 来源标记：手动添加（订阅源同步永不移除）
            inner
                .tracker_sources
                .entry(url.clone())
                .or_default()
                .insert("manual".into());
            true
        };
        if added {
            self.apply_tracker_delta(std::slice::from_ref(&url), &[]);
            tracing::info!(url, "已添加全局 tracker");
            self.save_session_now();
        }
        Ok(())
    }

    /// 从全局列表移除 tracker（清除来源标记），并从所有活动 BT 任务中
    /// 同步移除。
    pub fn remove_global_tracker(&self, url: &str) -> Result<(), String> {
        let url = url.trim().to_string();
        let removed = {
            let mut inner = self.inner.lock().unwrap();
            let before = inner.global_trackers.len();
            inner.global_trackers.retain(|t| t != &url);
            inner.tracker_sources.remove(&url);
            before != inner.global_trackers.len()
        };
        if removed {
            // 从所有非终态 BT 任务中同步移除
            let tasks: Vec<Arc<Task>> = {
                let inner = self.inner.lock().unwrap();
                inner
                    .tasks
                    .values()
                    .filter(|t| {
                        !t.status().is_terminal()
                            && (t.bt_meta.lock().unwrap().is_some()
                                || t.bt_info_hash.lock().unwrap().is_some())
                    })
                    .cloned()
                    .collect()
            };
            for task in tasks {
                let mut bt = task.bt_trackers.lock().unwrap();
                bt.retain(|t| t != &url);
            }
            tracing::info!(url, "已移除全局 tracker");
            self.save_session_now();
        } else {
            return Err(format!("tracker 不存在: {url}"));
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Tracker 订阅源管理（远程 URL 自动更新 tracker 列表）
    // ------------------------------------------------------------------

    /// 添加 Tracker 订阅源。
    pub fn add_subscription(
        &self,
        name: &str,
        url: &str,
        enabled: bool,
    ) -> Result<TrackerSubscription, String> {
        let url = url.trim().to_string();
        if url.is_empty() {
            return Err("订阅 URL 不能为空".into());
        }
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Err("订阅 URL 必须以 http:// 或 https:// 开头".into());
        }
        let sub = TrackerSubscription {
            id: generate_id(),
            name: if name.trim().is_empty() {
                url.clone()
            } else {
                name.trim().to_string()
            },
            url,
            enabled,
            last_updated: 0,
            last_count: 0,
            last_error: String::new(),
            last_trackers: Vec::new(),
        };
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.tracker_subscriptions.iter().any(|s| s.url == sub.url) {
                return Err(format!("订阅源已存在: {}", sub.url));
            }
            inner.tracker_subscriptions.push(sub.clone());
        }
        tracing::info!(name = %sub.name, url = %sub.url, "已添加 Tracker 订阅源");
        // 启用时立即拉取一次：引擎侧统一行为，RPC/TUI 等所有客户端
        // 添加订阅源后 Tracker 列表同步更新（原先仅 TUI 手动补一次
        // 刷新，RPC 路径要等后台周期，表现为"只有首次添加才更新"）。
        if sub.enabled {
            self.sub_pending.lock().unwrap().push(sub.id.clone());
            self.sub_kick.notify_one();
        }
        self.save_session_now();
        Ok(sub)
    }

    /// 移除 Tracker 订阅源（其贡献的 tracker 一并移除，手动添加的保留）。
    pub fn remove_subscription(&self, id: &str) -> Result<(), String> {
        let (removed, dropped) = {
            let mut inner = self.inner.lock().unwrap();
            let before = inner.tracker_subscriptions.len();
            inner.tracker_subscriptions.retain(|s| s.id != id);
            let removed = before != inner.tracker_subscriptions.len();
            let dropped = if removed {
                unclaim_trackers_locked(&mut inner, id)
            } else {
                Vec::new()
            };
            (removed, dropped)
        };
        if removed {
            if !dropped.is_empty() {
                tracing::info!(id, removed = dropped.len(), "已移除订阅源贡献的 tracker");
                self.apply_tracker_delta(&[], &dropped);
            }
            tracing::info!(id, "已移除 Tracker 订阅源");
            self.save_session_now();
            Ok(())
        } else {
            Err(format!("订阅源不存在: {id}"))
        }
    }

    /// 查询所有 Tracker 订阅源。
    pub fn get_subscriptions(&self) -> Vec<TrackerSubscription> {
        self.inner.lock().unwrap().tracker_subscriptions.clone()
    }

    /// 切换订阅源的启用状态。
    ///
    /// - 禁用：移除该订阅源贡献的 tracker（手动与其他订阅源的保留）
    /// - 重新启用：立即拉取一次最新列表
    pub fn toggle_subscription(&self, id: &str) -> Result<(), String> {
        let now_enabled = {
            let mut inner = self.inner.lock().unwrap();
            let sub = inner
                .tracker_subscriptions
                .iter_mut()
                .find(|s| s.id == id)
                .ok_or_else(|| format!("订阅源不存在: {id}"))?;
            sub.enabled = !sub.enabled;
            sub.enabled
        };
        if now_enabled {
            self.sub_pending.lock().unwrap().push(id.to_string());
            self.sub_kick.notify_one();
        } else {
            let dropped = {
                let mut inner = self.inner.lock().unwrap();
                unclaim_trackers_locked(&mut inner, id)
            };
            if !dropped.is_empty() {
                tracing::info!(
                    id,
                    removed = dropped.len(),
                    "禁用订阅源，移除其贡献的 tracker"
                );
                self.apply_tracker_delta(&[], &dropped);
            }
        }
        self.save_session_now();
        Ok(())
    }

    /// 是否启用自动更新。
    pub fn get_auto_update_trackers(&self) -> bool {
        self.inner.lock().unwrap().auto_update_trackers
    }

    /// 设置自动更新开关。
    pub fn set_auto_update_trackers(&self, enabled: bool) {
        self.inner.lock().unwrap().auto_update_trackers = enabled;
        self.save_session_now();
    }

    /// 是否应该执行自动刷新（启用且有订阅源）。
    fn should_auto_refresh(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        inner.auto_update_trackers
            && !inner.tracker_subscriptions.is_empty()
            && inner.tracker_subscriptions.iter().any(|s| s.enabled)
    }

    /// 后台刷新循环被 kick 唤醒：取走全部待刷新订阅源并逐一刷新。
    async fn drain_pending_and_refresh(&self) {
        let ids: Vec<String> = std::mem::take(&mut *self.sub_pending.lock().unwrap());
        for id in ids {
            let url = {
                let inner = self.inner.lock().unwrap();
                inner
                    .tracker_subscriptions
                    .iter()
                    .find(|s| s.id == id && s.enabled)
                    .map(|s| s.url.clone())
            };
            if let Some(url) = url {
                let _ = self.refresh_one_subscription(&id, &url).await;
            }
        }
        self.save_session_now();
    }

    /// 从远程 URL 获取 tracker 列表（纯文本，每行一个 URL）。
    async fn fetch_subscription_trackers(
        client: &reqwest::Client,
        url: &str,
    ) -> Result<Vec<String>, String> {
        let resp = client
            .get(url)
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|e| format!("请求失败: {e}"))?;
        let text = resp
            .text()
            .await
            .map_err(|e| format!("读取响应失败: {e}"))?;
        let mut trackers: Vec<String> = Vec::new();
        for line in text.lines() {
            let l = line.trim();
            if l.is_empty() || l.starts_with('#') {
                continue;
            }
            if (l.starts_with("udp://")
                || l.starts_with("http://")
                || l.starts_with("https://")
                || l.starts_with("wss://"))
                && !trackers.iter().any(|t| t == l)
            {
                trackers.push(l.to_string());
            }
        }
        Ok(trackers)
    }

    /// 刷新单个订阅源：远程获取列表并**同步**到全局 Tracker 列表。
    ///
    /// 同步语义（订阅源更新 = 全局列表随之更新，而非只增不减）：
    /// - 远程新增 → 加入全局列表并标记来源；
    /// - 远程移除 → 该订阅源曾贡献、现无其他来源（其他订阅源/
    ///   手动）的从全局列表剔除；
    /// - 远程返回空列表视为异常：不动本地列表（防误清空）。
    ///
    /// 新增项同时注入非终态 BT 任务与运行中的引擎实例（实时生效）。
    pub async fn refresh_subscription(&self, id: &str) -> Result<usize, String> {
        let sub_url = {
            let inner = self.inner.lock().unwrap();
            inner
                .tracker_subscriptions
                .iter()
                .find(|s| s.id == id)
                .map(|s| s.url.clone())
                .ok_or_else(|| format!("订阅源不存在: {id}"))?
        };
        let r = self.refresh_one_subscription(id, &sub_url).await;
        self.save_session_now();
        r
    }

    /// 刷新单个订阅源的核心逻辑（fetch + 同步 + 注入 + 状态更新）。
    /// 返回获取到的 tracker 数量；调用方负责持久化会话。
    async fn refresh_one_subscription(&self, id: &str, url: &str) -> Result<usize, String> {
        let http_client = self.client.read().unwrap().clone();
        let trackers = Self::fetch_subscription_trackers(&http_client, url).await;
        match trackers {
            Ok(list) if !list.is_empty() => {
                let (added, removed) = {
                    let mut inner = self.inner.lock().unwrap();
                    sync_trackers_locked(&mut inner, id, &list)
                };
                if !added.is_empty() || !removed.is_empty() {
                    self.apply_tracker_delta(&added, &removed);
                }
                let now = now_unix();
                let mut inner = self.inner.lock().unwrap();
                if let Some(sub) = inner.tracker_subscriptions.iter_mut().find(|s| s.id == id) {
                    sub.last_updated = now;
                    sub.last_count = list.len();
                    sub.last_error = String::new();
                    sub.last_trackers = list.clone();
                }
                drop(inner);
                tracing::info!(
                    id,
                    url,
                    total = list.len(),
                    added = added.len(),
                    removed = removed.len(),
                    "订阅源刷新完成"
                );
                Ok(list.len())
            }
            // 空列表：大概率是 URL 配错/网关劫持，保留现有 tracker 不动
            Ok(_) => {
                let msg = "订阅源返回空列表，已保留现有 tracker".to_string();
                let mut inner = self.inner.lock().unwrap();
                if let Some(sub) = inner.tracker_subscriptions.iter_mut().find(|s| s.id == id) {
                    sub.last_error = msg.clone();
                }
                drop(inner);
                tracing::warn!(id, url, "订阅源返回空列表");
                Err(msg)
            }
            Err(e) => {
                let mut inner = self.inner.lock().unwrap();
                if let Some(sub) = inner.tracker_subscriptions.iter_mut().find(|s| s.id == id) {
                    sub.last_error = e.clone();
                }
                drop(inner);
                tracing::warn!(id, url, error = %e, "订阅源刷新失败");
                Err(e)
            }
        }
    }

    /// 刷新所有已启用的订阅源（手动触发，忽略 TTL）。
    pub async fn refresh_all_subscriptions(&self) -> Result<usize, String> {
        let subs: Vec<(String, String)> = {
            let inner = self.inner.lock().unwrap();
            inner
                .tracker_subscriptions
                .iter()
                .filter(|s| s.enabled)
                .map(|s| (s.id.clone(), s.url.clone()))
                .collect()
        };
        if subs.is_empty() {
            return Ok(0);
        }
        let mut total = 0;
        for (id, url) in &subs {
            if let Ok(n) = self.refresh_one_subscription(id, url).await {
                total += n;
            }
        }
        self.save_session_now();
        Ok(total)
    }

    /// TTL 过滤刷新（后台每小时调用，也可供外部调度器直接使用）：
    /// 只刷新从未更新过或距上次成功更新 ≥24h 的订阅源——既保证每日
    /// 更新，又不对远程服务器做无谓的高频拉取。
    pub async fn refresh_expired_subscriptions(&self) -> usize {
        const SUB_TTL_SECS: u64 = 24 * 3600;
        let now = now_unix();
        let expired: Vec<(String, String)> = {
            let inner = self.inner.lock().unwrap();
            inner
                .tracker_subscriptions
                .iter()
                .filter(|s| {
                    s.enabled && (s.last_updated == 0 || now >= s.last_updated + SUB_TTL_SECS)
                })
                .map(|s| (s.id.clone(), s.url.clone()))
                .collect()
        };
        if expired.is_empty() {
            return 0;
        }
        let mut refreshed = 0;
        for (id, url) in &expired {
            if self.refresh_one_subscription(id, url).await.is_ok() {
                refreshed += 1;
            }
        }
        if refreshed > 0 {
            self.save_session_now();
        }
        refreshed
    }

    /// 把 tracker 增量同步到非终态 BT 任务与运行中的引擎实例。
    ///
    /// - 新增：写入任务 tracker 列表，并实时注入运行中引擎的
    ///   announce 列表（下一轮 announce 生效，无需暂停/恢复）。
    /// - 移除：仅从全局列表剔除（在锁内完成）；任务级列表与运行中
    ///   引擎保留至任务结束——多一次失效 announce 无害，换取零竞态。
    fn apply_tracker_delta(&self, added: &[String], _removed: &[String]) {
        if added.is_empty() {
            return;
        }
        let tasks: Vec<Arc<Task>> = {
            let inner = self.inner.lock().unwrap();
            inner
                .tasks
                .values()
                .filter(|t| {
                    !t.status().is_terminal()
                        && (t.bt_meta.lock().unwrap().is_some()
                            || t.bt_info_hash.lock().unwrap().is_some())
                })
                .cloned()
                .collect()
        };
        for task in &tasks {
            let mut bt = task.bt_trackers.lock().unwrap();
            for url in added {
                if !bt.contains(url) {
                    bt.push(url.clone());
                }
            }
        }
        // 运行中的引擎：实时注入 announce 列表
        for engine in self.bt_engines.lock().unwrap().values() {
            engine.add_announce_urls(added);
        }
    }

    /// 是否为 BT 任务（compat 层据此区分 onBtDownloadComplete / onDownloadComplete）。
    pub fn is_bt_task(&self, gid: &Gid) -> bool {
        self.task_of(gid)
            .map(|t| {
                t.bt_meta.lock().unwrap().is_some() || t.bt_info_hash.lock().unwrap().is_some()
            })
            .unwrap_or(false)
    }

    pub fn get_option(&self, gid: &Gid) -> Result<Value, String> {
        let task = self.task_of(gid)?;
        let mut m = serde_json::Map::new();
        // 全局选项打底，任务级覆盖
        {
            let inner = self.inner.lock().unwrap();
            for (k, v) in &inner.global_options {
                m.insert(k.clone(), Value::String(v.clone()));
            }
        }
        for (k, v) in task.options.lock().unwrap().iter() {
            m.insert(k.clone(), Value::String(v.clone()));
        }
        m.insert(
            "dir".into(),
            Value::String(task.dir.to_string_lossy().into()),
        );
        if let Some(out) = &task.out {
            m.insert("out".into(), Value::String(out.clone()));
        }
        if let Some((algo, expect)) = &task.checksum {
            m.insert(
                "checksum".into(),
                Value::String(format!("{algo:?}={expect}").to_lowercase()),
            );
        }
        Ok(Value::Object(m))
    }

    pub fn change_option(&self, gid: &Gid, options: &Value) -> Result<(), String> {
        let task = self.task_of(gid)?;
        let Some(opts) = options.as_object() else {
            return Err("options 必须是对象".into());
        };
        if task.status().is_terminal() {
            return Err("任务已结束，无法修改选项".into());
        }
        // 单任务限速：值必须是合法大小字符串（"1M"/"500K"/纯数字，空 = 跟随全局）
        for k in ["max-download-limit", "max-upload-limit"] {
            if let Some(v) = opts.get(k) {
                let s = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if !s.trim().is_empty() && parse_size_bytes(&s).is_none() {
                    return Err(format!("{k} 取值无效: {s}"));
                }
            }
        }
        // select-file：BT 文件选择热更新（动作键，不进 options 存储）。
        // aria2 select-file 语义：1 起算的逗号分隔文件序号；空 = 全选。
        // 应用端「选择文件」弹窗经 changeOption 下发（kebab 化后为
        // select-file），此前只被存储、从未应用，导致选择重开后丢失。
        if let Some(v) = opts.get("select-file").or_else(|| opts.get("selectFile")) {
            let raw = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            if raw.trim().is_empty() {
                // 空 = 全部文件（Some(全部索引) 与 None 下载语义等价）；
                // 文件数：BT 来自元信息，HTTP/HTTPS 单文件任务恒为 1
                let count = match task
                    .bt_meta
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|m| m.info.files.len())
                {
                    Some(c) => c,
                    None if task.bt_info_hash.lock().unwrap().is_some() => {
                        return Err("文件列表未就绪（磁力元数据解析中）".into());
                    }
                    None => 1,
                };
                let all: Vec<usize> = (0..count).collect();
                self.select_files(gid, &all)?;
            } else {
                let indices: Vec<usize> = raw
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .filter_map(|s| s.parse::<usize>().ok())
                    .filter(|n| *n >= 1)
                    .map(|n| n - 1)
                    .collect();
                if indices.is_empty() {
                    return Err(format!("select-file 取值无效: {raw}"));
                }
                self.select_files(gid, &indices)?;
            }
        }
        let mut new_priority: Option<u64> = None;
        {
            let mut t = task.options.lock().unwrap();
            for (k, v) in opts {
                if k == "dir" || k == "out" || k == "checksum" {
                    tracing::debug!(gid = %gid, option = %k, "该选项暂不支持热修改");
                    continue;
                }
                if k == "select-file" || k == "selectFile" {
                    continue; // 动作键，已在上方应用
                }
                let v = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if k == "priority" {
                    let Some(parsed) = parse_task_priority(&v) else {
                        return Err(format!("priority 取值无效: {v}"));
                    };
                    t.insert(k.clone(), parsed.to_string());
                    new_priority = Some(parsed);
                    continue;
                }
                t.insert(k.clone(), v);
            }
        }
        if let Some(p) = new_priority {
            task.set_priority(p);
            self.kick();
        }
        // 单任务限速热生效：重建原子镜像并同步到活动传输路径
        task.sync_task_limits();
        self.apply_task_rate_limits(&task);
        self.save_session_now();
        Ok(())
    }

    pub fn purge_download_result(&self) -> Result<(), String> {
        // 先收集终态任务引用，释放锁后清理控制文件（不能持锁做文件 IO）
        let terminal: Vec<Arc<Task>> = {
            let inner = self.inner.lock().unwrap();
            inner
                .tasks
                .values()
                .filter(|t| t.status().is_terminal())
                .cloned()
                .collect()
        };
        let mut inner = self.inner.lock().unwrap();
        inner.tasks.retain(|_, t| !t.status().is_terminal());
        inner.stopped_order.clear();
        drop(inner);
        for t in terminal {
            delete_task_ctrl(&t);
        }
        self.save_session_now();
        Ok(())
    }

    pub fn remove_download_result(&self, gid: &Gid) -> Result<(), String> {
        let task = self.task_of(gid)?;
        if !task.status().is_terminal() {
            return Err("任务未结束，无法移除下载结果".into());
        }
        let mut inner = self.inner.lock().unwrap();
        inner.tasks.remove(gid);
        inner.stopped_order.retain(|g| g != gid);
        drop(inner);
        delete_task_ctrl(&task);
        self.save_session_now();
        Ok(())
    }

    pub fn save_session(&self) -> Result<(), String> {
        // RPC saveSession / 客户端退出时显式保存。
        self.save_session_now();
        Ok(())
    }

    /// 事件广播通道（协议层据此订阅推送）。
    pub fn events(&self) -> broadcast::Sender<EngineEvent> {
        self.events.clone()
    }

    /// 整体退出（RPC shutdown 触发）。
    pub fn shutdown(&self) {
        tracing::info!("shutdown 触发，引擎退出");
        self.shutdown_token.cancel();
    }
}

fn slice_tasks(ordered: Vec<Arc<Task>>, offset: i64, num: i64, keys: Option<&[String]>) -> Value {
    let start = offset.max(0) as usize;
    if start >= ordered.len() {
        return Value::Array(vec![]);
    }
    let items: Vec<Value> = if num < 0 {
        ordered[start..]
            .iter()
            .map(|t| filter_keys(status_json(t), keys))
            .collect()
    } else {
        let end = (start + num as usize).min(ordered.len());
        ordered[start..end]
            .iter()
            .map(|t| filter_keys(status_json(t), keys))
            .collect()
    };
    Value::Array(items)
}

fn parse_checksum_option(v: &str) -> Option<(HashAlgo, String)> {
    let (algo, digest) = v.split_once('=')?;
    let algo = HashAlgo::parse(algo)?;
    Some((algo, digest.trim().to_ascii_lowercase()))
}

/// 默认会话文件路径：用户主目录下 `.xfer/session.json`
/// （跨平台；主目录不可得退当前目录）。
pub fn default_session_path() -> PathBuf {
    let home = home_dir();
    home.join(".xfer").join("session.json")
}

/// 用户主目录（跨平台：Windows 读 `USERPROFILE`；皆缺失退当前目录）。
fn home_dir() -> PathBuf {
    xfer_types::home_dir().unwrap_or_else(|| PathBuf::from("."))
}

/// 规范化下载目录：
/// - 展开前导 `~`（`~` → 主目录，`~/x` / `~\x` → 主目录 `x`）；
/// - 相对路径按当前工作目录解析为绝对路径。
///
/// 应用端（开发者模式）常通过 `--dir=~/Downloads` 之类的形式直接传参，
/// 未经 shell 展开 `~`；此处统一处理，避免在程序目录下创建 `~` 或同名目录。
/// 把引擎的已有数据校验进度同步到任务字段（1Hz 与任务结束各一次）。
fn sync_verify_state(engine: &TorrentEngine, task: &Task) {
    task.bt_verifying
        .store(engine.is_verifying(), Ordering::Relaxed);
    let p = engine.verify_progress();
    task.bt_verify_checked
        .store(p.checked_bytes, Ordering::Relaxed);
    task.bt_verify_verified
        .store(p.verified_bytes, Ordering::Relaxed);
    task.bt_verify_total.store(p.total_bytes, Ordering::Relaxed);
}

/// 已有数据预览的进行中结果（含实时进度，前端轮询展示百分比）。
fn preview_verifying_json(meta: &TorrentMeta, p: xfer_bt::VerifyProgressSnapshot) -> Value {
    let total = meta.info.files.iter().map(|f| f.length).sum::<u64>();
    // 进度按"已验证字节"算：与最终可继承的已验证大小/后续下载进度同一口径，
    // 避免坏片/缺失片把进度推到 100% 后再回落到实际进度
    let ratio = if p.total_bytes > 0 {
        p.verified_bytes as f64 / p.total_bytes as f64
    } else {
        0.0
    };
    json!({
        "state": "verifying",
        "hasMetadata": true,
        "hasExistingData": true,
        "infoHash": hex::encode(meta.info_hash),
        "totalLength": total,
        "checkedLength": p.checked_bytes,
        "verifiedLength": p.verified_bytes,
        "checkedPieces": p.checked_pieces,
        "totalPieces": p.total_pieces,
        "progress": ratio,
        // 逐文件进度：不存在/空文件 exists=false，前端不显示百分比
        "files": p.files.iter().enumerate().map(|(i, f)| json!({
            "index": i + 1,
            "length": f.length,
            "exists": f.exists,
            "checkedLength": f.checked_bytes,
            "verifiedLength": f.verified_bytes,
        })).collect::<Vec<_>>(),
    })
}

/// 已有数据预览的完成结果（`preview=None` 表示磁盘上没有数据）。
fn preview_done_json(meta: &TorrentMeta, preview: Option<&ExistingDataPreview>) -> Value {
    let files: Vec<Value> = meta
        .info
        .files
        .iter()
        .enumerate()
        .map(|(i, f)| {
            json!({
                "index": i + 1,
                "path": meta.info.file_rel_path(f),
                "length": f.length,
                "exists": preview
                    .and_then(|p| p.file_exists.get(i).copied())
                    .unwrap_or(false),
                "verifiedLength": preview
                    .and_then(|p| p.file_verified.get(i).copied())
                    .unwrap_or(0),
            })
        })
        .collect();
    let total = preview
        .map(|p| p.total_bytes)
        .unwrap_or_else(|| meta.info.files.iter().map(|f| f.length).sum());
    json!({
        "state": "done",
        "hasMetadata": true,
        "hasExistingData": preview.is_some_and(|p| p.has_existing_data),
        "infoHash": hex::encode(meta.info_hash),
        "name": meta.info.name,
        "totalLength": total,
        "verifiedLength": preview.map(|p| p.verified_bytes).unwrap_or(0),
        "numPieces": meta.info.piece_count(),
        "files": files,
    })
}

pub fn normalize_dir(dir: &str) -> PathBuf {
    let expanded = if dir == "~" {
        home_dir()
    } else if let Some(rest) = dir.strip_prefix("~/").or_else(|| dir.strip_prefix("~\\")) {
        home_dir().join(rest)
    } else {
        PathBuf::from(dir)
    };
    if expanded.is_absolute() {
        expanded
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(expanded)
    } else {
        expanded
    }
}

/// 把独立 MCP 进程（`xferrust mcp`，应用未运行时自起引擎）留下的任务并进会话。
///
/// 独立进程写的是 `<session 所在目录>/mcp/session.json`，与应用会话分开（两个进程
/// 同时写同一份 JSON 会互相覆盖）。应用启动时按 gid 合并一次：终态任务进已停止
/// 列表、未完成任务按恢复规则一律变成暂停态，所以并进来不会偷偷开始下载。
///
/// 已导入的 gid 记在同目录的 `imported.json`：用户在应用里删掉某条记录后，只要
/// 那份独立会话还在，也不该把它"复活"（与渲染层的 `deletedGids` 同一个诉求）。
fn import_mcp_tasks(session_value: &mut Option<Value>, session: &Path) {
    const MAX_IMPORTED: usize = 2000;
    let Some(dir) = session.parent() else {
        return;
    };
    let mcp_dir = dir.join("mcp");
    let mcp_session = mcp_dir.join("session.json");
    if !mcp_session.is_file() {
        return;
    }
    let Some(incoming) = read_session_file(&mcp_session) else {
        return;
    };
    let Some(tasks) = incoming["tasks"].as_array() else {
        return;
    };
    if tasks.is_empty() {
        return;
    }

    let imported_path = mcp_dir.join("imported.json");
    let mut imported: Vec<String> = std::fs::read_to_string(&imported_path)
        .ok()
        .and_then(|text| serde_json::from_str::<Vec<String>>(&text).ok())
        .unwrap_or_default();
    let mut known: HashSet<String> = imported.iter().cloned().collect();
    if let Some(existing) = session_value.as_ref().and_then(|v| v["tasks"].as_array()) {
        for task in existing {
            if let Some(gid) = task["gid"].as_str() {
                known.insert(gid.to_string());
            }
        }
    }

    let mut added: Vec<Value> = Vec::new();
    for task in tasks {
        let Some(gid) = task["gid"].as_str() else {
            continue;
        };
        if !known.insert(gid.to_string()) {
            continue;
        }
        imported.push(gid.to_string());
        added.push(task.clone());
    }
    if added.is_empty() {
        return;
    }
    let count = added.len();

    let value = session_value.get_or_insert_with(|| json!({}));
    if !value["tasks"].is_array() {
        value["tasks"] = Value::Array(Vec::new());
    }
    if let Some(list) = value["tasks"].as_array_mut() {
        list.extend(added);
    }
    write_json_file(session, value);
    if imported.len() > MAX_IMPORTED {
        let overflow = imported.len() - MAX_IMPORTED;
        imported.drain(0..overflow);
    }
    write_json_file(&imported_path, &json!(imported));
    tracing::info!(count, path = %mcp_session.display(), "已并入 MCP 独立任务");
}

/// 原子写 JSON（临时文件 + rename），失败只告警：导入是锦上添花，不能拦住启动。
fn write_json_file(path: &Path, value: &Value) {
    let Ok(text) = serde_json::to_string_pretty(value) else {
        return;
    };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("json.tmp");
    match std::fs::write(&tmp, text) {
        Ok(()) => {
            if let Err(e) = std::fs::rename(&tmp, path) {
                tracing::warn!(path = %path.display(), error = %e, "写入失败");
            }
        }
        Err(e) => tracing::warn!(path = %tmp.display(), error = %e, "写入失败"),
    }
}

/// 读取会话文件（不存在/解析失败返回 None，宽容处理）。
fn read_session_file(path: &std::path::Path) -> Option<Value> {
    let text = std::fs::read_to_string(path).ok()?;
    match serde_json::from_str(&text) {
        Ok(v) => Some(v),
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "会话文件解析失败，忽略");
            None
        }
    }
}

/// 每秒广播进度事件（订阅方推送用，免轮询）；速度按 3s 滑动窗口
/// 计算且**每秒刷新一次**——窗口平均抹平片级批量落盘造成的 0↔尖峰
/// 抖动，同时 UI 每秒都能读到新速度值（旧实现每 3s 才更新一次，
/// 前端表现为速度数字长时间纹丝不动、不实时）。
///
/// 全程无锁：进度读 [`Task::completed_live`]（原子优先），
/// 速度写 `speed_atomic`（查询侧经 [`Task::speed_live`] 读取），
/// 不与下载落盘热路径争抢任务锁。
async fn speed_ticker(task: Arc<Task>, events: broadcast::Sender<EngineEvent>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    // 滑动窗口：每秒记录一次 (received, uploaded) 累计快照，
    // 速度 = (最新 - 窗口最早样本) / 跨越秒数。窗口 3 个样本
    // （跨度 2-3s）；样本数未满窗口时按实际跨度折算。
    // 速度采样用**接收字节**（received_live）：BT 按片落盘（256KiB 粒度），
    // 低速率下某秒可能 0 片完成 → 按完成字节采样会把窗口污染成 0
    // （peer 明明在几百 KB/s 传输，任务速度却显示 0/只在 MB 级可见）。
    // HTTP 任务 received_atomic 未上报时按 0 处理——但 HTTP 的
    // completed_atomic 由 split sampler 字节级实时刷新，走 completed
    // 回退路径（见下方取值逻辑），不受影响。
    // 平均速度（avg_bytes）仍按完成字节累计：其语义是「落盘完成量/时长」。
    const WINDOW_SECS: usize = 3;
    let mut samples: VecDeque<(u64, u64)> = VecDeque::with_capacity(WINDOW_SECS + 1);
    // 平均速度累计的基准：本次下载运行启动时的完成字节快照。ticker 在
    // run_task 一开始（驱动真正开始下载前）spawn，此处立即取样使首个
    // 1Hz tick 的吞吐也计入均值——此前 None 起步会把第一秒的字节丢弃
    // 而 1 秒时长照记，短任务均值系统性偏低；resume 基线（此前已下载
    // 的字节）恰在该快照中，不会重复计入。
    let mut last_completed: Option<u64> = Some(task.completed_live());
    // 采样源标记：BT 驱动上报接收字节后切到 received（字节级实时），
    // 引擎未运行/重启瞬间回退 completed（含 resume 基线）。两种计数器
    // 绝对值不可比（received 从 0 起算、completed 含历史），切换瞬间
    // 必须清空窗口重新积累样本，否则差值无意义。
    let mut last_source_received = false;
    loop {
        interval.tick().await;
        let completed = task.completed_live();
        let received = task.received_live();
        let source_received = received > 0;
        if source_received != last_source_received {
            samples.clear();
            last_source_received = source_received;
        }
        let dl_sample = if source_received { received } else { completed };
        samples.push_back((dl_sample, task.uploaded_live()));
        while samples.len() > WINDOW_SECS + 1 {
            samples.pop_front();
        }
        if let (Some(&(c0, u0)), Some(&(c1, u1))) = (samples.front(), samples.back()) {
            let span = (samples.len() - 1).max(1) as u64;
            task.speed_atomic
                .store(c1.saturating_sub(c0) / span, Ordering::Relaxed);
            task.upload_speed_atomic
                .store(u1.saturating_sub(u0) / span, Ordering::Relaxed);
        }
        // 平均速度数据累计：仅活动下载阶段（Status::Active，做种/暂停
        // 不计不稀释）每秒记一次 active_ms，字节增量取与前次采样的差值
        // （resume 基线已含在首次采样里，不会重复计入）。
        if task.status() == Status::Active {
            task.avg_active_ms.fetch_add(1000, Ordering::Relaxed);
            if let Some(prev) = last_completed {
                task.avg_bytes
                    .fetch_add(completed.saturating_sub(prev), Ordering::Relaxed);
            }
        }
        last_completed = Some(completed);
        let _ = events.send(("progress".to_string(), task.gid.0.clone()));
    }
}

// ----------------------------------------------------------------------
// 下载驱动
// ----------------------------------------------------------------------

/// BT 下载驱动：创建引擎、1Hz 进度上报、等待完成/取消。
async fn drive_bt_download(
    _mgr: &Arc<TaskManager>,
    task: &Arc<Task>,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    let meta = task.bt_meta.lock().unwrap().clone();
    let magnet_ih = *task.bt_info_hash.lock().unwrap();
    let mut announce_urls = Vec::new();
    let mut udp_announce_urls = Vec::new();
    // 运行时添加的 tracker（详情页 t 键 / addTrackers RPC / 订阅源
    // 注入）：.torrent 与磁力任务都要带上（原先仅磁力任务读取，
    // .torrent 任务运行时添加的 tracker 被静默忽略）。
    {
        let meta_announces: std::collections::HashSet<String> = task
            .bt_meta
            .lock()
            .unwrap()
            .as_ref()
            .map(|m| {
                m.announce
                    .iter()
                    .chain(m.announce_list.iter().flatten())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for url in task.bt_trackers.lock().unwrap().iter() {
            if meta_announces.contains(url) {
                continue;
            }
            if url.starts_with("udp://") {
                udp_announce_urls.push(url.clone());
            } else {
                announce_urls.push(url.clone());
            }
        }
    }
    if let Some(meta) = &meta {
        if let Some(a) = &meta.announce {
            if a.starts_with("udp://") {
                udp_announce_urls.push(a.clone());
            } else {
                announce_urls.push(a.clone());
            }
        }
        for tier in &meta.announce_list {
            for url in tier {
                if url.starts_with("udp://") {
                    udp_announce_urls.push(url.clone());
                } else {
                    announce_urls.push(url.clone());
                }
            }
        }
    }

    // 合并全局 tracker 服务器（设置页配置，所有 BT 任务自动注入）
    for url in _mgr.get_global_trackers() {
        if url.starts_with("udp://") {
            if !udp_announce_urls.contains(&url) {
                udp_announce_urls.push(url);
            }
        } else if !announce_urls.contains(&url) {
            announce_urls.push(url);
        }
    }
    // 统一去重（保持首次出现顺序）：种子 announce 与 announce-list 常含
    // 重复条目，tracker 过多会重复请求、拖慢冷启动并浪费连接/解析开销。
    {
        let mut seen = std::collections::HashSet::new();
        announce_urls.retain(|u| seen.insert(u.clone()));
        let mut seen = std::collections::HashSet::new();
        udp_announce_urls.retain(|u| seen.insert(u.clone()));
    }
    let mut rand12 = [0u8; 12];
    getrandom::fill(&mut rand12).map_err(|e| TaskFailure::Bt(format!("随机源失败: {e}")))?;
    // 网络发现开关（全局选项）：DHT / DHT6 / PEX / LSD / 端口映射。
    // DHT 恒开是默认行为（tracker 失效时的兜底发现渠道），private 种子除外；
    // 用户可在设置中显式关闭（enable-dht=false），private 约束始终优先。
    let (dht_enabled, dht_ipv6, pex, enable_lpd, enable_port_mapping) = _mgr.bt_network_flags();
    let enable_dht = dht_enabled && meta.as_ref().map(|m| !m.info.private).unwrap_or(true);
    let (max_peers, adaptive) = _mgr.bt_options(task);
    // 先钳范围再转 u32，避免超大 max_peers 经 `as u32` 截断回绕
    let numwant = max_peers.clamp(50, 200) as u32;
    let (dl_limit, ul_limit) = _mgr.rate_limits();
    let (encryption, bt_protocol) = _mgr.bt_modes(task);
    // 磁力解析流程：用户尚未勾选时以"空选择"占位启动——仅获取元数据，
    // 不创建任何数据文件/目录，也不请求任何片；勾选完成后的下次启动
    // 才带真实选择（只创建被选中文件的目录）
    let mut selected_files = task.selected_files.lock().unwrap().clone();
    if selected_files.is_none() && task.awaiting_selection.load(Ordering::SeqCst) {
        selected_files = Some(Vec::new());
    }
    // BT 做种配置：全局选项 bt-seed-mode（默认 false = 完成即结束），
    // bt-seed-ratio（分享率上限，0 = 不限/持续做种到手动停止），
    // bt-seed-time（做种时长，分钟，0 = 不限时；到时自动停止做种）。
    let (seed_mode, seed_ratio) = _mgr.bt_seed_config();
    let seed_duration = _mgr.bt_seed_time_minutes().saturating_mul(60);
    // BT/DHT 监听端口（0 = 系统分配）与发现开关（LSD/端口映射默认开）
    let (listen_port, dht_port) = _mgr.bt_listen_ports();
    // 磁盘缓存 / 磁力存种子 / 磁力载种子（全局选项，任务级透传）
    let disk_cache_bytes = _mgr.disk_cache_bytes();
    let save_metadata = _mgr.save_metadata_enabled();
    let load_saved_metadata = _mgr.load_saved_metadata_enabled();
    let cfg = TorrentConfig {
        dir: task.dir.clone(),
        peer_id: PeerId::azureus_prefix(&rand12),
        listen_port,
        max_peers,
        adaptive,
        // 一次 announce 尽量多要候选节点（tracker 会自行封顶）；
        // 连接数仍由 max_peers 控制，多出来的候选只用于筛快节点。
        numwant,
        announce_urls,
        udp_announce_urls,
        pipeline: 0, // 自适应 16→256
        enable_dht,
        enable_dht_ipv6: dht_ipv6,
        enable_pex: pex,
        dht_port,
        enable_lpd,
        enable_port_mapping,
        encryption,
        bt_protocol,
        download_limit: dl_limit,
        upload_limit: ul_limit,
        seed_mode,
        seed_duration,
        seed_ratio,
        // 磁力解析后用户勾选的文件（None = 全部；等待勾选时为 Some(空) 占位）
        selected_files,
        disk_cache_bytes,
        save_metadata,
        load_saved_metadata,
    };
    let engine = match (&meta, magnet_ih) {
        (Some(m), _) => {
            // 首次启动引擎时消费预览校验位图；重启/恢复时控制文件已接管。
            let preverified_bitfield = task.bt_preverified_bitfield.lock().unwrap().take();
            TorrentEngine::new_with_preverified((**m).clone(), cfg, preverified_bitfield)
                .map_err(TaskFailure::Bt)?
        }
        (None, Some(ih)) => TorrentEngine::new_magnet(ih, cfg).map_err(TaskFailure::Bt)?,
        _ => return Err(TaskFailure::Bt("BT 任务缺少元信息或磁力 info_hash".into())),
    };
    // 暂停恢复 / 重启续传：新引擎的上传计数从 0 起步，把此前累计值作为基数注入，
    // 保证「已上传」与分享率（以及做种分享率上限判断）连续累计而不是从零重算。
    engine.add_uploaded_base(task.uploaded_live());
    // 注册活动引擎：全局/任务级限速变更时据此下发（任务结束在下方移除）
    _mgr.bt_engines
        .lock()
        .unwrap()
        .insert(task.gid.clone(), engine.clone());
    // 新引擎应用全局封禁名单（断开/拒绝名单内 IP 的连接）
    _mgr.apply_bans_to_engine(&engine);
    // 新引擎应用反吸血快照（IP 区间 + 客户端规则；快照已在内存中，
    // 这里只做一次 Arc 克隆，不读盘）
    _mgr.apply_antileech_to_engine(&engine);
    // 应用该任务的实际生效限速（单任务优先覆盖，未设置跟随全局）
    _mgr.apply_task_rate_limits(&task);
    // 记录数据路径：删除任务时据此清理控制文件与数据文件（磁力链接在元信息到手后补齐）
    if let Some(m) = &meta {
        let mut sh = task.shared.lock().unwrap();
        if sh.path.is_none() {
            sh.path = Some(task.dir.join(&m.info.name));
        }
    }

    // 1Hz 进度/peer 上报
    let prog_task = tokio::spawn({
        let engine = engine.clone();
        let task = task.clone();
        let cancel = cancel.clone();
        let mgr = _mgr.clone();
        async move {
            let mut iv = tokio::time::interval(Duration::from_secs(1));
            iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                iv.tick().await;
                let p = engine.progress();
                let uploaded_now = engine.uploaded();
                let verifying = engine.is_verifying();
                let peers = engine.peers_info();
                let conn_count = peers.iter().filter(|p| p.connected).count();
                {
                    let mut sh = task.shared.lock().unwrap();
                    // completed 与 total 同一条口径：引擎刚创建、还没打开
                    // piece store 的那几拍 `progress()` 是 (0, 0)，此时写
                    // `completed` 会把「暂停后继续」的进度先抹成 0、再跳回
                    // 满格（做种任务暂停再开始 = 先 0% 再 100%，用户报的形态）。
                    // total 非零说明引擎已经知道自己的布局，done 才可信；
                    // 已有数据校验期间 done 也是一个会从 0 开始爬的临时值，
                    // 同样不能拿它覆盖已完成任务的进度。
                    if p.total > 0 && !verifying {
                        sh.completed = p.done;
                    }
                    // total 只在引擎给出**非零**值时才覆盖。
                    // 磁力等待勾选、引擎刚创建还没打开 piece store 的那几拍，
                    // `progress().total` 是 0；无条件写入会抹掉 `new_torrent`
                    // 和 `select_files` 已经算好的正确分母，界面就变成
                    // 「0 字节 / 0%」（多文件种子的等待选择阶段尤其明显）。
                    if p.total > 0 {
                        sh.total_len = Some(p.total);
                        sh.file_len = p.total;
                    }
                    sh.connections = conn_count;
                    sh.uploaded = uploaded_now;
                }
                // 无锁同步：speed_ticker / snapshot / stat_raw 优先读原子值
                // 同上：布局未知前 / 已有数据校验期间不把进度原子值写低（查询/进度条读它）
                if p.total > 0 && !verifying {
                    task.completed_atomic.store(p.done, Ordering::Relaxed);
                }
                task.connections_atomic
                    .store(conn_count as u64, Ordering::Relaxed);
                task.uploaded_atomic
                    .store(uploaded_now, Ordering::Relaxed);
                // 接收字节（字节级实时）：speed_ticker 的速度窗口采样源
                let received_now = engine.received_total();
                let received_prev = task.received_atomic.swap(received_now, Ordering::Relaxed);
                let received_delta = received_now.saturating_sub(received_prev);
                // 连续进度：在分片级 done 之上叠加本轮接收增量，界面上的
                // 「已下载大小」才会像右侧速度一样每秒都在涨。
                // received 含 BEP 47 对齐填充（以及跨文件边界片里未选文件
                // 一侧的字节），按「内容 / 总数据」折算到 totalLength 的口径，
                // 否则尾段会提前显示 100%。引擎重启后 received 归零 →
                // delta 为 0，显示值不倒退；片落盘时 max(done) 自动收敛。
                let content_delta = {
                    let meta = task.bt_meta.lock().unwrap();
                    match meta.as_ref() {
                        Some(m) => {
                            let whole = m.info.total_length();
                            let content = m.info.content_length();
                            if whole > 0 && content > 0 && content < whole {
                                (received_delta as u128 * content as u128 / whole as u128) as u64
                            } else {
                                received_delta
                            }
                        }
                        None => received_delta,
                    }
                };
                let done = p.done;
                let total = p.total;
                let _ = task.live_completed_atomic.fetch_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    |old| {
                        let mut v = old.saturating_add(content_delta).max(done);
                        if total > 0 {
                            v = v.min(total);
                        }
                        Some(v)
                    },
                );
                *task.bt_peers.lock().unwrap() = peers;
                // 分片位图同步（分片展示用）：暂停后任务字段保留最后状态
                if let Some(bf) = engine.bitfield() {
                    *task.bt_bitfield.lock().unwrap() = bf;
                }
                sync_verify_state(&engine, &task);
                *task.bt_verified_bitfield.lock().unwrap() = engine.verified_bitfield();
                // 磁力任务：元数据就绪即回填 bt_meta（文件列表/详情页立即可见）
                if task.bt_meta.lock().unwrap().is_none() {
                    if let Some(m) = engine.meta() {
                        *task.bt_meta.lock().unwrap() = Some(Arc::new(m));
                        tracing::info!(gid = %task.gid, "磁力元数据就绪");
                    }
                }
                // 磁力解析流程：元数据到手后暂停任务，等用户在 TUI 勾选文件。
                // 借用 pause 语义（intent=Pause + cancel）复用现有状态机。
                // 单文件布局（info.files 为 1 项）没有选择意义：清标记后
                // 以 Restart 意图重启，自动以全量选择续下（占位引擎按
                // 创建时选择打开句柄，热切换不安全，必须走重启）。
                if task.awaiting_selection.load(Ordering::SeqCst)
                    && task.bt_meta.lock().unwrap().is_some()
                {
                    // 「要不要用户选文件」按**内容文件数**判断，排除 BEP 47
                    // 对齐填充：填充不是可选内容，把它算进来会让「1 个视频 +
                    // N 个 padding」的单文件种子被误判成多文件——引擎暂停等
                    // 选择，而前端拿到的文件列表已过滤 padding、判定「不需要
                    // 选择」，于是界面上既没有选择入口、任务又不动（速度 0、
                    // 进度 0）。qB 对这类种子是直接开下的。
                    let file_count = task
                        .bt_meta
                        .lock()
                        .unwrap()
                        .as_ref()
                        .map(|m| m.info.files.iter().filter(|f| !f.is_padding).count())
                        .unwrap_or(0);
                    let mut intent = task.intent.lock().unwrap();
                    if matches!(*intent, Intent::None) {
                        if file_count <= 1 {
                            tracing::info!(gid = %task.gid, "单文件磁力无需选择文件，重启引擎续下");
                            task.awaiting_selection.store(false, Ordering::SeqCst);
                            *intent = Intent::Restart;
                        } else {
                            tracing::info!(gid = %task.gid, "等待文件选择，自动暂停");
                            *intent = Intent::Pause;
                        }
                        drop(intent);
                        cancel.cancel();
                        break;
                    }
                }
                // 下载完成进入做种阶段：先做引擎端完成收尾（后缀/分类/
                // 修改时间/安全检测），再转 Seeding（非终态，仍活跃）。
                // 做种可能持续很久（keep-seeding），不能等到停止做种才收尾。
                let need_seed_finalize = engine.is_seeding()
                    && task.shared.lock().unwrap().status != Status::Seeding;
                if need_seed_finalize {
                    mgr.finalize_completed_task(&task).await;
                    task.set_status(Status::Seeding);
                    tracing::info!(gid = %task.gid, "进入做种状态");
                }
                if p.done >= p.total && p.total > 0 && engine.is_seeding() {
                    // 完成后仍在做种时**不能退出轮询**：一旦退出，状态会停在
                    // Complete/Active，而 `pause` 只接受 Active/Seeding —— 用户点
                    // 暂停做种会被拒（表现为"暂停后直接变完成任务"）；状态也可能
                    // 因抢在 is_seeding 置位前判断而永远不切到 Seeding。
                    if task.shared.lock().unwrap().status != Status::Seeding {
                        task.set_status(Status::Seeding);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            }
        }
    });

    let r = engine.clone().run(cancel.clone()).await;
    prog_task.abort();
    // 引擎已停止：移出限速下发表（无论成功/失败/取消）
    _mgr.bt_engines.lock().unwrap().remove(&task.gid);
    // 取消时同步一次进度与 peer 快照（避免极快完成的任务未被 1Hz ticker 采样到）
    let p = engine.progress();
    let uploaded_now = engine.uploaded();
    {
        let mut sh = task.shared.lock().unwrap();
        sh.completed = p.done;
        sh.uploaded = uploaded_now;
    }
    task.completed_atomic.store(p.done, Ordering::Relaxed);
    task.uploaded_atomic
        .store(uploaded_now, Ordering::Relaxed);
    *task.bt_peers.lock().unwrap() = engine.peers_info();
    // 停机后同步最终位图（完成/暂停时的快照，避免 1Hz ticker 末次采样缺失）
    if let Some(bf) = engine.bitfield() {
        *task.bt_bitfield.lock().unwrap() = bf;
    }
    // 已验证大小同理：继承完立刻完成的任务往往撑不到下一次 1Hz ticker，
    // 不同步的话终态任务会显示"已验证 0"
    *task.bt_verified_bitfield.lock().unwrap() = engine.verified_bitfield();
    sync_verify_state(&engine, &task);
    // 磁力链接补齐数据路径：引擎运行中拿到元信息后才能确定落盘路径
    {
        let mut sh = task.shared.lock().unwrap();
        if sh.path.is_none() {
            if let Some(m) = engine.meta() {
                sh.path = Some(task.dir.join(&m.info.name));
            }
        }
    }
    match r {
        Ok(()) => Ok(()),
        Err(e) if e.contains("已取消") => Err(TaskFailure::Cancelled),
        Err(e) => Err(TaskFailure::Bt(e)),
    }
}

/// 同一 URI 瞬态失败的重试上限（含首次共 3 次尝试）。
const URI_TRANSIENT_ATTEMPTS: u32 = 3;

/// 播放列表（HLS）同一 URI 瞬态失败的重试上限（含首次共 6 次尝试）。
///
/// 比普通 HTTP 宽一倍，原因有两条：
///
/// 1. **每次重试都会重新拉一次清单**，也就是重新协商一次签名/令牌。带防盗链的
///    站点（`?sign=…&t=…` 有效期常只有几分钟）在下几百段的过程中必然过期，
///    旧行为（3 次、且 403 不算瞬态）直接判死整条任务 —— 用户现场就是
///    "下一会它就报错"。
/// 2. **重试很便宜**：分片走控制文件续传、段内半截走 `Range`，一轮重试只会
///    补下"还没下完的那部分"，不会把已下好的字节重来一遍。
const PLAYLIST_TRANSIENT_ATTEMPTS: u32 = 6;

/// 播放列表瞬态重试的退避：1s / 2s / 4s / 8s / 15s（`attempt` 从 2 起）。
///
/// 指数退避而不是固定 1s/3s：签名过期与限流都要等一小会儿，密集重试只会继续
/// 撞同一堵墙（还可能把限流踩得更死）。
fn playlist_retry_backoff(attempt: u32) -> Duration {
    let secs = 1u64 << attempt.saturating_sub(2).min(4);
    Duration::from_secs(secs.min(15))
}

/// 是否为值得同 URI 重试的瞬态失败：连接类/超时/中途断流/5xx 以及
/// 408（请求超时）/425（过早）/429（限流）都可立即重试（分片走控制文件
/// 续传、单连接走 Range 续传，重试成本只有剩余部分）；其余 4xx、本地 IO、
/// 取消不重试。
fn is_transient_failure(f: &TaskFailure) -> bool {
    use xfer_http::HttpError;
    match f {
        TaskFailure::Http(
            HttpError::Timeout
            | HttpError::Connect(_)
            | HttpError::Protocol(_)
            | HttpError::ShortRead,
        ) => true,
        TaskFailure::Http(HttpError::Http(code)) => {
            *code >= 500 || matches!(*code, 408 | 425 | 429)
        }
        _ => false,
    }
}

/// 播放列表（HLS）专用的瞬态判据：在 [`is_transient_failure`] 之上补
/// "换一批新地址就能恢复"的几类 4xx。
///
/// - `401` / `403` / `410`：清单里的分片地址**带着有效期**（签名 / 一次性令牌 /
///   防盗链），下到一半过期就会被拒。原地重发同一个 URL 没用，但**重取清单**
///   会拿到一批新地址 —— `drive_playlist` 的每次重试都会重新 `fetch_plan`，
///   于是这类失败变成"续传 + 换签名"而不是"任务失败"。
/// - `408` / `425` / `429`：CDN 边缘瞬时状态 / 限流，退避后再来即可。
///
/// 为什么不在 [`is_transient_failure`] 里一起放开 401/403/410：普通 HTTP
/// 任务（单文件）没有办法"换地址"，这类凭证/防盗链相关的拒绝重试 3 次
/// 纯属浪费用户 4 秒；而 HLS 的清单天然支持重新协商，能换到新地址。
/// （408/425/429 属无状态瞬时拒绝，已由 [`is_transient_failure`] 统一覆盖，
/// 这里保留只是为清单路径的完整语义兜底，不会重复重试。）
fn is_transient_playlist_failure(f: &TaskFailure) -> bool {
    use xfer_http::HttpError;
    if is_transient_failure(f) {
        return true;
    }
    matches!(f, TaskFailure::Http(HttpError::Http(code)) if matches!(*code, 401 | 403 | 408 | 410 | 425 | 429))
}

/// 用一次 Range 0-0 探测客户端到目标地址是否可用。
/// 返回 `Ok(true)` 可达、`Ok(false)` 不可达/超时/HTTP 错误、`Err(())` 被取消。
async fn probe_route_client(
    client: &reqwest::Client,
    uri: &str,
    headers: &xfer_http::RequestHeaders,
    cancel: &CancellationToken,
    timeout: Duration,
) -> Result<bool, ()> {
    if cancel.is_cancelled() {
        return Err(());
    }
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(()),
        res = tokio::time::timeout(timeout, xfer_http::probe_with(client, uri, cancel, headers)) => {
            match res {
                Ok(Ok(_)) => Ok(true),
                Ok(Err(xfer_http::HttpError::Cancelled)) => Err(()),
                _ => Ok(false),
            }
        }
    }
}

/// 依次尝试 URI 列表（GitHub 资源按「直连 → 代理 → 镜像兜底」路由，其余地址
/// 按原 URL 兜底），全部失败返回最后一个错误。
/// 瞬态失败先在同 URI 上重试（断点续传式），避免单次网络抖动
/// 直接打失败整个任务。
///
/// 本地路径自愈：重启恢复的任务，会话记录的路径可能已失效
/// （下载目录被系统清理 / 存储权限变化 / 应用数据被清除）。
/// 某次尝试零进度即遇 Io 失败（首写即败，典型的路径不可达）
/// 时，清除旧路径与控制文件、释放路径占位，按当前下载目录重新
/// 落位并重试一次——任务自动重下而非直接报错。
async fn drive_download(
    mgr: &TaskManager,
    task: &Arc<Task>,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    // 等客户端重建完成再开跑：引擎启动时由 CLI 注入 all-proxy/user-agent
    // 会触发一次后台重建，会话恢复的任务在 serve 之后立刻开跑，不等就会
    // 拿到旧客户端直连——配置里填了代理，下载却仍 403。
    mgr.wait_client_ready().await;
    let mut last_err: Option<TaskFailure> = None;
    let mut path_reset_done = false;
    // URI 列表快照：驱动期间 changeUri 可能并发更新（仅 waiting/paused
    // 可改，active 驱动中读取的是启动时列表），克隆避免跨 await 持锁
    let uris_snapshot = task.uris.lock().unwrap().clone();
    let (_, github_mirrors) = mgr.github_mirror_settings();
    let uri_indices = ordered_uri_indices(&uris_snapshot, &github_mirrors);
    for idx in uri_indices {
        let uri = &uris_snapshot[idx];
        let headers = mgr.task_headers(task);
        let route_clients = mgr
            .route_clients_for_uri(task, uri, &headers, cancel, &github_mirrors)
            .await?;
        if route_clients.is_empty() {
            // GitHub 直连与代理探测均不可达：继续尝试下一个 URI（镜像兜底）
            last_err = Some(TaskFailure::Http(xfer_http::HttpError::Connect(
                "GitHub 直连与代理均不可达".into(),
            )));
            continue;
        }
        for (http_client, _route) in route_clients {
            let mut attempt = 1u32;
            loop {
                let progress_before = task.completed_live();
                match try_uri(mgr, &http_client, task, uri, idx, cancel).await {
                    Ok(()) => return Ok(()),
                    Err(f) if f.is_cancelled() => return Err(f),
                    Err(TaskFailure::Http(xfer_http::HttpError::Io(e)))
                        if !path_reset_done && task.completed_live() == progress_before =>
                    {
                        path_reset_done = true;
                        reset_task_path(mgr, task);
                        tracing::warn!(
                            gid = %task.gid, uri = idx, error = %e,
                            "本地写入路径失效，重置任务路径后重试"
                        );
                        continue;
                    }
                    Err(f) => {
                        if is_transient_failure(&f) && attempt < URI_TRANSIENT_ATTEMPTS {
                            attempt += 1;
                            tracing::warn!(
                                gid = %task.gid, uri = idx, attempt,
                                error = %f, "瞬态失败，同 URI 断点续传重试"
                            );
                            let backoff = match attempt {
                                2 => Duration::from_secs(1),
                                _ => Duration::from_secs(3),
                            };
                            tokio::select! {
                                _ = tokio::time::sleep(backoff) => {}
                                _ = cancel.cancelled() => return Err(f),
                            }
                            continue;
                        }
                        tracing::warn!(gid = %task.gid, uri = idx, error = %f, "URI 下载失败，切换下一个");
                        last_err = Some(f);
                        break;
                    }
                }
            }
        }
    }
    Err(
        last_err.unwrap_or(TaskFailure::Http(xfer_http::HttpError::Protocol(
            "无可用下载地址".into(),
        ))),
    )
}

/// 清除任务的已解析路径与控制文件，让下次 `try_uri` 重新落位。
///
/// 不删除已下载的部分数据文件：若旧路径只是暂时不可达（如 FUSE
/// 未就绪），重新解析出同一路径时仍可按 `existing_len` 续传；
/// 若目录确实失效，重新解析会得到不冲突的新文件名。
fn reset_task_path(mgr: &TaskManager, task: &Task) {
    let old_path = {
        let mut sh = task.shared.lock().unwrap();
        let p = sh.path.take();
        sh.filename = None;
        p
    };
    if let Some(p) = old_path {
        let _ = std::fs::remove_file(xfer_storage::ctrl_path(&p));
        let _ = std::fs::remove_file(xfer_sftp::ctrl_path(&p));
        mgr.inner.lock().unwrap().claims.remove(&p);
    }
}

async fn try_uri(
    mgr: &TaskManager,
    client: &reqwest::Client,
    task: &Arc<Task>,
    uri: &str,
    uri_idx: usize,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    // 任务级限速器同步（单任务优先覆盖，未设置跟随全局）：新任务/选项变更后
    // 的首次下载都在这里对齐，split 与单连接两条路径共用该限速器
    mgr.apply_task_rate_limits(task);
    // 逐任务自定义请求头：探测与下载必须是同一组头，否则受保护地址
    // 会「探测 403 → 判无总长/无 Range」，整条任务走错分支。
    let headers = mgr.task_headers(task);
    let probe = xfer_http::probe_with(client, uri, cancel, &headers).await?;

    // 内容嗅探：扩展名不像清单、但服务器声明（或重定向到）M3U8——
    // 交给播放列表驱动。已是 Playlist 种类的任务不再嗅探（它会由
    // drive_playlist 的兜底回到这里，再嗅探就成了来回打转）；
    // 显式 hls=false 的任务也不嗅探（用户明确要求按普通文件下载）。
    if matches!(task.kind, TaskKind::Http) && !task.hls_disabled() && probe.is_playlist_hint() {
        match mgr
            .try_playlist(task, client, uri, uri_idx, cancel, &headers)
            .await
        {
            Err(TaskFailure::Http(xfer_http::HttpError::NotPlaylist)) => {
                tracing::info!(gid = %task.gid, "目标内容不是 M3U8 清单，按普通 HTTP 下载");
            }
            other => return other,
        }
    }

    // HTTP-FLV 直播嗅探：地址/MIME 像 FLV、且**服务器没给总长**（chunked
    // 长连接）—— 这是直播的传输形态，按普通下载会得到一条永不完成的任务
    // （服务器永远不回 EOF）。交给 FLV 录制驱动持续落盘，直到流结束。
    // 有总长的 FLV 是点播文件，普通下载（含多连接/Range）本来就处理得更好；
    // 显式 `flv=true` 时不再要求"没有总长"（对付不报类型也不带扩展名的地址）。
    // 产物旁已有**直播现场**的（暂停/重启的任务）也必须继续走录制路径 ——
    // 不能因为"这次服务器带了总长"就把断点现场丢掉。
    if matches!(task.kind, TaskKind::Http) && !task.flv_disabled() {
        let live_ctrl = task
            .shared
            .lock()
            .unwrap()
            .path
            .as_ref()
            .map(|p| xfer_http::flv_has_live_ctrl(p))
            .unwrap_or(false);
        let sniff = (probe.is_flv_hint() && probe.total_len.is_none()) || task.flv_forced();
        if live_ctrl || sniff {
            match mgr
                .try_flv(task, client, uri, uri_idx, cancel, &headers)
                .await
            {
                Err(TaskFailure::Http(xfer_http::HttpError::NotFlv)) => {
                    tracing::info!(gid = %task.gid, "目标内容不是 FLV 直播流，按普通 HTTP 下载");
                }
                other => return other,
            }
        }
    }

    task.mark_uri_used(uri_idx);

    // 总长度回填 + 记录这次探测得到的 Range 能力。
    // 界面靠 acceptsRanges 给出确定的"能不能断点续传"，所以只要探测过就写死，
    // 不看全局 continue 开关（那是"我们愿不愿意续"，不是"服务器收不收"）。
    {
        let mut sh = task.shared.lock().unwrap();
        if let Some(t) = probe.total_len {
            sh.total_len = Some(t);
            sh.file_len = t;
        }
        sh.accepts_ranges = Some(probe.accepts_ranges);
    }

    let path = mgr.resolve_path(task, &probe);

    // 分片请求被服务器忽略过（NotSplittable）时，不再信任其对 Range
    // 的任何承诺——回退单连接时强制从头下载。
    let mut force_fresh = false;

    // —— 多连接分片路径（支持 Range 且已知总长）——
    if let Some(total) = probe.total_len.filter(|t| *t > 0 && probe.accepts_ranges) {
        let ctrl = xfer_http::ctrl_path(&path);
        let existing = existing_len(&path);
        if !ctrl.exists() && existing == total {
            // 无控制文件且长度已齐（旧任务恢复/外部补齐）：直接进入完成校验
            task.shared.lock().unwrap().completed = total;
            task.completed_atomic.store(total, Ordering::Relaxed);
            return finish_http_task(task, &path).await;
        }
        let opts = mgr.split_options(task);
        let stats = xfer_http::SplitStats::new(existing);
        // HTTP 分片原生跟踪：片长 = min-split-size（与分段粒度一致）。
        // 位图挂到任务后由分片写线程增量维护，状态查询直接读真实落盘。
        let pieces = xfer_http::PieceTrack::new(total, opts.min_split_size);
        stats.attach_pieces(pieces.clone());
        *task.http_pieces.write().unwrap() = Some(pieces);
        // 连接统计句柄挂到任务：getServers 据此返回逐连接明细
        *task.http_split_stats.write().unwrap() = Some(stats.clone());
        let sampler = spawn_split_sampler(task, &stats);
        let r = xfer_http::download_split(client, uri, &path, total, &opts, cancel, stats.clone())
            .await;
        sampler.abort();
        *task.http_split_stats.write().unwrap() = None;
        match r {
            Ok(_) => {
                {
                    let mut sh = task.shared.lock().unwrap();
                    sh.completed = total;
                    sh.connections = 0;
                }
                task.completed_atomic.store(total, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                return finish_http_task(task, &path).await;
            }
            // 服务器不支持分段请求：文件已被截断为连续前缀、控制文件已删除。
            // 该服务器对 Range 的行为已被证明不可信（probe 通过但区间请求
            // 被忽略），回退单连接时强制从头下载，避免再次落入同样的陷阱。
            Err(xfer_http::HttpError::NotSplittable(msg)) => {
                force_fresh = true;
                // 探测声称支持 Range、区间请求却被忽略：以**实际行为**为准，
                // 界面据此显示"服务器未返回 Range"（不能续传）。
                task.shared.lock().unwrap().accepts_ranges = Some(false);
                tracing::info!(gid = %task.gid, reason = %msg, "服务器不支持分段，回退单连接");
            }
            Err(e) => {
                let mut sh = task.shared.lock().unwrap();
                let completed = stats.completed.load(Ordering::Relaxed);
                sh.completed = completed;
                sh.connections = 0;
                task.completed_atomic.store(completed, Ordering::Relaxed);
                task.connections_atomic.store(0, Ordering::Relaxed);
                return Err(TaskFailure::Http(e));
            }
        }
    }

    // —— 单连接路径（不支持 Range / 未知总长 / 分段回退）——
    // 已存在部分文件：决定续传/重建（continue=false 时强制从头下载）
    let existing = existing_len(&path);
    let total = probe.total_len;
    let continue_enabled = mgr
        .inner
        .lock()
        .unwrap()
        .global_options
        .get("continue")
        .map(|v| v != "false" && v != "0")
        .unwrap_or(true);
    let can_resume = !force_fresh
        && continue_enabled
        && probe.accepts_ranges
        && existing > 0
        && total.is_none_or(|t| existing < t);
    let (start, mode) = if can_resume {
        (existing, SinkMode::Resume(existing))
    } else {
        (0, SinkMode::Fresh)
    };
    // 单连接路径分片位图（总长已知时）：顺序前缀写同样映射到分片；
    // 未知总长无法定义分片，保持为空。NotSplittable 回退重下时在此
    // 重建位图，作废分片路径的残留状态。
    if let Some(t) = probe.total_len.filter(|t| *t > 0) {
        let opts = mgr.split_options(task);
        let pieces = xfer_http::PieceTrack::new(t, opts.min_split_size);
        if start > 0 {
            pieces.add_range(0, start);
        }
        *task.http_pieces.write().unwrap() = Some(pieces);
    }

    let mut sink = ResumeSink::new(task.clone(), path, mode);
    // 任务级限速器（单任务优先覆盖，未设置跟随全局，启动时同步一次）
    let limiter = task.http_task_limiter();
    let done = match xfer_http::download_with(
        client,
        uri,
        start,
        cancel,
        &mut sink,
        Some(&limiter),
        &headers,
    )
    .await
    {
        Ok(d) => d,
        Err(e) => {
            // 与分片路径对齐：失败/取消退出时把实时落盘进度与连接数
            // 回填到共享状态。旧实现这里直接 `?` 返回，sh.completed 停留
            // 在 begin 基线、connections 停在 1，重试/切镜像时界面进度
            // 会被打回起点，任务详情还残留一条幽灵连接。
            let completed = task.completed_live();
            {
                let mut sh = task.shared.lock().unwrap();
                sh.completed = completed;
                sh.connections = 0;
            }
            task.completed_atomic.store(completed, Ordering::Relaxed);
            task.connections_atomic.store(0, Ordering::Relaxed);
            return Err(TaskFailure::Http(e));
        }
    };

    // 总长度以传输响应为准（重定向后可能不同）
    {
        let mut sh = task.shared.lock().unwrap();
        if let Some(t) = done.total_len {
            sh.total_len = Some(t);
            sh.file_len = t;
        }
    }

    // 终局进度回填：传输期间进度走无锁原子计数（高频路径免锁），
    // 这里一次性写回共享状态，保持非原子读侧一致。
    let completed = task.completed_live();
    task.shared.lock().unwrap().completed = completed;

    // 传输完整性：EOF 但未达总长视为失败
    {
        let sh = task.shared.lock().unwrap();
        if let Some(t) = sh.total_len {
            if completed < t {
                return Err(TaskFailure::Http(xfer_http::HttpError::Protocol(format!(
                    "传输不完整: {}/{}",
                    completed, t
                ))));
            }
        }
    }

    finish_http_task(task, sink.path.as_path()).await
}

/// SFTP 瞬态失败的同 URI 重试次数（断线/超时/短读）。
const SFTP_TRANSIENT_ATTEMPTS: u32 = 3;

/// SFTP 任务驱动：依次尝试 URI 列表（镜像故障转移）。
///
/// 连接类失败先在同 URI 上重试：每次都会重新握手，但控制文件让重试只补
/// 缺失的片，不会把已下好的字节重来。
async fn drive_sftp(
    mgr: &TaskManager,
    task: &Arc<Task>,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    let uris_snapshot = task.uris.lock().unwrap().clone();
    let mut last_err: Option<TaskFailure> = None;
    for (idx, uri) in uris_snapshot.iter().enumerate() {
        let mut attempt = 1u32;
        loop {
            match try_sftp(mgr, task, uri, idx, cancel).await {
                Ok(()) => return Ok(()),
                Err(f) if f.is_cancelled() => return Err(f),
                Err(f) => {
                    let retryable = match &f {
                        TaskFailure::Sftp(e) => e.is_retryable(),
                        _ => false,
                    };
                    if retryable && attempt < SFTP_TRANSIENT_ATTEMPTS {
                        attempt += 1;
                        let backoff = if attempt == 2 {
                            Duration::from_secs(1)
                        } else {
                            Duration::from_secs(3)
                        };
                        tracing::warn!(
                            gid = %task.gid, uri = idx, attempt, error = %f,
                            "SFTP 瞬态失败，断点续传重试"
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(backoff) => {}
                            _ = cancel.cancelled() => return Err(f),
                        }
                        continue;
                    }
                    tracing::warn!(gid = %task.gid, uri = idx, error = %f, "SFTP URI 失败，切换下一个");
                    last_err = Some(f);
                    break;
                }
            }
        }
    }
    Err(
        last_err.unwrap_or(TaskFailure::Sftp(xfer_sftp::SftpError::Protocol(
            "无可用下载地址".into(),
        ))),
    )
}

async fn try_sftp(
    mgr: &TaskManager,
    task: &Arc<Task>,
    uri: &str,
    uri_idx: usize,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    mgr.apply_task_rate_limits(task);
    let url = xfer_sftp::SftpUrl::parse(uri)?;
    let opts = mgr.sftp_options(task);
    let client = xfer_sftp::SftpClient::connect(&url, &opts).await?;
    let probe = match client.probe(&url, &opts, &url.path).await {
        Ok(p) => p,
        Err(e) => {
            client.disconnect().await;
            return Err(e.into());
        }
    };

    task.mark_uri_used(uri_idx);
    {
        let mut sh = task.shared.lock().unwrap();
        sh.total_len = Some(probe.size);
        sh.file_len = probe.size;
        sh.filename = Some(probe.filename.clone());
    }
    let path = mgr.resolve_sftp_path(task, &probe);
    let resumed = xfer_sftp::resume_bytes(&path, probe.size, &probe.remote_path);
    task.received_atomic.store(0, Ordering::Relaxed);
    let stats = Arc::new(xfer_sftp::SftpStats::new(resumed));
    let sampler = spawn_sftp_sampler(task, &stats);
    let result = xfer_sftp::download(
        &client,
        &path,
        &probe.remote_path,
        probe.size,
        &opts,
        task.http_task_limiter(),
        cancel,
        stats.clone(),
    )
    .await;
    sampler.abort();
    client.disconnect().await;

    {
        let mut sh = task.shared.lock().unwrap();
        sh.completed = stats.completed();
        sh.connections = 0;
        task.completed_atomic
            .store(stats.completed(), Ordering::Relaxed);
        task.connections_atomic.store(0, Ordering::Relaxed);
    }
    match result {
        Ok(done) => {
            task.shared.lock().unwrap().completed = done.total;
            task.completed_atomic.store(done.total, Ordering::Relaxed);
            finish_http_task(task, &path).await
        }
        Err(e) => Err(TaskFailure::Sftp(e)),
    }
}

/// HLS（M3U8）任务驱动：依次尝试 URI 列表（镜像故障转移）。
///
/// 目标扩展名像清单、内容却是普通资源时回退到普通 HTTP 驱动——
/// 用户粘一个 `.m3u8` 后缀但实际是直链的地址不至于直接失败。
async fn drive_playlist(
    mgr: &TaskManager,
    task: &Arc<Task>,
    cancel: &CancellationToken,
) -> Result<(), TaskFailure> {
    // 同上：HLS 是最容易撞上重建窗口的（清单只有一个，且会话恢复时会立刻重下）
    mgr.wait_client_ready().await;
    let uris_snapshot = task.uris.lock().unwrap().clone();
    let (_, github_mirrors) = mgr.github_mirror_settings();
    let uri_indices = ordered_uri_indices(&uris_snapshot, &github_mirrors);
    let mut last_err: Option<TaskFailure> = None;
    for idx in uri_indices {
        let uri = &uris_snapshot[idx];
        let headers = mgr.task_headers(task);
        let route_clients = mgr
            .route_clients_for_uri(task, uri, &headers, cancel, &github_mirrors)
            .await?;
        if route_clients.is_empty() {
            last_err = Some(TaskFailure::Http(xfer_http::HttpError::Connect(
                "GitHub 直连与代理均不可达".into(),
            )));
            continue;
        }
        for (client, _route) in route_clients {
            let mut attempt = 1u32;
            loop {
                // allow_http_fallback=false：地址扩展名已声明自己是清单，
                // 内容却不是——报错比悄悄存下一个错误页更诚实
                match mgr
                    .try_playlist(task, &client, uri, idx, cancel, &headers)
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(f) if f.is_cancelled() => return Err(f),
                    // 地址"像清单"但内容不是：**能退就退**。
                    //
                    // 判据是"像"而不是"是"，所以必然有误判（`.m3u` 的纯音频列表、
                    // `?format=hls` 其实是直链的中转地址……）。这些地址以前是会正常
                    // 下载的，不能因为这一版放宽了识别就变成失败。
                    //
                    // 唯一的例外是**路径确实以 `.m3u8` 结尾**：那种地址返回非清单内容
                    // 基本就是登录页 / 报错页 / 反爬拦截页，把那一页存成"视频"才是真的
                    // 坑人（用户拿到一个几百字节的 .ts），宁可失败并说清楚。
                    Err(TaskFailure::Http(xfer_http::HttpError::NotPlaylist))
                        if !xfer_http::path_of(uri)
                            .to_ascii_lowercase()
                            .ends_with(".m3u8") =>
                    {
                        tracing::info!(
                            gid = %task.gid, uri = idx,
                            "地址像清单但内容不是，回退按普通文件下载"
                        );
                        return try_uri(mgr, &client, task, uri, idx, cancel).await;
                    }
                    Err(f) => {
                        if is_transient_playlist_failure(&f)
                            && attempt < PLAYLIST_TRANSIENT_ATTEMPTS
                        {
                            attempt += 1;
                            let backoff = playlist_retry_backoff(attempt);
                            tracing::warn!(
                                gid = %task.gid, uri = idx, attempt,
                                backoff_s = backoff.as_secs(),
                                error = %f,
                                "播放列表瞬态失败，重取清单后断点续传重试"
                            );
                            tokio::select! {
                                _ = tokio::time::sleep(backoff) => {}
                                _ = cancel.cancelled() => return Err(f),
                            }
                            continue;
                        }
                        tracing::warn!(gid = %task.gid, uri = idx, error = %f, "播放列表下载失败，切换下一个");
                        last_err = Some(f);
                        break;
                    }
                }
            }
        }
    }
    Err(
        last_err.unwrap_or(TaskFailure::Http(xfer_http::HttpError::Protocol(
            "无可用下载地址".into(),
        ))),
    )
}

/// HTTP 任务完成收尾：校验和（如配置）。
///
/// 哈希校验走阻塞线程池：大文件整读可能耗时数秒，同步执行会卡住
/// tokio 工作线程（§7.18⑤：async 上下文禁止同步磁盘 IO）。
async fn finish_http_task(task: &Arc<Task>, path: &Path) -> Result<(), TaskFailure> {
    if let Some((algo, expect)) = task.checksum.clone() {
        let p = path.to_path_buf();
        tokio::task::spawn_blocking(move || verify_file_hash(&p, algo, &expect))
            .await
            .map_err(|e| TaskFailure::Checksum(format!("校验任务异常: {e}")))?
            .map_err(TaskFailure::Checksum)?;
    }
    Ok(())
}

/// 单任务限速与全局限速的合成：单任务已设置（>0）时优先生效——
/// 可高于也可低于全局（全局仅约束未单独设置限速的任务）；
/// 单任务未设置（0 = 跟随全局）时取全局值。
fn eff_limit(task_v: u64, global_v: u64) -> u64 {
    if task_v > 0 {
        task_v
    } else {
        global_v
    }
}

/// 解析带单位的大小字符串："4M"/"512k"/"1G"/"1048576"。
pub(crate) fn parse_size_bytes(v: &str) -> Option<u64> {
    let v = v.trim();
    let (num, mult) = match v.as_bytes().last()? {
        b'k' | b'K' => (&v[..v.len() - 1], 1024u64),
        b'm' | b'M' => (&v[..v.len() - 1], 1024 * 1024),
        b'g' | b'G' => (&v[..v.len() - 1], 1024 * 1024 * 1024),
        _ => (v, 1),
    };
    num.trim()
        .parse::<u64>()
        .ok()
        .map(|n| n.saturating_mul(mult))
}

/// 解析逐任务自定义请求头（`Referer` / `Cookie` / `User-Agent` 等）。
///
/// 任务选项优先于全局选项，支持的写法（宽松解析，兼容 aria2 风格调用方）：
/// - `header`：`["Name: value", ...]` 数组（JSON 文本形态，任务选项经
///   [`collect_task_options`] 摊平后即此形），或按 CRLF / LF 分行的字符串；
/// - `referer` / `user-agent`：便捷键，等价于对应的请求头行。
///
/// 结果统一经 [`xfer_http::parse_header_lines`] 过滤非法项与
/// `Range` / `Host` 等会破坏下载语义的头。**不注入 `Origin`**：伪造
/// `Origin` 会被 CDN/WAF 判为伪造请求，调用方不应下发该头。
fn parse_task_headers(
    task_opts: &HashMap<String, String>,
    global_opts: &HashMap<String, String>,
) -> xfer_http::RequestHeaders {
    let mut lines: Vec<String> = Vec::new();
    for src in [global_opts, task_opts] {
        if let Some(v) = src.get("header") {
            lines.extend(split_header_option(v));
        }
    }
    for (key, name) in [("referer", "Referer"), ("user-agent", "User-Agent")] {
        if let Some(v) = task_opts
            .get(key)
            .or_else(|| global_opts.get(key))
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
        {
            lines.push(format!("{name}: {v}"));
        }
    }
    xfer_http::parse_header_lines(lines)
}

/// `header` 选项的两种形态：JSON 数组文本，或按行分隔的字符串。
fn split_header_option(v: &str) -> Vec<String> {
    let t = v.trim();
    if t.starts_with('[') {
        if let Ok(Value::Array(items)) = serde_json::from_str::<Value>(t) {
            return items
                .into_iter()
                .filter_map(|it| match it {
                    Value::String(s) => Some(s),
                    _ => None,
                })
                .collect();
        }
    }
    t.split(['\r', '\n']).map(|s| s.to_string()).collect()
}

/// 从 addUri/addTorrent 的 options 中提取任务级选项（排除 dir/out/checksum
/// 这类已单独处理的字段）。
fn collect_task_options(opts: &serde_json::Map<String, Value>) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for (k, v) in opts {
        if k == "dir" || k == "out" || k == "checksum" {
            continue;
        }
        let s = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        m.insert(k.clone(), s);
    }
    m
}

/// 分片下载进度采样：高频轮询无锁统计到任务原子计数器。
///
/// 不锁 `task.shared`：查询/速度路径经 `completed_live` /
/// `connections_live` 直接读原子值；终局时 `try_uri` 会把最终值
/// 回填共享状态（暂停/失败/完成各路径均已覆盖）。
fn spawn_split_sampler(
    task: &Arc<Task>,
    stats: &Arc<xfer_http::SplitStats>,
) -> tokio::task::JoinHandle<()> {
    let task = task.clone();
    let stats = stats.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(200));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            task.completed_atomic
                .store(stats.completed.load(Ordering::Relaxed), Ordering::Relaxed);
            task.connections_atomic.store(
                stats.connections.load(Ordering::Relaxed) as u64,
                Ordering::Relaxed,
            );
        }
    })
}

/// SFTP 进度采样：与 [`spawn_split_sampler`] 同构。
///
/// `completed` 含续传继承的片，`received` 只统计本次运行收到的字节，
/// 速度窗口据此在续传时不会先出现"已完成量当速度"的尖峰。
fn spawn_sftp_sampler(
    task: &Arc<Task>,
    stats: &Arc<xfer_sftp::SftpStats>,
) -> tokio::task::JoinHandle<()> {
    let task = task.clone();
    let stats = stats.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(200));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            task.completed_atomic
                .store(stats.completed(), Ordering::Relaxed);
            task.received_atomic
                .store(stats.received(), Ordering::Relaxed);
            task.connections_atomic
                .store(stats.connections(), Ordering::Relaxed);
        }
    })
}

/// HLS 播放列表进度采样：与 [`spawn_split_sampler`] 同构（无锁原子）。
///
/// 总长的取值优先级（**精确值永远优先，估算可被修正下调**）：
///
/// 1. `plan.total` —— 清单自带或小清单预探测得到的精确总长（调用方在启动前
///    就已回填，`allow_estimate=false`，本函数不再碰）；
/// 2. [`xfer_http::PlaylistStats::exact_total`] —— **后台探测/响应头攒出来的
///    精确总长**（大清单的常态：下载中途某刻全部段长度确知，总长从此定格）；
/// 3. [`xfer_http::PlaylistStats::estimated_total`] —— 外推估算，**允许下调**。
///
/// 曾经这里写的是 `est.max(progress).max(旧值)`，两层"只增不减"叠加，把开头的
/// 偏高值**永久锁死**：初值来自主清单 `BANDWIDTH`（RFC 8216 定义为峰值码率，
/// 系统性偏高），第一秒写进去后就再也降不下来 —— 用户看到的就是"下载中总大小
/// 虚高、完成后才正常"。现在精确值直接覆盖，估算也跟着最新样本走。
fn spawn_playlist_sampler(
    task: &Arc<Task>,
    stats: &Arc<xfer_http::PlaylistStats>,
    allow_estimate: bool,
    pieces: Option<Arc<xfer_http::PieceTrack>>,
    // 传进来的位图是不是**拿估算总长建的**（`BANDWIDTH × 时长`）。是的话
    // 精确值一到就要重建 —— 否则格子数对不上最终产物（估算偏大 → 剩下永远
    // 点不亮的格子；偏小 → 不够格）。
    pieces_from_estimate: bool,
    piece_len: u64,
    // 直播录制任务：不建分片位图、总长不估算，只同步进度/速度/已录时长
    live: bool,
) -> tokio::task::JoinHandle<()> {
    let task = task.clone();
    let stats = stats.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(200));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // 分片位图：只按**已落盘**字节推进（"在飞字节"还没写进文件，不该点亮
        // 格子）。`marked` 是已标记到的字节数，保证每次只补新区间。
        let mut pieces = pieces;
        let mut marked: u64 = 0;
        // 已经"定格"过精确总长：此后总长不再变化，免得每次 tick 都写锁
        let mut exact_done = false;
        // 位图是否由**估算**总长建出来的（估算可能偏大，精确值一到就要重建，
        // 否则格子数对不上最终产物、会剩下永远点不亮的格子）
        let mut pieces_from_estimate = pieces_from_estimate;
        loop {
            iv.tick().await;
            // 进度：**只认已经交给文件、取消时不会被丢弃的字节**
            // （`PlaylistStats::progress`）。界面上的数字绝不倒退 —— 拿"在飞分片
            // 已收字节"当进度，显示的会是随时被丢掉的内存数据（实测界面 40MB、
            // 一暂停回落成磁盘上的 1.4MB）。
            task.completed_atomic
                .store(stats.progress(), Ordering::Relaxed);
            // 速度另走"已接收"：进度只能按分片落盘跳，字节级的实时速度得看网络
            // （`speed_ticker` 在 received > 0 时用它算 3s 窗口速度，所以
            //  "速度频繁显示 0" 不会回来）。
            task.received_atomic
                .store(stats.received.load(Ordering::Relaxed), Ordering::Relaxed);
            task.connections_atomic.store(
                stats.connections.load(Ordering::Relaxed) as u64,
                Ordering::Relaxed,
            );
            if live {
                // 已录制媒体时长（卡片上的"已录制时长"，独立于下载进度）
                task.live_recorded_ms
                    .store(stats.live_recorded_ms(), Ordering::Relaxed);
            }
            if allow_estimate && !exact_done {
                // 精确总长（全部段长度已确知）优先，它一到就定格
                let exact = stats.exact_total.load(Ordering::Relaxed);
                let total = if exact > 0 {
                    exact_done = true;
                    Some(exact)
                } else {
                    let est = stats.estimated_total.load(Ordering::Relaxed);
                    // 估算可能为 0（还没法估）；一旦有值就采用，**不跟旧值取 max**
                    // —— 允许它随样本修正下调（见函数文档）
                    (est > 0).then_some(est)
                };
                if let Some(t) = total {
                    // 总长不能小于"已下字节"，否则百分比会超过 100%
                    let t = t.max(stats.progress()).max(1);
                    let mut sh = task.shared.lock().unwrap();
                    if sh.total_len != Some(t) {
                        sh.total_len = Some(t);
                        sh.file_len = t;
                    }
                }
            }
            // 分片位图：① 一开始没有（单层清单 + 时长未知）时，等总长一出现就
            // 补建 —— HLS 的总长是逐步收敛的，分片图不该等到下载结束都还是空的；
            // ② 已建好的按已落盘字节增量点亮。
            let done = stats.completed.load(Ordering::Relaxed);
            let exact = stats.exact_total.load(Ordering::Relaxed);
            // 精确总长到了、而现有位图是拿估算建的 → 按精确值重建（估算偏大时
            // 会剩下永远点不亮的格子；偏小时又会不够格）
            if exact > 0 && pieces.is_some() && pieces_from_estimate {
                let p = xfer_http::PieceTrack::new(exact.max(done).max(1), piece_len);
                p.add_range(0, done);
                *task.http_pieces.write().unwrap() = Some(p.clone());
                pieces = Some(p);
                marked = done;
                pieces_from_estimate = false;
            }
            if pieces.is_none() {
                // 优先用精确总长建图（格子数与最终产物严格对应）；没有精确值
                // 才用估算，并记下"这是估算建的"，等精确值来了重建
                let hint = if exact > 0 {
                    exact
                } else {
                    stats.estimated_total.load(Ordering::Relaxed)
                };
                if hint > 0 {
                    let p = xfer_http::PieceTrack::new(hint.max(done).max(1), piece_len);
                    *task.http_pieces.write().unwrap() = Some(p.clone());
                    pieces = Some(p);
                    pieces_from_estimate = exact == 0;
                }
            }
            if let Some(p) = &pieces {
                if done > marked {
                    p.add_range(marked, done - marked);
                    marked = done;
                }
            }
        }
    })
}

/// HTTP-FLV 直播录制进度采样：与 [`spawn_playlist_sampler`] 的直播分支同构
/// （无锁原子；不建分片位图、不估算总长，只同步进度/速度/连接数/已录时长）。
fn spawn_flv_sampler(
    task: &Arc<Task>,
    stats: &Arc<xfer_http::FlvStats>,
) -> tokio::task::JoinHandle<()> {
    let task = task.clone();
    let stats = stats.clone();
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(Duration::from_millis(200));
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            task.completed_atomic
                .store(stats.progress(), Ordering::Relaxed);
            // 速度走"已接收"（含还没凑成完整 tag 的字节），进度只认已落盘
            task.received_atomic
                .store(stats.received.load(Ordering::Relaxed), Ordering::Relaxed);
            task.connections_atomic.store(
                stats.connections.load(Ordering::Relaxed) as u64,
                Ordering::Relaxed,
            );
            // 已录制媒体时长（卡片上的"已录制时长"，独立于下载进度）
            task.live_recorded_ms
                .store(stats.live_recorded_ms(), Ordering::Relaxed);
        }
    })
}

enum SinkMode {
    Fresh,
    Resume(u64),
}

/// 落盘 + 进度记账：每块写入后以无锁原子计数更新进度
/// （查询侧经 `completed_live` 读取），高频路径零锁竞争。
struct ResumeSink {
    task: Arc<Task>,
    path: PathBuf,
    mode: SinkMode,
    sink: Option<FileSink>,
}

impl ResumeSink {
    fn new(task: Arc<Task>, path: PathBuf, mode: SinkMode) -> Self {
        Self {
            task,
            path,
            mode,
            sink: None,
        }
    }
}

impl xfer_http::TransferSink for ResumeSink {
    fn begin(&mut self, restarted: bool) -> std::io::Result<u64> {
        let sink = if restarted {
            // 服务器无视 Range 重发全量：基线归零，分片位图随之作废。
            *self.task.http_pieces.write().unwrap() = None;
            FileSink::create(&self.path)?
        } else {
            match self.mode {
                SinkMode::Fresh => FileSink::create(&self.path)?,
                SinkMode::Resume(off) => FileSink::append_at(&self.path, off)?,
            }
        };
        let base = sink.position();
        self.sink = Some(sink);
        {
            let mut sh = self.task.shared.lock().unwrap();
            sh.completed = base;
            sh.connections = 1; // 单连接模式
        }
        // 原子基线：write_chunk 高频路径与查询路径全程无锁
        self.task.completed_atomic.store(base, Ordering::Relaxed);
        self.task.connections_atomic.store(1, Ordering::Relaxed);
        Ok(base)
    }

    fn write_chunk(&mut self, data: &[u8]) -> std::io::Result<()> {
        let sink = self.sink.as_mut().expect("begin 未调用");
        let start = sink.position();
        sink.write(data)?;
        // 分片位图增量记账（单连接顺序写，区间互不重叠）。
        if let Some(p) = self.task.http_pieces.read().unwrap().as_ref() {
            p.add_range(start, data.len() as u64);
        }
        // 无锁进度：每块一次原子 store（原先每块一次 Mutex 获取，
        // 高吞吐下与查询/速度路径激烈竞争）。
        self.task
            .completed_atomic
            .store(sink.position(), Ordering::Relaxed);
        Ok(())
    }

    fn finish(&mut self) -> std::io::Result<u64> {
        let sink = self.sink.as_mut().expect("begin 未调用");
        sink.flush()?;
        Ok(sink.position())
    }
}

/// `file.zip` → `file.1.zip`；无扩展名 `file` → `file.1`。
/// 删除任务的已下载数据文件（含控制文件）。
/// HTTP：目标文件；BT：种子根目录（多文件）或目标文件（单文件）。
fn delete_task_files(task: &Task) {
    delete_task_ctrl(task);
    let path = task.shared.lock().unwrap().path.clone();
    if let Some(p) = path {
        if p.is_dir() {
            let _ = std::fs::remove_dir_all(&p);
            tracing::info!(dir = %p.display(), "已删除任务数据目录");
        } else if p.is_file() {
            let _ = std::fs::remove_file(&p);
            tracing::info!(file = %p.display(), "已删除任务数据文件");
        }
    }
}

/// 删除任务的控制文件（存于引擎数据目录，用户不可见）。
fn delete_task_ctrl(task: &Task) {
    let path = task.shared.lock().unwrap().path.clone();
    if let Some(p) = path {
        let ctrl = xfer_http::ctrl_path(&p);
        if ctrl.exists() {
            let _ = std::fs::remove_file(&ctrl);
        }
        let sftp_ctrl = xfer_sftp::ctrl_path(&p);
        if sftp_ctrl.exists() {
            let _ = std::fs::remove_file(&sftp_ctrl);
        }
        // 播放列表的段目录（`<产物>.hlseg/`：乱序落盘的中间段 / 直播录制的
        // 按序号段文件）。任务都被移除了，这些段永远不会再被拼接 —— 留着
        // 只是垃圾（以前只在"下载成功收尾"时清理）。
        let seg_dir = xfer_http::playlist_seg_dir(&p);
        if seg_dir.is_dir() {
            let _ = std::fs::remove_dir_all(&seg_dir);
        }
    }
}

/// 播放列表（HLS）任务产物名的扩展名归一。
///
/// `.m3u8` / `.m3u` 是**清单文本**，不是媒体文件：调用方（浏览器扩展、
/// 安卓端、命令行）很容易把"建议文件名"直接塞进 `out`，带着清单扩展名
/// 落盘就会得到一个内容与名字不符的产物。引擎比调用方更清楚实际容器
/// （`#EXT-X-MAP` 决定 fMP4 `.mp4` 还是 MPEG-TS `.ts`），因此在这里纠正：
///
/// - `.m3u8` / `.m3u` → 换成实际容器扩展名；
/// - `.ts` 但清单是 fMP4 → 换成 `.mp4`（fMP4 分片拼出来的不是 TS 流）；
/// - 无扩展名 → 追加容器扩展名（`out=我的影片` → `我的影片.ts`）；
/// - 其它扩展名（用户点名要 `.mp4` / `.mkv` 之类）→ 原样保留，不越权改。
///
/// 只作用于播放列表任务；普通 HTTP 任务的 `out` 语义不受影响。
fn normalize_playlist_out(out: &str, fmp4: bool) -> String {
    let container = if fmp4 { "mp4" } else { "ts" };
    let lower = out.to_ascii_lowercase();
    for manifest_ext in [".m3u8", ".m3u"] {
        if lower.ends_with(manifest_ext) {
            let stem = out[..out.len() - manifest_ext.len()].trim_end();
            if !stem.is_empty() {
                return format!("{stem}.{container}");
            }
        }
    }
    if fmp4 && lower.ends_with(".ts") {
        let stem = out[..out.len() - 3].trim_end();
        if !stem.is_empty() {
            return format!("{stem}.mp4");
        }
    }
    // 无扩展名判定只看文件名部分（`out` 允许带目录，如 `videos/我的影片`）
    let file = out.rsplit(['/', '\\']).next().unwrap_or(out);
    if !file.contains('.') || file.ends_with('.') {
        let trimmed = out.trim_end_matches('.').trim_end();
        if !trimmed.is_empty() {
            return format!("{trimmed}.{container}");
        }
    }
    out.to_string()
}

/// FLV 直播产物名的扩展名归一：**无扩展名**时补 `.flv`，其余原样保留。
///
/// 与 HLS 的 [`normalize_playlist_out`] 不同，这里不做"清单扩展名换容器"
/// 的纠正 —— 用户（或浏览器扩展）给的 `.flv` 本来就对，而刻意要
/// `.mp4` 之类的名字属于用户自己的选择，不越权改。
fn normalize_flv_out(out: &str) -> String {
    let file = out.rsplit(['/', '\\']).next().unwrap_or(out);
    if !file.contains('.') || file.ends_with('.') {
        let trimmed = out.trim_end_matches('.').trim_end();
        if !trimmed.is_empty() {
            return format!("{trimmed}.flv");
        }
    }
    out.to_string()
}

fn rename_with_counter(name: &str, n: usize) -> String {
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => format!("{stem}.{n}.{ext}"),
        _ => format!("{name}.{n}"),
    }
}

/// 将 panic payload 转为可读字符串。
fn panic_downcast(p: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = p.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "<unknown panic>".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_dir_keeps_absolute() {
        assert_eq!(normalize_dir("/tmp/a/b"), PathBuf::from("/tmp/a/b"));
    }

    #[test]
    fn github_url_detection_matches_record_origin_not_whole_string() {
        assert!(is_github_url("https://github.com/MochengCK/Lerxu"));
        assert!(is_github_url(
            "https://raw.githubusercontent.com/MochengCK/Lerxu/main/README.md"
        ));
        assert!(is_github_url("https://mochengck.github.io/Lerxu/"));
        assert!(!is_github_url("https://evilgithub.com/MochengCK/Lerxu"));
        assert!(!is_github_url("https://github.com.evil.com/a"));
        assert!(!is_github_url(
            "https://gh-proxy.com/https://github.com/MochengCK/Lerxu/archive.zip"
        ));
    }

    #[test]
    fn github_mirror_expansion_keeps_original_first_and_dedupes() {
        let mirrors = vec![
            "gh-proxy.com".to_string(),
            "https://gh-proxy.com/".to_string(),
            "ghfast.top".to_string(),
        ];
        let original = "https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin";
        let urls = expand_github_mirror_urls(original, true, &mirrors);
        assert_eq!(urls[0], original);
        assert_eq!(
            urls,
            vec![
                original.to_string(),
                "https://gh-proxy.com/https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin".to_string(),
                "https://ghfast.top/https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin".to_string(),
            ]
        );
        // 未启用镜像：只返回原始 GitHub 地址
        assert_eq!(expand_github_mirror_urls(original, false, &mirrors), vec![original]);
        // 非 GitHub 地址不展开
        let other = "https://example.com/file.bin";
        assert_eq!(expand_github_mirror_urls(other, true, &mirrors), vec![other]);
    }

    #[test]
    fn ordered_uri_indices_promotes_direct_github_uri_over_legacy_mirrors() {
        let mirrors = vec!["gh-proxy.com".to_string(), "ghfast.top".to_string()];
        let original = "https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin".to_string();
        let mirror1 = "https://gh-proxy.com/https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin".to_string();
        let mirror2 = "https://ghfast.top/https://github.com/MochengCK/Lerxu/releases/download/v1/a.bin".to_string();
        // 旧会话里镜像展开在前，驱动时也必须先试原始地址
        assert_eq!(
            ordered_uri_indices(&[mirror1.clone(), mirror2.clone(), original], &mirrors),
            vec![2, 0, 1]
        );
        // 普通多 URI 保持原顺序
        assert_eq!(
            ordered_uri_indices(
                &["https://example.com/a".to_string(), "https://example.com/b".to_string()],
                &mirrors
            ),
            vec![0, 1]
        );
        assert!(is_github_mirror_url(&mirror1, &mirrors));
        assert!(!is_github_mirror_url(
            "https://example.com/a",
            &mirrors
        ));
    }

    #[test]
    fn normalize_dir_expands_tilde() {
        assert_eq!(normalize_dir("~"), home_dir());
        assert_eq!(normalize_dir("~/Downloads"), home_dir().join("Downloads"));
    }

    #[test]
    fn normalize_dir_resolves_relative_to_cwd() {
        let expected = std::env::current_dir().unwrap().join("rel/dir");
        assert_eq!(normalize_dir("rel/dir"), expected);
    }

    #[test]
    fn sftp_options_merge_task_global_and_defaults() {
        let dir = std::env::temp_dir().join(format!("xfer-sftp-opts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::new(dir.clone(), 1);
        mgr.change_global_option(&serde_json::json!({
            "split": "12",
            "sftp-timeout": "45",
            "sftp-user": "global",
            "sftp-strict-host-key": "true"
        }))
        .unwrap();
        let gid = mgr
            .add_uri(
                vec!["sftp://urluser@example.com/f.bin".into()],
                &serde_json::json!({
                    "dir": dir,
                    "sftp-user": "task",
                    "sftp-private-key": "/tmp/id_ed25519",
                    "sftp-connections": "3"
                }),
                None,
            )
            .unwrap();
        let task = mgr.task_of(&gid).unwrap();
        let o = mgr.sftp_options(&task);
        assert_eq!(o.user.as_deref(), Some("task"));
        assert_eq!(o.private_key, Some(PathBuf::from("/tmp/id_ed25519")));
        assert_eq!(o.connections, 3, "sftp-connections 应覆盖 split");
        assert_eq!(o.timeout_secs, 45);
        assert!(o.strict_host_key);
        assert_eq!(o.known_hosts, mgr.sftp_known_hosts_path());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn restore_empty_path_is_none_not_current_dir() {
        let dir = std::env::temp_dir().join(format!("xfer-sftp-restore-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let session = dir.join("session.json");
        let dl = dir.join("dl");
        std::fs::create_dir_all(&dl).unwrap();
        std::fs::write(
            &session,
            serde_json::to_string_pretty(&serde_json::json!({
                "tasks": [{
                    "gid": "0123456789abcdef",
                    "uris": ["sftp://u@example.com/f.bin"],
                    "dir": dl.to_string_lossy(),
                    "out": "f.bin",
                    "options": {},
                    "status": "paused",
                    "completedLength": 4,
                    "totalLength": 10,
                    // 旧会话/新增后立刻退出：路径还没解析，保存成空串
                    "path": ""
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let mgr = TaskManager::start_with_session(None, None, session);
        let task = mgr.task_of(&Gid::from("0123456789abcdef")).unwrap();
        assert_eq!(task.kind, TaskKind::Sftp);
        assert_eq!(task.status(), Status::Paused);
        {
            let sh = task.shared.lock().unwrap();
            assert!(
                sh.path.is_none(),
                "空路径必须恢复成 None，不能是 Some(\"\")"
            );
            assert_eq!(sh.total_len, Some(10));
            assert_eq!(sh.completed, 4);
            assert_eq!(sh.filename, None);
        }
        drop(mgr);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn session_roundtrip_keeps_uploaded_length() {
        let dir = std::env::temp_dir().join(format!("xfer-uploaded-restore-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let session = dir.join("session.json");
        let dl = dir.join("dl");
        std::fs::create_dir_all(&dl).unwrap();
        std::fs::write(
            &session,
            serde_json::to_string_pretty(&serde_json::json!({
                "tasks": [{
                    "gid": "abcdef0123456789",
                    "uris": ["http://example.com/f.bin"],
                    "dir": dl.to_string_lossy(),
                    "out": "f.bin",
                    "options": {},
                    "status": "paused",
                    "completedLength": 1024,
                    "totalLength": 1024,
                    "uploadedLength": 256,
                    "path": dl.join("f.bin").to_string_lossy()
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let mgr = TaskManager::start_with_session(None, None, session);
        let gid = Gid::from("abcdef0123456789");
        let task = mgr.task_of(&gid).unwrap();
        assert_eq!(task.status(), Status::Paused);
        assert_eq!(task.uploaded_live(), 256, "暂停任务重启后应恢复已上传字节");
        let snap = snapshot(&task);
        assert_eq!(snap.uploaded, 256);
        // 会话再次序列化时也要继续带上，避免下一次重启丢失
        let saved = mgr.session_json();
        assert_eq!(saved["tasks"][0]["uploadedLength"], json!(256));
        drop(mgr);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// MCP 独立会话 → 应用会话：按 gid 去重、重复启动幂等、删掉的不会复活。
    #[test]
    fn imports_mcp_tasks_once_and_never_resurrects() {
        let root = std::env::temp_dir().join(format!("xfer-mcp-import-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("mcp")).unwrap();
        let session = root.join("session.json");
        std::fs::write(&session, r#"{"tasks":[]}"#).unwrap();
        std::fs::write(
            root.join("mcp").join("session.json"),
            serde_json::to_string_pretty(&json!({
                "tasks": [
                    {"gid": "aaa", "status": "complete", "dir": "/tmp/dl",
                     "uris": ["http://example.com/a"], "completedLength": 10, "totalLength": 10},
                    {"gid": "bbb", "status": "waiting", "dir": "/tmp/dl",
                     "uris": ["http://example.com/b"]}
                ]
            }))
            .unwrap(),
        )
        .unwrap();

        let mut value = read_session_file(&session);
        import_mcp_tasks(&mut value, &session);
        let merged = value.expect("导入后应得到会话");
        let gids: Vec<&str> = merged["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["gid"].as_str())
            .collect();
        assert_eq!(gids, vec!["aaa", "bbb"]);
        // 状态原样搬过来：waiting → 暂停是恢复阶段的事，导入不越权
        assert_eq!(merged["tasks"][1]["status"], "waiting");

        // 第二次启动：已导入的 gid 不再重复进来
        let mut again = read_session_file(&session);
        import_mcp_tasks(&mut again, &session);
        assert_eq!(again.unwrap()["tasks"].as_array().unwrap().len(), 2);

        // 用户在应用里删掉 aaa：MCP 会话里还有也不能复活
        let mut only_bbb = Some(json!({"tasks": [
            {"gid": "bbb", "status": "waiting", "dir": "/tmp/dl", "uris": ["http://example.com/b"]}
        ]}));
        import_mcp_tasks(&mut only_bbb, &session);
        let list = only_bbb.unwrap();
        let gids: Vec<&str> = list["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["gid"].as_str())
            .collect();
        assert_eq!(gids, vec!["bbb"]);

        let _ = std::fs::remove_dir_all(&root);
    }

    /// HLS 产物名归一：清单扩展名绝不留在产物名上。
    #[test]
    fn playlist_out_drops_manifest_extension() {
        // .m3u8 / .m3u 是清单文本 → 换成实际容器
        assert_eq!(
            normalize_playlist_out("我的影片.m3u8", false),
            "我的影片.ts"
        );
        assert_eq!(
            normalize_playlist_out("我的影片.M3U8", false),
            "我的影片.ts"
        );
        assert_eq!(normalize_playlist_out("playlist.m3u", false), "playlist.ts");
        // fMP4 清单 → .mp4（分片拼出来的是 fMP4，不是 TS 流）
        assert_eq!(
            normalize_playlist_out("我的影片.m3u8", true),
            "我的影片.mp4"
        );
        assert_eq!(normalize_playlist_out("我的影片.m3u", true), "我的影片.mp4");
        // 带目录的 out（aria2 允许）只动文件名部分
        assert_eq!(
            normalize_playlist_out("videos/2024/我的影片.m3u8", false),
            "videos/2024/我的影片.ts"
        );
    }

    #[test]
    fn playlist_out_fixes_container_and_extensionless() {
        // .ts 但清单是 fMP4 → 纠正为 .mp4；TS 清单则保持 .ts 原样
        assert_eq!(normalize_playlist_out("影片.ts", true), "影片.mp4");
        assert_eq!(normalize_playlist_out("影片.ts", false), "影片.ts");
        // 无扩展名 → 追加容器扩展名
        assert_eq!(normalize_playlist_out("我的影片", false), "我的影片.ts");
        assert_eq!(normalize_playlist_out("我的影片", true), "我的影片.mp4");
        assert_eq!(
            normalize_playlist_out("videos/我的影片", false),
            "videos/我的影片.ts"
        );
        assert_eq!(normalize_playlist_out("我的影片.", true), "我的影片.mp4");
        // 点开头的隐藏名不算"无扩展名"，保持原样
        assert_eq!(normalize_playlist_out(".hidden", false), ".hidden");
    }

    #[test]
    fn playlist_out_respects_explicit_container() {
        // 用户点名要的容器不越权改（只纠正"清单扩展名"与"无扩展名"）
        for out in ["影片.mp4", "影片.mkv", "影片.webm", "影片.aac"] {
            assert_eq!(normalize_playlist_out(out, true), out);
            assert_eq!(normalize_playlist_out(out, false), out);
        }
    }

    #[tokio::test]
    async fn bt_seed_time_option_stored_and_readable() {
        let dir = std::env::temp_dir().join(format!("xfer-seedtime-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::start(dir.clone(), 1);

        // 默认 0（不限时）
        assert_eq!(mgr.bt_seed_time_minutes(), 0);

        // 合法值：存储并可读取（分钟）
        mgr.change_global_option(&serde_json::json!({"bt-seed-time": 120}))
            .expect("bt-seed-time 合法值应被接受");
        assert_eq!(mgr.bt_seed_time_minutes(), 120);
        assert_eq!(
            mgr.get_global_option()["bt-seed-time"],
            serde_json::json!("120")
        );

        // 非法值：告警跳过，不中断整批、不覆盖旧值
        mgr.change_global_option(&serde_json::json!({"bt-seed-time": "abc", "bt-seed-mode": true}))
            .expect("非法值应跳过该键而不失败");
        assert_eq!(mgr.bt_seed_time_minutes(), 120);
        assert_eq!(
            mgr.get_global_option()["bt-seed-mode"],
            serde_json::json!("true")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bt_network_and_storage_options_stored_and_readable() {
        let dir = std::env::temp_dir().join(format!("xfer-netopts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::start(dir.clone(), 1);

        // 网络发现开关（DHT / DHT6 / PEX / LSD / 端口映射）
        mgr.change_global_option(&serde_json::json!({
            "enable-dht": false,
            "enable-dht6": true,
            "enable-peer-exchange": false,
            "bt-enable-lpd": true,
            "bt-port-mapping": false,
        }))
        .expect("网络发现开关应被接受");
        let (dht, dht6, pex, lpd, pmap) = mgr.bt_network_flags();
        assert!(!dht && dht6 && !pex && lpd && !pmap);
        assert_eq!(
            mgr.get_global_option()["enable-dht"],
            serde_json::json!("false")
        );
        assert_eq!(
            mgr.get_global_option()["enable-dht6"],
            serde_json::json!("true")
        );
        assert_eq!(
            mgr.get_global_option()["enable-peer-exchange"],
            serde_json::json!("false")
        );

        // 磁盘缓存（带单位解析）
        mgr.change_global_option(&serde_json::json!({"disk-cache": "128M"}))
            .unwrap();
        assert_eq!(mgr.disk_cache_bytes(), 128 * 1024 * 1024);
        assert_eq!(
            mgr.get_global_option()["disk-cache"],
            serde_json::json!("128M")
        );
        // 非法值：跳过并保留旧值
        mgr.change_global_option(&serde_json::json!({"disk-cache": "12x"}))
            .unwrap();
        assert_eq!(mgr.disk_cache_bytes(), 128 * 1024 * 1024);

        // 磁力存/载种子
        mgr.change_global_option(&serde_json::json!({
            "bt-save-metadata": true,
            "bt-load-saved-metadata": true,
        }))
        .unwrap();
        assert!(mgr.save_metadata_enabled());
        assert!(mgr.load_saved_metadata_enabled());

        // HTTP 续传开关 / UA / 代理
        mgr.change_global_option(&serde_json::json!({
            "continue": false,
            "user-agent": "TestUA/1.0",
            "all-proxy": "http://127.0.0.1:8080",
            "no-proxy": "localhost",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(g["continue"], serde_json::json!("false"));
        assert_eq!(g["user-agent"], serde_json::json!("TestUA/1.0"));
        assert_eq!(g["all-proxy"], serde_json::json!("http://127.0.0.1:8080"));
        assert_eq!(g["no-proxy"], serde_json::json!("localhost"));
        // client 重建后仍可用（不 panic、UA 生效）
        assert!(mgr
            .client
            .read()
            .unwrap()
            .get("http://127.0.0.1:1/")
            .build()
            .is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// CLI 注入的代理必须**立刻生效**。
    ///
    /// `set_initial_options` 早先只把选项写进全局 map、不重建 HTTP 客户端，
    /// 而客户端是构造时用默认值建的（无代理 + 引擎默认 UA）——于是桌面端
    /// 每次启动通过 `--all-proxy` 注入的代理形同虚设，下载仍走直连。对按
    /// 地区/机房 IP 拦截的 CDN（在线视频站的 HLS 清单很常见）表现为
    /// "配置里明明有代理，下载却 403"。
    ///
    /// 这里用一个"假代理"验证：客户端若真的带上了代理，请求会打到本地假
    /// 代理端口并拿到我们伪造的响应；没带代理时请求会去解析 `example.invalid`
    /// 而失败。全程离线。
    #[tokio::test]
    async fn initial_options_rebuild_http_client_with_proxy() {
        use std::io::{Read as _, Write as _};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_in_thread = hits.clone();
        // 非阻塞 + 30s 上限：拿到请求立刻回伪造响应（正常路径毫秒级返回）；
        // 客户端没带代理时请求根本不会打到这个端口，线程到期自行退出，
        // 测试不会挂死（全量并行跑用例时机器繁忙，窗口必须留够）
        let proxy = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while std::time::Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        sock.set_nonblocking(false).ok();
                        let mut buf = [0u8; 2048];
                        let _ = sock.read(&mut buf);
                        let _ =
                            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\n\r\nPROXIED");
                        hits_in_thread.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => return,
                }
            }
        });

        let dir = std::env::temp_dir().join(format!("xfer-init-proxy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::start(dir.clone(), 1);
        // 模拟引擎启动时由命令行注入的运行时选项（桌面端每次启动都走这里）。
        // **注入必须立刻返回**：构建 reqwest 客户端要读系统证书库（macOS 上
        // 是钥匙串，实测 0.5~2.5s），同步做会把「引擎可响应 RPC」推到 4s 上下，
        // 顶着应用侧 5s 的 RPC 超时（表现为引擎版本 Unknown、任务列表拉不出来）。
        let t0 = std::time::Instant::now();
        mgr.set_initial_options(&[
            ("all-proxy".to_string(), format!("http://127.0.0.1:{port}")),
            ("user-agent".to_string(), "UnitUA/9".to_string()),
        ]);
        let inject_cost = t0.elapsed();
        assert!(
            inject_cost < Duration::from_millis(200),
            "set_initial_options 不应阻塞在客户端构建上（实际 {inject_cost:?}）"
        );

        // 重建在后台线程进行：轮询等新客户端上线。
        // 判据必须是**拿到假代理的响应**——旧客户端仍会走环境变量代理
        // （`HTTP_PROXY` 等）并拿到一个 502 响应体，那是成功的 HTTP 响应
        // 而不是 Err，只看"请求是否返回"会把旧客户端误判为就绪。
        let mut body = String::new();
        for _ in 0..60 {
            let client = mgr.client.read().unwrap().clone();
            let req = client.get("http://example.invalid/should-go-through-proxy");
            if let Ok(Ok(resp)) = tokio::time::timeout(Duration::from_millis(500), req.send()).await
            {
                let text = resp.text().await.unwrap_or_default();
                if text == "PROXIED" {
                    body = text;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            body, "PROXIED",
            "set_initial_options 注入的 all-proxy 没有生效（等待后台重建超时）"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1, "请求没有打到代理端口");
        assert_eq!(
            mgr.get_global_option()["all-proxy"],
            serde_json::json!(format!("http://127.0.0.1:{port}"))
        );

        // 幂等：同一组值再触发一次不应重建。应用端启动后会连续推送多次全局
        // 配置（system / user 各一次，且都带 user-agent），不去重就是每次
        // 白等一次客户端构建，叠加起来正是 RPC 超时的来源。
        assert!(!mgr.rebuild_http_client(), "值未变化时不应重复重建客户端");
        // 值真变了才重建；且 set_initial_options 内部已按新值触发过一次，
        // 紧随其后再调应被签名去重挡下
        mgr.set_initial_options(&[("user-agent".to_string(), "UnitUA/10".to_string())]);
        assert!(
            !mgr.rebuild_http_client(),
            "set_initial_options 已按新值触发重建，紧随其后应被跳过"
        );

        proxy.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 客户端重建期间，任务驱动必须等在门口：否则会话恢复的任务会拿旧
    /// 客户端直连（配置里填了代理、下载却仍 403）。
    #[tokio::test]
    async fn wait_client_ready_blocks_until_rebuild_done() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!("xfer-client-gate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::start(dir.clone(), 1);

        // 先置"重建进行中"，再让等待方起来（顺序反了就成了"先放行才置忙"）
        mgr.client_busy.send_replace(true);
        let done = Arc::new(AtomicBool::new(false));
        let done_in_task = done.clone();
        let mgr_in_task = mgr.clone();
        let waiter = tokio::spawn(async move {
            mgr_in_task.wait_client_ready().await;
            done_in_task.store(true, Ordering::SeqCst);
        });

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!done.load(Ordering::SeqCst), "重建未完成时不应放行任务");

        // 构建完成 → 放行
        mgr.client_busy.send_replace(false);
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("重建完成后应立刻唤醒等待方")
            .unwrap();
        assert!(done.load(Ordering::SeqCst));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// HLS 分片并发只认用户**显式**写过的连接数选项。
    ///
    /// 回归点：原先一律取 `min(split, max-connection-per-server)`，而这两个键
    /// 没设置时都取默认 16 —— 用户把"每服务器最大连接数"调到 128（桌面设置页
    /// 里就有这一项）实际仍只跑 16 路，调高完全无效。
    #[tokio::test]
    async fn hls_concurrency_uses_explicit_connection_options() {
        let tmp = std::env::temp_dir().join(format!("xfer-hls-conn-{}", std::process::id()));
        let mgr = TaskManager::new(tmp.clone(), 5);
        let gid = mgr
            .add_uri(
                vec!["http://127.0.0.1:1/movie.m3u8".into()],
                &serde_json::json!({"pause": "true"}),
                None,
            )
            .unwrap();
        let task = mgr.task_of(&gid).unwrap();
        let conn = || mgr.playlist_options(&task, &Vec::new()).concurrency;

        // 谁都没设 → 默认
        assert_eq!(conn(), DEFAULT_HLS_CONNECTIONS);

        // 用户调高"每服务器最大连接数" → 跟着上去（封顶）
        mgr.change_global_option(&serde_json::json!({"max-connection-per-server": "128"}))
            .unwrap();
        assert_eq!(conn(), MAX_HLS_CONNECTIONS);
        assert_eq!(
            MAX_HLS_CONNECTIONS, 64,
            "上限口径：显式调高要有实质效果，但不能无上限（路数越高单段越慢、内存越吃）"
        );

        // 显式把 split 调小（"别太猛"）→ 以小的为准
        mgr.change_global_option(&serde_json::json!({"split": "4"}))
            .unwrap();
        assert_eq!(conn(), 4);

        // 专用键优先
        mgr.change_global_option(&serde_json::json!({"hls-concurrency": "8"}))
            .unwrap();
        assert_eq!(conn(), 8);

        // 任务级覆盖全局
        mgr.change_option(&gid, &serde_json::json!({"hls-concurrency": "2"}))
            .unwrap();
        assert_eq!(conn(), 2);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// HLS 全局选项（应用「偏好设置 → 传输设置」里那几项）：
    /// 合法值存下、非法值只跳过该键（不中断整批、不覆盖已存值），
    /// **空串按"恢复默认"接受** —— 用户把某项改回「自动」时必须真的写进去，
    /// 否则引擎会一直沿用上一次的值。
    #[tokio::test]
    async fn hls_global_options_validate_and_store() {
        let dir = std::env::temp_dir().join(format!("xfer-hls-globals-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::new(dir.clone(), 1);

        mgr.change_global_option(&serde_json::json!({
            "hls-variant": "worst",
            "hls-write-mode": "ordered",
            "hls-concurrency": "32",
            "hls-segment-retries": "5",
            "hls-probe-size": false,
            "hls-live-stall-timeout": "600",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(g["hls-variant"], serde_json::json!("worst"));
        assert_eq!(g["hls-write-mode"], serde_json::json!("ordered"));
        assert_eq!(g["hls-concurrency"], serde_json::json!("32"));
        assert_eq!(g["hls-segment-retries"], serde_json::json!("5"));
        assert_eq!(g["hls-probe-size"], serde_json::json!("false"));
        assert_eq!(g["hls-live-stall-timeout"], serde_json::json!("600"));

        // 非法值：跳过该键（保留原值），整批其余键照常生效
        mgr.change_global_option(&serde_json::json!({
            "hls-concurrency": "0",
            "hls-write-mode": "random",
            "hls-variant": "worst",
            "hls-live-stall-timeout": "two-min",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(
            g["hls-concurrency"],
            serde_json::json!("32"),
            "非法并发不应覆盖旧值"
        );
        assert_eq!(
            g["hls-write-mode"],
            serde_json::json!("ordered"),
            "非法落盘方式不应覆盖旧值"
        );
        assert_eq!(
            g["hls-live-stall-timeout"],
            serde_json::json!("600"),
            "非法停滞秒数不应覆盖旧值"
        );

        // 空串 = 恢复默认
        mgr.change_global_option(&serde_json::json!({
            "hls-concurrency": "",
            "hls-write-mode": "",
            "hls-live-stall-timeout": "",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(
            g["hls-concurrency"],
            serde_json::json!(""),
            "空串必须被接受（恢复自动）"
        );
        assert_eq!(
            g["hls-write-mode"],
            serde_json::json!(""),
            "空串必须被接受（恢复乱序）"
        );
        assert_eq!(
            g["hls-live-stall-timeout"],
            serde_json::json!(""),
            "空串必须被接受（恢复默认 120 秒）"
        );

        // 0 = 合法（不按停滞自动收尾），不能被当成非法值跳过
        mgr.change_global_option(&serde_json::json!({"hls-live-stall-timeout": "0"}))
            .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(g["hls-live-stall-timeout"], serde_json::json!("0"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// FLV 帧停滞收尾全局选项（`flv-live-stall-timeout`）的白名单与校验：
    /// 正例入库、非法值跳过且不覆盖旧值、空串 = 恢复默认、0 = 不自动收尾。
    #[tokio::test]
    async fn flv_live_stall_timeout_validate_and_store() {
        let dir = std::env::temp_dir().join(format!("xfer-flv-globals-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::new(dir.clone(), 1);

        mgr.change_global_option(&serde_json::json!({
            "flv-live-stall-timeout": "45",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(g["flv-live-stall-timeout"], serde_json::json!("45"));

        // 非法值：跳过该键（保留原值）
        mgr.change_global_option(&serde_json::json!({
            "flv-live-stall-timeout": "one-minute",
        }))
        .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(
            g["flv-live-stall-timeout"],
            serde_json::json!("45"),
            "非法停滞秒数不应覆盖旧值"
        );

        // 空串 = 恢复默认
        mgr.change_global_option(&serde_json::json!({"flv-live-stall-timeout": ""}))
            .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(
            g["flv-live-stall-timeout"],
            serde_json::json!(""),
            "空串必须被接受（恢复默认 60 秒）"
        );

        // 0 = 合法（不按停滞自动收尾）
        mgr.change_global_option(&serde_json::json!({"flv-live-stall-timeout": "0"}))
            .unwrap();
        let g = mgr.get_global_option();
        assert_eq!(g["flv-live-stall-timeout"], serde_json::json!("0"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 直播录制身份随会话持久化：重启后（完成/暂停的）录制任务仍保持
    /// "录制任务"形态 —— UI 靠 `isLive` 决定卡片走不走录制布局
    /// （录制图标 + 状态 + 已录制 横杠行），丢了它就会回落成普通任务。
    #[tokio::test]
    async fn live_identity_survives_session_restore() {
        let dir = std::env::temp_dir().join(format!("xfer-live-session-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let session = dir.join("session.json");
        let _ = std::fs::remove_file(&session);

        let mgr = TaskManager::start_with_session(Some(dir.clone()), Some(1), session.clone());
        let gid = mgr
            .add_uri(
                vec!["http://127.0.0.1:1/live.m3u8".into()],
                &serde_json::json!({"pause": "true"}),
                None,
            )
            .unwrap();
        {
            let task = mgr.task_of(&gid).unwrap();
            task.live.store(true, Ordering::Relaxed);
            task.live_recorded_ms.store(123_456, Ordering::Relaxed);
        }
        mgr.save_session().unwrap();
        drop(mgr);

        let mgr2 = TaskManager::start_with_session(None, None, session);
        let task2 = mgr2.task_of(&gid).unwrap();
        assert!(
            task2.live.load(Ordering::Relaxed),
            "重启后仍应保持录制身份（isLive）"
        );
        assert_eq!(task2.live_recorded_ms.load(Ordering::Relaxed), 123_456);
        let st = crate::task::status_json_native(&task2);
        assert_eq!(st["isLive"], serde_json::json!(true));
        assert_eq!(st["liveRecordedMs"], serde_json::json!(123_456));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn change_option_task_limit_overrides_global() {
        let tmp = std::env::temp_dir().join(format!("xfer-diag-{}", std::process::id()));
        let mgr = TaskManager::new(tmp.clone(), 5);
        let gid = mgr
            .add_uri(
                vec!["http://127.0.0.1:1/file.bin".into()],
                &serde_json::json!({"pause": "true"}),
                None,
            )
            .unwrap();
        let task = mgr.task_of(&gid).unwrap();

        // 全局 1M；单任务未设置 → 跟随全局
        mgr.change_global_option(&serde_json::json!({"max-overall-download-limit": "1M"}))
            .unwrap();
        assert_eq!(
            task.http_task_limiter().rate(),
            1024 * 1024,
            "未设置单任务限速时应跟随全局 1M"
        );

        // 单任务 5M > 全局 1M → 单任务优先生效（回归：此前取 min 恒为全局 1M）
        mgr.change_option(&gid, &serde_json::json!({"max-download-limit": "5M"}))
            .unwrap();
        assert_eq!(
            task.task_dl_limit.load(Ordering::Relaxed),
            5 * 1024 * 1024,
            "atomic mirror should be 5M"
        );
        assert_eq!(
            task.http_task_limiter().rate(),
            5 * 1024 * 1024,
            "单任务限速应覆盖全局（可高于全局）"
        );

        // 单任务低于全局 → 取单任务值
        mgr.change_option(&gid, &serde_json::json!({"max-download-limit": "500K"}))
            .unwrap();
        assert_eq!(
            task.http_task_limiter().rate(),
            500 * 1024,
            "单任务低于全局时取单任务值"
        );

        // 清空单任务限速 → 回落跟随全局
        mgr.change_option(&gid, &serde_json::json!({"max-download-limit": ""}))
            .unwrap();
        assert_eq!(
            task.http_task_limiter().rate(),
            1024 * 1024,
            "清空单任务限速后应回落跟随全局 1M"
        );
        std::fs::remove_dir_all(&tmp).ok();
    }

    // ------------------------------------------------------------------
    // 逐任务自定义请求头（Referer / Cookie / User-Agent）
    // ------------------------------------------------------------------

    /// aria2 风格的 `header` 数组 + `user-agent` 便捷键都要能解析出来。
    #[test]
    fn parse_task_headers_accepts_aria2_style_options() {
        let mut t = HashMap::new();
        t.insert(
            "header".to_string(),
            r#"["Referer: https://a/b","Cookie: s=1"]"#.to_string(),
        );
        t.insert("user-agent".to_string(), "LerxuTest/1.0".to_string());
        let h = parse_task_headers(&t, &HashMap::new());
        assert_eq!(h.len(), 3);
        let get = |name: &str| {
            h.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(get("referer"), Some("https://a/b"));
        assert_eq!(get("cookie"), Some("s=1"));
        assert_eq!(get("user-agent"), Some("LerxuTest/1.0"));
    }

    /// 任务级 `header` 覆盖全局同名头；全局头里非重名的仍保留；
    /// CRLF 分行形态（全局选项 / CLI 写法）同样支持。
    #[test]
    fn parse_task_headers_task_overrides_global() {
        let mut g = HashMap::new();
        g.insert(
            "header".to_string(),
            "Referer: https://global\r\nX-Global: 1".to_string(),
        );
        let mut t = HashMap::new();
        t.insert("header".to_string(), "Referer: https://task".to_string());
        let h = parse_task_headers(&t, &g);
        let get = |name: &str| {
            h.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(get("referer"), Some("https://task"), "任务级应覆盖全局");
        assert_eq!(get("x-global"), Some("1"), "非重名的全局头应保留");
    }

    /// 危险/非法项必须被丢弃：`Range` 覆盖会让分段错位；便捷键
    /// `referer` 与 `header` 里的同名行合并为一条（后者为准）。
    #[test]
    fn parse_task_headers_drops_range_and_dedups_referer() {
        let mut t = HashMap::new();
        t.insert(
            "header".to_string(),
            r#"["Referer: https://from-header","Range: bytes=0-1","NoColonLine"]"#.to_string(),
        );
        t.insert("referer".to_string(), "https://from-option".to_string());
        let h = parse_task_headers(&t, &HashMap::new());
        assert!(
            !h.iter().any(|(k, _)| k.eq_ignore_ascii_case("range")),
            "Range 必须被丢弃"
        );
        let referers: Vec<&String> = h
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("referer"))
            .map(|(_, v)| v)
            .collect();
        assert_eq!(referers.len(), 1, "同名头只留一条");
        assert_eq!(referers[0], "https://from-option");
    }

    /// 端到端：经 `add_uri` 建的任务，其逐任务头能被读出来
    /// （任何一环漏传都会让浏览器侧带 Cookie 的下载退化成 403）。
    #[tokio::test]
    async fn added_task_exposes_custom_headers() {
        let dir = std::env::temp_dir().join(format!("xfer-hdr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::start(dir.clone(), 1);
        let gid = mgr
            .add_uri(
                vec!["http://127.0.0.1:1/never.bin".to_string()],
                &serde_json::json!({
                    "dir": dir.to_string_lossy(),
                    "header": ["Referer: https://site.example/watch", "Cookie: sid=9"],
                    "user-agent": "LerxuAndroid/1.0"
                }),
                None,
            )
            .expect("add_uri 应成功");
        let task = mgr.task_of(&gid).expect("任务应可查");
        let h = mgr.task_headers(&task);
        let get = |name: &str| {
            h.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(get("referer"), Some("https://site.example/watch"));
        assert_eq!(get("cookie"), Some("sid=9"));
        assert_eq!(get("user-agent"), Some("LerxuAndroid/1.0"));

        // 同一份头也必须进入分片选项（探测 / 分片 / 单连接三条路径同源）
        let opts = mgr.split_options(&task);
        assert!(
            opts.headers.iter().any(
                |(k, v)| k.eq_ignore_ascii_case("referer") && v == "https://site.example/watch"
            ),
            "分片下载路径未带上逐任务头"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 添加阶段预览：没有已有数据立即 done；有半成品时异步轮询到 done。
    #[tokio::test]
    async fn preview_bt_reports_existing_data_asynchronously() {
        use sha1::{Digest, Sha1};
        use std::collections::BTreeMap;
        use xfer_bencode::{bytes, dict, encode, int};

        let root = std::env::temp_dir().join(format!(
            "xfer-preview-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let data = b"abcd";
        let mut hashes = Vec::new();
        for chunk in data.chunks(2) {
            let mut h = Sha1::new();
            h.update(chunk);
            hashes.extend_from_slice(&h.finalize());
        }
        let info = dict(BTreeMap::from([
            (b"name".to_vec(), bytes("payload.bin")),
            (b"piece length".to_vec(), int(2)),
            (b"length".to_vec(), int(4)),
            (b"pieces".to_vec(), bytes(hashes)),
        ]));
        let top = dict(BTreeMap::from([(b"info".to_vec(), info)]));
        use base64::Engine;
        let tb64 = base64::engine::general_purpose::STANDARD.encode(encode(&top));
        let dir = root.to_string_lossy().to_string();
        let call = || serde_json::json!({"torrent": tb64.clone(), "dir": dir.clone()});
        let mgr = TaskManager::new(root.clone(), 1);

        // 磁盘上没有数据：不需要后台校验，首包就是 done。
        let r = mgr.preview_bt(&call()).unwrap();
        assert_eq!(r["state"], "done");
        assert_eq!(r["hasExistingData"], false);
        assert_eq!(r["verifiedLength"], 0);
        assert_eq!(r["totalLength"], 4);

        // 只有前一片：首包 verifying，轮询到 done 后继承 2 字节。
        std::fs::write(root.join("payload.bin"), b"ab").unwrap();
        let r = mgr.preview_bt(&call()).unwrap();
        assert_eq!(r["state"], "verifying");
        let mut done = None;
        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let r = mgr.preview_bt(&call()).unwrap();
            if r["state"] == "done" {
                done = Some(r);
                break;
            }
        }
        let done = done.expect("预览轮询应在超时前完成");
        assert_eq!(done["verifiedLength"], 2);
        assert_eq!(done["hasExistingData"], true);
        assert_eq!(done["files"][0]["verifiedLength"], 2);

        // 预览完成后添加任务：片位图被消费并挂到任务上，引擎首次启动直接复用。
        let gid = mgr
            .add_torrent(&tb64, &serde_json::json!({"dir": dir.clone()}), None)
            .unwrap();
        let task = mgr.task_of(&gid).unwrap();
        assert_eq!(
            task.bt_preverified_bitfield.lock().unwrap().as_deref(),
            Some(&[0b1000_0000u8][..])
        );
        // 同一次预览结果只能消费一次：再次添加应回到正常校验流程。
        let gid2 = mgr
            .add_torrent(&tb64, &serde_json::json!({"dir": dir.clone()}), None)
            .unwrap();
        let task2 = mgr.task_of(&gid2).unwrap();
        assert!(task2.bt_preverified_bitfield.lock().unwrap().is_none());

        let _ = std::fs::remove_dir_all(&root);
    }

    /// 引擎自身不内置任何来源；内置项由应用注入，且只注入一次。
    #[test]
    fn seed_antileech_defaults_is_idempotent() {
        let dir = std::env::temp_dir().join(format!(
            "xfer-antileech-seed-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = TaskManager::new(dir.clone(), 1);

        // 默认：引擎不内置任何来源 / 规则
        let cfg = mgr.antileech_config_json();
        assert_eq!(cfg["sources"].as_array().unwrap().len(), 0);
        assert_eq!(cfg["rules"].as_array().unwrap().len(), 0);

        let seed = serde_json::json!({
            "sources": [{"id": "builtin-a", "name": "A", "url": "https://example.com/a.txt"}],
            "rules": [{"label": "L", "target": "peer_id", "pattern": "-XL"}]
        });
        let cfg = mgr.seed_antileech_defaults(&seed).unwrap();
        assert_eq!(cfg["sources"].as_array().unwrap().len(), 1);
        assert_eq!(cfg["sources"][0]["builtin"], true);
        assert_eq!(cfg["rules"].as_array().unwrap().len(), 1);

        // 同一 id 再次注入：只校正 URL，不重复追加
        let seed2 = serde_json::json!({
            "sources": [{"id": "builtin-a", "name": "A", "url": "https://example.com/b.txt"}]
        });
        let cfg = mgr.seed_antileech_defaults(&seed2).unwrap();
        let sources = cfg["sources"].as_array().unwrap();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0]["url"], "https://example.com/b.txt");

        // 用户删光后再注入：不补回
        mgr.set_antileech_config(&serde_json::json!({"sources": []}))
            .unwrap();
        let cfg = mgr.seed_antileech_defaults(&seed).unwrap();
        assert_eq!(cfg["sources"].as_array().unwrap().len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
