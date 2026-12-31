//! HTTP(S) 下载：探测（总长度 / 文件名 / Range 支持）、单连接流式下载
//! 与多连接分片下载（见 [`split`] 模块：单写线程调度 + 工作窃取对冲
//! + 段级控制文件断点续传）。HLS（M3U8）播放列表下载见 [`playlist`]，
//! HTTP-FLV 直播录制见 [`flv`]。

mod adaptive;
mod flv;
mod playlist;
mod split;
#[cfg(test)]
mod testutil;

pub use adaptive::{AdaptiveConfig, AdaptiveScheduler, ConnPerf, ScheduleAction};
pub use flv::{
    default_filename as flv_default_filename, has_live_ctrl as flv_has_live_ctrl,
    live_resume_point as flv_live_resume_point, record_flv, FlvDone, FlvOptions, FlvStats,
};
pub use playlist::{
    default_filename as playlist_default_filename, download_playlist, fetch_plan,
    has_live_ctrl as playlist_has_live_ctrl, live_resume_point as playlist_live_resume_point,
    record_playlist, resume_point as playlist_resume_point, seg_dir_for as playlist_seg_dir,
    PlaylistDone, PlaylistOptions, PlaylistPlan, PlaylistStats, Segment as PlaylistSegment,
    SegmentKey as PlaylistKey, DEFAULT_SEGMENT_RETRIES,
};
pub(crate) use xfer_types::rate;
pub use xfer_types::rate::RateLimiter;
pub use split::{
    ctrl_path, download_split, ConnSnapshot, PieceSnapshot, PieceTrack, SplitDone, SplitOptions,
    SplitStats,
};

use std::time::Duration;

use futures_util::StreamExt;
use tokio_util::sync::CancellationToken;

use xfer_types::{text as charset_text, ENGINE_NAME, ENGINE_VERSION};

/// 构建 HTTP 客户端（全局共享）。
///
/// - UA 按引擎名/版本派生（可通过 `user-agent` 全局选项覆盖）；
/// - 可选 HTTP 代理（`all-proxy` 全局选项，空 = 直连）；
/// - 不启用自动解压（保证 Content-Length 与线上字节一致）；
/// - 连接 10s、读 30s 超时；无整体超时（大文件流式下载）；
/// - TCP_NODELAY：流式分块传输关闭 Nagle，避免小块合并延迟。
pub fn build_client() -> reqwest::Client {
    build_client_with(None, None, None)
}

/// 按用户配置构建 HTTP 客户端：`user_agent`（None = 引擎默认 UA）、
/// `proxy`（None/空 = 直连，否则为 `http://host:port` 形式代理地址）、
/// `no_proxy`（None/空 = 不过滤，逗号分隔的直连主机/网段，支持
/// `.example.com` 后缀与 `192.168.0.0/16` 网段写法）。
///
/// `no-proxy` 作用于 `all-proxy` 配置的代理；走环境变量代理
/// （`HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY`，reqwest 默认读取）时由
/// `NO_PROXY` 环境变量本身控制。
pub fn build_client_with(
    user_agent: Option<&str>,
    proxy: Option<&str>,
    no_proxy: Option<&str>,
) -> reqwest::Client {
    build_client_inner(user_agent, proxy, no_proxy, false)
}

/// 构建**强制直连**客户端：忽略 `all-proxy`，同时关闭 reqwest 对
/// `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` 等环境变量代理的自动读取。
/// 用于 GitHub 路由探测和镜像兜底时确认本机网络能否直连目标。
pub fn build_direct_client_with(user_agent: Option<&str>) -> reqwest::Client {
    build_client_inner(user_agent, None, None, true)
}

fn build_client_inner(
    user_agent: Option<&str>,
    proxy: Option<&str>,
    no_proxy: Option<&str>,
    force_direct: bool,
) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .user_agent(user_agent
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("{ENGINE_NAME}/{ENGINE_VERSION}")))
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::default())
        // 不让 reqwest 在跟随重定向时用“上一跳 URL”覆盖任务级 Referer：
        // B 站签名直链会 302 到另一台 CDN 主机，最终主机校验的是页面
        // Referer，被覆盖成 CDN 自身地址后会直接 403。关掉自动 Referer 后
        // 调用方下发的 Referer 会原样带到每一跳。
        .referer(false)
        .tcp_nodelay(true);
    if force_direct {
        builder = builder.no_proxy();
    }
    if let Some(p) = proxy.filter(|s| !s.trim().is_empty()) {
        if let Ok(mut pr) = reqwest::Proxy::all(p) {
            // 直连例外（no-proxy）：此前该选项只被存储从未生效，代理环境里
            // 局域网/回环地址也被塞进代理，本可直连的地址反而失败
            if let Some(np) = no_proxy
                .filter(|s| !s.trim().is_empty())
                .and_then(reqwest::NoProxy::from_string)
            {
                pr = pr.no_proxy(Some(np));
            }
            builder = builder.proxy(pr);
        }
    }
    builder.build().expect("构建 HTTP 客户端失败")
}

/// 逐任务自定义请求头（`(名称, 值)`，名称大小写按调用方给出）。
///
/// 用于把浏览器侧的真实请求上下文（`Referer` / `Cookie` / `User-Agent`）
/// 带进下载请求——需要请求头校验的地址缺少它们必然 403。
pub type RequestHeaders = Vec<(String, String)>;

/// 会被丢弃的请求头：要么破坏下载语义，要么与客户端自身行为冲突。
///
/// - `range`：区间由引擎按分段进度计算，覆盖会让续传位图与磁盘错位
/// - `host`：虚拟主机由客户端按 URL 决定（覆盖会导致请求打错站点）
/// - `content-length`：请求体长度，引擎不发请求体
/// - `connection` / `accept-encoding`：连接与压缩编码由客户端接管
///
/// 注意**不包含 `origin`**：是否携带由调用方决定。浏览器对跨域 GET
/// 不会带 `Origin`，伪造 `Origin` 是 CDN/WAF 判定伪造请求的典型特征，
/// 会被直接 403——调用方应自行避免下发该头。
const DROPPED_REQUEST_HEADERS: [&str; 5] = [
    "range",
    "host",
    "content-length",
    "connection",
    "accept-encoding",
];

/// 解析 `Name: value` 形式的请求头行（忽略空行）。
///
/// - 无冒号、名称为空、值含 CR/LF 或非可见 ASCII → 整行丢弃
/// - 命中 [`DROPPED_REQUEST_HEADERS`] → 丢弃
/// - 同名重复（大小写不敏感）：后出现的覆盖先出现的，保留首次出现的位置
pub fn parse_header_lines<I, S>(lines: I) -> RequestHeaders
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out: RequestHeaders = Vec::new();
    for line in lines {
        let line = line.as_ref().trim_end_matches(['\r', '\n']);
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty() || value.is_empty() {
            continue;
        }
        if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err()
            || reqwest::header::HeaderValue::from_str(value).is_err()
        {
            continue;
        }
        if DROPPED_REQUEST_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        match out
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
        {
            Some(slot) => slot.1 = value.to_string(),
            None => out.push((name.to_string(), value.to_string())),
        }
    }
    out
}

/// 把自定义请求头逐条挂到请求上（入参应已经过 [`parse_header_lines`]）。
pub(crate) fn apply_headers(
    mut req: reqwest::RequestBuilder,
    headers: &[(String, String)],
) -> reqwest::RequestBuilder {
    for (name, value) in headers {
        req = req.header(name.as_str(), value.as_str());
    }
    req
}

/// 下载相关错误。`Cancelled` 表示主动暂停/移除，不是任务失败。
#[derive(Debug, Clone, thiserror::Error)]
pub enum HttpError {
    #[error("连接服务器失败: {0}")]
    Connect(String),
    #[error("连接超时")]
    Timeout,
    #[error("资源不存在或不可访问 (HTTP {0})")]
    Http(u16),
    #[error("服务器响应异常: {0}")]
    Protocol(String),
    /// 响应体短于请求区间（服务器中途断流，干净 EOF）——瞬时、
    /// 可再生，重试即可，不视为协议违约（线上"99% 卡死"根因：
    /// 尾段短读风暴把整个失败预算耗尽，任务被误杀）。
    #[error("响应体短于请求区间")]
    ShortRead,
    /// 服务器探测时支持 Range，但实际分段请求不配合——
    /// 调用方应回退单连接模式（此时本地文件已被截断为连续前缀）。
    #[error("服务器不支持分段下载: {0}")]
    NotSplittable(String),
    /// 目标地址返回的内容不是 M3U8 清单（内容嗅探落空）。
    ///
    /// 调用方据此回退普通 HTTP 下载：把"看起来像清单、实际是普通
    /// 资源"的地址当播放列表处理会把整个响应体下载成产物。
    #[error("目标内容不是 M3U8 播放列表")]
    NotPlaylist,
    /// 目标地址返回的内容不是 FLV 直播流（无 FLV 文件头，或压根不是
    /// FLV）。调用方据此回退普通 HTTP 下载。
    #[error("目标内容不是 FLV 直播流")]
    NotFlv,
    #[error("本地写入失败: {0}")]
    Io(String),
    #[error("已取消")]
    Cancelled,
}

impl HttpError {
    /// 从 reqwest 错误归类。
    pub fn from_reqwest(e: &reqwest::Error) -> Self {
        if e.is_timeout() {
            Self::Timeout
        } else if e.is_connect() {
            Self::Connect(e.to_string())
        } else {
            Self::Protocol(e.to_string())
        }
    }

    /// 是否为可重试的瞬时失败（连接类/超时/中途断流/5xx）。
    ///
    /// 4xx、本地 IO、取消都不重试：重试只会重复同一个确定性结果。
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout | Self::Connect(_) | Self::Protocol(_) | Self::ShortRead => true,
            Self::Http(code) => *code >= 500,
            Self::NotSplittable(_) | Self::NotPlaylist | Self::NotFlv | Self::Io(_)
            | Self::Cancelled => false,
        }
    }

    /// 分片/清单下载里"值得**原地**再试一次"的错误：在 [`Self::is_retryable`]
    /// 之上补三类"过一会儿再来就好"的状态码。
    ///
    /// - `408` 请求超时、`425` Too Early：CDN 边缘节点的瞬时状态；
    /// - `429` 限流：**必须**靠退避重试，直接放弃等于把站点限流当故障；
    ///
    /// 刻意**不含** `401` / `403` / `410`：这三类是"**这一个地址**已经不认了"
    /// （签名过期、防盗链、资源被摘），原地重发同一个 URL 只会拿到同样的拒绝。
    /// 正确的恢复动作是**重取清单换一批新地址** —— 那由清单级重试负责
    /// （引擎 `drive_playlist` 把 401/403/410 也算瞬态，每次重试都重新拉清单）。
    /// 这两层分工是刻意的：分片级只做"同址重发"，跨址的恢复留给上层。
    pub fn is_retryable_segment(&self) -> bool {
        match self {
            Self::Http(code) => matches!(code, 408 | 425 | 429) || *code >= 500,
            other => other.is_retryable(),
        }
    }

    /// 映射到线上协议的任务错误码。
    pub fn error_code(&self) -> i64 {
        match self {
            HttpError::Timeout => 2,
            HttpError::Http(_) => 3,
            HttpError::Connect(_)
            | HttpError::Protocol(_)
            | HttpError::NotSplittable(_)
            | HttpError::NotPlaylist
            | HttpError::NotFlv => 5,
            HttpError::Io(_) => 1,
            HttpError::Cancelled => 0,
            HttpError::ShortRead => 5,
        }
    }
}

/// 探测时的响应体排空上限（见 [`probe_with`]）。
///
/// 只对 206（`Range: 0-0` 正常只回 1 字节）做有界排空，让连接能复用；
/// 200 响应体是**整个资源**，读 64KB 纯属白费流量/等待（慢服务器上首块
/// 可能要好几百毫秒），统一直接释放。
const PROBE_DRAIN_LIMIT: u64 = 64 * 1024;
/// 探测排空的总时限：即使 206 对端只发响应头、迟迟不给那 1 字节，
/// 也不能让探测跟着挂死；超时直接放弃复用，结果（响应头已拿到）照常返回。
const PROBE_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// 资源探测结果。
#[derive(Debug, Clone)]
pub struct Probe {
    /// 服务器可知的总长度（未知 / chunked 为 None）。
    pub total_len: Option<u64>,
    /// 服务器建议的文件名（Content-Disposition）。
    pub filename: Option<String>,
    /// 服务器是否支持 Range 请求（决定能否断点续传）。
    pub accepts_ranges: bool,
    /// 重定向后的最终 URL（文件名兜底解析用）。
    pub final_url: String,
    /// 响应声明的 MIME 类型（小写，含参数前的部分）。
    pub content_type: Option<String>,
}

impl Probe {
    /// 是否**像是** HLS 播放列表。
    ///
    /// 三条线索任一成立即可（都只是"像"，命中后仍必须读正文确认首行是
    /// `#EXTM3U`，见 [`crate::fetch_plan`] 的 [`HttpError::NotPlaylist`]）：
    ///
    /// 1. 响应声明的 MIME 属于 mpegurl 家族 —— 线上这个头的写法极多：
    ///    `application/vnd.apple.mpegurl`、`application/x-mpegurl`、
    ///    `application/mpegurl`、`audio/mpegurl`、`audio/x-mpegurl`、
    ///    `text/mpegurl`，甚至干脆是 `text/plain`（所以第 2、3 条兜底）；
    /// 2. 地址本身像清单（后缀 `.m3u8` / `.m3u`，或查询串里写明了 HLS，
    ///    见 [`looks_like_hls_url`]）；
    /// 3. 地址路径里有清单的形状（`/hls/`、`playlist.m3u8`、`master.m3u8`…）——
    ///    无扩展名的中转接口基本都长这样。
    pub fn is_playlist_hint(&self) -> bool {
        if let Some(ct) = &self.content_type {
            if mime_is_mpegurl(ct) {
                return true;
            }
        }
        if looks_like_hls_url(&self.final_url) {
            return true;
        }
        let path = path_of(&self.final_url);
        let lower = path.to_ascii_lowercase();
        const HINTS: [&str; 8] = [
            "/hls/",
            "/hls_",
            "_hls.",
            "/m3u8/",
            "playlist.m3u8",
            "playlist.m3u",
            "master.m3u8",
            "index.m3u8",
        ];
        HINTS.iter().any(|h| lower.contains(h))
    }

    /// 是否**像是** FLV（HTTP-FLV 直播的形态：`video/x-flv` 家族 MIME，
    /// 或地址以 `.flv` 结尾）。
    ///
    /// 与 HLS 一样这只是"像"：命中后仍要在正文里验证 FLV 文件头
    /// （`FLV\x01`），不是就回退普通 HTTP 下载（见 [`crate::record_flv`]
    /// 的 [`HttpError::NotFlv`]）。另外调用方通常还要求"服务器没有给出
    /// 总长"才算直播候选 —— 有点播实体的 FLV 走普通下载即可。
    pub fn is_flv_hint(&self) -> bool {
        if let Some(ct) = &self.content_type {
            if mime_is_flv(ct) {
                return true;
            }
        }
        looks_like_flv_url(&self.final_url)
    }
}

/// 取 URL 的路径部分（去查询串 / 片段，再去矩阵参数）。
pub fn path_of(url: &str) -> &str {
    let no_frag = url.split('#').next().unwrap_or(url);
    let path = no_frag.split('?').next().unwrap_or(no_frag);
    path.split(';').next().unwrap_or(path).trim()
}

/// MIME 是否属于 mpegurl（HLS 清单）家族。
///
/// 大小写与 `;charset=…` 参数都要容忍：`Application/VND.Apple.MPEGURL; charset=utf-8`
/// 这种写法真的存在，而它一旦被漏掉，整条任务就会去按普通文件下一份几百字节的清单。
pub fn mime_is_mpegurl(content_type: &str) -> bool {
    let ct = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    ct.contains("mpegurl") || ct.contains("m3u8") || ct.contains("vnd.apple")
}

/// MIME 是否属于 FLV 家族（`video/x-flv` / `application/x-flv` / `video/flv` …）。
pub fn mime_is_flv(content_type: &str) -> bool {
    let ct = content_type
        .split(';')
        .next()
        .unwrap_or(content_type)
        .trim()
        .to_ascii_lowercase();
    ct.contains("flv")
}

/// 常见"类型写在查询串里"的参数名（HLS / FLV 嗅探共用）。
const QUERY_HINT_NAMES: [&str; 12] = [
    "format",
    "fmt",
    "type",
    "output",
    "ext",
    "suffix",
    "filetype",
    "file_type",
    "mediatype",
    "media_type",
    "container",
    "f",
];

/// 查询串里是否**明确声明**了这一路是 HLS。
///
/// 只认"参数值本身就是 HLS"的组合（`format=hls` / `type=m3u8` / `output=m3u8` …），
/// 不去猜语义模糊的参数 —— 宁可漏，也不要让一个普通地址被当成清单去解析。
/// 参数名取自线上常见的中转 / 播放接口。
pub fn hls_query_hint(query: &str) -> bool {
    query_hint_value(query, |v| {
        v == "hls" || v == "m3u8" || v == "m3u" || mime_is_mpegurl(v)
    })
}

/// 查询串里是否明确声明这一路是 FLV（`?format=flv` / `?type=flv` …）。
pub fn flv_query_hint(query: &str) -> bool {
    query_hint_value(query, |v| v == "flv" || mime_is_flv(v))
}

/// 在 [`QUERY_HINT_NAMES`] 限定的参数里找值满足 `pred` 的一项。
fn query_hint_value(query: &str, pred: impl Fn(&str) -> bool) -> bool {
    for pair in query.split('&') {
        let (k, v) = match pair.split_once('=') {
            Some(kv) => kv,
            None => continue,
        };
        if !QUERY_HINT_NAMES.contains(&k.trim().to_ascii_lowercase().as_str()) {
            continue;
        }
        let v = v
            .split(';')
            .next()
            .unwrap_or(v)
            .trim()
            .to_ascii_lowercase();
        if pred(&v) {
            return true;
        }
    }
    false
}

/// URL 是否像 HLS 清单（后缀 `.m3u8` / `.m3u`，或查询串里写明了 HLS）。
///
/// **不做内容嗅探**：只回答"要不要按清单去试一次"。引擎与界面共用同一份判据，
/// 免得两边对"什么算 HLS 地址"给出不同答案。
pub fn looks_like_hls_url(url: &str) -> bool {
    let lower = path_of(url).to_ascii_lowercase();
    if lower.ends_with(".m3u8") || lower.ends_with(".m3u") {
        return true;
    }
    let no_frag = url.split('#').next().unwrap_or(url);
    match no_frag.split_once('?') {
        Some((_, q)) => hls_query_hint(q),
        None => false,
    }
}

/// URL 是否像 FLV（后缀 `.flv`，或查询串里写明了 FLV）。
///
/// 与 [`looks_like_hls_url`] 同样只回答"要不要按 FLV 直播去试一次"：
/// 命中后仍必须由正文的文件头确认，且"是不是直播"另由"服务器没给总长"
/// 判定（点播 FLV 走普通下载）。
pub fn looks_like_flv_url(url: &str) -> bool {
    let lower = path_of(url).to_ascii_lowercase();
    if lower.ends_with(".flv") {
        return true;
    }
    let no_frag = url.split('#').next().unwrap_or(url);
    match no_frag.split_once('?') {
        Some((_, q)) => flv_query_hint(q),
        None => false,
    }
}

/// 探测资源：`GET` + `Range: bytes=0-0`。
///
/// 206 → 支持 Range，总长取自 Content-Range；
/// 200 → 不支持 Range，总长取自 Content-Length；
/// 416 + `Content-Range: bytes */N` → 空资源（起点 0 不可满足），总长为 N。
pub async fn probe(
    client: &reqwest::Client,
    url: &str,
    cancel: &CancellationToken,
) -> Result<Probe, HttpError> {
    probe_with(client, url, cancel, &[]).await
}

/// 同 [`probe`]，但携带逐任务自定义请求头（`Referer` / `Cookie` /
/// `User-Agent` 等，见 [`RequestHeaders`]）。
///
/// 探测与随后的下载必须带同一组头：受保护地址若只在下载时带头、
/// 探测时不带，会拿到 403 且总长/文件名全部判错。
pub async fn probe_with(
    client: &reqwest::Client,
    url: &str,
    cancel: &CancellationToken,
    headers: &[(String, String)],
) -> Result<Probe, HttpError> {
    if cancel.is_cancelled() {
        return Err(HttpError::Cancelled);
    }
    let resp = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(HttpError::Cancelled),
        r = apply_headers(client.get(url), headers)
            .header("Range", "bytes=0-0")
            .send() => r.map_err(|e| HttpError::from_reqwest(&e))?,
    };
    let status = resp.status();
    let headers = resp.headers().clone();
    let final_url = resp.url().to_string();
    // 只排空 206（bytes=0-0 正常只有 1 字节，读完即可复用连接/TLS 会话）。
    // 200 是整文件，排空 64KB 既浪费流量又会让慢服务器拖慢探测；其他状态
    // 也没有复用价值。排空本身有总时限，并响应取消，避免对端只发头不发体
    // 时把探测挂住。
    let mut resp = resp;
    if status.as_u16() == 206 {
        let drain_deadline = tokio::time::Instant::now() + PROBE_DRAIN_TIMEOUT;
        let mut drained = 0u64;
        while drained < PROBE_DRAIN_LIMIT {
            let next = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(HttpError::Cancelled),
                n = tokio::time::timeout_at(drain_deadline, resp.chunk()) => n,
            };
            match next {
                Ok(Ok(Some(c))) => drained += c.len() as u64,
                _ => break,
            }
        }
    }

    // 416：bytes=0-0 对零长资源不可满足，Content-Range 携带真实总长。
    if status.as_u16() == 416 {
        let total_len = headers
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split_once("*/"))
            .and_then(|(_, n)| n.trim().parse::<u64>().ok());
        if let Some(n) = total_len {
            return Ok(Probe {
                total_len: Some(n),
                filename: probe_filename(&headers, &final_url),
                accepts_ranges: true,
                final_url,
                content_type: probe_content_type(&headers),
            });
        }
    }

    if !status.is_success() && status.as_u16() != 206 && !status.is_redirection() {
        return Err(HttpError::Http(status.as_u16()));
    }
    let accepts_ranges = status.as_u16() == 206;

    let total_len = if accepts_ranges {
        headers
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(total_from_content_range)
    } else {
        headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse().ok())
    };

    let filename = probe_filename(&headers, &final_url);
    let content_type = probe_content_type(&headers);

    Ok(Probe {
        total_len,
        filename,
        accepts_ranges,
        final_url,
        content_type,
    })
}

/// 响应 MIME（小写；去掉 `;charset=...` 参数）。
fn probe_content_type(headers: &reqwest::header::HeaderMap) -> Option<String> {
    let raw = headers.get("content-type")?.to_str().ok()?;
    let mime = raw.split(';').next().unwrap_or(raw).trim().to_ascii_lowercase();
    (!mime.is_empty()).then_some(mime)
}

/// 文件名解析：Content-Disposition 优先，URL 路径兜底。
fn probe_filename(headers: &reqwest::header::HeaderMap, final_url: &str) -> Option<String> {
    headers
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
        .and_then(filename_from_content_disposition)
        .or_else(|| filename_from_url(final_url))
}

/// 一次传输的结果。
#[derive(Debug)]
pub struct TransferDone {
    /// 本次传输的字节数（不含起点 offset）。
    pub transferred: u64,
    /// 已知的总长度。
    pub total_len: Option<u64>,
    /// 服务器忽略了 Range 请求（调用方需要截断本地文件从 0 重写）。
    pub restarted_from_zero: bool,
}

/// 传输落盘回调：由引擎实现，负责本地文件的打开/续写/截断与进度记账。
pub trait TransferSink: Send {
    /// 响应头解析后调用一次。
    ///
    /// `restarted` = 服务器忽略 Range、从 0 开始（sink 应截断重建）；
    /// 返回本连接写入前的基线偏移（用于进度修正）。
    fn begin(&mut self, restarted: bool) -> std::io::Result<u64>;
    /// 逐块写入。
    fn write_chunk(&mut self, data: &[u8]) -> std::io::Result<()>;
    /// 传输正常结束：刷盘并返回最终位置。
    fn finish(&mut self) -> std::io::Result<u64>;
}

/// 流式下载：从 `start` 偏移请求，逐块经 `sink` 落盘。
///
/// `limiter`：全局限速器（None / rate 0 = 不限），每块落盘前消费令牌。
///
/// 任务结束时把 glibc 空闲堆页归还给系统（仅 Linux/glibc）。
///
/// glibc 的 arena 在高速下载结束后会保留几十 MB 已释放的堆内存（RSS 不回落），
/// 对常驻的下载引擎来说这部分是完全闲置的。`malloc_trim(0)` 只归还空闲页，
/// 不改变任何在途数据与行为；其他平台上是空操作。
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn trim_heap() {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    unsafe {
        malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn trim_heap() {}

/// 取消令牌触发时返回 [`HttpError::Cancelled`]（已写入部分由调用方保留）。
pub async fn download(
    client: &reqwest::Client,
    url: &str,
    start: u64,
    cancel: &CancellationToken,
    sink: &mut dyn TransferSink,
    limiter: Option<&RateLimiter>,
) -> Result<TransferDone, HttpError> {
    download_with(client, url, start, cancel, sink, limiter, &[]).await
}

/// 同 [`download`]，但携带逐任务自定义请求头（见 [`RequestHeaders`]）。
///
/// **内建静默重连**：单连接与多连接一样会遇到"服务器半路不再发数据"
/// （对端无数据也无 FIN、按连接限速、CDN 节点静默掉线）。旧实现把恢复
/// 押在 reqwest 的 `read_timeout`（30s）上，且超时归类 `Timeout` 会消耗
/// 引擎的重试预算——用户看到的就是"卡住十几秒甚至更久、暂停再继续才
/// 恢复"。现在每块之间的静默超过 [`READ_IDLE_TIMEOUT`] 即断开，并在本
/// 函数内部**从水位重连续传**（全新连接，已落盘字节全部保留）：
///
/// - 续传请求若拿到 206 → 直接从水位继续写；
/// - 若服务器忽略 Range 回了 200（整文件重发）→ 丢弃前缀后继续写，
///   不截断已落盘数据、不需要重建 sink；
/// - 连续多次尝试均无任何进展（[`MAX_STALL_ATTEMPTS`]）才把最后一次
///   错误交还调用方（进而由镜像切换/失败预算接管）。
#[allow(clippy::too_many_arguments)]
pub async fn download_with(
    client: &reqwest::Client,
    url: &str,
    start: u64,
    cancel: &CancellationToken,
    sink: &mut dyn TransferSink,
    limiter: Option<&RateLimiter>,
    headers: &[(String, String)],
) -> Result<TransferDone, HttpError> {
    if cancel.is_cancelled() {
        return Err(HttpError::Cancelled);
    }
    // 下一字节要写入的文件偏移（续传点随重连推进；服务器整文件重发时归零）
    let mut pos = start;
    // 首次响应决定 sink 语义（截断重建 or 续写），此后不再调用 begin
    let mut began = false;
    let mut restarted_from_zero = false;
    let mut total_len: Option<u64> = None;
    let mut transferred: u64 = 0;
    // 连续无进展尝试计数（尝试有实质进展才清零，见 MIN_ATTEMPT_PROGRESS）
    let mut idle_attempts = 0u32;
    // 本次尝试已落盘字节（用于判定"实质进展"）
    let mut attempt_bytes = 0u64;

    'attempt: loop {
        if cancel.is_cancelled() {
            return Err(HttpError::Cancelled);
        }
        // 上一次尝试有实质进展 → 清零"连续无进展"计数。用字节阈值而不是
        // "写过一个字节就算"：对"每次只挤几字节就静默"的坏服务器，后者会
        // 无限重连（活锁、任务永不失败），前者在几次尝试后交给上层收敛。
        if attempt_bytes >= MIN_ATTEMPT_PROGRESS {
            idle_attempts = 0;
        }
        attempt_bytes = 0;
        let mut req = apply_headers(client.get(url), headers);
        let attempt_started = std::time::Instant::now();
        if pos > 0 {
            req = req.header("Range", format!("bytes={pos}-"));
        }
        let send_fut = tokio::time::timeout(FIRST_BYTE_TIMEOUT, req.send());
        let resp = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(HttpError::Cancelled),
            r = send_fut => match r {
                // 首字节迟迟不来：与"读静默"同类，按可重连瞬态处理
                Err(_) => {
                    stall_retry(cancel, &mut idle_attempts, HttpError::Timeout, MAX_STALL_ATTEMPTS)
                        .await?;
                    continue;
                }
                Ok(Err(e)) => {
                    let err = HttpError::from_reqwest(&e);
                    if !err.is_retryable() {
                        return Err(err);
                    }
                    // 建连/协议类失败：少量重试后交给上层的镜像切换
                    // （比静默类少，避免在坏服务器上耗掉整轮预算）
                    stall_retry(cancel, &mut idle_attempts, err, MAX_CONN_ATTEMPTS).await?;
                    continue;
                }
                Ok(Ok(r)) => r,
            },
        };
        let status = resp.status();
        if !status.is_success() {
            return Err(HttpError::Http(status.as_u16()));
        }
        let partial = status.as_u16() == 206;
        // 206 响应声明的区间终点（开区间）：服务器/代理给单次 Range 设了
        // 上限时会合法地只回请求区间的子区间，读完它不算"短读"，直接
        // 从新水位续请求剩余即可（旧实现当成短读退避 300ms/次）。
        let mut resp_end: Option<u64> = None;
        if partial {
            // 206 必须从我们请求的偏移开始：若服务器回了错误的区间（例如
            // 忽略 Range 却仍标 206，或回了 0 起始的整段），直接写进
            // sink 当前位置会把错误字节覆盖到续传文件中间，造成静默损坏。
            let cr = resp
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok());
            let Some(cr) = cr else {
                return Err(HttpError::Protocol("206 响应缺少 Content-Range".into()));
            };
            let Some((rstart, rend, _rtotal)) = content_range_span(cr) else {
                return Err(HttpError::Protocol(format!("Content-Range 格式非法: {cr}")));
            };
            if rstart != pos {
                return Err(HttpError::Protocol(format!(
                    "Content-Range 起始偏移 {rstart} 与请求偏移 {pos} 不符（{cr}）"
                )));
            }
            resp_end = Some(rend.saturating_add(1));
        }
        if total_len.is_none() {
            total_len = if partial {
                resp.headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .and_then(total_from_content_range)
            } else {
                resp.content_length()
            };
        }
        if !began {
            // 首个响应：服务器忽略 Range 时必须截断重建（sink 契约）
            restarted_from_zero = pos > 0 && !partial;
            sink.begin(restarted_from_zero)
                .map_err(|e| HttpError::Io(e.to_string()))?;
            if restarted_from_zero {
                pos = 0;
            }
            began = true;
        }
        // 忽略 Range 的成功响应从 0 开始发：丢弃水位之前的前缀
        let mut skip = if partial { 0 } else { pos };
        let mut stream = resp.bytes_stream();
        let mut gap_deadline = tokio::time::Instant::now() + FIRST_BYTE_TIMEOUT;
        // 本连接见过的最长块间隔：静默阈值随它放宽（见 [`idle_timeout`]）
        let mut learned_gap = std::time::Duration::ZERO;
        // 首包等待也算一次块间隔（见 idle_timeout 的说明）
        let mut last_chunk_at: Option<std::time::Instant> = Some(attempt_started);
        loop {
            // 取消优先：服务器静默时靠 select 立即感知暂停（不等静默阈值）
            let chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(HttpError::Cancelled),
                c = stream.next() => match c {
                    Some(Ok(c)) => c,
                    Some(Err(e)) => {
                        let err = HttpError::from_reqwest(&e);
                        if !err.is_retryable() {
                            return Err(err);
                        }
                        stall_retry(cancel, &mut idle_attempts, err, MAX_STALL_ATTEMPTS).await?;
                        continue 'attempt;
                    }
                    None => break,
                },
                // 读静默：对端长时间无字节 → 断开，从水位重连续传
                _ = tokio::time::sleep_until(gap_deadline) => {
                    stall_retry(
                        cancel,
                        &mut idle_attempts,
                        HttpError::ShortRead,
                        MAX_STALL_ATTEMPTS,
                    )
                    .await?;
                    continue 'attempt;
                }
            };
            if chunk.is_empty() {
                continue;
            }
            let now_std = std::time::Instant::now();
            if let Some(prev) = last_chunk_at {
                let gap = now_std.duration_since(prev).min(MAX_LEARNED_GAP);
                if gap > learned_gap {
                    learned_gap = gap;
                }
            }
            last_chunk_at = Some(now_std);
            gap_deadline = tokio::time::Instant::from_std(now_std + idle_timeout(learned_gap));
            if skip > 0 {
                // 服务器整文件重发（忽略 Range）：前缀已在盘上，丢弃即可
                let n = skip.min(chunk.len() as u64);
                skip -= n;
                if n as usize == chunk.len() {
                    continue;
                }
                let rest = &chunk[n as usize..];
                if let Some(l) = limiter {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(HttpError::Cancelled),
                        _ = l.acquire(rest.len()) => {}
                    }
                }
                sink.write_chunk(rest)
                    .map_err(|e| HttpError::Io(e.to_string()))?;
                transferred += rest.len() as u64;
                pos += rest.len() as u64;
                attempt_bytes += rest.len() as u64;
                continue;
            }
            // 全局限速：落盘前消费令牌，不足时等待（TCP 背压收敛速率）；
            // 等待令牌期间也要立即响应暂停，不能被限速拖到下一块才退出。
            if let Some(l) = limiter {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(HttpError::Cancelled),
                    _ = l.acquire(chunk.len()) => {}
                }
            }
            sink.write_chunk(&chunk)
                .map_err(|e| HttpError::Io(e.to_string()))?;
            transferred += chunk.len() as u64;
            pos += chunk.len() as u64;
            attempt_bytes += chunk.len() as u64;
        }
        // EOF：服务器把本次请求的区间完整交付完了（206 的 Content-Range
        // 终点）但还不到总长 → 这是合法的"短区间"响应（服务端/代理给单次
        // Range 设了上限），直接立刻续请求剩余，不消耗重试预算、不退避。
        if resp_end.is_some_and(|end| pos == end) && total_len.is_some_and(|t| pos < t) {
            continue 'attempt;
        }
        // 否则：已知总长且未收齐 → 短读（服务器提前收尾），重连续传
        if total_len.is_some_and(|t| pos < t) {
            stall_retry(
                cancel,
                &mut idle_attempts,
                HttpError::ShortRead,
                MAX_STALL_ATTEMPTS,
            )
            .await?;
            continue;
        }
        break;
    }

    sink.finish().map_err(|e| HttpError::Io(e.to_string()))?;
    trim_heap();
    Ok(TransferDone {
        transferred,
        total_len,
        restarted_from_zero,
    })
}

/// 单连接路径的最大静默重连次数（连续无进展尝试）。
///
/// 静默（半死连接、尾段断流）是"重连几乎必然推进"的瞬态，值得多试几次；
/// 建连/协议类失败见 [`MAX_CONN_ATTEMPTS`]。
const MAX_STALL_ATTEMPTS: u32 = 8;
/// 建连/协议类失败的重试上限：少量重试后交还调用方，
/// 由镜像切换与任务级失败预算收敛（否则坏服务器上会耗掉整轮预算）。
const MAX_CONN_ATTEMPTS: u32 = 3;
/// 单次尝试的"实质进展"下限：低于它的尝试不计入进展，连续多次后
/// 交还上层（防"每次挤几字节就静默"的坏服务器把重连变成活锁）。
const MIN_ATTEMPT_PROGRESS: u64 = 1024;
/// 单连接路径的静默阈值：与分片路径同取 3s（见 `split` 模块同名常量）。
const READ_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// 块间隔学习上限 / 放宽后的静默上限（与 `split::idle_timeout` 同一套口径）。
const MAX_LEARNED_GAP: std::time::Duration = std::time::Duration::from_secs(10);
const MAX_READ_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// 读静默阈值：基础 3s，随本连接见过的最长块间隔放宽到 3 倍（上限 30s）。
///
/// 一刀切 3s 会把"每块间隔几秒"的**健康但慢**服务器反复掐断 —— 每次都
/// 重新付请求往返 + 服务端首包时间，越慢的源被惩罚得越狠（实测 4s 一块的
/// 服务器：3s 固定阈值下 64 KB/6s，放宽后 64 KB/4s，正好跟上它的节奏）。
/// 有进展就说明连接活着，阈值跟着它的节奏走；连续无进展仍由 `stall_retry`
/// 收敛（放大的只是"等待多久才算僵死"，不是失败预算）。
///
/// 分片路径 `split::idle_timeout` 是同一套口径（两处常量与算法必须同步改，
/// 否则同一个慢服务器在单连接/分片两种模式下行为不一致）。
fn idle_timeout(learned_gap: std::time::Duration) -> std::time::Duration {
    READ_IDLE_TIMEOUT
        .max(learned_gap.saturating_mul(3))
        .min(MAX_READ_IDLE_TIMEOUT)
}
/// 单连接路径的首字节上限（建连/TLS/服务端首包）。
const FIRST_BYTE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// 记一次无进展尝试并退避；超出 `max` 则把最后一次错误返回给调用方。
async fn stall_retry(
    cancel: &CancellationToken,
    attempts: &mut u32,
    last: HttpError,
    max: u32,
) -> Result<(), HttpError> {
    *attempts += 1;
    if *attempts > max {
        return Err(last);
    }
    backoff_or_cancel(cancel, *attempts).await
}

/// 重连退避：0.3s 起步、上限 2s；取消立即返回。
async fn backoff_or_cancel(cancel: &CancellationToken, attempt: u32) -> Result<(), HttpError> {
    let ms = match attempt {
        0 | 1 => 300,
        2 => 800,
        _ => 2000,
    };
    tokio::select! {
        _ = tokio::time::sleep(std::time::Duration::from_millis(ms)) => Ok(()),
        _ = cancel.cancelled() => Err(HttpError::Cancelled),
    }
}

/// 解析 `Content-Range: bytes 0-1/1234` 的总长度；`*` 返回 None。
fn total_from_content_range(value: &str) -> Option<u64> {
    value
        .split('/')
        .nth(1)
        .map(|s| s.trim())
        .and_then(|s| s.parse().ok())
}

/// 解析 `Content-Range: bytes <start>-<end>/<total>`（`total` 可为 `*`）。
///
/// 严格要求 `bytes ` 前缀与合法 `start-end` 数字区间（`end >= start`），
/// 格式异常返回 None；返回 `(start, end, total)`，`total` 为 `*`/非法时
/// 为 None。分片与单连接路径都用它校验响应区间、识别"服务器只给了较短
/// 区间"的合法 206（RFC 7233 允许服务端返回请求区间的一个子区间）。
fn content_range_span(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (range, total) = rest.split_once('/')?;
    let (start, end) = range.trim().split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = end.trim().parse().ok()?;
    if end < start {
        return None;
    }
    let total = total.trim().parse::<u64>().ok();
    Some((start, end, total))
}

/// 解析 `Content-Range: bytes <start>-<end>/<total>` 的起始偏移。
///
/// 严格要求 `bytes ` 前缀与合法 `start-end` 数字区间，格式异常返回 None；
/// 供 206 响应校验起始偏移必须等于本次请求的 Range 起点。
fn content_range_start(value: &str) -> Option<u64> {
    content_range_span(value).map(|(start, _, _)| start)
}

/// 解析 `Content-Disposition` 中的文件名（`filename*` 优先于 `filename`）。
fn filename_from_content_disposition(cd: &str) -> Option<String> {
    let mut plain = None;
    let mut extended = None;
    for seg in cd.split(';') {
        let seg = seg.trim();
        if let Some(rest) = strip_ci(seg, "filename*=") {
            // RFC 5987: charset'lang'percent-encoded。charset 必须尊重：
            // 部分站点声明 gb2312/gbk，按 UTF-8 解会得到一串 U+FFFD
            let mut parts = rest.splitn(3, '\'');
            let charset = parts.next();
            let value = parts.nth(1).unwrap_or("");
            let decoded = charset_text::decode_percent_text_with_charset(value, charset);
            extended = sanitize_filename(&decoded);
        } else if let Some(rest) = strip_ci(seg, "filename=") {
            let value = rest.trim().trim_matches('"');
            let unescaped = value.replace("\\\"", "\"").replace("\\\\", "\\");
            plain = sanitize_filename(&unescaped);
        }
    }
    extended.or(plain)
}

/// 从 URL 路径解析文件名（percent 解码后取最后一段）。
pub(crate) fn filename_from_url(url: &str) -> Option<String> {
    let path = url.split(['?', '#']).next().unwrap_or(url);
    let last = path.rsplit('/').next().unwrap_or("");
    if last.is_empty() {
        return None;
    }
    // URL 路径里的中文常被站点按 GBK 百分号编码（%CF%C2%D4%D8 → 下载），
    // 按 UTF-8 lossy 解会得到 `����`，交给字符集探测解码
    let decoded = charset_text::decode_percent_text(last);
    sanitize_filename(&decoded)
}

/// 去掉路径分隔符与控制字符；结果为空返回 None。
fn sanitize_filename(name: &str) -> Option<String> {
    let cleaned: String = name
        .chars()
        .filter(|&c| c != '/' && c != '\\' && c != '\0' && !c.is_control())
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn strip_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    // 按字节比较 ASCII 前缀，不能直接 `&s[..prefix.len()]`：Content-Disposition
    // 的值来自对端，前面是多字节 UTF-8 字符时按字节切片会落在字符中间 panic。
    let bytes = s.as_bytes();
    if bytes.len() >= prefix.len()
        && bytes[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
    {
        // ASCII 前缀逐字节匹配成功，prefix.len() 必为字符边界
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cd(value: &str) -> Option<String> {
        filename_from_content_disposition(value)
    }

    /// 静默阈值随"见过的最长块间隔"放宽，但永远 ≥3s、≤30s。
    ///
    /// 这条是给"慢而活着的服务器"兜底的：4s 一块的源，阈值必须是 12s
    /// 才不会把连接掐断（固定 3s 时实测 64 KB/6s，放宽后 64 KB/4s）。
    #[test]
    fn idle_timeout_scales_with_learned_gap() {
        use std::time::Duration;
        assert_eq!(idle_timeout(Duration::ZERO), Duration::from_secs(3));
        assert_eq!(idle_timeout(Duration::from_millis(500)), Duration::from_secs(3));
        assert_eq!(idle_timeout(Duration::from_secs(2)), Duration::from_secs(6));
        assert_eq!(idle_timeout(Duration::from_secs(4)), Duration::from_secs(12));
        // 学习值在调用方被 MAX_LEARNED_GAP 夹住，这里再验一次总上限
        assert_eq!(idle_timeout(Duration::from_secs(60)), Duration::from_secs(30));
    }

    #[test]
    fn parses_content_disposition() {
        assert_eq!(
            cd(r#"attachment; filename="foo.zip""#),
            Some("foo.zip".into())
        );
        assert_eq!(
            cd("attachment; filename=bar.tar.gz"),
            Some("bar.tar.gz".into())
        );
        // filename* 优先
        assert_eq!(
            cd("attachment; filename=\"a.zip\"; filename*=UTF-8''%E4%B8%AD%E6%96%87.zip"),
            Some("中文.zip".into())
        );
        // 引号内转义
        assert_eq!(
            cd(r#"attachment; filename="we \"quote\" it.zip""#),
            Some("we \"quote\" it.zip".into())
        );
        // 危险字符过滤
        assert_eq!(
            cd(r#"attachment; filename="../../etc/passwd""#),
            Some("etcpasswd".into())
        );
        assert_eq!(cd("attachment; filename="), None);
    }

    /// 回归：`filename*` 的 charset 必须被尊重。中文下载站常声明
    /// gb2312/gbk，按 UTF-8 lossy 解会得到一串 U+FFFD。
    #[test]
    fn parses_content_disposition_gbk_charset() {
        // %B2%E2%CA%D4 是 GBK 的「测试」
        assert_eq!(
            cd("attachment; filename*=gb2312''%B2%E2%CA%D4.zip"),
            Some("测试.zip".into())
        );
        // 声明为 utf-8 的照旧按 UTF-8
        assert_eq!(
            cd("attachment; filename*=UTF-8''%E6%B5%8B%E8%AF%95.zip"),
            Some("测试.zip".into())
        );
    }

    #[test]
    fn parses_url_filename() {
        assert_eq!(
            filename_from_url("http://x/a/b/file.zip?token=1"),
            Some("file.zip".into())
        );
        assert_eq!(
            filename_from_url("http://x/%E4%B8%AD.zip"),
            Some("中.zip".into())
        );
        // 回归：GBK 百分号编码的 URL 路径不能解成一串 U+FFFD
        // （%CF%C2%D4%D8 是 GBK 的「下载」）
        assert_eq!(
            filename_from_url("http://x/%CF%C2%D4%D8.zip?token=1"),
            Some("下载.zip".into())
        );
        assert_eq!(filename_from_url("http://x/dir/"), None);
        assert_eq!(filename_from_url("http://x/"), None);
    }

    #[test]
    fn parses_content_range() {
        assert_eq!(total_from_content_range("bytes 0-1/12345"), Some(12345));
        assert_eq!(total_from_content_range("bytes 100-199/*"), None);
        assert_eq!(total_from_content_range("garbage"), None);
        // 206 校验用的起始偏移解析：严格格式、拒绝倒置区间
        assert_eq!(content_range_start("bytes 0-1/12345"), Some(0));
        assert_eq!(content_range_start("bytes 4096-8191/12345"), Some(4096));
        assert_eq!(content_range_start("bytes 4096-8191/*"), Some(4096));
        assert_eq!(content_range_start("bytes 10-5/123"), None);
        assert_eq!(content_range_start("items 0-1/10"), None);
        assert_eq!(content_range_start("bytes 0-1"), None);
        assert_eq!(content_range_start("garbage"), None);
    }

    #[test]
    fn content_disposition_strip_ci_handles_multibyte_prefix() {
        // 回归：非 ASCII 片段长度不短于 ASCII 前缀时，旧实现按字节切片会 panic
        assert_eq!(strip_ci("中文中文中文", "filename="), None);
        assert_eq!(
            filename_from_content_disposition("attachment; 中文参数名=值; filename=\"ok.zip\""),
            Some("ok.zip".into())
        );
    }

    /// 端到端：本地 axum 服务，验证 206 续传与 200 重启语义。
    #[tokio::test]
    async fn download_with_range_semantics() {
        use axum::http::{header, HeaderValue, StatusCode};
        /// 测试用内存 sink。
        struct VecSink {
            buf: Vec<u8>,
        }
        impl TransferSink for VecSink {
            fn begin(&mut self, restarted: bool) -> std::io::Result<u64> {
                if restarted {
                    self.buf.clear();
                }
                Ok(self.buf.len() as u64)
            }
            fn write_chunk(&mut self, data: &[u8]) -> std::io::Result<()> {
                self.buf.extend_from_slice(data);
                Ok(())
            }
            fn finish(&mut self) -> std::io::Result<u64> {
                Ok(self.buf.len() as u64)
            }
        }

        let data = std::sync::Arc::new(vec![7u8; 1024]);
        let data_range = data.clone();
        let data_plain = data.clone();

        let app = axum::Router::new()
            .route(
                "/file.bin",
                axum::routing::get(move |headers: axum::http::HeaderMap| {
                    let data = data_range.clone();
                    async move {
                        let range = headers
                            .get(header::RANGE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        if range == "bytes=0-0" {
                            let mut r =
                                axum::response::Response::new(axum::body::Body::from(vec![
                                    data[0],
                                ]));
                            *r.status_mut() = StatusCode::PARTIAL_CONTENT;
                            r.headers_mut().insert(
                                header::CONTENT_RANGE,
                                HeaderValue::from_str(&format!("bytes 0-1/{}", data.len()))
                                    .unwrap(),
                            );
                            return r;
                        }
                        if let Some(start) = range
                            .strip_prefix("bytes=")
                            .and_then(|r| r.trim_end_matches('-').parse::<usize>().ok())
                        {
                            if start < data.len() {
                                let mut r = axum::response::Response::new(axum::body::Body::from(
                                    data[start..].to_vec(),
                                ));
                                *r.status_mut() = StatusCode::PARTIAL_CONTENT;
                                r.headers_mut().insert(
                                    header::CONTENT_RANGE,
                                    HeaderValue::from_str(&format!(
                                        "bytes {}-{}/{}",
                                        start,
                                        data.len() - 1,
                                        data.len()
                                    ))
                                    .unwrap(),
                                );
                                return r;
                            }
                        }
                        axum::response::Response::new(axum::body::Body::from(data.as_ref().clone()))
                    }
                }),
            )
            .route(
                "/no-range.bin",
                axum::routing::get(move || {
                    let data = data_plain.clone();
                    async move {
                        axum::response::Response::new(axum::body::Body::from(data.as_ref().clone()))
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let client = build_client();
        let cancel = CancellationToken::new();

        // 探测：支持 Range
        let p = probe(&client, &format!("http://{addr}/file.bin"), &cancel)
            .await
            .unwrap();
        assert!(p.accepts_ranges);
        assert_eq!(p.total_len, Some(1024));

        // 从 512 续传
        let mut sink = VecSink {
            buf: vec![7u8; 512],
        };
        let done = download(
            &client,
            &format!("http://{addr}/file.bin"),
            512,
            &cancel,
            &mut sink,
            None,
        )
        .await
        .unwrap();
        assert_eq!(done.transferred, 512);
        assert_eq!(done.total_len, Some(1024));
        assert!(!done.restarted_from_zero);
        assert_eq!(sink.buf.len(), 1024);
        assert_eq!(&sink.buf[508..512], &[7, 7, 7, 7]);

        // 不支持 Range 的服务器：带 start 请求返回 200 → 重启语义（sink 被截断）
        let mut sink = VecSink {
            buf: vec![0u8; 512],
        };
        let done = download(
            &client,
            &format!("http://{addr}/no-range.bin"),
            512,
            &cancel,
            &mut sink,
            None,
        )
        .await
        .unwrap();
        assert!(done.restarted_from_zero);
        assert_eq!(done.transferred, 1024);
        assert_eq!(sink.buf.len(), 1024);

        // 取消令牌
        let cancel2 = CancellationToken::new();
        cancel2.cancel();
        assert!(matches!(
            download(
                &client,
                &format!("http://{addr}/file.bin"),
                0,
                &cancel2,
                &mut VecSink { buf: vec![] },
                None,
            )
            .await,
            Err(HttpError::Cancelled)
        ));

        // 404
        let app404 = axum::Router::new().route(
            "/missing",
            axum::routing::get(|| async { StatusCode::NOT_FOUND }),
        );
        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a2 = l2.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l2, app404).await });
        assert!(matches!(
            probe(&client, &format!("http://{a2}/missing"), &cancel).await,
            Err(HttpError::Http(404))
        ));
    }

    /// no-proxy 生效：代理地址不可达时，列表内的主机仍能直连成功。
    ///
    /// 回归场景——代理环境（企业网/校园网强制代理）里 `all-proxy` 配了代理，
    /// `no-proxy` 列出局域网/回环地址；此前 no-proxy 只被存储从不生效，
    /// 这些本该直连的地址被塞进代理后请求必然失败。
    #[tokio::test]
    async fn no_proxy_bypasses_unreachable_proxy() {
        let app = axum::Router::new().route(
            "/probe",
            axum::routing::get(|| async { axum::http::StatusCode::OK }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let cancel = CancellationToken::new();

        // 代理指向必然连不上的端口：只有 no-proxy 放行 127.0.0.1 才可能成功
        let client = build_client_with(None, Some("http://127.0.0.1:1"), Some("127.0.0.1"));
        let p = probe(&client, &format!("http://{addr}/probe"), &cancel).await;
        assert!(p.is_ok(), "no-proxy 未生效，请求走了不可达代理: {p:?}");
    }

    // ------------------------------------------------------------------
    // 逐任务自定义请求头：Referer / Cookie / User-Agent
    // ------------------------------------------------------------------

    #[test]
    fn parse_header_lines_keeps_real_headers_only() {
        let parsed = parse_header_lines([
            "Referer: https://example.com/watch?v=1",
            "cookie: sid=abc; t=1",
            "User-Agent: LerxuTest/1.0",
            // 以下都必须被丢弃
            "Range: bytes=0-1",       // 覆盖分段区间会让位图与磁盘错位
            "Host: evil.example",     // 虚拟主机由客户端按 URL 决定
            "Content-Length: 999",    // 引擎不发请求体
            "Connection: close",      // 连接管理归客户端
            "Accept-Encoding: gzip",  // 压缩编码归客户端
            "X-Empty:",               // 空值
            "BadHeaderLine",          // 无冒号
            "",
        ]);
        let names: Vec<&str> = parsed.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, vec!["Referer", "cookie", "User-Agent"]);
        assert_eq!(parsed[0].1, "https://example.com/watch?v=1");
        assert_eq!(parsed[1].1, "sid=abc; t=1");
        assert_eq!(parsed[2].1, "LerxuTest/1.0");
    }

    #[test]
    fn parse_header_lines_later_value_wins() {
        let parsed = parse_header_lines(["Referer: https://a", "referer: https://b"]);
        assert_eq!(parsed.len(), 1, "同名头只保留一条");
        assert_eq!(parsed[0].0, "Referer");
        assert_eq!(parsed[0].1, "https://b");
    }

    /// 头注入防护：值里带 CR/LF 的行必须整行丢弃，否则可以伪造出
    /// 第二条请求头（例如偷偷把 Cookie 覆盖掉）。
    #[test]
    fn parse_header_lines_rejects_crlf_injection() {
        assert!(parse_header_lines(["X-Injected: a\r\nCookie: evil=1"]).is_empty());
        assert!(parse_header_lines(["X-Injected: a\nCookie: evil=1"]).is_empty());
    }

    /// 自定义请求头必须真的发到线上（探测与下载两条路径都要带），
    /// 且不得覆盖引擎自己算的 Range。
    #[tokio::test]
    async fn custom_headers_reach_the_wire() {
        /// 内存 sink（断言下载字节数即可）。
        struct BufSink {
            buf: Vec<u8>,
        }
        impl TransferSink for BufSink {
            fn begin(&mut self, restarted: bool) -> std::io::Result<u64> {
                if restarted {
                    self.buf.clear();
                }
                Ok(self.buf.len() as u64)
            }
            fn write_chunk(&mut self, data: &[u8]) -> std::io::Result<()> {
                self.buf.extend_from_slice(data);
                Ok(())
            }
            fn finish(&mut self) -> std::io::Result<u64> {
                Ok(self.buf.len() as u64)
            }
        }

        type Seen = std::sync::Arc<std::sync::Mutex<Vec<(String, String, String, String)>>>;
        let seen: Seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = axum::Router::new().route(
            "/file.bin",
            axum::routing::get({
                let seen = seen.clone();
                move |headers: axum::http::HeaderMap| {
                    let seen = seen.clone();
                    async move {
                        let get = |n: &str| {
                            headers
                                .get(n)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or_default()
                                .to_string()
                        };
                        seen.lock().unwrap().push((
                            get("referer"),
                            get("cookie"),
                            get("user-agent"),
                            get("range"),
                        ));
                        let body = vec![7u8; 1024];
                        let mut resp =
                            axum::response::Response::new(axum::body::Body::from(body));
                        if get("range").is_empty() {
                            *resp.status_mut() = axum::http::StatusCode::OK;
                        } else {
                            *resp.status_mut() = axum::http::StatusCode::PARTIAL_CONTENT;
                            resp.headers_mut().insert(
                                "content-range",
                                "bytes 0-1023/1024".parse().unwrap(),
                            );
                        }
                        resp
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let headers = parse_header_lines([
            "Referer: https://example.com/page",
            "Cookie: sid=1; t=2",
            "User-Agent: LerxuTest/1.0",
        ]);
        let cancel = CancellationToken::new();
        let client = build_client();

        // 探测路径
        let p = probe_with(&client, &format!("http://{addr}/file.bin"), &cancel, &headers)
            .await
            .expect("带头的探测应成功");
        assert_eq!(p.total_len, Some(1024));

        // 单连接下载路径
        let mut sink = BufSink { buf: vec![] };
        let done = download_with(
            &client,
            &format!("http://{addr}/file.bin"),
            0,
            &cancel,
            &mut sink,
            None,
            &headers,
        )
        .await
        .expect("带头的下载应成功");
        assert_eq!(done.transferred, 1024);

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "探测 + 下载各一次请求");
        for (referer, cookie, ua, _) in seen.iter() {
            assert_eq!(referer, "https://example.com/page");
            assert_eq!(cookie, "sid=1; t=2");
            assert_eq!(ua, "LerxuTest/1.0");
        }
        // 探测自带 Range（引擎算的），下载 start=0 不带 Range
        assert_eq!(seen[0].3, "bytes=0-0");
        assert_eq!(seen[1].3, "");
    }

    /// 单连接路径内存 sink。
    struct BufSink2 {
        buf: Vec<u8>,
    }
    impl TransferSink for BufSink2 {
        fn begin(&mut self, restarted: bool) -> std::io::Result<u64> {
            if restarted {
                self.buf.clear();
            }
            Ok(self.buf.len() as u64)
        }
        fn write_chunk(&mut self, data: &[u8]) -> std::io::Result<()> {
            self.buf.extend_from_slice(data);
            Ok(())
        }
        fn finish(&mut self) -> std::io::Result<u64> {
            Ok(self.buf.len() as u64)
        }
    }

    /// 回归：单连接路径半路静默（对端无数据也无 FIN）→ 内部重连续传。
    ///
    /// 旧实现把恢复押在 reqwest `read_timeout`（30s）上，用户看到的是
    /// "卡住十几秒到半分钟、暂停再继续才恢复"。现在读静默 3s 即断开并从
    /// 水位重连：断言整体耗时远小于 30s，内容严格一致。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_conn_stall_reconnects_and_completes() {
        use axum::http::{header, HeaderValue, StatusCode};
        use bytes::Bytes;
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use std::sync::Arc;
        let total = 512 * 1024;
        let data: Arc<Vec<u8>> = Arc::new((0..total).map(|i| (i % 251) as u8).collect());
        let expect = data.clone();
        let first = Arc::new(AtomicBool::new(true));
        let requests = Arc::new(AtomicUsize::new(0));
        let requests_srv = requests.clone();
        let app = axum::Router::new().route(
            "/file.bin",
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let data = data.clone();
                let first = first.clone();
                let requests = requests_srv.clone();
                async move {
                    requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let range = headers
                        .get(header::RANGE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let total = data.len();
                    let (from, to) =
                        match range.strip_prefix("bytes=").and_then(|r| r.split_once('-')) {
                            Some((f, t)) => (
                                f.parse::<usize>().unwrap_or(0),
                                t.parse::<usize>()
                                    .map(|v| v + 1)
                                    .unwrap_or(total)
                                    .min(total),
                            ),
                            None => (0, total),
                        };
                    // 首个请求：发 16KB 后永久静默（连接不关、不再发字节）
                    let stall = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                    let cut = if stall { (from + 16 * 1024).min(to) } else { to };
                    let mut head: Vec<Result<Bytes, std::io::Error>> = Vec::new();
                    let mut rest: Vec<Result<Bytes, std::io::Error>> = Vec::new();
                    let mut off = from;
                    while off < to {
                        let end = (off + 8192).min(to);
                        let c = Ok(Bytes::copy_from_slice(&data[off..end]));
                        if off < cut {
                            head.push(c);
                        } else {
                            rest.push(c);
                        }
                        off = end;
                    }
                    let stream = futures_util::stream::iter(head)
                        .chain(futures_util::stream::once(async move {
                            if stall {
                                std::future::pending::<()>().await;
                            }
                            Ok(Bytes::new())
                        }))
                        .chain(futures_util::stream::iter(rest));
                    let mut resp =
                        axum::response::Response::new(axum::body::Body::from_stream(stream));
                    if from > 0 || to < total {
                        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
                        resp.headers_mut().insert(
                            header::CONTENT_RANGE,
                            HeaderValue::from_str(&format!(
                                "bytes {}-{}/{}",
                                from,
                                to.saturating_sub(1),
                                total
                            ))
                            .unwrap(),
                        );
                    }
                    resp
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let cancel = CancellationToken::new();
        let mut sink = BufSink2 { buf: vec![] };
        let t0 = std::time::Instant::now();
        let done = download_with(
            &build_client(),
            &format!("http://{addr}/file.bin"),
            0,
            &cancel,
            &mut sink,
            None,
            &[],
        )
        .await
        .expect("半路静默不该拖死单连接下载");
        let elapsed = t0.elapsed();
        assert_eq!(done.total_len, Some(total as u64));
        assert_eq!(sink.buf.len(), total, "重连续传不得丢字节");
        assert_eq!(&sink.buf[..total], &expect[..], "重连续传内容错位");
        assert!(
            requests.load(std::sync::atomic::Ordering::SeqCst) >= 2,
            "没有发生重连接续传"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(12),
            "静默恢复耗时 {elapsed:?}，疑似仍等 30s read_timeout"
        );
    }

    /// 重连时服务器忽略 Range（200 整文件重发）：必须丢弃已落盘前缀后
    /// 继续写——不截断已有数据、不重复计入进度、内容不错位。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_conn_resume_skips_prefix_when_range_ignored() {
        use axum::http::StatusCode;
        use bytes::Bytes;
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;
        let total = 256 * 1024;
        let data: Arc<Vec<u8>> = Arc::new((0..total).map(|i| (i % 97) as u8).collect());
        let expect = data.clone();
        let first = Arc::new(AtomicBool::new(true));
        let app = axum::Router::new().route(
            "/file.bin",
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let data = data.clone();
                let first = first.clone();
                async move {
                    let _ = headers;
                    let stall = first.swap(false, std::sync::atomic::Ordering::SeqCst);
                    // 恒定返回 200 + 完整文件（忽略 Range）
                    let mut head: Vec<Result<Bytes, std::io::Error>> = Vec::new();
                    let mut rest: Vec<Result<Bytes, std::io::Error>> = Vec::new();
                    let mut off = 0usize;
                    while off < data.len() {
                        let end = (off + 8192).min(data.len());
                        let c = Ok(Bytes::copy_from_slice(&data[off..end]));
                        if stall && off < 64 * 1024 {
                            head.push(c);
                        } else {
                            rest.push(c);
                        }
                        off = end;
                    }
                    let stream = futures_util::stream::iter(head)
                        .chain(futures_util::stream::once(async move {
                            if stall {
                                std::future::pending::<()>().await;
                            }
                            Ok(Bytes::new())
                        }))
                        .chain(futures_util::stream::iter(rest));
                    let resp =
                        axum::response::Response::new(axum::body::Body::from_stream(stream));
                    let mut resp = resp;
                    *resp.status_mut() = StatusCode::OK;
                    resp
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let cancel = CancellationToken::new();
        let mut sink = BufSink2 { buf: vec![] };
        let done = download_with(
            &build_client(),
            &format!("http://{addr}/file.bin"),
            0,
            &cancel,
            &mut sink,
            None,
            &[],
        )
        .await
        .expect("Range 被忽略的重发不该失败");
        // 分块传输（无 Content-Length）时总长未知——由调用方的探测结果界定
        assert_eq!(done.total_len, None);
        // 首个请求写了 64KB（0..64KB）；重连收到整文件 200 → 丢弃前 64KB
        // 前缀后继续写 64KB..256KB。最终内容必须与源文件一致。
        assert_eq!(sink.buf.len(), total, "前缀丢弃后字节数应恰好补齐");
        assert_eq!(&sink.buf[..total], &expect[..], "跳过前缀后内容错位");
    }

    /// 回归：服务器忽略 Range 返回 200（整文件流式响应）时，探测绝不能
    /// 去排空响应体——那会把 64KB 慢吞吞地读一遍、再丢弃重下；慢源上首块
    /// 迟迟不来时探测还会跟着挂住。只拿响应头就应立即返回。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_200_does_not_wait_for_body() {
        use axum::http::{header, StatusCode};
        use bytes::Bytes;
        let app = axum::Router::new().route(
            "/big.bin",
            axum::routing::get(|| async {
                let stream = futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b"x"))
                });
                let mut resp = axum::response::Response::new(axum::body::Body::from_stream(stream));
                *resp.status_mut() = StatusCode::OK;
                resp.headers_mut()
                    .insert(header::CONTENT_LENGTH, "1048576".parse().unwrap());
                resp
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let cancel = CancellationToken::new();
        let p = tokio::time::timeout(
            Duration::from_secs(2),
            probe(&build_client(), &format!("http://{addr}/big.bin"), &cancel),
        )
        .await
        .expect("探测等待了 200 响应体（排空整文件）")
        .unwrap();
        assert_eq!(p.total_len, Some(1_048_576));
        assert!(!p.accepts_ranges);
    }

    /// 回归：服务器给单次 Range 响应设了长度上限（206 的 Content-Range
    /// 终点小于请求区间终点）是 RFC 7233 允许的合法子区间，不是短读。
    /// 读满它声明的区间后必须立刻续请求剩余，既不退避也不消耗失败预算。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_conn_capped_206_ranges_continue_without_backoff() {
        use axum::http::{header, HeaderValue, StatusCode};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        const TOTAL: usize = 1024 * 1024;
        const CAP: usize = 64 * 1024;
        let data: Arc<Vec<u8>> = Arc::new((0..TOTAL).map(|i| (i % 251) as u8).collect());
        let expect = data.clone();
        let requests = Arc::new(AtomicUsize::new(0));
        let req_srv = requests.clone();
        let app = axum::Router::new().route(
            "/cap.bin",
            axum::routing::get(move |headers: axum::http::HeaderMap| {
                let data = data.clone();
                let requests = req_srv.clone();
                async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    let start = headers
                        .get(header::RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|r| r.strip_prefix("bytes="))
                        .and_then(|r| r.split('-').next())
                        .and_then(|s| s.parse::<usize>().ok())
                        .unwrap_or(0);
                    let to = (start + CAP).min(data.len());
                    let mut resp = axum::response::Response::new(axum::body::Body::from(
                        data[start..to].to_vec(),
                    ));
                    *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
                    resp.headers_mut().insert(
                        header::CONTENT_RANGE,
                        HeaderValue::from_str(&format!(
                            "bytes {}-{}/{}",
                            start,
                            to - 1,
                            data.len()
                        ))
                        .unwrap(),
                    );
                    resp
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let cancel = CancellationToken::new();
        let mut sink = BufSink2 { buf: vec![] };
        let done = tokio::time::timeout(
            Duration::from_secs(2),
            download_with(
                &build_client(),
                &format!("http://{addr}/cap.bin"),
                0,
                &cancel,
                &mut sink,
                None,
                &[],
            ),
        )
        .await
        .expect("短 206 区间被当成短读逐个退避")
        .expect("服务器合法返回子区间不应失败");
        assert_eq!(done.total_len, Some(TOTAL as u64));
        assert!(requests.load(Ordering::SeqCst) > 4, "应多次续请求");
        assert_eq!(sink.buf.len(), TOTAL);
        assert_eq!(&sink.buf[..], &expect[..]);
    }
}
