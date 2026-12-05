//! 原生协议：引擎的第一公民 RPC 接口。
//!
//! 设计原则：
//! - 命名空间方法名（`task.*` / `engine.*` / `events.*`），语义直白；
//! - 命名参数（JSON 对象），字段自描述、可扩展；
//! - 数值字段为真实 JSON 数值（不再字符串承载）；
//! - `events.subscribe` 订阅后由服务端推送进度/生命周期事件，
//!   客户端免轮询（配合传输层的单连接复用，流量与 CPU 开销最低）。

use std::sync::Arc;

use serde_json::{json, Value};
use xfer_engine::{EngineEvent, TaskManager};
use xfer_lan::{LanConfigPatch, LanController};
use xfer_types::{Gid, ENGINE_NAME, ENGINE_VERSION};

/// 原生方法命名空间前缀。
pub const NATIVE_PREFIXES: [&str; 5] = ["task.", "engine.", "events.", "lan.", "bt."];

/// 引擎能力清单（`engine.getVersion` 的 `features` 字段）。
///
/// 应用端"引擎信息"卡片与 TUI 都读它做能力展示——新增传输/协议能力
/// （如 HLS）时必须同步到这里，否则引擎明明支持、界面上却看不到。
pub const ENGINE_FEATURES: [&str; 19] = [
    "http",
    "resume",
    "checksum",
    "bt",
    "hls",
    // HTTP-FLV 直播录制（无 Content-Length 的 chunked 长连接持续录成产物）
    "flv",
    "events",
    "bitfield",
    "wanted-bitfield",
    "ban-peer",
    "change-uri",
    "get-servers",
    "verify-files",
    // 边下边播：task.setPlayhead（播放头附近的片优先下载）
    "playhead",
    // SFTP 单文件下载（sftp://，多通道分片+位图续传）
    "sftp",
    // 局域网文件传输（lan.peers / lan.tasks / lan.send …）
    "lan",
    // 互传设置（lan.config / lan.setConfig：总开关 / 设备名 / 接收目录）
    "lan-config",
    // MCP 服务（--mcp-listen-port：AI Agent 可通过 /mcp 调用引擎）
    "mcp",
    // BT 反吸血（bt.getAntiLeech / bt.setAntiLeech / bt.refreshAntiLeech：
    // 订阅 IP 区间 + peer_id / 客户端名规则）
    "bt-antileech",
];

/// 原生协议分发器。
pub struct NativeDispatcher {
    secret: Option<String>,
    engine: Arc<TaskManager>,
    /// 局域网传输控制器（关闭时仍保留，设置页可随时重新开启）。
    lan: Option<Arc<LanController>>,
}

impl NativeDispatcher {
    pub fn new(secret: Option<String>, engine: Arc<TaskManager>) -> Self {
        Self {
            secret,
            engine,
            lan: None,
        }
    }

    /// 带局域网传输控制器的分发器。
    pub fn with_lan(
        secret: Option<String>,
        engine: Arc<TaskManager>,
        lan: Arc<LanController>,
    ) -> Self {
        Self {
            secret,
            engine,
            lan: Some(lan),
        }
    }

    fn lan(&self) -> Result<&Arc<LanController>, String> {
        self.lan
            .as_ref()
            .ok_or_else(|| "局域网传输未启用".to_string())
    }

    /// 方法名是否属于原生命名空间。
    pub fn owns(method: &str) -> bool {
        NATIVE_PREFIXES.iter().any(|p| method.starts_with(p))
    }

    /// 分发一条原生请求。`params` 为命名参数对象。
    pub fn dispatch(&self, method: &str, params: &Value) -> Result<Value, String> {
        let obj = params.as_object().cloned().unwrap_or_default();
        // 密钥鉴权：设置 secret 时每个请求必须带 "token" 字段
        if let Some(want) = &self.secret {
            let ok = obj
                .get("token")
                .and_then(Value::as_str)
                .map(|t| t == want)
                .unwrap_or(false);
            if !ok {
                return Err("Unauthorized".into());
            }
        }
        let gid = |key: &str| -> Result<Gid, String> {
            let s = obj
                .get(key)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("参数 {key}（gid）缺失"))?;
            Gid::parse(s).ok_or_else(|| format!("GID {s} 非法"))
        };
        let keys = || -> Option<Vec<String>> {
            obj.get("keys").and_then(Value::as_array).map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.to_string())
                    .collect()
            })
        };
        let e = &self.engine;
        match method {
            "task.add" => {
                // 任务选项：除协议保留键外全量透传。此前只透传
                // dir/out/checksum，把 bt-file-selection / select-file 等
                // 任务级选项静默丢弃——磁力/种子的"元数据就绪后自动暂停
                // 等待勾选文件"流程因此失效，任务直接开始下载。
                // 未知键由 manager 侧忽略（无效参数宽容语义）。
                let extract_options = |obj: &serde_json::Map<String, Value>| -> serde_json::Map<String, Value> {
                    const RESERVED: [&str; 6] = [
                        "token", "uris", "torrent", "magnet", "position", "keys",
                    ];
                    obj.iter()
                        .filter(|(k, _)| !RESERVED.contains(&k.as_str()))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                };
                // BT 磁力链接（BEP 9：先获取元数据再下载）
                if let Some(m) = obj.get("magnet").and_then(Value::as_str) {
                    let options = extract_options(&obj);
                    let position = obj.get("position").and_then(Value::as_i64);
                    return e
                        .add_magnet(m, &Value::Object(options), position)
                        .map(|g| json!({"gid": g.0}));
                }
                // BT 形式：torrent 字段（.torrent base64）
                if let Some(tb64) = obj.get("torrent").and_then(Value::as_str) {
                    let options = extract_options(&obj);
                    let position = obj.get("position").and_then(Value::as_i64);
                    return e
                        .add_torrent(tb64, &Value::Object(options), position)
                        .map(|g| json!({"gid": g.0}));
                }
                let uris: Vec<String> = obj
                    .get("uris")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .map(|s| s.to_string())
                            .collect()
                    })
                    .ok_or_else(|| "参数 uris（数组）缺失".to_string())?;
                let options = extract_options(&obj);
                let position = obj.get("position").and_then(Value::as_i64);
                e.add_uri(uris, &Value::Object(options), position)
                    .map(|g| json!({"gid": g.0}))
            }
            "task.tell" => e.tell_status_native(&gid("gid")?, keys().as_deref()),
            "task.list" => {
                let scope = obj.get("scope").and_then(Value::as_str).unwrap_or("all");
                let offset = obj.get("offset").and_then(Value::as_i64).unwrap_or(0);
                let num = obj.get("num").and_then(Value::as_i64).unwrap_or(-1);
                Ok(e.list_native(scope, offset, num, keys().as_deref()))
            }
            "task.pause" => e.pause(&gid("gid")?).map(|_| json!({"ok": true})),
            "task.resume" => e.unpause(&gid("gid")?).map(|_| json!({"ok": true})),
            "task.remove" => {
                // 可选 deleteFiles（默认 false）：连带删除已下载文件与控制文件
                let delete_files = obj
                    .get("deleteFiles")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                e.remove_with_files(&gid("gid")?, delete_files)
                    .map(|_| json!({"ok": true}))
            }
            "task.stopSeed" => e.stop_seeding(&gid("gid")?).map(|_| json!({"ok": true})),
            "task.purgeResults" => e.purge_download_result().map(|_| json!({"ok": true})),
            "task.removeResult" => e
                .remove_download_result(&gid("gid")?)
                .map(|_| json!({"ok": true})),
            "task.getFiles" => e.get_files(&gid("gid")?),
            // 添加任务前预览已有数据：立即返回；校验在引擎后台逐片执行，
            // 前端轮询同一参数取最终结果（不阻塞 RPC 连接）。
            "task.previewBt" => e.preview_bt(params),
            "task.verifyFiles" => {
                let gid = gid("gid")?;
                let algorithm = obj
                    .get("algorithm")
                    .and_then(Value::as_str)
                    .unwrap_or("sha256");
                // 阻塞 I/O + 流式哈希，放到 blocking 线程执行
                let mgr = e.clone();
                tokio::task::block_in_place(|| mgr.verify_task_files(&gid, algorithm))
            }
            "task.getUris" => e.get_uris(&gid("gid")?),
            "task.getPeers" => e.get_peers(&gid("gid")?),
            "task.getTrackers" => e.get_trackers(&gid("gid")?),
            "task.getServers" => e.get_servers(&gid("gid")?),
            // 边下边播：宿主把播放头（媒体引擎上报的字节位置）转达给下载引擎，
            // 选片随即把这一带提到最前。`offset` = -1 表示停止播放（退回 rarest-first）。
            // 尽力而为：作用不到引擎时返回 applied=false，不是调用失败。
            "task.setPlayhead" => {
                let off = obj.get("offset").and_then(Value::as_i64).ok_or_else(|| {
                    "参数 offset（字节偏移，-1 = 停止播放）缺失".to_string()
                })?;
                let offset = if off < 0 { None } else { Some(off as u64) };
                e.set_playhead(&gid("gid")?, offset)
            }
            "task.changeUri" => {
                let gid = gid("gid")?;
                let file_index = obj
                    .get("fileIndex")
                    .and_then(Value::as_u64)
                    .unwrap_or(1)
                    .max(1) as usize;
                let str_list = |v: Option<&Value>| -> Vec<String> {
                    v.and_then(Value::as_array)
                        .map(|a| {
                            a.iter()
                                .filter_map(Value::as_str)
                                .map(|s| s.to_string())
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let del_uris = str_list(obj.get("delUris"));
                let add_uris = str_list(obj.get("addUris"));
                e.change_uri(&gid, file_index, del_uris, add_uris)
            }
            "task.banPeer" => {
                let _gid = gid("gid")?;
                let ip = obj
                    .get("ip")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 ip 缺失".to_string())?;
                let duration = obj
                    .get("duration")
                    .and_then(Value::as_i64)
                    .unwrap_or(-1);
                e.ban_peer_ip(ip, duration).map(|_| json!({"ok": true}))
            }
            "task.unbanPeer" => {
                let _gid = gid("gid")?;
                let ip = obj
                    .get("ip")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 ip 缺失".to_string())?;
                e.unban_peer_ip(ip).map(|_| json!({"ok": true}))
            }
            "task.addTrackers" => {
                let gid = gid("gid")?;
                let trackers: Vec<String> = obj
                    .get("trackers")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "参数 trackers（数组）缺失".to_string())?
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.to_string())
                    .collect();
                if trackers.is_empty() {
                    return Err("trackers 不能为空".into());
                }
                e.add_trackers(&gid, trackers).map(|_| json!({"ok": true}))
            }
            "task.getOption" => e.get_option(&gid("gid")?),
            "task.changeOption" => {
                let gid = gid("gid")?;
                let mut options = obj.clone();
                options.remove("gid");
                options.remove("token");
                e.change_option(&gid, &Value::Object(options))
                    .map(|_| json!({"ok": true}))
            }
            "engine.saveSession" => e.save_session().map(|_| json!({"ok": true})),
            "engine.getVersion" => Ok(json!({
                "name": ENGINE_NAME,
                "version": ENGINE_VERSION,
                "features": ENGINE_FEATURES,
            })),
            "engine.globalStat" => Ok(e.global_stat_native()),
            "engine.getOptions" => Ok(e.get_global_option()),
            "engine.changeOptions" => {
                let mut options = obj.clone();
                options.remove("token");
                e.change_global_option(&Value::Object(options))
                    .map(|_| json!({"ok": true}))
            }
            "engine.getTrackers" => Ok(json!({
                "trackers": e.get_global_trackers(),
            })),
            "engine.addTracker" => {
                let url = obj
                    .get("tracker")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 tracker 缺失".to_string())?;
                e.add_global_tracker(url).map(|_| json!({"ok": true}))
            }
            "engine.removeTracker" => {
                let url = obj
                    .get("tracker")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 tracker 缺失".to_string())?;
                e.remove_global_tracker(url).map(|_| json!({"ok": true}))
            }
            "engine.getSubscriptions" => {
                let subs = e.get_subscriptions();
                Ok(serde_json::to_value(&subs).unwrap_or(Value::Array(vec![])))
            }
            "engine.addSubscription" => {
                let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
                let url = obj
                    .get("url")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 url 缺失".to_string())?;
                let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                e.add_subscription(name, url, enabled)
                    .map(|sub| serde_json::to_value(&sub).unwrap_or(json!({"ok": true})))
            }
            "engine.removeSubscription" => {
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 id 缺失".to_string())?;
                e.remove_subscription(id).map(|_| json!({"ok": true}))
            }
            "engine.toggleSubscription" => {
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 id 缺失".to_string())?;
                e.toggle_subscription(id).map(|_| json!({"ok": true}))
            }
            "engine.refreshSubscription" => {
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 id 缺失".to_string())?;
                let mgr = e.clone();
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(mgr.refresh_subscription(id))
                })
                .map(|n| json!({"count": n}))
            }
            "engine.refreshAllSubscriptions" => {
                let mgr = e.clone();
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(mgr.refresh_all_subscriptions())
                })
                .map(|n| json!({"count": n}))
            }
            "engine.getAutoUpdateTrackers" => Ok(json!({"enabled": e.get_auto_update_trackers()})),
            "engine.setAutoUpdateTrackers" => {
                let enabled = obj
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| "参数 enabled 缺失".to_string())?;
                e.set_auto_update_trackers(enabled);
                Ok(json!({"ok": true}))
            }
            // ---- BT 反吸血（订阅 IP 区间 + 客户端规则）----
            "bt.getAntiLeech" => Ok(e.antileech_config_json()),
            "bt.setAntiLeech" => {
                let mut options = obj.clone();
                options.remove("token");
                e.set_antileech_config(&Value::Object(options))
            }
            "bt.seedAntiLeech" => {
                let mut options = obj.clone();
                options.remove("token");
                e.seed_antileech_defaults(&Value::Object(options))
            }
            "bt.refreshAntiLeech" => {
                let id = obj.get("id").and_then(Value::as_str).map(String::from);
                let mgr = e.clone();
                // 先同步校验（没有启用源 / 指定源不存在）→ 立刻给调用方明确错误；
                // 真正抓取放后台：两条内置名单动辄几十秒，不能把 RPC 挂住。
                mgr.check_antileech_refreshable(id.as_deref())?;
                mgr.begin_antileech_refresh();
                let refresh_mgr = mgr.clone();
                tokio::spawn(async move {
                    refresh_mgr.run_antileech_refresh(id.as_deref()).await;
                });
                Ok(json!({"started": true}))
            }
            "engine.shutdown" | "engine.forceShutdown" => {
                e.shutdown();
                Ok(json!({"ok": true}))
            }
            // ---- 局域网文件传输 ----
            // 任务对象结构与协议第 3 节完全一致（见 xfer-lan::LanTask）。
            "lan.config" => {
                let controller = self.lan()?;
                let status = controller.status();
                // 自愈：开关是开的、服务却没在跑（典型是启动那一刻端口被独立
                // MCP 引擎占着），下一次状态轮询顺手重试一次。独立引擎检测到
                // 应用起来后会主动让位（停掉自己的互传服务），这里就能恢复。
                if status.enabled && !status.running {
                    let controller = controller.clone();
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            let _ = controller.ensure_started().await;
                        });
                    }
                }
                serde_json::to_value(status).map_err(|e| format!("序列化互传配置失败：{e}"))
            }
            "lan.setConfig" => {
                let controller = self.lan()?.clone();
                let patch: LanConfigPatch = serde_json::from_value(Value::Object(obj.clone()))
                    .map_err(|e| format!("参数非法：{e}"))?;
                let status = tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(controller.set_config(patch))
                })?;
                serde_json::to_value(status).map_err(|e| format!("序列化互传配置失败：{e}"))
            }
            "lan.peers" => {
                let controller = self.lan()?;
                if !controller.enabled() {
                    return Ok(json!({"peers": []}));
                }
                let lan = controller.service()?;
                Ok(json!({"peers": lan.peers()}))
            }
            "lan.tasks" => {
                let controller = self.lan()?;
                if !controller.enabled() {
                    return Ok(json!({"tasks": []}));
                }
                let lan = controller.service()?;
                Ok(json!({"tasks": lan.tasks()}))
            }
            "lan.send" => {
                let lan = self.lan()?.service()?;
                let peer = obj
                    .get("peer")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 peer（设备 id）缺失".to_string())?;
                let paths: Vec<String> = obj
                    .get("paths")
                    .and_then(Value::as_array)
                    .ok_or_else(|| "参数 paths（数组）缺失".to_string())?
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                if paths.is_empty() {
                    return Err("paths 不能为空".into());
                }
                lan.send(peer, &paths).map(|tasks| json!({"tasks": tasks}))
            }
            "lan.remove" => {
                let lan = self.lan()?.service()?;
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 id 缺失".to_string())?;
                lan.remove(id).map(|_| json!({"ok": true}))
            }
            "lan.cancel" => {
                let lan = self.lan()?.service()?;
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "参数 id 缺失".to_string())?;
                lan.cancel(id).map(|_| json!({"ok": true}))
            }
            "events.subscribe" => Ok(json!({"ok": true})),
            _ => Err("Method not found".into()),
        }
    }

    /// 引擎事件 → 原生通知帧（payload 为实时状态摘要）。
    pub fn event_frame(&self, ev: &EngineEvent) -> Option<Value> {
        let (event, gid) = ev;
        let gid_parsed = Gid::parse(gid)?;
        match event.as_str() {
            "progress" => {
                let (status, completed, total, speed) =
                    self.engine.progress_snapshot(&gid_parsed)?;
                Some(json!({
                    "jsonrpc": "2.0",
                    "method": "task.progress",
                    "params": {
                        "gid": gid,
                        "status": status,
                        "completedLength": completed,
                        "totalLength": total,
                        "downloadSpeed": speed,
                    },
                }))
            }
            "start" | "pause" | "stop" | "complete" => Some(json!({
                "jsonrpc": "2.0",
                "method": format!("task.{event}"),
                "params": {"gid": gid},
            })),
            "error" => {
                let st = self.engine.tell_status_native(&gid_parsed, None).ok()?;
                Some(json!({
                    "jsonrpc": "2.0",
                    "method": "task.error",
                    "params": {
                        "gid": gid,
                        "errorCode": st["errorCode"],
                        "errorMessage": st["errorMessage"],
                    },
                }))
            }
            _ => None,
        }
    }
}
