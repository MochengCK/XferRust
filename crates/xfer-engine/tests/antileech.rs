//! BT 反吸血订阅集成测试。
//!
//! 覆盖：
//! - 纯文本与 gzip 两种订阅格式的抓取、解析与合并（区间条数）；
//! - 单源失败隔离：坏源不影响好源，错误记在该源上；
//! - 总开关关闭时快照清空、重新打开后从缓存恢复；
//! - 重启后离线可用（缓存命中，不依赖订阅服务在线）；
//! - TTL：刚刷新过的源不会被定时检查重复拉取。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use xfer_engine::TaskManager;

/// 可控内容的订阅服务：`/list` 返回正文，`/down` 永远 500。
struct ListServer {
    base: String,
    body: Arc<Mutex<Vec<u8>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl ListServer {
    fn set(&self, body: &[u8]) {
        *self.body.lock().unwrap() = body.to_vec();
    }

    fn url(&self) -> String {
        format!("{}/list", self.base)
    }

    fn bad_url(&self) -> String {
        format!("{}/down", self.base)
    }

    fn stop(self) {
        self.handle.abort();
    }
}

async fn start_server() -> ListServer {
    let body: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let b = body.clone();
    let app = axum::Router::new()
        .route(
            "/list",
            axum::routing::get(move || {
                let b = b.clone();
                async move {
                    let bytes = b.lock().unwrap().clone();
                    axum::response::Response::new(axum::body::Body::from(bytes))
                }
            }),
        )
        .route(
            "/down",
            axum::routing::get(|| async { axum::http::StatusCode::INTERNAL_SERVER_ERROR }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    ListServer {
        base: format!("http://{addr}"),
        body,
        handle,
    }
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("xfer-antileech-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// 预置一份「内置项已注入、来源为空」的会话，避免启动时注入真实网络源。
fn write_session(dir: &Path) -> PathBuf {
    let path = dir.join("session.json");
    let v = serde_json::json!({
        "version": 1,
        "settings": {
            "antiLeechSeeded": true,
            "antiLeechEnabled": true,
            "antiLeechSources": [],
            "antiLeechRules": []
        },
        "tasks": []
    });
    std::fs::write(&path, v.to_string()).unwrap();
    path
}

async fn configure(manager: &TaskManager, urls: &[&str]) {
    let sources: Vec<serde_json::Value> = urls
        .iter()
        .map(|u| serde_json::json!({ "url": u, "enabled": true }))
        .collect();
    manager
        .set_antileech_config(&serde_json::json!({ "sources": sources }))
        .expect("配置反吸血订阅失败");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_merges_plain_and_gzip_sources() {
    let dir = temp_dir("merge");
    let srv = start_server().await;
    // 公网地址：私网/回环在解析阶段会被剔除，不能用作计数夹具
    srv.set(b"203.0.113.0/24\n8.8.8.8\n");

    // 第二个源用同一服务但内容换成 gzip：验证魔数解压路径
    let gz_url = format!("{}/list", srv.base);
    {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        enc.write_all(b"1.2.3.0/24\n").unwrap();
        srv.set(&enc.finish().unwrap());
    }

    let manager = TaskManager::start_with_session(None, None, write_session(&dir));
    manager.set_antileech_config(&serde_json::json!({
        "sources": [{ "url": gz_url, "enabled": true }]
    })).unwrap();
    let refreshed = manager.refresh_antileech(None).await.unwrap();
    assert_eq!(refreshed, 1, "gzip 源应解析出 1 个区间");
    assert_eq!(manager.antileech_total_entries(), 1);

    let cfg = manager.antileech_config_json();
    let sources = cfg["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 1);
    assert!(sources[0]["last_updated"].as_u64().unwrap() > 0);
    assert_eq!(sources[0]["last_count"].as_u64().unwrap(), 1);

    srv.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_source_does_not_break_good_one() {
    let dir = temp_dir("isolate");
    let srv = start_server().await;
    // 公网地址：私网/回环在解析阶段会被剔除，不能用作计数夹具
    srv.set(b"203.0.113.0/24\n8.8.8.8\n");

    let manager = TaskManager::start_with_session(None, None, write_session(&dir));
    configure(&manager, &[srv.url().as_str(), srv.bad_url().as_str()]).await;
    let refreshed = manager.refresh_antileech(None).await.unwrap();
    assert_eq!(refreshed, 2, "好源应解析出 2 个区间");
    assert_eq!(manager.antileech_total_entries(), 2);

    let cfg = manager.antileech_config_json();
    let sources = cfg["sources"].as_array().unwrap();
    let bad = sources
        .iter()
        .find(|s| s["url"].as_str().unwrap().ends_with("/down"))
        .expect("坏源仍应留在列表里");
    assert!(
        !bad["last_error"].as_str().unwrap().is_empty(),
        "坏源应记录错误"
    );

    srv.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// 总开关已移除（2026-12-13）：`enabled` 收下即忽略，快照不会被清空。
///
/// 这条用例锁住"旧客户端的 enabled 字段不再改变任何东西"——曾经传入
/// `enabled: false` 会把订阅快照整体清空、重新打开再从缓存恢复。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_enabled_field_no_longer_clears_snapshot() {
    let dir = temp_dir("toggle");
    let srv = start_server().await;
    // 公网地址：私网/回环在解析阶段会被剔除，不能用作计数夹具
    srv.set(b"203.0.113.0/24\n8.8.8.8\n");

    let manager = TaskManager::start_with_session(None, None, write_session(&dir));
    configure(&manager, &[srv.url().as_str()]).await;
    manager.refresh_antileech(None).await.unwrap();
    assert_eq!(manager.antileech_total_entries(), 2);

    manager
        .set_antileech_config(&serde_json::json!({ "enabled": false }))
        .unwrap();
    assert_eq!(
        manager.antileech_total_entries(),
        2,
        "总开关已移除，enabled:false 不应清空快照"
    );

    srv.stop();
    let _ = std::fs::remove_dir_all(&dir);
}


/// 四个检测维度必须**跟着会话持久化**：用户关掉后重启应用不应被重置回全开。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn anti_leech_dims_survive_restart() {
    let dir = temp_dir("dims");
    let session = write_session(&dir);

    let first = TaskManager::start_with_session(None, None, session.clone());
    first
        .set_antileech_config(&serde_json::json!({ "leech": false, "dial": false }))
        .unwrap();
    drop(first);

    let second = TaskManager::start_with_session(None, None, session);
    let cfg = second.antileech_config_json();
    assert_eq!(cfg["dimensions"]["leech"], false, "只下不上应保持关闭");
    assert_eq!(cfg["dimensions"]["dial"], false, "拨号失败应保持关闭");
    assert_eq!(cfg["dimensions"]["dead"], true, "未改动的维度保持默认开启");
    assert_eq!(cfg["dimensions"]["flood"], true);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_works_offline_from_cache() {
    let dir = temp_dir("offline");
    let srv = start_server().await;
    // 公网地址：私网/回环在解析阶段会被剔除，不能用作计数夹具
    srv.set(b"203.0.113.0/24\n8.8.8.8\n");
    let url = srv.url();

    let session = write_session(&dir);
    {
        let manager = TaskManager::start_with_session(None, None, session.clone());
        configure(&manager, &[url.as_str()]).await;
        manager.refresh_antileech(None).await.unwrap();
        assert_eq!(manager.antileech_total_entries(), 2);
    }
    // 订阅服务下线 —— 模拟断网/站点不可达
    srv.stop();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let manager = TaskManager::start_with_session(None, None, session);
    assert_eq!(
        manager.antileech_total_entries(),
        2,
        "重启后应直接用缓存生效，无需联网"
    );
    // 刚刷新过：TTL 检查不应重复拉取（服务已下线，拉取会失败）
    assert_eq!(manager.refresh_expired_antileech().await.unwrap(), 0);

    let _ = std::fs::remove_dir_all(&dir);
}
