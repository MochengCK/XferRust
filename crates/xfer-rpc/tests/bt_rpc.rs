//! RPC 层 BT：原生 task.add（torrent 形式）与 task.getPeers、
//! 前端兼容 addTorrent/getPeers，经真实 tracker + seed 全链路验证。

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use base64::Engine;
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use xfer_bencode::{bytes, dict, encode, int, parse_torrent};
use xfer_bt::message::{encode_handshake, Message, PeerReader};
use xfer_engine::TaskManager;

/// 测试专用：关掉反吸血自动联网刷新后再启动引擎。
///
/// 否则每次 `TaskManager::start` 都会在后台拉一份几十 MB 的订阅列表，
/// 让本来只依赖本机 tracker 的测试多出一条外网依赖。
fn test_manager(dir: PathBuf, concurrent: usize) -> Arc<TaskManager> {
    std::env::set_var("XFER_ANTILEECH_OFFLINE", "1");
    TaskManager::start(dir, concurrent)
}
use xfer_rpc::Router as RpcRouter;
use xfer_types::{InfoHash, PeerId};

const PIECE_LEN: usize = 64 * 1024;

fn sha1_of(b: &[u8]) -> [u8; 20] {
    let mut h = Sha1::new();
    h.update(b);
    h.finalize().into()
}

async fn bind_random() -> (TcpListener, SocketAddr) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    (l, addr)
}

async fn serve_seed(
    listener: TcpListener,
    data: Arc<Vec<u8>>,
    info_hash: InfoHash,
    peer_id: PeerId,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let data = data.clone();
        tokio::spawn(async move {
            let _ = handle_seed_peer(stream, &data, info_hash, peer_id).await;
        });
    }
}

async fn handle_seed_peer(
    mut stream: TcpStream,
    data: &[u8],
    info_hash: InfoHash,
    peer_id: PeerId,
) -> std::io::Result<()> {
    let mut reader = PeerReader::new();
    let hs = loop {
        match reader.read_handshake(&mut stream).await? {
            Some(h) => break h,
            None => continue,
        }
    };
    if hs.info_hash != info_hash {
        return Ok(());
    }
    stream
        .write_all(&encode_handshake(&info_hash, &peer_id))
        .await?;
    let n_pieces = data.len().div_ceil(PIECE_LEN);
    let mut bf = vec![0u8; n_pieces.div_ceil(8)];
    for i in 0..n_pieces {
        bf[i / 8] |= 0x80 >> (i % 8);
    }
    stream.write_all(&Message::Bitfield(bf).encode()).await?;
    stream.write_all(&Message::Unchoke.encode()).await?;
    loop {
        match reader.read_message(&mut stream).await? {
            None => break,
            Some(Message::Request {
                index,
                begin,
                length,
            }) => {
                let off = index as usize * PIECE_LEN + begin as usize;
                let end = (off + length as usize).min(data.len());
                if off >= data.len() {
                    continue;
                }
                stream
                    .write_all(
                        &Message::Piece {
                            index,
                            begin,
                            block: data[off..end].to_vec(),
                        }
                        .encode(),
                    )
                    .await?;
            }
            Some(Message::Interested) | Some(Message::KeepAlive) | Some(Message::Cancel { .. }) => {
            }
            Some(_) => {}
        }
    }
    Ok(())
}

async fn tracker_announce(
    Query(_q): Query<HashMap<String, String>>,
    State(seed): State<Arc<RwLock<Option<SocketAddr>>>>,
) -> Response {
    let Some(addr) = *seed.read().unwrap() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "no seed").into_response();
    };
    let mut peers = Vec::with_capacity(6);
    if let std::net::IpAddr::V4(v4) = addr.ip() {
        peers.extend_from_slice(&v4.octets());
    } else {
        peers.extend_from_slice(&[127, 0, 0, 1]);
    }
    peers.extend_from_slice(&addr.port().to_be_bytes());
    let resp = dict(BTreeMap::from([
        (b"interval".to_vec(), int(60)),
        (b"peers".to_vec(), bytes(peers)),
    ]));
    ([(header::CONTENT_TYPE, "text/plain")], encode(&resp)).into_response()
}

async fn start_tracker() -> (SocketAddr, Arc<RwLock<Option<SocketAddr>>>) {
    let state: Arc<RwLock<Option<SocketAddr>>> = Arc::new(RwLock::new(None));
    let app = Router::new()
        .route("/announce", get(tracker_announce))
        .with_state(state.clone());
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(l, app).await;
    });
    (addr, state)
}

fn make_torrent_b64(data: &[u8], tracker_url: &str) -> String {
    let pieces: Vec<u8> = data.chunks(PIECE_LEN).flat_map(sha1_of).collect();
    let info = dict(BTreeMap::from([
        (b"name".to_vec(), bytes("rpc-bt.bin")),
        (b"piece length".to_vec(), int(PIECE_LEN as i64)),
        (b"length".to_vec(), int(data.len() as i64)),
        (b"pieces".to_vec(), bytes(pieces)),
    ]));
    let top = dict(BTreeMap::from([
        (b"announce".to_vec(), bytes(tracker_url)),
        (b"info".to_vec(), info),
    ]));
    base64::engine::general_purpose::STANDARD.encode(encode(&top))
}

async fn setup_download_env(data: &[u8]) -> (String, InfoHash) {
    let (taddr, seed_ref) = start_tracker().await;
    let tracker_url = format!("http://{taddr}/announce");
    let tb64 = make_torrent_b64(data, &tracker_url);
    let meta = parse_torrent(
        &base64::engine::general_purpose::STANDARD
            .decode(&tb64)
            .unwrap(),
    )
    .unwrap();
    let ih = InfoHash::from_bytes(&meta.info_hash);
    let data_arc = Arc::new(data.to_vec());
    let (sl, saddr) = bind_random().await;
    *seed_ref.write().unwrap() = Some(saddr);
    tokio::spawn(serve_seed(
        sl,
        data_arc,
        ih,
        PeerId::azureus_prefix(&[0x5A; 12]),
    ));
    (tb64, ih)
}

async fn wait_complete(mgr: &TaskManager, gid: &str) {
    let g = xfer_types::Gid::parse(gid).unwrap();
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let st = mgr.tell_status_native(&g, None).unwrap();
        if st["status"] == "complete" {
            return;
        }
        if st["status"] == "error" {
            panic!("任务进入 error: {:?}", st);
        }
    }
    panic!("30s 内未完成");
}

#[tokio::test]
async fn native_task_add_torrent_and_get_peers() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-bt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let data: Vec<u8> = (0..(2 * PIECE_LEN + 333))
        .map(|i| (i % 211) as u8)
        .collect();
    let (tb64, _ih) = setup_download_env(&data).await;

    let mgr = test_manager(dir.clone(), 2);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));

    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"task.add","params":{{"torrent":"{tb64}","dir":"{}"}}}}"#,
        dir.display()
    );
    let resp = router.handle(&body).response.expect("应有响应");
    assert_eq!(
        resp["error"],
        serde_json::Value::Null,
        "task.add 失败: {resp}"
    );
    let gid = resp["result"]["gid"].as_str().unwrap().to_string();

    wait_complete(&mgr, &gid).await;

    // 文件校验
    let out = std::fs::read(dir.join("rpc-bt.bin")).unwrap();
    assert_eq!(out, data);

    // getPeers：已完成任务的节点已断开，应返回空数组
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":2,"method":"task.getPeers","params":{{"gid":"{gid}"}}}}"#
    );
    let resp = router.handle(&body).response.unwrap();
    assert!(
        resp["result"].as_array().unwrap().is_empty(),
        "已完成任务的 getPeers 应为空数组: {resp}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn compat_add_torrent_and_get_peers() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-bt2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let data: Vec<u8> = (0..(2 * PIECE_LEN + 55))
        .map(|i| (i.wrapping_mul(17) % 233) as u8)
        .collect();
    let (tb64, _ih) = setup_download_env(&data).await;

    let mgr = test_manager(dir.clone(), 2);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));

    // aria2.addTorrent(torrent_b64, {dir}, position)
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"aria2.addTorrent","params":["{tb64}",{{"dir":"{}"}}]}}"#,
        dir.display()
    );
    let resp = router.handle(&body).response.expect("应有响应");
    assert_eq!(
        resp["error"],
        serde_json::Value::Null,
        "addTorrent 失败: {resp}"
    );
    let gid = resp["result"].as_str().unwrap().to_string();

    wait_complete(&mgr, &gid).await;
    let out = std::fs::read(dir.join("rpc-bt.bin")).unwrap();
    assert_eq!(out, data);

    // aria2.getPeers(gid)：已完成任务的节点已断开，应返回空数组
    let body =
        format!(r#"{{"jsonrpc":"2.0","id":2,"method":"aria2.getPeers","params":["{gid}"]}}"#);
    let resp = router.handle(&body).response.unwrap();
    assert!(resp["result"].as_array().unwrap().is_empty(), "已完成任务的 getPeers 应为空数组: {resp}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn task_add_torrent_invalid_base64_rejected() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-bt3-{}", std::process::id()));
    let mgr = test_manager(dir.clone(), 2);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));
    let resp = router
        .handle(r#"{"jsonrpc":"2.0","id":1,"method":"task.add","params":{"torrent":"!!bad!!"}}"#)
        .response
        .unwrap();
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("torrent"),
        "{resp}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// 回归：task.add 必须全量透传任务选项（除协议保留键）。
/// 曾有缺陷：只透传 dir/out/checksum，bt-file-selection 被静默丢弃，
/// 磁力任务元数据就绪后不进入"等待文件选择"自动暂停，而是直接下载。
/// 断言添加后立即读 awaitingSelection=true（元数据未就绪阶段该标记
/// 已置位，无需真实 swarm，结果确定）。
#[tokio::test]
async fn task_add_passthrough_bt_file_selection() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-magnet-sel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mgr = test_manager(dir.clone(), 2);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));
    let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=sel-test";

    // magnet 字段形态（原生独有）
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"task.add","params":{{"magnet":"{magnet}","dir":"{}","bt-file-selection":"true"}}}}"#,
        dir.display()
    );
    let resp = router.handle(&body).response.expect("应有响应");
    assert_eq!(
        resp["error"],
        serde_json::Value::Null,
        "task.add(magnet) 失败: {resp}"
    );
    let gid = resp["result"]["gid"].as_str().unwrap().to_string();
    let st = mgr
        .tell_status_native(&xfer_types::Gid::parse(&gid).unwrap(), None)
        .unwrap();
    assert_eq!(
        st["awaitingSelection"],
        serde_json::json!(true),
        "magnet 形态应透传 bt-file-selection: {st}"
    );

    // uris 形态（桌面端 addUri 路径：磁力链接混在 uris 里）
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":2,"method":"task.add","params":{{"uris":["{magnet}"],"dir":"{}","bt-file-selection":"true"}}}}"#,
        dir.display()
    );
    let resp = router.handle(&body).response.expect("应有响应");
    assert_eq!(
        resp["error"],
        serde_json::Value::Null,
        "task.add(uris) 失败: {resp}"
    );
    let gid2 = resp["result"]["gid"].as_str().unwrap().to_string();
    let st2 = mgr
        .tell_status_native(&xfer_types::Gid::parse(&gid2).unwrap(), None)
        .unwrap();
    assert_eq!(
        st2["awaitingSelection"],
        serde_json::json!(true),
        "uris 形态应透传 bt-file-selection: {st2}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// 边下边播的播放头（`task.setPlayhead`）。
///
/// 两件事分开看：
/// - **调用错误**（参数缺失 / gid 非法 / 任务不存在）要如实报错 —— 那是宿主写错了；
/// - **作用不到引擎**（磁力元数据还没就绪、任务暂停中、非 BT）返回
///   `applied:false` —— 这是尽力而为的提示，不是失败，播放器不该为此弹错。
#[tokio::test]
async fn native_set_playhead_reports_applied() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-playhead-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mgr = test_manager(dir.clone(), 1);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));

    // 缺 offset：参数错误
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"task.setPlayhead","params":{"gid":"deadbeefdeadbeef"}}"#;
    let resp = router.handle(body).response.expect("应有响应");
    let err = resp["error"].to_string();
    assert!(err.contains("offset"), "缺 offset 应明确报参数错误: {resp}");

    // gid 非法
    let body = r#"{"jsonrpc":"2.0","id":2,"method":"task.setPlayhead","params":{"gid":"nope","offset":0}}"#;
    let resp = router.handle(body).response.unwrap();
    assert!(
        resp["error"].to_string().contains("GID"),
        "非法 gid 应报错: {resp}"
    );

    // 任务不存在
    let body = r#"{"jsonrpc":"2.0","id":3,"method":"task.setPlayhead","params":{"gid":"deadbeefdeadbeef","offset":0}}"#;
    let resp = router.handle(body).response.unwrap();
    assert!(
        resp["error"].to_string().contains("不存在"),
        "任务不存在应报错: {resp}"
    );

    // 磁力任务（元数据未就绪 ⇒ 没有在跑的 BT 引擎）：applied=false，不是错误
    let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=playhead-test";
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":4,"method":"task.add","params":{{"magnet":"{magnet}","dir":"{}"}}}}"#,
        dir.display()
    );
    let resp = router.handle(&body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "task.add 失败: {resp}");
    let gid = resp["result"]["gid"].as_str().unwrap().to_string();

    let body = format!(
        r#"{{"jsonrpc":"2.0","id":5,"method":"task.setPlayhead","params":{{"gid":"{gid}","offset":1048576}}}}"#
    );
    let resp = router.handle(&body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "提示不该报错: {resp}");
    assert_eq!(
        resp["result"]["applied"],
        serde_json::Value::Bool(false),
        "没有在跑的 BT 引擎 → applied=false（但要带原因）: {resp}"
    );
    assert!(
        !resp["result"]["reason"].as_str().unwrap_or("").is_empty(),
        "applied=false 要说清为什么: {resp}"
    );

    // 清除（offset = -1）走同一条路，也不该报错
    let body = format!(
        r#"{{"jsonrpc":"2.0","id":6,"method":"task.setPlayhead","params":{{"gid":"{gid}","offset":-1}}}}"#
    );
    let resp = router.handle(&body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "清除提示不该报错: {resp}");

    // 能力清单里要有 playhead（宿主据此判断引擎支不支持这条通道）
    assert!(
        xfer_rpc::ENGINE_FEATURES.contains(&"playhead"),
        "engine.getVersion 的能力清单要包含 playhead"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// 反吸血四方法：配置读写、应用层内置项注入、规则校验、能力清单。
///
/// 不起真实下载，只验 RPC 契约：默认开关打开且**引擎不内置来源**、
/// `bt.seedAntiLeech` 注入内置项、来源/规则可全量替换、非法 target 被拒绝。
#[tokio::test]
async fn antileech_rpc_contract() {
    let dir = std::env::temp_dir().join(format!("xfer-rpc-al-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mgr = test_manager(dir.clone(), 1);
    let events = mgr.events();
    let router = Arc::new(RpcRouter::new(None, mgr.clone(), events));

    // 默认：开着，但引擎自身不内置任何来源/规则（内置项归应用层）
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"bt.getAntiLeech","params":{}}"#;
    let resp = router.handle(body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "getAntiLeech 失败: {resp}");
    assert_eq!(resp["result"]["enabled"], true, "默认应开启");
    assert_eq!(
        resp["result"]["sources"].as_array().unwrap().len(),
        0,
        "引擎不应内置订阅源: {resp}"
    );
    assert_eq!(
        resp["result"]["rules"].as_array().unwrap().len(),
        0,
        "引擎不应内置客户端规则: {resp}"
    );

    // 应用层注入内置项：返回完整配置，且条目带 builtin 标记
    let body = r#"{"jsonrpc":"2.0","id":5,"method":"bt.seedAntiLeech","params":{"sources":[{"id":"builtin-a","name":"A","url":"https://example.com/builtin.txt"}],"rules":[{"label":"L","target":"peer_id","pattern":"-XL"}]}}"#;
    let resp = router.handle(body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "seedAntiLeech 失败: {resp}");
    assert_eq!(resp["result"]["sources"].as_array().unwrap().len(), 1);
    assert_eq!(resp["result"]["sources"][0]["builtin"], true);
    assert_eq!(resp["result"]["rules"].as_array().unwrap().len(), 1);

    // 写入自定义来源 + 规则
    let body = r#"{"jsonrpc":"2.0","id":2,"method":"bt.setAntiLeech","params":{"enabled":true,"intervalSec":7200,"sources":[{"url":"https://example.com/a.txt","name":"a","enabled":true}],"rules":[{"target":"peer_id","pattern":"-XL","enabled":true},{"target":"client_name","pattern":"thunder","enabled":true}]}}"#;
    let resp = router.handle(body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null, "setAntiLeech 失败: {resp}");
    assert_eq!(resp["result"]["intervalSec"], 7200);
    assert_eq!(resp["result"]["sources"].as_array().unwrap().len(), 1);
    assert_eq!(resp["result"]["rules"].as_array().unwrap().len(), 2);

    // 非法 target 必须被拒绝（不能静默变成一条永不命中的规则）
    let body = r#"{"jsonrpc":"2.0","id":3,"method":"bt.setAntiLeech","params":{"rules":[{"target":"bogus","pattern":"x"}]}}"#;
    let resp = router.handle(body).response.unwrap();
    assert!(
        resp["error"] != serde_json::Value::Null,
        "非法 target 应报错: {resp}"
    );

    // 关闭后快照清空
    let body = r#"{"jsonrpc":"2.0","id":4,"method":"bt.setAntiLeech","params":{"enabled":false}}"#;
    let resp = router.handle(body).response.unwrap();
    assert_eq!(resp["error"], serde_json::Value::Null);
    assert_eq!(resp["result"]["totalEntries"], 0, "关闭后区间数应为 0");

    // 能力清单
    assert!(
        xfer_rpc::ENGINE_FEATURES.contains(&"bt-antileech"),
        "engine.getVersion 的能力清单要包含 bt-antileech"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
