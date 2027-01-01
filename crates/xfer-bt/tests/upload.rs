//! 上传统计与上传限速端到端：seed 引擎（TorrentEngine seed 模式）
//! 向 leech 引擎供块，验证 `uploaded()` 计数与 `upload_limit` 限速。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use xfer_bencode::{
    block_hash, block_proof, bytes, decode_hashes, dict, encode, encode_hashes, int,
    merkle_root, merkle_root_padded, parse_torrent, verify_block_proof, TorrentMeta, Value,
    V2_BLOCK_SIZE,
};
use xfer_bt::message::{encode_handshake, Message, PeerReader};
use xfer_bt::weft_relay::WeftMessage;
use xfer_bt::{TorrentConfig, TorrentEngine};
use xfer_types::{InfoHash, PeerId};

const PIECE_LEN: usize = 64 * 1024;

fn sha1_of(b: &[u8]) -> [u8; 20] {
    let mut h = Sha1::new();
    h.update(b);
    h.finalize().into()
}

/// 简易 HTTP tracker：单 peer 槽（测试手工写入 seed 监听地址）。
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
        (b"complete".to_vec(), int(1)),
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

fn make_torrent_bytes(data: &[u8], tracker_url: &str) -> Vec<u8> {
    let pieces: Vec<u8> = data.chunks(PIECE_LEN).flat_map(sha1_of).collect();
    let info = dict(BTreeMap::from([
        (b"name".to_vec(), bytes("data.bin")),
        (b"piece length".to_vec(), int(PIECE_LEN as i64)),
        (b"length".to_vec(), int(data.len() as i64)),
        (b"pieces".to_vec(), bytes(pieces)),
    ]));
    let top = dict(BTreeMap::from([
        (b"announce".to_vec(), bytes(tracker_url)),
        (b"info".to_vec(), info),
    ]));
    encode(&top)
}

fn meta_of(tb: &[u8]) -> TorrentMeta {
    parse_torrent(tb).unwrap()
}

fn make_config(
    meta: &TorrentMeta,
    dir: &std::path::Path,
    tag: u8,
    upload_limit: u64,
    seed_mode: bool,
    encryption: xfer_bt::EncryptionMode,
    bt_protocol: xfer_bt::BtProtocol,
) -> TorrentConfig {
    TorrentConfig {
        enable_dht_ipv6: false,
        enable_pex: false,
        disk_cache_bytes: 0,
        save_metadata: false,
        load_saved_metadata: false,
        dir: dir.to_path_buf(),
        peer_id: PeerId::azureus_prefix(&[tag; 12]),
        listen_port: 0,
        max_peers: 8,
        adaptive: false,
        numwant: 50,
        announce_urls: meta
            .announce
            .iter()
            .cloned()
            .chain(meta.announce_list.iter().flat_map(|t| t.iter().cloned()))
            .collect(),
        udp_announce_urls: Vec::new(),
        pipeline: 0,
        enable_dht: false,
        dht_port: 0,
        enable_lpd: false,
        enable_port_mapping: false,
        encryption,
        bt_protocol,
        download_limit: 0,
        upload_limit,
        seed_mode,
        seed_duration: 0,
        seed_ratio: 0.0,
        selected_files: None,
    }
}

/// 启动 seed 引擎（目录内预写完整数据），等监听就绪后把地址写入 tracker 槽。
async fn spawn_seed(
    meta: TorrentMeta,
    data: &[u8],
    dir: &std::path::Path,
    tracker_state: &Arc<RwLock<Option<SocketAddr>>>,
    upload_limit: u64,
    encryption: xfer_bt::EncryptionMode,
    bt_protocol: xfer_bt::BtProtocol,
) -> (Arc<TorrentEngine>, CancellationToken) {
    std::fs::write(dir.join("data.bin"), data).unwrap();
    let cfg = make_config(&meta, dir, 1, upload_limit, true, encryption, bt_protocol);
    let engine = TorrentEngine::new(meta, cfg).unwrap();
    let cancel = CancellationToken::new();
    let c2 = cancel.clone();
    let e2 = engine.clone();
    tokio::spawn(async move {
        // seed 模式永久做种，测试结束时经 cancel 停止
        let _ = e2.run(c2).await;
    });
    // 等监听端口就绪（run 首先绑定监听器）
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let port = engine.listen_port();
        if port != 0 {
            *tracker_state.write().unwrap() = Some(SocketAddr::from(([127, 0, 0, 1], port)));
            break;
        }
        assert!(Instant::now() < deadline, "seed 监听端口未在 5s 内就绪");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (engine, cancel)
}

/// 运行 leech 下载，返回 (耗时, 下载目录内文件内容)。
async fn run_leech(
    meta: TorrentMeta,
    dir: &std::path::Path,
    encryption: xfer_bt::EncryptionMode,
    bt_protocol: xfer_bt::BtProtocol,
) -> (Duration, Vec<u8>) {
    let cfg = make_config(&meta, dir, 2, 0, false, encryption, bt_protocol);
    let engine = TorrentEngine::new(meta, cfg).unwrap();
    let start = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(60),
        engine.run(CancellationToken::new()),
    )
    .await
    .expect("leech 下载超时")
    .expect("leech 下载失败");
    let content = std::fs::read(dir.join("data.bin")).unwrap();
    (start.elapsed(), content)
}

fn fresh_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("xfer-bt-upload-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// 上传计数：leech 完成后，seed 的 uploaded() 应不小于数据总量
/// （全部块均经 serve_block 发出并计数）。
#[tokio::test]
async fn uploaded_counter_counts_served_bytes() {
    let data: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
    let (tracker_addr, state) = start_tracker().await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let tb = make_torrent_bytes(&data, &tracker_url);
    let meta = meta_of(&tb);

    let seed_dir = fresh_dir("seed1");
    let leech_dir = fresh_dir("leech1");
    let (seed, cancel) = spawn_seed(meta.clone(), &data, &seed_dir, &state, 0, xfer_bt::EncryptionMode::PlaintextOnly, xfer_bt::BtProtocol::TcpOnly).await;
    let (_, content) = run_leech(meta, &leech_dir, xfer_bt::EncryptionMode::PlaintextOnly, xfer_bt::BtProtocol::TcpOnly).await;
    assert_eq!(content, data, "下载内容与源数据不一致");
    // 允许少量重复请求导致的多余计数，但绝不能少于数据总量
    assert!(
        seed.uploaded() >= data.len() as u64,
        "uploaded() = {}，应 >= 数据总量 {}",
        seed.uploaded(),
        data.len()
    );
    cancel.cancel();
    let _ = std::fs::remove_dir_all(&seed_dir);
    let _ = std::fs::remove_dir_all(&leech_dir);
}

/// 上传限速：64 KiB/s 上限下传输 256 KiB 至少需 2s（不限速时 < 1s），
/// 验证 serve_block 前的令牌桶等待真实生效。
#[tokio::test]
async fn upload_limit_throttles_serving() {
    let data: Vec<u8> = (0..256 * 1024).map(|i| (i % 199) as u8).collect();
    let (tracker_addr, state) = start_tracker().await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let tb = make_torrent_bytes(&data, &tracker_url);
    let meta = meta_of(&tb);

    let seed_dir = fresh_dir("seed2");
    let leech_dir = fresh_dir("leech2");
    let (seed, cancel) = spawn_seed(meta.clone(), &data, &seed_dir, &state, 64 * 1024, xfer_bt::EncryptionMode::PlaintextOnly, xfer_bt::BtProtocol::TcpOnly).await;
    let (elapsed, content) = run_leech(meta, &leech_dir, xfer_bt::EncryptionMode::PlaintextOnly, xfer_bt::BtProtocol::TcpOnly).await;
    assert_eq!(content, data, "下载内容与源数据不一致");
    assert!(
        elapsed >= Duration::from_secs(2),
        "上传限速未生效：256 KiB @ 64 KiB/s 应 >= 2s，实际 {:?}",
        elapsed
    );
    assert!(seed.uploaded() >= data.len() as u64);
    cancel.cancel();
    let _ = std::fs::remove_dir_all(&seed_dir);
    let _ = std::fs::remove_dir_all(&leech_dir);
}

/// MSE 端到端：双引擎全开 MSE，完整下载必须走加密流完成。
/// 出站 MSE 失败会明文重拨（§7.19④），因此必须断言下载过程中
/// 确实出现过 `encrypted == true` 的连接，否则测试会静默退化为明文。
#[tokio::test]
async fn mse_encrypted_engine_to_engine_transfer() {
    let data: Vec<u8> = (0..1024 * 1024).map(|i| (i % 251) as u8).collect();
    let (tracker_addr, state) = start_tracker().await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let tb = make_torrent_bytes(&data, &tracker_url);
    let meta = meta_of(&tb);

    let seed_dir = fresh_dir("mse-seed");
    let leech_dir = fresh_dir("mse-leech");
    let (seed, cancel) = spawn_seed(meta.clone(), &data, &seed_dir, &state, 0, xfer_bt::EncryptionMode::PreferEncryption, xfer_bt::BtProtocol::TcpOnly).await;

    let cfg = make_config(
        &meta,
        &leech_dir,
        2,
        0,
        false,
        xfer_bt::EncryptionMode::PreferEncryption,
        xfer_bt::BtProtocol::TcpOnly,
    );
    let leech = TorrentEngine::new(meta, cfg).unwrap();
    let leech2 = leech.clone();
    let mut run_fut = Box::pin(tokio::spawn(async move {
        leech2.run(CancellationToken::new()).await
    }));

    // 下载过程中轮询连接加密标志
    let mut saw_encrypted = false;
    loop {
        tokio::select! {
            r = &mut run_fut => {
                r.unwrap().expect("leech 下载失败");
                break;
            }
            _ = tokio::time::sleep(Duration::from_millis(5)) => {
                if leech.peers_info().iter().any(|p| p.encrypted) {
                    saw_encrypted = true;
                }
            }
        }
    }
    assert!(saw_encrypted, "下载全程未出现加密连接——MSE 未真正生效");

    let content = std::fs::read(leech_dir.join("data.bin")).unwrap();
    assert_eq!(content, data, "加密传输后内容不一致");
    assert!(seed.uploaded() >= data.len() as u64);

    // 新字段回归：种子侧每 peer 上传计数、进度位图已知、传输协议。
    // 注：不要求进度=100%——Have 在 10s choking 轮次才批量发出，
    // 环回秒级传输在对端视角来不及收到（真实客户端即时发 Have，不受影响）。
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut detail = String::new();
    let mut ok = false;
    while Instant::now() < deadline {
        if let Some(p) = seed.peers_info().first() {
            detail = format!(
                "protocol={} uploaded={} progress={:?}",
                p.protocol, p.uploaded, p.progress
            );
            if p.protocol == "tcp" && p.progress.is_some() && p.uploaded >= data.len() as u64 {
                ok = true;
                break;
            }
        } else {
            detail = "no peers".to_string();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ok, "种子侧每 peer 新字段回归失败: {detail}");

    cancel.cancel();
    let _ = std::fs::remove_dir_all(&seed_dir);
    let _ = std::fs::remove_dir_all(&leech_dir);
}

/// 用指定加密模式起一对 seed/leech，尝试在 `timeout` 内完成下载。
/// 成功返回内容，失败（超时/拒绝）返回 Err。每个用例独立 tracker 与目录。
async fn run_matrix_case(
    seed_enc: xfer_bt::EncryptionMode,
    leech_enc: xfer_bt::EncryptionMode,
    tag: &str,
    timeout_s: u64,
) -> Result<Vec<u8>, String> {
    let data: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    let (tracker_addr, state) = start_tracker().await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let tb = make_torrent_bytes(&data, &tracker_url);
    let meta = meta_of(&tb);

    let seed_dir = fresh_dir(&format!("mx-seed-{tag}"));
    let leech_dir = fresh_dir(&format!("mx-leech-{tag}"));
    let (seed, cancel) = spawn_seed(meta.clone(), &data, &seed_dir, &state, 0, seed_enc, xfer_bt::BtProtocol::TcpOnly).await;

    let cfg = make_config(&meta, &leech_dir, 2, 0, false, leech_enc, xfer_bt::BtProtocol::TcpOnly);
    let engine = TorrentEngine::new(meta, cfg).unwrap();
    let res = tokio::time::timeout(
        Duration::from_secs(timeout_s),
        engine.run(CancellationToken::new()),
    )
    .await;

    let outcome = match res {
        Ok(Ok(())) => std::fs::read(leech_dir.join("data.bin"))
            .ok()
            .filter(|c| *c == data)
            .ok_or_else(|| "下载内容与源数据不一致".to_string()),
        Ok(Err(e)) => Err(format!("leech 运行失败: {e}")),
        Err(_) => Err("下载未在时限内完成（连接被拒绝/无可用对端）".to_string()),
    };

    cancel.cancel();
    drop(seed);
    let _ = std::fs::remove_dir_all(&seed_dir);
    let _ = std::fs::remove_dir_all(&leech_dir);
    outcome
}

/// 加密模式矩阵（P2 三档）：
/// ① 强制×强制：双方仅加密，传输成功；
/// ② 强制种子 × 仅明文 leech：种子拒绝明文连接，下载失败；
/// ③ 优先加密种子 × 仅明文 leech：回退明文协商，传输成功。
#[tokio::test]
async fn encryption_mode_matrix() {
    use xfer_bt::EncryptionMode::{ForceEncryption, PlaintextOnly, PreferEncryption};

    // ① 强制 × 强制
    let ok = run_matrix_case(ForceEncryption, ForceEncryption, "ff", 30).await;
    assert!(ok.is_ok(), "强制×强制应成功: {:?}", ok.err());

    // ② 强制种子 × 仅明文 leech → 必失败
    let rej = run_matrix_case(ForceEncryption, PlaintextOnly, "fp", 8).await;
    assert!(
        rej.is_err(),
        "强制种子应拒绝仅明文 leech，但却成功了"
    );

    // ③ 优先加密种子 × 仅明文 leech → 回退明文成功
    let fb = run_matrix_case(PreferEncryption, PlaintextOnly, "pb", 30).await;
    assert!(fb.is_ok(), "优先加密种子应能回退明文: {:?}", fb.err());
}

/// uTP 引擎对引擎传输（P3）：双方固定 `UtpOnly`，强制走 uTP（无 TCP 回退），
/// 验证 uTP 拨号/入站 + MSE/明文握手 + 数据完整性；并断言对端上报
/// `protocol == "utp"`。
#[tokio::test]
async fn utp_engine_to_engine_transfer() {
    use xfer_bt::{BtProtocol, EncryptionMode};

    let data: Vec<u8> = (0..512 * 1024).map(|i| (i % 251) as u8).collect();
    let (tracker_addr, state) = start_tracker().await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let tb = make_torrent_bytes(&data, &tracker_url);
    let meta = meta_of(&tb);

    let seed_dir = fresh_dir("utp-seed");
    let leech_dir = fresh_dir("utp-leech");
    let (seed, cancel) = spawn_seed(
        meta.clone(),
        &data,
        &seed_dir,
        &state,
        0,
        EncryptionMode::PreferEncryption,
        BtProtocol::UtpOnly,
    )
    .await;

    let cfg = make_config(
        &meta,
        &leech_dir,
        2,
        0,
        false,
        EncryptionMode::PreferEncryption,
        BtProtocol::UtpOnly,
    );
    let leech = TorrentEngine::new(meta, cfg).unwrap();
    let leech2 = leech.clone();
    let mut run_fut = Box::pin(tokio::spawn(async move {
        leech2.run(CancellationToken::new()).await
    }));

    // 下载过程中轮询：确认出现 uTP 对端（protocol == "utp"）
    let mut saw_utp = false;
    loop {
        tokio::select! {
            r = &mut run_fut => {
                r.unwrap().expect("uTP leech 下载失败");
                break;
            }
            _ = tokio::time::sleep(Duration::from_millis(5)) => {
                if leech.peers_info().iter().any(|p| p.protocol == "utp") {
                    saw_utp = true;
                }
            }
        }
    }
    assert!(saw_utp, "下载全程未出现 uTP 对端——uTP 拨号未生效");

    let content = std::fs::read(leech_dir.join("data.bin")).unwrap();
    assert_eq!(content, data, "uTP 传输后内容不一致");
    // 种子侧也应看到 uTP 对端
    assert!(
        seed.peers_info().iter().any(|p| p.protocol == "utp"),
        "种子侧未见 uTP 对端"
    );
    assert!(seed.uploaded() >= data.len() as u64);
    cancel.cancel();
    let _ = std::fs::remove_dir_all(&seed_dir);
    let _ = std::fs::remove_dir_all(&leech_dir);
}

/// 构造 BEP 52 hybrid 单文件种子（v1 pieces + v2 file tree + piece layers）。
/// 数据须为 piece_len 的整数倍，使每个 v1 片都是可映射到 v2 的满片。
fn make_hybrid_torrent_bytes(
    file_name: &str,
    data: &[u8],
    piece_len: usize,
    tracker_url: &str,
) -> Vec<u8> {
    assert!(piece_len >= V2_BLOCK_SIZE && piece_len % V2_BLOCK_SIZE == 0);
    assert_eq!(data.len() % piece_len, 0, "测试数据须整片对齐");
    let blocks_per_piece = piece_len / V2_BLOCK_SIZE;
    let mut v1_pieces = Vec::new();
    let mut piece_hashes = Vec::new();
    for chunk in data.chunks(piece_len) {
        let mut h = Sha1::new();
        h.update(chunk);
        v1_pieces.extend_from_slice(&h.finalize());
        let leaves: Vec<[u8; 32]> = chunk.chunks(V2_BLOCK_SIZE).map(block_hash).collect();
        assert_eq!(leaves.len(), blocks_per_piece);
        piece_hashes.push(merkle_root(&leaves).unwrap());
    }
    let pad_piece = merkle_root(&vec![[0u8; 32]; blocks_per_piece]).unwrap();
    let root = merkle_root_padded(&piece_hashes, pad_piece).unwrap();
    let layers = encode_hashes(&piece_hashes);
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
    let top = BTreeMap::from([
        (b"announce".to_vec(), bytes(tracker_url)),
        (b"info".to_vec(), info),
        (
            b"piece layers".to_vec(),
            dict(BTreeMap::from([(root.to_vec(), bytes(layers))])),
        ),
    ]);
    encode(&Value::Dict(top))
}

/// Weft W2 端到端：hybrid 种子（64 KiB 片 = 4 个 16 KiB 块）× 2 片，
/// seed 引擎与 leech 引擎都协商 ut_weft；leech 必须以 `mg`/`mb` 拿到并
/// 通过 Merkle 证明验真的 8 个微块（而不是回退标准 v1 request）。
#[tokio::test]
async fn weft_w2_hybrid_engine_to_engine_uses_verified_micro_blocks() {
    let piece_len = 64 * 1024usize;
    let data: Vec<u8> = (0..(2 * piece_len))
        .map(|i| (i.wrapping_mul(131) % 251) as u8)
        .collect();
    let (taddr, seed_ref) = start_tracker().await;
    let tracker_url = format!("http://{taddr}/announce");
    let tb = make_hybrid_torrent_bytes("data.bin", &data, piece_len, &tracker_url);
    let meta = parse_torrent(&tb).expect("hybrid 种子应解析成功");
    assert_eq!(
        meta.v2.as_ref().map(|v| v.mapped_piece_count()),
        Some(2),
        "两片都应映射到 v2 片哈希"
    );

    let base = std::env::temp_dir().join(format!("xfer-bt-w2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let seed_dir = base.join("seed");
    let leech_dir = base.join("leech");
    std::fs::create_dir_all(&seed_dir).unwrap();
    std::fs::create_dir_all(&leech_dir).unwrap();

    let (seed_engine, seed_cancel) = spawn_seed(
        meta.clone(),
        &data,
        &seed_dir,
        &seed_ref,
        0,
        xfer_bt::EncryptionMode::PlaintextOnly,
        xfer_bt::BtProtocol::TcpOnly,
    )
    .await;

    let cfg = make_config(
        &meta,
        &leech_dir,
        2,
        0,
        false,
        xfer_bt::EncryptionMode::PlaintextOnly,
        xfer_bt::BtProtocol::TcpOnly,
    );
    let leech = TorrentEngine::new(meta.clone(), cfg).unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        leech.clone().run(CancellationToken::new()),
    )
    .await
    .expect("W2 hybrid 下载超时")
    .expect("W2 hybrid 下载失败");

    let out = std::fs::read(leech_dir.join("data.bin")).unwrap();
    assert_eq!(out, data, "W2 微片下载结果必须逐字节一致");
    assert_eq!(
        leech.weft_micro_received(),
        8,
        "128 KiB = 8 个 16 KiB 块，且必须全部经 ut_weft mb 验真交付"
    );
    assert!(
        seed_engine.weft_micro_served() >= 8,
        "seed 端必须经 ut_weft mg 响应发出至少 8 个带 Merkle 证明的微块（实际 {}）",
        seed_engine.weft_micro_served()
    );

    seed_cancel.cancel();
    let _ = std::fs::remove_dir_all(&base);
}

/// Weft W2 裸 peer：只说 BEP 10 扩展握手（ut_weft=4）+ bitfield + BAS，
/// **不发送 Unchoke**，因此引擎不会为它建立 W1 租约，只能通过 BAS→mg→mb
/// 的外部交付路径收块。首个 mg 故意回篡改数据，验证引擎拒收后能重试。
async fn serve_weft_raw_peer(
    mut stream: tokio::net::TcpStream,
    info_hash: InfoHash,
    peer_id: PeerId,
    data: Arc<Vec<u8>>,
    piece_len: usize,
    request_count: Arc<AtomicUsize>,
) {
    let mut reader = PeerReader::new();
    let hs = loop {
        match reader.read_handshake(&mut stream).await {
            Ok(Some(h)) => break h,
            Ok(None) => continue,
            Err(_) => return,
        }
    };
    if hs.info_hash != info_hash {
        return;
    }
    if stream
        .write_all(&encode_handshake(&info_hash, &peer_id))
        .await
        .is_err()
    {
        return;
    }
    let ext_payload = encode(&Value::Dict(BTreeMap::from([(
        b"m".to_vec(),
        Value::Dict(BTreeMap::from([(
            b"ut_weft".to_vec(),
            Value::Int(4),
        )])),
    )])));
    if stream
        .write_all(
            &Message::Extended {
                ext_id: 0,
                payload: ext_payload,
            }
            .encode(),
        )
        .await
        .is_err()
    {
        return;
    }
    let n_pieces = data.len().div_ceil(piece_len);
    let mut bf = vec![0u8; n_pieces.div_ceil(8)];
    for i in 0..n_pieces {
        bf[i / 8] |= 0x80 >> (i % 8);
    }
    if stream.write_all(&Message::Bitfield(bf).encode()).await.is_err() {
        return;
    }
    let blocks_per_piece = piece_len / V2_BLOCK_SIZE;
    let mut bits = vec![0u8; blocks_per_piece.div_ceil(8)];
    for b in 0..blocks_per_piece {
        bits[b / 8] |= 0x80 >> (b % 8);
    }
    for piece in 0..n_pieces as u32 {
        let payload = WeftMessage::Bas {
            piece,
            bits: bits.clone(),
        }
        .encode_payload();
        if stream
            .write_all(&Message::Extended { ext_id: 4, payload }.encode())
            .await
            .is_err()
        {
            return;
        }
    }

    let mut sent_bad_once = false;
    let mut valid_sent = 0usize;
    loop {
        let msg = match tokio::time::timeout(
            Duration::from_secs(10),
            reader.read_message(&mut stream),
        )
        .await
        {
            Ok(Ok(Some(m))) => m,
            _ => break,
        };
        let Message::Extended { ext_id: 4, payload } = msg else {
            continue;
        };
        let Some(WeftMessage::Get { piece, block }) = WeftMessage::decode_payload(&payload) else {
            continue;
        };
        request_count.fetch_add(1, Ordering::SeqCst);
        let piece_start = piece as usize * piece_len;
        let off = piece_start + block as usize * V2_BLOCK_SIZE;
        if off + V2_BLOCK_SIZE > data.len() {
            continue;
        }
        let mut blk = data[off..off + V2_BLOCK_SIZE].to_vec();
        if !sent_bad_once {
            sent_bad_once = true;
            blk[0] ^= 0xFF; // 首次故意回错数据
        } else {
            valid_sent += 1;
        }
        let leaves: Vec<[u8; 32]> = data[piece_start..piece_start + piece_len]
            .chunks(V2_BLOCK_SIZE)
            .map(block_hash)
            .collect();
        let proof = block_proof(&leaves, block as usize).unwrap();
        let resp = WeftMessage::Block {
            piece,
            block,
            data: blk,
            proof: encode_hashes(&proof),
        }
        .encode_payload();
        if stream
            .write_all(&Message::Extended { ext_id: 4, payload: resp }.encode())
            .await
            .is_err()
        {
            break;
        }
        if valid_sent >= n_pieces * blocks_per_piece {
            tokio::time::sleep(Duration::from_millis(200)).await;
            break;
        }
    }
}

/// Weft W2 中继路径端到端（BAS + mg/mb 外部交付，不依赖 W1 租约）：
/// 裸 peer 不 unchoke，只用 BAS 通告完整位图；引擎必须主动发 mg；
/// 首个 mb 故意篡改数据，引擎必须拒收并重试；最终 8 个微块全部验真落盘，
/// 文件逐字节一致。
#[tokio::test]
async fn weft_w2_external_relay_via_bas_rejects_tampered_block_and_retries() {
    let piece_len = 64 * 1024usize;
    let data: Vec<u8> = (0..(2 * piece_len))
        .map(|i| (i.wrapping_mul(67) % 251) as u8)
        .collect();
    let (taddr, tracker_ref) = start_tracker().await;
    let tracker_url = format!("http://{taddr}/announce");
    let tb = make_hybrid_torrent_bytes("data.bin", &data, piece_len, &tracker_url);
    let meta = parse_torrent(&tb).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = listener.local_addr().unwrap();
    *tracker_ref.write().unwrap() = Some(peer_addr);
    let reqs = Arc::new(AtomicUsize::new(0));
    let reqs2 = reqs.clone();
    let data_arc = Arc::new(data.clone());
    let ih = InfoHash::from_bytes(&meta.info_hash);
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await {
            serve_weft_raw_peer(
                stream,
                ih,
                PeerId::azureus_prefix(&[77u8; 12]),
                data_arc,
                piece_len,
                reqs2,
            )
            .await;
        }
    });

    let dir = std::env::temp_dir().join(format!("xfer-bt-w2-relay-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = make_config(
        &meta,
        &dir,
        2,
        0,
        false,
        xfer_bt::EncryptionMode::PlaintextOnly,
        xfer_bt::BtProtocol::TcpOnly,
    );
    let leech = TorrentEngine::new(meta.clone(), cfg).unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        leech.clone().run(CancellationToken::new()),
    )
    .await
    .expect("W2 外部中继下载超时")
    .expect("W2 外部中继下载失败");

    let out = std::fs::read(dir.join("data.bin")).unwrap();
    assert_eq!(out, data, "BAS 外部中继下载结果必须逐字节一致");
    assert_eq!(
        leech.weft_micro_received(),
        8,
        "8 个块必须全部经 Merkle 验真后外部交付（篡改块不得计入）"
    );
    assert!(
        reqs.load(Ordering::SeqCst) >= 9,
        "首个被篡改的 mb 拒收后必须重发 mg 重试（实际请求数 {}）",
        reqs.load(Ordering::SeqCst)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

enum RawWeftReply {
    Block { data: Vec<u8>, proof: Vec<u8> },
    Reject,
}

/// 向引擎发送一条 ut_weft `mg` 请求，并等待同一 (piece, block) 的 `mb`/`mr`。
/// 等待期间引擎自身发来的 `mg`（只应为 piece 1 的请求）收进 `pending_p1`，
/// 便于测试随后再统一回复，避免引擎提前完成。
async fn w3_send_mg_and_wait(
    reader: &mut PeerReader,
    stream: &mut tokio::net::TcpStream,
    piece: u32,
    block: u32,
    pending_p1: &mut Vec<(u32, u32)>,
) -> RawWeftReply {
    let payload = WeftMessage::Get { piece, block }.encode_payload();
    stream
        .write_all(&Message::Extended { ext_id: 4, payload }.encode())
        .await
        .unwrap();
    loop {
        let msg = tokio::time::timeout(
            Duration::from_secs(5),
            reader.read_message(stream),
        )
        .await
        .expect("等待引擎 ut_weft 响应超时")
        .expect("读取引擎消息失败");
        let Some(msg) = msg else {
            panic!("引擎在响应期间关闭连接");
        };
        let Message::Extended { ext_id: 4, payload } = msg else {
            continue;
        };
        let Some(m) = WeftMessage::decode_payload(&payload) else {
            continue;
        };
        match m {
            WeftMessage::Get {
                piece: p,
                block: b,
            } => {
                if p == 1 {
                    pending_p1.push((p, b));
                }
            }
            WeftMessage::Block {
                piece: p,
                block: b,
                data,
                proof,
            } if p == piece && b == block => return RawWeftReply::Block { data, proof },
            WeftMessage::Reject {
                piece: p,
                block: b,
            } if p == piece && b == block => return RawWeftReply::Reject,
            _ => {}
        }
    }
}

/// 从源数据切出一个带 Merkle 证明的 ut_weft `mb`（仅整片 16 KiB 块）。
async fn w3_send_mb(
    stream: &mut tokio::net::TcpStream,
    data: &[u8],
    piece_len: usize,
    piece: u32,
    block: u32,
) {
    let piece_start = piece as usize * piece_len;
    let off = piece_start + block as usize * V2_BLOCK_SIZE;
    let blk = data[off..off + V2_BLOCK_SIZE].to_vec();
    let leaves: Vec<[u8; 32]> = data[piece_start..piece_start + piece_len]
        .chunks(V2_BLOCK_SIZE)
        .map(block_hash)
        .collect();
    let proof = block_proof(&leaves, block as usize).unwrap();
    let payload = WeftMessage::Block {
        piece,
        block,
        data: blk,
        proof: encode_hashes(&proof),
    }
    .encode_payload();
    stream
        .write_all(&Message::Extended { ext_id: 4, payload }.encode())
        .await
        .unwrap();
}

/// Weft W3 端到端：非做种 leecher 引擎开启信用微槽后，对零信用对端只给
/// starter（首块）+ 公平槽（本 epoch 一块），随后拒绝；当对端上传一个通过
/// Merkle 证明的块后，余额 +16 KiB，下一次 `mg` 立刻走信用授权成功。
///
/// 构造方式：预先在磁盘放好已校验的 piece 0（另有缺失的 piece 1 使引擎
/// 保持未完成状态），裸 peer 不先上传任何数据，先通过 ut_weft 向引擎要
/// piece 0 的块；之后才回一个 piece 1 的 `mb` 挣信用。
#[tokio::test]
async fn weft_w3_credit_gates_micro_uploads_then_serves_after_verified_upload() {
    let piece_len = 64 * 1024usize;
    let blocks_per_piece = piece_len / V2_BLOCK_SIZE;
    let data: Vec<u8> = (0..(2 * piece_len))
        .map(|i| (i.wrapping_mul(89) % 251) as u8)
        .collect();
    let (taddr, tracker_ref) = start_tracker().await;
    let tracker_url = format!("http://{taddr}/announce");
    let tb = make_hybrid_torrent_bytes("data.bin", &data, piece_len, &tracker_url);
    let meta = parse_torrent(&tb).unwrap();
    assert_eq!(meta.v2.as_ref().map(|v| v.mapped_piece_count()), Some(2));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_peer_addr = listener.local_addr().unwrap();
    *tracker_ref.write().unwrap() = Some(raw_peer_addr);

    // 预置 piece 0（已校验），piece 1 置零（缺失）：引擎启动后本地已有片 0
    // 但尚未完成，因此不会走“做种者免信用”分支。
    let dir = std::env::temp_dir().join(format!("xfer-bt-w3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut pre = vec![0u8; data.len()];
    pre[..piece_len].copy_from_slice(&data[..piece_len]);
    std::fs::write(dir.join("data.bin"), &pre).unwrap();

    let cfg = make_config(
        &meta,
        &dir,
        2,
        0,
        false,
        xfer_bt::EncryptionMode::PlaintextOnly,
        xfer_bt::BtProtocol::TcpOnly,
    );
    let leech = TorrentEngine::new(meta.clone(), cfg).unwrap();
    leech.set_weft_credit_enabled(true);
    assert!(leech.weft_credit_enabled());
    let run_handle = tokio::spawn({
        let e = leech.clone();
        async move { e.run(CancellationToken::new()).await }
    });

    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("等待引擎连接裸 peer 超时")
        .unwrap();
    let mut reader = PeerReader::new();
    let hs = loop {
        match reader.read_handshake(&mut stream).await.unwrap() {
            Some(h) => break h,
            None => continue,
        }
    };
    assert_eq!(hs.info_hash, InfoHash::from_bytes(&meta.info_hash));
    stream
        .write_all(&encode_handshake(
            &hs.info_hash,
            &PeerId::azureus_prefix(&[88u8; 12]),
        ))
        .await
        .unwrap();
    // ut_weft=4 + W3 CAP_RELAY|CAP_CREDIT = 3。
    let ext_payload = encode(&Value::Dict(BTreeMap::from([
        (
            b"m".to_vec(),
            Value::Dict(BTreeMap::from([(b"ut_weft".to_vec(), Value::Int(4))])),
        ),
        (b"weft_caps".to_vec(), Value::Int(3)),
    ])));
    stream
        .write_all(
            &Message::Extended {
                ext_id: 0,
                payload: ext_payload,
            }
            .encode(),
        )
        .await
        .unwrap();
    // 声称两片都有（实际只主动供 piece 1），并 unchoke 让引擎发 mg。
    stream
        .write_all(&Message::Bitfield(vec![0xC0]).encode())
        .await
        .unwrap();
    stream.write_all(&Message::Unchoke.encode()).await.unwrap();

    // 等引擎对 piece 1 发来第一个 mg，说明扩展握手完成且引擎在等我供块。
    let mut pending_p1: Vec<(u32, u32)> = Vec::new();
    loop {
        let msg = tokio::time::timeout(
            Duration::from_secs(10),
            reader.read_message(&mut stream),
        )
        .await
        .expect("等待引擎 mg(piece 1) 超时")
        .unwrap()
        .expect("连接提前关闭");
        if let Message::Extended { ext_id: 4, payload } = msg {
            if let Some(WeftMessage::Get { piece, block }) =
                WeftMessage::decode_payload(&payload)
            {
                if piece == 1 {
                    pending_p1.push((piece, block));
                    break;
                }
            }
        }
    }

    // ① 零信用阶段：连续向引擎要 piece 0 的微块，直到第一次被拒。
    //    （不依赖具体 epoch 边界：starter+fair 每 epoch 最多 2 块，连发必很快见 mr。）
    let piece0_leaves: Vec<[u8; 32]> = data[..piece_len]
        .chunks(V2_BLOCK_SIZE)
        .map(block_hash)
        .collect();
    let piece0_root = merkle_root(&piece0_leaves).unwrap();
    let mut served_zero_credit = 0usize;
    let mut saw_reject = false;
    for round in 0..8u32 {
        let block = round % blocks_per_piece as u32;
        match w3_send_mg_and_wait(&mut reader, &mut stream, 0, block, &mut pending_p1).await {
            RawWeftReply::Block { data: blk, proof } => {
                let proof = decode_hashes(&proof).unwrap();
                assert!(
                    verify_block_proof(&blk, block, piece0_root, &proof),
                    "引擎下发的微块必须带有效 Merkle 证明"
                );
                served_zero_credit += 1;
            }
            RawWeftReply::Reject => {
                saw_reject = true;
                break;
            }
        }
    }
    assert!(
        served_zero_credit >= 2,
        "零信用对端应至少拿到 starter+公平槽两块（实际 {served_zero_credit}）"
    );
    assert!(saw_reject, "同 epoch 超额请求必须被 W3 拒绝（mr）");
    assert!(
        leech.weft_credit_denied() >= 1,
        "引擎应记录至少一次信用拒绝"
    );
    assert_eq!(leech.weft_credit_balance(raw_peer_addr), 0);

    // ② 让裸 peer 上传一个 piece 1 的已验证微块 → 引擎应记入 16 KiB 信用。
    let (up_piece, up_block) = pending_p1
        .first()
        .copied()
        .expect("引擎应已请求至少一个 piece 1 块");
    w3_send_mb(&mut stream, &data, piece_len, up_piece, up_block).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while leech.weft_micro_received() < 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "引擎未验收裸 peer 上传的微块"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        leech.weft_credit_balance(raw_peer_addr),
        V2_BLOCK_SIZE as u64,
        "对端上传一个验证通过的微块后应获得 16 KiB 可花费信用"
    );
    pending_p1.retain(|&(p, b)| !(p == up_piece && b == up_block));

    // ③ 同一 epoch 内再次请求 piece 0：starter/fair 仍已耗尽，但现在有信用，
    //    必须立刻获得 Block（并扣回信用）。
    match w3_send_mg_and_wait(&mut reader, &mut stream, 0, 0, &mut pending_p1).await {
        RawWeftReply::Block { data: blk, proof } => {
            let proof = decode_hashes(&proof).unwrap();
            assert!(verify_block_proof(&blk, 0, piece0_root, &proof));
        }
        RawWeftReply::Reject => panic!("有 16 KiB 信用后应通过信用授权，而不是被拒"),
    }
    assert_eq!(
        leech.weft_credit_balance(raw_peer_addr),
        0,
        "服务一块后应扣光这 16 KiB 信用"
    );

    // ④ 补齐引擎尚缺的 piece 1 块，让引擎完成下载并校验全文件。
    let mut sent_p1: HashSet<(u32, u32)> = HashSet::new();
    sent_p1.insert((up_piece, up_block));
    let mut to_send = pending_p1.clone();
    pending_p1.clear();
    for (p, b) in to_send.drain(..) {
        if p == 1 && sent_p1.insert((p, b)) {
            w3_send_mb(&mut stream, &data, piece_len, p, b).await;
        }
    }
    loop {
        match tokio::time::timeout(
            Duration::from_secs(10),
            reader.read_message(&mut stream),
        )
        .await
        {
            Ok(Ok(Some(Message::Have(idx)))) if idx == 1 => break,
            Ok(Ok(Some(Message::Extended { ext_id: 4, payload }))) => {
                if let Some(WeftMessage::Get { piece, block }) =
                    WeftMessage::decode_payload(&payload)
                {
                    if piece == 1 && sent_p1.insert((piece, block)) {
                        w3_send_mb(&mut stream, &data, piece_len, piece, block).await;
                    }
                }
            }
            Ok(Ok(Some(_))) => {}
            _ => break,
        }
    }

    let result = tokio::time::timeout(Duration::from_secs(15), run_handle)
        .await
        .expect("W3 引擎下载超时")
        .expect("W3 引擎任务 panic");
    result.expect("W3 引擎下载失败");
    let out = std::fs::read(dir.join("data.bin")).unwrap();
    assert_eq!(out, data, "W3 测试最终文件必须逐字节一致");
    let _ = std::fs::remove_dir_all(&dir);
}
