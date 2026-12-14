//! BT 吞吐基线（A/B 对照用，不是功能测试）。
//!
//! 本地起 4 个内存 seed + 一个 compact tracker，下载 128 MiB，打印一行：
//! `BENCH first_ms=.. total_ms=.. mbps=.. uploaded=..`
//!
//! 用法：`cargo test --release -p xfer-bt --test bench_bt -- --nocapture`
//! 每个版本跑 3 次取中位，交替 A/B 跑（避免机器状态漂移）。
//!
//! 基线（2026-12-14，含 P0 修复）：
//! - 本地 4 seed / 128MiB：≈286 MB/s（写盘 + 校验路径的余量，是真实 3~4MB/s 的 70 倍）
//! - 单 peer / 40ms RTT / 32MiB：≈146 MB/s（流水线能涨到 ~200 块在途）
//! 结论：写盘与单 peer 流水线都不是真实场景的瓶颈，瓶颈在"能被多少对端 unchoke"。

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use sha1::{Digest, Sha1};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use xfer_bencode::{bytes, dict, encode, int, parse_torrent, TorrentMeta};
use xfer_bt::message::{encode_handshake, Message, PeerReader};
use xfer_bt::{TorrentConfig, TorrentEngine};
use xfer_types::{InfoHash, PeerId};

const PIECE_LEN: usize = 256 * 1024;
const TOTAL: usize = 128 * 1024 * 1024;
const SEEDS: usize = 4;

struct Seed {
    data: Arc<Vec<u8>>,
    piece_len: usize,
}

fn sha1_of(b: &[u8]) -> [u8; 20] {
    let mut h = Sha1::new();
    h.update(b);
    h.finalize().into()
}

async fn serve_seed(listener: TcpListener, seed: Arc<Seed>, info_hash: InfoHash, peer_id: PeerId) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let seed = seed.clone();
        tokio::spawn(async move {
            let _ = handle_seed_peer(stream, &seed, info_hash, peer_id).await;
        });
    }
}

async fn handle_seed_peer(
    mut stream: TcpStream,
    seed: &Seed,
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
    let n_pieces = seed.data.len().div_ceil(seed.piece_len);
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
                let off = index as usize * seed.piece_len + begin as usize;
                let end = (off + length as usize).min(seed.data.len());
                if off >= seed.data.len() {
                    continue;
                }
                let block = seed.data[off..end].to_vec();
                stream
                    .write_all(&Message::Piece { index, begin, block }.encode())
                    .await?;
            }
            Some(_) => {}
        }
    }
    Ok(())
}

async fn tracker_announce(
    Query(_q): Query<HashMap<String, String>>,
    State(addrs): State<Arc<RwLock<Vec<SocketAddr>>>>,
) -> Response {
    let list = addrs.read().unwrap().clone();
    if list.is_empty() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "no seed").into_response();
    }
    let mut peers = Vec::with_capacity(list.len() * 6);
    for addr in list {
        if let std::net::IpAddr::V4(v4) = addr.ip() {
            peers.extend_from_slice(&v4.octets());
        } else {
            peers.extend_from_slice(&[127, 0, 0, 1]);
        }
        peers.extend_from_slice(&addr.port().to_be_bytes());
    }
    let resp = dict(BTreeMap::from([
        (b"interval".to_vec(), int(60)),
        (b"complete".to_vec(), int(SEEDS as i64)),
        (b"peers".to_vec(), bytes(peers)),
    ]));
    ([(header::CONTENT_TYPE, "text/plain")], encode(&resp)).into_response()
}

fn make_torrent_bytes(data: &[u8], tracker_url: &str) -> Vec<u8> {
    let pieces: Vec<u8> = data.chunks(PIECE_LEN).flat_map(sha1_of).collect();
    let info = dict(BTreeMap::from([
        (b"name".to_vec(), bytes("bench.bin")),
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

fn bench_config(dir: &std::path::Path, meta: &TorrentMeta) -> TorrentConfig {
    TorrentConfig {
        enable_dht_ipv6: false,
        enable_pex: false,
        disk_cache_bytes: 0,
        save_metadata: false,
        load_saved_metadata: false,
        dir: dir.to_path_buf(),
        peer_id: PeerId::azureus_prefix(&[9u8; 12]),
        listen_port: 0,
        max_peers: 8,
        adaptive: false,
        numwant: 50,
        announce_urls: meta.announce.iter().cloned().collect(),
        pipeline: 0,
        udp_announce_urls: Vec::new(),
        enable_dht: false,
        dht_port: 0,
        enable_lpd: false,
        enable_port_mapping: false,
        encryption: xfer_bt::EncryptionMode::PlaintextOnly,
        bt_protocol: xfer_bt::BtProtocol::TcpOnly,
        download_limit: 0,
        upload_limit: 0,
        seed_mode: false,
        seed_duration: 0,
        seed_ratio: 0.0,
        selected_files: None,
    }
}

fn done_count(engine: &TorrentEngine) -> usize {
    engine
        .bitfield()
        .map(|bf| bf.iter().map(|b| b.count_ones() as usize).sum())
        .unwrap_or(0)
}


/// 带 RTT 的 seed：收到 Request 后延迟 `delay` 再回块，**并发响应**。
///
/// 用 split 把读写拆开：读任务解析请求并为每条请求起定时器，写任务按序回块。
/// 串行处理的 seed 会把吞吐钉死在「1 块/延迟」，那样测到的是 seed 的限制，
/// 不是客户端流水线的能力。
async fn serve_seed_delayed(
    listener: TcpListener,
    seed: Arc<Seed>,
    info_hash: InfoHash,
    peer_id: PeerId,
    delay: Duration,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let seed = seed.clone();
        tokio::spawn(async move {
            let _ = handle_seed_peer_delayed(stream, &seed, info_hash, peer_id, delay).await;
        });
    }
}

async fn handle_seed_peer_delayed(
    stream: TcpStream,
    seed: &Seed,
    info_hash: InfoHash,
    peer_id: PeerId,
    delay: Duration,
) -> std::io::Result<()> {
    let (mut rd, mut wr) = tokio::io::split(stream);
    let mut reader = PeerReader::new();
    let hs = loop {
        match reader.read_handshake(&mut rd).await? {
            Some(h) => break h,
            None => continue,
        }
    };
    if hs.info_hash != info_hash {
        return Ok(());
    }
    wr.write_all(&encode_handshake(&info_hash, &peer_id)).await?;
    let n_pieces = seed.data.len().div_ceil(seed.piece_len);
    let mut bf = vec![0u8; n_pieces.div_ceil(8)];
    for i in 0..n_pieces {
        bf[i / 8] |= 0x80 >> (i % 8);
    }
    wr.write_all(&Message::Bitfield(bf).encode()).await?;
    wr.write_all(&Message::Unchoke.encode()).await?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let writer = tokio::spawn(async move {
        while let Some(buf) = rx.recv().await {
            if wr.write_all(&buf).await.is_err() {
                break;
            }
        }
    });

    let data = seed.data.clone();
    let piece_len = seed.piece_len;
    loop {
        match reader.read_message(&mut rd).await {
            Ok(None) => break,
            Ok(Some(Message::Request {
                index,
                begin,
                length,
            })) => {
                let off = index as usize * piece_len + begin as usize;
                let end = (off + length as usize).min(data.len());
                if off >= data.len() {
                    continue;
                }
                let block = data[off..end].to_vec();
                let tx2 = tx.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = tx2.send(Message::Piece { index, begin, block }.encode());
                });
            }
            Ok(Some(_)) => {}
            Err(_) => break,
        }
    }
    drop(tx);
    let _ = writer.await;
    Ok(())
}

/// 单 peer、固定 RTT：测客户端流水线能填多满。
///
/// 32MiB / 256KiB 片，seed 每块延迟 20ms（≈40ms RTT）。
/// 理论：16 块在途 × 16KiB / 0.02s ≈ 12.5MB/s；流水线涨到 64 块则 ~50MB/s。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_rtt_pipeline() {
    const RTT_TOTAL: usize = 32 * 1024 * 1024;
    const DELAY_MS: u64 = 20;

    let dir = std::env::temp_dir().join(format!("xfer-bt-bench-rtt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mut data = vec![0u8; RTT_TOTAL];
    for (i, b) in data.iter_mut().enumerate() {
        *b = (i % 241) as u8;
    }
    let data = Arc::new(data);

    let addrs: Arc<RwLock<Vec<SocketAddr>>> = Arc::new(RwLock::new(Vec::new()));
    let app = Router::new()
        .route("/announce", get(tracker_announce))
        .with_state(addrs.clone());
    let tl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_addr = tl.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(tl, app).await;
    });

    let meta = meta_of(&make_torrent_bytes(&data, &format!("http://{tracker_addr}/announce")));
    let info_hash = InfoHash::from_bytes(&meta.info_hash);

    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seed_addr = l.local_addr().unwrap();
    *addrs.write().unwrap() = vec![seed_addr];
    tokio::spawn(serve_seed_delayed(
        l,
        Arc::new(Seed {
            data: data.clone(),
            piece_len: PIECE_LEN,
        }),
        info_hash,
        PeerId::azureus_prefix(&[11u8; 12]),
        Duration::from_millis(DELAY_MS),
    ));

    let engine = TorrentEngine::new(meta.clone(), bench_config(&dir, &meta)).unwrap();
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(engine.clone().run(cancel.clone()));

    let started = Instant::now();
    let total_pieces = RTT_TOTAL.div_ceil(PIECE_LEN);
    while started.elapsed() < Duration::from_secs(120) && done_count(&engine) < total_pieces {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let total_ms = started.elapsed().as_millis().max(1);
    let mbps = (RTT_TOTAL as f64 / 1024.0 / 1024.0) / (total_ms as f64 / 1000.0);
    println!(
        "BENCH_RTT delay_ms={} total_ms={} mbps={:.2} done={}/{}",
        DELAY_MS,
        total_ms,
        mbps,
        done_count(&engine),
        total_pieces
    );

    cancel.cancel();
    let _ = runner.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_download_throughput() {
    let dir = std::env::temp_dir().join(format!("xfer-bt-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mut data = vec![0u8; TOTAL];
    for (i, b) in data.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    let data = Arc::new(data);

    let addrs: Arc<RwLock<Vec<SocketAddr>>> = Arc::new(RwLock::new(Vec::new()));
    let app = Router::new()
        .route("/announce", get(tracker_announce))
        .with_state(addrs.clone());
    let tl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tracker_addr = tl.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(tl, app).await;
    });

    let meta = meta_of(&make_torrent_bytes(&data, &format!("http://{tracker_addr}/announce")));
    let info_hash = InfoHash::from_bytes(&meta.info_hash);

    let mut seed_addrs = Vec::new();
    for i in 0..SEEDS {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        seed_addrs.push(addr);
        tokio::spawn(serve_seed(
            l,
            Arc::new(Seed {
                data: data.clone(),
                piece_len: PIECE_LEN,
            }),
            info_hash,
            PeerId::azureus_prefix(&[i as u8; 12]),
        ));
    }
    *addrs.write().unwrap() = seed_addrs;

    let engine = TorrentEngine::new(meta.clone(), bench_config(&dir, &meta)).unwrap();
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(engine.clone().run(cancel.clone()));

    let started = Instant::now();
    let mut first_ms = None;
    let total_pieces = TOTAL.div_ceil(PIECE_LEN);
    while started.elapsed() < Duration::from_secs(120) {
        let n = done_count(&engine);
        if first_ms.is_none() && n > 0 {
            first_ms = Some(started.elapsed().as_millis());
        }
        if n >= total_pieces {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let total_ms = started.elapsed().as_millis();
    let uploaded = engine.uploaded();
    let mbps = (TOTAL as f64 / 1024.0 / 1024.0) / (total_ms as f64 / 1000.0);

    println!(
        "BENCH first_ms={} total_ms={} mbps={:.1} uploaded={} done={}/{}",
        first_ms.unwrap_or(0),
        total_ms,
        mbps,
        uploaded,
        done_count(&engine),
        total_pieces
    );

    cancel.cancel();
    let _ = runner.await;
    let _ = std::fs::remove_dir_all(&dir);
}
