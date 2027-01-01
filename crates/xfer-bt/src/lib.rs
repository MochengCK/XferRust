//! xfer-bt：BitTorrent 下载引擎。
//!
//! - `message`：peer wire 握手/消息编解码（BEP 3）；
//! - `mse`：MSE 加密协议协商（BEP 8）；
//! - `tracker`：HTTP tracker announce（compact/非 compact）；
//! - `engine`：下载控制器（tracker + 多 peer 并行 + rarest-first + 校验落盘）；
//! - `playhead`：边下边播的排片档位（播放头窗口内按片号升序，其余 rarest-first）。
//!
//! M4 新增：MSE（BEP 8）与 uTP（BEP 29）传输层。

pub mod antileech;
pub mod engine;
pub mod message;
pub mod mse;
pub mod playhead;
pub mod resume;
pub mod scheduler;
pub mod tracker;
pub mod weft;
pub mod weft_credit;
pub mod weft_relay;

pub use antileech::{AntiLeechSnapshot, ClientRule, ClientRuleTarget, IpSet};
pub use engine::{
    load_saved_torrent, preview_existing_data, torrent_has_existing_data, AutoBanConfig,
    AutoBanReason, BtProtocol, EncryptionMode, ExistingDataPreview, PeerInfo, PeerSource,
    PeerStream, TorrentConfig, TorrentEngine, TorrentProgress, TrackerStat, VerifyProgress,
    VerifyProgressSnapshot,
};
pub use message::{
    decode_handshake, encode_handshake, supports_dht, supports_extension, supports_fast_extension,
    Handshake, Message, PeerReader, RESERVED,
};
pub use mse::{pe_handshake_initiator, pe_handshake_responder, EncryptedStream, PeOutcome};
pub use scheduler::{PeerSample, PeerScheduler, PeerSchedulerConfig, ScheduleAction};
