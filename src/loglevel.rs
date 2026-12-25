//! 日志级别的纯文本解析。
//!
//! 为了省掉 `tracing-subscriber` 的 env-filter 特性（它会拖进 matchers /
//! regex-automata / regex-syntax 一整套正则引擎），守护进程与 TUI 都不再使用
//! `EnvFilter`。两个二进制共用这一份级别词解析，保证 `--log-level` 与
//! `RUST_LOG` 的语义一致。

use tracing_subscriber::filter::LevelFilter;

/// 解析单个级别词：大小写不敏感、允许首尾空白。
///
/// - `notice` 是应用端使用的提示级别，归入 info；
/// - `trace` 沿用原有映射归入 debug（应用端日志级别只有 error/warn/notice/info/debug）。
///
/// 认不出的写法返回 `None`，由调用方决定回落值。
pub fn parse(text: &str) -> Option<LevelFilter> {
    match text.trim().to_ascii_lowercase().as_str() {
        "off" => Some(LevelFilter::OFF),
        "error" => Some(LevelFilter::ERROR),
        "warn" => Some(LevelFilter::WARN),
        "notice" | "info" => Some(LevelFilter::INFO),
        "debug" | "trace" => Some(LevelFilter::DEBUG),
        _ => None,
    }
}

/// `RUST_LOG` 环境变量 → 级别，优先级高于 `--log-level`。
///
/// 只认单个级别词（如 `RUST_LOG=debug`）；旧 `EnvFilter` 支持的按目标过滤写法
/// （如 `xfer_bt=debug,xferrust=info`）不再支持，遇到会返回 `None` 并回落到
/// `--log-level`。
pub fn from_env() -> Option<LevelFilter> {
    std::env::var("RUST_LOG").ok().as_deref().and_then(parse)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_accepts_plain_levels_and_application_aliases() {
        assert_eq!(parse("off"), Some(LevelFilter::OFF));
        assert_eq!(parse(" ERROR "), Some(LevelFilter::ERROR));
        assert_eq!(parse("warn"), Some(LevelFilter::WARN));
        assert_eq!(parse("notice"), Some(LevelFilter::INFO));
        assert_eq!(parse("Info"), Some(LevelFilter::INFO));
        assert_eq!(parse("debug"), Some(LevelFilter::DEBUG));
        assert_eq!(parse("trace"), Some(LevelFilter::DEBUG));
    }

    #[test]
    fn parse_rejects_target_filters_and_garbage() {
        assert_eq!(parse(""), None);
        assert_eq!(parse("verbose"), None);
        assert_eq!(parse("xfer_bt=debug,xferrust=info"), None);
    }
}
