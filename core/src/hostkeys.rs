//! Kho host key tự quản (TOFU): lần đầu hỏi người dùng, các lần sau phải khớp.

use crate::config::config_dir;
use anyhow::Result;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Debug, PartialEq, Eq)]
pub enum HostKeyStatus {
    Trusted,
    Unknown,
    Changed { expected: String },
}

fn path() -> PathBuf {
    config_dir().join("known_hosts.json")
}

fn load() -> BTreeMap<String, String> {
    std::fs::read_to_string(path())
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn key(host: &str, port: u16) -> String {
    format!("{}:{}", host.to_ascii_lowercase(), port)
}

pub fn fingerprint(sha256: &[u8]) -> String {
    let hex: Vec<String> = sha256.iter().map(|b| format!("{b:02x}")).collect();
    format!("SHA256:{}", hex.join(":"))
}

pub fn check(host: &str, port: u16, fp: &str) -> HostKeyStatus {
    match load().get(&key(host, port)) {
        None => HostKeyStatus::Unknown,
        Some(saved) if saved == fp => HostKeyStatus::Trusted,
        Some(saved) => HostKeyStatus::Changed { expected: saved.clone() },
    }
}

pub fn trust(host: &str, port: u16, fp: &str) -> Result<()> {
    let mut m = load();
    m.insert(key(host, port), fp.to_string());
    std::fs::create_dir_all(config_dir())?;
    std::fs::write(path(), serde_json::to_string_pretty(&m)?)?;
    Ok(())
}

/// Xóa host key đã lưu (dùng khi quản trị viên cố ý đổi key của server).
pub fn forget(host: &str, port: u16) -> Result<()> {
    let mut m = load();
    m.remove(&key(host, port));
    std::fs::write(path(), serde_json::to_string_pretty(&m)?)?;
    Ok(())
}
