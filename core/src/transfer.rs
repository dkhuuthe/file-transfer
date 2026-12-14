//! Truyền file đơn lẻ có resume. Ghi vào `<đích>.part` rồi đổi tên khi hoàn tất.
//! Chữ ký (kích thước + mtime) của nguồn được lưu để chỉ resume khi nguồn không đổi.

use crate::config::config_dir;
use crate::session::Connection;
use anyhow::{bail, Context, Result};
use ssh2::{FileStat, OpenFlags, OpenType};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

const CHUNK: usize = 128 * 1024;

#[derive(Debug, thiserror::Error)]
#[error("Đã hủy")]
pub struct Cancelled;

fn fnv(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn meta_path(key: &str) -> PathBuf {
    config_dir().join("resume").join(format!("{:016x}.sig", fnv(key)))
}

fn save_sig(key: &str, sig: &str) {
    let p = meta_path(key);
    if let Some(d) = p.parent() {
        let _ = fs::create_dir_all(d);
    }
    let _ = fs::write(p, sig);
}

fn sig_matches(key: &str, sig: &str) -> bool {
    fs::read_to_string(meta_path(key)).map(|s| s == sig).unwrap_or(false)
}

pub(crate) fn meta_read(key: &str) -> Option<String> {
    fs::read_to_string(meta_path(key)).ok()
}

pub(crate) fn meta_write(key: &str, content: &str) {
    let p = meta_path(key);
    if let Some(d) = p.parent() {
        let _ = fs::create_dir_all(d);
    }
    let _ = fs::write(p, content);
}

pub(crate) fn meta_clear(key: &str) {
    clear_sig(key);
}

fn clear_sig(key: &str) {
    let _ = fs::remove_file(meta_path(key));
}

fn pump<R: Read, W: Write>(
    r: &mut R,
    w: &mut W,
    start: u64,
    total: u64,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let mut buf = vec![0u8; CHUNK];
    let mut done = start;
    let mut last = Instant::now();
    on_progress(done, total);
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err(Cancelled.into());
        }
        let n = r.read(&mut buf)?;
        if n == 0 {
            break;
        }
        w.write_all(&buf[..n])?;
        done += n as u64;
        if last.elapsed() >= Duration::from_millis(100) {
            on_progress(done, total);
            last = Instant::now();
        }
    }
    on_progress(done, total);
    Ok(())
}

/// Upload `local` -> `remote`. Nếu có phần dở `remote.part` hợp lệ thì tiếp tục từ đó.
pub fn upload(
    conn: &Connection,
    local: &Path,
    remote: &str,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let sftp = &conn.sftp;
    let meta = fs::metadata(local).with_context(|| format!("Không đọc được {}", local.display()))?;
    let total = meta.len();
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs());
    let part = format!("{remote}.part");
    let key = format!("up|{}|{}", local.display(), remote);
    let sig = format!("{total}:{}", mtime.unwrap_or(0));

    let mut offset = match sftp.stat(Path::new(&part)) {
        Ok(st) => st.size.unwrap_or(0),
        Err(_) => 0,
    };
    if offset > total || (offset > 0 && !sig_matches(&key, &sig)) {
        offset = 0;
    }
    save_sig(&key, &sig);

    let mut src = File::open(local).with_context(|| format!("Không mở được {}", local.display()))?;
    let mut dst = if offset > 0 {
        let mut f = sftp
            .open_mode(Path::new(&part), OpenFlags::WRITE, 0o644, OpenType::File)
            .context("Không mở được file .part trên server để resume")?;
        f.seek(SeekFrom::Start(offset))?;
        src.seek(SeekFrom::Start(offset))?;
        f
    } else {
        sftp.create(Path::new(&part))
            .with_context(|| format!("Không tạo được {part} trên server"))?
    };

    pump(&mut src, &mut dst, offset, total, cancel, on_progress)?;
    dst.flush()?;
    drop(dst);

    let got = sftp.stat(Path::new(&part))?.size.unwrap_or(0);
    if got != total {
        bail!("Kích thước trên server ({got}) khác nguồn ({total}), sẽ thử lại");
    }
    if sftp.stat(Path::new(remote)).is_ok() {
        sftp.unlink(Path::new(remote))?;
    }
    sftp.rename(Path::new(&part), Path::new(remote), None)
        .context("Không đổi tên .part thành file chính")?;
    if let Some(m) = mtime {
        let _ = sftp.setstat(
            Path::new(remote),
            FileStat { size: None, uid: None, gid: None, perm: None, atime: Some(m), mtime: Some(m) },
        );
    }
    clear_sig(&key);
    Ok(())
}

/// Download `remote` -> `local`, resume qua `local.part`.
pub fn download(
    conn: &Connection,
    remote: &str,
    local: &Path,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let sftp = &conn.sftp;
    let st = sftp.stat(Path::new(remote)).with_context(|| format!("Không đọc được {remote} trên server"))?;
    let total = st.size.unwrap_or(0);
    if let Some(parent) = local.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let mut part_os: OsString = local.as_os_str().to_owned();
    part_os.push(".part");
    let part = PathBuf::from(part_os);
    let key = format!("down|{}|{}", remote, local.display());
    let sig = format!("{total}:{}", st.mtime.unwrap_or(0));

    let mut offset = fs::metadata(&part).map(|m| m.len()).unwrap_or(0);
    if offset > total || (offset > 0 && !sig_matches(&key, &sig)) {
        offset = 0;
    }
    save_sig(&key, &sig);

    let mut src = sftp.open(Path::new(remote))?;
    let mut dst = if offset > 0 {
        src.seek(SeekFrom::Start(offset))?;
        OpenOptions::new().append(true).open(&part)?
    } else {
        File::create(&part)?
    };

    pump(&mut src, &mut dst, offset, total, cancel, on_progress)?;
    dst.flush()?;
    drop(dst);

    let got = fs::metadata(&part)?.len();
    if got != total {
        bail!("Kích thước tải về ({got}) khác trên server ({total}), sẽ thử lại");
    }
    if local.exists() {
        fs::remove_file(local)?;
    }
    fs::rename(&part, local)?;
    if let Some(m) = st.mtime {
        if let Ok(f) = OpenOptions::new().write(true).open(local) {
            let _ = f.set_modified(UNIX_EPOCH + Duration::from_secs(m));
        }
    }
    clear_sig(&key);
    Ok(())
}
