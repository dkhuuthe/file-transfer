//! Truyền MỘT file lớn bằng nhiều luồng: file được chia thành các đoạn, mỗi đoạn có kết nối SFTP riêng.
//! Tiến độ từng đoạn được lưu định kỳ (sidecar) nên hủy/mất mạng/đóng app vẫn resume được từng đoạn.

use crate::client::{is_cancelled, is_retryable};
use crate::session::{self, ConnectParams};
use crate::transfer::{self, Cancelled};
use anyhow::{anyhow, bail, Context, Result};
use ssh2::{FileStat, OpenFlags, OpenType};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

/// Mỗi đoạn tối thiểu 4 MB (file nhỏ hơn thì dùng ít luồng hơn).
const MIN_SEG: u64 = 4 * 1024 * 1024;
const CHUNK: usize = 128 * 1024;
/// Khi resume, lùi lại một đoạn an toàn (dữ liệu "đã ghi" có thể chưa tới server khi mạng đứt).
const MARGIN_UP: u64 = 4 * 1024 * 1024;
const MARGIN_DOWN: u64 = 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Down,
    Up,
}

pub(crate) fn split(total: u64, threads: usize) -> Vec<(u64, u64)> {
    let k = threads.min((total / MIN_SEG).max(1) as usize).max(1);
    let base = total / k as u64;
    (0..k)
        .map(|i| {
            let start = base * i as u64;
            let len = if i == k - 1 { total - start } else { base };
            (start, len)
        })
        .collect()
}

pub(crate) fn load_progress(key: &str, sig: &str, k: usize) -> Option<Vec<u64>> {
    let s = transfer::meta_read(key)?;
    let mut lines = s.lines();
    if lines.next()? != sig {
        return None;
    }
    let v: Vec<u64> = lines.next()?.split(',').filter_map(|x| x.parse().ok()).collect();
    (v.len() == k).then_some(v)
}

pub(crate) fn save_progress(key: &str, sig: &str, dones: &[AtomicU64]) {
    let v: Vec<String> = dones.iter().map(|d| d.load(Ordering::Relaxed).to_string()).collect();
    transfer::meta_write(key, &format!("{sig}\n{}", v.join(",")));
}

fn stopped(cancel: &AtomicBool, abort: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed) || abort.load(Ordering::Relaxed)
}

#[allow(clippy::too_many_arguments)]
fn segment_once(
    kind: Kind,
    params: &ConnectParams,
    remote: &str,
    local: &Path,
    start: u64,
    len: u64,
    done: &AtomicU64,
    cancel: &AtomicBool,
    abort: &AtomicBool,
) -> Result<()> {
    let conn = session::connect(params)?;
    let pos0 = start + done.load(Ordering::Relaxed);
    let mut buf = vec![0u8; CHUNK];
    match kind {
        Kind::Down => {
            let mut src = conn.sftp.open(Path::new(remote))?;
            src.seek(SeekFrom::Start(pos0))?;
            let mut dst = OpenOptions::new().write(true).open(local)?;
            dst.seek(SeekFrom::Start(pos0))?;
            while done.load(Ordering::Relaxed) < len {
                if stopped(cancel, abort) {
                    return Err(Cancelled.into());
                }
                let want = ((len - done.load(Ordering::Relaxed)) as usize).min(CHUNK);
                let n = src.read(&mut buf[..want])?;
                if n == 0 {
                    bail!("Server đóng luồng sớm");
                }
                dst.write_all(&buf[..n])?;
                done.fetch_add(n as u64, Ordering::Relaxed);
            }
            dst.flush()?;
        }
        Kind::Up => {
            let mut src = File::open(local)?;
            src.seek(SeekFrom::Start(pos0))?;
            let mut dst = conn.sftp.open_mode(Path::new(remote), OpenFlags::WRITE, 0o644, OpenType::File)?;
            dst.seek(SeekFrom::Start(pos0))?;
            while done.load(Ordering::Relaxed) < len {
                if stopped(cancel, abort) {
                    return Err(Cancelled.into());
                }
                let want = ((len - done.load(Ordering::Relaxed)) as usize).min(CHUNK);
                let n = src.read(&mut buf[..want])?;
                if n == 0 {
                    bail!("File nguồn ngắn hơn dự kiến (đã bị sửa?)");
                }
                dst.write_all(&buf[..n])?;
                done.fetch_add(n as u64, Ordering::Relaxed);
            }
            dst.flush()?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn segment(
    kind: Kind,
    params: &ConnectParams,
    remote: &str,
    local: &Path,
    start: u64,
    len: u64,
    done: &AtomicU64,
    max_retries: u32,
    cancel: &AtomicBool,
    abort: &AtomicBool,
) -> Result<()> {
    let mut attempt = 0u32;
    loop {
        if done.load(Ordering::Relaxed) >= len {
            return Ok(());
        }
        match segment_once(kind, params, remote, local, start, len, done, cancel, abort) {
            Ok(()) => return Ok(()),
            Err(e) => {
                if is_cancelled(&e) || attempt >= max_retries || !is_retryable(&e) {
                    return Err(e);
                }
                attempt += 1;
                if kind == Kind::Up {
                    // dữ liệu gửi dở có thể chưa tới server: lùi lại và ghi đè (idempotent)
                    let d = done.load(Ordering::Relaxed);
                    done.store(d.saturating_sub(MARGIN_UP), Ordering::Relaxed);
                }
                let wait_ms = 2000u64 << (attempt - 1).min(3);
                let mut waited = 0;
                while waited < wait_ms {
                    if stopped(cancel, abort) {
                        return Err(Cancelled.into());
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    waited += 100;
                }
            }
        }
    }
}

/// Điều phối nhiều đoạn chạy song song (dùng chung cho SFTP và HTTP): theo dõi tiến độ,
/// lưu sidecar mỗi giây, dừng cả nhóm khi một đoạn lỗi nặng.
#[allow(clippy::too_many_arguments)]
pub(crate) fn orchestrate(
    ranges: &[(u64, u64)],
    dones: &[AtomicU64],
    key: &str,
    sig: &str,
    total: u64,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
    seg: &(dyn Fn(u64, u64, &AtomicU64, &AtomicBool) -> Result<()> + Sync),
) -> Result<()> {
    let abort = AtomicBool::new(false);
    let results: Vec<Result<()>> = std::thread::scope(|sc| {
        let handles: Vec<_> = ranges
            .iter()
            .enumerate()
            .map(|(i, &(start, len))| {
                let abort = &abort;
                let done = &dones[i];
                sc.spawn(move || {
                    let r = seg(start, len, done, abort);
                    if r.is_err() {
                        abort.store(true, Ordering::Relaxed);
                    }
                    r
                })
            })
            .collect();
        let mut last_save = Instant::now();
        loop {
            let all_done = handles.iter().all(|h| h.is_finished());
            let d: u64 = dones.iter().map(|x| x.load(Ordering::Relaxed)).sum();
            on_progress(d.min(total), total);
            if last_save.elapsed() >= Duration::from_secs(1) {
                save_progress(key, sig, dones);
                last_save = Instant::now();
            }
            if all_done {
                break;
            }
            std::thread::sleep(Duration::from_millis(150));
        }
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|_| Err(anyhow!("Luồng truyền bị lỗi nghiêm trọng"))))
            .collect()
    });
    save_progress(key, sig, dones);

    let mut first_err = None;
    let mut cancelled = false;
    for r in results {
        if let Err(e) = r {
            if is_cancelled(&e) {
                cancelled = true;
            } else if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    if cancelled || cancel.load(Ordering::Relaxed) {
        return Err(Cancelled.into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_segments(
    kind: Kind,
    params: &ConnectParams,
    remote: &str,
    local: &Path,
    ranges: &[(u64, u64)],
    dones: &[AtomicU64],
    key: &str,
    sig: &str,
    total: u64,
    max_retries: u32,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    orchestrate(ranges, dones, key, sig, total, cancel, on_progress, &|start, len, done, abort| {
        segment(kind, params, remote, local, start, len, done, max_retries, cancel, abort)
    })
}

#[allow(clippy::too_many_arguments)]
pub fn download(
    params: &ConnectParams,
    remote: &str,
    local: &Path,
    size: u64,
    mtime: Option<u64>,
    threads: usize,
    max_retries: u32,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let ranges = split(size, threads);
    let k = ranges.len();
    if let Some(parent) = local.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let mut part_os: OsString = local.as_os_str().to_owned();
    part_os.push(".part");
    let part = PathBuf::from(part_os);
    let key = format!("segdown|{remote}|{}", local.display());
    let sig = format!("{size}:{}:{k}", mtime.unwrap_or(0));

    let prev = load_progress(&key, &sig, k).filter(|_| fs::metadata(&part).map(|m| m.len() == size).unwrap_or(false));
    let dones: Vec<AtomicU64> = match prev {
        Some(v) => v
            .iter()
            .zip(&ranges)
            .map(|(p, (_, len))| AtomicU64::new(p.saturating_sub(MARGIN_DOWN).min(*len)))
            .collect(),
        None => {
            let f = File::create(&part).with_context(|| format!("Không tạo được {}", part.display()))?;
            f.set_len(size)?;
            ranges.iter().map(|_| AtomicU64::new(0)).collect()
        }
    };
    save_progress(&key, &sig, &dones);

    run_segments(Kind::Down, params, remote, &part, &ranges, &dones, &key, &sig, size, max_retries, cancel, on_progress)?;

    let got: u64 = dones.iter().map(|d| d.load(Ordering::Relaxed)).sum();
    if got != size || fs::metadata(&part)?.len() != size {
        bail!("Tải về chưa đủ ({got}/{size} byte)");
    }
    if local.exists() {
        fs::remove_file(local)?;
    }
    fs::rename(&part, local)?;
    if let Some(m) = mtime {
        if let Ok(f) = OpenOptions::new().write(true).open(local) {
            let _ = f.set_modified(UNIX_EPOCH + Duration::from_secs(m));
        }
    }
    transfer::meta_clear(&key);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn upload(
    params: &ConnectParams,
    local: &Path,
    remote: &str,
    size: u64,
    mtime: Option<u64>,
    threads: usize,
    max_retries: u32,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let ranges = split(size, threads);
    let k = ranges.len();
    let part = format!("{remote}.part");
    let key = format!("segup|{}|{remote}", local.display());
    let sig = format!("{size}:{}:{k}", mtime.unwrap_or(0));

    let setup = session::connect(params)?;
    let prev = load_progress(&key, &sig, k).filter(|_| setup.sftp.stat(Path::new(&part)).is_ok());
    let dones: Vec<AtomicU64> = match prev {
        Some(v) => v
            .iter()
            .zip(&ranges)
            .map(|(p, (_, len))| AtomicU64::new(p.saturating_sub(MARGIN_UP).min(*len)))
            .collect(),
        None => {
            setup.sftp.create(Path::new(&part)).with_context(|| format!("Không tạo được {part} trên server"))?;
            ranges.iter().map(|_| AtomicU64::new(0)).collect()
        }
    };
    drop(setup);
    save_progress(&key, &sig, &dones);

    run_segments(Kind::Up, params, &part, local, &ranges, &dones, &key, &sig, size, max_retries, cancel, on_progress)?;

    // kết nối mới để hoàn tất (kết nối cũ có thể đã bị server đóng vì rảnh)
    let fin = session::connect(params)?;
    let got = fin.sftp.stat(Path::new(&part))?.size.unwrap_or(0);
    if got != size {
        bail!("Kích thước trên server ({got}) khác nguồn ({size}), sẽ thử lại");
    }
    if fin.sftp.stat(Path::new(remote)).is_ok() {
        fin.sftp.unlink(Path::new(remote))?;
    }
    fin.sftp.rename(Path::new(&part), Path::new(remote), None).context("Không đổi tên .part thành file chính")?;
    if let Some(m) = mtime {
        let _ = fin.sftp.setstat(
            Path::new(remote),
            FileStat { size: None, uid: None, gid: None, perm: None, atime: Some(m), mtime: Some(m) },
        );
    }
    transfer::meta_clear(&key);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits() {
        assert_eq!(split(1, 4), vec![(0, 1)]);
        assert_eq!(split(12 * 1024 * 1024, 4).len(), 3);
        let r = split(100 * 1024 * 1024 + 7, 4);
        assert_eq!(r.len(), 4);
        assert_eq!(r.iter().map(|x| x.1).sum::<u64>(), 100 * 1024 * 1024 + 7);
        assert_eq!(r[1].0, r[0].1);
    }
}
