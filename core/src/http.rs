//! Tải file qua HTTP/HTTPS (nhiều link): tự đặt tên file, resume (Range + If-Range),
//! chia đoạn song song cho file lớn, tự thử lại khi lỗi mạng, áp dụng quy tắc trùng tên.

use crate::config::ConflictAction;
use crate::filter::unique_name;
use crate::segmented::{load_progress, orchestrate, save_progress, split};
use crate::transfer::{self, Cancelled};
use anyhow::{anyhow, bail, Context, Result};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("HTTP {0}")]
    Status(u16),
    #[error("Lỗi mạng: {0}")]
    Net(String),
    #[error("Server không hỗ trợ tải từng đoạn hoặc file đã thay đổi")]
    Changed,
}

#[derive(Clone, Debug)]
pub struct HttpOpts {
    /// Số luồng (đoạn) cho mỗi file lớn
    pub threads: usize,
    /// Chỉ chia đoạn khi file từ ngưỡng này (byte)
    pub segment_min: u64,
    pub max_retries: u32,
    /// Hành động khi file đích đã tồn tại ("Hỏi" được coi như "Giữ cả hai")
    pub on_conflict: ConflictAction,
}

impl Default for HttpOpts {
    fn default() -> Self {
        HttpOpts { threads: 4, segment_min: 32 * 1024 * 1024, max_retries: 3, on_conflict: ConflictAction::Rename }
    }
}

#[derive(Debug)]
pub enum Outcome {
    Done(PathBuf),
    Skipped(PathBuf),
}

#[derive(Clone, Debug)]
pub struct Probe {
    pub final_url: String,
    pub size: Option<u64>,
    pub accept_ranges: bool,
    pub filename: String,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub mtime: Option<u64>,
}

struct Validator {
    etag: Option<String>,
    last_modified: Option<String>,
}

impl Validator {
    fn if_range(&self) -> Option<String> {
        self.etag.as_ref().filter(|e| !e.starts_with("W/")).cloned().or_else(|| self.last_modified.clone())
    }
    fn sig(&self, size: Option<u64>) -> String {
        format!(
            "{}|{}|{}",
            size.map(|s| s.to_string()).unwrap_or_default(),
            self.etag.clone().unwrap_or_default(),
            self.last_modified.clone().unwrap_or_default()
        )
    }
    fn usable(&self) -> bool {
        self.etag.is_some() || self.last_modified.is_some()
    }
}

// ---------- tiện ích ----------

pub fn is_http_url(s: &str) -> bool {
    let l = s.trim().to_ascii_lowercase();
    (l.starts_with("http://") || l.starts_with("https://")) && l.len() > 8
}

/// Tách danh sách link (mỗi dòng một link, bỏ dòng trống/`#`), loại trùng, giữ thứ tự.
/// Trả về (link hợp lệ, các dòng không hợp lệ).
pub fn parse_links(text: &str) -> (Vec<String>, Vec<String>) {
    let mut ok: Vec<String> = Vec::new();
    let mut bad = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        for t in line.split_whitespace() {
            if is_http_url(t) {
                if !ok.iter().any(|x| x == t) {
                    ok.push(t.to_string());
                }
            } else {
                bad.push(t.to_string());
            }
        }
    }
    (ok, bad)
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

/// Làm sạch tên file cho Windows/Linux.
pub fn sanitize_filename(name: &str) -> String {
    let mut s: String = name
        .chars()
        .map(|c| if c.is_control() || "<>:\"/\\|?*".contains(c) { '_' } else { c })
        .collect();
    s = s.trim().trim_end_matches(|c| c == '.' || c == ' ').to_string();
    let stem = s.split('.').next().unwrap_or("").to_ascii_uppercase();
    let reserved = ["CON", "PRN", "AUX", "NUL"].contains(&stem.as_str())
        || (stem.len() == 4 && (stem.starts_with("COM") || stem.starts_with("LPT")) && stem.as_bytes()[3].is_ascii_digit());
    if reserved {
        s = format!("_{s}");
    }
    if s.chars().count() > 180 {
        let ext: String = s.rsplit_once('.').map(|(_, e)| format!(".{}", e.chars().take(12).collect::<String>())).unwrap_or_default();
        let keep: String = s.chars().take(160).collect();
        s = format!("{keep}{ext}");
    }
    if s.is_empty() || s == "." || s == ".." {
        "download".into()
    } else {
        s
    }
}

fn name_from_disposition(cd: &str) -> Option<String> {
    let lower = cd.to_ascii_lowercase();
    if let Some(i) = lower.find("filename*=") {
        let v = cd[i + 10..].split(';').next()?.trim().trim_matches('"');
        let enc = v.splitn(3, '\'').nth(2).unwrap_or(v);
        let n = pct_decode(enc);
        if !n.is_empty() {
            return Some(n);
        }
    }
    let i = lower.find("filename=")?;
    let rest = cd[i + 9..].trim_start();
    let n = if let Some(r) = rest.strip_prefix('"') { r.split('"').next()?.to_string() } else { rest.split(';').next()?.trim().to_string() };
    (!n.is_empty()).then_some(n)
}

fn name_from_url(url: &str) -> String {
    let after = url.split_once("://").map(|x| x.1).unwrap_or(url);
    let (host, path) = after.split_once('/').unwrap_or((after, ""));
    let path = path.split(|c| c == '?' || c == '#').next().unwrap_or("");
    let last = path.rsplit('/').next().unwrap_or("");
    let n = pct_decode(last);
    if n.is_empty() {
        let h = host.rsplit('@').next().unwrap_or(host).replace(':', "_");
        if path.is_empty() || path.ends_with('/') { format!("{h}.html") } else { "download".into() }
    } else {
        n
    }
}

fn http_date(s: &str) -> Option<u64> {
    chrono::DateTime::parse_from_rfc2822(s.trim()).ok().map(|d| d.timestamp().max(0) as u64)
}

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(15))
        .timeout_read(Duration::from_secs(30))
        .timeout_write(Duration::from_secs(30))
        .redirects(8)
        .user_agent(concat!("sftp-suite/", env!("CARGO_PKG_VERSION")))
        .build()
}

fn call(req: ureq::Request) -> Result<ureq::Response> {
    match req.call() {
        Ok(r) => Ok(r),
        Err(ureq::Error::Status(c, _)) => Err(HttpError::Status(c).into()),
        Err(ureq::Error::Transport(t)) => {
            use ureq::ErrorKind::*;
            match t.kind() {
                InvalidUrl | UnknownScheme | InvalidProxyUrl | InsecureRequestHttpsOnly => bail!("{t}"),
                _ => Err(HttpError::Net(t.to_string()).into()),
            }
        }
    }
}

pub fn is_retryable(e: &anyhow::Error) -> bool {
    if e.downcast_ref::<Cancelled>().is_some() {
        return false;
    }
    if let Some(h) = e.downcast_ref::<HttpError>() {
        return match h {
            HttpError::Net(_) => true,
            HttpError::Status(c) => matches!(c, 408 | 425 | 429 | 500 | 502 | 503 | 504),
            HttpError::Changed => false,
        };
    }
    for c in e.chain() {
        if let Some(io) = c.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind::*;
            return matches!(io.kind(), ConnectionReset | ConnectionAborted | BrokenPipe | TimedOut | UnexpectedEof | WouldBlock | Interrupted);
        }
    }
    false
}

// ---------- dò thông tin ----------

pub fn probe(agent: &ureq::Agent, url: &str) -> Result<Probe> {
    let resp = match call(agent.head(url)) {
        Ok(r) => r,
        Err(e) => match e.downcast_ref::<HttpError>() {
            // nhiều server không hỗ trợ HEAD: thử GET xin 1 byte
            Some(HttpError::Status(c)) if *c != 404 && *c != 410 => call(agent.get(url).set("Range", "bytes=0-0"))?,
            _ => return Err(e),
        },
    };
    let status = resp.status();
    let hdr = |n: &str| resp.header(n).map(|s| s.to_string());
    let size = if status == 206 {
        hdr("content-range").and_then(|r| r.rsplit('/').next().and_then(|t| t.trim().parse::<u64>().ok()))
    } else {
        hdr("content-length").and_then(|v| v.trim().parse::<u64>().ok())
    };
    let accept_ranges = status == 206 || hdr("accept-ranges").map(|v| v.to_ascii_lowercase().contains("bytes")).unwrap_or(false);
    let final_url = resp.get_url().to_string();
    let filename = sanitize_filename(
        &hdr("content-disposition").and_then(|cd| name_from_disposition(&cd)).unwrap_or_else(|| name_from_url(&final_url)),
    );
    let last_modified = hdr("last-modified");
    let p = Probe {
        mtime: last_modified.as_deref().and_then(http_date),
        final_url,
        size,
        accept_ranges,
        filename,
        etag: hdr("etag"),
        last_modified,
    };
    Ok(p)
}

fn request(agent: &ureq::Agent, url: &str, range: Option<(u64, Option<u64>)>, v: &Validator) -> Result<ureq::Response> {
    let mut req = agent.get(url);
    if let Some((a, b)) = range {
        req = req.set("Range", &match b {
            Some(b) => format!("bytes={a}-{b}"),
            None => format!("bytes={a}-"),
        });
        if let Some(ir) = v.if_range() {
            req = req.set("If-Range", &ir);
        }
    }
    call(req)
}

fn stopped(cancel: &AtomicBool, abort: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed) || abort.load(Ordering::Relaxed)
}

fn backoff(attempt: u32, cancel: &AtomicBool, abort: &AtomicBool) -> Result<()> {
    let wait_ms = 1500u64 << (attempt - 1).min(3);
    let mut waited = 0;
    while waited < wait_ms {
        if stopped(cancel, abort) {
            return Err(Cancelled.into());
        }
        std::thread::sleep(Duration::from_millis(100));
        waited += 100;
    }
    Ok(())
}

// ---------- một luồng ----------

#[allow(clippy::too_many_arguments)]
fn single_once(
    agent: &ureq::Agent,
    url: &str,
    part: &Path,
    probe: &Probe,
    v: &Validator,
    can_resume: bool,
    key: &str,
    sig: &str,
    cancel: &AtomicBool,
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<()> {
    let total = probe.size;
    let mut offset = if can_resume && transfer::meta_read(key).as_deref() == Some(sig) {
        fs::metadata(part).map(|m| m.len()).unwrap_or(0)
    } else {
        0
    };
    if let Some(t) = total {
        if offset > t {
            offset = 0;
        }
        if offset == t && t > 0 {
            return Ok(());
        }
    }
    let resp = if offset > 0 {
        match request(agent, url, Some((offset, None)), v) {
            Err(e) if matches!(e.downcast_ref::<HttpError>(), Some(HttpError::Status(416))) => {
                offset = 0;
                request(agent, url, None, v)?
            }
            other => other?,
        }
    } else {
        request(agent, url, None, v)?
    };
    if offset > 0 && resp.status() != 206 {
        offset = 0; // server bỏ qua Range / file đã đổi: tải lại từ đầu
    }
    transfer::meta_write(key, sig);
    let mut dst = if offset > 0 { OpenOptions::new().append(true).open(part)? } else { File::create(part)? };
    let mut reader = resp.into_reader();
    let mut buf = vec![0u8; 64 * 1024];
    let mut done = offset;
    let mut last = Instant::now();
    on_progress(done, total.unwrap_or(0));
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err(Cancelled.into());
        }
        let n = reader.read(&mut buf).map_err(anyhow::Error::new)?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])?;
        done += n as u64;
        if last.elapsed() >= Duration::from_millis(100) {
            on_progress(done, total.unwrap_or(0));
            last = Instant::now();
        }
    }
    dst.flush()?;
    on_progress(done, total.unwrap_or(0));
    if let Some(t) = total {
        if done != t {
            return Err(HttpError::Net(format!("kết nối đóng sớm ({done}/{t} byte)")).into());
        }
    }
    Ok(())
}

// ---------- chia đoạn ----------

#[allow(clippy::too_many_arguments)]
fn segment_once(
    agent: &ureq::Agent,
    url: &str,
    part: &Path,
    v: &Validator,
    start: u64,
    len: u64,
    done: &AtomicU64,
    cancel: &AtomicBool,
    abort: &AtomicBool,
) -> Result<()> {
    let pos = start + done.load(Ordering::Relaxed);
    let resp = request(agent, url, Some((pos, Some(start + len - 1))), v)?;
    if resp.status() != 206 {
        return Err(HttpError::Changed.into());
    }
    let mut reader = resp.into_reader();
    let mut dst = OpenOptions::new().write(true).open(part)?;
    dst.seek(SeekFrom::Start(pos))?;
    let mut buf = vec![0u8; 64 * 1024];
    while done.load(Ordering::Relaxed) < len {
        if stopped(cancel, abort) {
            return Err(Cancelled.into());
        }
        let want = ((len - done.load(Ordering::Relaxed)) as usize).min(buf.len());
        let n = reader.read(&mut buf[..want]).map_err(anyhow::Error::new)?;
        if n == 0 {
            return Err(HttpError::Net("kết nối đóng sớm".into()).into());
        }
        dst.write_all(&buf[..n])?;
        done.fetch_add(n as u64, Ordering::Relaxed);
    }
    dst.flush()?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn segment(
    agent: &ureq::Agent,
    url: &str,
    part: &Path,
    v: &Validator,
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
        match segment_once(agent, url, part, v, start, len, done, cancel, abort) {
            Ok(()) => return Ok(()),
            Err(e) => {
                if attempt >= max_retries || !is_retryable(&e) {
                    return Err(e);
                }
                attempt += 1;
                backoff(attempt, cancel, abort)?;
            }
        }
    }
}

// ---------- điểm vào ----------

/// Tải một URL vào thư mục `dest_dir`.
/// `on_name` được gọi một lần khi đã biết tên file; `on_progress(done, total)` với total = 0 nếu không rõ.
pub fn download(
    url: &str,
    dest_dir: &Path,
    opts: &HttpOpts,
    cancel: &AtomicBool,
    on_name: &mut dyn FnMut(&str),
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<Outcome> {
    download_named(url, dest_dir, None, opts, cancel, on_name, on_progress)
}

/// Download with an optional explicit destination filename.
pub fn download_named(
    url: &str, dest_dir: &Path, filename: Option<&str>, opts: &HttpOpts,
    cancel: &AtomicBool, on_name: &mut dyn FnMut(&str),
    on_progress: &mut dyn FnMut(u64, u64),
) -> Result<Outcome> {
    if let Some(n) = filename {
        if n.is_empty() || n == "." || n == ".." || n.contains('/') || n.contains('\\') || n.contains(':') {
            bail!("Invalid destination filename");
        }
    }
    let exact = crate::localfs::exact_path(dest_dir)?;
    let dest_dir = exact.as_path();
    if !is_http_url(url) {
        bail!("Không phải link http/https: {url}");
    }
    let agent = agent();
    // dò thông tin (có thử lại khi lỗi mạng)
    let mut attempt = 0;
    let probe = loop {
        match probe(&agent, url.trim()) {
            Ok(p) => break p,
            Err(e) => {
                if attempt >= opts.max_retries || !is_retryable(&e) {
                    return Err(e.context(format!("Không truy cập được {url}")));
                }
                attempt += 1;
                backoff(attempt, cancel, &AtomicBool::new(false))?;
            }
        }
    };
    fs::create_dir_all(dest_dir).with_context(|| format!("Không tạo được thư mục {}", dest_dir.display()))?;

    // trùng tên
    let mut name = filename.map(str::to_owned).unwrap_or_else(|| probe.filename.clone());
    let existing = dest_dir.join(&name);
    if existing.exists() {
        let md = fs::metadata(&existing)?;
        let lmtime = md.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs()).unwrap_or(0);
        let proceed = match opts.on_conflict {
            ConflictAction::Overwrite => true,
            ConflictAction::Skip => false,
            ConflictAction::OverwriteIfNewer => probe.mtime.map(|m| m > lmtime + 2).unwrap_or(false),
            ConflictAction::OverwriteIfDifferent => {
                probe.size.map(|s| s != md.len()).unwrap_or(true) || probe.mtime.map(|m| m.abs_diff(lmtime) > 2).unwrap_or(false)
            }
            ConflictAction::Rename | ConflictAction::Ask => {
                name = unique_name(&name, &|n| dest_dir.join(n).exists());
                true
            }
        };
        if !proceed {
            on_name(&name);
            return Ok(Outcome::Skipped(existing));
        }
    }
    on_name(&name);
    let final_path = dest_dir.join(&name);
    let mut part_os = final_path.as_os_str().to_owned();
    part_os.push(".part");
    let part = PathBuf::from(part_os);

    let v = Validator { etag: probe.etag.clone(), last_modified: probe.last_modified.clone() };
    let can_resume = probe.accept_ranges && v.usable();
    let size = probe.size;
    let no_abort = AtomicBool::new(false);

    let mut result: Option<Result<()>> = None;
    // chia đoạn
    if let (Some(sz), true) = (size, can_resume) {
        if opts.threads > 1 && sz >= opts.segment_min {
            let ranges = split(sz, opts.threads);
            if ranges.len() > 1 {
                let k = ranges.len();
                let key = format!("httpseg|{}|{}", probe.final_url, part.display());
                let sig = format!("{}|{k}", v.sig(size));
                let prev = load_progress(&key, &sig, k).filter(|_| fs::metadata(&part).map(|m| m.len() == sz).unwrap_or(false));
                let dones: Vec<AtomicU64> = match prev {
                    Some(p) => p.iter().zip(&ranges).map(|(x, (_, l))| AtomicU64::new((*x).min(*l))).collect(),
                    None => {
                        let f = File::create(&part)?;
                        f.set_len(sz)?;
                        ranges.iter().map(|_| AtomicU64::new(0)).collect()
                    }
                };
                save_progress(&key, &sig, &dones);
                let r = orchestrate(&ranges, &dones, &key, &sig, sz, cancel, on_progress, &|start, len, done, abort| {
                    segment(&agent, &probe.final_url, &part, &v, start, len, done, opts.max_retries, cancel, abort)
                })
                .and_then(|()| {
                    let got: u64 = dones.iter().map(|d| d.load(Ordering::Relaxed)).sum();
                    if got == sz { Ok(()) } else { bail!("Tải về chưa đủ ({got}/{sz} byte)") }
                });
                match r {
                    Err(e) if matches!(e.downcast_ref::<HttpError>(), Some(HttpError::Changed)) => {
                        transfer::meta_clear(&key); // server không hỗ trợ Range thật sự: dùng một luồng
                    }
                    other => {
                        if other.is_ok() {
                            transfer::meta_clear(&key);
                        }
                        result = Some(other);
                    }
                }
            }
        }
    }

    let result = match result {
        Some(r) => r,
        None => {
            let key = format!("http|{}|{}", probe.final_url, part.display());
            let sig = v.sig(size);
            let mut attempt = 0u32;
            loop {
                match single_once(&agent, &probe.final_url, &part, &probe, &v, can_resume, &key, &sig, cancel, on_progress) {
                    Ok(()) => {
                        transfer::meta_clear(&key);
                        break Ok(());
                    }
                    Err(e) => {
                        if attempt >= opts.max_retries || !is_retryable(&e) {
                            break Err(e);
                        }
                        attempt += 1;
                        if let Err(c) = backoff(attempt, cancel, &no_abort) {
                            break Err(c);
                        }
                    }
                }
            }
        }
    };
    result?;

    if let Some(sz) = size {
        let got = fs::metadata(&part)?.len();
        if got != sz {
            return Err(anyhow!("Kích thước tải về ({got}) khác server ({sz})"));
        }
    }
    if final_path.exists() {
        fs::remove_file(&final_path)?;
    }
    fs::rename(&part, &final_path)?;
    if let Some(m) = probe.mtime {
        if let Ok(f) = OpenOptions::new().write(true).open(&final_path) {
            let _ = f.set_modified(UNIX_EPOCH + Duration::from_secs(m));
        }
    }
    Ok(Outcome::Done(final_path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn links() {
        let (ok, bad) = parse_links("https://a.com/x.zip\n\n# c\nhttp://b.org/y  ftp://z/w\nhttps://a.com/x.zip\nabc");
        assert_eq!(ok, vec!["https://a.com/x.zip", "http://b.org/y"]);
        assert_eq!(bad, vec!["ftp://z/w", "abc"]);
    }

    #[test]
    fn names() {
        assert_eq!(name_from_url("https://h.com/a/b%20c.zip?x=1#f"), "b c.zip");
        assert_eq!(name_from_url("https://h.com/"), "h.com.html");
        assert_eq!(name_from_disposition("attachment; filename=\"a b.txt\""), Some("a b.txt".into()));
        assert_eq!(name_from_disposition("attachment; filename=x.bin; size=3"), Some("x.bin".into()));
        assert_eq!(name_from_disposition("attachment; filename*=UTF-8''%E2%82%AC%20r.txt"), Some("€ r.txt".into()));
        assert_eq!(sanitize_filename("a/b:c?.txt"), "a_b_c_.txt");
        assert_eq!(sanitize_filename("CON.txt"), "_CON.txt");
        assert_eq!(sanitize_filename("  .. "), "download");
        assert_eq!(http_date("Sun, 06 Nov 1994 08:49:37 GMT"), Some(784111777));
    }
}
