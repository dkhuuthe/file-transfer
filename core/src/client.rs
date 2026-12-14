//! Client SFTP mức cao: tự kết nối lại, retry có backoff (kết hợp resume) khi mạng chập chờn.

use crate::session::{self, ConnectError, ConnectParams, Connection};
use crate::transfer::{self, Cancelled};
use anyhow::{Context, Result};
use ssh2::ErrorCode;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct RemoteEntry {
    pub name: String,
    pub is_dir: bool,
    pub is_symlink: bool,
    pub size: u64,
    pub mtime: u64,
}

/// Cấu hình tăng tốc truyền.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransferOpts {
    /// Số file truyền song song (mỗi luồng một kết nối)
    pub parallel_files: usize,
    /// Số luồng cho MỖI file lớn (chia file thành các đoạn)
    pub threads_per_file: usize,
    /// Chỉ chia luồng cho file có kích thước từ ngưỡng này (byte)
    pub segment_min: u64,
}

impl TransferOpts {
    pub fn chunk_count(&self, size: u64) -> usize {
        if self.threads_per_file > 1 && size >= self.segment_min { crate::segmented::split(size, self.threads_per_file).len() } else { 1 }
    }
}

impl Default for TransferOpts {
    fn default() -> Self {
        TransferOpts { parallel_files: 2, threads_per_file: 4, segment_min: 32 * 1024 * 1024 }
    }
}

pub struct Client {
    params: ConnectParams,
    conn: Option<Connection>,
    pub max_retries: u32,
    threads: usize,
    segment_min: u64,
}

fn session_code_retryable(c: i32) -> bool {
    // Mọi lỗi mức session đều đáng thử lại, trừ lỗi xác thực / host key / key exchange / file khóa
    // (-5,-8 kex; -10,-11 hostkey; -15..-19 xác thực; -35 known_hosts)
    !matches!(c, -5 | -8 | -10 | -11 | -15 | -16 | -17 | -18 | -19 | -35)
}

pub fn is_retryable(e: &anyhow::Error) -> bool {
    if e.downcast_ref::<ConnectError>().is_some() || e.downcast_ref::<Cancelled>().is_some() {
        return false;
    }
    for c in e.chain() {
        if let Some(se) = c.downcast_ref::<ssh2::Error>() {
            if let ErrorCode::Session(code) = se.code() {
                if session_code_retryable(code) {
                    return true;
                }
            }
        }
        if let Some(io) = c.downcast_ref::<std::io::Error>() {
            if let Some(se) = io.get_ref().and_then(|i| i.downcast_ref::<ssh2::Error>()) {
                if let ErrorCode::Session(code) = se.code() {
                    if session_code_retryable(code) {
                        return true;
                    }
                }
            }
            if matches!(
                io.kind(),
                ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::NotConnected
                    | ErrorKind::WouldBlock
                    | ErrorKind::Other // ssh2 bọc lỗi kênh/mạng thành io::Error::Other
            ) {
                return true;
            }
        }
    }
    false
}

pub fn is_cancelled(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Cancelled>().is_some()
}

pub fn rjoin(base: &str, name: &str) -> String {
    if base.ends_with('/') {
        format!("{base}{name}")
    } else {
        format!("{base}/{name}")
    }
}

impl Client {
    pub fn new(params: ConnectParams) -> Self {
        let o = TransferOpts::default();
        Client { params, conn: None, max_retries: 3, threads: 1, segment_min: o.segment_min }
    }

    /// Áp dụng số luồng cho mỗi file lớn và ngưỡng chia đoạn.
    pub fn set_opts(&mut self, o: &TransferOpts) {
        self.threads = o.threads_per_file.clamp(1, 16);
        self.segment_min = o.segment_min.max(1);
    }

    pub fn params(&self) -> &ConnectParams {
        &self.params
    }

    pub fn connect(&mut self) -> Result<()> {
        self.conn().map(|_| ())
    }

    pub fn disconnect(&mut self) {
        self.conn = None;
    }

    fn conn(&mut self) -> Result<&Connection> {
        if self.conn.is_none() {
            self.conn = Some(session::connect(&self.params)?);
        }
        Ok(self.conn.as_ref().unwrap())
    }

    /// Chạy `f`, nếu lỗi mạng thì kết nối lại và thử tiếp (backoff 2,4,8,16s).
    fn run<T>(
        &mut self,
        attempts: u32,
        cancel: Option<&AtomicBool>,
        mut f: impl FnMut(&Connection) -> Result<T>,
    ) -> Result<T> {
        let mut n = 0u32;
        loop {
            let res = match self.conn() {
                Ok(c) => f(c),
                Err(e) => Err(e),
            };
            match res {
                Ok(v) => return Ok(v),
                Err(e) => {
                    if n >= attempts || !is_retryable(&e) {
                        return Err(e);
                    }
                    n += 1;
                    self.conn = None;
                    let wait_ms = 2000u64 << (n - 1).min(3);
                    let mut waited = 0;
                    while waited < wait_ms {
                        if cancel.map(|c| c.load(Ordering::Relaxed)).unwrap_or(false) {
                            return Err(Cancelled.into());
                        }
                        std::thread::sleep(Duration::from_millis(100));
                        waited += 100;
                    }
                }
            }
        }
    }

    pub fn realpath(&mut self, p: &str) -> Result<String> {
        self.run(1, None, |c| {
            Ok(c.sftp.realpath(Path::new(p))?.to_string_lossy().replace('\\', "/"))
        })
    }

    pub fn list(&mut self, path: &str) -> Result<Vec<RemoteEntry>> {
        self.run(1, None, |c| {
            let v = c
                .sftp
                .readdir(Path::new(path))
                .with_context(|| format!("Không đọc được thư mục {path}"))?;
            let mut out = Vec::new();
            for (p, st) in v {
                let name = match p.file_name() {
                    Some(n) => n.to_string_lossy().to_string(),
                    None => continue,
                };
                if name == "." || name == ".." {
                    continue;
                }
                let is_symlink = st.file_type().is_symlink();
                let (is_dir, size, mtime) = if is_symlink {
                    match c.sftp.stat(&p) {
                        Ok(t) => (t.is_dir(), t.size.unwrap_or(0), t.mtime.unwrap_or(0)),
                        Err(_) => (false, 0, 0),
                    }
                } else {
                    (st.is_dir(), st.size.unwrap_or(0), st.mtime.unwrap_or(0))
                };
                out.push(RemoteEntry { name, is_dir, is_symlink, size, mtime });
            }
            out.sort_by(|a, b| {
                b.is_dir.cmp(&a.is_dir).then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
            });
            Ok(out)
        })
    }

    pub fn is_dir(&mut self, path: &str) -> bool {
        self.run(1, None, |c| Ok(c.sftp.stat(Path::new(path)).map(|s| s.is_dir()).unwrap_or(false)))
            .unwrap_or(false)
    }

    pub fn mkdir(&mut self, path: &str) -> Result<()> {
        self.run(1, None, |c| {
            c.sftp.mkdir(Path::new(path), 0o755).with_context(|| format!("Không tạo được thư mục {path}"))
        })
    }

    pub fn mkdir_all(&mut self, path: &str) -> Result<()> {
        let mut cur = String::new();
        for part in path.split('/').filter(|p| !p.is_empty()) {
            cur = format!("{cur}/{part}");
            if !self.is_dir(&cur) {
                self.mkdir(&cur)?;
            }
        }
        Ok(())
    }

    pub fn remove_file(&mut self, path: &str) -> Result<()> {
        self.run(1, None, |c| {
            c.sftp.unlink(Path::new(path)).with_context(|| format!("Không xóa được {path}"))
        })
    }

    pub fn rmdir(&mut self, path: &str) -> Result<()> {
        self.run(1, None, |c| {
            c.sftp.rmdir(Path::new(path)).with_context(|| format!("Không xóa được thư mục {path}"))
        })
    }

    pub fn remove_tree(&mut self, path: &str) -> Result<()> {
        for e in self.list(path)? {
            let p = rjoin(path, &e.name);
            if e.is_dir && !e.is_symlink {
                self.remove_tree(&p)?;
            } else {
                self.remove_file(&p)?;
            }
        }
        self.rmdir(path)
    }

    pub fn rename(&mut self, from: &str, to: &str) -> Result<()> {
        self.run(1, None, |c| {
            c.sftp.rename(Path::new(from), Path::new(to), None).context("Đổi tên thất bại")
        })
    }

    pub fn upload(
        &mut self,
        local: &Path,
        remote: &str,
        cancel: &AtomicBool,
        on_progress: &mut dyn FnMut(u64, u64),
    ) -> Result<()> {
        let exact = crate::localfs::exact_path(local)?;
        let local = exact.as_path();
        if self.threads > 1 {
            if let Ok(md) = std::fs::metadata(local) {
                if md.len() >= self.segment_min {
                    let mtime = md
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_secs());
                    return crate::segmented::upload(
                        &self.params, local, remote, md.len(), mtime, self.threads, self.max_retries, cancel, on_progress,
                    );
                }
            }
        }
        let n = self.max_retries;
        self.run(n, Some(cancel), |c| transfer::upload(c, local, remote, cancel, on_progress))
    }

    pub fn download(
        &mut self,
        remote: &str,
        local: &Path,
        cancel: &AtomicBool,
        on_progress: &mut dyn FnMut(u64, u64),
    ) -> Result<()> {
        let exact = crate::localfs::exact_path(local)?;
        let local = exact.as_path();
        if self.threads > 1 {
            let st = self.run(1, None, |c| {
                let s = c.sftp.stat(Path::new(remote)).with_context(|| format!("Không đọc được {remote} trên server"))?;
                Ok((s.size.unwrap_or(0), s.mtime))
            });
            if let Ok((size, mtime)) = st {
                if size >= self.segment_min {
                    return crate::segmented::download(
                        &self.params, remote, local, size, mtime, self.threads, self.max_retries, cancel, on_progress,
                    );
                }
            }
        }
        let n = self.max_retries;
        self.run(n, Some(cancel), |c| transfer::download(c, remote, local, cancel, on_progress))
    }
}
