//! sftp-cli: chạy đồng bộ theo lịch không cần giao diện (phù hợp Task Scheduler / service).
//! Cấu hình (site, job) dùng chung với sftp-gui.

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use sftp_core::config::AppConfig;
use sftp_core::scheduler::{Scheduler, SchedulerEvent};
use sftp_core::config::VideoQuality;
use sftp_core::http::{self, Outcome};
use sftp_core::video::{self, Tools, VideoEvent};
use sftp_core::{hostkeys, job, session, SyncEvent};
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::io::Write;
use std::sync::atomic::AtomicBool;
use std::sync::{mpsc, Arc, Mutex};

#[derive(Parser)]
#[command(name = "sftp-cli", about = "Đồng bộ SFTP theo lịch (dùng chung cấu hình với sftp-gui)")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Liệt kê site và job đã cấu hình
    List,
    /// Tin cậy host key của một site (cần làm 1 lần trước khi chạy nền)
    Trust { site: String },
    /// Chạy một job ngay (theo tên)
    Run { job: String },
    /// Chạy nền, thực thi các job theo lịch (Ctrl+C để dừng)
    Daemon {
        #[arg(long, default_value_t = 7, value_parser = clap::value_parser!(u32).range(1..))]
        log_days: u32,
        #[arg(long)]
        log_dir: Option<PathBuf>,
    },
    /// Download một file SFTP từ site đã lưu
    Download { site: String, remote: String, local: PathBuf },
    /// Upload một file SFTP lên site đã lưu
    Upload { site: String, local: PathBuf, remote: String },
    /// Quản lý công cụ tải video: status | install-ytdlp | install-ffmpeg
    Tools { action: String },
    /// Tải video từ YouTube/Facebook/TikTok/... (qua yt-dlp)
    Video {
        urls: Vec<String>,
        #[arg(long)]
        list: Option<PathBuf>,
        #[arg(long, default_value = ".")]
        dest: PathBuf,
        /// best | 1080 | 720 | 480 | mp3 | m4a (mặc định lấy từ cài đặt)
        #[arg(long)]
        quality: Option<String>,
        /// Tải cả playlist
        #[arg(long)]
        playlist: bool,
        /// Tải phụ đề vi/en
        #[arg(long)]
        subs: bool,
        /// Lấy cookie từ trình duyệt: chrome | edge | firefox | brave ...
        #[arg(long)]
        cookies_browser: Option<String>,
        /// File cookies.txt
        #[arg(long)]
        cookies_file: Option<String>,
    },
    /// Tải nhiều link http/https (resume, chia đoạn, song song theo cài đặt chung)
    Get {
        /// Các link cần tải
        urls: Vec<String>,
        /// File văn bản chứa link (mỗi dòng một link)
        #[arg(long)]
        list: Option<PathBuf>,
        /// Thư mục lưu
        #[arg(long, default_value = ".")]
        dest: PathBuf,
    },
}

mod daemon_log;

struct Progress { last: Option<(std::time::Instant, u64)> }
impl Progress {
    fn new() -> Self { Self { last: None } }
    fn show(&mut self, label: &str, done: u64, total: u64) {
        let now = std::time::Instant::now();
        let speed = match self.last {
            Some((t, d)) => {
                let dt = now.duration_since(t).as_secs_f64();
                if dt < 1.0 && (total == 0 || done != total) { return; }
                done.saturating_sub(d) as f64 / dt.max(0.001)
            }
            None => 0.0,
        };
        self.last = Some((now, done));
        let percent = if total > 0 { format!("{:.1}%", 100.0 * done as f64 / total as f64) } else { "?%".into() };
        let eta = if speed > 0.0 && total > 0 { format!("{}s", (total.saturating_sub(done) as f64 / speed).ceil() as u64) } else { "—".into() };
        eprintln!("{label}: {percent} | {done}/{total} B | {:.2} MiB/s | ETA {eta}", speed / 1048576.0);
    }
}
fn transfer(cfg: &AppConfig, site: &str, local: &std::path::Path, remote: &str, upload: bool) -> Result<()> {
    let site = cfg.site(site).context("Không tìm thấy site")?;
    let mut client = sftp_core::Client::new(site.to_params(sftp_core::secrets::load(&site.name))?);
    let opts = cfg.defaults.opts();
    client.set_opts(&opts);
    let cancel = AtomicBool::new(false);
    let mut progress = Progress::new();
    let start = std::time::Instant::now();
    let mut callback = |d,t| progress.show(&format!("{} | ~{} chunk", if upload { "Upload" } else { "Download" }, opts.chunk_count(t)), d,t);
    if upload { client.upload(local, remote, &cancel, &mut callback)?; } else { client.download(remote, local, &cancel, &mut callback)?; }
    println!("Hoàn tất: {}s", start.elapsed().as_secs());
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = AppConfig::load()?;
    match cli.cmd {
        Cmd::Download { site, remote, local } => transfer(&cfg, &site, &local, &remote, false)?,
        Cmd::Upload { site, local, remote } => transfer(&cfg, &site, &local, &remote, true)?,
        Cmd::List => {
            println!("Sites:");
            for s in &cfg.sites {
                println!("  {}  {}@{}:{}", s.name, s.user, s.host, s.port);
            }
            println!("Jobs:");
            for j in &cfg.jobs {
                println!(
                    "  {} [{}] site={} {} {}  {} -> {}  lần cuối: {}",
                    j.name,
                    if j.enabled { "bật" } else { "tắt" },
                    j.site,
                    j.direction.label(),
                    j.schedule.label(),
                    j.local_dir,
                    j.remote_dir,
                    j.last_result.clone().unwrap_or_else(|| "-".into())
                );
            }
        }
        Cmd::Trust { site } => {
            let s = cfg.site(&site).with_context(|| format!("Không có site '{site}'"))?;
            let fp = session::probe_fingerprint(&s.host, s.port)?;
            println!("Server {}:{} có fingerprint:\n  {fp}", s.host, s.port);
            match hostkeys::check(&s.host, s.port, &fp) {
                hostkeys::HostKeyStatus::Trusted => println!("Đã được tin cậy từ trước."),
                hostkeys::HostKeyStatus::Changed { expected } => {
                    bail!("KHÁC với fingerprint đã lưu ({expected}). Có thể bị tấn công; nếu server thật sự đổi key, hãy xóa mục trong known_hosts.json rồi chạy lại.")
                }
                hostkeys::HostKeyStatus::Unknown => {
                    print!("Hãy đối chiếu với fingerprint thật của server. Tin cậy? (yes/no): ");
                    std::io::stdout().flush()?;
                    let mut line = String::new();
                    std::io::stdin().read_line(&mut line)?;
                    if line.trim().eq_ignore_ascii_case("yes") {
                        hostkeys::trust(&s.host, s.port, &fp)?;
                        println!("Đã lưu.");
                    } else {
                        println!("Đã hủy.");
                    }
                }
            }
        }
        Cmd::Run { job: name } => {
            let j = cfg.jobs.iter().find(|j| j.name == name).with_context(|| format!("Không có job '{name}'"))?;
            let s = cfg.site(&j.site).with_context(|| format!("Không có site '{}'", j.site))?;
            let cancel = AtomicBool::new(false);
            let mut progress = Progress::new();
            let rep = job::run_job(j, s, &cfg.exclude_for(j), &cfg.defaults.opts(), &cancel, &mut |ev| match ev {
                SyncEvent::Start { label, .. } => println!("{label}"),
                SyncEvent::Overall { done, total } => progress.show("Sync", done, total),
                SyncEvent::ActionFailed { error, .. } => eprintln!("LỖI: {error}"),
                _ => {}
            })?;
            println!("{}", rep.summary());
            if !rep.ok() {
                std::process::exit(1);
            }
        }
        Cmd::Get { urls, list, dest } => {
            let mut text = urls.join("\n");
            if let Some(f) = list {
                text.push('\n');
                text.push_str(&std::fs::read_to_string(&f).with_context(|| format!("Không đọc được {}", f.display()))?);
            }
            let (links, bad) = http::parse_links(&text);
            for b in &bad {
                eprintln!("Bỏ qua (không phải http/https): {b}");
            }
            if links.is_empty() {
                bail!("Không có link hợp lệ");
            }
            let opts = cfg.defaults.http_opts();
            let workers = cfg.defaults.parallel_files.clamp(1, 8) as usize;
            let next = AtomicUsize::new(0);
            let fails = AtomicUsize::new(0);
            std::thread::scope(|sc| {
                for _ in 0..workers.min(links.len()) {
                    sc.spawn(|| loop {
                        let k = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(url) = links.get(k) else { break };
                        let cancel = AtomicBool::new(false);
                        let mut progress = Progress::new();
                        match http::download(url, &dest, &opts, &cancel, &mut |_| {}, &mut |d, t| progress.show(&format!("HTTP #{}", k+1), d,t)) {
                            Ok(Outcome::Done(p)) => println!("✔ {url} -> {}", p.display()),
                            Ok(Outcome::Skipped(p)) => println!("⏭ bỏ qua (đã có) {}", p.display()),
                            Err(e) => {
                                eprintln!("✖ {url}: {e:#}");
                                fails.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    });
                }
            });
            if fails.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                std::process::exit(1);
            }
        }
        Cmd::Tools { action } => match action.as_str() {
            "status" => {
                let t = Tools::locate();
                match &t.ytdlp {
                    Some(p) => println!("yt-dlp: {} ({})", p.display(), video::ytdlp_version(p).unwrap_or_else(|| "?".into())),
                    None => println!("yt-dlp: chưa cài (chạy: sftp-cli tools install-ytdlp)"),
                }
                match &t.ffmpeg {
                    Some(p) => println!("ffmpeg: {}", p.display()),
                    None => println!("ffmpeg: chưa cài (chạy: sftp-cli tools install-ffmpeg)"),
                }
            }
            "install-ytdlp" => {
                let c = AtomicBool::new(false);
                let p = video::install_ytdlp(&c, &mut |_, _| {})?;
                println!("Đã cài {} ({})", p.display(), video::ytdlp_version(&p).unwrap_or_default());
            }
            "install-ffmpeg" => {
                let c = AtomicBool::new(false);
                let p = video::install_ffmpeg(&c, &mut |_, _| {})?;
                println!("Đã cài {}", p.display());
            }
            other => bail!("Lệnh không hợp lệ: {other} (dùng status | install-ytdlp | install-ffmpeg)"),
        },
        Cmd::Video { urls, list, dest, quality, playlist, subs, cookies_browser, cookies_file } => {
            let mut text = urls.join("\n");
            if let Some(f) = list {
                text.push('\n');
                text.push_str(&std::fs::read_to_string(&f).with_context(|| format!("Không đọc được {}", f.display()))?);
            }
            let (links, bad) = http::parse_links(&text);
            for b in &bad {
                eprintln!("Bỏ qua (không phải http/https): {b}");
            }
            if links.is_empty() {
                bail!("Không có link hợp lệ");
            }
            let mut opts = cfg.defaults.video_opts();
            if let Some(q) = quality {
                opts.quality = match q.as_str() {
                    "best" => VideoQuality::Best,
                    "1080" => VideoQuality::P1080,
                    "720" => VideoQuality::P720,
                    "480" => VideoQuality::P480,
                    "mp3" => VideoQuality::AudioMp3,
                    "m4a" => VideoQuality::AudioM4a,
                    o => bail!("Chất lượng không hợp lệ: {o}"),
                };
            }
            opts.playlist |= playlist;
            opts.subtitles |= subs;
            if let Some(b) = cookies_browser {
                opts.cookies_browser = b;
            }
            if let Some(f) = cookies_file {
                opts.cookies_file = f;
            }
            let tools = Tools::locate();
            let workers = (cfg.defaults.parallel_files.clamp(1, 4) as usize).min(links.len());
            let next = AtomicUsize::new(0);
            let fails = AtomicUsize::new(0);
            std::thread::scope(|sc| {
                for _ in 0..workers {
                    sc.spawn(|| loop {
                        let k = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let Some(url) = links.get(k) else { break };
                        let cancel = AtomicBool::new(false);
                        let mut shown = false;
                        let r = video::download(&tools, url, &dest, &opts, &cancel, &mut |e| {
                            match e {
                                VideoEvent::Title(t) if !shown => { println!("▶ {t}"); shown = true; }
                                VideoEvent::Progress { done, total, speed, eta } => eprintln!("Video #{}: {done}/{total} B | {:.1}% | {:.2} MiB/s | ETA {:?}s", k+1, if total > 0 { 100.0 * done as f64 / total as f64 } else { 0.0 }, speed / 1048576.0, eta),
                                _ => {}
                            }
                        });
                        match r {
                            Ok(files) => {
                                for f in files {
                                    println!("✔ {}", f.display());
                                }
                            }
                            Err(e) => {
                                eprintln!("✖ {url}: {e:#}");
                                fails.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                    });
                }
            });
            if fails.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                std::process::exit(1);
            }
        }
        Cmd::Daemon { log_days, log_dir } => {
            let dir = log_dir.unwrap_or_else(|| sftp_core::config::config_dir().join("logs"));
            let mut log = daemon_log::DaemonLog::new(dir, log_days)?;
            let (tx, rx) = mpsc::channel();
            let cfg = Arc::new(Mutex::new(cfg));
            let _sched = Scheduler::start(cfg, tx, Arc::new(|| {}));
            log.write("Daemon started")?;
            loop {
                log.maintenance()?;
                match rx.recv_timeout(std::time::Duration::from_secs(60)) {
                    Ok(ev) => {
                        let line = match ev {
                            SchedulerEvent::Started { name, .. } => format!("START {name}"),
                            SchedulerEvent::Progress { job_id, text } => format!("PROGRESS {job_id}: {text}"),
                            SchedulerEvent::Finished { name, ok, summary, .. } => format!("{} {name}: {summary}", if ok { "OK" } else { "ERROR" }),
                        };
                        log.write(&line)?;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {},
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        }
    }
    Ok(())
}
