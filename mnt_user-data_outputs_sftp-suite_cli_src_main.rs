//! sftp-cli: chạy đồng bộ theo lịch không cần giao diện (phù hợp Task Scheduler / service).
//! Cấu hình (site, job) dùng chung với sftp-gui.

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use sftp_core::config::AppConfig;
use sftp_core::scheduler::{Scheduler, SchedulerEvent};
use sftp_core::http::{self, Outcome};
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
    Daemon,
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

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = AppConfig::load()?;
    match cli.cmd {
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
            let rep = job::run_job(j, s, &cfg.exclude_for(j), &cfg.defaults.opts(), &cancel, &mut |ev| match ev {
                SyncEvent::Start { label, .. } => println!("{label}"),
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
                        match http::download(url, &dest, &opts, &cancel, &mut |_| {}, &mut |_, _| {}) {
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
        Cmd::Daemon => {
            let (tx, rx) = mpsc::channel();
            let cfg = Arc::new(Mutex::new(cfg));
            let _sched = Scheduler::start(cfg, tx, Arc::new(|| {}));
            println!("Đang chạy nền. Nhấn Ctrl+C để dừng.");
            for ev in rx {
                let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S");
                match ev {
                    SchedulerEvent::Started { name, .. } => println!("[{now}] Bắt đầu: {name}"),
                    SchedulerEvent::Progress { .. } => {}
                    SchedulerEvent::Finished { name, ok, summary, .. } => {
                        println!("[{now}] {} {name}: {summary}", if ok { "✔" } else { "✖" })
                    }
                }
            }
        }
    }
    Ok(())
}
