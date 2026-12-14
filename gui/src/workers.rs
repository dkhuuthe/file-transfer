//! Các thread nền: duyệt thư mục server, hàng đợi truyền file, chạy đồng bộ.

use sftp_core::client::is_cancelled;
use sftp_core::http::{self, Outcome};
use sftp_core::sync::{self, Action, SyncEvent, SyncReport};
use sftp_core::video::{self, Tools, VideoEvent, VideoOpts};
use sftp_core::{AppConfig, Client, ConnectError, ConnectParams, Filter, RemoteEntry, SyncDirection, TransferOpts};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex};

pub type Repaint = Arc<dyn Fn() + Send + Sync>;

// ---------- duyệt thư mục server ----------

pub enum ConnectFail {
    UnknownHostKey(String),
    Other(String),
}

pub fn classify(e: &anyhow::Error) -> ConnectFail {
    match e.downcast_ref::<ConnectError>() {
        Some(ConnectError::UnknownHostKey(fp)) => ConnectFail::UnknownHostKey(fp.clone()),
        Some(c) => ConnectFail::Other(c.to_string()),
        None => ConnectFail::Other(format!("{e:#}")),
    }
}

pub enum BrowseCmd {
    List(String),
    Mkdir(String),
    Delete(Vec<(String, bool)>),
    Rename(String, String),
}

pub enum BrowseEvt {
    Connected { home: String },
    ConnectFailed(ConnectFail),
    Listing { path: String, result: Result<Vec<RemoteEntry>, String> },
    OpDone { what: String, result: Result<(), String> },
}

pub fn browse_worker(params: ConnectParams, rx: Receiver<BrowseCmd>, tx: Sender<BrowseEvt>, repaint: Repaint) {
    let send = |e: BrowseEvt| {
        let _ = tx.send(e);
        repaint();
    };
    let mut client = Client::new(params);
    if let Err(e) = client.connect() {
        send(BrowseEvt::ConnectFailed(classify(&e)));
        return;
    }
    let home = client.realpath(".").unwrap_or_else(|_| "/".into());
    send(BrowseEvt::Connected { home });
    for cmd in rx {
        match cmd {
            BrowseCmd::List(p) => {
                let result = client.list(&p).map_err(|e| format!("{e:#}"));
                send(BrowseEvt::Listing { path: p, result });
            }
            BrowseCmd::Mkdir(p) => {
                let result = client.mkdir(&p).map_err(|e| format!("{e:#}"));
                send(BrowseEvt::OpDone { what: "Tạo thư mục".into(), result });
            }
            BrowseCmd::Rename(a, b) => {
                let result = client.rename(&a, &b).map_err(|e| format!("{e:#}"));
                send(BrowseEvt::OpDone { what: "Đổi tên".into(), result });
            }
            BrowseCmd::Delete(items) => {
                let mut result = Ok(());
                for (p, is_dir) in items {
                    let r = if is_dir { client.remove_tree(&p) } else { client.remove_file(&p) };
                    if let Err(e) = r {
                        result = Err(format!("{e:#}"));
                        break;
                    }
                }
                send(BrowseEvt::OpDone { what: "Xóa".into(), result });
            }
        }
    }
}

// ---------- hàng đợi truyền ----------

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Dir {
    Up,
    Down,
}

pub struct XferItem {
    pub id: u64,
    pub dir: Dir,
    pub local: PathBuf,
    pub remote: String,
    pub is_folder: bool,
    /// Mẫu loại trừ (chỉ áp dụng cho truyền thư mục)
    pub exclude: String,
    pub cancel: Arc<AtomicBool>,
}

pub enum XferEvt {
    Started { id: u64 },
    Chunks { id: u64, count: usize },
    Label { id: u64, text: String },
    Progress { id: u64, done: u64, total: u64 },
    Finished { id: u64, result: Result<String, String> },
}

/// Một luồng trong nhóm worker; các worker dùng chung hàng đợi `rx` nên nhiều file được truyền song song.
pub fn xfer_worker(params: ConnectParams, rx: Arc<Mutex<Receiver<XferItem>>>, tx: Sender<XferEvt>, repaint: Repaint, opts: TransferOpts) {
    let emit = |e: XferEvt| {
        let _ = tx.send(e);
        repaint();
    };
    let mut client = Client::new(params);
    client.set_opts(&opts);
    loop {
        let item = match rx.lock().unwrap().recv() {
            Ok(i) => i,
            Err(_) => break,
        };
        let id = item.id;
        if item.cancel.load(std::sync::atomic::Ordering::Relaxed) {
            emit(XferEvt::Finished { id, result: Err("Đã hủy".into()) });
            continue;
        }
        emit(XferEvt::Started { id });
        let result: Result<String, String> = if !item.is_folder {
            let mut last_chunks = None;
            let mut prog = |d: u64, t: u64| {
                let count = opts.chunk_count(t);
                if last_chunks != Some(count) { emit(XferEvt::Chunks { id, count }); last_chunks = Some(count); }
                emit(XferEvt::Progress { id, done: d, total: t });
            };
            let r = match item.dir {
                Dir::Up => client.upload(&item.local, &item.remote, &item.cancel, &mut prog),
                Dir::Down => client.download(&item.remote, &item.local, &item.cancel, &mut prog),
            };
            r.map(|_| "Hoàn tất".to_string())
                .map_err(|e| if is_cancelled(&e) { "Đã hủy".to_string() } else { format!("{e:#}") })
        } else {
            let direction = if item.dir == Dir::Up { SyncDirection::LocalToRemote } else { SyncDirection::RemoteToLocal };
            match sync::plan(&mut client, &item.local, &item.remote, direction, false, &Filter::from_text(&item.exclude)) {
                Err(e) => Err(format!("{e:#}")),
                Ok(actions) => {
                    let files = actions.iter().filter(|a| matches!(a, Action::Upload(..) | Action::Download(..))).count();
                    let chunks = actions.iter().map(|a| match a { Action::Upload(_, n) | Action::Download(_, n) => opts.chunk_count(*n), _ => 0 }).sum();
                    emit(XferEvt::Chunks { id, count: chunks });
                    let rep = sync::execute(&mut client, &item.local, &item.remote, &actions, &opts, &item.cancel, &mut |ev| {
                        match ev {
                            SyncEvent::Planned { total, .. } => emit(XferEvt::Label { id, text: format!("{files} file / {total} mục") }),
                            SyncEvent::Start { label, .. } => emit(XferEvt::Label { id, text: format!("{files} file · {label}") }),
                            SyncEvent::Overall { done, total } => emit(XferEvt::Progress { id, done, total }),
                            _ => {}
                        }
                    });
                    if rep.cancelled {
                        Err("Đã hủy".into())
                    } else if rep.errors.is_empty() {
                        Ok(rep.summary())
                    } else {
                        Err(rep.summary())
                    }
                }
            }
        };
        emit(XferEvt::Finished { id, result });
    }
}

// ---------- đồng bộ thủ công (cửa sổ Đồng bộ) ----------

pub enum SyncRunEvt {
    Plan(Vec<Action>),
    Event(SyncEvent),
    Done(Result<SyncReport, String>),
}

pub struct SyncRequest {
    pub params: ConnectParams,
    pub local: PathBuf,
    pub remote: String,
    pub direction: SyncDirection,
    pub delete: bool,
    pub exclude: String,
    pub opts: TransferOpts,
    pub run: bool,
}

pub fn sync_worker(req: SyncRequest, cancel: Arc<AtomicBool>, tx: Sender<SyncRunEvt>, repaint: Repaint) {
    let send = |e: SyncRunEvt| {
        let _ = tx.send(e);
        repaint();
    };
    let mut client = Client::new(req.params);
    let actions = match sync::plan(&mut client, &req.local, &req.remote, req.direction, req.delete, &Filter::from_text(&req.exclude)) {
        Ok(a) => a,
        Err(e) => {
            send(SyncRunEvt::Done(Err(format!("{e:#}"))));
            return;
        }
    };
    send(SyncRunEvt::Plan(actions.clone()));
    if !req.run {
        send(SyncRunEvt::Done(Ok(SyncReport::default())));
        return;
    }
    let rep = sync::execute(&mut client, &req.local, &req.remote, &actions, &req.opts, &cancel, &mut |ev| {
        send(SyncRunEvt::Event(ev))
    });
    send(SyncRunEvt::Done(Ok(rep)));
}

// ---------- tải từ link http/https ----------

pub struct WebItem {
    pub id: u64,
    pub url: String,
    pub dest: PathBuf,
    pub cancel: Arc<AtomicBool>,
}

pub enum WebEvt {
    Started { id: u64 },
    Name { id: u64, name: String },
    Progress { id: u64, done: u64, total: u64 },
    Finished { id: u64, result: Result<String, String> },
}

/// Worker tải HTTP. Có tối đa 8 worker; chỉ các worker có `idx < limit` mới nhận việc nên
/// số file tải song song đổi được ngay khi người dùng chỉnh cài đặt.
pub fn web_worker(
    idx: usize,
    rx: Arc<Mutex<Receiver<WebItem>>>,
    tx: Sender<WebEvt>,
    repaint: Repaint,
    limit: Arc<AtomicUsize>,
    cfg: Arc<Mutex<AppConfig>>,
) {
    let emit = |e: WebEvt| {
        let _ = tx.send(e);
        repaint();
    };
    loop {
        if idx >= limit.load(Ordering::Relaxed) {
            std::thread::sleep(std::time::Duration::from_millis(300));
            continue;
        }
        let item = match rx.lock().unwrap().recv_timeout(std::time::Duration::from_millis(300)) {
            Ok(i) => i,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let id = item.id;
        if item.cancel.load(Ordering::Relaxed) {
            emit(WebEvt::Finished { id, result: Err("Đã hủy".into()) });
            continue;
        }
        emit(WebEvt::Started { id });
        let opts = cfg.lock().unwrap().defaults.http_opts();
        let r = http::download(
            &item.url,
            &item.dest,
            &opts,
            &item.cancel,
            &mut |n| emit(WebEvt::Name { id, name: n.to_string() }),
            &mut |d, t| emit(WebEvt::Progress { id, done: d, total: t }),
        );
        let result = match r {
            Ok(Outcome::Done(p)) => Ok(format!("Hoàn tất: {}", p.display())),
            Ok(Outcome::Skipped(p)) => Ok(format!("Bỏ qua (đã có): {}", p.display())),
            Err(e) if is_cancelled(&e) => Err("Đã hủy".to_string()),
            Err(e) => Err(format!("{e:#}")),
        };
        emit(WebEvt::Finished { id, result });
    }
}

// ---------- tải video (yt-dlp) ----------

pub struct VideoItem {
    pub id: u64,
    pub url: String,
    pub dest: PathBuf,
    pub opts: VideoOpts,
    pub cancel: Arc<AtomicBool>,
}

pub enum VideoEvt {
    Started { id: u64 },
    Title { id: u64, title: String },
    Progress { id: u64, done: u64, total: u64, speed: f64, eta: Option<u64> },
    Stage { id: u64, text: String },
    Finished { id: u64, result: Result<Vec<PathBuf>, String> },
}

pub fn video_worker(idx: usize, rx: Arc<Mutex<Receiver<VideoItem>>>, tx: Sender<VideoEvt>, repaint: Repaint, limit: Arc<AtomicUsize>) {
    let emit = |e: VideoEvt| {
        let _ = tx.send(e);
        repaint();
    };
    loop {
        if idx >= limit.load(Ordering::Relaxed) {
            std::thread::sleep(std::time::Duration::from_millis(300));
            continue;
        }
        let item = match rx.lock().unwrap().recv_timeout(std::time::Duration::from_millis(300)) {
            Ok(i) => i,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let id = item.id;
        if item.cancel.load(Ordering::Relaxed) {
            emit(VideoEvt::Finished { id, result: Err("Đã hủy".into()) });
            continue;
        }
        emit(VideoEvt::Started { id });
        let tools = Tools::locate();
        let r = video::download(&tools, &item.url, &item.dest, &item.opts, &item.cancel, &mut |e| match e {
            VideoEvent::Title(t) => emit(VideoEvt::Title { id, title: t }),
            VideoEvent::Progress { done, total, speed, eta } => emit(VideoEvt::Progress { id, done, total, speed, eta }),
            VideoEvent::Stage(s) => emit(VideoEvt::Stage { id, text: s }),
        });
        let result = match r {
            Ok(f) => Ok(f),
            Err(e) if is_cancelled(&e) => Err("Đã hủy".to_string()),
            Err(e) => Err(format!("{e:#}")),
        };
        emit(VideoEvt::Finished { id, result });
    }
}

// ---------- cài công cụ ----------

#[derive(Clone, Default)]
pub struct ToolsInfo {
    pub ytdlp: Option<(PathBuf, String)>,
    pub ffmpeg: Option<PathBuf>,
}

pub enum ToolsEvt {
    Info(ToolsInfo),
    Progress { what: String, done: u64, total: u64 },
    Finished(Result<String, String>),
}

pub fn tools_refresh(tx: Sender<ToolsEvt>, repaint: Repaint) {
    std::thread::spawn(move || {
        let t = Tools::locate();
        let ytdlp = t.ytdlp.map(|p| {
            let v = video::ytdlp_version(&p).unwrap_or_else(|| "?".into());
            (p, v)
        });
        let _ = tx.send(ToolsEvt::Info(ToolsInfo { ytdlp, ffmpeg: t.ffmpeg }));
        repaint();
    });
}

pub fn tools_install(which: &'static str, tx: Sender<ToolsEvt>, repaint: Repaint) {
    std::thread::spawn(move || {
        let cancel = AtomicBool::new(false);
        let what = if which == "ffmpeg" { "ffmpeg" } else { "yt-dlp" };
        let mut prog = |d: u64, t: u64| {
            let _ = tx.send(ToolsEvt::Progress { what: what.into(), done: d, total: t });
            repaint();
        };
        let r = if which == "ffmpeg" { video::install_ffmpeg(&cancel, &mut prog) } else { video::install_ytdlp(&cancel, &mut prog) };
        let _ = tx.send(ToolsEvt::Finished(r.map(|p| format!("Đã cài {}", p.display())).map_err(|e| format!("{e:#}"))));
        repaint();
    });
}
