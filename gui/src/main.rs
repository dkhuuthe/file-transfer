#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod util;
mod workers;

use eframe::egui::{self, Color32, RichText};
use sftp_core::client::rjoin;
use sftp_core::scheduler::{next_run_text, Scheduler, SchedulerEvent};
use sftp_core::sync::{Action, SyncEvent};
use sftp_core::{hostkeys, secrets};
use sftp_core::config::VideoQuality;
use sftp_core::filter::unique_name;
use sftp_core::video::is_known_video_url;
use sftp_core::{AppConfig, AuthMethod, ConflictAction, ConnectParams, RemoteEntry, Schedule, Site, SyncDirection, SyncJob};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use util::{fmt_size, fmt_time, parent_remote};
use workers::*;

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_icon(egui::IconData { rgba: include_bytes!("../assets/app.rgba").to_vec(), width: 64, height: 64 })
            .with_inner_size([1280.0, 820.0])
            .with_min_inner_size([900.0, 600.0]),
        ..Default::default()
    };
    eframe::run_native("SFTP Suite", options, Box::new(|cc| Box::new(App::new(cc))))
}

#[derive(PartialEq, Clone, Copy)]
enum Tab {
    Queue,
    Web,
    Video,
    Schedule,
    Settings,
    Log,
}

#[derive(PartialEq, Clone, Copy)]
enum ConnState {
    Disconnected,
    Connecting,
    Connected,
}

struct LocalEntry {
    name: String,
    is_dir: bool,
    size: u64,
    mtime: u64,
}

#[derive(Default)]
struct FileSort { column: usize, descending: bool }
impl FileSort {
    fn header(&mut self, ui: &mut egui::Ui, column: usize, name: &str) {
        let arrow = if self.column != column { "" } else if self.descending { " ↓" } else { " ↑" };
        if ui.button(format!("{name}{arrow}")).clicked() {
            if self.column == column { self.descending = !self.descending; } else { self.column = column; self.descending = false; }
        }
    }
}

struct LocalPane {
    sort: FileSort,
    path: PathBuf,
    path_edit: String,
    entries: Vec<LocalEntry>,
    sel: HashSet<String>,
}

struct RemotePane {
    sort: FileSort,
    path: String,
    path_edit: String,
    entries: Vec<RemoteEntry>,
    sel: HashSet<String>,
    loading: bool,
}

struct Conn {
    browse_tx: Sender<BrowseCmd>,
    browse_rx: Receiver<BrowseEvt>,
    xfer_tx: Sender<XferItem>,
    xfer_rx: Receiver<XferEvt>,
}

enum XStatus {
    Queued,
    Running,
    Done(String),
    Failed(String),
    Cancelled,
}

struct Xfer {
    id: u64,
    name: String,
    dir: Dir,
    local: PathBuf,
    remote: String,
    is_folder: bool,
    cancel: Arc<AtomicBool>,
    done: u64,
    total: u64,
    status: XStatus,
    label: String,
    speed: f64,
    last_t: Option<Instant>,
    last_done: u64,
    chunks: Option<usize>,
    started: Option<Instant>,
    elapsed: Option<std::time::Duration>,
}

enum PromptKind {
    MkdirLocal,
    MkdirRemote,
    RenameRemote(String),
}

struct Prompt {
    kind: PromptKind,
    title: String,
    text: String,
}

struct WebXfer {
    id: u64,
    url: String,
    name: String,
    dest: PathBuf,
    cancel: Arc<AtomicBool>,
    done: u64,
    total: u64,
    status: XStatus,
    speed: f64,
    last_t: Option<Instant>,
    last_done: u64,
}

struct VideoXfer {
    id: u64,
    url: String,
    title: String,
    stage: String,
    dest: PathBuf,
    cancel: Arc<AtomicBool>,
    done: u64,
    total: u64,
    speed: f64,
    eta: Option<u64>,
    status: XStatus,
}

struct PendingConflict {
    dir: Dir,
    name: String,
    src_size: u64,
    src_mtime: u64,
    dst_size: u64,
    dst_mtime: u64,
}

struct PendingHostKey {
    host: String,
    port: u16,
    fp: String,
}

struct SyncWin {
    local: String,
    remote: String,
    direction: SyncDirection,
    delete: bool,
    exclude: String,
    plan: Vec<Action>,
    running: bool,
    was_run: bool,
    label: String,
    done: u64,
    total: u64,
    summary: String,
    rx: Option<Receiver<SyncRunEvt>>,
    cancel: Arc<AtomicBool>,
}

struct SiteSession {
    qc: Site,
    qc_secret: String,
    state: ConnState,
    conn: Option<Conn>,
    pending_hostkey: Option<PendingHostKey>,
    local: LocalPane,
    remote: RemotePane,
    xfers: Vec<Xfer>,
    status: String,
    prompt: Option<Prompt>,
    confirm_delete: Option<Vec<(String, bool)>>,
    sync_win: Option<SyncWin>,
    pending_conflicts: VecDeque<PendingConflict>,
    conflict_apply_all: bool,
    conflict_make_default: bool,
}

impl SiteSession {
    fn new() -> Self { Self {
        qc: Site::default(),
        qc_secret: String::new(),
        state: ConnState::Disconnected,
        conn: None,
        pending_hostkey: None,
        local: LocalPane { sort: FileSort::default(), path: util::home_dir(), path_edit: String::new(), entries: vec![], sel: HashSet::new() },
        remote: RemotePane { sort: FileSort::default(), path: "/".into(), path_edit: "/".into(), entries: vec![], sel: HashSet::new(), loading: false },
        xfers: vec![],
        status: String::new(),
        prompt: None,
        confirm_delete: None,
        sync_win: None,
        pending_conflicts: VecDeque::new(),
        conflict_apply_all: false,
        conflict_make_default: false,
    } }
}

struct App {
    inactive: Vec<(u64, SiteSession)>,
    active_site: u64,
    next_site: u64,
    repaint: Repaint,
    cfg: Arc<Mutex<AppConfig>>,
    scheduler: Scheduler,
    sched_rx: Receiver<SchedulerEvent>,
    job_progress: HashMap<String, String>,

    qc: Site,
    qc_secret: String,
    state: ConnState,
    conn: Option<Conn>,
    pending_hostkey: Option<PendingHostKey>,

    local: LocalPane,
    remote: RemotePane,
    drives: Vec<String>,

    xfers: Vec<Xfer>,
    next_id: u64,

    tab: Tab,
    log: Vec<String>,
    status: String,
    prompt: Option<Prompt>,
    confirm_delete: Option<Vec<(String, bool)>>,
    sync_win: Option<SyncWin>,
    pending_conflicts: VecDeque<PendingConflict>,
    conflict_apply_all: bool,
    conflict_make_default: bool,
    web_tx: Sender<WebItem>,
    web_rx: Receiver<WebEvt>,
    web_limit: Arc<AtomicUsize>,
    web_items: Vec<WebXfer>,
    web_text: String,
    web_dest: String,
    video_tx: Sender<VideoItem>,
    video_rx: Receiver<VideoEvt>,
    video_limit: Arc<AtomicUsize>,
    video_items: Vec<VideoXfer>,
    video_text: String,
    tools: ToolsInfo,
    tools_tx: Sender<ToolsEvt>,
    tools_rx: Receiver<ToolsEvt>,
    tools_busy: Option<String>,
    tools_msg: String,
    repaint_for_tools: Repaint,
}

impl App {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        util::setup_fonts(&cc.egui_ctx);
        let ctx = cc.egui_ctx.clone();
        let repaint: Repaint = Arc::new(move || ctx.request_repaint());
        let cfg = Arc::new(Mutex::new(AppConfig::load().unwrap_or_default()));
        cc.egui_ctx.set_zoom_factor(cfg.lock().unwrap().defaults.ui_zoom_percent.clamp(80, 180) as f32 / 100.0);
        let (stx, srx) = mpsc::channel();
        let scheduler = Scheduler::start(cfg.clone(), stx, repaint.clone());
        let home = util::home_dir();
        // nhóm worker tải HTTP (độc lập với kết nối SFTP)
        let (wtx, wrx_items) = mpsc::channel();
        let (wevt_tx, wevt_rx) = mpsc::channel();
        let web_limit = Arc::new(AtomicUsize::new(cfg.lock().unwrap().defaults.parallel_files.clamp(1, 8) as usize));
        let shared = Arc::new(Mutex::new(wrx_items));
        for idx in 0..8 {
            let (rx, tx, r, l, c) = (shared.clone(), wevt_tx.clone(), repaint.clone(), web_limit.clone(), cfg.clone());
            std::thread::spawn(move || web_worker(idx, rx, tx, r, l, c));
        }
        // nhóm worker tải video (tối đa 4 video cùng lúc)
        let (vtx, vrx_items) = mpsc::channel();
        let (vevt_tx, vevt_rx) = mpsc::channel();
        let video_limit = Arc::new(AtomicUsize::new(cfg.lock().unwrap().defaults.parallel_files.clamp(1, 4) as usize));
        let vshared = Arc::new(Mutex::new(vrx_items));
        for idx in 0..4 {
            let (rx, tx, r, l) = (vshared.clone(), vevt_tx.clone(), repaint.clone(), video_limit.clone());
            std::thread::spawn(move || video_worker(idx, rx, tx, r, l));
        }
        let (ttx, trx) = mpsc::channel();
        tools_refresh(ttx.clone(), repaint.clone());
        let web_dest = dirs::download_dir().unwrap_or_else(|| home.clone()).display().to_string();
        let mut app = App {
            inactive: vec![], active_site: 1, next_site: 2,
            repaint: repaint.clone(),
            cfg,
            scheduler,
            sched_rx: srx,
            job_progress: HashMap::new(),
            qc: Site::default(),
            qc_secret: String::new(),
            state: ConnState::Disconnected,
            conn: None,
            pending_hostkey: None,
            local: LocalPane { sort: FileSort::default(), path: home.clone(), path_edit: String::new(), entries: vec![], sel: HashSet::new() },
            remote: RemotePane { sort: FileSort::default(), path: "/".into(), path_edit: "/".into(), entries: vec![], sel: HashSet::new(), loading: false },
            drives: util::drives(),
            xfers: vec![],
            next_id: 1,
            tab: Tab::Queue,
            log: vec![],
            status: String::new(),
            prompt: None,
            confirm_delete: None,
            sync_win: None,
            pending_conflicts: VecDeque::new(),
            conflict_apply_all: false,
            conflict_make_default: false,
            web_tx: wtx,
            web_rx: wevt_rx,
            web_limit,
            web_items: vec![],
            web_text: String::new(),
            web_dest,
            video_tx: vtx,
            video_rx: vevt_rx,
            video_limit,
            video_items: vec![],
            video_text: String::new(),
            tools: ToolsInfo::default(),
            tools_tx: ttx,
            tools_rx: trx,
            tools_busy: None,
            tools_msg: String::new(),
            repaint_for_tools: repaint,
        };
        app.local_go(home);
        app
    }

    fn swap_site(&mut self, other: &mut SiteSession) {
        std::mem::swap(&mut self.qc, &mut other.qc);
        std::mem::swap(&mut self.qc_secret, &mut other.qc_secret);
        std::mem::swap(&mut self.state, &mut other.state);
        std::mem::swap(&mut self.conn, &mut other.conn);
        std::mem::swap(&mut self.pending_hostkey, &mut other.pending_hostkey);
        std::mem::swap(&mut self.local, &mut other.local);
        std::mem::swap(&mut self.remote, &mut other.remote);
        std::mem::swap(&mut self.xfers, &mut other.xfers);
        std::mem::swap(&mut self.status, &mut other.status);
        std::mem::swap(&mut self.prompt, &mut other.prompt);
        std::mem::swap(&mut self.confirm_delete, &mut other.confirm_delete);
        std::mem::swap(&mut self.sync_win, &mut other.sync_win);
        std::mem::swap(&mut self.pending_conflicts, &mut other.pending_conflicts);
        std::mem::swap(&mut self.conflict_apply_all, &mut other.conflict_apply_all);
        std::mem::swap(&mut self.conflict_make_default, &mut other.conflict_make_default);
    }

    fn switch_site(&mut self, id: u64) {
        if let Some(i) = self.inactive.iter().position(|(n, _)| *n == id) {
            let (_, mut session) = self.inactive.remove(i);
            self.swap_site(&mut session);
            self.inactive.push((self.active_site, session));
            self.active_site = id;
        }
    }

    fn new_site_tab(&mut self) {
        let mut session = SiteSession::new();
        self.swap_site(&mut session);
        self.inactive.push((self.active_site, session));
        self.active_site = self.next_site;
        self.next_site += 1;
        self.local_go(util::home_dir());
    }

    fn site_tabs(&mut self, ui: &mut egui::Ui) {
        fn label(id: u64, site: &Site, state: ConnState, xfers: &[Xfer], key: bool) -> String {
            let name = if site.name.is_empty() { &site.host } else { &site.name };
            let state = if key { "Host key!" } else { match state { ConnState::Connected => "Online", ConnState::Connecting => "Connecting", ConnState::Disconnected => "Offline" } };
            let busy = xfers.iter().filter(|x| matches!(x.status, XStatus::Queued | XStatus::Running)).count();
            format!("#{id} {name} [{state}] ({busy})")
        }
        let mut tabs = vec![(self.active_site, label(self.active_site, &self.qc, self.state, &self.xfers, self.pending_hostkey.is_some()))];
        tabs.extend(self.inactive.iter().map(|(id, s)| (*id, label(*id, &s.qc, s.state, &s.xfers, s.pending_hostkey.is_some()))));
        tabs.sort_by_key(|t| t.0);
        ui.horizontal_wrapped(|ui| {
            for (id, name) in tabs {
                if ui.selectable_label(id == self.active_site, name).clicked() { self.switch_site(id); }
            }
            if ui.button("+ Site").clicked() { self.new_site_tab(); }
            let can_close = self.state == ConnState::Disconnected && self.pending_hostkey.is_none() && self.sync_win.is_none() && !self.xfers.iter().any(|x| matches!(x.status, XStatus::Queued | XStatus::Running));
            if ui.add_enabled(can_close && !self.inactive.is_empty(), egui::Button::new("Đóng tab")).clicked() {
                let old = self.active_site;
                let next = self.inactive[0].0;
                self.switch_site(next);
                self.inactive.retain(|(id, _)| *id != old);
            }
        });
        for (dir, title) in [(Dir::Down, "Download"), (Dir::Up, "Upload")] {
            let all = self.xfers.iter().chain(self.inactive.iter().flat_map(|(_, s)| s.xfers.iter()));
            let (mut queued, mut running, mut speed) = (0, 0, 0.0);
            for x in all.filter(|x| x.dir == dir) {
                match x.status { XStatus::Queued => queued += 1, XStatus::Running => { running += 1; speed += x.speed; }, _ => {} }
            }
            ui.label(format!("Tất cả site · {title}: {queued} chờ | {running} đang truyền | {}/s", fmt_size(speed as u64)));
        }
        ui.separator();
    }

    fn log(&mut self, s: impl Into<String>) {
        let t = chrono::Local::now().format("%H:%M:%S");
        self.log.push(format!("[{t}] {}", s.into()));
        if self.log.len() > 2000 {
            self.log.drain(0..500);
        }
    }

    // ---------- kết nối ----------

    fn current_params(&self) -> anyhow::Result<ConnectParams> {
        if self.qc.host.trim().is_empty() {
            anyhow::bail!("Chưa nhập host");
        }
        if self.qc.user.trim().is_empty() {
            anyhow::bail!("Chưa nhập user");
        }
        let secret = if !self.qc_secret.is_empty() { Some(self.qc_secret.clone()) } else { secrets::load(&self.qc.name) };
        self.qc.to_params(secret)
    }

    fn connect(&mut self) {
        self.disconnect();
        let params = match self.current_params() {
            Ok(p) => p,
            Err(e) => {
                self.status = format!("{e:#}");
                return;
            }
        };
        let (btx, brx_cmd) = mpsc::channel();
        let (bevt_tx, bevt_rx) = mpsc::channel();
        let (xtx, xrx_cmd) = mpsc::channel();
        let (xevt_tx, xevt_rx) = mpsc::channel();
        let opts = self.cfg.lock().unwrap().defaults.opts();
        let (p1, r1) = (params.clone(), self.repaint.clone());
        std::thread::spawn(move || browse_worker(p1, brx_cmd, bevt_tx, r1));
        // nhóm worker truyền file: mỗi worker một kết nối riêng (mở khi có việc), dùng chung hàng đợi
        let shared_rx = Arc::new(Mutex::new(xrx_cmd));
        for _ in 0..opts.parallel_files {
            let (p, rx, tx, r) = (params.clone(), shared_rx.clone(), xevt_tx.clone(), self.repaint.clone());
            std::thread::spawn(move || xfer_worker(p, rx, tx, r, opts));
        }
        self.conn = Some(Conn { browse_tx: btx, browse_rx: bevt_rx, xfer_tx: xtx, xfer_rx: xevt_rx });
        self.state = ConnState::Connecting;
        self.status = format!("Đang kết nối tới {}...", self.qc.host);
        self.log(format!("Kết nối {}@{}:{}", self.qc.user, self.qc.host, self.qc.port));
    }

    fn disconnect(&mut self) {
        for x in &mut self.xfers {
            if matches!(x.status, XStatus::Queued | XStatus::Running) {
                x.cancel.store(true, Ordering::Relaxed);
                x.status = XStatus::Cancelled;
            }
        }
        if let Some(w) = &self.sync_win { w.cancel.store(true, Ordering::Relaxed); }
        self.pending_conflicts.clear();
        self.prompt = None;
        self.confirm_delete = None;
        self.conn = None;
        self.state = ConnState::Disconnected;
        self.remote.loading = false;
        self.remote.entries.clear();
        self.remote.sel.clear();
    }

    fn save_site(&mut self) {
        if self.qc.name.trim().is_empty() {
            self.status = "Nhập tên site trước khi lưu".into();
            return;
        }
        if self.qc.save_secret {
            if !self.qc_secret.is_empty() {
                if let Err(e) = secrets::save(&self.qc.name, &self.qc_secret) {
                    self.status = format!("Không lưu được mật khẩu: {e:#}");
                    return;
                }
            }
        } else {
            secrets::delete(&self.qc.name);
        }
        let arc = self.cfg.clone();
        let mut cfg = arc.lock().unwrap();
        match cfg.sites.iter_mut().find(|s| s.name == self.qc.name) {
            Some(s) => *s = self.qc.clone(),
            None => cfg.sites.push(self.qc.clone()),
        }
        if let Err(e) = cfg.save() { self.status = format!("Không lưu được site: {e:#}"); return; }
        drop(cfg);
        self.status = format!("Đã lưu site '{}'", self.qc.name);
    }

    fn delete_site(&mut self) {
        let name = self.qc.name.clone();
        let arc = self.cfg.clone();
        let mut cfg = arc.lock().unwrap();
        cfg.sites.retain(|s| s.name != name);
        let _ = cfg.save();
        drop(cfg);
        secrets::delete(&name);
        self.status = format!("Đã xóa site '{name}'");
    }

    // ---------- duyệt thư mục ----------

    fn local_go(&mut self, path: PathBuf) {
        let path = match sftp_core::localfs::exact_path(&path) {
            Ok(p) => p,
            Err(e) => { self.status = format!("Local path {:?}: {e}", path); return; }
        };
        match std::fs::read_dir(&path) {
            Ok(rd) => {
                let mut entries: Vec<LocalEntry> = rd
                    .filter_map(|e| e.ok())
                    .filter_map(|e| {
                        let md = e.metadata().ok()?;
                        let mtime = md
                            .modified()
                            .ok()
                            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                            .map(|d| d.as_secs())
                            .unwrap_or(0);
                        Some(LocalEntry {
                            name: e.file_name().to_string_lossy().to_string(),
                            is_dir: md.is_dir(),
                            size: md.len(),
                            mtime,
                        })
                    })
                    .collect();
                entries.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase())));
                self.local.entries = entries;
                self.local.path_edit = path.display().to_string();
                self.local.path = path;
                self.local.sel.clear();
            }
            Err(e) => self.status = format!("Không mở được {}: {e}", path.display()),
        }
    }

    fn remote_go(&mut self, path: String) {
        if let Some(c) = &self.conn {
            self.remote.loading = true;
            let _ = c.browse_tx.send(BrowseCmd::List(path));
        }
    }

    fn remote_refresh(&mut self) {
        let p = self.remote.path.clone();
        self.remote_go(p);
    }

    // ---------- hàng đợi ----------

    fn global_exclude(&self) -> String {
        self.cfg.lock().unwrap().defaults.exclude.clone()
    }

    /// Điểm vào cho mọi yêu cầu truyền file: kiểm tra trùng tên rồi áp dụng hành động mặc định.
    fn request_transfer(&mut self, dir: Dir, name: &str, is_folder: bool) {
        if is_folder {
            // thư mục được hợp nhất qua engine đồng bộ (chỉ chép file mới/khác)
            self.enqueue_named(dir, name, name, true);
            return;
        }
        let find_l = |p: &LocalPane| p.entries.iter().find(|e| e.name == name).map(|e| (e.size, e.mtime));
        let find_r = |p: &RemotePane| p.entries.iter().find(|e| e.name == name).map(|e| (e.size, e.mtime));
        let (src, dst) = match dir {
            Dir::Up => (find_l(&self.local), find_r(&self.remote)),
            Dir::Down => (find_r(&self.remote), find_l(&self.local)),
        };
        let Some(src) = src else { return };
        let Some(dst) = dst else {
            self.enqueue_named(dir, name, name, false);
            return;
        };
        let c = PendingConflict { dir, name: name.to_string(), src_size: src.0, src_mtime: src.1, dst_size: dst.0, dst_mtime: dst.1 };
        let action = self.cfg.lock().unwrap().defaults.on_conflict;
        if action == ConflictAction::Ask {
            self.pending_conflicts.push_back(c);
        } else {
            self.resolve_conflict(c, action);
        }
    }

    fn resolve_conflict(&mut self, c: PendingConflict, action: ConflictAction) {
        let newer = c.src_mtime > c.dst_mtime + 2;
        let different = c.src_size != c.dst_size || c.src_mtime.abs_diff(c.dst_mtime) > 2;
        match action {
            ConflictAction::Ask | ConflictAction::Overwrite => self.enqueue_named(c.dir, &c.name, &c.name, false),
            ConflictAction::Skip => self.log(format!("Bỏ qua {} (đã tồn tại)", c.name)),
            ConflictAction::OverwriteIfNewer => {
                if newer {
                    self.enqueue_named(c.dir, &c.name, &c.name, false)
                } else {
                    self.log(format!("Bỏ qua {} (đích không cũ hơn)", c.name))
                }
            }
            ConflictAction::OverwriteIfDifferent => {
                if different {
                    self.enqueue_named(c.dir, &c.name, &c.name, false)
                } else {
                    self.log(format!("Bỏ qua {} (giống nhau)", c.name))
                }
            }
            ConflictAction::Rename => {
                let new_name = match c.dir {
                    Dir::Up => {
                        let names: HashSet<String> = self.remote.entries.iter().map(|e| e.name.clone()).collect();
                        unique_name(&c.name, &|n| names.contains(n))
                    }
                    Dir::Down => {
                        let base = self.local.path.clone();
                        unique_name(&c.name, &|n| base.join(n).exists())
                    }
                };
                self.enqueue_named(c.dir, &c.name, &new_name, false);
            }
        }
    }

    fn enqueue_named(&mut self, dir: Dir, src_name: &str, dst_name: &str, is_folder: bool) {
        let exclude = self.global_exclude();
        let Some(conn) = &self.conn else { return };
        let (item_local, item_remote) = match dir {
            Dir::Up => (self.local.path.join(src_name), rjoin(&self.remote.path, dst_name)),
            Dir::Down => (self.local.path.join(dst_name), rjoin(&self.remote.path, src_name)),
        };
        let id = self.next_id;
        self.next_id += 1;
        let cancel = Arc::new(AtomicBool::new(false));
        let _ = conn.xfer_tx.send(XferItem {
            id,
            dir,
            local: item_local.clone(),
            remote: item_remote.clone(),
            is_folder,
            exclude,
            cancel: cancel.clone(),
        });
        self.xfers.push(Xfer {
            id,
            name: if src_name == dst_name { src_name.to_string() } else { format!("{src_name} → {dst_name}") },
            dir,
            local: item_local,
            remote: item_remote,
            is_folder,
            cancel,
            done: 0,
            total: 0,
            status: XStatus::Queued,
            label: String::new(),
            speed: 0.0,
            last_t: None,
            last_done: 0, chunks: None, started: None, elapsed: None,
        });
        self.tab = Tab::Queue;
    }

    fn retry(&mut self, id: u64) {
        let exclude = self.global_exclude();
        let Some(x) = self.xfers.iter().find(|x| x.id == id) else { return };
        let (dir, local, remote, is_folder, name) = (x.dir, x.local.clone(), x.remote.clone(), x.is_folder, x.name.clone());
        let Some(conn) = &self.conn else {
            self.status = "Chưa kết nối".into();
            return;
        };
        let nid = self.next_id;
        self.next_id += 1;
        let cancel = Arc::new(AtomicBool::new(false));
        let _ = conn.xfer_tx.send(XferItem { id: nid, dir, local: local.clone(), remote: remote.clone(), is_folder, exclude, cancel: cancel.clone() });
        self.xfers.push(Xfer {
            id: nid, name, dir, local, remote, is_folder, cancel, done: 0, total: 0,
            status: XStatus::Queued, label: String::new(), speed: 0.0, last_t: None, last_done: 0, chunks: None, started: None, elapsed: None,
        });
    }

    // ---------- xử lý sự kiện nền ----------

    fn poll_site(&mut self) {
        let mut bevts = vec![];
        let mut xevts = vec![];
        if let Some(c) = &self.conn {
            while let Ok(e) = c.browse_rx.try_recv() {
                bevts.push(e);
            }
            while let Ok(e) = c.xfer_rx.try_recv() {
                xevts.push(e);
            }
        }
        for e in bevts {
            self.on_browse(e);
        }
        for e in xevts {
            self.on_xfer(e);
        }
        self.poll_sync();
        for x in &mut self.xfers {
            if matches!(x.status, XStatus::Running) && x.last_t.map_or(false, |t| t.elapsed().as_secs_f64() > 2.0) { x.speed = 0.0; }
        }
    }

    fn poll(&mut self) {
        self.poll_site();
        let mut inactive = std::mem::take(&mut self.inactive);
        for (_, session) in &mut inactive {
            self.swap_site(session);
            self.poll_site();
            self.swap_site(session);
        }
        self.inactive = inactive;
        self.poll_web();
        self.poll_video();
        while let Ok(e) = self.sched_rx.try_recv() {
            match e {
                SchedulerEvent::Started { job_id, name } => {
                    self.job_progress.insert(job_id, "Đang chạy...".into());
                    self.log(format!("Tác vụ '{name}' bắt đầu"));
                }
                SchedulerEvent::Progress { job_id, text } => {
                    self.job_progress.insert(job_id, text);
                }
                SchedulerEvent::Finished { job_id, name, ok, summary } => {
                    self.job_progress.remove(&job_id);
                    self.log(format!("Tác vụ '{name}' {}: {summary}", if ok { "xong" } else { "LỖI" }));
                    self.status = format!("Tác vụ '{name}': {summary}");
                    if self.conn.is_some() && self.state == ConnState::Connected {
                        self.remote_refresh();
                    }
                    let p = self.local.path.clone();
                    self.local_go(p);
                }
            }
        }
    }

    fn on_browse(&mut self, e: BrowseEvt) {
        match e {
            BrowseEvt::Connected { home } => {
                self.state = ConnState::Connected;
                self.status = format!("Đã kết nối tới {}", self.qc.host);
                self.log("Kết nối thành công");
                let start = if !self.qc.remote_dir.as_str().is_empty() && self.qc.remote_dir.as_str() != "/" {
                    self.qc.remote_dir.as_str().to_string()
                } else {
                    home
                };
                self.remote_go(start);
                let ld = PathBuf::from(self.qc.local_dir.as_str());
                if !self.qc.local_dir.as_str().is_empty() && ld.is_dir() {
                    self.local_go(ld);
                }
            }
            BrowseEvt::ConnectFailed(f) => {
                self.conn = None;
                self.state = ConnState::Disconnected;
                match f {
                    ConnectFail::UnknownHostKey(fp) => {
                        self.pending_hostkey = Some(PendingHostKey { host: self.qc.host.trim().to_string(), port: self.qc.port, fp });
                        self.status = "Cần xác nhận host key của server".into();
                    }
                    ConnectFail::Other(m) => {
                        self.status = format!("Kết nối thất bại: {m}");
                        self.log(format!("Kết nối thất bại: {m}"));
                    }
                }
            }
            BrowseEvt::Listing { path, result } => {
                self.remote.loading = false;
                match result {
                    Ok(entries) => {
                        self.remote.path = path.clone();
                        self.remote.path_edit = path;
                        self.remote.entries = entries;
                        self.remote.sel.clear();
                    }
                    Err(m) => {
                        self.status = m.clone();
                        self.log(m);
                    }
                }
            }
            BrowseEvt::OpDone { what, result } => match result {
                Ok(()) => {
                    self.log(format!("{what}: xong"));
                    self.remote_refresh();
                }
                Err(m) => {
                    self.status = format!("{what} thất bại: {m}");
                    self.log(format!("{what} thất bại: {m}"));
                    self.remote_refresh();
                }
            },
        }
    }

    fn on_xfer(&mut self, e: XferEvt) {
        let mut refresh: Option<Dir> = None;
        let mut msg: Option<String> = None;
        match e {
            XferEvt::Started { id } => {
                if let Some(x) = self.xfers.iter_mut().find(|x| x.id == id) {
                    x.status = XStatus::Running;
                    x.started = Some(Instant::now());
                    x.last_t = None;
                    x.last_done = 0;
                }
            }
            XferEvt::Chunks { id, count } => {
                if let Some(x) = self.xfers.iter_mut().find(|x| x.id == id) { x.chunks = Some(count); }
            }
            XferEvt::Label { id, text } => {
                if let Some(x) = self.xfers.iter_mut().find(|x| x.id == id) {
                    x.label = text;
                }
            }
            XferEvt::Progress { id, done, total } => {
                if let Some(x) = self.xfers.iter_mut().find(|x| x.id == id) {
                    x.done = done;
                    x.total = total;
                    if x.last_t.is_none() || done < x.last_done {
                        x.last_t = Some(Instant::now());
                        x.last_done = done;
                        x.speed = 0.0;
                    }
                    if let Some(t) = x.last_t {
                        let dt = t.elapsed().as_secs_f64();
                        if dt >= 0.5 {
                            x.speed = done.saturating_sub(x.last_done) as f64 / dt;
                            x.last_t = Some(Instant::now());
                            x.last_done = done;
                        }
                    }
                }
            }
            XferEvt::Finished { id, result } => {
                if let Some(x) = self.xfers.iter_mut().find(|x| x.id == id) {
                    x.speed = 0.0;
                    x.elapsed = x.started.map(|t| t.elapsed());
                    match result {
                        Ok(m) => {
                            x.status = XStatus::Done(m.clone());
                            msg = Some(format!("{} {}: {m}", if x.dir == Dir::Up { "Upload" } else { "Download" }, x.name));
                            refresh = Some(x.dir);
                        }
                        Err(m) if m == "Đã hủy" => x.status = XStatus::Cancelled,
                        Err(m) => {
                            msg = Some(format!("LỖI {}: {m}", x.name));
                            x.status = XStatus::Failed(m);
                            refresh = Some(x.dir);
                        }
                    }
                }
            }
        }
        if let Some(m) = msg {
            self.log(m);
        }
        match refresh {
            Some(Dir::Up) => self.remote_refresh(),
            Some(Dir::Down) => {
                let p = self.local.path.clone();
                self.local_go(p);
            }
            None => {}
        }
    }

    fn poll_web(&mut self) {
        let limit = self.cfg.lock().unwrap().defaults.parallel_files.clamp(1, 8) as usize;
        self.web_limit.store(limit, Ordering::Relaxed);
        let mut logs: Vec<String> = vec![];
        while let Ok(e) = self.web_rx.try_recv() {
            match e {
                WebEvt::Started { id } => {
                    if let Some(x) = self.web_items.iter_mut().find(|x| x.id == id) {
                        x.status = XStatus::Running;
                        x.last_t = Some(Instant::now());
                        x.last_done = 0;
                    }
                }
                WebEvt::Name { id, name } => {
                    if let Some(x) = self.web_items.iter_mut().find(|x| x.id == id) {
                        x.name = name;
                    }
                }
                WebEvt::Progress { id, done, total } => {
                    if let Some(x) = self.web_items.iter_mut().find(|x| x.id == id) {
                        x.done = done;
                        x.total = total;
                        if let Some(t) = x.last_t {
                            let dt = t.elapsed().as_secs_f64();
                            if dt >= 0.5 {
                                x.speed = done.saturating_sub(x.last_done) as f64 / dt;
                                x.last_t = Some(Instant::now());
                                x.last_done = done;
                            }
                        }
                    }
                }
                WebEvt::Finished { id, result } => {
                    if let Some(x) = self.web_items.iter_mut().find(|x| x.id == id) {
                        x.speed = 0.0;
                        match result {
                            Ok(m) => {
                                logs.push(format!("{}: {m}", x.url));
                                x.status = XStatus::Done(m);
                            }
                            Err(m) if m == "Đã hủy" => x.status = XStatus::Cancelled,
                            Err(m) => {
                                logs.push(format!("LỖI {}: {m}", x.url));
                                x.status = XStatus::Failed(m);
                            }
                        }
                    }
                }
            }
        }
        for l in logs {
            self.log(l);
        }
        // làm mới danh sách máy nếu đang xem đúng thư mục tải về
        if self.web_items.iter().any(|x| matches!(x.status, XStatus::Done(_))) && self.local.path == PathBuf::from(self.web_dest.trim()) {
            let p = self.local.path.clone();
            if self.local.entries.len() != std::fs::read_dir(&p).map(|r| r.count()).unwrap_or(0) {
                self.local_go(p);
            }
        }
    }

    fn add_web_item(&mut self, url: String, dest: PathBuf) {
        let id = self.next_id;
        self.next_id += 1;
        let cancel = Arc::new(AtomicBool::new(false));
        let _ = self.web_tx.send(WebItem { id, url: url.clone(), dest: dest.clone(), cancel: cancel.clone() });
        self.web_items.push(WebXfer {
            id,
            name: String::new(),
            url,
            dest,
            cancel,
            done: 0,
            total: 0,
            status: XStatus::Queued,
            speed: 0.0,
            last_t: None,
            last_done: 0,
        });
    }

    fn web_ui(&mut self, ui: &mut egui::Ui) {
        let mut add = false;
        let mut cancel: Option<u64> = None;
        let mut retry: Option<u64> = None;
        ui.label("Dán các liên kết http/https (mỗi dòng một link, dòng bắt đầu bằng # bị bỏ qua):");
        ui.add(
            egui::TextEdit::multiline(&mut self.web_text)
                .desired_rows(3)
                .desired_width(f32::INFINITY)
                .hint_text("https://example.com/file1.zip\nhttps://example.com/file2.iso"),
        );
        ui.horizontal(|ui| {
            ui.label("Lưu vào:");
            ui.add(egui::TextEdit::singleline(&mut self.web_dest).desired_width(380.0));
            if ui.button("Dùng thư mục máy đang mở").clicked() {
                self.web_dest = self.local.path.display().to_string();
            }
            if ui.add_enabled(!self.web_text.trim().is_empty(), egui::Button::new(RichText::new("Tải xuống").strong())).clicked() {
                add = true;
            }
            if ui.button("Xóa mục đã xong").clicked() {
                self.web_items.retain(|x| matches!(x.status, XStatus::Queued | XStatus::Running));
            }
        });
        egui::ScrollArea::vertical().id_source("web_scroll").auto_shrink([false, false]).show(ui, |ui| {
            for x in &self.web_items {
                ui.horizontal(|ui| {
                    ui.label("🌐");
                    let title = if x.name.is_empty() { x.url.as_str() } else { x.name.as_str() };
                    ui.label(RichText::new(title).strong()).on_hover_text(&x.url);
                    match &x.status {
                        XStatus::Queued => {
                            ui.label("Đang chờ");
                        }
                        XStatus::Running => {
                            if x.total > 0 {
                                ui.add(egui::ProgressBar::new(x.done as f32 / x.total as f32).desired_width(220.0).show_percentage());
                                ui.label(format!("{} / {}", fmt_size(x.done), fmt_size(x.total)));
                            } else {
                                ui.spinner();
                                ui.label(fmt_size(x.done));
                            }
                            ui.label(format!("{}/s", fmt_size(x.speed as u64)));
                        }
                        XStatus::Done(m) => {
                            ui.colored_label(Color32::from_rgb(90, 200, 120), format!("✔ {m}"));
                        }
                        XStatus::Failed(m) => {
                            ui.colored_label(Color32::from_rgb(230, 90, 90), format!("✖ {m}"));
                        }
                        XStatus::Cancelled => {
                            ui.label("Đã hủy");
                        }
                    }
                    if matches!(x.status, XStatus::Queued | XStatus::Running) && ui.small_button("Hủy").clicked() {
                        cancel = Some(x.id);
                    }
                    if matches!(x.status, XStatus::Failed(_) | XStatus::Cancelled) && ui.small_button("Thử lại (resume)").clicked() {
                        retry = Some(x.id);
                    }
                });
            }
        });
        if let Some(id) = cancel {
            if let Some(x) = self.web_items.iter().find(|x| x.id == id) {
                x.cancel.store(true, Ordering::Relaxed);
            }
        }
        if let Some(id) = retry {
            if let Some(x) = self.web_items.iter().find(|x| x.id == id) {
                let (u, d) = (x.url.clone(), x.dest.clone());
                self.add_web_item(u, d);
            }
        }
        if add {
            let (all_links, bad) = sftp_core::http::parse_links(&self.web_text);
            let (vids, links): (Vec<String>, Vec<String>) = all_links.into_iter().partition(|l| is_known_video_url(l));
            let nv = vids.len();
            if nv > 0 {
                if self.tools.ytdlp.is_none() {
                    self.status = format!("{nv} link video cần yt-dlp: mở tab \"Tải video\" và bấm \"Cài / cập nhật yt-dlp\"");
                    self.tab = Tab::Video;
                } else {
                    for v in vids {
                        self.add_video_item(v);
                    }
                    self.status = format!("{nv} link video đã chuyển sang tab \"Tải video\"");
                    if links.is_empty() {
                        self.tab = Tab::Video;
                    }
                }
            }
            if links.is_empty() {
                if nv == 0 {
                    self.status = "Không có link http/https hợp lệ".into();
                }
                self.web_text.clear();
            } else {
                let dest = if self.web_dest.trim().is_empty() { self.local.path.clone() } else { PathBuf::from(self.web_dest.trim()) };
                let n = links.len();
                for l in links {
                    self.add_web_item(l, dest.clone());
                }
                self.web_text.clear();
                self.status = if bad.is_empty() { format!("Đã thêm {n} link") } else { format!("Đã thêm {n} link, bỏ qua {} dòng không hợp lệ", bad.len()) };
            }
        }
    }

    fn video_dest(&self) -> PathBuf {
        let d = self.cfg.lock().unwrap().defaults.video.dest.clone();
        if d.trim().is_empty() {
            dirs::video_dir().or_else(dirs::download_dir).unwrap_or_else(util::home_dir)
        } else {
            PathBuf::from(d.trim())
        }
    }

    fn add_video_item(&mut self, url: String) {
        let dest = self.video_dest();
        let opts = self.cfg.lock().unwrap().defaults.video_opts();
        let id = self.next_id;
        self.next_id += 1;
        let cancel = Arc::new(AtomicBool::new(false));
        let _ = self.video_tx.send(VideoItem { id, url: url.clone(), dest: dest.clone(), opts, cancel: cancel.clone() });
        self.video_items.push(VideoXfer {
            id,
            url,
            title: String::new(),
            stage: String::new(),
            dest,
            cancel,
            done: 0,
            total: 0,
            speed: 0.0,
            eta: None,
            status: XStatus::Queued,
        });
    }

    fn poll_video(&mut self) {
        let limit = self.cfg.lock().unwrap().defaults.parallel_files.clamp(1, 4) as usize;
        self.video_limit.store(limit, Ordering::Relaxed);
        let mut logs: Vec<String> = vec![];
        let mut refresh_local = false;
        while let Ok(e) = self.video_rx.try_recv() {
            match e {
                VideoEvt::Started { id } => {
                    if let Some(x) = self.video_items.iter_mut().find(|x| x.id == id) {
                        x.status = XStatus::Running;
                    }
                }
                VideoEvt::Title { id, title } => {
                    if let Some(x) = self.video_items.iter_mut().find(|x| x.id == id) {
                        x.title = title;
                    }
                }
                VideoEvt::Progress { id, done, total, speed, eta } => {
                    if let Some(x) = self.video_items.iter_mut().find(|x| x.id == id) {
                        x.done = done;
                        x.total = total;
                        x.speed = speed;
                        x.eta = eta;
                        x.stage.clear();
                    }
                }
                VideoEvt::Stage { id, text } => {
                    if let Some(x) = self.video_items.iter_mut().find(|x| x.id == id) {
                        x.stage = text;
                    }
                }
                VideoEvt::Finished { id, result } => {
                    if let Some(x) = self.video_items.iter_mut().find(|x| x.id == id) {
                        x.speed = 0.0;
                        x.stage.clear();
                        match result {
                            Ok(files) => {
                                let name = files
                                    .first()
                                    .and_then(|p| p.file_name())
                                    .map(|n| n.to_string_lossy().to_string())
                                    .unwrap_or_else(|| "xong".into());
                                let m = if files.len() > 1 { format!("{name} (+{} file)", files.len() - 1) } else { name };
                                logs.push(format!("Video {}: {m}", x.url));
                                x.status = XStatus::Done(m);
                                refresh_local = x.dest == self.local.path;
                            }
                            Err(m) if m == "Đã hủy" => x.status = XStatus::Cancelled,
                            Err(m) => {
                                logs.push(format!("LỖI video {}: {m}", x.url));
                                x.status = XStatus::Failed(m);
                            }
                        }
                    }
                }
            }
        }
        for l in logs {
            self.log(l);
        }
        if refresh_local {
            let p = self.local.path.clone();
            self.local_go(p);
        }
        // công cụ
        while let Ok(e) = self.tools_rx.try_recv() {
            match e {
                ToolsEvt::Info(i) => self.tools = i,
                ToolsEvt::Progress { what, done, total } => {
                    self.tools_busy = Some(if total > 0 {
                        format!("Đang tải {what}: {} / {}", fmt_size(done), fmt_size(total))
                    } else {
                        format!("Đang tải {what}: {}", fmt_size(done))
                    });
                }
                ToolsEvt::Finished(r) => {
                    self.tools_busy = None;
                    self.tools_msg = match r {
                        Ok(m) => m,
                        Err(m) => format!("Lỗi: {m}"),
                    };
                    tools_refresh(self.tools_tx.clone(), self.repaint_for_tools.clone());
                }
            }
        }
    }

    fn video_ui(&mut self, ui: &mut egui::Ui) {
        let mut vs = self.cfg.lock().unwrap().defaults.video.clone();
        let before = vs.clone();
        let mut add = false;
        let mut cancel: Option<u64> = None;
        let mut retry: Option<u64> = None;
        let mut install: Option<&'static str> = None;

        egui::ScrollArea::vertical().id_source("video_scroll").auto_shrink([false, false]).show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                match &self.tools.ytdlp {
                    Some((_, v)) => ui.colored_label(Color32::from_rgb(90, 200, 120), format!("yt-dlp {v}")),
                    None => ui.colored_label(Color32::from_rgb(230, 150, 60), "Chưa có yt-dlp"),
                };
                if ui.add_enabled(self.tools_busy.is_none(), egui::Button::new("Cài / cập nhật yt-dlp")).clicked() {
                    install = Some("yt-dlp");
                }
                match &self.tools.ffmpeg {
                    Some(_) => ui.colored_label(Color32::from_rgb(90, 200, 120), "ffmpeg ✔"),
                    None => ui.colored_label(Color32::from_rgb(230, 150, 60), "Chưa có ffmpeg (cần để ghép hình+tiếng, ≥1080p, MP3)"),
                };
                let can = self.tools_busy.is_none() && cfg!(windows);
                let r = ui.add_enabled(can, egui::Button::new("Cài ffmpeg"));
                if !cfg!(windows) {
                    r.on_hover_text("Trên Linux/macOS hãy cài bằng apt/brew: ffmpeg");
                } else if r.clicked() {
                    install = Some("ffmpeg");
                }
                if let Some(b) = &self.tools_busy {
                    ui.spinner();
                    ui.label(b);
                } else if !self.tools_msg.is_empty() {
                    ui.label(&self.tools_msg);
                }
            });
            ui.label("Dán link video (YouTube, Facebook, TikTok, Instagram, X, Vimeo, Twitch… mỗi dòng một link). Chỉ tải nội dung bạn có quyền tải và tuân thủ điều khoản của từng nền tảng.");
            ui.add(
                egui::TextEdit::multiline(&mut self.video_text)
                    .desired_rows(3)
                    .desired_width(f32::INFINITY)
                    .hint_text("https://www.youtube.com/watch?v=...\nhttps://www.tiktok.com/@user/video/..."),
            );
            ui.horizontal_wrapped(|ui| {
                ui.label("Chất lượng:");
                egui::ComboBox::from_id_source("vq").selected_text(vs.quality.label()).show_ui(ui, |ui| {
                    for q in VideoQuality::ALL {
                        ui.selectable_value(&mut vs.quality, q, q.label());
                    }
                });
                ui.checkbox(&mut vs.playlist, "Tải cả playlist/kênh");
                ui.checkbox(&mut vs.subtitles, "Phụ đề (vi, en → .srt)");
                ui.label("Cookie từ trình duyệt:");
                let cur = if vs.cookies_browser.is_empty() { "Không".to_string() } else { vs.cookies_browser.clone() };
                egui::ComboBox::from_id_source("vcb").selected_text(cur).show_ui(ui, |ui| {
                    if ui.selectable_label(vs.cookies_browser.is_empty(), "Không").clicked() {
                        vs.cookies_browser.clear();
                    }
                    for b in ["chrome", "edge", "firefox", "brave", "opera", "vivaldi"] {
                        if ui.selectable_label(vs.cookies_browser == b, b).clicked() {
                            vs.cookies_browser = b.to_string();
                        }
                    }
                });
                ui.label("hoặc cookies.txt:");
                ui.add(egui::TextEdit::singleline(&mut vs.cookies_file).desired_width(200.0));
            });
            ui.horizontal(|ui| {
                ui.label("Lưu vào:");
                let mut d = if vs.dest.is_empty() { self.video_dest().display().to_string() } else { vs.dest.clone() };
                if ui.add(egui::TextEdit::singleline(&mut d).desired_width(380.0)).changed() {
                    vs.dest = d;
                }
                if ui.button("Dùng thư mục máy đang mở").clicked() {
                    vs.dest = self.local.path.display().to_string();
                }
                let can = !self.video_text.trim().is_empty();
                if ui.add_enabled(can, egui::Button::new(RichText::new("Tải video").strong())).clicked() {
                    add = true;
                }
                if ui.button("Xóa mục đã xong").clicked() {
                    self.video_items.retain(|x| matches!(x.status, XStatus::Queued | XStatus::Running));
                }
            });
            ui.separator();
            for x in &self.video_items {
                ui.horizontal(|ui| {
                    ui.label("🎬");
                    let title = if x.title.is_empty() { x.url.as_str() } else { x.title.as_str() };
                    ui.label(RichText::new(title).strong()).on_hover_text(&x.url);
                    match &x.status {
                        XStatus::Queued => {
                            ui.label("Đang chờ");
                        }
                        XStatus::Running => {
                            if !x.stage.is_empty() {
                                ui.spinner();
                                ui.label(&x.stage);
                            } else if x.total > 0 {
                                ui.add(egui::ProgressBar::new((x.done as f32 / x.total as f32).min(1.0)).desired_width(220.0).show_percentage());
                                ui.label(format!("{} / {}", fmt_size(x.done), fmt_size(x.total)));
                                if x.speed > 0.0 {
                                    ui.label(format!("{}/s", fmt_size(x.speed as u64)));
                                }
                                if let Some(e) = x.eta {
                                    ui.label(format!("còn {}:{:02}", e / 60, e % 60));
                                }
                            } else {
                                ui.spinner();
                                ui.label(if x.done > 0 { fmt_size(x.done) } else { "Đang lấy thông tin…".to_string() });
                            }
                        }
                        XStatus::Done(m) => {
                            ui.colored_label(Color32::from_rgb(90, 200, 120), format!("✔ {m}"));
                        }
                        XStatus::Failed(m) => {
                            ui.colored_label(Color32::from_rgb(230, 90, 90), format!("✖ {m}"));
                        }
                        XStatus::Cancelled => {
                            ui.label("Đã hủy");
                        }
                    }
                    if matches!(x.status, XStatus::Queued | XStatus::Running) && ui.small_button("Hủy").clicked() {
                        cancel = Some(x.id);
                    }
                    if matches!(x.status, XStatus::Failed(_) | XStatus::Cancelled) && ui.small_button("Thử lại (resume)").clicked() {
                        retry = Some(x.id);
                    }
                });
            }
        });

        if vs != before {
            let arc = self.cfg.clone();
            let mut cfg = arc.lock().unwrap();
            cfg.defaults.video = vs;
            let _ = cfg.save();
        }
        if let Some(w) = install {
            self.tools_busy = Some(format!("Đang tải {w}…"));
            self.tools_msg.clear();
            tools_install(w, self.tools_tx.clone(), self.repaint_for_tools.clone());
        }
        if let Some(id) = cancel {
            if let Some(x) = self.video_items.iter().find(|x| x.id == id) {
                x.cancel.store(true, Ordering::Relaxed);
            }
        }
        if let Some(id) = retry {
            if let Some(url) = self.video_items.iter().find(|x| x.id == id).map(|x| x.url.clone()) {
                self.add_video_item(url);
            }
        }
        if add {
            let (links, bad) = sftp_core::http::parse_links(&self.video_text);
            if links.is_empty() {
                self.status = "Không có link http/https hợp lệ".into();
            } else if self.tools.ytdlp.is_none() {
                self.status = "Hãy cài yt-dlp trước (nút \"Cài / cập nhật yt-dlp\")".into();
            } else {
                let n = links.len();
                for l in links {
                    self.add_video_item(l);
                }
                self.video_text.clear();
                self.status = if bad.is_empty() { format!("Đã thêm {n} video") } else { format!("Đã thêm {n} video, bỏ qua {} dòng không hợp lệ", bad.len()) };
            }
        }
    }

    fn poll_sync(&mut self) {
        let mut finished = false;
        let mut log_msg = None;
        if let Some(w) = &mut self.sync_win {
            if let Some(rx) = &w.rx {
                while let Ok(e) = rx.try_recv() {
                    match e {
                        SyncRunEvt::Plan(a) => w.plan = a,
                        SyncRunEvt::Event(ev) => match ev {
                            SyncEvent::Start { label, .. } => w.label = label,
                            SyncEvent::Overall { done, total } => {
                                w.done = done;
                                w.total = total;
                            }
                            _ => {}
                        },
                        SyncRunEvt::Done(r) => {
                            w.running = false;
                            w.summary = match r {
                                Ok(rep) if w.was_run => rep.summary(),
                                Ok(_) => format!("Xem trước: {} thao tác", w.plan.len()),
                                Err(e) => format!("Lỗi: {e}"),
                            };
                            log_msg = Some(format!("Đồng bộ: {}", w.summary));
                            finished = w.was_run;
                        }
                    }
                }
            }
        }
        if let Some(m) = log_msg {
            self.log(m);
        }
        if finished {
            self.remote_refresh();
            let p = self.local.path.clone();
            self.local_go(p);
        }
    }

    fn start_sync(&mut self, run: bool) {
        let params = match self.current_params() {
            Ok(p) => p,
            Err(e) => {
                self.status = format!("{e:#}");
                return;
            }
        };
        let repaint = self.repaint.clone();
        let global = self.global_exclude();
        let opts = self.cfg.lock().unwrap().defaults.opts();
        let Some(w) = &mut self.sync_win else { return };
        let (tx, rx) = mpsc::channel();
        w.rx = Some(rx);
        w.plan.clear();
        w.running = true;
        w.was_run = run;
        w.summary.clear();
        w.cancel = Arc::new(AtomicBool::new(false));
        let req = SyncRequest {
            params,
            local: PathBuf::from(w.local.as_str()),
            remote: w.remote.as_str().to_string(),
            direction: w.direction,
            delete: w.delete && w.direction != SyncDirection::Bidirectional,
            exclude: format!("{global}\n{}", w.exclude),
            opts,
            run,
        };
        let cancel = w.cancel.clone();
        std::thread::spawn(move || sync_worker(req, cancel, tx, repaint));
    }

    // ---------- giao diện ----------

    fn top_ui(&mut self, ui: &mut egui::Ui) {
        let names: Vec<String> = self.cfg.lock().unwrap().sites.iter().map(|s| s.name.clone()).collect();
        let editable = self.state == ConnState::Disconnected && self.pending_hostkey.is_none() && self.xfers.is_empty() && self.sync_win.is_none();
        let mut chosen: Option<String> = None;
        ui.horizontal(|ui| {
            ui.set_enabled(editable);
            ui.label("Site đã lưu:");
            egui::ComboBox::from_id_source("site_combo")
                .selected_text(if self.qc.name.is_empty() { "— chọn —".to_string() } else { self.qc.name.clone() })
                .show_ui(ui, |ui| {
                    for n in &names {
                        if ui.selectable_label(self.qc.name == *n, n).clicked() {
                            chosen = Some(n.clone());
                        }
                    }
                });
            ui.label("Tên:");
            ui.add(egui::TextEdit::singleline(&mut self.qc.name).desired_width(120.0));
            if ui.button("Lưu site").clicked() {
                self.save_site();
            }
            if ui.add_enabled(names.contains(&self.qc.name), egui::Button::new("Xóa site")).clicked() {
                self.delete_site();
            }
        });
        if let Some(n) = chosen {
            let site = self.cfg.lock().unwrap().site(&n).cloned();
            if let Some(s) = site {
                self.qc = s;
                self.qc_secret = if self.qc.save_secret { secrets::load(&self.qc.name).unwrap_or_default() } else { String::new() };
            }
        }
        ui.horizontal(|ui| {
            ui.set_enabled(editable);
            ui.label("Host:");
            ui.add(egui::TextEdit::singleline(&mut self.qc.host).desired_width(170.0));
            ui.label("Cổng:");
            ui.add(egui::DragValue::new(&mut self.qc.port).clamp_range(1..=65535));
            ui.label("User:");
            ui.add(egui::TextEdit::singleline(&mut self.qc.user).desired_width(110.0));
            egui::ComboBox::from_id_source("auth_combo")
                .selected_text(if self.qc.auth == AuthMethod::Password { "Mật khẩu" } else { "Private key" })
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.qc.auth, AuthMethod::Password, "Mật khẩu");
                    ui.selectable_value(&mut self.qc.auth, AuthMethod::Key, "Private key");
                });
            if self.qc.auth == AuthMethod::Key {
                ui.label("Key:");
                ui.add(egui::TextEdit::singleline(&mut self.qc.key_path).desired_width(180.0).hint_text(r"C:\Users\...\id_rsa"));
                ui.label("Passphrase:");
            } else {
                ui.label("Mật khẩu:");
            }
            ui.add(egui::TextEdit::singleline(&mut self.qc_secret).password(true).desired_width(120.0));
            ui.checkbox(&mut self.qc.save_secret, "Lưu vào Credential Manager");
        });
        ui.horizontal(|ui| {
            ui.add_enabled_ui(editable, |ui| {
            ui.label("Thư mục server mặc định:");
            ui.add(egui::TextEdit::singleline(&mut self.qc.remote_dir).desired_width(180.0));
            ui.label("Thư mục máy mặc định:");
            ui.add(egui::TextEdit::singleline(&mut self.qc.local_dir).desired_width(220.0));
            });
            ui.separator();
            match self.state {
                ConnState::Disconnected => {
                    if ui.button(RichText::new("Kết nối").strong()).clicked() {
                        self.connect();
                    }
                }
                ConnState::Connecting => {
                    ui.spinner();
                    if ui.button("Hủy").clicked() {
                        self.disconnect();
                    }
                }
                ConnState::Connected => {
                    if ui.button("Ngắt kết nối").clicked() {
                        self.disconnect();
                    }
                }
            }
            if ui.add_enabled(self.state == ConnState::Connected, egui::Button::new("Đồng bộ thư mục…")).clicked() && self.sync_win.is_none() {
                self.sync_win = Some(SyncWin {
                    local: self.local.path.display().to_string(),
                    remote: self.remote.path.clone(),
                    direction: SyncDirection::LocalToRemote,
                    delete: false,
                    exclude: String::new(),
                    plan: vec![],
                    running: false,
                    was_run: false,
                    label: String::new(),
                    done: 0,
                    total: 0,
                    summary: String::new(),
                    rx: None,
                    cancel: Arc::new(AtomicBool::new(false)),
                });
            }
        });
    }

    fn local_ui(&mut self, ui: &mut egui::Ui) {
        ui.heading("Máy tính");
        let mut go: Option<PathBuf> = None;
        let mut refresh = false;
        let mut up: Vec<(String, bool)> = vec![];
        let mut open_mkdir = false;
        ui.horizontal(|ui| {
            if !self.drives.is_empty() {
                egui::ComboBox::from_id_source("drive_combo").selected_text("Ổ đĩa").show_ui(ui, |ui| {
                    for d in &self.drives {
                        if ui.selectable_label(false, d).clicked() {
                            go = Some(PathBuf::from(d));
                        }
                    }
                });
            }
            if ui.button("Lên").clicked() {
                go = self.local.path.parent().map(|p| p.to_path_buf());
            }
            if ui.button("Làm mới").clicked() {
                refresh = true;
            }
            let r = ui.add(egui::TextEdit::singleline(&mut self.local.path_edit).desired_width(f32::INFINITY));
            if r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                go = Some(PathBuf::from(self.local.path_edit.as_str()));
            }
        });
        ui.horizontal(|ui| {
            let can = self.state == ConnState::Connected && !self.local.sel.is_empty();
            if ui.add_enabled(can, egui::Button::new("Tải lên →")).clicked() {
                for e in &self.local.entries {
                    if self.local.sel.contains(&e.name) {
                        up.push((e.name.clone(), e.is_dir));
                    }
                }
            }
            if ui.button("Thư mục mới").clicked() {
                open_mkdir = true;
            }
        });
        let ctrl = ui.input(|i| i.modifiers.command);
        let mut click: Option<String> = None;
        let mut dbl: Option<(String, bool)> = None;
        egui::ScrollArea::vertical().id_source("local_scroll").auto_shrink([false, false]).show(ui, |ui| {
            egui::Grid::new("local_grid").striped(true).num_columns(3).min_col_width(70.0).show(ui, |ui| {
                self.local.sort.header(ui, 0, "Tên");
                self.local.sort.header(ui, 1, "Kích thước");
                self.local.sort.header(ui, 2, "Sửa đổi");
                ui.end_row();
                let column = self.local.sort.column;
                let descending = self.local.sort.descending;
                self.local.entries.sort_by(|a,b| b.is_dir.cmp(&a.is_dir).then_with(|| {
                    let order = match column { 1 => a.size.cmp(&b.size), 2 => a.mtime.cmp(&b.mtime), _ => a.name.to_lowercase().cmp(&b.name.to_lowercase()) }.then_with(|| a.name.cmp(&b.name));
                    if descending { order.reverse() } else { order }
                }));
                for e in &self.local.entries {
                    let icon = if e.is_dir { "📁" } else { "📄" };
                    let r = ui.selectable_label(self.local.sel.contains(&e.name), format!("{icon} {}", e.name));
                    if r.secondary_clicked() && !self.local.sel.contains(&e.name) {
                        self.local.sel.clear();
                        self.local.sel.insert(e.name.clone());
                    }
                    r.context_menu(|ui| {
                        if e.is_dir && ui.button("Mở thư mục").clicked() {
                            dbl = Some((e.name.clone(), true)); ui.close_menu();
                        }
                        if ui.add_enabled(self.state == ConnState::Connected, egui::Button::new("Tải lên mục đã chọn")).clicked() {
                            up.extend(self.local.entries.iter().filter(|v| self.local.sel.contains(&v.name)).map(|v| (v.name.clone(), v.is_dir)));
                            ui.close_menu();
                        }
                        if ui.button("Sao chép tên").clicked() { ui.output_mut(|o| o.copied_text = e.name.clone()); ui.close_menu(); }
                        if ui.button("Thư mục mới").clicked() { open_mkdir = true; ui.close_menu(); }
                        if ui.button("Làm mới").clicked() { refresh = true; ui.close_menu(); }
                    });
                    if r.clicked() {
                        click = Some(e.name.clone());
                    }
                    if r.double_clicked() {
                        dbl = Some((e.name.clone(), e.is_dir));
                    }
                    ui.label(if e.is_dir { String::new() } else { fmt_size(e.size) });
                    ui.label(fmt_time(e.mtime));
                    ui.end_row();
                }
            });
        });
        if let Some(n) = click {
            if !ctrl {
                self.local.sel.clear();
                self.local.sel.insert(n);
            } else if !self.local.sel.remove(&n) {
                self.local.sel.insert(n);
            }
        }
        if let Some((n, is_dir)) = dbl {
            if is_dir {
                go = Some(self.local.path.join(n));
            } else if self.state == ConnState::Connected {
                up.push((n, false));
            }
        }
        if let Some(p) = go {
            self.local_go(p);
        } else if refresh {
            let p = self.local.path.clone();
            self.local_go(p);
        }
        for (n, is_dir) in up {
            self.request_transfer(Dir::Up, &n, is_dir);
        }
        if open_mkdir {
            self.prompt = Some(Prompt { kind: PromptKind::MkdirLocal, title: "Thư mục mới (máy tính)".into(), text: String::new() });
        }
    }

    fn remote_ui(&mut self, ui: &mut egui::Ui) {
        ui.heading(if self.state == ConnState::Connected { format!("Server: {}", self.qc.host) } else { "Server".to_string() });
        if self.state != ConnState::Connected {
            ui.label("Chưa kết nối.");
            return;
        }
        let mut go: Option<String> = None;
        let mut down: Vec<(String, bool)> = vec![];
        let mut open_mkdir = false;
        let mut rename: Option<String> = None;
        let mut delete = false;
        ui.horizontal(|ui| {
            if ui.button("Lên").clicked() {
                go = Some(parent_remote(&self.remote.path));
            }
            if ui.button("Làm mới").clicked() {
                go = Some(self.remote.path.clone());
            }
            let r = ui.add(egui::TextEdit::singleline(&mut self.remote.path_edit).desired_width(f32::INFINITY));
            if r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                go = Some(self.remote.path_edit.as_str().to_string());
            }
        });
        ui.horizontal(|ui| {
            let has = !self.remote.sel.is_empty();
            if ui.add_enabled(has, egui::Button::new("← Tải xuống")).clicked() {
                for e in &self.remote.entries {
                    if self.remote.sel.contains(&e.name) {
                        down.push((e.name.clone(), e.is_dir));
                    }
                }
            }
            if ui.button("Thư mục mới").clicked() {
                open_mkdir = true;
            }
            if ui.add_enabled(self.remote.sel.len() == 1, egui::Button::new("Đổi tên")).clicked() {
                rename = self.remote.sel.iter().next().cloned();
            }
            if ui.add_enabled(has, egui::Button::new("Xóa")).clicked() {
                delete = true;
            }
            if self.remote.loading {
                ui.spinner();
            }
        });
        let ctrl = ui.input(|i| i.modifiers.command);
        let mut click: Option<String> = None;
        let mut dbl: Option<(String, bool)> = None;
        egui::ScrollArea::vertical().id_source("remote_scroll").auto_shrink([false, false]).show(ui, |ui| {
            egui::Grid::new("remote_grid").striped(true).num_columns(3).min_col_width(70.0).show(ui, |ui| {
                self.remote.sort.header(ui, 0, "Tên");
                self.remote.sort.header(ui, 1, "Kích thước");
                self.remote.sort.header(ui, 2, "Sửa đổi");
                ui.end_row();
                let column = self.remote.sort.column;
                let descending = self.remote.sort.descending;
                self.remote.entries.sort_by(|a,b| b.is_dir.cmp(&a.is_dir).then_with(|| {
                    let order = match column { 1 => a.size.cmp(&b.size), 2 => a.mtime.cmp(&b.mtime), _ => a.name.to_lowercase().cmp(&b.name.to_lowercase()) }.then_with(|| a.name.cmp(&b.name));
                    if descending { order.reverse() } else { order }
                }));
                for e in &self.remote.entries {
                    let icon = if e.is_dir { "📁" } else { "📄" };
                    let r = ui.selectable_label(self.remote.sel.contains(&e.name), format!("{icon} {}", e.name));
                    if r.secondary_clicked() && !self.remote.sel.contains(&e.name) {
                        self.remote.sel.clear();
                        self.remote.sel.insert(e.name.clone());
                    }
                    r.context_menu(|ui| {
                        if e.is_dir && ui.button("Mở thư mục").clicked() {
                            dbl = Some((e.name.clone(), true)); ui.close_menu();
                        }
                        if ui.add_enabled(self.state == ConnState::Connected, egui::Button::new("Tải xuống mục đã chọn")).clicked() {
                            down.extend(self.remote.entries.iter().filter(|v| self.remote.sel.contains(&v.name)).map(|v| (v.name.clone(), v.is_dir)));
                            ui.close_menu();
                        }
                        if ui.button("Sao chép tên").clicked() { ui.output_mut(|o| o.copied_text = e.name.clone()); ui.close_menu(); }
                        if ui.button("Thư mục mới").clicked() { open_mkdir = true; ui.close_menu(); }
                        if ui.button("Đổi tên").clicked() { rename = Some(e.name.clone()); ui.close_menu(); }
                        if ui.button("Xóa mục đã chọn").clicked() { delete = true; ui.close_menu(); }
                        if ui.button("Làm mới").clicked() { go = Some(self.remote.path.clone()); ui.close_menu(); }
                    });
                    if r.clicked() {
                        click = Some(e.name.clone());
                    }
                    if r.double_clicked() {
                        dbl = Some((e.name.clone(), e.is_dir));
                    }
                    ui.label(if e.is_dir { String::new() } else { fmt_size(e.size) });
                    ui.label(fmt_time(e.mtime));
                    ui.end_row();
                }
            });
        });
        if let Some(n) = click {
            if !ctrl {
                self.remote.sel.clear();
                self.remote.sel.insert(n);
            } else if !self.remote.sel.remove(&n) {
                self.remote.sel.insert(n);
            }
        }
        if let Some((n, is_dir)) = dbl {
            if is_dir {
                go = Some(rjoin(&self.remote.path, &n));
            } else {
                down.push((n, false));
            }
        }
        if let Some(p) = go {
            self.remote_go(p);
        }
        for (n, is_dir) in down {
            self.request_transfer(Dir::Down, &n, is_dir);
        }
        if open_mkdir {
            self.prompt = Some(Prompt { kind: PromptKind::MkdirRemote, title: "Thư mục mới (server)".into(), text: String::new() });
        }
        if let Some(old) = rename {
            self.prompt = Some(Prompt { kind: PromptKind::RenameRemote(old.clone()), title: "Đổi tên".into(), text: old });
        }
        if delete {
            let items: Vec<(String, bool)> = self
                .remote
                .entries
                .iter()
                .filter(|e| self.remote.sel.contains(&e.name))
                .map(|e| (rjoin(&self.remote.path, &e.name), e.is_dir))
                .collect();
            self.confirm_delete = Some(items);
        }
    }

    fn queue_ui(&mut self, ui: &mut egui::Ui) {
        let mut cancel: Option<u64> = None;
        let mut retry: Option<u64> = None;
        for (dir, title) in [(Dir::Down, "Download"), (Dir::Up, "Upload")] {
            let (mut waiting, mut running, mut done, mut failed, mut cancelled, mut speed) = (0, 0, 0, 0, 0, 0.0);
            for x in self.xfers.iter().filter(|x| x.dir == dir) {
                match &x.status {
                    XStatus::Queued => waiting += 1,
                    XStatus::Running => { running += 1; speed += x.speed; }
                    XStatus::Done(_) => done += 1,
                    XStatus::Failed(_) => failed += 1,
                    XStatus::Cancelled => cancelled += 1,
                }
            }
            ui.label(format!("{title}: {} mục | Chờ: {waiting} | Đang truyền: {running} | Xong: {done} | Lỗi: {failed} | Hủy: {cancelled} | {}/s", waiting + running + done + failed + cancelled, fmt_size(speed as u64)));
        }
        if ui.button("Xóa mục đã xong").clicked() {
            self.xfers.retain(|x| matches!(x.status, XStatus::Queued | XStatus::Running));
        }
        egui::ScrollArea::both().id_source("queue_scroll").auto_shrink([false, false]).show(ui, |ui| {
            for x in &self.xfers {
                ui.horizontal(|ui| {
                    ui.label(if x.dir == Dir::Up { "⬆" } else { "⬇" });
                    ui.label(RichText::new(&x.name).strong()).context_menu(|ui| {
                        if ui.add_enabled(matches!(x.status, XStatus::Queued | XStatus::Running), egui::Button::new("Hủy")).clicked() { cancel = Some(x.id); ui.close_menu(); }
                        if ui.add_enabled(matches!(x.status, XStatus::Failed(_) | XStatus::Cancelled), egui::Button::new("Thử lại (resume)")).clicked() { retry = Some(x.id); ui.close_menu(); }
                        if ui.button("Sao chép tên").clicked() { ui.output_mut(|o| o.copied_text = x.name.clone()); ui.close_menu(); }
                    });
                    ui.label(x.chunks.map(|n| format!("~{n} chunk")).unwrap_or_else(|| "Chunk: —".into()));
                    match &x.status {
                        XStatus::Queued => {
                            ui.label("Đang chờ");
                        }
                        XStatus::Running => {
                            let frac = if x.total > 0 { x.done as f32 / x.total as f32 } else { 0.0 };
                            ui.add(egui::ProgressBar::new(frac).desired_width(220.0).show_percentage());
                            ui.label(format!("{} / {}", fmt_size(x.done), fmt_size(x.total)));
                            if x.speed > 0.0 {
                                ui.label(format!("{}/s · ETA {}s", fmt_size(x.speed as u64), (x.total.saturating_sub(x.done) as f64 / x.speed).ceil() as u64));
                            }
                            if !x.label.is_empty() {
                                ui.label(&x.label);
                            }
                        }
                        XStatus::Done(m) => {
                            ui.colored_label(Color32::from_rgb(90, 200, 120), format!("✔ 100% · {m} · {}s", x.elapsed.map(|d| d.as_secs()).unwrap_or(0)));
                        }
                        XStatus::Failed(m) => {
                            ui.colored_label(Color32::from_rgb(230, 90, 90), format!("✖ {m}"));
                        }
                        XStatus::Cancelled => {
                            ui.label("Đã hủy");
                        }
                    }
                    if matches!(x.status, XStatus::Queued | XStatus::Running) && ui.small_button("Hủy").clicked() {
                        cancel = Some(x.id);
                    }
                    if matches!(x.status, XStatus::Failed(_) | XStatus::Cancelled) && ui.small_button("Thử lại (resume)").clicked() {
                        retry = Some(x.id);
                    }
                });
            }
        });
        if let Some(id) = cancel {
            if let Some(x) = self.xfers.iter().find(|x| x.id == id) {
                x.cancel.store(true, Ordering::Relaxed);
            }
        }
        if let Some(id) = retry {
            self.retry(id);
        }
    }

    fn schedule_ui(&mut self, ui: &mut egui::Ui) {
        let arc = self.cfg.clone();
        let mut cfg = arc.lock().unwrap();
        let site_names: Vec<String> = cfg.sites.iter().map(|s| s.name.clone()).collect();
        let mut dirty = false;
        let mut remove: Option<String> = None;
        ui.label("Tác vụ chạy tự động khi ứng dụng đang mở (hoặc dùng sftp-cli daemon để chạy nền). Host key của site phải được tin cậy trước.");
        egui::ScrollArea::vertical().id_source("sched_scroll").auto_shrink([false, false]).show(ui, |ui| {
            if cfg.jobs.is_empty() {
                ui.label("Chưa có tác vụ. Dùng \"Đồng bộ thư mục…\" → \"Lưu thành tác vụ định kỳ\".");
            }
            for job in cfg.jobs.iter_mut() {
                ui.group(|ui| {
                    ui.horizontal(|ui| {
                        dirty |= ui.checkbox(&mut job.enabled, "Bật").changed();
                        dirty |= ui.add(egui::TextEdit::singleline(&mut job.name).desired_width(160.0)).changed();
                        ui.label("Site:");
                        egui::ComboBox::from_id_source(format!("jsite{}", job.id)).selected_text(job.site.clone()).show_ui(ui, |ui| {
                            for n in &site_names {
                                if ui.selectable_label(job.site == *n, n).clicked() {
                                    job.site = n.clone();
                                    dirty = true;
                                }
                            }
                        });
                        egui::ComboBox::from_id_source(format!("jdir{}", job.id)).selected_text(job.direction.label()).show_ui(ui, |ui| {
                            for d in SyncDirection::ALL {
                                dirty |= ui.selectable_value(&mut job.direction, d, d.label()).changed();
                            }
                        });
                        if job.direction != SyncDirection::Bidirectional {
                            dirty |= ui.checkbox(&mut job.delete_extraneous, "Xóa file thừa ở đích").changed();
                        }
                    });
                    ui.horizontal(|ui| {
                        ui.label("Máy:");
                        dirty |= ui.add(egui::TextEdit::singleline(&mut job.local_dir).desired_width(260.0)).changed();
                        ui.label("Server:");
                        dirty |= ui.add(egui::TextEdit::singleline(&mut job.remote_dir).desired_width(220.0)).changed();
                    });
                    ui.horizontal(|ui| {
                        ui.label("Loại trừ thêm (cách nhau bằng ;):");
                        dirty |= ui.add(egui::TextEdit::singleline(&mut job.exclude).desired_width(360.0)).changed();
                    });
                    ui.horizontal(|ui| {
                        let mut kind = if matches!(job.schedule, Schedule::EveryMinutes(_)) { 0 } else { 1 };
                        let old = kind;
                        egui::ComboBox::from_id_source(format!("jsch{}", job.id))
                            .selected_text(if kind == 0 { "Lặp theo chu kỳ" } else { "Hằng ngày" })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut kind, 0, "Lặp theo chu kỳ");
                                ui.selectable_value(&mut kind, 1, "Hằng ngày");
                            });
                        if kind != old {
                            job.schedule = if kind == 0 { Schedule::EveryMinutes(60) } else { Schedule::DailyAt { hour: 2, minute: 0 } };
                            dirty = true;
                        }
                        match &mut job.schedule {
                            Schedule::EveryMinutes(n) => {
                                dirty |= ui.add(egui::DragValue::new(n).clamp_range(1..=10080).prefix("mỗi ").suffix(" phút")).changed();
                            }
                            Schedule::DailyAt { hour, minute } => {
                                dirty |= ui.add(egui::DragValue::new(hour).clamp_range(0..=23).suffix(" giờ")).changed();
                                dirty |= ui.add(egui::DragValue::new(minute).clamp_range(0..=59).suffix(" phút")).changed();
                            }
                        }
                        ui.label(format!("({})", next_run_text(job)));
                        ui.separator();
                        let running = self.scheduler.is_running(&job.id);
                        if running {
                            if ui.button("Dừng").clicked() {
                                self.scheduler.cancel(&job.id);
                            }
                        } else if ui.button("Chạy ngay").clicked() {
                            self.scheduler.run_now(&job.id);
                        }
                        if ui.button("Xóa").clicked() {
                            remove = Some(job.id.clone());
                        }
                    });
                    if let Some(p) = self.job_progress.get(&job.id) {
                        ui.label(RichText::new(format!("Đang chạy: {p}")).color(Color32::from_rgb(120, 170, 255)));
                    } else if let Some(r) = &job.last_result {
                        let when = job.last_run.clone().unwrap_or_default();
                        ui.label(format!("Lần cuối {}: {r}", when.get(0..19).unwrap_or(&when).replace('T', " ")));
                    }
                });
            }
        });
        if let Some(id) = remove {
            cfg.jobs.retain(|j| j.id != id);
            dirty = true;
        }
        if dirty {
            let _ = cfg.save();
        }
    }

    fn settings_ui(&mut self, ui: &mut egui::Ui) {
        let arc = self.cfg.clone();
        let mut cfg = arc.lock().unwrap();
        let mut dirty = false;
        ui.horizontal(|ui| {
            ui.label("Cỡ chữ / giao diện:");
            dirty |= ui.add(egui::Slider::new(&mut cfg.defaults.ui_zoom_percent, 80..=180).suffix("%" )).changed();
            if ui.button("Mặc định 100%").clicked() { cfg.defaults.ui_zoom_percent = 100; dirty = true; }
        });
        ui.ctx().set_zoom_factor(cfg.defaults.ui_zoom_percent as f32 / 100.0);
        ui.separator();
        let cur = cfg.defaults.on_conflict;
        ui.horizontal(|ui| {
            ui.label("Khi file đích đã tồn tại:");
            egui::ComboBox::from_id_source("conflict_default").selected_text(cur.label()).show_ui(ui, |ui| {
                for a in ConflictAction::ALL {
                    dirty |= ui.selectable_value(&mut cfg.defaults.on_conflict, a, a.label()).changed();
                }
            });
        });
        ui.label("Áp dụng cho upload/download file lẻ và tải từ URL (\"Hỏi mỗi lần\" khi tải từ URL = giữ cả hai). Thư mục và đồng bộ chỉ chép file mới hơn hoặc khác kích thước.");
        ui.separator();
        ui.label(RichText::new("Truyền nhiều luồng").strong());
        ui.horizontal(|ui| {
            ui.label("Số file truyền song song (cả tải từ URL):");
            dirty |= ui.add(egui::DragValue::new(&mut cfg.defaults.parallel_files).clamp_range(1..=8)).changed();
            ui.label("Số luồng cho mỗi file lớn:");
            dirty |= ui.add(egui::DragValue::new(&mut cfg.defaults.threads_per_file).clamp_range(1..=8)).changed();
            ui.label("chỉ với file từ");
            dirty |= ui.add(egui::DragValue::new(&mut cfg.defaults.segment_min_mb).clamp_range(1..=100_000).suffix(" MB")).changed();
        });
        ui.label("Mỗi luồng dùng một kết nối SFTP riêng nên tổng kết nối tối đa ≈ số file × số luồng. Server hạn chế kết nối (MaxSessions/fail2ban) thì giảm bớt. Hàng đợi truyền trong cửa sổ chính áp dụng các giá trị này từ lần kết nối sau; \"Đồng bộ thư mục…\" và tác vụ định kỳ luôn dùng giá trị hiện tại.");
        ui.separator();
        ui.label("Danh sách loại trừ chung — mỗi dòng một mẫu, hỗ trợ * và ?, dòng bắt đầu bằng # là chú thích. Áp dụng cho truyền thư mục, đồng bộ và tác vụ định kỳ (file bị loại trừ cũng không bị xóa ở đích).");
        dirty |= ui
            .add(egui::TextEdit::multiline(&mut cfg.defaults.exclude).desired_rows(5).desired_width(f32::INFINITY).font(egui::TextStyle::Monospace))
            .changed();
        ui.label("Ví dụ: *.tmp · node_modules · .git · build/cache (có dấu / là đường dẫn tương đối)");
        if dirty {
            let _ = cfg.save();
        }
    }

    fn conflict_dialog(&mut self, ctx: &egui::Context) {
        let Some(c) = self.pending_conflicts.pop_front() else { return };
        let remaining = self.pending_conflicts.len();
        let mut decision: Option<Option<ConflictAction>> = None;
        let (src_label, dst_label) = if c.dir == Dir::Up { ("Máy tính (nguồn)", "Server (đích)") } else { ("Server (nguồn)", "Máy tính (đích)") };
        egui::Window::new("File đã tồn tại")
            .collapsible(false)
            .resizable(false)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ctx, |ui| {
                ui.label(RichText::new(&c.name).strong());
                egui::Grid::new("conflict_grid").num_columns(3).show(ui, |ui| {
                    ui.label(src_label);
                    ui.label(fmt_size(c.src_size));
                    ui.label(fmt_time(c.src_mtime));
                    ui.end_row();
                    ui.label(dst_label);
                    ui.label(fmt_size(c.dst_size));
                    ui.label(fmt_time(c.dst_mtime));
                    ui.end_row();
                });
                ui.horizontal_wrapped(|ui| {
                    for a in ConflictAction::CHOICES {
                        if ui.button(a.label()).clicked() {
                            decision = Some(Some(a));
                        }
                    }
                });
                ui.checkbox(&mut self.conflict_apply_all, format!("Áp dụng cho các file còn lại ({remaining})"));
                ui.checkbox(&mut self.conflict_make_default, "Đặt làm hành động mặc định");
                if ui.button("Hủy tất cả").clicked() {
                    decision = Some(None);
                }
            });
        match decision {
            None => self.pending_conflicts.push_front(c),
            Some(None) => {
                self.pending_conflicts.clear();
                self.log("Đã hủy các file trùng tên đang chờ");
            }
            Some(Some(a)) => {
                if self.conflict_make_default {
                    let arc = self.cfg.clone();
                    let mut cfg = arc.lock().unwrap();
                    cfg.defaults.on_conflict = a;
                    let _ = cfg.save();
                }
                self.resolve_conflict(c, a);
                if self.conflict_apply_all {
                    let rest: Vec<PendingConflict> = self.pending_conflicts.drain(..).collect();
                    for r in rest {
                        self.resolve_conflict(r, a);
                    }
                }
                self.conflict_apply_all = false;
                self.conflict_make_default = false;
            }
        }
    }

    fn dialogs(&mut self, ctx: &egui::Context) {
        self.conflict_dialog(ctx);
        // prompt nhập tên
        if let Some(mut p) = self.prompt.take() {
            let mut decision: Option<bool> = None;
            egui::Window::new(p.title.clone())
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    let r = ui.add(egui::TextEdit::singleline(&mut p.text).desired_width(300.0));
                    r.request_focus();
                    ui.horizontal(|ui| {
                        if ui.button("OK").clicked() || (r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter))) {
                            decision = Some(true);
                        }
                        if ui.button("Hủy").clicked() {
                            decision = Some(false);
                        }
                    });
                });
            match decision {
                None => self.prompt = Some(p),
                Some(false) => {}
                Some(true) => {
                    let name = p.text.as_str().to_string();
                    if !name.is_empty() && !name.contains('/') && !name.contains('\\') {
                        match p.kind {
                            PromptKind::MkdirLocal => {
                                if let Err(e) = std::fs::create_dir(self.local.path.join(&name)) {
                                    self.status = format!("Không tạo được thư mục: {e}");
                                }
                                let path = self.local.path.clone();
                                self.local_go(path);
                            }
                            PromptKind::MkdirRemote => {
                                if let Some(c) = &self.conn {
                                    let _ = c.browse_tx.send(BrowseCmd::Mkdir(rjoin(&self.remote.path, &name)));
                                }
                            }
                            PromptKind::RenameRemote(old) => {
                                if let Some(c) = &self.conn {
                                    let _ = c.browse_tx.send(BrowseCmd::Rename(rjoin(&self.remote.path, &old), rjoin(&self.remote.path, &name)));
                                }
                            }
                        }
                    } else {
                        self.status = "Tên không hợp lệ".into();
                    }
                }
            }
        }

        // xác nhận xóa
        if let Some(items) = self.confirm_delete.take() {
            let mut decision: Option<bool> = None;
            egui::Window::new("Xác nhận xóa")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.label(format!("Xóa {} mục trên server? Thư mục sẽ bị xóa cùng toàn bộ nội dung.", items.len()));
                    for (p, _) in items.iter().take(8) {
                        ui.label(p);
                    }
                    ui.horizontal(|ui| {
                        if ui.button(RichText::new("Xóa").color(Color32::from_rgb(230, 90, 90))).clicked() {
                            decision = Some(true);
                        }
                        if ui.button("Hủy").clicked() {
                            decision = Some(false);
                        }
                    });
                });
            match decision {
                None => self.confirm_delete = Some(items),
                Some(true) => {
                    if let Some(c) = &self.conn {
                        let _ = c.browse_tx.send(BrowseCmd::Delete(items));
                    }
                }
                Some(false) => {}
            }
        }

        // xác nhận host key
        if let Some(h) = self.pending_hostkey.take() {
            let mut decision: Option<bool> = None;
            egui::Window::new("Xác nhận host key")
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.label(format!("Lần đầu kết nối tới {}:{}.", h.host, h.port));
                    ui.label("Hãy đối chiếu fingerprint với quản trị viên server trước khi tin cậy:");
                    ui.add(egui::TextEdit::multiline(&mut h.fp.clone()).desired_width(520.0).desired_rows(2).font(egui::TextStyle::Monospace));
                    ui.horizontal(|ui| {
                        if ui.button("Tin cậy và kết nối").clicked() {
                            decision = Some(true);
                        }
                        if ui.button("Hủy").clicked() {
                            decision = Some(false);
                        }
                    });
                });
            match decision {
                None => self.pending_hostkey = Some(h),
                Some(true) => {
                    match hostkeys::trust(&h.host, h.port, &h.fp) {
                        Ok(()) => {
                            self.log(format!("Đã tin cậy host key {}", h.fp));
                            self.connect();
                        }
                        Err(e) => self.status = format!("Không lưu được host key: {e:#}"),
                    }
                }
                Some(false) => self.status = "Đã hủy kết nối".into(),
            }
        }

        self.sync_window(ctx);
    }

    fn sync_window(&mut self, ctx: &egui::Context) {
        let Some(mut w) = self.sync_win.take() else { return };
        let mut open = true;
        let mut do_preview = false;
        let mut do_run = false;
        let mut save_job = false;
        let connected = self.state == ConnState::Connected;
        egui::Window::new("Đồng bộ thư mục").open(&mut open).default_width(640.0).show(ctx, |ui| {
            egui::Grid::new("sync_grid").num_columns(2).show(ui, |ui| {
                ui.label("Thư mục máy:");
                ui.add(egui::TextEdit::singleline(&mut w.local).desired_width(420.0));
                ui.end_row();
                ui.label("Thư mục server:");
                ui.add(egui::TextEdit::singleline(&mut w.remote).desired_width(420.0));
                ui.end_row();
                ui.label("Loại trừ thêm:");
                ui.add(egui::TextEdit::singleline(&mut w.exclude).desired_width(420.0).hint_text("*.log; build; .git  (cộng thêm vào danh sách chung)"));
                ui.end_row();
                ui.label("Hướng:");
                egui::ComboBox::from_id_source("sync_dir").selected_text(w.direction.label()).show_ui(ui, |ui| {
                    for d in SyncDirection::ALL {
                        ui.selectable_value(&mut w.direction, d, d.label());
                    }
                });
                ui.end_row();
            });
            if w.direction != SyncDirection::Bidirectional {
                ui.checkbox(&mut w.delete, "Xóa file thừa ở đích (chế độ gương)");
            } else {
                ui.label("Hai chiều: bản mới hơn thắng, không xóa file nào.");
            }
            ui.horizontal(|ui| {
                let idle = !w.running;
                if ui.add_enabled(idle && connected, egui::Button::new("Xem trước")).clicked() {
                    do_preview = true;
                }
                if ui.add_enabled(idle && connected, egui::Button::new(RichText::new("Chạy đồng bộ").strong())).clicked() {
                    do_run = true;
                }
                if ui.add_enabled(!idle, egui::Button::new("Hủy")).clicked() {
                    w.cancel.store(true, Ordering::Relaxed);
                }
                if ui.button("Lưu thành tác vụ định kỳ").clicked() {
                    save_job = true;
                }
            });
            if !connected {
                ui.label("Hãy kết nối server trước khi xem trước / chạy.");
            }
            if w.running {
                let frac = if w.total > 0 { w.done as f32 / w.total as f32 } else { 0.0 };
                ui.add(egui::ProgressBar::new(frac).show_percentage());
                ui.label(&w.label);
            }
            if !w.summary.is_empty() {
                ui.label(RichText::new(&w.summary).strong());
            }
            egui::ScrollArea::vertical().id_source("sync_plan").max_height(220.0).show(ui, |ui| {
                for a in w.plan.iter().take(500) {
                    ui.label(a.describe());
                }
                if w.plan.len() > 500 {
                    ui.label(format!("... và {} thao tác nữa", w.plan.len() - 500));
                }
            });
        });
        self.sync_win = Some(w);
        if !open {
            if let Some(w) = &self.sync_win {
                w.cancel.store(true, Ordering::Relaxed);
            }
            self.sync_win = None;
            return;
        }
        if do_preview {
            self.start_sync(false);
        }
        if do_run {
            self.start_sync(true);
        }
        if save_job {
            let site_name = self.qc.name.clone();
            let known = self.cfg.lock().unwrap().site(&site_name).is_some();
            if !known {
                self.status = "Hãy đặt tên và bấm \"Lưu site\" trước khi tạo tác vụ định kỳ".into();
            } else if let Some(w) = &self.sync_win {
                let mut job = SyncJob::new(&format!("{} → {}", w.local, w.remote), &site_name);
                job.local_dir = w.local.as_str().to_string();
                job.remote_dir = w.remote.as_str().to_string();
                job.exclude = w.exclude.trim().to_string();
                job.direction = w.direction;
                job.delete_extraneous = w.delete && w.direction != SyncDirection::Bidirectional;
                let arc = self.cfg.clone();
                let mut cfg = arc.lock().unwrap();
                cfg.jobs.push(job);
                let _ = cfg.save();
                drop(cfg);
                self.tab = Tab::Schedule;
                self.status = "Đã thêm tác vụ định kỳ — chỉnh lịch ở tab \"Lịch đồng bộ\"".into();
            }
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll();
        if self.inactive.iter().any(|(_, s)| s.xfers.iter().any(|x| matches!(x.status, XStatus::Running))) { ctx.request_repaint_after(std::time::Duration::from_millis(500)); }
        for x in &mut self.xfers {
            if matches!(x.status, XStatus::Running) {
                if x.last_t.map_or(false, |t| t.elapsed().as_secs_f64() > 2.0) { x.speed = 0.0; }
                ctx.request_repaint_after(std::time::Duration::from_millis(500));
            }
        }

        egui::TopBottomPanel::top("conn_panel").show(ctx, |ui| {
            ui.add_space(4.0);
            self.site_tabs(ui);
            self.top_ui(ui);
            ui.add_space(4.0);
        });

        egui::TopBottomPanel::bottom("bottom_panel")
            .resizable(true)
            .default_height(240.0)
            .min_height(120.0)
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.selectable_value(&mut self.tab, Tab::Queue, "Hàng đợi truyền");
                    ui.selectable_value(&mut self.tab, Tab::Web, "Tải từ URL");
                    ui.selectable_value(&mut self.tab, Tab::Video, "Tải video");
                    ui.selectable_value(&mut self.tab, Tab::Schedule, "Lịch đồng bộ");
                    ui.selectable_value(&mut self.tab, Tab::Settings, "Cài đặt");
                    ui.selectable_value(&mut self.tab, Tab::Log, "Nhật ký");
                    ui.separator();
                    ui.label(&self.status);
                });
                ui.separator();
                match self.tab {
                    Tab::Queue => self.queue_ui(ui),
                    Tab::Web => self.web_ui(ui),
                    Tab::Video => self.video_ui(ui),
                    Tab::Schedule => self.schedule_ui(ui),
                    Tab::Settings => { egui::ScrollArea::both().id_source("settings_scroll").show(ui, |ui| self.settings_ui(ui)); },
                    Tab::Log => {
                        egui::ScrollArea::vertical().id_source("log_scroll").stick_to_bottom(true).auto_shrink([false, false]).show(ui, |ui| {
                            for l in &self.log {
                                ui.label(RichText::new(l).monospace());
                            }
                        });
                    }
                }
            });

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.columns(2, |cols| {
                self.local_ui(&mut cols[0]);
                self.remote_ui(&mut cols[1]);
            });
        });

        self.dialogs(ctx);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        if let Some(w) = &self.sync_win { w.cancel.store(true, Ordering::Relaxed); }
        self.disconnect();
        for (_, session) in &mut self.inactive {
            for x in &session.xfers { x.cancel.store(true, Ordering::Relaxed); }
            if let Some(w) = &session.sync_win { w.cancel.store(true, Ordering::Relaxed); }
        }
        self.scheduler.stop();
    }
}
