//! Engine đồng bộ thư mục: lập kế hoạch (plan) rồi thực thi (execute).
//! So sánh theo kích thước + thời gian sửa (dung sai 2 giây).

use crate::client::{rjoin, Client, TransferOpts};
use crate::config::SyncDirection;
use crate::filter::Filter;
use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

#[derive(Clone, Debug)]
pub struct FileInfo {
    pub is_dir: bool,
    pub size: u64,
    pub mtime: u64,
}

#[derive(Clone, Debug)]
pub enum Action {
    /// (đường dẫn tương đối, kích thước byte)
    Upload(String, u64),
    Download(String, u64),
    MkdirRemote(String),
    MkdirLocal(String),
    DeleteRemote { rel: String, is_dir: bool },
    DeleteLocal { rel: String, is_dir: bool },
    Conflict { rel: String, reason: String },
}

impl Action {
    pub fn describe(&self) -> String {
        match self {
            Action::Upload(r, _) => format!("⬆ Upload  {r}"),
            Action::Download(r, _) => format!("⬇ Download  {r}"),
            Action::MkdirRemote(r) => format!("＋ Tạo thư mục trên server  {r}"),
            Action::MkdirLocal(r) => format!("＋ Tạo thư mục trên máy  {r}"),
            Action::DeleteRemote { rel, .. } => format!("✖ Xóa trên server  {rel}"),
            Action::DeleteLocal { rel, .. } => format!("✖ Xóa trên máy  {rel}"),
            Action::Conflict { rel, reason } => format!("⚠ Xung đột  {rel}: {reason}"),
        }
    }
}

#[derive(Clone, Debug)]
pub enum SyncEvent {
    Planned { total: usize, bytes: u64 },
    Start { index: usize, label: String },
    /// Tiến độ tổng (byte) của tất cả file đang truyền
    Overall { done: u64, total: u64 },
    ActionDone { index: usize },
    ActionFailed { index: usize, error: String },
}

#[derive(Clone, Debug, Default)]
pub struct SyncReport {
    pub uploaded: u32,
    pub downloaded: u32,
    pub deleted: u32,
    pub dirs: u32,
    pub conflicts: u32,
    pub errors: Vec<String>,
    pub cancelled: bool,
}

impl SyncReport {
    pub fn summary(&self) -> String {
        let mut s = format!(
            "↑{} ↓{} xóa {} thư mục {}",
            self.uploaded, self.downloaded, self.deleted, self.dirs
        );
        if self.conflicts > 0 {
            s += &format!(", {} xung đột", self.conflicts);
        }
        if !self.errors.is_empty() {
            s += &format!(", {} lỗi (vd: {})", self.errors.len(), self.errors[0]);
        }
        if self.cancelled {
            s += " [đã hủy]";
        }
        s
    }
    pub fn ok(&self) -> bool {
        self.errors.is_empty() && !self.cancelled
    }
}

pub fn local_path(root: &Path, rel: &str) -> PathBuf {
    let mut p = root.to_path_buf();
    if !rel.is_empty() {
        for c in rel.split('/') {
            p.push(c);
        }
    }
    p
}

fn remote_path(root: &str, rel: &str) -> String {
    if rel.is_empty() {
        root.to_string()
    } else {
        rjoin(root, rel)
    }
}

fn is_part(name: &str) -> bool {
    name.ends_with(".part")
}

fn walk_local(root: &Path, filter: &Filter) -> Result<BTreeMap<String, FileInfo>> {
    let mut out = BTreeMap::new();
    fn rec(dir: &Path, rel: &str, out: &mut BTreeMap<String, FileInfo>, filter: &Filter) -> Result<()> {
        for e in fs::read_dir(dir).with_context(|| format!("Không đọc được {}", dir.display()))? {
            let e = e?;
            let name = e.file_name().to_string_lossy().to_string();
            if is_part(&name) {
                continue;
            }
            let ft = e.file_type()?;
            if ft.is_symlink() {
                continue;
            }
            let r = if rel.is_empty() { name } else { format!("{rel}/{name}") };
            if filter.is_excluded(&r) {
                continue;
            }
            let md = e.metadata()?;
            let mtime = md
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            if ft.is_dir() {
                out.insert(r.clone(), FileInfo { is_dir: true, size: 0, mtime });
                rec(&e.path(), &r, out, filter)?;
            } else {
                out.insert(r, FileInfo { is_dir: false, size: md.len(), mtime });
            }
        }
        Ok(())
    }
    if root.is_dir() {
        rec(root, "", &mut out, filter)?;
    }
    Ok(out)
}

fn walk_remote(client: &mut Client, root: &str, filter: &Filter) -> Result<BTreeMap<String, FileInfo>> {
    let mut out = BTreeMap::new();
    fn rec(c: &mut Client, dir: &str, rel: &str, out: &mut BTreeMap<String, FileInfo>, filter: &Filter) -> Result<()> {
        for e in c.list(dir)? {
            if is_part(&e.name) || e.is_symlink {
                continue;
            }
            let r = if rel.is_empty() { e.name.clone() } else { format!("{rel}/{}", e.name) };
            if filter.is_excluded(&r) {
                continue;
            }
            if e.is_dir {
                out.insert(r.clone(), FileInfo { is_dir: true, size: 0, mtime: e.mtime });
                rec(c, &rjoin(dir, &e.name), &r, out, filter)?;
            } else {
                out.insert(r, FileInfo { is_dir: false, size: e.size, mtime: e.mtime });
            }
        }
        Ok(())
    }
    if client.is_dir(root) {
        rec(client, root, "", &mut out, filter)?;
    }
    Ok(out)
}

/// Lập kế hoạch. File/thư mục khớp `filter` bị bỏ qua ở cả hai phía (kể cả khi xóa file thừa). Một chiều: chỉ ghi đè khi nguồn mới hơn (>2s) hoặc khác kích thước.
pub fn plan(
    client: &mut Client,
    local_root: &Path,
    remote_root: &str,
    dir: SyncDirection,
    delete_extraneous: bool,
    filter: &Filter,
) -> Result<Vec<Action>> {
    let exact = crate::localfs::exact_path(local_root)?;
    let local = walk_local(&exact, filter)?;
    let remote = walk_remote(client, remote_root, filter)?;
    let mut actions = Vec::new();
    let mut deletes = Vec::new();

    let newer = |a: &FileInfo, b: &FileInfo| a.mtime > b.mtime + 2;
    let same = |a: &FileInfo, b: &FileInfo| a.size == b.size && a.mtime.abs_diff(b.mtime) <= 2;

    match dir {
        SyncDirection::LocalToRemote | SyncDirection::RemoteToLocal => {
            let l2r = dir == SyncDirection::LocalToRemote;
            let (src, dst) = if l2r { (&local, &remote) } else { (&remote, &local) };
            for (rel, s) in src {
                match dst.get(rel) {
                    None => actions.push(match (l2r, s.is_dir) {
                        (true, true) => Action::MkdirRemote(rel.clone()),
                        (true, false) => Action::Upload(rel.clone(), s.size),
                        (false, true) => Action::MkdirLocal(rel.clone()),
                        (false, false) => Action::Download(rel.clone(), s.size),
                    }),
                    Some(d) if d.is_dir != s.is_dir => actions.push(Action::Conflict {
                        rel: rel.clone(),
                        reason: "một bên là thư mục, một bên là file".into(),
                    }),
                    Some(d) if !s.is_dir && (s.size != d.size || newer(s, d)) => {
                        actions.push(if l2r { Action::Upload(rel.clone(), s.size) } else { Action::Download(rel.clone(), s.size) })
                    }
                    _ => {}
                }
            }
            if delete_extraneous {
                for (rel, d) in dst {
                    if !src.contains_key(rel) {
                        deletes.push(if l2r {
                            Action::DeleteRemote { rel: rel.clone(), is_dir: d.is_dir }
                        } else {
                            Action::DeleteLocal { rel: rel.clone(), is_dir: d.is_dir }
                        });
                    }
                }
            }
        }
        SyncDirection::Bidirectional => {
            let mut keys: Vec<&String> = local.keys().chain(remote.keys()).collect();
            keys.sort();
            keys.dedup();
            for rel in keys {
                match (local.get(rel), remote.get(rel)) {
                    (Some(l), None) => actions.push(if l.is_dir {
                        Action::MkdirRemote(rel.clone())
                    } else {
                        Action::Upload(rel.clone(), l.size)
                    }),
                    (None, Some(r)) => actions.push(if r.is_dir {
                        Action::MkdirLocal(rel.clone())
                    } else {
                        Action::Download(rel.clone(), r.size)
                    }),
                    (Some(l), Some(r)) => {
                        if l.is_dir != r.is_dir {
                            actions.push(Action::Conflict {
                                rel: rel.clone(),
                                reason: "một bên là thư mục, một bên là file".into(),
                            });
                        } else if !l.is_dir && !same(l, r) {
                            if l.mtime > r.mtime + 2 {
                                actions.push(Action::Upload(rel.clone(), l.size));
                            } else if r.mtime > l.mtime + 2 {
                                actions.push(Action::Download(rel.clone(), r.size));
                            } else {
                                actions.push(Action::Conflict {
                                    rel: rel.clone(),
                                    reason: "cùng thời gian nhưng khác kích thước".into(),
                                });
                            }
                        }
                    }
                    (None, None) => {}
                }
            }
        }
    }

    // Xóa: con trước, cha sau
    deletes.sort_by(|a, b| key_of(b).cmp(key_of(a)));
    actions.extend(deletes);
    Ok(actions)
}

fn key_of(a: &Action) -> &str {
    match a {
        Action::DeleteRemote { rel, .. } | Action::DeleteLocal { rel, .. } => rel,
        _ => "",
    }
}

fn exec_simple(client: &mut Client, lr: &Path, rr: &str, a: &Action, rep: &mut SyncReport) -> Result<()> {
    match a {
        Action::MkdirRemote(rel) => {
            client.mkdir(&remote_path(rr, rel))?;
            rep.dirs += 1;
        }
        Action::MkdirLocal(rel) => {
            let p = local_path(lr, rel);
            fs::create_dir_all(&p).with_context(|| format!("Local path {:?}", p))?;
            rep.dirs += 1;
        }
        Action::DeleteRemote { rel, is_dir } => {
            let p = remote_path(rr, rel);
            if *is_dir { client.rmdir(&p)? } else { client.remove_file(&p)? }
            rep.deleted += 1;
        }
        Action::DeleteLocal { rel, is_dir } => {
            let p = local_path(lr, rel);
            if *is_dir { fs::remove_dir(&p)? } else { fs::remove_file(&p)? }
            rep.deleted += 1;
        }
        Action::Conflict { .. } => rep.conflicts += 1,
        Action::Upload(..) | Action::Download(..) => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_simple_phase(
    idxs: &[usize],
    actions: &[Action],
    client: &mut Client,
    lr: &Path,
    rr: &str,
    rep: &mut SyncReport,
    cancel: &AtomicBool,
    on_event: &mut (dyn FnMut(SyncEvent) + Send),
) -> bool {
    for &i in idxs {
        if cancel.load(Ordering::Relaxed) {
            rep.cancelled = true;
            return false;
        }
        let a = &actions[i];
        on_event(SyncEvent::Start { index: i, label: a.describe() });
        match exec_simple(client, lr, rr, a, rep) {
            Ok(()) => on_event(SyncEvent::ActionDone { index: i }),
            Err(e) => {
                let msg = format!("{}: {e:#}", a.describe());
                on_event(SyncEvent::ActionFailed { index: i, error: msg.clone() });
                rep.errors.push(msg);
            }
        }
    }
    true
}

/// Thực thi kế hoạch: tạo thư mục -> truyền file (song song `opts.parallel_files` luồng,
/// mỗi file lớn có thể chia `opts.threads_per_file` đoạn) -> xóa/ghi nhận xung đột.
pub fn execute(
    client: &mut Client,
    local_root: &Path,
    remote_root: &str,
    actions: &[Action],
    opts: &TransferOpts,
    cancel: &AtomicBool,
    on_event: &mut (dyn FnMut(SyncEvent) + Send),
) -> SyncReport {
    let mut rep = SyncReport::default();
    let exact = match crate::localfs::exact_path(local_root) {
        Ok(p) => p,
        Err(e) => { rep.errors.push(format!("Local path {:?}: {e}", local_root)); return rep; }
    };
    let local_root = exact.as_path();
    let total_bytes: u64 = actions
        .iter()
        .map(|a| match a {
            Action::Upload(_, s) | Action::Download(_, s) => *s,
            _ => 0,
        })
        .sum();
    on_event(SyncEvent::Planned { total: actions.len(), bytes: total_bytes });

    if let Err(e) = fs::create_dir_all(local_root) {
        rep.errors.push(format!("Không tạo được thư mục gốc trên máy: {e}"));
        return rep;
    }
    let needs_remote_root = actions.iter().any(|a| matches!(a, Action::Upload(..) | Action::MkdirRemote(_)));
    if needs_remote_root && !client.is_dir(remote_root) {
        if let Err(e) = client.mkdir_all(remote_root) {
            rep.errors.push(format!("Không tạo được thư mục gốc trên server: {e:#}"));
            return rep;
        }
    }
    client.set_opts(opts);

    let mkdirs: Vec<usize> = (0..actions.len())
        .filter(|&i| matches!(actions[i], Action::MkdirRemote(_) | Action::MkdirLocal(_)))
        .collect();
    let transfers: Vec<usize> = (0..actions.len())
        .filter(|&i| matches!(actions[i], Action::Upload(..) | Action::Download(..)))
        .collect();
    let rest: Vec<usize> = (0..actions.len())
        .filter(|&i| matches!(actions[i], Action::DeleteRemote { .. } | Action::DeleteLocal { .. } | Action::Conflict { .. }))
        .collect();

    // A. thư mục (theo thứ tự, cha trước con)
    if !run_simple_phase(&mkdirs, actions, client, local_root, remote_root, &mut rep, cancel, on_event) {
        return rep;
    }

    // B. truyền file song song
    if !transfers.is_empty() {
        let workers = opts.parallel_files.clamp(1, 8).min(transfers.len());
        let params = client.params().clone();
        let max_retries = client.max_retries;
        let next = AtomicUsize::new(0);
        let done_bytes = AtomicU64::new(0);
        let shared_rep = Mutex::new(SyncReport::default());
        let events = Mutex::new(&mut *on_event);
        let emit = |ev: SyncEvent| {
            let mut g = events.lock().unwrap();
            (*g)(ev);
        };

        let work = |cl: &mut Client| loop {
            if cancel.load(Ordering::Relaxed) {
                shared_rep.lock().unwrap().cancelled = true;
                break;
            }
            let k = next.fetch_add(1, Ordering::Relaxed);
            if k >= transfers.len() {
                break;
            }
            let i = transfers[k];
            let a = &actions[i];
            emit(SyncEvent::Start { index: i, label: a.describe() });
            let mut last = 0u64;
            let res = {
                let mut prog = |d: u64, _t: u64| {
                    if d >= last {
                        done_bytes.fetch_add(d - last, Ordering::Relaxed);
                    } else {
                        done_bytes.fetch_sub(last - d, Ordering::Relaxed);
                    }
                    last = d;
                    emit(SyncEvent::Overall { done: done_bytes.load(Ordering::Relaxed), total: total_bytes });
                };
                match a {
                    Action::Upload(rel, _) => {
                        cl.upload(&local_path(local_root, rel), &remote_path(remote_root, rel), cancel, &mut prog)
                    }
                    Action::Download(rel, _) => {
                        cl.download(&remote_path(remote_root, rel), &local_path(local_root, rel), cancel, &mut prog)
                    }
                    _ => Ok(()),
                }
            };
            match res {
                Ok(()) => {
                    let size = match a {
                        Action::Upload(_, s) | Action::Download(_, s) => *s,
                        _ => 0,
                    };
                    if last < size {
                        done_bytes.fetch_add(size - last, Ordering::Relaxed);
                    }
                    {
                        let mut r = shared_rep.lock().unwrap();
                        if matches!(a, Action::Upload(..)) { r.uploaded += 1 } else { r.downloaded += 1 }
                    }
                    emit(SyncEvent::Overall { done: done_bytes.load(Ordering::Relaxed), total: total_bytes });
                    emit(SyncEvent::ActionDone { index: i });
                }
                Err(e) => {
                    if crate::client::is_cancelled(&e) {
                        shared_rep.lock().unwrap().cancelled = true;
                        break;
                    }
                    let msg = format!("{}: {e:#}", a.describe());
                    shared_rep.lock().unwrap().errors.push(msg.clone());
                    emit(SyncEvent::ActionFailed { index: i, error: msg });
                }
            }
        };

        std::thread::scope(|sc| {
            for _ in 1..workers {
                let (params, work) = (params.clone(), &work);
                sc.spawn(move || {
                    let mut cl = Client::new(params);
                    cl.max_retries = max_retries;
                    cl.set_opts(opts);
                    work(&mut cl);
                });
            }
            work(client);
        });
        drop(events);
        let r = shared_rep.into_inner().unwrap();
        rep.uploaded += r.uploaded;
        rep.downloaded += r.downloaded;
        rep.errors.extend(r.errors);
        rep.cancelled |= r.cancelled;
        if rep.cancelled {
            return rep;
        }
    }

    // C. xóa file thừa + ghi nhận xung đột
    let conflicts = rest.iter().any(|&i| matches!(actions[i], Action::Conflict { .. }));
    let safe_rest: Vec<usize> = rest.into_iter().filter(|&i| {
        matches!(actions[i], Action::Conflict { .. }) || (rep.errors.is_empty() && !conflicts)
    }).collect();
    run_simple_phase(&safe_rest, actions, client, local_root, remote_root, &mut rep, cancel, on_event);
    rep
}
