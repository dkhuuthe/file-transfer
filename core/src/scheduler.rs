//! Bộ hẹn giờ tự phát triển: kiểm tra mỗi vài giây, chạy job đến hạn trên thread riêng.

use crate::config::{AppConfig, Schedule, SyncJob};
use crate::job;
use crate::sync::SyncEvent;
use chrono::{DateTime, Duration as CDuration, Local, TimeZone};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug)]
pub enum SchedulerEvent {
    Started { job_id: String, name: String },
    Progress { job_id: String, text: String },
    Finished { job_id: String, name: String, ok: bool, summary: String },
}

struct Inner {
    cfg: Arc<Mutex<AppConfig>>,
    tx: Mutex<Sender<SchedulerEvent>>,
    notify: Arc<dyn Fn() + Send + Sync>,
    running: Mutex<HashMap<String, Arc<AtomicBool>>>,
    last_attempt: Mutex<HashMap<String, DateTime<Local>>>,
    started: DateTime<Local>,
    stop: AtomicBool,
}

#[derive(Clone)]
pub struct Scheduler {
    inner: Arc<Inner>,
}

fn parse_time(s: &Option<String>) -> Option<DateTime<Local>> {
    s.as_ref()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Local))
}

pub fn is_due(job: &SyncJob, now: DateTime<Local>, started: DateTime<Local>, attempt: Option<DateTime<Local>>) -> bool {
    let last = match (parse_time(&job.last_run), attempt) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    match job.schedule {
        Schedule::EveryMinutes(n) => {
            let base = last.unwrap_or(started);
            now >= base + CDuration::minutes(n.max(1) as i64)
        }
        Schedule::DailyAt { hour, minute } => {
            let sched = now
                .date_naive()
                .and_hms_opt(hour.min(23) as u32, minute.min(59) as u32, 0)
                .and_then(|t| Local.from_local_datetime(&t).earliest());
            match sched {
                Some(s) => now >= s && last.map_or(true, |l| l < s),
                None => false,
            }
        }
    }
}

/// Mô tả lần chạy kế tiếp (hiển thị trên UI).
pub fn next_run_text(job: &SyncJob) -> String {
    match job.schedule {
        Schedule::EveryMinutes(n) => format!("mỗi {n} phút"),
        Schedule::DailyAt { hour, minute } => format!("{hour:02}:{minute:02} hằng ngày"),
    }
}

impl Scheduler {
    pub fn start(cfg: Arc<Mutex<AppConfig>>, tx: Sender<SchedulerEvent>, notify: Arc<dyn Fn() + Send + Sync>) -> Self {
        let inner = Arc::new(Inner {
            cfg,
            tx: Mutex::new(tx),
            notify,
            running: Mutex::new(HashMap::new()),
            last_attempt: Mutex::new(HashMap::new()),
            started: Local::now(),
            stop: AtomicBool::new(false),
        });
        let s = Scheduler { inner: inner.clone() };
        std::thread::spawn(move || {
            while !inner.stop.load(Ordering::Relaxed) {
                tick(&inner);
                for _ in 0..30 {
                    if inner.stop.load(Ordering::Relaxed) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        });
        s
    }

    pub fn stop(&self) {
        self.inner.stop.store(true, Ordering::Relaxed);
        for f in self.inner.running.lock().unwrap().values() {
            f.store(true, Ordering::Relaxed);
        }
    }

    pub fn run_now(&self, job_id: &str) {
        spawn_job(self.inner.clone(), job_id.to_string());
    }

    pub fn cancel(&self, job_id: &str) {
        if let Some(f) = self.inner.running.lock().unwrap().get(job_id) {
            f.store(true, Ordering::Relaxed);
        }
    }

    pub fn is_running(&self, job_id: &str) -> bool {
        self.inner.running.lock().unwrap().contains_key(job_id)
    }
}

fn tick(inner: &Arc<Inner>) {
    let now = Local::now();
    let due: Vec<String> = {
        let cfg = inner.cfg.lock().unwrap();
        let running = inner.running.lock().unwrap();
        let attempts = inner.last_attempt.lock().unwrap();
        cfg.jobs
            .iter()
            .filter(|j| j.enabled && !running.contains_key(&j.id))
            .filter(|j| is_due(j, now, inner.started, attempts.get(&j.id).copied()))
            .map(|j| j.id.clone())
            .collect()
    };
    for id in due {
        spawn_job(inner.clone(), id);
    }
}

fn send(inner: &Inner, ev: SchedulerEvent) {
    let _ = inner.tx.lock().unwrap().send(ev);
    (inner.notify)();
}

fn spawn_job(inner: Arc<Inner>, id: String) {
    let cancel = Arc::new(AtomicBool::new(false));
    {
        let mut running = inner.running.lock().unwrap();
        if running.contains_key(&id) {
            return;
        }
        running.insert(id.clone(), cancel.clone());
    }
    std::thread::spawn(move || {
        let (job, site, filter, opts) = {
            let cfg = inner.cfg.lock().unwrap();
            let job = cfg.jobs.iter().find(|j| j.id == id).cloned();
            let site = job.as_ref().and_then(|j| cfg.site(&j.site).cloned());
            let filter = job.as_ref().map(|j| cfg.exclude_for(j)).unwrap_or_default();
            let opts = cfg.defaults.opts();
            (job, site, filter, opts)
        };
        let Some(job) = job else {
            inner.running.lock().unwrap().remove(&id);
            return;
        };
        inner.last_attempt.lock().unwrap().insert(id.clone(), Local::now());
        send(&inner, SchedulerEvent::Started { job_id: id.clone(), name: job.name.clone() });

        let result = match site {
            None => Err(anyhow::anyhow!("Không tìm thấy site '{}'", job.site)),
            Some(site) => {
                let inner2 = inner.clone();
                let id2 = id.clone();
                let mut last = std::time::Instant::now();
                job::run_job(&job, &site, &filter, &opts, &cancel, &mut |ev| {
                    let text = match ev {
                        SyncEvent::Start { label, .. } => Some(label),
                        SyncEvent::Overall { done, total } if last.elapsed().as_secs() >= 5 || done == total => {
                            last = std::time::Instant::now();
                            Some(format!("{done}/{total} bytes ({:.1}%)", if total > 0 { 100.0 * done as f64 / total as f64 } else { 0.0 }))
                        }
                        SyncEvent::ActionFailed { error, .. } => Some(format!("ERROR: {error}")),
                        _ => None,
                    };
                    if let Some(text) = text { send(&inner2, SchedulerEvent::Progress { job_id: id2.clone(), text }); }
                })
            }
        };
        let (ok, summary) = match result {
            Ok(rep) => (rep.ok(), rep.summary()),
            Err(e) => (false, format!("Lỗi: {e:#}")),
        };
        {
            let mut cfg = inner.cfg.lock().unwrap();
            if let Some(j) = cfg.jobs.iter_mut().find(|j| j.id == id) {
                j.last_run = Some(Local::now().to_rfc3339());
                j.last_result = Some(format!("{} {}", if ok { "✔" } else { "✖" }, summary));
            }
            let _ = cfg.save();
        }
        inner.running.lock().unwrap().remove(&id);
        send(&inner, SchedulerEvent::Finished { job_id: id, name: job.name, ok, summary });
    });
}
