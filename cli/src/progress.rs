//! Shared terminal renderer. Only one live line, rotated among active transfers.
use std::{collections::BTreeMap, io::{self, IsTerminal, Write}, sync::{Mutex, OnceLock}, time::{Duration, Instant}};

struct Display { live: bool, width: usize, rows: BTreeMap<usize, String>, last: Option<Instant>, cursor: usize }
static DISPLAY: OnceLock<Mutex<Display>> = OnceLock::new();
fn display() -> &'static Mutex<Display> {
    DISPLAY.get_or_init(|| Mutex::new(Display { live: io::stderr().is_terminal() && std::env::var_os("SFTP_PLAIN_PROGRESS").is_none(), width: 0, rows: BTreeMap::new(), last: None, cursor: 0 }))
}
fn clean(s: &str) -> String { s.chars().map(|c| if c.is_control() { '?' } else { c }).collect() }
fn clear(d: &mut Display, out: &mut impl Write) {
    if d.live && d.width > 0 { let _ = write!(out, "\r{}\r", " ".repeat(d.width)); d.width = 0; }
}
fn draw(d: &mut Display, out: &mut impl Write) {
    clear(d, out);
    if d.live && !d.rows.is_empty() {
        let n = d.rows.len();
        let row = d.rows.values().nth(d.cursor % n).unwrap();
        let line = format!("[{n}] {row}");
        // ASCII-only live line, bounded for conventional 80-column terminals.
        let line: String = line.chars().map(|c| if c.is_ascii() { c } else { '?' }).take(79).collect();
        let _ = write!(out, "{line}"); d.width = line.len(); d.cursor = d.cursor.wrapping_add(1);
    }
    let _ = out.flush();
}
pub fn message(s: &str) {
    let mut d = display().lock().unwrap(); let mut out = io::stderr().lock();
    clear(&mut d, &mut out); let _ = writeln!(out, "{}", clean(s)); draw(&mut d, &mut out);
}
fn bytes(n: u64) -> String {
    let mut v = n as f64; let mut unit = "B";
    for u in ["KiB", "MiB", "GiB", "TiB"] { if v < 1024.0 { break; } v /= 1024.0; unit = u; }
    format!("{v:.1}{unit}")
}
pub fn clock(s: u64) -> String { format!("{:02}:{:02}:{:02}", s/3600, s/60%60, s%60) }
pub struct Progress { id: usize, last: Option<(Instant,u64)>, speed: f64, start: Instant }
impl Progress {
    pub fn new() -> Self { Self::with_id(0) }
    pub fn with_id(id: usize) -> Self { Self { id, last: None, speed: 0.0, start: Instant::now() } }
    pub fn show(&mut self, label: &str, done: u64, total: u64) {
        let now = Instant::now(); let mut d = display().lock().unwrap();
        if let Some((t, prev)) = self.last {
            let dt = now.duration_since(t).as_secs_f64();
            if dt < (if d.live { 0.5 } else { 10.0 }) && !(total > 0 && done >= total) { return; }
            let rate = done.saturating_sub(prev) as f64 / dt.max(0.001);
            self.speed = if done < prev || self.speed == 0.0 { rate } else { 0.7*self.speed + 0.3*rate };
        }
        self.last = Some((now,done));
        let pct = if total > 0 { (done as f64 / total as f64).clamp(0.0,1.0) } else { 0.0 };
        let filled = (pct*10.0) as usize;
        let bar = if total > 0 { format!("[{}{}] {:5.1}%", "#".repeat(filled), "-".repeat(10-filled), pct*100.0) } else { "[..........]    ?%".into() };
        let eta = if total > 0 && self.speed > 0.0 { clock((total.saturating_sub(done) as f64/self.speed).ceil() as u64) } else { "--:--:--".into() };
        let label: String = clean(label).chars().take(12).collect();
        let row = format!("{label} {bar} {}/{} {}/s ETA {eta}", bytes(done), if total > 0 { bytes(total) } else { "?".into() }, bytes(self.speed as u64));
        let mut out = io::stderr().lock();
        if d.live { d.rows.insert(self.id,row); if d.last.map_or(true, |t| now.duration_since(t)>=Duration::from_millis(500)) { draw(&mut d,&mut out); d.last=Some(now); } }
        else { let _ = writeln!(out,"{row}"); }
    }
    pub fn finish(&mut self) { let mut d=display().lock().unwrap(); d.rows.remove(&self.id); draw(&mut d,&mut io::stderr().lock()); }
    pub fn elapsed(&self) -> String { clock(self.start.elapsed().as_secs()) }
}
impl Drop for Progress { fn drop(&mut self) { self.finish(); } }
#[cfg(test)] mod tests { use super::*; #[test] fn formats() { assert_eq!(clock(3661),"01:01:01"); assert_eq!(bytes(1048576),"1.0MiB"); assert_eq!(clean("a\nb"),"a?b"); } }
