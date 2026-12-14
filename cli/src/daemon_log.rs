use anyhow::Result;
use std::{fs, io::Write, path::PathBuf, time::{Duration, Instant}};

pub struct DaemonLog { dir: PathBuf, days: u32, checked: Option<Instant> }
impl DaemonLog {
    pub fn new(dir: PathBuf, days: u32) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut log = Self { dir, days, checked: None };
        log.maintenance()?;
        Ok(log)
    }
    pub fn maintenance(&mut self) -> Result<()> {
        if self.checked.map_or(false, |t| t.elapsed() < Duration::from_secs(3600)) { return Ok(()); }
        self.checked = Some(Instant::now());
        let today = chrono::Local::now().date_naive();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() { continue; }
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(date) = name.strip_prefix("daemon-").and_then(|s| s.strip_suffix(".log")) else { continue };
            if let Ok(date) = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") {
                if today.signed_duration_since(date).num_days() >= i64::from(self.days) {
                    if let Err(e) = fs::remove_file(entry.path()) { eprintln!("Log cleanup: {e}"); }
                }
            }
        }
        Ok(())
    }
    pub fn write(&self, message: &str) -> Result<()> {
        let now = chrono::Local::now();
        let path = self.dir.join(format!("daemon-{}.log", now.format("%Y-%m-%d")));
        let line = format!("[{}] {}", now.format("%Y-%m-%d %H:%M:%S"), message.replace('\r', " ").replace('\n', " "));
        let mut file = fs::OpenOptions::new().create(true).append(true).open(path)?;
        writeln!(file, "{line}")?;
        println!("{line}");
        Ok(())
    }
}
