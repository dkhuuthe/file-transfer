use anyhow::{bail, Context, Result};
use clap::Args;
use sftp_core::{AppConfig, Client, http, localfs, secrets};
use std::{path::{Path, PathBuf}, sync::atomic::{AtomicBool, AtomicUsize, Ordering}};
use crate::progress::{self, Progress};

#[derive(Args, Clone, Copy)]
pub struct Options {
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..=16))]
    threads: Option<u32>,
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..=8))]
    parallel: Option<u32>,
    #[arg(long, value_parser=clap::value_parser!(u32).range(1..=4096))]
    segment_min_mb: Option<u32>,
}
#[derive(Debug)]
struct Entry { source: String, dest: String }
fn parse(text: &str) -> Result<Vec<Entry>> {
    let mut entries = Vec::new();
    for (i, line) in text.trim_start_matches('\u{feff}').lines().enumerate() {
        if line.trim().is_empty() || line.trim_start().starts_with('#') { continue; }
        let (source, dest) = line.split_once('|').with_context(|| format!("Line {}: expected source|destination", i+1))?;
        if source.is_empty() || dest.is_empty() || dest.contains('|') { bail!("Line {}: invalid mapping", i+1); }
        entries.push(Entry { source: source.into(), dest: dest.into() });
    }
    if entries.is_empty() { bail!("Empty list"); }
    Ok(entries)
}
fn folder(s: &str) -> bool { s.ends_with('/') || s.ends_with('\\') }
fn remote_name(s: &str) -> Result<&str> {
    let n = s.rsplit('/').next().unwrap_or("");
    if n.is_empty() || n == "." || n == ".." || n.contains('\\') || n.contains(':') { bail!("Invalid source filename"); }
    Ok(n)
}
fn local_dest(s: &str, name: &str) -> Result<PathBuf> {
    let p = localfs::exact_path(Path::new(s))?;
    Ok(if folder(s) || p.is_dir() { p.join(name) } else { p })
}
fn one(cfg: &AppConfig, site: Option<&str>, e: &Entry, upload: bool, o: Options, id: usize) -> Result<()> {
    let cancel = AtomicBool::new(false);
    let mut p = Progress::with_id(id);
    let label = format!("{} #{}", if upload { "UL" } else { "DL" }, id);
    let mut opts = cfg.defaults.opts();
    if let Some(n) = o.threads { opts.threads_per_file = n as usize; }
    if let Some(n) = o.segment_min_mb { opts.segment_min = u64::from(n)*1024*1024; }
    if !upload && http::is_http_url(&e.source) {
        let mut h = cfg.defaults.http_opts(); h.threads = opts.threads_per_file; h.segment_min = opts.segment_min;
        let dest = localfs::exact_path(Path::new(&e.dest))?;
        let (dir, name) = if folder(&e.dest) || dest.is_dir() { (dest.as_path(), None) } else {
            (dest.parent().context("Missing destination parent")?, Some(dest.file_name().and_then(|n| n.to_str()).context("Invalid filename")?))
        };
        if name.is_some() { h.on_conflict = sftp_core::ConflictAction::Skip; }
        let outcome = http::download_named(&e.source, dir, name, &h, &cancel, &mut |n| progress::message(&format!("#{id}: {n}")), &mut |d,t| p.show(&label,d,t))?;
        p.finish();
        match outcome { http::Outcome::Done(path) => progress::message(&format!("OK #{id}: {} ({})",path.display(),p.elapsed())), http::Outcome::Skipped(path) => progress::message(&format!("SKIP #{id}: {}",path.display())) }
        return Ok(());
    }
    let site = cfg.site(site.context("SFTP requires --site or upload site")?).context("Unknown site")?;
    let mut c = Client::new(site.to_params(secrets::load(&site.name))?);
    c.set_opts(&opts);
    if upload {
        let local = localfs::exact_path(Path::new(&e.source))?;
        if !local.is_file() { bail!("Source is not a file: {}",local.display()); }
        let name = local.file_name().and_then(|n| n.to_str()).context("Invalid source filename")?;
        let remote = if e.dest.ends_with('/') || c.is_dir(&e.dest) { sftp_core::client::rjoin(&e.dest,name) } else { e.dest.clone() };
        if !remote.starts_with('/') { bail!("Use absolute remote paths"); }
        if let Some((parent,_)) = remote.rsplit_once('/') { if !parent.is_empty() { c.mkdir_all(parent)?; } }
        progress::message(&format!("#{id}: {} -> {remote}",local.display()));
        c.upload(&local,&remote,&cancel,&mut |d,t| p.show(&label,d,t))?;
    } else {
        let local = local_dest(&e.dest,remote_name(&e.source)?)?;
        progress::message(&format!("#{id}: {} -> {}",e.source,local.display()));
        c.download(&e.source,&local,&cancel,&mut |d,t| p.show(&label,d,t))?;
    }
    p.finish(); progress::message(&format!("OK #{id} ({})",p.elapsed())); Ok(())
}
pub fn run(cfg: &AppConfig, site: Option<&str>, list: &Path, upload: bool, o: Options) -> Result<()> {
    let entries = parse(&std::fs::read_to_string(list)?)?;
    // Keep mappings sequential to avoid destination aliases and .part collisions.
    let workers = o.parallel.unwrap_or(1) as usize;
    if workers != 1 { bail!("Batch mappings currently require --parallel 1; use --threads for parallel chunks"); }
    let next = AtomicUsize::new(0); let failed = AtomicUsize::new(0);
    std::thread::scope(|s| { for _ in 0..workers.min(entries.len()) { s.spawn(|| loop {
        let i = next.fetch_add(1,Ordering::Relaxed);
        let Some(e) = entries.get(i) else { break; };
        if let Err(err) = one(cfg,site,e,upload,o,i+1) { failed.fetch_add(1,Ordering::Relaxed); progress::message(&format!("ERROR #{}: {err:#}",i+1)); }
    }); } });
    let n = failed.load(Ordering::Relaxed);
    progress::message(&format!("Batch: {} succeeded/skipped, {} failed",entries.len()-n,n));
    if n > 0 { bail!("Batch completed with errors"); } Ok(())
}
#[cfg(test)] mod tests { use super::*; #[test] fn mappings() { let e=parse("\u{feff}# comment\r\n/Female /a |D:\\out\\\r\n").unwrap(); assert_eq!(e[0].source,"/Female /a "); assert!(folder(&e[0].dest)); assert!(parse("a|b|c").is_err()); } }
