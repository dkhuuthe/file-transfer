//! Tải video từ các trang streaming (YouTube, Facebook, TikTok, Instagram, X, Vimeo, ...) qua yt-dlp.
//! Module này lo: tìm/cài công cụ (yt-dlp, ffmpeg), dựng tham số, chạy tiến trình, đọc tiến độ,
//! hủy (diệt cả cây tiến trình) và resume (yt-dlp giữ file .part).

use crate::config::{config_dir, VideoQuality};
use crate::http::{self, HttpOpts, Outcome};
use anyhow::{anyhow, bail, Context, Result};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

// ---------- công cụ ----------

pub fn tools_dir() -> PathBuf {
    config_dir().join("tools")
}

fn exe_name(base: &str) -> String {
    if cfg!(windows) { format!("{base}.exe") } else { base.to_string() }
}

fn find_in_path(name: &str) -> Option<PathBuf> {
    let paths = std::env::var_os("PATH")?;
    std::env::split_paths(&paths).map(|d| d.join(exe_name(name))).find(|p| p.is_file())
}

fn locate_one(name: &str) -> Option<PathBuf> {
    let mut cands = vec![tools_dir().join(exe_name(name))];
    if let Ok(exe) = std::env::current_exe() {
        if let Some(d) = exe.parent() {
            cands.push(d.join(exe_name(name)));
        }
    }
    cands.into_iter().find(|p| p.is_file()).or_else(|| find_in_path(name))
}

#[derive(Clone, Debug, Default)]
pub struct Tools {
    pub ytdlp: Option<PathBuf>,
    pub ffmpeg: Option<PathBuf>,
}

impl Tools {
    pub fn locate() -> Self {
        Tools { ytdlp: locate_one("yt-dlp"), ffmpeg: locate_one("ffmpeg") }
    }
}

fn command(path: &Path) -> Command {
    #[allow(unused_mut)]
    let mut c = Command::new(path);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        c.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    c
}

pub fn ytdlp_version(p: &Path) -> Option<String> {
    let out = command(p).arg("--version").stdin(Stdio::null()).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn ytdlp_asset() -> Result<&'static str> {
    if cfg!(windows) {
        Ok("yt-dlp.exe")
    } else if cfg!(target_os = "macos") {
        Ok("yt-dlp_macos")
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Ok("yt-dlp_linux_aarch64")
    } else if cfg!(target_os = "linux") {
        Ok("yt-dlp_linux")
    } else {
        bail!("Hệ điều hành này chưa hỗ trợ cài tự động yt-dlp")
    }
}

fn fetch(url: &str, tmp: &Path, cancel: &AtomicBool, on_progress: &mut dyn FnMut(u64, u64)) -> Result<PathBuf> {
    let _ = std::fs::remove_dir_all(tmp);
    let opts = HttpOpts { on_conflict: crate::config::ConflictAction::Overwrite, ..HttpOpts::default() };
    match http::download(url, tmp, &opts, cancel, &mut |_| {}, on_progress)? {
        Outcome::Done(p) | Outcome::Skipped(p) => Ok(p),
    }
}

fn place(src: &Path, dst: &Path) -> Result<()> {
    if dst.exists() {
        std::fs::remove_file(dst).with_context(|| format!("Không ghi đè được {} (đang chạy?)", dst.display()))?;
    }
    std::fs::rename(src, dst).or_else(|_| std::fs::copy(src, dst).map(|_| ()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o755))?;
    }
    Ok(())
}

/// Tải bản yt-dlp mới nhất từ GitHub về thư mục công cụ (dùng cho cả cài mới lẫn cập nhật).
pub fn install_ytdlp(cancel: &AtomicBool, on_progress: &mut dyn FnMut(u64, u64)) -> Result<PathBuf> {
    let url = format!("https://github.com/yt-dlp/yt-dlp/releases/latest/download/{}", ytdlp_asset()?);
    let dir = tools_dir();
    std::fs::create_dir_all(&dir)?;
    let got = fetch(&url, &dir.join(".dl"), cancel, on_progress)?;
    let dst = dir.join(exe_name("yt-dlp"));
    place(&got, &dst)?;
    let _ = std::fs::remove_dir_all(dir.join(".dl"));
    Ok(dst)
}

/// Giải nén ffmpeg/ffprobe từ gói zip (bản dựng của yt-dlp/BtbN: có thư mục `bin/`).
pub fn extract_ffmpeg_zip(zip_path: &Path, dest: &Path) -> Result<()> {
    let f = std::fs::File::open(zip_path)?;
    let mut z = zip::ZipArchive::new(f).context("File zip không hợp lệ")?;
    std::fs::create_dir_all(dest)?;
    let mut found = 0;
    for i in 0..z.len() {
        let mut e = z.by_index(i)?;
        let name = e.name().replace('\\', "/");
        let base = name.rsplit('/').next().unwrap_or("");
        if !name.contains("/bin/") && !name.starts_with("bin/") {
            continue;
        }
        if base.eq_ignore_ascii_case("ffmpeg.exe") || base.eq_ignore_ascii_case("ffprobe.exe") || base == "ffmpeg" || base == "ffprobe" {
            let out = dest.join(base);
            let mut w = std::fs::File::create(&out)?;
            std::io::copy(&mut e, &mut w)?;
            found += 1;
        }
    }
    if found == 0 {
        bail!("Không thấy ffmpeg trong gói zip");
    }
    Ok(())
}

/// Windows: tải ffmpeg (~100–200 MB) và giải nén vào thư mục công cụ.
pub fn install_ffmpeg(cancel: &AtomicBool, on_progress: &mut dyn FnMut(u64, u64)) -> Result<PathBuf> {
    if !cfg!(windows) {
        bail!("Hãy cài ffmpeg bằng trình quản lý gói (apt/brew), ví dụ: sudo apt install ffmpeg");
    }
    let url = "https://github.com/yt-dlp/FFmpeg-Builds/releases/latest/download/ffmpeg-master-latest-win64-gpl.zip";
    let dir = tools_dir();
    std::fs::create_dir_all(&dir)?;
    let zip = fetch(url, &dir.join(".dl"), cancel, on_progress)?;
    extract_ffmpeg_zip(&zip, &dir)?;
    let _ = std::fs::remove_dir_all(dir.join(".dl"));
    Ok(dir.join(exe_name("ffmpeg")))
}

// ---------- nhận diện link video ----------

const VIDEO_HOSTS: &[&str] = &[
    "youtube.com", "youtu.be", "youtube-nocookie.com", "facebook.com", "fb.watch", "fb.com", "tiktok.com",
    "instagram.com", "twitter.com", "x.com", "vimeo.com", "dailymotion.com", "dai.ly", "twitch.tv",
    "bilibili.com", "b23.tv", "rumble.com", "ok.ru", "vk.com", "nicovideo.jp", "soundcloud.com",
];

fn host_of(url: &str) -> String {
    let after = url.split_once("://").map(|x| x.1).unwrap_or(url);
    let h = after.split(|c| c == '/' || c == '?' || c == '#').next().unwrap_or("");
    let h = h.rsplit('@').next().unwrap_or(h);
    h.split(':').next().unwrap_or(h).to_ascii_lowercase()
}

/// Link thuộc các trang video phổ biến (để tự chuyển sang trình tải video).
pub fn is_known_video_url(url: &str) -> bool {
    let h = host_of(url);
    VIDEO_HOSTS.iter().any(|d| h == *d || h.ends_with(&format!(".{d}")))
}

// ---------- tham số tải ----------

#[derive(Clone, Debug)]
pub struct VideoOpts {
    pub quality: VideoQuality,
    pub playlist: bool,
    pub subtitles: bool,
    pub cookies_browser: String,
    pub cookies_file: String,
    /// Số mảnh tải song song (HLS/DASH)
    pub fragments: usize,
}

impl Default for VideoOpts {
    fn default() -> Self {
        VideoOpts {
            quality: VideoQuality::Best,
            playlist: false,
            subtitles: false,
            cookies_browser: String::new(),
            cookies_file: String::new(),
            fragments: 4,
        }
    }
}

fn format_selector(q: VideoQuality, have_ffmpeg: bool) -> Option<String> {
    let h = match q {
        VideoQuality::Best => None,
        VideoQuality::P1080 => Some(1080),
        VideoQuality::P720 => Some(720),
        VideoQuality::P480 => Some(480),
        VideoQuality::AudioMp3 | VideoQuality::AudioM4a => return Some("ba[ext=m4a]/ba/b".into()),
    };
    let f = h.map(|h| format!("[height<={h}]")).unwrap_or_default();
    // Nguồn không khai báo chiều cao (file trực tiếp, một số video Facebook/Instagram) sẽ không khớp
    // bộ lọc height, nên luôn có lựa chọn dự phòng cuối cùng là "b" (tốt nhất hiện có).
    let fallback = if f.is_empty() { "" } else { "/b" };
    Some(if have_ffmpeg {
        format!("bv*{f}[ext=mp4]+ba[ext=m4a]/b{f}[ext=mp4]/bv*{f}+ba/b{f}{fallback}")
    } else {
        // không có ffmpeg thì không ghép được: lấy file đơn (có sẵn cả hình lẫn tiếng)
        format!("b{f}[ext=mp4]/b{f}{fallback}")
    })
}

/// Dựng danh sách tham số cho yt-dlp (tách riêng để dễ kiểm thử).
pub fn build_args(url: &str, dest: &Path, opts: &VideoOpts, ffmpeg: Option<&Path>, list_file: &Path) -> Vec<String> {
    let mut a: Vec<String> = Vec::new();
    let mut push = |s: &str| a.push(s.to_string());
    for x in ["--newline", "--no-colors", "--progress", "--encoding", "utf-8", "--retries", "10", "--fragment-retries", "10", "--socket-timeout", "30"] {
        push(x);
    }
    push("--progress-template");
    push("download:[prog]\t%(progress.status)s\t%(progress.downloaded_bytes)s\t%(progress.total_bytes)s\t%(progress.total_bytes_estimate)s\t%(progress.speed)s\t%(progress.eta)s\t%(info.title)s\t%(info.playlist_index)s");
    push("--progress-template");
    push("postprocess:[post]\t%(progress.postprocessor)s\t%(progress.status)s");
    push("--print-to-file");
    push("after_move:filepath");
    a.push(list_file.display().to_string());
    a.push("-P".into());
    a.push(dest.display().to_string());
    a.push("-o".into());
    a.push(if opts.playlist {
        "%(playlist_title|)s/%(playlist_index|)s %(title).150B [%(id)s].%(ext)s".into()
    } else {
        "%(title).150B [%(id)s].%(ext)s".into()
    });
    a.push(if opts.playlist { "--yes-playlist".into() } else { "--no-playlist".into() });
    if cfg!(windows) {
        a.push("--windows-filenames".into());
    }
    if let Some(sel) = format_selector(opts.quality, ffmpeg.is_some()) {
        a.push("-f".into());
        a.push(sel);
    }
    match opts.quality {
        VideoQuality::AudioMp3 if ffmpeg.is_some() => a.extend(["-x", "--audio-format", "mp3", "--audio-quality", "0"].map(String::from)),
        VideoQuality::AudioM4a if ffmpeg.is_some() => a.extend(["-x", "--audio-format", "m4a"].map(String::from)),
        VideoQuality::Best | VideoQuality::P1080 | VideoQuality::P720 | VideoQuality::P480 if ffmpeg.is_some() => {
            a.extend(["--merge-output-format", "mp4"].map(String::from))
        }
        _ => {}
    }
    if opts.fragments > 1 {
        a.push("-N".into());
        a.push(opts.fragments.min(16).to_string());
    }
    if opts.subtitles {
        a.extend(["--write-subs", "--write-auto-subs", "--sub-langs", "vi.*,en.*", "--convert-subs", "srt"].map(String::from));
    }
    if !opts.cookies_file.trim().is_empty() {
        a.push("--cookies".into());
        a.push(opts.cookies_file.trim().to_string());
    } else if !opts.cookies_browser.trim().is_empty() {
        a.push("--cookies-from-browser".into());
        a.push(opts.cookies_browser.trim().to_string());
    }
    if let Some(f) = ffmpeg {
        if let Some(dir) = f.parent() {
            if !dir.as_os_str().is_empty() {
                a.push("--ffmpeg-location".into());
                a.push(dir.display().to_string());
            }
        }
    }
    a.push("--".into());
    a.push(url.to_string());
    a
}

// ---------- chạy ----------

#[derive(Clone, Debug)]
pub enum VideoEvent {
    Title(String),
    /// Tiến độ của luồng đang tải (video/audio tải lần lượt nên có thể quay về 0)
    Progress { done: u64, total: u64, speed: f64, eta: Option<u64> },
    Stage(String),
}

fn num(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.is_empty() || t == "NA" || t == "None" {
        None
    } else {
        t.parse::<f64>().ok()
    }
}

/// Phân tích một dòng tiến độ từ template ở `build_args`.
pub fn parse_line(line: &str) -> Option<Vec<VideoEvent>> {
    let line = line.trim_end_matches(['\r', '\n']);
    if let Some(rest) = line.strip_prefix("[prog]\t") {
        let f: Vec<&str> = rest.split('\t').collect();
        if f.len() < 8 {
            return None;
        }
        let mut ev = Vec::new();
        let title = f[6].trim();
        if !title.is_empty() && title != "NA" {
            ev.push(VideoEvent::Title(match f.get(7).map(|s| s.trim()) {
                Some(i) if i != "NA" && !i.is_empty() => format!("{i}. {title}"),
                _ => title.to_string(),
            }));
        }
        let done = num(f[1]).unwrap_or(0.0) as u64;
        let total = num(f[2]).or_else(|| num(f[3])).unwrap_or(0.0) as u64;
        ev.push(VideoEvent::Progress { done, total, speed: num(f[4]).unwrap_or(0.0), eta: num(f[5]).map(|e| e as u64) });
        return Some(ev);
    }
    if let Some(rest) = line.strip_prefix("[post]\t") {
        let f: Vec<&str> = rest.split('\t').collect();
        if f.len() >= 2 && f[1] == "started" {
            let label = match f[0] {
                "Merger" => "Đang ghép hình và tiếng…",
                "ExtractAudio" => "Đang tách âm thanh…",
                "FFmpegVideoConvertor" | "VideoConvertor" => "Đang chuyển định dạng…",
                "FFmpegSubtitlesConvertor" => "Đang chuyển phụ đề…",
                other => other,
            };
            return Some(vec![VideoEvent::Stage(label.to_string())]);
        }
    }
    None
}

fn kill_tree(child: &mut std::process::Child) {
    let pid = child.id();
    #[cfg(windows)]
    {
        let _ = Command::new("taskkill").args(["/PID", &pid.to_string(), "/T", "/F"]).stdout(Stdio::null()).stderr(Stdio::null()).status();
    }
    #[cfg(unix)]
    {
        let _ = Command::new("kill").args(["-TERM", "--", &format!("-{pid}")]).status();
    }
    let _ = child.kill();
}

fn friendly_error(msg: &str) -> String {
    let l = msg.to_ascii_lowercase();
    let hint = if l.contains("sign in") || l.contains("login") || l.contains("cookies") || l.contains("private video") || l.contains("members-only") || l.contains("age") && l.contains("restrict") {
        " — Thử chọn \"Cookie từ trình duyệt\" (đã đăng nhập) hoặc file cookies.txt."
    } else if l.contains("ffmpeg") || l.contains("ffprobe") {
        " — Cần cài ffmpeg."
    } else if l.contains("unsupported url") {
        " — Link này không phải trang video được hỗ trợ."
    } else {
        ""
    };
    format!("{msg}{hint}")
}

/// Tải một link video vào `dest`. Trả về danh sách file cuối cùng.
pub fn download(
    tools: &Tools,
    url: &str,
    dest: &Path,
    opts: &VideoOpts,
    cancel: &AtomicBool,
    on_event: &mut dyn FnMut(VideoEvent),
) -> Result<Vec<PathBuf>> {
    let ytdlp = tools.ytdlp.as_ref().ok_or_else(|| anyhow!("Chưa cài yt-dlp — bấm \"Cài / cập nhật yt-dlp\""))?;
    if !http::is_http_url(url) {
        bail!("Không phải link http/https: {url}");
    }
    std::fs::create_dir_all(dest).with_context(|| format!("Không tạo được thư mục {}", dest.display()))?;
    if tools.ffmpeg.is_none() {
        let msg = match opts.quality {
            VideoQuality::AudioMp3 | VideoQuality::AudioM4a => "Chưa có ffmpeg: tải âm thanh gốc, không chuyển định dạng",
            _ => "Chưa có ffmpeg: chỉ tải được định dạng đơn (thường ≤720p)",
        };
        on_event(VideoEvent::Stage(msg.to_string()));
    }
    let nonce = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let list_file = std::env::temp_dir().join(format!("sftp-suite-{}-{nonce}.txt", std::process::id()));
    let args = build_args(url.trim(), dest, opts, tools.ffmpeg.as_deref(), &list_file);

    let mut cmd = command(ytdlp);
    cmd.args(&args).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().with_context(|| format!("Không chạy được {}", ytdlp.display()))?;

    let (tx, rx) = mpsc::channel::<(bool, String)>(); // (is_stderr, line)
    let mut readers = Vec::new();
    for (is_err, stream) in [
        (false, child.stdout.take().map(|s| Box::new(s) as Box<dyn Read + Send>)),
        (true, child.stderr.take().map(|s| Box::new(s) as Box<dyn Read + Send>)),
    ] {
        if let Some(s) = stream {
            let tx = tx.clone();
            readers.push(std::thread::spawn(move || {
                let mut r = BufReader::new(s);
                let mut buf = Vec::new();
                loop {
                    buf.clear();
                    match r.read_until(b'\n', &mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            let _ = tx.send((is_err, String::from_utf8_lossy(&buf).to_string()));
                        }
                    }
                }
            }));
        }
    }
    drop(tx);

    let mut last_error: Option<String> = None;
    let mut cancelled = false;
    loop {
        if cancel.load(Ordering::Relaxed) {
            kill_tree(&mut child);
            cancelled = true;
            break;
        }
        match rx.recv_timeout(Duration::from_millis(150)) {
            Ok((false, line)) => {
                if let Some(evs) = parse_line(&line) {
                    evs.into_iter().for_each(&mut *on_event);
                }
            }
            Ok((true, line)) => {
                let l = line.trim();
                if let Some(e) = l.strip_prefix("ERROR:") {
                    last_error = Some(e.trim().to_string());
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let status = child.wait()?;
    for r in readers {
        let _ = r.join();
    }
    let files: Vec<PathBuf> = std::fs::read_to_string(&list_file)
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(PathBuf::from)
        .collect();
    let _ = std::fs::remove_file(&list_file);

    if cancelled {
        return Err(crate::transfer::Cancelled.into());
    }
    if !status.success() {
        let msg = last_error.unwrap_or_else(|| format!("yt-dlp kết thúc với mã {}", status.code().unwrap_or(-1)));
        return Err(anyhow!(friendly_error(&msg)));
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_hosts() {
        assert!(is_known_video_url("https://www.youtube.com/watch?v=abc"));
        assert!(is_known_video_url("https://youtu.be/abc"));
        assert!(is_known_video_url("https://vm.tiktok.com/xyz/"));
        assert!(is_known_video_url("https://www.facebook.com/watch/?v=1"));
        assert!(is_known_video_url("https://fb.watch/abc/"));
        assert!(is_known_video_url("https://x.com/u/status/1"));
        assert!(!is_known_video_url("https://example.com/file.zip"));
        assert!(!is_known_video_url("https://notyoutube.com/x"));
    }

    #[test]
    fn progress_lines() {
        let l = "[prog]\tdownloading\t1024\t4096\tNA\t512.5\t6\tVideo hay\tNA";
        let ev = parse_line(l).unwrap();
        assert!(matches!(&ev[0], VideoEvent::Title(t) if t == "Video hay"));
        assert!(matches!(ev[1], VideoEvent::Progress { done: 1024, total: 4096, eta: Some(6), .. }));
        let l = "[prog]\tdownloading\t100\tNA\t900\tNA\tNA\tT\t3";
        let ev = parse_line(l).unwrap();
        assert!(matches!(&ev[0], VideoEvent::Title(t) if t == "3. T"));
        assert!(matches!(ev[1], VideoEvent::Progress { total: 900, eta: None, .. }));
        assert!(matches!(&parse_line("[post]\tMerger\tstarted").unwrap()[0], VideoEvent::Stage(s) if s.contains("ghép")));
        assert!(parse_line("[youtube] Extracting URL").is_none());
    }

    #[test]
    fn args() {
        let o = VideoOpts { quality: VideoQuality::P720, subtitles: true, cookies_browser: "firefox".into(), ..VideoOpts::default() };
        let a = build_args("https://youtu.be/x", Path::new("/d"), &o, Some(Path::new("/t/ffmpeg")), Path::new("/tmp/l"));
        let s = a.join(" ");
        assert!(s.contains("height<=720") && s.contains("--merge-output-format mp4") && s.contains("b[height<=720]/b "));
        assert!(s.contains("--cookies-from-browser firefox") && s.contains("--write-subs"));
        assert!(s.contains("--ffmpeg-location /t") && s.ends_with("-- https://youtu.be/x"));
        assert!(s.contains("--no-playlist"));
        let o = VideoOpts { quality: VideoQuality::AudioMp3, playlist: true, ..VideoOpts::default() };
        let s = build_args("https://youtu.be/x", Path::new("/d"), &o, Some(Path::new("/t/ffmpeg")), Path::new("/l")).join(" ");
        assert!(s.contains("--audio-format mp3") && s.contains("--yes-playlist"));
        let s = build_args("https://youtu.be/x", Path::new("/d"), &VideoOpts::default(), None, Path::new("/l")).join(" ");
        assert!(!s.contains("--merge-output-format") && s.contains("-f b[ext=mp4]/b"));
    }

    #[test]
    fn zip_extract() {
        use std::io::Write;
        let dir = std::env::temp_dir().join("sftp_zip_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let zp = dir.join("ff.zip");
        {
            let mut w = zip::ZipWriter::new(std::fs::File::create(&zp).unwrap());
            let o = zip::write::SimpleFileOptions::default();
            w.start_file("ffmpeg-master/bin/ffmpeg.exe", o).unwrap();
            w.write_all(b"FFMPEG").unwrap();
            w.start_file("ffmpeg-master/bin/ffprobe.exe", o).unwrap();
            w.write_all(b"FFPROBE").unwrap();
            w.start_file("ffmpeg-master/doc/readme.txt", o).unwrap();
            w.write_all(b"x").unwrap();
            w.finish().unwrap();
        }
        extract_ffmpeg_zip(&zp, &dir.join("out")).unwrap();
        assert_eq!(std::fs::read(dir.join("out/ffmpeg.exe")).unwrap(), b"FFMPEG");
        assert!(!dir.join("out/readme.txt").exists());
    }
}
