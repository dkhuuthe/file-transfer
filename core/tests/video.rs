//! Kiểm thử tải video qua yt-dlp (cần mạng tới GitHub để cài yt-dlp, và python3 + ffmpeg).
//! Chạy: SFTP_TEST_VIDEO=<thư mục chứa test.mp4> cargo test -p sftp-core --test video -- --nocapture
//! Dùng extractor "generic" của yt-dlp với một HTTP server cục bộ phục vụ file mp4.

use sftp_core::config::VideoQuality;
use sftp_core::video::{self, Tools, VideoEvent, VideoOpts};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

struct Py(Child);
impl Drop for Py {
    fn drop(&mut self) {
        let _ = self.0.kill();
    }
}

#[test]
fn video_download() {
    let Ok(site) = std::env::var("SFTP_TEST_VIDEO") else {
        eprintln!("bỏ qua: chưa đặt SFTP_TEST_VIDEO");
        return;
    };
    let no_cancel = AtomicBool::new(false);

    // cài yt-dlp bằng chính bộ cài của thư viện
    let mut tools = Tools::locate();
    if tools.ytdlp.is_none() {
        let p = video::install_ytdlp(&no_cancel, &mut |_, _| {}).expect("cài yt-dlp");
        tools = Tools::locate();
        assert_eq!(tools.ytdlp.as_deref(), Some(p.as_path()));
    }
    let ver = video::ytdlp_version(tools.ytdlp.as_ref().unwrap()).expect("yt-dlp --version");
    println!("yt-dlp {ver}, ffmpeg: {:?}", tools.ffmpeg);
    assert!(tools.ffmpeg.is_some(), "cần ffmpeg để kiểm thử ghép/chuyển định dạng");

    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let _srv = Py(Command::new("python3")
        .args(["-m", "http.server", &port.to_string(), "--bind", "127.0.0.1", "--directory", &site])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap());
    for _ in 0..50 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let url = format!("http://127.0.0.1:{port}/test.mp4");
    let out = std::env::temp_dir().join("sftp_video_test");
    let _ = std::fs::remove_dir_all(&out);

    // 1. chất lượng tốt nhất -> mp4, có sự kiện tiêu đề + tiến độ
    let (mut got_title, mut got_progress) = (false, false);
    let files = video::download(&tools, &url, &out.join("best"), &VideoOpts::default(), &no_cancel, &mut |e| match e {
        VideoEvent::Title(t) => {
            got_title = true;
            assert!(t.contains("test"), "{t}");
        }
        VideoEvent::Progress { done, .. } => got_progress |= done > 0,
        VideoEvent::Stage(_) => {}
    })
    .expect("tải video");
    assert_eq!(files.len(), 1, "{files:?}");
    assert!(files[0].exists() && files[0].extension().unwrap() == "mp4", "{files:?}");
    assert!(got_title && got_progress, "title={got_title} progress={got_progress}");
    println!("OK mp4: {:?}", files[0]);

    // 2. chỉ âm thanh MP3 (cần ffmpeg)
    let o = VideoOpts { quality: VideoQuality::AudioMp3, ..VideoOpts::default() };
    let files = video::download(&tools, &url, &out.join("mp3"), &o, &no_cancel, &mut |_| {}).expect("tải mp3");
    assert!(files[0].extension().unwrap() == "mp3" && std::fs::metadata(&files[0]).unwrap().len() > 1000, "{files:?}");
    println!("OK mp3: {:?}", files[0]);

    // 3. không có ffmpeg vẫn tải được định dạng đơn + báo cảnh báo
    let no_ff = Tools { ytdlp: tools.ytdlp.clone(), ffmpeg: None };
    let mut warned = false;
    let files = video::download(&no_ff, &url, &out.join("noff"), &VideoOpts::default(), &no_cancel, &mut |e| {
        if matches!(e, VideoEvent::Stage(s) if s.contains("ffmpeg")) {
            warned = true;
        }
    })
    .expect("tải không ffmpeg");
    assert!(files[0].exists() && warned);

    // 4. link lỗi 404 -> lỗi có nội dung
    let e = video::download(&tools, &format!("http://127.0.0.1:{port}/nope.mp4"), &out.join("e"), &VideoOpts::default(), &no_cancel, &mut |_| {}).unwrap_err();
    let msg = format!("{e:#}");
    assert!(msg.contains("404") || msg.to_lowercase().contains("not found"), "{msg}");
    println!("OK lỗi: {msg}");

    // 5. hủy ngay khi có sự kiện đầu tiên: tiến trình (cả cây) phải biến mất
    let cancel = AtomicBool::new(false);
    let e = video::download(&tools, &url, &out.join("cancel"), &VideoOpts::default(), &cancel, &mut |_| cancel.store(true, Ordering::Relaxed));
    // có thể đã kịp tải xong trước khi sự kiện đầu tiên được xử lý; nếu bị hủy thì phải đúng loại lỗi
    if let Err(e) = e {
        assert!(e.downcast_ref::<sftp_core::transfer::Cancelled>().is_some(), "{e:#}");
    }
    std::thread::sleep(Duration::from_millis(800));
    let left = Command::new("pgrep").args(["-f", &format!("127.0.0.1:{port}/test.mp4")]).output().unwrap();
    assert!(String::from_utf8_lossy(&left.stdout).trim().is_empty(), "còn tiến trình yt-dlp sót lại: {}", String::from_utf8_lossy(&left.stdout));
}
