//! Kiểm thử trình tải HTTP với một server HTTP tối giản tự dựng (hỗ trợ Range, If-Range, ETag,
//! redirect, Content-Disposition, HEAD bị cấm, ngắt kết nối giữa chừng).

use sftp_core::config::ConflictAction;
use sftp_core::http::{self, HttpOpts, Outcome};
use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

fn blob(n: usize) -> Vec<u8> {
    let mut x: u64 = 0x9E3779B97F4A7C15;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

struct Srv {
    data: Vec<u8>,
    range_starts: Mutex<Vec<u64>>,
    flaky_hits: AtomicUsize,
    stop: AtomicBool,
}

fn handle(mut s: TcpStream, srv: Arc<Srv>) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 2048];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    let head = String::from_utf8_lossy(&buf).to_string();
    let mut lines = head.lines();
    let first = lines.next().unwrap_or("");
    let mut it = first.split_whitespace();
    let (method, path) = (it.next().unwrap_or(""), it.next().unwrap_or("/").to_string());
    let hdrs: HashMap<String, String> = lines
        .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string())))
        .collect();
    let total = srv.data.len() as u64;
    let common = "ETag: \"v1\"\r\nLast-Modified: Sun, 06 Nov 1994 08:49:37 GMT\r\nAccept-Ranges: bytes\r\nConnection: close\r\n";

    let respond = |s: &mut TcpStream, status: &str, extra: &str, body: &[u8], clen: u64| {
        let h = format!("HTTP/1.1 {status}\r\n{common}{extra}Content-Length: {clen}\r\n\r\n");
        let _ = s.write_all(h.as_bytes());
        let _ = s.write_all(body);
    };

    match path.as_str() {
        "/redir" => {
            let h = "HTTP/1.1 302 Found\r\nLocation: /dir/real%20file.bin\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = s.write_all(h.as_bytes());
        }
        "/missing" => respond(&mut s, "404 Not Found", "", b"", 0),
        "/cd" => {
            respond(&mut s, "200 OK", "Content-Disposition: attachment; filename=\"my file.zip\"\r\n", if method == "HEAD" { b"" } else { &srv.data[..1000] }, 1000)
        }
        "/nohead" if method == "HEAD" => respond(&mut s, "405 Method Not Allowed", "", b"", 0),
        _ => {
            let flaky = path == "/flaky.bin";
            let mut start = 0u64;
            let mut end = total - 1;
            let mut partial = false;
            if let Some(r) = hdrs.get("range") {
                if let Some(spec) = r.strip_prefix("bytes=") {
                    let (a, b) = spec.split_once('-').unwrap_or((spec, ""));
                    start = a.parse().unwrap_or(0);
                    if let Ok(e) = b.parse::<u64>() {
                        end = e.min(total - 1);
                    }
                    // If-Range không khớp -> trả toàn bộ 200
                    let ok = hdrs.get("if-range").map(|v| v == "\"v1\"").unwrap_or(true);
                    partial = ok;
                    if !ok {
                        start = 0;
                        end = total - 1;
                    }
                }
            }
            if method == "HEAD" {
                respond(&mut s, "200 OK", "", b"", total);
                return;
            }
            if partial {
                srv.range_starts.lock().unwrap().push(start);
            }
            let body = &srv.data[start as usize..=end as usize];
            let clen = body.len() as u64;
            let (status, extra) = if partial {
                ("206 Partial Content", format!("Content-Range: bytes {start}-{end}/{total}\r\n"))
            } else {
                ("200 OK", String::new())
            };
            if flaky && srv.flaky_hits.fetch_add(1, Ordering::SeqCst) == 0 {
                // lần đầu: hứa đủ Content-Length nhưng chỉ gửi một nửa rồi ngắt
                let h = format!("HTTP/1.1 {status}\r\n{common}{extra}Content-Length: {clen}\r\n\r\n");
                let _ = s.write_all(h.as_bytes());
                let _ = s.write_all(&body[..body.len() / 2]);
                let _ = s.flush();
                return;
            }
            respond(&mut s, status, &extra, body, clen);
        }
    }
}

fn start(data: Vec<u8>) -> (String, Arc<Srv>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let srv = Arc::new(Srv { data, range_starts: Mutex::new(vec![]), flaky_hits: AtomicUsize::new(0), stop: AtomicBool::new(false) });
    let s2 = srv.clone();
    thread::spawn(move || {
        for c in l.incoming() {
            if s2.stop.load(Ordering::Relaxed) {
                break;
            }
            if let Ok(c) = c {
                let s3 = s2.clone();
                thread::spawn(move || handle(c, s3));
            }
        }
    });
    (base, srv)
}

fn opts(threads: usize, policy: ConflictAction) -> HttpOpts {
    HttpOpts { threads, segment_min: 1024 * 1024, max_retries: 3, on_conflict: policy }
}

fn get(url: &str, dir: &std::path::Path, o: &HttpOpts) -> anyhow::Result<Outcome> {
    http::download(url, dir, o, &AtomicBool::new(false), &mut |_| {}, &mut |_, _| {})
}

#[test]
fn http_downloads() {
    let data = blob(9 * 1024 * 1024);
    let (base, srv) = start(data.clone());
    let tmp = std::env::temp_dir().join("sftp_http_test");
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();

    // 1. một luồng, tên từ URL
    let d1 = tmp.join("single");
    let Outcome::Done(p) = get(&format!("{base}/files/big.bin"), &d1, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(p.file_name().unwrap(), "big.bin");
    assert_eq!(fs::read(&p).unwrap(), data);
    // mtime lấy từ Last-Modified
    let m = fs::metadata(&p).unwrap().modified().unwrap().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    assert_eq!(m, 784111777);

    // 2. chia đoạn: nhiều Range khác nhau chạy song song
    srv.range_starts.lock().unwrap().clear();
    let d2 = tmp.join("seg");
    let mut seen_progress = 0u64;
    let r = http::download(&format!("{base}/files/big.bin"), &d2, &opts(4, ConflictAction::Rename), &AtomicBool::new(false), &mut |_| {}, &mut |d, _| seen_progress = seen_progress.max(d)).unwrap();
    let Outcome::Done(p2) = r else { panic!() };
    assert_eq!(fs::read(&p2).unwrap(), data);
    let starts = srv.range_starts.lock().unwrap().clone();
    assert!(starts.len() >= 2, "phải có nhiều request Range: {starts:?}");
    assert!(seen_progress >= data.len() as u64 - 1);
    println!("chia đoạn: {} request Range", starts.len());

    // 3. server ngắt giữa chừng -> tự resume bằng Range
    srv.range_starts.lock().unwrap().clear();
    let d3 = tmp.join("flaky");
    let Outcome::Done(p3) = get(&format!("{base}/flaky.bin"), &d3, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(fs::read(&p3).unwrap(), data);
    let starts = srv.range_starts.lock().unwrap().clone();
    assert!(starts.iter().any(|s| *s > 0), "phải resume từ offset > 0: {starts:?}");
    println!("resume sau khi server ngắt: bắt đầu lại từ {starts:?}");

    // 4. redirect + tên có %20 ; Content-Disposition ; HEAD bị cấm
    let d4 = tmp.join("misc");
    let Outcome::Done(p4) = get(&format!("{base}/redir"), &d4, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(p4.file_name().unwrap(), "real file.bin");
    let Outcome::Done(p5) = get(&format!("{base}/cd"), &d4, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(p5.file_name().unwrap(), "my file.zip");
    let Outcome::Done(p6) = get(&format!("{base}/nohead"), &d4, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(fs::read(&p6).unwrap().len(), data.len());

    // 5. trùng tên: đổi tên / bỏ qua / ghi đè
    let Outcome::Done(p7) = get(&format!("{base}/files/big.bin"), &d1, &opts(1, ConflictAction::Rename)).unwrap() else { panic!() };
    assert_eq!(p7.file_name().unwrap(), "big (1).bin");
    assert!(matches!(get(&format!("{base}/files/big.bin"), &d1, &opts(1, ConflictAction::Skip)).unwrap(), Outcome::Skipped(_)));
    // cùng kích thước & cùng mtime -> "ghi đè nếu khác" phải bỏ qua
    assert!(matches!(get(&format!("{base}/files/big.bin"), &d1, &opts(1, ConflictAction::OverwriteIfDifferent)).unwrap(), Outcome::Skipped(_)));
    fs::write(d1.join("big.bin"), b"cu").unwrap();
    assert!(matches!(get(&format!("{base}/files/big.bin"), &d1, &opts(1, ConflictAction::OverwriteIfDifferent)).unwrap(), Outcome::Done(_)));
    assert_eq!(fs::read(d1.join("big.bin")).unwrap(), data);

    // 6. lỗi 404: báo lỗi ngay, không thử lại lâu
    let t = std::time::Instant::now();
    let e = get(&format!("{base}/missing"), &d4, &opts(1, ConflictAction::Rename)).unwrap_err();
    assert!(format!("{e:#}").contains("404"), "{e:#}");
    assert!(t.elapsed().as_secs() < 3);

    // 7. hủy giữa chừng
    let c = AtomicBool::new(true);
    let e = http::download(&format!("{base}/files/other.bin"), &tmp.join("cancel"), &opts(1, ConflictAction::Rename), &c, &mut |_| {}, &mut |_, _| {}).unwrap_err();
    assert!(e.downcast_ref::<sftp_core::transfer::Cancelled>().is_some(), "{e:#}");

    // 8. link không hợp lệ
    assert!(get("ftp://x/y", &d4, &opts(1, ConflictAction::Rename)).is_err());
    srv.stop.store(true, Ordering::Relaxed);
}
