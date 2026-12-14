//! Kiểm thử end-to-end với một SFTP server thật.
//! Chạy: SFTP_TEST_HOST=127.0.0.1 SFTP_TEST_PORT=2222 SFTP_TEST_USER=tester SFTP_TEST_PASS=... \
//!       SFTP_TEST_ROOT=/home/tester cargo test -p sftp-core -- --nocapture

use sftp_core::sync::{self, Action, SyncEvent};
use sftp_core::*;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

fn params() -> Option<(ConnectParams, String)> {
    let host = std::env::var("SFTP_TEST_HOST").ok()?;
    Some((
        ConnectParams {
            host,
            port: std::env::var("SFTP_TEST_PORT").ok()?.parse().ok()?,
            user: std::env::var("SFTP_TEST_USER").ok()?,
            auth: Auth::Password(std::env::var("SFTP_TEST_PASS").ok()?),
        },
        std::env::var("SFTP_TEST_ROOT").ok()?,
    ))
}

fn blob(n: usize) -> Vec<u8> {
    let mut x: u64 = 88172645463325252;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

#[test]
fn e2e() {
    let Some((p, root)) = params() else {
        eprintln!("bỏ qua: chưa đặt SFTP_TEST_*");
        return;
    };
    let tmp = std::env::temp_dir().join("sftp_e2e_local");
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();

    let _ = hostkeys::forget(&p.host, p.port); // test độc lập với trạng thái known_hosts có sẵn

    // 1. host key: lần đầu phải bị từ chối, sau khi trust thì kết nối được
    let err = session::connect(&p).err().expect("phải từ chối host key lạ");
    match err.downcast_ref::<ConnectError>() {
        Some(ConnectError::UnknownHostKey(fp)) => hostkeys::trust(&p.host, p.port, fp).unwrap(),
        other => panic!("kỳ vọng UnknownHostKey, nhận {other:?}"),
    }
    // key bị đổi phải bị chặn
    hostkeys::trust(&p.host, p.port, "SHA256:00").unwrap();
    let err = session::connect(&p).err().unwrap();
    assert!(matches!(err.downcast_ref::<ConnectError>(), Some(ConnectError::HostKeyChanged { .. })));
    let fp = session::probe_fingerprint(&p.host, p.port).unwrap();
    hostkeys::trust(&p.host, p.port, &fp).unwrap();

    let mut c = Client::new(p.clone());
    c.connect().unwrap();
    let rdir = format!("{root}/e2e");
    let _ = c.remove_tree(&rdir);
    c.mkdir_all(&rdir).unwrap();

    // 2. upload có resume
    let data = blob(48 * 1024 * 1024);
    let big = tmp.join("big.bin");
    fs::write(&big, &data).unwrap();
    let remote_big = format!("{rdir}/big.bin");
    let cancel = AtomicBool::new(false);
    let r = c.upload(&big, &remote_big, &cancel, &mut |d, _| {
        if d > 4 * 1024 * 1024 {
            cancel.store(true, Ordering::Relaxed);
        }
    });
    assert!(r.is_err() && client::is_cancelled(&r.unwrap_err()));
    let names: Vec<String> = c.list(&rdir).unwrap().into_iter().map(|e| e.name).collect();
    assert!(names.contains(&"big.bin.part".to_string()), "phải còn file .part: {names:?}");
    let cancel2 = AtomicBool::new(false);
    let mut first = None;
    c.upload(&big, &remote_big, &cancel2, &mut |d, _| {
        first.get_or_insert(d);
    })
    .unwrap();
    assert!(first.unwrap() > 0, "upload phải resume từ offset > 0, nhận {first:?}");
    println!("upload resume từ offset {}", first.unwrap());
    let names: Vec<String> = c.list(&rdir).unwrap().into_iter().map(|e| e.name).collect();
    assert!(!names.contains(&"big.bin.part".to_string()));

    // 3. download có resume + đúng nội dung
    let back = tmp.join("back.bin");
    let cancel3 = AtomicBool::new(false);
    let r = c.download(&remote_big, &back, &cancel3, &mut |d, _| {
        if d > 3 * 1024 * 1024 {
            cancel3.store(true, Ordering::Relaxed);
        }
    });
    assert!(r.is_err());
    assert!(tmp.join("back.bin.part").exists());
    let cancel4 = AtomicBool::new(false);
    let mut first = None;
    c.download(&remote_big, &back, &cancel4, &mut |d, _| {
        first.get_or_insert(d);
    })
    .unwrap();
    assert!(first.unwrap() > 0);
    println!("download resume từ offset {}", first.unwrap());
    assert_eq!(fs::read(&back).unwrap(), data, "nội dung sau resume phải giống hệt");

    // 4. sync một chiều
    let filter = Filter::default();
    let src = tmp.join("src");
    fs::create_dir_all(src.join("a/b")).unwrap();
    fs::write(src.join("a/b/c.txt"), "hello").unwrap();
    fs::write(src.join("d.txt"), "world").unwrap();
    let rsync = format!("{rdir}/sync");
    let nc = AtomicBool::new(false);
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, false, &filter).unwrap();
    assert_eq!(plan.iter().filter(|a| matches!(a, Action::Upload(..))).count(), 2);
    let rep = sync::execute(&mut c, &src, &rsync, &plan, &TransferOpts::default(), &nc, &mut |_| {});
    assert!(rep.ok(), "{}", rep.summary());
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, false, &filter).unwrap();
    assert!(plan.is_empty(), "sau sync lại không còn gì để làm: {plan:?}");

    // sửa file với mtime mới → chỉ upload file đó
    fs::write(src.join("d.txt"), "world!!").unwrap();
    let f = fs::OpenOptions::new().write(true).open(src.join("d.txt")).unwrap();
    f.set_modified(SystemTime::now() + Duration::from_secs(30)).unwrap();
    drop(f);
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, false, &filter).unwrap();
    assert_eq!(plan.len(), 1);
    assert!(matches!(&plan[0], Action::Upload(r, _) if r == "d.txt"));
    sync::execute(&mut c, &src, &rsync, &plan, &TransferOpts::default(), &nc, &mut |_| {});

    // xóa file thừa
    fs::remove_file(src.join("a/b/c.txt")).unwrap();
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, true, &filter).unwrap();
    assert!(plan.iter().any(|a| matches!(a, Action::DeleteRemote { rel, .. } if rel == "a/b/c.txt")));
    let rep = sync::execute(&mut c, &src, &rsync, &plan, &TransferOpts::default(), &nc, &mut |_| {});
    assert!(rep.ok(), "{}", rep.summary());

    // 4b. danh sách loại trừ: file/thư mục khớp mẫu không được upload và không bị xóa ở đích
    let ex = Filter::from_text("*.tmp\ncache");
    fs::write(src.join("skip.tmp"), "x").unwrap();
    fs::create_dir_all(src.join("cache")).unwrap();
    fs::write(src.join("cache/x.bin"), "x").unwrap();
    let extra = tmp.join("extra.tmp");
    fs::write(&extra, "keep").unwrap();
    c.upload(&extra, &format!("{rsync}/extra.tmp"), &nc, &mut |_, _| {}).unwrap();
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, true, &ex).unwrap();
    assert!(plan.is_empty(), "mẫu loại trừ phải chặn upload và chặn xóa ở đích: {plan:?}");
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::LocalToRemote, false, &filter).unwrap();
    assert!(plan.iter().any(|a| matches!(a, Action::Upload(r, _) if r == "skip.tmp")));
    let _ = fs::remove_file(src.join("skip.tmp"));
    let _ = fs::remove_dir_all(src.join("cache"));
    let _ = c.remove_file(&format!("{rsync}/extra.tmp"));

    // 4c. truyền nhiều luồng: file lớn chia đoạn + resume theo đoạn
    let mut c2 = Client::new(p.clone());
    c2.set_opts(&TransferOpts { parallel_files: 1, threads_per_file: 4, segment_min: 1024 * 1024 });
    let seg_remote = format!("{rdir}/seg.bin");
    c2.upload(&big, &seg_remote, &nc, &mut |_, _| {}).unwrap();
    let seg_back = tmp.join("seg_back.bin");
    c2.download(&seg_remote, &seg_back, &nc, &mut |_, _| {}).unwrap();
    assert_eq!(fs::read(&seg_back).unwrap(), data, "upload/download chia đoạn phải giống hệt");
    println!("đã kiểm tra truyền chia đoạn (48MB, 4 đoạn)");

    let huge: Vec<u8> = data.iter().cycle().take(160 * 1024 * 1024).copied().collect();
    let huge_path = tmp.join("huge.bin");
    fs::write(&huge_path, &huge).unwrap();
    let huge_remote = format!("{rdir}/huge.bin");
    let cx = AtomicBool::new(false);
    let r = c2.upload(&huge_path, &huge_remote, &cx, &mut |d, _| {
        if d > 20 * 1024 * 1024 {
            cx.store(true, Ordering::Relaxed);
        }
    });
    assert!(r.is_err() && client::is_cancelled(&r.unwrap_err()), "phải bị hủy giữa chừng");
    let cx2 = AtomicBool::new(false);
    let mut first = None;
    c2.upload(&huge_path, &huge_remote, &cx2, &mut |d, _| {
        first.get_or_insert(d);
    })
    .unwrap();
    assert!(first.unwrap() > 0, "upload chia đoạn phải resume, nhận {first:?}");
    println!("upload chia đoạn resume từ {}", first.unwrap());
    let huge_back = tmp.join("huge_back.bin");
    let cx3 = AtomicBool::new(false);
    let r = c2.download(&huge_remote, &huge_back, &cx3, &mut |d, _| {
        if d > 30 * 1024 * 1024 {
            cx3.store(true, Ordering::Relaxed);
        }
    });
    assert!(r.is_err());
    let cx4 = AtomicBool::new(false);
    let mut first = None;
    c2.download(&huge_remote, &huge_back, &cx4, &mut |d, _| {
        first.get_or_insert(d);
    })
    .unwrap();
    assert!(first.unwrap() > 0);
    println!("download chia đoạn resume từ {}", first.unwrap());
    assert!(fs::read(&huge_back).unwrap() == huge, "nội dung 160MB sau resume phải giống hệt");
    drop(huge);
    let _ = fs::remove_file(&huge_path);
    let _ = fs::remove_file(&huge_back);
    let _ = c2.remove_file(&huge_remote);

    // 4d. đồng bộ song song nhiều file
    let psrc = tmp.join("psrc");
    fs::create_dir_all(psrc.join("sub")).unwrap();
    for i in 0..40usize {
        let sz = 10_000 + i * 9_000;
        let dir = if i % 2 == 0 { psrc.clone() } else { psrc.join("sub") };
        fs::write(dir.join(format!("f{i}.dat")), &data[i * 1000..i * 1000 + sz]).unwrap();
    }
    fs::write(psrc.join("two.bin"), &data[..6 * 1024 * 1024]).unwrap();
    let rpar = format!("{rdir}/par");
    let popts = TransferOpts { parallel_files: 4, threads_per_file: 2, segment_min: 1024 * 1024 };
    let plan = sync::plan(&mut c, &psrc, &rpar, SyncDirection::LocalToRemote, false, &filter).unwrap();
    let mut max_done = 0u64;
    let mut total_seen = 0u64;
    let rep = sync::execute(&mut c, &psrc, &rpar, &plan, &popts, &nc, &mut |ev| {
        if let SyncEvent::Overall { done, total } = ev {
            max_done = max_done.max(done);
            total_seen = total;
        }
    });
    assert!(rep.ok(), "{}", rep.summary());
    assert_eq!(rep.uploaded, 41);
    assert!(total_seen > 0 && max_done == total_seen, "tiến độ tổng phải đạt 100%: {max_done}/{total_seen}");
    let plan = sync::plan(&mut c, &psrc, &rpar, SyncDirection::LocalToRemote, false, &filter).unwrap();
    assert!(plan.is_empty(), "{plan:?}");
    // tải lại song song vào thư mục khác và so sánh
    let pback = tmp.join("pback");
    let plan = sync::plan(&mut c, &pback, &rpar, SyncDirection::RemoteToLocal, false, &filter).unwrap();
    let rep = sync::execute(&mut c, &pback, &rpar, &plan, &popts, &nc, &mut |_| {});
    assert!(rep.ok() && rep.downloaded == 41, "{}", rep.summary());
    assert_eq!(fs::read(pback.join("sub/f1.dat")).unwrap(), fs::read(psrc.join("sub/f1.dat")).unwrap());
    assert_eq!(fs::read(pback.join("two.bin")).unwrap(), fs::read(psrc.join("two.bin")).unwrap());
    println!("đồng bộ song song 41 file OK");

    // 5. hai chiều: file chỉ có ở một bên được chép sang bên kia
    fs::write(src.join("only_local.txt"), "L").unwrap();
    let other = tmp.join("other.txt");
    fs::write(&other, "R").unwrap();
    c.upload(&other, &format!("{rsync}/only_remote.txt"), &nc, &mut |_, _| {}).unwrap();
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::Bidirectional, false, &filter).unwrap();
    assert!(plan.iter().any(|a| matches!(a, Action::Upload(r, _) if r == "only_local.txt")));
    assert!(plan.iter().any(|a| matches!(a, Action::Download(r, _) if r == "only_remote.txt")));
    let rep = sync::execute(&mut c, &src, &rsync, &plan, &TransferOpts::default(), &nc, &mut |_| {});
    assert!(rep.ok(), "{}", rep.summary());
    assert_eq!(fs::read_to_string(src.join("only_remote.txt")).unwrap(), "R");
    let plan = sync::plan(&mut c, &src, &rsync, SyncDirection::Bidirectional, false, &filter).unwrap();
    assert!(plan.is_empty(), "{plan:?}");

    // 6. mất kết nối giữa chừng → client tự kết nối lại và resume
    //    (cần SFTP_TEST_KILL_CMD, ví dụ: pkill -f "sshd: tester")
    if let Ok(kill) = std::env::var("SFTP_TEST_KILL_CMD") {
        // file đủ lớn để callback tiến độ (mỗi 100ms) kịp chạy giữa chừng trên loopback
        let big2 = tmp.join("big2.bin");
        let data: Vec<u8> = data.iter().cycle().take(300 * 1024 * 1024).copied().collect();
        fs::write(&big2, &data).unwrap();
        let remote_big2 = format!("{rdir}/big2.bin");
        let nc2 = AtomicBool::new(false);
        let mut killed = false;
        let mut last = 0u64;
        let mut restart_offset: Option<u64> = None;
        c.upload(&big2, &remote_big2, &nc2, &mut |d, _| {
            if (d < last || d > last + 512 * 1024) && last > 0 && restart_offset.is_none() {
                restart_offset = Some(d);
            }
            last = last.max(d);
            if !killed && d > 20 * 1024 * 1024 {
                killed = true;
                std::process::Command::new("sh").arg("-c").arg(&kill).status().unwrap();
                std::thread::sleep(Duration::from_millis(300));
            }
        })
        .unwrap_or_else(|e| panic!("{e:#} / {:?}", e.chain().map(|c| format!("{c:?}")).collect::<Vec<_>>()));
        println!("sau khi bị ngắt kết nối, resume từ offset {restart_offset:?}");
        assert!(restart_offset.unwrap_or(0) > 0, "phải tự kết nối lại và resume");
        let got = c.list(&rdir).unwrap().iter().find(|e| e.name == "big2.bin").unwrap().size;
        assert_eq!(got, data.len() as u64);
    }

    let _ = c.remove_tree(&rdir);
    let _: PathBuf = tmp;
}
