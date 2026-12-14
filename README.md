# SFTP Suite (Rust)

- `core/`  thư viện lõi tự phát triển: kết nối + xác thực host key, truyền file có resume, retry/tự kết nối lại, engine đồng bộ, bộ hẹn giờ.
- `gui/`   giao diện kiểu FileZilla (egui): 2 khung máy/server, hàng đợi truyền, đồng bộ, lịch tự động.
- `cli/`   `sftp-cli daemon` chạy lịch nền không cần giao diện; `sftp-cli trust <site>` tin cậy host key.

Build (Windows): `cargo build --release` -> `target\release\sftp-gui.exe`, `sftp-cli.exe`
Cần Rust >= 1.85 (nên dùng bản stable mới nhất).

Cấu hình: `%APPDATA%\sftp-suite\` (config.json, known_hosts.json). Mật khẩu lưu trong Windows Credential Manager.

Mặc định:
- Trùng tên file khi upload/download: đặt ở tab "Cài đặt" (hỏi / ghi đè / bỏ qua / chỉ nếu mới hơn / chỉ nếu khác / đổi tên). Hộp thoại hỏi có "áp dụng cho tất cả" và "đặt làm mặc định".
- Danh sách loại trừ chung (`*.tmp`, `node_modules`, ...) + mẫu riêng cho từng tác vụ/lần đồng bộ.

Tăng tốc (tab "Cài đặt"):
- Số file truyền song song (mặc định 2) — mỗi luồng một kết nối riêng, dùng cho hàng đợi, đồng bộ và tác vụ định kỳ.
- Số luồng cho mỗi file lớn (mặc định 4, file >= 32 MB): file được chia thành các đoạn tải/tải lên cùng lúc, resume theo từng đoạn.

Tải từ HTTP/HTTPS (tab "Tải từ URL", hoặc `sftp-cli get <link>... --dest DIR [--list links.txt]`):
- Dán nhiều link (mỗi dòng một link); tên file lấy từ Content-Disposition hoặc URL; theo redirect.
- Resume (Range + If-Range), chia đoạn cho file lớn, tự thử lại; dùng chung cài đặt song song/luồng/trùng tên với SFTP.
- HTTPS dùng kho chứng chỉ của hệ điều hành (Windows Certificate Store). Không cần kết nối SFTP.

Tải video YouTube/Facebook/TikTok/... (tab "Tải video", hoặc `sftp-cli video <link>... --dest DIR --quality 720|mp3|...`):
- Dùng yt-dlp (+ ffmpeg để ghép hình/tiếng, MP3). Bấm "Cài / cập nhật yt-dlp" (và "Cài ffmpeg" trên Windows) — công cụ lưu ở `%APPDATA%\sftp-suite\tools`. Cập nhật yt-dlp định kỳ vì các trang hay đổi.
- Chất lượng: tốt nhất / 1080 / 720 / 480 / MP3 / M4A; tải playlist; phụ đề; cookie từ trình duyệt hoặc cookies.txt (cho nội dung cần đăng nhập, hoặc khi YouTube yêu cầu xác minh).
- Link thuộc trang video dán vào tab "Tải từ URL" sẽ tự chuyển sang hàng đợi video.
- Chỉ tải nội dung bạn có quyền tải và tuân thủ điều khoản của từng nền tảng. Không hỗ trợ nội dung có DRM.

Kiểm thử với server thật:
SFTP_TEST_HOST=... SFTP_TEST_PORT=22 SFTP_TEST_USER=... SFTP_TEST_PASS=... SFTP_TEST_ROOT=/home/user cargo test -p sftp-core -- --nocapture
(thêm SFTP_TEST_KILL_CMD='lệnh ngắt kết nối' để thử tự kết nối lại + resume)

Kiểm thử tải video: SFTP_TEST_VIDEO=<thư mục có test.mp4> cargo test -p sftp-core --test video -- --nocapture (cần python3, ffmpeg, mạng tới GitHub)

## Nâng cấp giao diện
- Icon thư mục và hai mũi tên: `gui/assets/app.ico` (EXE), `app.rgba` (cửa sổ).
- Chuột phải trên tên file/thư mục ở hai khung hoặc tên mục trong hàng đợi để mở menu. Chuột phải vào mục chưa chọn sẽ chọn riêng mục đó; mục đã chọn giữ nguyên nhóm.
- Hàng đợi SFTP hiển thị thống kê riêng Download/Upload, tốc độ ước tính cộng dồn của các mục đang chạy. Một thư mục được tính là một mục hàng đợi, không phải số file con. Tốc độ về 0 nếu không có cập nhật đủ lâu.
- Cài đặt → Cỡ chữ / giao diện: 80–180%, lưu trong config.json. Tùy chọn phóng to cả giao diện.
- Windows MSVC: mở Developer PowerShell for Visual Studio (có Windows SDK và rc.exe), chạy `cargo build --release --locked -p sftp-gui`. Với GNU, cần windres đúng kiến trúc (có thể đặt biến WINDRES). EXE nằm tại `target\release\sftp-gui.exe`.
- Bản chỉnh sửa chưa được biên dịch hoặc kiểm thử SFTP thực tế trong môi trường tạo gói.

## Bản mở rộng GUI / CLI / daemon

- Nhấn tiêu đề Tên, Kích thước, Sửa đổi để sắp xếp tăng/giảm riêng từng khung; thư mục luôn đứng trước file.
- Menu chuột phải và zoom 80–180% giữ nguyên. Hàng đợi có phần trăm, tốc độ, ETA (giây), thời gian thực tế khi hoàn thành và số chunk dự kiến theo cấu hình chia đoạn (không phải số chunk đã hoàn tất). Với thư mục, chunk là tổng dự kiến của các file trong kế hoạch đồng bộ.
- Site mới mặc định lưu mật khẩu/passphrase vào Windows Credential Manager; có thể bỏ chọn. Chọn lại site sẽ nạp mật khẩu vào ô che ký tự. Không ghi mật khẩu vào JSON. CLI/daemon cần chạy cùng tài khoản Windows đã lưu credential. Ngoài Windows chưa hỗ trợ lưu mật khẩu.
- CLI SFTP trực tiếp (site đã lưu và host key đã trust):

```powershell
cargo build --release --locked
.\target\release\sftp-cli.exe trust MySite
.\target\release\sftp-cli.exe download MySite /remote/file.zip C:\Downloads\file.zip
.\target\release\sftp-cli.exe upload MySite C:\Downloads\file.zip /remote/file.zip
.\target\release\sftp-cli.exe run MyJob
.\target\release\sftp-cli.exe daemon --log-days 7
.\target\release\sftp-cli.exe daemon --log-days 14 --log-dir C:\SFTPLogs
```

Log mặc định tại thư mục cấu hình `sftp-suite/logs` (Windows: `%APPDATA%\sftp-suite\logs`), file `daemon-YYYY-MM-DD.log`. Dọn khi khởi động và mỗi giờ, giữ 7 ngày lịch mặc định; chỉ xóa file thường có tên log đúng mẫu. Log chứa tên job, đường dẫn và lỗi; bảo vệ quyền truy cập thư mục log. CLI trực tiếp dùng cơ chế resume của core; kiểm tra đường dẫn đích trước khi chạy.

Build icon: dùng Windows SDK hoặc windres; nếu không có thì build script cảnh báo và bỏ qua icon EXE, vẫn có icon cửa sổ. Có thể đặt `$env:SFTP_SKIP_EXE_ICON = "1"`.

Bản này chưa được chạy Cargo hoặc kiểm thử SFTP trên Windows trong môi trường tạo gói. Chạy `cargo check --workspace --locked` và `cargo test --workspace --locked` trước khi triển khai.

## Multi-site GUI
- Nhấn `+ Site`, chọn site đã lưu hoặc nhập thông tin, lưu site nếu cần rồi kết nối.
- Mỗi tab có kết nối duyệt file, nhóm worker, đường dẫn Local/Remote, hàng đợi và hộp thoại riêng. Chuyển tab không ngắt truyền; sự kiện của tab nền vẫn được xử lý.
- Thanh trên hiển thị tổng số mục chờ/đang truyền và tốc độ theo chiều của mọi site. Hàng đợi bên dưới thuộc tab hiện tại.
- Số worker `parallel_files` áp dụng cho từng site, không phải giới hạn toàn ứng dụng. Dùng thư mục đích riêng để tránh ghi đồng thời vào cùng file; không có khóa đường dẫn toàn cục.
- Ngắt kết nối chỉ hủy hàng đợi của tab đó. Đóng tab sau khi ngắt kết nối và đóng cửa sổ đồng bộ. Để đổi thông tin kết nối, xóa lịch sử hàng đợi đã kết thúc hoặc mở tab mới.
- Kiểm thử thủ công: kết nối A, tải file lớn, mở B và upload; chuyển A/B và kiểm tra tiến độ, hủy B và xác nhận A tiếp tục; kiểm tra retry chỉ trong tab gốc và xác nhận host key riêng từng tab.
- Bản sửa chưa được chạy cargo check/build hoặc kiểm thử SFTP thực tế trong môi trường tạo gói.

### Windows: tên file/thư mục có dấu cách cuối
SFTP dùng đường dẫn local verbatim (`\\?\C:\...` hoặc `\\?\UNC\...`) để giữ nguyên tên như `Female `, không tự đổi thành `Female`. NTFS và filesystem đích phải hỗ trợ tên này. Explorer có thể không thao tác được với tên đặc biệt; dùng ứng dụng để duyệt. Không tự gộp thư mục đã bị trim từ lần đồng bộ cũ. Tắt xóa file thừa khi kiểm tra lần đầu. Nếu tạo thư mục hoặc truyền file lỗi, sync bỏ qua pha xóa. Chưa kiểm thử trên Windows.

### CLI progress (PathFix + CLI)
Interactive stderr uses one live line, rotating active HTTP/video transfers every 0.5s when callbacks arrive. File names and final results are printed separately. Sizes use binary units, ETA is HH:MM:SS, speed is smoothed. Redirected stderr or `SFTP_PLAIN_PROGRESS=1` uses periodic plain lines (10s plus completion). Daemon logging is unchanged. The live line targets an 80-column terminal; use plain mode for narrower terminals.

### CLI batch mappings
UTF-8 list, one `source|destination` per line, no spaces around separator unless part of the name. Blank lines and # comments ignored. Existing directories or destinations ending in slash (local also backslash) use source/server filename. New directories must have a trailing separator. Explicit HTTP filenames skip existing files to avoid automatic renaming. SFTP retains existing overwrite/resume behavior. Remote upload paths must be absolute.

```
sftp-cli download-list --list list.txt --threads 8 --segment-min-mb 8
sftp-cli download-list --site MySite --list list.txt --threads 8
sftp-cli upload-list MySite --list list.txt --threads 8
```
Batch mappings are sequential (parallel=1) to avoid destination collisions. Each large file can use parallel chunks. HTTP requires Range support and a usable validator; otherwise single-stream. Existing commands unchanged. No new dependencies. Build and tests not executed in preparation environment.
