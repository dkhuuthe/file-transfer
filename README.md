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
