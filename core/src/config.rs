use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::session::{Auth, ConnectParams};

pub fn config_dir() -> PathBuf {
    dirs::config_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("sftp-suite")
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum AuthMethod {
    #[default]
    Password,
    Key,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Site {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub auth: AuthMethod,
    /// Đường dẫn private key (khi auth = Key)
    pub key_path: String,
    /// Lưu mật khẩu/passphrase vào Windows Credential Manager
    pub save_secret: bool,
    pub remote_dir: String,
    pub local_dir: String,
}

impl Default for Site {
    fn default() -> Self {
        Site {
            name: String::new(),
            host: String::new(),
            port: 22,
            user: String::new(),
            auth: AuthMethod::Password,
            key_path: String::new(),
            save_secret: true,
            remote_dir: "/".into(),
            local_dir: String::new(),
        }
    }
}

impl Site {
    /// `secret` = mật khẩu (Password) hoặc passphrase của key (Key).
    pub fn to_params(&self, secret: Option<String>) -> Result<ConnectParams> {
        let auth = match self.auth {
            AuthMethod::Password => Auth::Password(
                secret
                    .filter(|s| !s.is_empty())
                    .context("Chưa có mật khẩu cho site này")?,
            ),
            AuthMethod::Key => {
                if self.key_path.trim().is_empty() {
                    anyhow::bail!("Chưa chọn private key");
                }
                Auth::Key {
                    path: PathBuf::from(self.key_path.trim()),
                    passphrase: secret.filter(|s| !s.is_empty()),
                }
            }
        };
        Ok(ConnectParams {
            host: self.host.trim().to_string(),
            port: self.port,
            user: self.user.trim().to_string(),
            auth,
        })
    }
}

/// Hành động mặc định khi file đích đã tồn tại.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ConflictAction {
    #[default]
    Ask,
    Overwrite,
    Skip,
    OverwriteIfNewer,
    OverwriteIfDifferent,
    Rename,
}

impl ConflictAction {
    pub const ALL: [ConflictAction; 6] = [
        ConflictAction::Ask,
        ConflictAction::Overwrite,
        ConflictAction::Skip,
        ConflictAction::OverwriteIfNewer,
        ConflictAction::OverwriteIfDifferent,
        ConflictAction::Rename,
    ];
    /// Các lựa chọn hợp lệ trong hộp thoại hỏi (không gồm "Ask").
    pub const CHOICES: [ConflictAction; 5] = [
        ConflictAction::Overwrite,
        ConflictAction::Skip,
        ConflictAction::OverwriteIfNewer,
        ConflictAction::OverwriteIfDifferent,
        ConflictAction::Rename,
    ];
    pub fn label(&self) -> &'static str {
        match self {
            ConflictAction::Ask => "Hỏi mỗi lần",
            ConflictAction::Overwrite => "Ghi đè",
            ConflictAction::Skip => "Bỏ qua",
            ConflictAction::OverwriteIfNewer => "Ghi đè nếu nguồn mới hơn",
            ConflictAction::OverwriteIfDifferent => "Ghi đè nếu khác kích thước/thời gian",
            ConflictAction::Rename => "Giữ cả hai (tự đổi tên)",
        }
    }
}

/// Chất lượng khi tải video (qua yt-dlp).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum VideoQuality {
    #[default]
    Best,
    P1080,
    P720,
    P480,
    AudioMp3,
    AudioM4a,
}

impl VideoQuality {
    pub const ALL: [VideoQuality; 6] = [
        VideoQuality::Best,
        VideoQuality::P1080,
        VideoQuality::P720,
        VideoQuality::P480,
        VideoQuality::AudioMp3,
        VideoQuality::AudioM4a,
    ];
    pub fn label(&self) -> &'static str {
        match self {
            VideoQuality::Best => "Tốt nhất",
            VideoQuality::P1080 => "Tối đa 1080p",
            VideoQuality::P720 => "Tối đa 720p",
            VideoQuality::P480 => "Tối đa 480p",
            VideoQuality::AudioMp3 => "Chỉ âm thanh (MP3)",
            VideoQuality::AudioM4a => "Chỉ âm thanh (M4A)",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(default)]
pub struct VideoSettings {
    pub quality: VideoQuality,
    /// Link là playlist/kênh thì tải cả danh sách
    pub playlist: bool,
    /// Tải phụ đề (vi, en) thành file .srt
    pub subtitles: bool,
    /// Lấy cookie từ trình duyệt (chrome, edge, firefox, brave...) — cần cho nội dung cần đăng nhập
    pub cookies_browser: String,
    /// Hoặc file cookies.txt
    pub cookies_file: String,
    pub dest: String,
}

impl Default for VideoSettings {
    fn default() -> Self {
        VideoSettings {
            quality: VideoQuality::Best,
            playlist: false,
            subtitles: false,
            cookies_browser: String::new(),
            cookies_file: String::new(),
            dest: String::new(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(default)]
pub struct Defaults {
    pub ui_zoom_percent: u32,
    pub on_conflict: ConflictAction,
    /// Mẫu loại trừ dùng chung (mỗi dòng một mẫu).
    pub exclude: String,
    /// Số file truyền song song
    pub parallel_files: u32,
    /// Số luồng cho mỗi file lớn
    pub threads_per_file: u32,
    /// Chỉ chia luồng cho file từ ngưỡng này (MB)
    pub segment_min_mb: u64,
    pub video: VideoSettings,
}

impl Defaults {
    pub fn video_opts(&self) -> crate::video::VideoOpts {
        let v = &self.video;
        crate::video::VideoOpts {
            quality: v.quality,
            playlist: v.playlist,
            subtitles: v.subtitles,
            cookies_browser: v.cookies_browser.clone(),
            cookies_file: v.cookies_file.clone(),
            fragments: self.threads_per_file.clamp(1, 8) as usize,
        }
    }

    pub fn http_opts(&self) -> crate::http::HttpOpts {
        crate::http::HttpOpts {
            threads: self.threads_per_file.clamp(1, 8) as usize,
            segment_min: self.segment_min_mb.max(1) * 1024 * 1024,
            max_retries: 3,
            on_conflict: self.on_conflict,
        }
    }

    pub fn opts(&self) -> crate::client::TransferOpts {
        crate::client::TransferOpts {
            parallel_files: self.parallel_files.clamp(1, 8) as usize,
            threads_per_file: self.threads_per_file.clamp(1, 8) as usize,
            segment_min: self.segment_min_mb.max(1) * 1024 * 1024,
        }
    }
}

impl Default for Defaults {
    fn default() -> Self {
        Defaults {
            ui_zoom_percent: 100,
            on_conflict: ConflictAction::Ask,
            exclude: "*.tmp\n*.part\nThumbs.db\ndesktop.ini\n.DS_Store".into(),
            parallel_files: 2,
            threads_per_file: 4,
            segment_min_mb: 32,
            video: VideoSettings::default(),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncDirection {
    LocalToRemote,
    RemoteToLocal,
    Bidirectional,
}

impl SyncDirection {
    pub const ALL: [SyncDirection; 3] = [
        SyncDirection::LocalToRemote,
        SyncDirection::RemoteToLocal,
        SyncDirection::Bidirectional,
    ];
    pub fn label(&self) -> &'static str {
        match self {
            SyncDirection::LocalToRemote => "Máy → Server",
            SyncDirection::RemoteToLocal => "Server → Máy",
            SyncDirection::Bidirectional => "Hai chiều (bản mới hơn thắng)",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Schedule {
    EveryMinutes(u32),
    DailyAt { hour: u8, minute: u8 },
}

impl Schedule {
    pub fn label(&self) -> String {
        match self {
            Schedule::EveryMinutes(n) => format!("Mỗi {n} phút"),
            Schedule::DailyAt { hour, minute } => format!("Hằng ngày lúc {hour:02}:{minute:02}"),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SyncJob {
    pub id: String,
    pub name: String,
    /// Tên Site trong danh sách
    pub site: String,
    pub local_dir: String,
    pub remote_dir: String,
    pub direction: SyncDirection,
    /// Xóa file thừa ở đích (chỉ áp dụng cho chế độ một chiều)
    pub delete_extraneous: bool,
    pub schedule: Schedule,
    pub enabled: bool,
    /// Mẫu loại trừ riêng của tác vụ (cộng thêm vào mẫu chung)
    #[serde(default)]
    pub exclude: String,
    pub last_run: Option<String>,
    pub last_result: Option<String>,
}

impl SyncJob {
    pub fn new(name: &str, site: &str) -> Self {
        SyncJob {
            id: format!("job-{}", chrono::Utc::now().timestamp_millis()),
            name: name.to_string(),
            site: site.to_string(),
            local_dir: String::new(),
            remote_dir: "/".into(),
            direction: SyncDirection::LocalToRemote,
            delete_extraneous: false,
            schedule: Schedule::EveryMinutes(60),
            enabled: true,
            exclude: String::new(),
            last_run: None,
            last_result: None,
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct AppConfig {
    #[serde(default)]
    pub sites: Vec<Site>,
    #[serde(default)]
    pub jobs: Vec<SyncJob>,
    #[serde(default)]
    pub defaults: Defaults,
}

impl AppConfig {
    fn path() -> PathBuf {
        config_dir().join("config.json")
    }

    pub fn load() -> Result<Self> {
        let p = Self::path();
        if !p.exists() {
            return Ok(Self::default());
        }
        let s = std::fs::read_to_string(&p).with_context(|| format!("Không đọc được {}", p.display()))?;
        Ok(serde_json::from_str(&s).context("config.json không hợp lệ")?)
    }

    pub fn save(&self) -> Result<()> {
        let dir = config_dir();
        std::fs::create_dir_all(&dir)?;
        let p = Self::path();
        let tmp = p.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(self)?)?;
        std::fs::rename(&tmp, &p)?;
        Ok(())
    }

    /// Bộ lọc hiệu lực của một tác vụ = mẫu chung + mẫu riêng.
    pub fn exclude_for(&self, job: &SyncJob) -> crate::filter::Filter {
        crate::filter::Filter::from_text(&format!("{}\n{}", self.defaults.exclude, job.exclude))
    }

    pub fn site(&self, name: &str) -> Option<&Site> {
        self.sites.iter().find(|s| s.name == name)
    }
}
