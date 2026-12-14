//! sftp-core: thư viện lõi tự phát triển cho SFTP client.
//! Gồm: kết nối + xác thực host key, truyền file có resume, đồng bộ thư mục, lịch tự động.

pub mod client;
pub mod config;
pub mod filter;
pub mod hostkeys;
pub mod http;
pub mod job;
pub mod scheduler;
pub mod secrets;
pub mod segmented;
pub mod session;
pub mod sync;
pub mod transfer;
pub mod video;

pub use client::{Client, RemoteEntry, TransferOpts};
pub use config::{AppConfig, AuthMethod, ConflictAction, Defaults, Schedule, Site, SyncDirection, SyncJob};
pub use filter::Filter;
pub use session::{Auth, ConnectError, ConnectParams};
pub use sync::{Action, SyncEvent, SyncReport};

pub mod localfs;
