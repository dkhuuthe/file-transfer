use crate::client::Client;
use crate::client::TransferOpts;
use crate::config::{Site, SyncJob};
use crate::filter::Filter;
use crate::secrets;
use crate::sync::{self, SyncEvent, SyncReport};
use anyhow::Result;
use std::path::Path;
use std::sync::atomic::AtomicBool;

/// Chạy một job đồng bộ (dùng bởi scheduler và nút "Chạy ngay").
/// Không tương tác: host key chưa tin cậy sẽ báo lỗi (hãy kết nối thủ công / `trust` trước).
pub fn run_job(
    job: &SyncJob,
    site: &Site,
    filter: &Filter,
    opts: &TransferOpts,
    cancel: &AtomicBool,
    on_event: &mut (dyn FnMut(SyncEvent) + Send),
) -> Result<SyncReport> {
    let secret = secrets::load(&site.name);
    let params = site.to_params(secret)?;
    let mut client = Client::new(params);
    let local = Path::new(&job.local_dir);
    let actions = sync::plan(&mut client, local, &job.remote_dir, job.direction, job.delete_extraneous, filter)?;
    Ok(sync::execute(&mut client, local, &job.remote_dir, &actions, opts, cancel, on_event))
}
