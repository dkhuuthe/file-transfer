//! Lưu mật khẩu an toàn. Trên Windows dùng Credential Manager;
//! nền tảng khác không hỗ trợ (dùng SSH key không passphrase cho tác vụ tự động).

#[cfg(windows)]
mod imp {
    use anyhow::Result;
    fn entry(site: &str) -> Result<keyring::Entry> {
        Ok(keyring::Entry::new("sftp-suite", site)?)
    }
    pub fn save(site: &str, secret: &str) -> Result<()> {
        entry(site)?.set_password(secret)?;
        Ok(())
    }
    pub fn load(site: &str) -> Option<String> {
        entry(site).ok()?.get_password().ok()
    }
    pub fn delete(site: &str) {
        if let Ok(e) = entry(site) {
            let _ = e.delete_credential();
        }
    }
}

#[cfg(not(windows))]
mod imp {
    use anyhow::{bail, Result};
    pub fn save(_site: &str, _secret: &str) -> Result<()> {
        bail!("Lưu mật khẩu chỉ hỗ trợ trên Windows")
    }
    pub fn load(_site: &str) -> Option<String> {
        None
    }
    pub fn delete(_site: &str) {}
}

pub use imp::{delete, load, save};
