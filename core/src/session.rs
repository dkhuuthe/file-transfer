use crate::hostkeys::{self, HostKeyStatus};
use anyhow::{anyhow, bail, Context, Result};
use ssh2::{HashType, Session, Sftp};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone)]
pub enum Auth {
    Password(String),
    Key { path: PathBuf, passphrase: Option<String> },
}

#[derive(Clone)]
pub struct ConnectParams {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub auth: Auth,
}

#[derive(thiserror::Error, Debug)]
pub enum ConnectError {
    #[error("Host key chưa được tin cậy ({0})")]
    UnknownHostKey(String),
    #[error("CẢNH BÁO: host key của server đã thay đổi (có thể bị tấn công man-in-the-middle). Đã lưu: {expected}, hiện tại: {got}")]
    HostKeyChanged { expected: String, got: String },
}

pub struct Connection {
    pub sess: Session,
    pub sftp: Sftp,
}

struct Kbd(String);
impl ssh2::KeyboardInteractivePrompt for Kbd {
    fn prompt<'a>(&mut self, _u: &str, _i: &str, prompts: &[ssh2::Prompt<'a>]) -> Vec<String> {
        prompts.iter().map(|_| self.0.clone()).collect()
    }
}

/// Kết nối + kiểm tra host key + xác thực. Lỗi host key trả về `ConnectError` (downcast được).
pub fn connect(p: &ConnectParams) -> Result<Connection> {
    let addrs: Vec<SocketAddr> = (p.host.as_str(), p.port)
        .to_socket_addrs()
        .with_context(|| format!("Không phân giải được tên miền {}", p.host))?
        .collect();
    let mut last_err: Option<std::io::Error> = None;
    let mut tcp = None;
    for a in addrs {
        match TcpStream::connect_timeout(&a, Duration::from_secs(15)) {
            Ok(s) => {
                tcp = Some(s);
                break;
            }
            Err(e) => last_err = Some(e),
        }
    }
    let tcp = match tcp {
        Some(t) => t,
        None => {
            let msg = format!("Không kết nối được tới {}:{}", p.host, p.port);
            return Err(match last_err {
                Some(e) => anyhow::Error::new(e).context(msg),
                None => anyhow!(msg),
            });
        }
    };
    tcp.set_nodelay(true).ok();

    let mut sess = Session::new().context("Không tạo được phiên SSH")?;
    sess.set_tcp_stream(tcp);
    sess.set_timeout(30_000);
    sess.handshake().context("Handshake SSH thất bại")?;

    let hash = sess
        .host_key_hash(HashType::Sha256)
        .ok_or_else(|| anyhow!("Server không cung cấp host key"))?;
    let fp = hostkeys::fingerprint(hash);
    match hostkeys::check(&p.host, p.port, &fp) {
        HostKeyStatus::Trusted => {}
        HostKeyStatus::Unknown => return Err(ConnectError::UnknownHostKey(fp).into()),
        HostKeyStatus::Changed { expected } => {
            return Err(ConnectError::HostKeyChanged { expected, got: fp }.into())
        }
    }

    match &p.auth {
        Auth::Password(pw) => {
            if sess.userauth_password(&p.user, pw).is_err() || !sess.authenticated() {
                // Một số server chỉ cho keyboard-interactive
                sess.userauth_keyboard_interactive(&p.user, &mut Kbd(pw.clone()))
                    .context("Xác thực bằng mật khẩu thất bại")?;
            }
        }
        Auth::Key { path, passphrase } => {
            sess.userauth_pubkey_file(&p.user, None, path, passphrase.as_deref())
                .context("Xác thực bằng private key thất bại")?;
        }
    }
    if !sess.authenticated() {
        bail!("Xác thực thất bại");
    }
    let sftp = sess.sftp().context("Server không bật SFTP subsystem")?;
    Ok(Connection { sess, sftp })
}

/// Lấy fingerprint của server mà không cần đăng nhập (dùng cho lệnh `trust`).
pub fn probe_fingerprint(host: &str, port: u16) -> Result<String> {
    let addr = (host, port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("Không phân giải được {host}"))?;
    let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(15))?;
    let mut sess = Session::new()?;
    sess.set_tcp_stream(tcp);
    sess.set_timeout(30_000);
    sess.handshake()?;
    let h = sess
        .host_key_hash(HashType::Sha256)
        .ok_or_else(|| anyhow!("Server không cung cấp host key"))?;
    Ok(hostkeys::fingerprint(h))
}
