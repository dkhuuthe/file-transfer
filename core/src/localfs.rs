//! Preserve Windows filenames ending in spaces or dots using verbatim paths.
use std::io;
use std::path::{Path, PathBuf};

pub fn exact_path(path: &Path) -> io::Result<PathBuf> {
    #[cfg(not(windows))]
    { Ok(path.to_path_buf()) }
    #[cfg(windows)]
    {
        use std::path::{Component, Prefix};
        use std::ffi::OsString;
        let absolute = if path.is_absolute() { path.to_path_buf() } else {
            if matches!(path.components().next(), Some(Component::Prefix(_) | Component::RootDir)) {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "Use a fully qualified local path"));
            }
            std::env::current_dir()?.join(path)
        };
        // Normalize dot components before adding the verbatim prefix, without trimming names.
        let mut components = absolute.components();
        let prefix = match components.next() {
            Some(Component::Prefix(p)) => p,
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "Missing Windows path prefix")),
        };
        let mut out = match prefix.kind() {
            Prefix::Disk(d) | Prefix::VerbatimDisk(d) => OsString::from(format!("\\\\?\\{}:\\", d as char)),
            Prefix::UNC(server, share) | Prefix::VerbatimUNC(server, share) => {
                let mut s = OsString::from("\\\\?\\UNC\\"); s.push(server); s.push("\\"); s.push(share); s.push("\\"); s
            }
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "Unsupported Windows path prefix")),
        };
        let mut names = Vec::new();
        for c in components {
            match c {
                Component::Normal(n) => names.push(n),
                Component::ParentDir => { names.pop(); },
                Component::RootDir | Component::CurDir => {},
                Component::Prefix(_) => unreachable!(),
            }
        }
        for (i,n) in names.iter().enumerate() { if i != 0 { out.push("\\"); } out.push(n); }
        Ok(PathBuf::from(out))
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    #[test]
    fn preserves_spaces_and_unc() {
        assert_eq!(exact_path(Path::new(r"C:\data\Female \Fixes ")).unwrap().as_os_str(), r"\\?\C:\data\Female \Fixes ");
        assert_eq!(exact_path(Path::new(r"\\server\share\Female \Fixes")).unwrap().as_os_str(), r"\\?\UNC\server\share\Female \Fixes");
    }
}
