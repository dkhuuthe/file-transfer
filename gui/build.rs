use std::{env, path::PathBuf, process::Command};
fn main() {
    println!("cargo:rerun-if-changed=assets/app.ico");
    for key in ["RC", "WINDRES", "WindowsSdkDir", "WindowsSDKVersion", "SFTP_SKIP_EXE_ICON"] {
        println!("cargo:rerun-if-env-changed={key}");
    }
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") { return; }
    if env::var("SFTP_SKIP_EXE_ICON").as_deref() == Ok("1") { return; }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let icon = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap()).join("assets/app.ico");
    let rc = out.join("app.rc");
    std::fs::write(&rc, format!("1 ICON \"{}\"\n", icon.display().to_string().replace('\\', "/"))).unwrap();
    let msvc = env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc");
    let obj = out.join(if msvc { "app.res" } else { "app.o" });
    let mut candidates = Vec::<PathBuf>::new();
    if msvc {
        if let Some(p) = env::var_os("RC") { candidates.push(p.into()); }
        candidates.push("rc.exe".into());
        let arch = if cfg!(target_arch = "aarch64") { "arm64" } else if cfg!(target_arch = "x86") { "x86" } else { "x64" };
        let mut roots = Vec::new();
        if let Some(p) = env::var_os("WindowsSdkDir") { roots.push(PathBuf::from(p).join("bin")); }
        if let Some(p) = env::var_os("ProgramFiles(x86)") { roots.push(PathBuf::from(p).join("Windows Kits/10/bin")); }
        for root in roots {
            if let Ok(entries) = std::fs::read_dir(root) {
                let mut dirs: Vec<_> = entries.flatten().map(|e| e.path()).collect();
                dirs.sort();
                for dir in dirs.into_iter().rev() {
                    let p = dir.join(arch).join("rc.exe");
                    if p.is_file() { candidates.push(p); }
                }
            }
        }
    } else {
        if let Some(p) = env::var_os("WINDRES") { candidates.push(p.into()); }
        if let Ok(target) = env::var("TARGET") {
            let prefix = target.replace("-pc-windows-gnu", "-w64-mingw32");
            candidates.push(format!("{prefix}-windres").into());
        }
        candidates.push("windres.exe".into());
        candidates.push("windres".into());
    }
    for compiler in candidates {
        let _ = std::fs::remove_file(&obj);
        let mut cmd = Command::new(&compiler);
        if msvc { cmd.arg("/nologo").arg("/fo").arg(&obj).arg(&rc); }
        else { cmd.arg(&rc).arg("-O").arg("coff").arg("-o").arg(&obj); }
        if cmd.status().map(|s| s.success()).unwrap_or(false) && obj.is_file() {
            println!("cargo:rustc-link-arg-bin=sftp-gui={}", obj.display());
            return;
        }
    }
    println!("cargo:warning=EXE icon skipped: resource compiler unavailable or failed. Window icon remains enabled.");
}
