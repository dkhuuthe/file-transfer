//! Danh sách loại trừ (glob đơn giản: `*`, `?`, không phân biệt hoa thường) và đặt tên tránh trùng.
//!
//! Mẫu không chứa `/` (vd `*.tmp`, `node_modules`) khớp với tên của BẤT KỲ thành phần nào trong đường dẫn
//! (loại cả thư mục lẫn nội dung bên trong). Mẫu có `/` (vd `build/cache`) khớp với đường dẫn tương đối.
//! Mỗi mẫu một dòng (hoặc phân cách bằng `;`); dòng bắt đầu bằng `#` là chú thích.

pub fn parse_patterns(text: &str) -> Vec<String> {
    text.split(|c| c == '\n' || c == ';')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
        .map(String::from)
        .collect()
}

fn glob(pat: &str, s: &str) -> bool {
    let p: Vec<char> = pat.to_lowercase().chars().collect();
    let t: Vec<char> = s.to_lowercase().chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut mark): (Option<usize>, usize) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(sp) = star {
            pi = sp + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[derive(Clone, Default, Debug)]
pub struct Filter {
    pats: Vec<String>,
}

impl Filter {
    pub fn from_text(text: &str) -> Self {
        Filter { pats: parse_patterns(text) }
    }

    pub fn is_empty(&self) -> bool {
        self.pats.is_empty()
    }

    /// `rel` là đường dẫn tương đối dùng `/`.
    pub fn is_excluded(&self, rel: &str) -> bool {
        let comps: Vec<&str> = rel.split('/').filter(|c| !c.is_empty()).collect();
        for p in &self.pats {
            let p = p.trim_end_matches('/').trim_start_matches('/');
            if p.is_empty() {
                continue;
            }
            let full = p.contains('/');
            for i in 0..comps.len() {
                let hit = if full { glob(p, &comps[..=i].join("/")) } else { glob(p, comps[i]) };
                if hit {
                    return true;
                }
            }
        }
        false
    }
}

/// "a.txt" -> "a (1).txt", "a (2).txt", ... cho tới khi `exists` trả về false.
pub fn unique_name(name: &str, exists: &dyn Fn(&str) -> bool) -> String {
    let (stem, ext) = match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name, ""),
    };
    for n in 1..10_000 {
        let cand = format!("{stem} ({n}){ext}");
        if !exists(&cand) {
            return cand;
        }
    }
    format!("{stem} (copy){ext}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs() {
        let f = Filter::from_text("*.tmp\nnode_modules\n# ghi chú\nbuild/cache; Thumbs.db");
        assert!(f.is_excluded("a/b/x.TMP"));
        assert!(f.is_excluded("node_modules/pkg/index.js"));
        assert!(f.is_excluded("web/node_modules"));
        assert!(f.is_excluded("build/cache/obj.o"));
        assert!(!f.is_excluded("other/cache/obj.o"));
        assert!(f.is_excluded("x/thumbs.db"));
        assert!(!f.is_excluded("docs/readme.md"));
        assert!(!f.is_excluded("tmp.txt"));
    }

    #[test]
    fn unique() {
        let taken = ["a.txt", "a (1).txt"];
        assert_eq!(unique_name("a.txt", &|n| taken.contains(&n)), "a (2).txt");
        assert_eq!(unique_name("noext", &|n| n == "noext (1)"), "noext (2)");
        assert_eq!(unique_name(".bashrc", &|_| false), ".bashrc (1)");
    }
}
