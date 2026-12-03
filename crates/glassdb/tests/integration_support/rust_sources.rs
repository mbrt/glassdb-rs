use std::path::{Path, PathBuf};

/// A Rust source file loaded from the workspace.
pub struct RustSource {
    /// The path relative to the workspace root.
    pub path: PathBuf,
    /// The source text.
    pub text: String,
    /// Whether a `#[cfg(test)] mod <name>;` declaration loads this file.
    test_module: bool,
}

impl RustSource {
    /// Reports whether the whole file is test code: it is in a `tests`
    /// directory, or a `#[cfg(test)] mod <name>;` declaration loads it.
    pub fn is_test_code(&self) -> bool {
        self.test_module
            || self
                .path
                .components()
                .any(|component| component.as_os_str() == "tests")
    }

    /// Returns the 1-based number and the text of each line before the inline
    /// `#[cfg(test)] mod tests` block. It leaves out `#[cfg(test)]`, the
    /// attributes after it, and the declarations of test modules in other
    /// files.
    pub fn production_lines(&self) -> Vec<(usize, &str)> {
        let mut lines = Vec::new();
        let mut test_attribute = false;
        for (idx, line) in self.text.lines().enumerate() {
            let trimmed = line.trim_start();
            if trimmed == "#[cfg(test)]" {
                test_attribute = true;
                continue;
            }
            if test_attribute && trimmed.starts_with("#[") {
                continue;
            }
            if test_attribute && test_module_declaration(trimmed).is_some() {
                test_attribute = false;
                continue;
            }
            if test_attribute && trimmed.starts_with("mod tests") {
                break;
            }
            test_attribute = false;
            lines.push((idx + 1, line));
        }
        lines
    }

    /// Returns the paths that the `#[cfg(test)] mod <name>;` declarations of
    /// this file load.
    fn test_module_paths(&self) -> Vec<PathBuf> {
        let dir = self.path.parent().unwrap_or(Path::new(""));
        let own_dir = match self.path.file_name().and_then(|name| name.to_str()) {
            Some("lib.rs" | "main.rs" | "mod.rs") => dir.to_path_buf(),
            _ => dir.join(self.path.file_stem().expect("source file has a name")),
        };
        let mut test_attribute = false;
        let mut paths = Vec::new();
        for line in self.text.lines() {
            let trimmed = line.trim_start();
            if trimmed == "#[cfg(test)]" {
                test_attribute = true;
                continue;
            }
            if test_attribute && trimmed.starts_with("#[") {
                continue;
            }
            if test_attribute && let Some(name) = test_module_declaration(trimmed) {
                paths.push(own_dir.join(format!("{name}.rs")));
                paths.push(own_dir.join(name).join("mod.rs"));
            }
            test_attribute = false;
        }
        paths
    }
}

/// Returns the module name of an out-of-line module declaration such as
/// `mod tests;`.
fn test_module_declaration(line: &str) -> Option<&str> {
    line.strip_prefix("mod ")?.strip_suffix(';')
}

/// Loads the Rust source files below the supplied workspace paths.
pub fn collect(workspace: &Path, roots: &[PathBuf]) -> Vec<RustSource> {
    let mut paths = Vec::new();
    for root in roots {
        collect_paths(root, &mut paths);
    }
    paths.sort_unstable();
    paths.dedup();

    let mut sources: Vec<_> = paths
        .into_iter()
        .map(|path| {
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("read source file {}: {error}", path.display()));
            let relative = path
                .strip_prefix(workspace)
                .unwrap_or_else(|_| {
                    panic!(
                        "source file {} is outside workspace {}",
                        path.display(),
                        workspace.display()
                    )
                })
                .to_path_buf();
            RustSource {
                path: relative,
                text,
                test_module: false,
            }
        })
        .collect();
    let test_modules: Vec<_> = sources
        .iter()
        .flat_map(RustSource::test_module_paths)
        .collect();
    for source in &mut sources {
        source.test_module = test_modules.contains(&source.path);
    }
    sources
}

fn collect_paths(path: &Path, paths: &mut Vec<PathBuf>) {
    if path.is_dir() {
        if path
            .file_name()
            .is_some_and(|name| name == ".git" || name == "target")
        {
            return;
        }
        for entry in std::fs::read_dir(path)
            .unwrap_or_else(|error| panic!("read source directory {}: {error}", path.display()))
        {
            collect_paths(&entry.expect("read source entry").path(), paths);
        }
    } else if path.extension().is_some_and(|extension| extension == "rs") {
        paths.push(path.to_path_buf());
    }
}
