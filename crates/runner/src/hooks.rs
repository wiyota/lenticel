//! The files that connect an unmodified program to its runner.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{create_dir_all, write};
use std::io;
use std::path::{Path, PathBuf};

macro_rules! files {
    ($($name:literal),* $(,)?) => {
        &[$(($name, include_str!(concat!("../../../hooks/", $name)))),*]
    };
}

/// Name below `hooks` and content of each file that a program loads.
const FILES: &[(&str, &str)] = files![
    "node/calls.cjs",
    "node/chance.cjs",
    "node/clients.cjs",
    "node/control.cjs",
    "node/hooks.cjs",
    "node/origin.cjs",
    "node/polls.cjs",
    "node/preload.cjs",
    "node/redirect.cjs",
    "node/serves.cjs",
    "node/turns.cjs",
    "python/lenticel_preload/__init__.py",
    "python/lenticel_preload/chance.py",
    "python/lenticel_preload/control.py",
    "python/lenticel_preload/imports.py",
    "python/lenticel_preload/origin.py",
    "python/lenticel_preload/redirect.py",
    "python/lenticel_preload/turns.py",
    "python/sitecustomize.py",
];

/// The hooks for Node.js, Bun and Python, as files on this machine.
///
/// They come with this crate, so they always match the runner.
#[derive(Debug, Clone)]
pub struct Hooks {
    /// Absolute, because the program may start elsewhere.
    dir: PathBuf,
}

impl Hooks {
    /// Writes the hooks into `dir`, over those of an earlier version.
    ///
    /// # Errors
    ///
    /// If a file cannot be written.
    pub fn unpack(dir: &Path) -> io::Result<Self> {
        for (name, content) in FILES {
            let path = dir.join(name);
            if let Some(parent) = path.parent() {
                create_dir_all(parent)?;
            }
            write(path, content)?;
        }
        Ok(Self {
            dir: dir.canonicalize()?,
        })
    }

    /// `NODE_OPTIONS` that load the hook before what `others` name.
    pub(crate) fn node_options(&self, others: Option<&OsStr>) -> OsString {
        self.options("--require \"", others)
    }

    /// `BUN_OPTIONS` that load the hook before what `others` name.
    ///
    /// Bun wants the quotes around the whole option, and takes the path for its own argument if a
    /// space is before it.
    pub(crate) fn bun_options(&self, others: Option<&OsStr>) -> OsString {
        self.options("\"--preload=", others)
    }

    fn options(&self, load: &str, others: Option<&OsStr>) -> OsString {
        let mut options = OsString::from(load);
        options.push(self.dir.join("node/preload.cjs"));
        options.push("\"");
        if let Some(others) = others {
            options.push(" ");
            options.push(others);
        }
        options
    }

    /// `PYTHONPATH` with the hook before `others`.
    pub(crate) fn python_path(&self, others: Option<&OsStr>) -> io::Result<OsString> {
        let hook = std::iter::once(self.dir.join("python"));
        env::join_paths(hook.chain(others.into_iter().flat_map(env::split_paths)))
            .map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ffi::OsStr;
    use std::fs::{read_dir, read_to_string};
    use std::path::Path;

    use super::{FILES, Hooks};

    fn sources(dir: &Path) -> Vec<String> {
        let entries = read_dir(dir).expect("directory");
        let paths = entries.map(|entry| entry.expect("entry").path());
        paths
            .filter(|path| {
                path.extension()
                    .is_some_and(|end| end == "cjs" || end == "py")
            })
            .map(|path| read_to_string(path).expect("text"))
            .collect()
    }

    #[test]
    fn every_file_of_the_hooks_is_packed() {
        let hooks = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../hooks");
        let there: BTreeSet<_> = ["node", "python", "python/lenticel_preload"]
            .iter()
            .flat_map(|dir| sources(&hooks.join(dir)))
            .collect();
        let packed: BTreeSet<_> = FILES.iter().map(|(_, text)| (*text).to_owned()).collect();
        assert!(there == packed, "a file is missing in FILES, or too much");
    }

    #[test]
    fn a_programs_own_settings_stay() {
        let dir = tempfile::tempdir().expect("directory");
        let hooks = Hooks::unpack(dir.path()).expect("unpacked");
        let at = dir.path().canonicalize().expect("path");
        let at = at.to_str().expect("text");
        assert_eq!(
            hooks.node_options(Some(OsStr::new("--no-warnings"))),
            OsStr::new(&format!(
                "--require \"{at}/node/preload.cjs\" --no-warnings"
            ))
        );
        assert_eq!(
            hooks.bun_options(Some(OsStr::new("--smol"))),
            OsStr::new(&format!("\"--preload={at}/node/preload.cjs\" --smol"))
        );
        let path = hooks.python_path(Some(OsStr::new("/a:/b")));
        assert_eq!(
            path.expect("path"),
            OsStr::new(&format!("{at}/python:/a:/b"))
        );
    }
}
