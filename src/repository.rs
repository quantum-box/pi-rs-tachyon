//! Which repository a folder belongs to, so the phone can put the work of its
//! clones and worktrees together. Git's files are only read: starting `git`
//! for every folder of the list would be slow.
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

const KEEP: Duration = Duration::from_secs(60);
type Found = HashMap<PathBuf, (Instant, Option<String>)>;
static FOUND: LazyLock<Mutex<Found>> = LazyLock::new(Mutex::default);

/// `owner/name` on GitHub, `host/path` elsewhere. Empty without a repository
/// that has a remote, and `None` when the folder is gone.
pub(crate) fn of(folder: &Path) -> Option<String> {
    let mut found = FOUND.lock().unwrap_or_else(PoisonError::into_inner);
    found.retain(|_, (at, _)| at.elapsed() < KEEP);
    found
        .entry(folder.to_owned())
        .or_insert_with(|| {
            let home = std::env::var_os("HOME").map(PathBuf::from);
            (Instant::now(), look(folder, home.as_deref()))
        })
        .1
        .clone()
}

fn look(folder: &Path, home: Option<&Path>) -> Option<String> {
    if !folder.is_dir() {
        return None;
    }
    let remote = folder
        .ancestors()
        // Settings kept in a repository of the home folder say nothing about the projects in it.
        .take_while(|parent| *parent == folder || Some(*parent) != home)
        .find(|parent| parent.join(".git").exists())
        .and_then(|root| {
            settings(
                &directory(&root.join(".git"))?.join("config"),
                home,
                &mut 10,
            )
        })
        .and_then(|config| remote(&config))
        .and_then(|url| name(&url));
    Some(remote.unwrap_or_default())
}

/// The shared Git directory, also of a worktree, where `.git` is a file.
fn directory(git: &Path) -> Option<PathBuf> {
    if git.is_dir() {
        return Some(git.to_owned());
    }
    let pointer = text(git)?;
    let own = git
        .parent()?
        .join(pointer.trim().strip_prefix("gitdir:")?.trim());
    Some(match text(&own.join("commondir")) {
        Some(common) => own.join(common.trim()),
        None => own,
    })
}

fn text(path: &Path) -> Option<String> {
    // Anything else, such as a pipe, could keep the reader waiting.
    if !path.metadata().ok()?.is_file() {
        return None;
    }
    let mut text = String::new();
    std::fs::File::open(path)
        .ok()?
        .take(256 * 1024)
        .read_to_string(&mut text)
        .ok()?;
    Some(text)
}

/// Git's settings with the files they include. At most `left` files are read,
/// which also ends files that include each other.
fn settings(path: &Path, home: Option<&Path>, left: &mut u8) -> Option<String> {
    *left = left.checked_sub(1)?;
    let mut all = String::new();
    let mut include = false;
    for line in text(path)?.lines() {
        let plain = uncommented(line);
        if plain.starts_with('[') {
            include = plain.eq_ignore_ascii_case("[include]");
        } else if include
            && let Some((key, file)) = plain.split_once('=')
            && key.trim().eq_ignore_ascii_case("path")
        {
            let file = file.trim().trim_matches('"');
            let file = match (file.strip_prefix("~/"), home) {
                (Some(rest), Some(home)) => home.join(rest),
                _ => path.parent()?.join(file),
            };
            all += &settings(&file, home, left).unwrap_or_default();
        }
        all += line;
        all.push('\n');
    }
    Some(all)
}

/// The address of `origin`, or else of the first remote.
fn remote(config: &str) -> Option<String> {
    let mut section = None;
    let mut first = None;
    for line in config.lines().map(uncommented) {
        if line.starts_with('[') {
            section = line
                .strip_prefix("[remote \"")
                .and_then(|rest| rest.strip_suffix("\"]"));
        } else if let Some(remote) = section
            && let Some((key, url)) = line.split_once('=')
            && key.trim().eq_ignore_ascii_case("url")
        {
            let url = url.trim().trim_matches('"').to_owned();
            if remote == "origin" {
                return Some(url);
            }
            first.get_or_insert(url);
        }
    }
    first
}

/// A line of Git's settings without the comment that may end it.
fn uncommented(line: &str) -> &str {
    let mut quoted = false;
    let end = line.find(|letter| {
        quoted ^= letter == '"';
        !quoted && matches!(letter, '#' | ';')
    });
    line[..end.unwrap_or(line.len())].trim()
}

/// Leaves out the user and password that an address can carry.
fn name(url: &str) -> Option<String> {
    let (host, path) = match url.split_once("://") {
        Some(("https" | "http" | "ssh" | "git", rest)) => rest.split_once('/')?,
        Some(_) => return None,
        // git@github.com:owner/name.git
        None => url.split_once(':')?,
    };
    let address = host.rsplit('@').next()?;
    let (host, port) = address.split_once(':').unwrap_or((address, ""));
    let path = path.trim_matches('/');
    let path = path.strip_suffix(".git").unwrap_or(path);
    let plain = |text: &str| {
        !text.is_empty()
            && text
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    };
    if !plain(host)
        || !port.bytes().all(|byte| byte.is_ascii_digit())
        || path.len() > 200
        || !path.split('/').all(plain)
    {
        return None;
    }
    let host = host.to_ascii_lowercase();
    // `github.com-work` is how SSH settings name a second account.
    if host == "github.com" || host.starts_with("github.com-") {
        return path.contains('/').then(|| path.to_owned());
    }
    Some(match port {
        "" | "22" | "80" | "443" | "9418" => format!("{host}/{path}"),
        // Another service on the same computer.
        port => format!("{host}:{port}/{path}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_names_the_repository_and_never_a_password() {
        for url in [
            "https://github.com/acme/app.git",
            "https://user:secret@github.com/acme/app",
            "git@github.com:acme/app.git",
            "git@github.com-work:acme/app.git",
            "ssh://git@github.com:22/acme/app/",
        ] {
            assert_eq!(name(url).as_deref(), Some("acme/app"), "{url}");
        }
        assert_eq!(
            name("https://gitlab.com/a/b/app.git").as_deref(),
            Some("gitlab.com/a/b/app")
        );
        assert_eq!(
            name("git@git.example.com:app.git").as_deref(),
            Some("git.example.com/app")
        );
        for (url, expected) in [
            (
                "ssh://git@git.example.com:22/a/app",
                "git.example.com/a/app",
            ),
            (
                "ssh://git@git.example.com:2222/a/app",
                "git.example.com:2222/a/app",
            ),
        ] {
            assert_eq!(name(url).as_deref(), Some(expected));
        }
        for url in [
            "",
            "/srv/git/app.git",
            "file:///srv/git/app",
            "https://github.com/app",
            "https://github.com/acme/a b",
            "https://github.com/acme/app?token=secret",
        ] {
            assert_eq!(name(url), None, "{url}");
        }
    }

    #[test]
    fn a_comment_is_not_part_of_the_address() {
        for config in [
            "[remote \"origin\"] # main\nurl = https://github.com/acme/app # primary",
            "[remote \"origin\"]\nurl = \"https://github.com/acme/app\" ; primary\n# url = x",
        ] {
            assert_eq!(
                remote(config).as_deref(),
                Some("https://github.com/acme/app")
            );
        }
        assert_eq!(uncommented("url = \"a#b\" # c"), "url = \"a#b\"");
    }

    #[test]
    fn clones_worktrees_and_folders_inside_share_a_repository() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path();
        let look = |folder: &Path| look(folder, Some(home));
        let write = |path: PathBuf, text: &str| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        let config = "[remote \"fork\"]\n\turl = git@github.com:me/app.git\n[remote \"origin\"]\n\tURL = https://github.com/acme/app.git\n[branch \"main\"]\n\tremote = origin\n";
        write(home.join("app/.git/config"), config);
        write(home.join("app/.git/worktrees/fix/commondir"), "../..\n");
        write(
            home.join("fix-1/.git"),
            &format!(
                "gitdir: {}\n",
                home.join("app/.git/worktrees/fix").display()
            ),
        );
        std::fs::create_dir_all(home.join("app/src")).unwrap();
        for folder in ["app", "app/src", "fix-1"] {
            assert_eq!(
                look(&home.join(folder)).as_deref(),
                Some("acme/app"),
                "{folder}"
            );
        }
        let include = "[include]\n\tpath = ~/shared\n\tpath = config\n[core]\n";
        write(home.join("shared"), config);
        write(home.join("included/.git/config"), include);
        assert_eq!(look(&home.join("included")).as_deref(), Some("acme/app"));
        write(home.join(".git/config"), config);
        write(home.join("local/.git/config"), "[core]\n\tbare = false\n");
        std::fs::create_dir_all(home.join("notes")).unwrap();
        for folder in ["local", "notes"] {
            assert_eq!(look(&home.join(folder)).as_deref(), Some(""), "{folder}");
        }
        assert_eq!(look(&home.join("gone")), None);
    }
}
