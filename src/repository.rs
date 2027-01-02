//! Which repository a folder belongs to, so the phone can put the work of its
//! clones and worktrees together. Git's files are only read: starting `git`
//! for every folder of the list would be slow.
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

const KEEP: Duration = Duration::from_secs(60);
type Found = HashMap<PathBuf, (Instant, Place)>;
static FOUND: LazyLock<Mutex<Found>> = LazyLock::new(Mutex::default);

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Place {
    /// `owner/name` on GitHub, `host/path` elsewhere. Empty without a repository
    /// that has a remote, and `None` when it cannot be told, as the folder is gone.
    pub name: Option<String>,
    /// A working copy beside the repository's own, which agents name at random.
    pub worktree: bool,
}

pub(crate) fn of(folder: &Path) -> Place {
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

fn look(folder: &Path, home: Option<&Path>) -> Place {
    let (made, origin) = made_by_an_agent(folder);
    // Agents remove their worktrees. Claude Code keeps them inside the repository.
    let start = match origin {
        Some(origin) if !folder.is_dir() => origin,
        _ => folder,
    };
    if !start.is_dir() {
        return Place {
            name: None,
            worktree: made,
        };
    }
    let git = git_of(start, home);
    // Codex can leave the files of a worktree without what ties them to Git.
    if git.is_none() && made {
        return Place {
            name: None,
            worktree: true,
        };
    }
    let shared = git.as_deref().and_then(directory);
    let remote = shared
        .as_ref()
        .and_then(|(git, _)| settings(&git.join("config"), home, &mut 10))
        .and_then(|config| remote(&config))
        .and_then(|url| name(&url));
    Place {
        name: Some(remote.unwrap_or_default()),
        worktree: made || shared.is_some_and(|(_, worktree)| worktree),
    }
}

/// What ties the folder to Git.
fn git_of(folder: &Path, home: Option<&Path>) -> Option<PathBuf> {
    folder
        .ancestors()
        // Settings kept in a repository of the home folder say nothing about the projects in it.
        .take_while(|parent| *parent == folder || Some(*parent) != home)
        .map(|parent| parent.join(".git"))
        .find(|git| git.exists())
}

/// Whether a new worktree can be made from this folder.
pub(crate) fn has_git(folder: &Path) -> bool {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    git_of(folder, home.as_deref()).is_some()
}

/// Whether the path is one that Claude Code or Codex gives to a worktree, and
/// the repository it was made from where the path says so.
fn made_by_an_agent(folder: &Path) -> (bool, Option<&Path>) {
    for parent in folder.ancestors().skip(1) {
        if parent.ends_with(".claude/worktrees") {
            return (true, parent.parent().and_then(Path::parent));
        }
        if parent.ends_with(".codex/worktrees") {
            return (true, None);
        }
    }
    (false, None)
}

/// The shared Git directory, and whether `.git` is that of a worktree, where it is a file.
fn directory(git: &Path) -> Option<(PathBuf, bool)> {
    if git.is_dir() {
        return Some((git.to_owned(), false));
    }
    let pointer = text(git)?;
    let own = git
        .parent()?
        .join(pointer.trim().strip_prefix("gitdir:")?.trim());
    Some(match text(&own.join("commondir")) {
        Some(common) => (own.join(common.trim()), true),
        // A submodule.
        None => (own, false),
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
        let place = |folder: &str| look(&home.join(folder), Some(home));
        let look = |folder: &Path| look(folder, Some(home)).name;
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

        let worktree = |name: Option<&str>| Place {
            name: name.map(str::to_owned),
            worktree: true,
        };
        assert!(!place("app").worktree);
        assert_eq!(place("fix-1"), worktree(Some("acme/app")));
        // Gone, or without what ties it to Git.
        std::fs::create_dir_all(home.join("app/.claude/worktrees/left")).unwrap();
        std::fs::create_dir_all(home.join(".codex/worktrees/1a2b/app")).unwrap();
        for folder in [
            "app/.claude/worktrees/calm-1a2b3c",
            "app/.claude/worktrees/left/src",
        ] {
            assert_eq!(place(folder), worktree(Some("acme/app")), "{folder}");
        }
        for folder in [
            ".codex/worktrees/1a2b/app",
            ".codex/worktrees/3c4d/app",
            "gone/.claude/worktrees/calm-1a2b3c",
        ] {
            assert_eq!(place(folder), worktree(None), "{folder}");
        }
        // A submodule of a worktree is a repository of its own, also in its folders.
        let other = "[remote \"origin\"]\nurl = https://github.com/acme/lib\n";
        write(
            home.join("app/.git/worktrees/fix/modules/lib/config"),
            other,
        );
        write(
            home.join("app/.claude/worktrees/left/lib/.git"),
            "gitdir: ../../../../.git/worktrees/fix/modules/lib\n",
        );
        std::fs::create_dir_all(home.join("app/.claude/worktrees/left/lib/src")).unwrap();
        assert_eq!(
            place("app/.claude/worktrees/left/lib/src"),
            worktree(Some("acme/lib"))
        );
        // A submodule is no worktree.
        write(home.join("app/.git/modules/lib/config"), config);
        write(home.join("app/lib/.git"), "gitdir: ../.git/modules/lib\n");
        assert_eq!(
            place("app/lib"),
            Place {
                name: Some("acme/app".into()),
                worktree: false
            }
        );
    }
}
