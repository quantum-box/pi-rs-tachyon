//! A new worktree for a new session, so that its work stays apart from what
//! the owner has open in the folder that the phone chose.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

/// An unreachable remote must not keep the person waiting.
const FETCH: Duration = Duration::from_secs(20);
/// A large repository takes a while to write out.
const CHECKOUT: Duration = Duration::from_secs(90);
const QUICK: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub(crate) struct Worktree {
    /// Where the session works: the same place in the repository that was chosen.
    pub folder: PathBuf,
    /// The remote did not answer, so it starts from what was fetched before.
    pub stale: bool,
    /// The repository's own working copy.
    main: PathBuf,
    root: PathBuf,
    branch: String,
    commit: String,
}

/// Starts from the newest commit of the remote's default branch: what is
/// checked out here can be old, and is often in the middle of something.
pub(crate) async fn add(folder: &Path) -> Result<Worktree, String> {
    let top = PathBuf::from(line(folder, &["rev-parse", "--show-toplevel"]).await?);
    let inner = line(folder, &["rev-parse", "--show-prefix"]).await?;
    let shared = line(
        folder,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .await?;
    // A worktree made from another one belongs beside it. A submodule has no such place.
    let main = match Path::new(&shared) {
        shared if shared.ends_with(".git") => shared.parent().unwrap_or(&top).to_owned(),
        _ => top,
    };
    let (commit, stale) = newest(folder).await?;

    let name = format!("task-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    // Where Claude Code puts its own, so that both are recognized by their
    // path, and its answer about trust for the repository covers them.
    let all = main.join(".claude/worktrees");
    let root = all.join(&name);
    std::fs::create_dir_all(&all).map_err(|error| format!("{}: {error}", all.display()))?;
    let path = root
        .to_str()
        .ok_or("the path of this folder is not supported")?;
    if run(&main, &["check-ignore", "-q", path], QUICK)
        .await
        .is_err()
    {
        // Otherwise the repository would show the worktrees as new files.
        let ignore = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(all.join(".gitignore"));
        if let Ok(mut file) = ignore {
            let _ = std::io::Write::write_all(&mut file, b"*\n");
        }
    }
    let mut made = Worktree {
        folder: root.clone(),
        stale,
        main,
        root: root.clone(),
        branch: name,
        commit,
    };
    let arguments = [
        "worktree",
        "add",
        "--quiet",
        "--no-track",
        "-b",
        &made.branch,
        path,
        &made.commit,
    ];
    if let Err(reason) = run(&made.main, &arguments, CHECKOUT).await {
        // Only what this call wrote can be there. It may be half done and locked.
        let _ = run(
            &made.main,
            &["worktree", "remove", "--force", "--force", path],
            QUICK,
        )
        .await;
        made.remove_branch().await;
        return Err(reason);
    }
    let inside = root.join(inner);
    if inside.is_dir() {
        made.folder = inside;
    }
    Ok(made)
}

impl Worktree {
    /// Takes it back when no session started in it. Git keeps one with changes.
    pub(crate) async fn remove(self) {
        let Some(path) = self.root.to_str() else {
            return;
        };
        if run(&self.main, &["worktree", "remove", path], CHECKOUT)
            .await
            .is_ok()
        {
            self.remove_branch().await;
        }
    }

    /// Unless it has moved on.
    async fn remove_branch(&self) {
        let name = format!("refs/heads/{}", self.branch);
        let _ = run(
            &self.main,
            &["update-ref", "-d", &name, &self.commit],
            QUICK,
        )
        .await;
    }
}

/// The commit to start from, and whether the remote could not be asked.
async fn newest(folder: &Path) -> Result<(String, bool), String> {
    let commit = async |name: &str| {
        let name = format!("{name}^{{commit}}");
        line(folder, &["rev-parse", "--verify", "--quiet", &name]).await
    };
    let remotes = run(folder, &["remote"], QUICK).await?;
    let remote = remotes
        .lines()
        .find(|name| *name == "origin")
        .or(remotes.lines().next());
    if let Some(remote) = remote {
        let prefix = format!("refs/remotes/{remote}/");
        let head = format!("{prefix}HEAD");
        let mut branches = vec!["main".to_owned(), "master".to_owned()];
        if let Ok(name) = line(folder, &["symbolic-ref", "--quiet", &head]).await
            && let Some(name) = name.strip_prefix(&prefix)
        {
            branches.insert(0, name.to_owned());
        }
        for branch in branches {
            let kept = format!("{prefix}{branch}");
            if commit(&kept).await.is_err() {
                continue;
            }
            let fetched = run(
                folder,
                &[
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--no-write-fetch-head",
                    "--no-auto-maintenance",
                    remote,
                    &format!("+refs/heads/{branch}:{kept}"),
                ],
                FETCH,
            )
            .await;
            return Ok((commit(&kept).await?, fetched.is_err()));
        }
    }
    commit("HEAD")
        .await
        .map(|commit| (commit, false))
        .map_err(|_| "this repository has no commit yet".into())
}

async fn line(folder: &Path, arguments: &[&str]) -> Result<String, String> {
    let text = run(folder, arguments, QUICK).await?;
    Ok(text.strip_suffix('\n').unwrap_or(&text).to_owned())
}

/// Runs Git without the repository's hooks. What it reaches the remote with and
/// its filters, such as those of LFS, are the owner's own settings.
async fn run(folder: &Path, arguments: &[&str], limit: Duration) -> Result<String, String> {
    let mut command = tokio::process::Command::new("git");
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(arguments)
        .current_dir(folder)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(limit, command.output())
        .await
        .map_err(|_| "git did not answer in time".to_owned())?
        .map_err(|_| "git is not available".to_owned())?;
    if !output.status.success() {
        let reason = String::from_utf8_lossy(&output.stderr);
        let reason = reason.trim();
        return Err(match reason.is_empty() {
            true => "git refused this".into(),
            false => reason.chars().take(500).collect(),
        });
    }
    String::from_utf8(output.stdout).map_err(|_| "this path is not supported".into())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn git(folder: &Path, arguments: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(arguments)
            .current_dir(folder)
            .output()
            .unwrap();
        assert!(output.status.success(), "{arguments:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn commit(folder: &Path, text: &str) {
        std::fs::create_dir_all(folder.join("src")).unwrap();
        std::fs::write(folder.join("src/a.txt"), text).unwrap();
        git(folder, &["add", "."]);
        git(folder, &["commit", "-qm", text]);
    }

    /// A repository whose remote has gone on since it was cloned.
    pub(crate) fn clone(home: &Path) -> PathBuf {
        let (remote, app) = (home.join("remote"), home.join("app"));
        std::fs::create_dir_all(&remote).unwrap();
        git(&remote, &["init", "-q", "-b", "trunk"]);
        commit(&remote, "old");
        git(home, &["clone", "-q", "remote", "app"]);
        commit(&remote, "new");
        app
    }

    #[tokio::test]
    async fn a_worktree_starts_from_the_newest_commit_and_leaves_the_folder_alone() {
        let home = tempfile::tempdir().unwrap();
        let home = home.path().canonicalize().unwrap();
        let app = clone(&home);
        std::fs::write(app.join("src/a.txt"), "unsaved work").unwrap();
        let hook = app.join(".git/hooks/post-checkout");
        std::fs::write(&hook, "#!/bin/sh\ntouch \"$(dirname \"$0\")/ran\"\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let before = git(&app, &["status", "--porcelain"]);

        let made = add(&app.join("src")).await.unwrap();
        assert!(!made.stale);
        assert_eq!(made.folder, made.root.join("src"));
        assert!(made.root.starts_with(app.join(".claude/worktrees")));
        let read = |folder: &Path| std::fs::read_to_string(folder.join("a.txt")).unwrap();
        assert_eq!(read(&made.folder), "new");
        assert_eq!(read(&app.join("src")), "unsaved work");
        assert_eq!(git(&app, &["status", "--porcelain"]), before);
        assert_eq!(git(&app, &["branch", "--show-current"]), "trunk");
        assert_eq!(
            git(&made.folder, &["branch", "--show-current"]),
            made.branch
        );
        assert!(!app.join(".git/hooks/ran").exists());

        // One made from a worktree stands beside it, not in it.
        let other = add(&made.folder).await.unwrap();
        assert_eq!(other.root.parent(), made.root.parent());

        // Without changes it goes, and with changes it stays.
        std::fs::write(made.folder.join("b.txt"), "work").unwrap();
        let (gone, kept) = (other.root.clone(), made.root.clone());
        other.remove().await;
        made.remove().await;
        assert!(!gone.exists() && kept.join("src/b.txt").exists());
        assert_eq!(
            git(&app, &["branch", "--list", "task-*"]).lines().count(),
            1
        );
    }

    #[tokio::test]
    async fn a_remote_that_is_away_or_missing_does_not_stop_it() {
        let home = tempfile::tempdir().unwrap();
        let app = clone(home.path());
        std::fs::rename(home.path().join("remote"), home.path().join("away")).unwrap();
        let made = add(&app).await.unwrap();
        assert!(made.stale);
        let text = std::fs::read_to_string(made.folder.join("src/a.txt")).unwrap();
        assert_eq!(text, "old");

        let local = home.path().join("local");
        std::fs::create_dir(&local).unwrap();
        git(&local, &["init", "-q"]);
        let refused = add(&local).await.unwrap_err();
        assert_eq!(refused, "this repository has no commit yet");
        commit(&local, "here");
        assert!(!add(&local).await.unwrap().stale);
        assert!(add(home.path()).await.is_err());
    }
}
