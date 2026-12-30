# Rebasing from Upstream

Use `hack/rebase-sidero.sh` to move the fork patch series onto a new upstream `siderolabs/image-factory` tag or commit.

## Prerequisites

1. Make sure that the working tree is clean.
2. Check out the fork branch that contains the patch series (for example, `main`).
3. Verify that the `upstream` git remote exists:

   ```sh
   git remote -v
   ```

4. If the `upstream` remote does not exist, add it:

   ```sh
   git remote add upstream https://github.com/siderolabs/image-factory.git
   ```

## Rebase onto an Upstream Tag

1. Run the script with the target tag (the tag must start with `v`):

   ```sh
   hack/rebase-sidero.sh v1.8.0
   ```

2. The script fetches the tag from `upstream`.
3. The script creates a new branch `versions/<version>` (for example, `versions/1.8.0`) from the current branch.
4. The script rebases all commits since the merge base onto the target tag.

## Rebase onto an Upstream Commit

1. Run the script with `--commit` and the target commit hash:

   ```sh
   hack/rebase-sidero.sh --commit <hash>
   ```

2. The script fetches `upstream main`.
3. The script creates a new branch `versions/<version>` using `git describe --tags --always` on the commit.
4. The script rebases all commits since the merge base onto the target commit.

## Resolve Conflicts

The script automatically keeps file deletions made by fork commits (for example, removed upstream build files).

If another conflict stops the rebase:

1. Open each conflicting file and resolve the conflict.
2. Stage the resolved files:

   ```sh
   git add <file>
   ```

3. Continue the rebase:

   ```sh
   hack/rebase-sidero.sh --continue
   ```

Do not run `git commit`.
The script sets `GIT_EDITOR=true` and continues the rebase automatically.

## Abort the Rebase

To cancel an active rebase and remove the new `versions/<version>` branch, run:

```sh
hack/rebase-sidero.sh --abort
```

The script aborts the git rebase, returns to the previous branch, and deletes the `versions/<version>` branch.

## Publish the Rebased Branch

Rebasing creates new commit hashes for the fork patches.
If you open a merge pull request from `versions/<version>` into `main`, git will report merge conflicts because `main` still contains the old commits.

To publish the rebased code without merge conflicts, use one of these options:

- Keep `versions/<version>` as the release branch and push it to `origin`:

  ```sh
  git push -u origin versions/<version>
  ```

- Force-push the rebased branch to `main` (only if `main` allows force-pushes):

  ```sh
  git push --force-with-lease origin versions/<version>:main
  ```
