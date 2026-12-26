# Syncing this fork with upstream

`sep2663-on-main` is upstream `main` plus our changes. gisual-mcp pins a commit of it.

Make changes here, on GitLab. A push mirror copies `sep2663-on-main` to github.com/jmealo/mcp-go, where builds download it. Do not push to that branch on GitHub: the mirror stops updating a branch that differs.

A sync MR shows every upstream change, which is too much to review. So each sync gets two MRs:

| MR | Shows | Merge it? |
|---|---|---|
| Review MR | Only our conflict resolutions and fixes | Never. Close it after the sync MR merges |
| Sync MR | Everything | Yes, after the review MR is approved |

```bash
git remote add upstream https://github.com/mark3labs/mcp-go.git   # once
scripts/gisual-sync-review.sh <sync-merge-commit> <name>          # pushes the two review branches
```

1. Run `git fetch upstream`, branch from `sep2663-on-main`, run `git merge upstream/main`, resolve, test and commit.
2. Push the branch and open the sync MR into `sep2663-on-main`.
3. Run the script and open the review MR it describes. Request the bot review there.
4. If the review leads to a fix, commit it on the sync branch, then run the script again with the same name and the fix commit as a third argument.
5. Merge the sync MR with a merge commit, not a squash. A squash loses the link to upstream and repeats every conflict next time.
