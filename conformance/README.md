# Conformance cases

`cases.json` is shared by the Python SDK tests (`tests/test_conformance.py`), which
publish each case with `git add --all` and run `Gitea.verify`, and by the Go tests of
`workflow-results-check`, which check the unpublished directory. Both must report the
same `error` (the exact `Rejected` message) or the same record count.

Each case describes the files under one Issue's artifact directory (`results/<n>/`).
A file's content is a string, `{"base64": ...}`, or
`{"prefix": ..., "repeat": ..., "count": n, "suffix": ...}`. Optional fields:
`definition` (defaults to `default_definition`), `symlinks`, `executable`,
`nested_repositories`, `raw_names` (base64 file names) and `git_only` (the case
depends on Git rules such as `.gitignore`).
`requires_git_lfs` cases are skipped where Git LFS is not configured
(`git config filter.lfs.clean`).
