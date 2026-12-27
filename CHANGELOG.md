# Changelog

All notable changes are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project follows
[Semantic Versioning](https://semver.org/); while it is below 1.0 a minor version may change behaviour.

## [Unreleased]

## [0.5.9]

### Fixed
- `cfrg-serve` release upload: a read the provider answers with 502, 503 or 504 is asked again (after 2, 4, 8 and
  16 s) before the copy counts as failed. Writes are not repeated.
- `cfrg-serve` `/hooks/rebasered`: every failed run plans a pass, not only one of a `renovate/` pull request: the pass also starts again the jobs
  lost with their machine, and no other event follows their red run.
- `cidh-downsync handoff`: its ssh sends keepalives (30 s, 4 unanswered end it), so a dead connection no longer hangs.

## [0.5.8]

### Changed
- `cfrg-serve` `/hooks/rebasered`: a failed run (`action_run_failure`) of a `renovate/` pull request of the repository
  itself plans a pass as a green one does. The forge's hook has to send that event too.

### Added
- `cfrg-serve`: a `gate` command that exits 75 (work that only a wait holds) is run once more, without a repository, after the creation gap of the configuration it names, or after the time GitHub named. Put `gate` in `start_commands` so that a restart starts it anew.
- `cfrg-serve`: `github.gate_config` (the write gate's configuration): a release of a repository that has no GitHub copy and
  that the list does not name ends as `no_copy` instead of waiting for ever.

### Changed
- `cfrg-serve`: the gate and the downstream dispatch hooks have a worker each; a long copy no longer holds them.
- `cfrg-serve` release upload: after a provider answers with a rate limit and names a time (`Retry-After`, or the reset of
  its limit), it is not asked again before that time; an intent skipped for it runs then.
- `cfrg-serve`: a release somebody asks for goes before the intents resumed at a start.

### Fixed
- `cfrg-serve`: relay and wiki entries of `hook_journal` stay while nothing serves them; a wiki hint that found the line full
  is no longer taken for queued; a key without an exit code keeps one entry.

## [0.5.7]

### Added
- `cfrg-serve`: `hook_journal` (a file on a volume that outlives the pod): an accepted hook job, relay dispatch or wiki hint
  is written there before the 202 goes out and taken out when it has ended; what a restart left is queued again at start,
  the same keys merged. A hook command killed by a signal has not ended and keeps its entry.
- `cidh-downsync lock-refresh` (the spool) and `cidh-downsync lockrefresh OWNER/REPO TAG` (the `/hooks/lockrefresh`
  hook): on a published release, dispatch `lock-refresh.yml` in the dependents of the released crate — a port of the
  old `release-lock-refresh.sh` and its `lockrefresh.sh` wrapper over cidf's `http::Http`, with no compiled-in forge
  address, spool or catalog.
- `cidh-downsync enroll check|apply|prune` and `cidh-downsync enroll hook OWNER/REPO [AFTER]`: the enrollment of the one
  dispatch token (a port of the old Python `downsync-enroll` and its `/hooks/enroll` wrapper) over cidf's `http::Http`, with no
  compiled-in forge address, host list or commit identity; the manual secret file still goes through the `sops` binary.
- `cidh-events`: support the `storel` kind in `record` (`storel` or `storel <arg>`, writing key `storel`) and `follow`
  (`STORE_PREFIXES=lfs`), coalescing independently from `store`.
- `cfrg-serve` `/hooks/store`: a `push` of a tag (`refs/tags/*`) plans the `storel` job (key and argument `lfs`), so the
  deployment copies the LFS objects at once instead of at the next hourly run; tag pushes while a copy is queued are one copy.
- `cidh-downsync catch-up [--dry]`: for each downstream, dispatch the upstream's newest green commit when its `main` lacks it
  and no release of either runs; report (never send) a release of the release catalog, published in the last
  `DOWNSYNC_CATCH_UP_HOURS`, without a `release-publish` status; one that left that look-back within the last day is
  named one last time. Exit 1 names every repository still owed.
- `cfrg-serve`: the place hook has a worker of its own; the copy hook also takes `renamed` and `transferred`. Deploy
  only with a cfrg whose run of one repository leaves the copy to its writer.

### Changed
- `cfrg-serve` release upload: a private source is never written to a copy that is not private, and a repository that says
  public while its owner is not public, or that is `internal`, counts as not public.
- `cidh-events record rebasered` records nothing for a repository that has no open `renovate/*` pull request. It now
  refuses to start without `EVENT_FORGE_API`, `EVENT_FORGE_TOKEN` (a file) and `EVENT_FORGE_CA`.
- `cidh-downsync dispatch`, `downsync` and `handoff` exit 1 when a dispatch they owed was not made (the forge refused
  it, no token, or the catalog, a declaration or the tag could not be read).
- `relay`: the Flux confirmation and the wake re-send run on `cevt`'s retry loop and policy (`WAKE_CONFIRM_*`, off by
  default); the exhausted line also names attempts and elapsed time.
- `cfrg-serve`: the credential directory is read through `cfrgl::leaf`; `Debug` output redacts the values.
- `cidh-downsync lockrefresh` and `lock-refresh` also find a dependent whose `Cargo.lock` names the git source
  without `.git`.
- `sha2` 0.11 and `hmac` 0.13.

## [0.5.6]

### Changed
- cidh releases as one program: one version (the workspace's), the tag `v<version>`, and every binary as an artifact under its own
  name: `cfrg-serve`, `cidh-relay`, `cidh-events` and `cidh-downsync`, each `<name>-v<version>-x86_64-unknown-linux-musl`. The
  `cidh-*` packages inherit the workspace version (they were 0.1.0).
- `cfrg-serve` is released from cidh from this version on. Its last release by the cfrg repository is cfrg v0.5.5 (a glibc build);
  0.5.6 is the first cidh release of it, a static musl build of the code as it stands here.
