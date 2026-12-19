# cidh-downsync

The release and downstream hooks of the forge bridge, one binary. Slice 1 of three: the dispatch, the hook around it and the release handoff. (The enrollment of the dispatch token and the lock refresh of a release's dependents follow in later slices.)

| Command | Does |
|---|---|
| `cidh-downsync dispatch REPOSITORY COMMIT ci.yml main success` or `... REPOSITORY TAG` | Finds the downstream repositories that declare an upstream (`ccvl-downstream.json`) and dispatches their `upstream-sync.yml` with the upstream commit: on a green main run (5 arguments), or on a published release (2 arguments; the tag is resolved to its commit by the forge, anonymously first, then with the dispatch token). A refused request exits 2, nothing else does; a dispatch that does not succeed is logged and not repeated. Environment: `DOWNSYNC_DOWNSTREAMS` (the catalog file), `DOWNSYNC_API` and `DOWNSYNC_FORGE_HOSTS` (required, no default), `CREDENTIALS_DIRECTORY` (holds `dispatch_token`), `DOWNSYNC_WORKFLOW`. |
| `cidh-downsync downsync ARGS...` | The hook (`/hooks/downsync`): reads the live catalog from the infrastructure repository's main (the copy `downsync.json` beside the hooks is the fallback), uses the dispatch token the enrollment minted last (copied into a private 0700 directory that goes away with the run, also on HUP, INT and TERM), then runs the dispatch. |
| `cidh-downsync handoff OWNER/REPO TAG` | The hook (`/hooks/handoff`): a code release runs the `downsync` leg (a packaging tag `aur/...` never does), then both kinds are handed to the release host as one request line over ssh (the key's forced command queues it). Each leg is independent; exit 1 if either failed. |
| `cidh-downsync settings --required [--json]` | Lists the required settings (one name per line, or a JSON array with their commands and explanations); it needs no setting itself and makes no request. |

The pod's paths can be set by `DOWNSYNC_HOOKS`, `DOWNSYNC_HOOKS_CREDENTIALS`, `DOWNSYNC_STATE`, `DOWNSYNC_WORK`, `DOWNSYNC_SHM`, `DOWNSYNC_FORGE_API`, `DOWNSYNC_FORGE_HOSTS`, `DOWNSYNC_CATALOG_REPO` and `DOWNSYNC_HANDOFF_TARGET` (defaults: `/hooks`, `/hooks-credentials`, `/state/downsync-enroll`, `/work`, `/dev/shm`). `DOWNSYNC_FORGE_API`, `DOWNSYNC_FORGE_HOSTS`, `DOWNSYNC_CATALOG_REPO` and `DOWNSYNC_HANDOFF_TARGET` have no default and the hooks refuse to start without them. The transport is [`cidf`](https://git.corbet.ch/corbet-forge/cidf)'s `http::Client`.

## Tests

`cargo test` runs the cases of the old shell test (`downsync-dispatch.test.sh`) against a fake forge behind cidf's `Http`. `tests/oracle/diff.py` runs the OLD shell scripts and this binary side by side against a local HTTP forge (and a stub `ssh`) and compares exit code, output, requests and the ssh argument vector.
