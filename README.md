# cidh

<!-- ccid:security:begin (rendered by ccid render; do not edit by hand) -->
**Security and dependencies:** watched by Renovate (with OSV vulnerability alerts); an update is merged only when its tests pass. See the [security policy](SECURITY.md).
<!-- ccid:security:end -->

The hook letter of the forge family `cid`: the programs the forge calls when something happens (a webhook, a forge event).

The packages of this letter are the members of one Cargo workspace, each in a directory of its own.

| Package | Kind | What | Where |
|---|---|---|---|
| `cidh-events` | library and binary | Forge events become Jobs: `record` an event in a ConfigMap, `follow` it, `run` one Job from a CronJob template | [`events/`](events/README.md) |
| `cidh-relay` | library and binary | The webhook relay at home: the runner wake-up and the Flux poke with its confirmation | [`relay/`](relay/README.md) |
| `cidh-downsync` | library and binary | The release and downstream hooks of the bridge: dispatch `upstream-sync` in the declared downstreams, hand a release to the release host, enroll the dispatch token, refresh the locks of a release's dependents | [`downsync/`](downsync/README.md) |
| `cfrgh` | library | Receiver core of cfrg serve: signed webhook receiver, schedule and reconcile lanes. Moved here from the cfrg repository. | [`cfrgh/`](cfrgh/src/lib.rs) |
| `cfrg-serve` | library and binary | Webhook receiver and release upload of the cfrg bridge: verify the signature, start the Forgejo workflow, upload releases to the copies. Moved here from the cfrg repository with its history. | [`cfrg-serve/`](cfrg-serve/README.md) |

Each package keeps its own licence files in its directory. CI is declared once, in `.ci/ccid.toml`.

The deployment names and addresses have no default: `downsync` and `handoff` refuse to start without `DOWNSYNC_CATALOG_REPO` (and, for `handoff`, `DOWNSYNC_HANDOFF_TARGET`), the Forgejo API base without `DOWNSYNC_API` (`dispatch`), `DOWNSYNC_FORGE_API` (the hooks and `lockrefresh`) or `RELEASE_LOCK_REFRESH_API` (`lock-refresh`), the primary forge's URL prefixes without `DOWNSYNC_FORGE_HOSTS`, the look-back of `catch-up` without `DOWNSYNC_CATCH_UP_HOURS`, the spool without `RELEASE_LOCK_REFRESH_SPOOL` and the release catalog without `RP_CATALOG` (for `lock-refresh`), and `events` refuses to start without `CIDH_EVENTS_NAMESPACE`, `CIDH_EVENTS_CONFIGMAP` or `CIDH_EVENTS_TEMPLATE_LABEL` (and `record rebasered` without `EVENT_FORGE_API`, `EVENT_FORGE_TOKEN` or `EVENT_FORGE_CA`). Each program's `settings --required` lists its required settings.
