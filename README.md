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
| `cidh-downsync` | library and binary | The release and downstream hooks of the bridge: dispatch `upstream-sync` in the declared downstreams, hand a release to the release host | [`downsync/`](downsync/README.md) |

Each package keeps its own licence files in its directory. CI is declared once, in `.ci/ccid.toml`.

This letter is private. Its defaults that name our hosts and repositories (the release host address and the catalog repository in `downsync/src/hook.rs`, the forge API address and hosts in `downsync/src/dispatch.rs` and `downsync/src/names.rs`, the `forge-bridge` namespace and the `corbet.ch/template` label in `events/`) can be overridden by environment variables; they are to move to configuration before this letter could be public.
