# cidh-events

Forge events become Jobs. One binary, three commands:

| Command | Does |
|---|---|
| `cidh-events record KIND [OWNER/REPO]` | The command of a bridge hook (`replicate`, `rebasered`, `ciswitch`, `store`, `storel`). It validates the repository name (except `store`, which takes no second argument, and `storel`, which accepts an optional second argument such as `lfs`) and records the event as one key (`store`, `storel`, or `<kind>.<first 16 hex of sha256(OWNER/REPO)>`) in the ConfigMap named by `CIDH_EVENTS_CONFIGMAP` in `CIDH_EVENTS_NAMESPACE` (for example forge-bridge/eventjobs) by a JSON merge patch, so the internet-facing pod needs the right to patch that one object and to start no Job. |
| `cidh-events follow KIND NAMESPACE CRONJOB [ENV [VALUE]]` | Watches that ConfigMap (never polls), takes exactly the keys of its kind by one JSON-patch `remove` (two takers can never both run a key), re-validates the repository names and runs a Job for them (for example, `store` with `STORE_PREFIXES=packages` and `storel` with `STORE_PREFIXES=lfs`). Exit 1 when a watch ends at once without an event (the kubelet's back-off restarts it). |
| `cidh-events run NAMESPACE CRONJOB [ENV VALUE]` | Starts ONE Job from the CronJob's own `jobTemplate` with `ENV=VALUE` added to the first container, waits for an already active Job of the same template first (and for the CronJobs named in `JOB_RUN_ALSO_WAIT`), watches to the end: exit 0 on Complete, 1 on Failed or gone. |
| `cidh-events settings --required [--json]` | Lists the required settings (one name per line, or a JSON array with their commands and explanations); it needs no setting itself and makes no request. |

Environment: `CIDH_EVENTS_NAMESPACE`, `CIDH_EVENTS_CONFIGMAP` and `CIDH_EVENTS_TEMPLATE_LABEL` (required, no default), `EVENT_SA_DIR` and `EVENT_API` (`record`, `follow`), `JOB_RUN_SA_DIR` and `JOB_RUN_API` (`run`); `EVENT_FORGE_API` (the forge API base), `EVENT_FORGE_TOKEN` (a file holding a read token) and `EVENT_FORGE_CA` (the authority of that API), required by `record rebasered` only, no default; the defaults are the pod's service account and `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT`. `follow` starts `run` as a child process of the same executable; `CIDH_EVENTS_JOB_RUN` names another program to start instead (the proof against the old shell tests uses it).

The Kubernetes client is a small library module (`kube`): GET, PATCH, POST and one streamed watch, with the service account's token and CA over rustls. Nothing in it is a controller framework.

## Tests

`cargo test` runs the ported cases of the old shell tests against a fake API. `tests/oracle.sh WORKLOADS_CHECKOUT BINARY` runs the old shell test files unmodified against the old scripts and then against this binary behind shims.
