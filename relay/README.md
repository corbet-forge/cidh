# cidh-relay

The forge's webhook relay at home. One TLS 1.3 port (8443), three doors:

| Door | Does |
|---|---|
| `POST /wake` | Forgejo's system webhook for `workflow_job_waiting` (unsigned: the wake carries no data and no authority). Sends ONE data-free UDP datagram `w` to `WAKE_HOST:WAKE_PORT` and answers 202; any other event answers 202 and sends nothing. |
| `POST /api/webhook` | Forgejo's push webhook, checked by HMAC-SHA256 (`X-Forgejo-Signature` or `X-Gogs-Signature`, the secret in `/secret/secret`). Other events: 202. A push of `FLUX_REF` pokes the Flux GitRepository `FLUX_SOURCE` (annotation `reconcile.fluxcd.io/requestedAt`) and starts the confirmation in a thread of its own: it reads `status.artifact.revision` until it carries the pushed commit and pokes again with doubling pauses (`CONFIRM_FIRST` 2 s up to `CONFIRM_CAP` 64 s, bounded by `CONFIRM_TOTAL` 300 s; a newer push of the ref supersedes the older wait; 403 and 404 on the read end the wait at once). With `UPSTREAM` set the push is forwarded to Argo CD with `repository.html_url` rewritten from `FROM_PREFIX` to `TO_PREFIX` and signed again. |
| `GET /healthz` | `ok` |

The configuration is the old script's environment (`UPSTREAM`, `FROM_PREFIX`, `TO_PREFIX`, `WAKE_HOST`, `WAKE_PORT`, `FLUX_SOURCE`, `FLUX_REF`, `KUBE_API`, `SA_DIR`, `CONFIRM_FIRST`, `CONFIRM_CAP`, `CONFIRM_TOTAL`), plus `SECRET_FILE` (`/secret/secret`), `TLS_CERT` and `TLS_KEY` (`/tls/tls.crt`, `/tls/tls.key`) and `LISTEN` (`0.0.0.0:8443`). The log lines are the old relay's, on stderr. `cidh-relay settings --required` lists the required settings (none: every variable has a default or may be empty); it needs no setting itself and makes no request.

The core (`Relay::handle`) is pure over the traits `Flux`, `Waker`, `Forwarder` and `Logger`; `http` and `tls` are the shell. The cargo feature `plain` (never in the release binary) adds a plain-HTTP listener (`RELAY_PLAIN=1`) for the proofs.

## Tests

`cargo test` runs the ported cases of the old Python test. `tests/oracle/diff.py YAML BINARY` runs the old relay (from the manifest's `relay.py`) and this binary (built with `--features plain`) side by side on the same requests against fake APIs and compares answers, datagrams, requests and log lines. `tests/tls.sh BINARY` proves the TLS shell with a throwaway certificate.
