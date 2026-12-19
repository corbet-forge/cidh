#!/bin/bash
# The TLS shell of cidh-relay with a throwaway certificate (never a real one): TLS 1.3 is accepted, TLS 1.2 is refused,
# and a client that connects and sends nothing does not hold up a second request.
# usage: tls.sh CIDH_RELAY_BINARY   (needs openssl and curl)
set -euo pipefail
bin=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
t=$(mktemp -d); pid=
trap '[ -z "$pid" ] || kill "$pid" 2>/dev/null || true; rm -r -- "$t"' EXIT
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost,IP:127.0.0.1 -keyout "$t/tls.key" -out "$t/tls.crt" 2> /dev/null
printf 's3cret\n' > "$t/secret"
port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
SECRET_FILE=$t/secret TLS_CERT=$t/tls.crt TLS_KEY=$t/tls.key LISTEN=127.0.0.1:$port "$bin" 2> "$t/err" & pid=$!
for _ in $(seq 100); do (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null && break; sleep 0.05; done
fail() { echo "tls.sh: FAILED: $*"; cat "$t/err"; exit 1; }
[ "$(curl -sS --tlsv1.3 --cacert "$t/tls.crt" "https://localhost:$port/healthz")" = ok ] || fail "TLS 1.3 healthz"
openssl s_client -connect "127.0.0.1:$port" -tls1_2 < /dev/null > "$t/s12" 2>&1 && grep -q 'Protocol *: TLSv1.2' "$t/s12" && fail "TLS 1.2 accepted"
# a client that connects and never speaks
exec 4<> "/dev/tcp/127.0.0.1/$port"
start=$SECONDS
[ "$(curl -sS --max-time 10 --cacert "$t/tls.crt" "https://localhost:$port/healthz")" = ok ] || fail "a silent client blocked a second request"
[ $((SECONDS - start)) -lt 5 ] || fail "the second request waited for the silent client"
code=$(curl -sS -o /dev/null -w '%{http_code}' --cacert "$t/tls.crt" -X POST -H 'X-Forgejo-Event: push' -d '{}' "https://localhost:$port/api/webhook")
[ "$code" = 403 ] || fail "unsigned push over TLS answered $code"
exec 4>&-
echo "tls.sh: ok"
