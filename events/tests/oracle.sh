#!/bin/bash
# The old shell tests as the oracle: run workloads `ci/tests/eventjobs.test.sh` and `ci/tests/job-run.test.sh`
# (copied byte for byte, not edited) first against the old scripts, then against this binary behind shims named
# event-record.sh, eventjobs.sh and job-run.sh. Both runs must be green.
# usage: oracle.sh WORKLOADS_CHECKOUT CIDH_EVENTS_BINARY
set -euo pipefail
export CIDH_EVENTS_NAMESPACE=forge-bridge CIDH_EVENTS_CONFIGMAP=eventjobs CIDH_EVENTS_TEMPLATE_LABEL=corbet.ch/template
# `record rebasered` asks the forge; no token to read here, so both sides record
export EVENT_FORGE_API=http://forge.invalid/api/v1 EVENT_FORGE_TOKEN=/nonexistent/token EVENT_FORGE_CA=/nonexistent/ca.crt
workloads=$(cd "$1" && pwd) bin=$(cd "$(dirname "$2")" && pwd)/$(basename "$2")
old_hooks=$workloads/${HOOKS_SUBDIR:?HOOKS_SUBDIR names the hooks directory inside the workloads checkout}
t=$(mktemp -d); trap 'rm -r -- "$t"' EXIT
for side in old new; do
  root=$t/$side; hooks=$root/${HOOKS_SUBDIR:?HOOKS_SUBDIR names the hooks directory inside the workloads checkout}
  mkdir -p "$hooks" "$root/ci/tests"
  cp "$workloads/ci/tests/eventjobs.test.sh" "$workloads/ci/tests/job-run.test.sh" "$root/ci/tests/"
  if [ "$side" = old ]; then
    cp "$old_hooks/event-record.sh" "$old_hooks/eventjobs.sh" "$old_hooks/job-run.sh" "$hooks/"
  else
    printf '#!/bin/bash\nexec "%s" record "$@"\n' "$bin" > "$hooks/event-record.sh"
    printf '#!/bin/bash\nexec "%s" run "$@"\n' "$bin" > "$hooks/job-run.sh"
    # the test puts its own job-run.sh next to the copy of this script; the follower runs it as `bash job-run.sh`
    cat > "$hooks/eventjobs.sh" <<SHIM
#!/bin/bash
d=\$(cd "\$(dirname "\$0")" && pwd)
printf '#!/bin/sh\nexec bash "%s/job-run.sh" "\$@"\n' "\$d" > "\$d/.runner"; chmod +x "\$d/.runner"
export CIDH_EVENTS_JOB_RUN=\$d/.runner
exec "$bin" follow "\$@"
SHIM
  fi
  for test in eventjobs job-run; do
    echo "== $side: $test"
    bash "$root/ci/tests/$test.test.sh"
  done
done
