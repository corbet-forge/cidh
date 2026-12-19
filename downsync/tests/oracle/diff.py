#!/usr/bin/env python3
"""The old shell scripts and cidh-downsync side by side against ONE kind of fake forge (a local HTTP server), per scenario
a fresh server for each side. Compared: exit code, stdout, stderr, and the ordered requests the forge saw (method, path,
Authorization, Content-Type, User-Agent, body). The old wrappers are the committed scripts with their absolute paths
rewritten to a scratch tree; `ssh` is a stub that records its argument vector.

  diff.py <downsync-dispatch.sh> <downsync.sh> <handoff.sh> <cidh-downsync binary>
"""
import http.server, json, os, re, shutil, subprocess, sys, tempfile, threading

old_dispatch, old_downsync, old_handoff, binary = [os.path.abspath(a) for a in sys.argv[1:5]]
T = tempfile.mkdtemp()
TOKEN, SHA = "tok-0123456789abcdef", "0123456789abcdef0123456789abcdef01234567"
FAILS = []


class Forge:
    def __init__(self, routes, anon=None):
        self.routes, self.anon, self.log = routes, anon or {}, []
        me = self

        class H(http.server.BaseHTTPRequestHandler):
            def handle_any(self):
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n).decode() if n else ""
                auth = self.headers.get("Authorization")
                me.log.append((self.command, self.path, auth, self.headers.get("Content-Type") if body else None, self.headers.get("User-Agent"), body))
                key = (self.command, self.path)
                hit = (me.anon.get(key) if auth is None else None) or me.routes.get(key)
                if hit is None:
                    self.send_response(599); self.send_header("Content-Length", "0"); self.end_headers(); return
                b = hit[1].encode(); self.send_response(hit[0]); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
            do_GET = do_POST = handle_any
            def log_message(self, *a): pass
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.srv.server_port}"


def decl(url): return json.dumps({"schema_version": 1, "upstream": {"remote": "upstream", "branch": "main", "url": url}})
def raw(d): return ("GET", f"/api/v1/repos/{d}/raw/ccvl-downstream.json?ref=main")
def disp(d): return ("POST", f"/api/v1/repos/{d}/actions/workflows/upstream-sync.yml/dispatches")
JC, FOL, UNR = "example-org/example-app", "other-org/follower", "other-org/unreadable"
UP = "https://git.corbet.ch/example-org/example-cli.git"


def run_side(side, args, routes, anon, token=True, mode="dispatch", extra_env=None):
    forge = Forge(routes, anon)
    d = tempfile.mkdtemp(dir=T)
    cred = f"{d}/cred"; os.makedirs(cred)
    open(f"{d}/catalog.json", "w").write(json.dumps({"downstreams": [JC, FOL, UNR]}))
    if token: open(f"{cred}/dispatch_token", "w").write(TOKEN)
    env = {**os.environ, "DOWNSYNC_API": forge.base + "/api/v1", "DOWNSYNC_FORGE_HOSTS": "https://git.corbet.ch/,https://forge.corbet.ch/", "DOWNSYNC_DOWNSTREAMS": f"{d}/catalog.json", "CREDENTIALS_DIRECTORY": cred, "DOWNSYNC_WEBHOOK_SECRET": "x"}
    cmd = ["bash", old_dispatch, *args] if side == "old" else [binary, "dispatch", *args]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
    sub = lambda s: s.replace(forge.base, "BASE").replace(d, "D")
    return (p.returncode, sub(p.stdout), sub(p.stderr), [tuple(sub(x) if isinstance(x, str) else x for x in e) for e in forge.log])


def compare(name, a, b):
    if a == b:
        print(f"same      {name}  (rc {a[0]}, {len(a[3])} requests, {len(a[1].splitlines())} log lines)")
    else:
        FAILS.append(name)
        print(f"DIFFERENT {name}")
        for i, label in enumerate(("rc", "stdout", "stderr", "requests", "ssh argv", "left behind", "key mode")[:len(a)]):
            if a[i] != b[i]:
                if label == "requests":
                    for x, y in zip(a[i], b[i]):
                        if x != y: print(f"  {label}: old {x}\n  {' ' * len(label)}  new {y}")
                    if len(a[i]) != len(b[i]): print(f"  {label}: {len(a[i])} old, {len(b[i])} new")
                else:
                    print(f"  {label}: old {a[i]!r}\n  {' ' * len(label)}  new {b[i]!r}")


def scenario(name, args, routes, anon=None, token=True):
    compare(name, run_side("old", args, routes, anon, token), run_side("new", args, routes, anon, token))


ci = ["example-org/example-cli", SHA, "ci.yml", "main", "success"]
std = {raw(JC): (200, decl(UP)), raw(FOL): (200, decl("https://git.corbet.ch/someone/else.git")), raw(UNR): (404, "")}
scenario("1 match", ci, {**std, disp(JC): (204, "")})
scenario("2 spellings", ci, {raw(JC): (200, decl("https://FORGE.corbet.ch/Example-Org/Example-CLI/")), raw(FOL): (200, decl("https://github.com/example-org/example-cli.git")), raw(UNR): (200, '{"schema_version": 1}'), disp(JC): (204, "")})
easy = {raw(JC): (200, decl(UP)), raw(FOL): (404, ""), raw(UNR): (404, "")}
scenario("3 dispatch 404", ci, {**easy, disp(JC): (404, "")})
for code in (500, 422, 201, 200, 302):
    scenario(f"4 dispatch {code}", ci, {**easy, disp(JC): (code, "")})
scenario("4 dispatch transport (599)", ci, easy)
scenario("5 nobody follows", ["example-org/some-repo", SHA, "ci.yml", "main", "success"], easy)
for bad in (["x", SHA, "ci.yml", "main", "success"], ["a/b", "abc", "ci.yml", "main", "success"], ["a/b", SHA.upper(), "ci.yml", "main", "success"],
            ["a/b", SHA, "release.yml", "main", "success"], ["a/b", SHA, "ci.yml", "feature", "success"], ["a/b", SHA, "ci.yml", "main", "failure"],
            ["a/b/c", SHA, "ci.yml", "main", "success"], ["a/b", SHA, "ci.yml", "main"], ["a/b", SHA, "ci.yml", "main", "success", "extra"],
            ["a/b;id", SHA, "ci.yml", "main", "success"], ["x", "v1", "extra", "more"], ["a/b/c", "v1"], ["../x/y", "v1"], ["x/y", "-v1"], ["x/y", "v1;rm"],
            ["x", "v1"], ["x/y", "v" * 130], []):
    scenario(f"6/13 refused {bad[:2]}", bad, {})
scenario("7 no token", ci, {}, token=False)
scenario("14 release, no token", ["example-org/example-cli", "v0.1.0"], {}, token=False)
TAG = lambda t: ("GET", f"/api/v1/repos/example-org/example-cli/tags/{t}")
scenario("9 release", ["example-org/example-cli", "v0.1.0"], {**std, TAG("v0.1.0"): (200, json.dumps({"name": "v0.1.0", "id": "fedcba98" * 5, "commit": {"sha": SHA}})), disp(JC): (204, "")})
scenario("10 private upstream", ["example-org/example-cli", "v0.2.0"], {**easy, TAG("v0.2.0"): (200, json.dumps({"commit": {"sha": SHA}})), disp(JC): (204, "")}, anon={TAG("v0.2.0"): (404, "")})
for st, body in ((404, ""), (200, "{}"), (200, '{"commit":{"sha":"not-a-commit"}}'), (200, '{"commit":null}'), (500, "")):
    scenario(f"11 tag answer {st} {body[:12]}", ["example-org/example-cli", "v0.3.0"], {**easy, TAG("v0.3.0"): (st, body)})
scenario("12 release nobody follows", ["example-org/some-repo", "v1.0.0"], easy)
scenario("catalog entry with a bad shape", ci, {**easy, disp(JC): (204, "")})

# ---- the wrappers: downsync.sh and handoff.sh, paths rewritten to a scratch tree, a stub ssh ----
def tree():
    d = tempfile.mkdtemp(dir=T)
    for sub in ("hooks", "cred", "state", "work", "shm", "bin"): os.makedirs(f"{d}/{sub}")
    open(f"{d}/hooks/downsync.json", "w").write(json.dumps({"schema": 1, "downstreams": [JC]}))
    open(f"{d}/hooks/known_hosts", "w").write("")
    open(f"{d}/cred/FORGEJO_TOKEN", "w").write("forgejo-token\n")
    open(f"{d}/cred/dispatch_token", "w").write("secret-token\n")
    open(f"{d}/cred/handoff-key", "w").write("KEY\n")
    return d


def old_copy(src, d, name):
    s = open(src).read()
    for a, b in (("/hooks-credentials", f"{d}/cred"), ("/state/downsync-enroll", f"{d}/state"), ("/dev/shm", f"{d}/shm"), ("/work", f"{d}/work"),
                 ("bash /hooks/downsync-dispatch.sh", f"bash {old_dispatch}"), ("/bin/sh /hooks/downsync.sh", f"/bin/sh {d}/downsync_old.sh"), ("/hooks/", f"{d}/hooks/"),
                 ("https://forge.corbet.ch/api/v1", "@API@")):
        s = s.replace(a, b)
    open(f"{d}/{name}", "w").write(s)


def wrapper(name, which, args, live, state_token=False, ssh_rc=0):
    res = {}
    for side in ("old", "new"):
        d = tree()
        forge = Forge(live)
        stub = f"{d}/bin/ssh"
        open(stub, "w").write(f'#!/bin/sh\nprintf "%s\\n" "$@" >> "{d}/ssh.argv"\nexit {ssh_rc}\n'); os.chmod(stub, 0o755)
        if state_token: open(f"{d}/state/dispatch_token", "w").write("state-token\n")
        env = {**os.environ, "PATH": f"{d}/bin:{os.environ['PATH']}"}
        if side == "old":
            for n, src in (("downsync_old.sh", old_downsync), ("handoff_old.sh", old_handoff)):
                old_copy(src, d, n)
                s = open(f"{d}/{n}").read().replace("@API@", forge.base + "/api/v1"); open(f"{d}/{n}", "w").write(s)
            cmd = ["/bin/sh", f"{d}/{which}_old.sh", *args]
        else:
            env.update({"DOWNSYNC_HOOKS": f"{d}/hooks", "DOWNSYNC_HOOKS_CREDENTIALS": f"{d}/cred", "DOWNSYNC_STATE": f"{d}/state", "DOWNSYNC_WORK": f"{d}/work",
                        "DOWNSYNC_SHM": f"{d}/shm", "DOWNSYNC_FORGE_API": forge.base + "/api/v1", "DOWNSYNC_FORGE_HOSTS": "https://git.corbet.ch/,https://forge.corbet.ch/",
                        "DOWNSYNC_CATALOG_REPO": "example-org/example-config", "DOWNSYNC_HANDOFF_TARGET": "user@release.example"})
            cmd = [binary, which, *args]
        p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
        sub = lambda s: re.sub(r"downsync-credentials\.\w+", "downsync-credentials.X", s.replace(forge.base, "BASE").replace(d, "D")).replace("curl/8.24.0", "corbet-downsync/1")
        ssh = sub(open(f"{d}/ssh.argv").read()) if os.path.exists(f"{d}/ssh.argv") else None
        left = sorted(os.listdir(f"{d}/shm")) + [f for f in sorted(os.listdir(f"{d}/work"))]
        key = oct(os.stat(f"{d}/work/handoff-key").st_mode & 0o777) if os.path.exists(f"{d}/work/handoff-key") else None
        res[side] = (p.returncode, sub(p.stdout), "".join(l + "\n" for l in sub(p.stderr).splitlines() if not l.startswith("curl:")), [tuple(sub(x) if isinstance(x, str) else x for x in e) for e in forge.log], ssh, left, key)
    compare(name, res["old"], res["new"])


CAT = ("GET", "/api/v1/repos/example-org/example-config/raw/configs/ci/downsync.json?ref=main")
LIVE = {CAT: (200, json.dumps({"schema": 1, "downstreams": [JC]})), raw(JC): (200, decl(UP)), disp(JC): (204, "")}
ARGS = ["example-org/example-cli", SHA, "ci.yml", "main", "success"]
wrapper("downsync: live catalog", "downsync", ARGS, LIVE)
wrapper("downsync: live catalog refused, fallback copy", "downsync", ARGS, {**LIVE, CAT: (500, "")})
wrapper("downsync: live catalog 404, fallback copy", "downsync", ARGS, {k: v for k, v in LIVE.items() if k != CAT})
wrapper("downsync: the enrolled token is used and leaves nothing", "downsync", ARGS, LIVE, state_token=True)
wrapper("downsync: release form", "downsync", ["example-org/example-cli", "v0.1.0"], {**LIVE, TAG("v0.1.0"): (200, json.dumps({"commit": {"sha": SHA}}))})
wrapper("handoff: a code release", "handoff", ["example-org/example-cli", "v0.1.0"], {**LIVE, TAG("v0.1.0"): (200, json.dumps({"commit": {"sha": SHA}}))})
wrapper("handoff: a packaging tag skips the dispatch", "handoff", ["example-org/example-cli", "aur/1.0-1"], LIVE)
wrapper("handoff: ssh fails", "handoff", ["example-org/example-cli", "v0.1.0"], {**LIVE, TAG("v0.1.0"): (200, json.dumps({"commit": {"sha": SHA}}))}, ssh_rc=255)
wrapper("handoff: a refused request still hands over, exit 1", "handoff", ["example-org/example-cli", "v1;rm"], LIVE)
wrapper("handoff: enrolled token", "handoff", ["example-org/example-cli", "v0.1.0"], {**LIVE, TAG("v0.1.0"): (200, json.dumps({"commit": {"sha": SHA}}))}, state_token=True)
print("FAILED: " + ", ".join(FAILS) if FAILS else "all scenarios the same")
shutil.rmtree(T, ignore_errors=True)
sys.exit(1 if FAILS else 0)
