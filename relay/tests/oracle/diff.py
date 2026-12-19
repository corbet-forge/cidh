#!/usr/bin/env python3
"""The old relay (relay.py of kubernetes/raw/webhook-relay.yaml, TLS part cut off) and cidh-relay (built with
--features plain, RELAY_PLAIN=1) side by side on the same requests, each with its own fake Kubernetes API, fake UDP
receiver and fake upstream. Compared per scenario: status and body of every answer, the datagrams, the ordered
requests the fake Kubernetes API and the fake upstream saw (the requestedAt value normalised to its commit suffix),
and the log lines of stderr (time stamps, client address and elapsed seconds normalised).

  diff.py <webhook-relay.yaml> <cidh-relay binary>
"""
import hashlib, hmac, http.server, json, os, re, socket, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request

yaml_path, binary = sys.argv[1], os.path.abspath(sys.argv[2])
doc = open(yaml_path).read()
body = doc.split("  relay.py: |\n", 1)[1].split("\n---", 1)[0]
code = "\n".join(l[4:] if l.startswith("    ") else l for l in body.split("\n")).split("ctx = ssl.SSLContext")[0]
tmp = tempfile.mkdtemp()
open(f"{tmp}/secret", "w").write("s3cret\n")
open(f"{tmp}/token", "w").write("tok\n")
code = code.replace('open("/secret/secret"', f'open("{tmp}/secret"')
OLD, NEW, NEWER = "87046c3d" + "0" * 32, "e0467efa" + "1" * 32, "f00dcafe" + "2" * 32
FAILS = []


def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class Kube:
    """source-controller: every poke is a fetch; the n-th fetch of a commit reads `reads(n, commit)`"""
    def __init__(self, reads, get_code=200):
        self.revision, self.log, self.reads, self.get_code, self.n = "green@sha1:" + OLD, [], reads, get_code, {}
        me = self
        class H(http.server.BaseHTTPRequestHandler):
            def reply(self, c, o):
                b = json.dumps(o).encode(); self.send_response(c); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
            def do_PATCH(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                v = json.loads(raw)["metadata"]["annotations"]["reconcile.fluxcd.io/requestedAt"]
                me.log.append(("PATCH", self.path, self.headers["Authorization"], self.headers["Content-Type"], re.sub(r"\d+-", "N-", raw.decode())))
                c = {x[:12]: x for x in (OLD, NEW, NEWER)}.get(v.rsplit("-", 1)[1], v.rsplit("-", 1)[1]); me.n[c] = me.n.get(c, 0) + 1
                r = me.reads(me.n[c], c)
                if r: me.revision = "green@sha1:" + r
                self.reply(200, {})
            def do_GET(self):
                me.log.append(("GET", self.path, self.headers["Authorization"], None, ""))
                self.reply(me.get_code, {"status": {"artifact": {"revision": me.revision}}} if me.get_code == 200 else {})
            def log_message(self, *a): pass
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}"


class Upstream:
    def __init__(self, status):
        self.got, me = [], self
        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                b = self.rfile.read(int(self.headers["Content-Length"]))
                me.got.append((self.path, self.headers["Content-Type"], self.headers["X-Gogs-Event"], self.headers["X-Gogs-Signature"], b.decode()))
                self.send_response(status); self.send_header("Content-Length", "0"); self.end_headers()
            def log_message(self, *a): pass
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_port}/api/webhook"


def norm_log(text):
    out = []
    for l in text.splitlines():
        l = re.sub(r"^\S+ - - \[[^\]]+\] ", "ACC ", l)
        l = re.sub(r"^\d\d/\w{3}/\d{4} \d\d:\d\d:\d\d ", "LOG ", l)
        l = re.sub(r"\d+\.\d s\b", "X.X s", l)
        l = re.sub(r"\(.*Error.*?\)|URLError|ConnectionRefusedError|ConnectionRefused", "NETERR", l)
        out.append(l)
    return out


def sig(b):
    return hmac.new(b"s3cret", b, hashlib.sha256).hexdigest()


def start(side, env):
    port = free_port()
    full = {**os.environ, **env}
    if side == "old":
        src = f"{tmp}/old_{port}.py"
        open(src, "w").write(code + f"\nhttp.server.ThreadingHTTPServer(('127.0.0.1', {port}), Relay).serve_forever()\n")
        p = subprocess.Popen([sys.executable, "-I", "-u", src], env=full, stderr=subprocess.PIPE, stdout=subprocess.DEVNULL)
    else:
        p = subprocess.Popen([binary], env={**full, "RELAY_PLAIN": "1", "LISTEN": f"127.0.0.1:{port}", "SECRET_FILE": f"{tmp}/secret"},
                             stderr=subprocess.PIPE, stdout=subprocess.DEVNULL)
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", port), timeout=0.2).close(); break
        except OSError: time.sleep(0.05)
    return p, port


def request(port, method, path, headers=None, data=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method=method, headers=headers or {})
    try:
        r = urllib.request.urlopen(req, timeout=10); return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def push(port, ref, after, url="a/x", event="push", sign_ok=True):
    b = json.dumps({"ref": ref, "after": after, "repository": {"html_url": url}}).encode()
    return request(port, "POST", "/api/webhook", {"X-Forgejo-Event": event, "X-Forgejo-Signature": sig(b) if sign_ok else "bad"}, b)


def scenario(name, env_fn, steps, settle=1.0):
    results = {}
    for side in ("old", "new"):
        rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); rx.bind(("127.0.0.1", 0)); rx.settimeout(0.05)
        kube, up = env_fn["kube"](), env_fn["upstream"]()
        env = {"WAKE_HOST": "127.0.0.1", "WAKE_PORT": str(rx.getsockname()[1]), "KUBE_API": kube.url, "SA_DIR": tmp,
               "CONFIRM_FIRST": "0.05", "CONFIRM_CAP": "0.2", "CONFIRM_TOTAL": "5", "FROM_PREFIX": "https://forge.example/", "TO_PREFIX": "https://git.example/",
               **env_fn["env"](up)}
        p, port = start(side, env)
        answers = [steps_fn(port) for steps_fn in steps]
        time.sleep(settle)
        p.terminate(); err = p.communicate(timeout=5)[1].decode()
        datagrams = []
        try:
            while True: datagrams.append(rx.recv(64))
        except socket.timeout: pass
        up_got = [(a, b, c, sig_ok(d, e), norm_json(e)) for a, b, c, d, e in getattr(up, "got", [])]
        results[side] = (answers, datagrams, kube.log, up_got, norm_log(err))
    names = ["answers", "datagrams", "kube requests", "upstream requests", "log lines"]
    ok = True
    for i, n in enumerate(names):
        if results["old"][i] != results["new"][i]:
            ok = False; FAILS.append(name)
            print(f"DIFFERENT {name}: {n}\n  old: {results['old'][i]}\n  new: {results['new'][i]}")
    print(("same     " if ok else "DIFFERENT ") + name + f"  ({len(results['old'][0])} answers, {len(results['old'][2])} kube requests, {len(results['old'][4])} log lines)")


def sig_ok(s, b): return s == sig(b.encode())
def norm_json(b): return json.loads(b)


def second_read(n, c): return c if n >= 2 else None
dead = {"upstream": lambda: type("U", (), {"url": "http://127.0.0.1:9/", "got": []})()}
GREEN = {"FLUX_SOURCE": "flux-system/flux-system", "FLUX_REF": "refs/heads/green"}
base = lambda **e: {"kube": lambda: Kube(second_read), "upstream": lambda: Upstream(200), "env": lambda up: {"UPSTREAM": "", **GREEN, **e}}

A = lambda port: request(port, "GET", "/healthz")
scenario("doors", {**base(), "env": lambda up: {"UPSTREAM": "http://127.0.0.1:9/", **GREEN, "CONFIRM_TOTAL": "0"}}, [
    A, lambda p: request(p, "GET", "/nope"), lambda p: request(p, "POST", "/nope", {}, b"{}"),
    lambda p: request(p, "POST", "/wake", {"X-Forgejo-Event": "workflow_job_waiting"}, b"{}"),
    lambda p: request(p, "POST", "/wake", {"X-Forgejo-Event": "push"}, b"{}"),
    lambda p: request(p, "POST", "/wake", {}, b"{}"),
    lambda p: request(p, "POST", "/api/webhook", {"X-Forgejo-Event": "push"}, b"{}"),
    lambda p: request(p, "POST", "/api/webhook", {"X-Forgejo-Event": "push"}, b""),
    lambda p: push(p, "refs/heads/main", NEW, sign_ok=False),
    lambda p: push(p, "refs/heads/main", NEW, event="issues"),
    lambda p: request(p, "POST", "/api/webhook", {"X-Forgejo-Event": "push", "X-Forgejo-Signature": sig(b"nope")}, b"nope"),
    lambda p: push(p, "refs/heads/main", NEW),
    lambda p: push(p, "refs/heads/green", NEW),
    lambda p: push(p, "refs/heads/green", "0" * 40),
])
for status in (200, 404, 500):
    scenario(f"forward, upstream answers {status}", {**base(), "upstream": lambda s=status: Upstream(s), "env": lambda up: {"UPSTREAM": up.url, **GREEN, "CONFIRM_TOTAL": "0"}},
             [lambda p: push(p, "refs/heads/main", NEW, url="https://forge.example/o/r"), lambda p: push(p, "refs/heads/main", NEW, url="https://other.example/o/r")])
scenario("tonight: event alone", {**base(), "env": lambda up: {"UPSTREAM": "", **GREEN, "CONFIRM_TOTAL": "0"}}, [lambda p: push(p, "refs/heads/green", NEW)])
scenario("confirmation retries and arrives", base(), [lambda p: push(p, "refs/heads/green", NEW)])
scenario("already fetched", {**base(), "kube": lambda: Kube(lambda n, c: c)}, [lambda p: push(p, "refs/heads/green", NEW)])
scenario("newer push supersedes", {**base(), "kube": lambda: Kube(lambda n, c: c if c == NEWER and n >= 2 else None)},
         [lambda p: push(p, "refs/heads/green", NEW), lambda p: push(p, "refs/heads/green", NEWER)])
scenario("the bound: FAILED once", {**base(CONFIRM_FIRST="0.02", CONFIRM_CAP="0.08", CONFIRM_TOTAL="0.6"), "kube": lambda: Kube(lambda n, c: None)},
         [lambda p: push(p, "refs/heads/green", NEW)], settle=1.5)
scenario("403 on the read", {**base(), "kube": lambda: Kube(lambda n, c: None, get_code=403)}, [lambda p: push(p, "refs/heads/green", NEW)])
scenario("404 on the read", {**base(), "kube": lambda: Kube(lambda n, c: None, get_code=404)}, [lambda p: push(p, "refs/heads/green", NEW)])
print("FAILED: " + ", ".join(sorted(set(FAILS))) if FAILS else "all scenarios the same")
sys.exit(1 if FAILS else 0)
