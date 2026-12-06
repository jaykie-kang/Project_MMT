"""Tiện ích dùng chung cho test E2E: gọi Gateway HTTP của một node đang chạy."""
import json
import os
import time
import urllib.request
import urllib.error

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Node:
    def __init__(self, name, data_dir=None):
        data_dir = data_dir or os.path.join(ROOT, "data")
        tok, port = open(os.path.join(data_dir, name, "gateway.token")).read().split()[:2]
        self.name, self.base, self.token = name, f"http://127.0.0.1:{port}", tok

    def call(self, method, path, body=None, raw=None, timeout=10):
        url = self.base + path + ("&" if "?" in path else "?") + "token=" + self.token
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(url, data=data, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    def get(self, path): return self.call("GET", path)
    def post(self, path, body=None): return self.call("POST", path, body or {})


def wait_for(cond, timeout=20, step=0.3, what="condition"):
    end = time.time() + timeout
    while time.time() < end:
        v = cond()
        if v:
            return v
        time.sleep(step)
    raise AssertionError(f"timeout waiting for {what}")


def check(ok, label):
    print(("PASS  " if ok else "FAIL  ") + label, flush=True)
    if not ok:
        raise SystemExit(1)
