# -*- coding: utf-8 -*-
"""dojo_gateway.py —— 本地 3000 网关：独立挂载 /workbench，其余流量反代到 Dojo(3001)

设计要点（阶段 C）：
- 不改动 Dojo 仓库任何源码（含 next.config.ts 与 40 个演示页）；
- Dojo（Next.js）跑在 127.0.0.1:3001，本网关占用 127.0.0.1:3000；
- GET /workbench 直接返回 能力区\\多agent工作台\\workbench.html（与 8096/workbench 同一份文件）；
- 其余请求（页面 / _next 静态资源 / API / HMR WebSocket）透明转发到 3001。

启动：
    python dojo_gateway.py [--host 127.0.0.1] [--port 3000] [--upstream-port 3001]
"""
from __future__ import annotations

import argparse
import http.client
import os
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from urllib.parse import unquote
from workbench.config import DEFAULT_GATEWAY_PORT as DEFAULT_PORT, DEFAULT_HOST, DEFAULT_UPSTREAM_PORT, WEB_ASSETS_DIR, WEB_DIR
WORKBENCH_HTML = str(WEB_DIR / "index.html")
STATIC_MIME = {".css": "text/css; charset=utf-8", ".js": "application/javascript; charset=utf-8", ".svg": "image/svg+xml", ".json": "application/json; charset=utf-8", ".png": "image/png"}

QUIET_ERRORS = (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, TimeoutError)


class GatewayServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, upstream_host, upstream_port):
        super().__init__(addr, handler)
        self.upstream_host = upstream_host
        self.upstream_port = int(upstream_port)

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, QUIET_ERRORS):
            return
        super().handle_error(request, client_address)


class GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "woek-dojo-gateway/0.1.0"

    def log_message(self, fmt, *args):
        try:
            sys.stderr.write("[dojo-gw] %s %s\n" % (self.address_string(), fmt % args))
            sys.stderr.flush()
        except Exception:
            pass

    def handle(self):
        try:
            super().handle()
        except QUIET_ERRORS:
            self.close_connection = True

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except QUIET_ERRORS:
            self.close_connection = True

    # ------------------------------------------------------------------ workbench
    def _serve_asset(self, rel_path: str):
        rel = unquote(rel_path or "").replace("\\", "/").lstrip("/")
        if not rel or ".." in rel.split("/"):
            self.send_error(403, "forbidden")
            return
        base = os.path.abspath(str(WEB_ASSETS_DIR))
        target = os.path.abspath(os.path.join(base, rel))
        try:
            if os.path.commonpath([base, target]) != base or not os.path.isfile(target):
                self.send_error(404, "asset not found")
                return
        except ValueError:
            self.send_error(403, "forbidden")
            return
        with open(target, "rb") as f:
            buf = f.read()
        ext = os.path.splitext(target)[1].lower()
        self.send_response(200)
        self.send_header("Content-Type", STATIC_MIME.get(ext, "application/octet-stream"))
        self.send_header("Content-Length", str(len(buf)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(buf)

    def _serve_workbench(self):
        try:
            with open(WORKBENCH_HTML, "rb") as f:
                buf = f.read()
        except FileNotFoundError:
            self.send_error(404, "workbench.html not found")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(buf)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(buf)

    # ------------------------------------------------------------------ websocket tunnel
    def _tunnel_ws(self):
        up = socket.create_connection((self.server.upstream_host, self.server.upstream_port), timeout=10)
        up.settimeout(None)
        lines = ["%s %s %s" % (self.command, self.path, self.request_version)]
        for k, v in self.headers.items():
            lines.append("%s: %s" % (k, v))
        up.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("latin-1"))

        def pump(src, dst):
            try:
                while True:
                    data = src.recv(65536)
                    if not data:
                        break
                    dst.sendall(data)
            except Exception:
                pass
            finally:
                try:
                    dst.shutdown(socket.SHUT_WR)
                except Exception:
                    pass

        t1 = threading.Thread(target=pump, args=(self.connection, up), daemon=True)
        t2 = threading.Thread(target=pump, args=(up, self.connection), daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        try:
            up.close()
        except Exception:
            pass
        self.close_connection = True

    # ------------------------------------------------------------------ reverse proxy
    def _proxy(self):
        parsed = urlparse(self.path)
        if self.command == "GET" and parsed.path == "/favicon.ico":
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.command == "GET" and (parsed.path.startswith("/workbench/assets/") or parsed.path.startswith("/assets/")):
            rel = parsed.path[len("/workbench/assets/"):] if parsed.path.startswith("/workbench/assets/") else parsed.path[len("/assets/"):]
            return self._serve_asset(rel)
        if self.command == "GET" and parsed.path in ("/workbench", "/workbench/", "/workbench.html"):
            return self._serve_workbench()

        up = http.client.HTTPConnection(self.server.upstream_host, self.server.upstream_port, timeout=120)
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except Exception:
            length = 0
        body = self.rfile.read(length) if length > 0 else None
        fwd_headers = {}
        for k, v in self.headers.items():
            lk = k.lower()
            if lk in ("proxy-connection", "connection", "keep-alive", "transfer-encoding"):
                continue
            fwd_headers[k] = v
        try:
            up.request(self.command, self.path, body=body, headers=fwd_headers)
            resp = up.getresponse()
            data = resp.read()
        except QUIET_ERRORS:
            self.close_connection = True
            return
        except Exception as e:
            try:
                up.close()
            except Exception:
                pass
            msg = ("dojo upstream unavailable (%s:%s): %s" % (
                self.server.upstream_host, self.server.upstream_port, e)).encode("utf-8")
            self.send_response(502)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            try:
                self.wfile.write(msg)
            except QUIET_ERRORS:
                pass
            return
        try:
            self.send_response(resp.status, resp.reason)
            for k, v in resp.getheaders():
                if k.lower() in ("transfer-encoding", "connection", "keep-alive", "content-length"):
                    continue
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except QUIET_ERRORS:
            self.close_connection = True
        finally:
            try:
                up.close()
            except Exception:
                pass

    def _dispatch(self):
        if (self.headers.get("Upgrade") or "").lower() == "websocket":
            return self._tunnel_ws()
        return self._proxy()

    def do_GET(self):
        self._dispatch()

    def do_HEAD(self):
        self._dispatch()

    def do_POST(self):
        self._dispatch()

    def do_PUT(self):
        self._dispatch()

    def do_PATCH(self):
        self._dispatch()

    def do_DELETE(self):
        self._dispatch()

    def do_OPTIONS(self):
        self._dispatch()


def main(argv=None):
    ap = argparse.ArgumentParser(description="本地 3000 网关：/workbench 独立挂载 + Dojo 反代")
    ap.add_argument("--host", default=DEFAULT_HOST)
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    ap.add_argument("--upstream-host", default="127.0.0.1")
    ap.add_argument("--upstream-port", type=int, default=DEFAULT_UPSTREAM_PORT)
    args = ap.parse_args(argv)
    srv = GatewayServer((args.host, args.port), GatewayHandler, args.upstream_host, args.upstream_port)
    print("[dojo-gw] listening on http://%s:%d -> upstream %s:%d (workbench mounted at /workbench)" % (
        args.host, args.port, args.upstream_host, args.upstream_port), flush=True)
    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            srv.server_close()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
