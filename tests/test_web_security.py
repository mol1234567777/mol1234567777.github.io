"""Read-only localhost access and same-origin mutation boundary."""
import json
import threading
import urllib.error
import urllib.request

from config import make_settings
from web.server import create_http_server
from tests.conftest import build_research_data


def test_local_api_rejects_cross_origin_and_rebinding(tmp_path):
    build_research_data(tmp_path, {"code": "600001", "name": "测试股份"})
    settings = make_settings(tmp_path)
    httpd, ctx = create_http_server(settings, host="127.0.0.1", port=0)
    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{httpd.server_address[1]}"
    calls = []
    ctx.update_task.start = lambda **kw: calls.append(kw) or {"started": True}

    def request(path, method="GET", body=None, extra=None):
        headers = dict(extra or {})
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers.setdefault("Content-Type", "application/json")
        req = urllib.request.Request(base + path, data, headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as response:
                return response.status
        except urllib.error.HTTPError as exc:
            return exc.code

    try:
        assert request("/api/health") == 200
        assert request("/api/health", extra={"Host": "attacker.example"}) == 403
        assert request("/api/update", "POST", {}, {"Origin": "https://attacker.example"}) == 403
        assert request("/api/update", "POST", {}, {"Sec-Fetch-Site": "cross-site"}) == 403
        assert request("/api/update", "POST", {}, {"Referer": "https://attacker.example/path"}) == 403
        assert request("/api/update", "POST", {}, {"Content-Type": "text/plain"}) == 403
        assert request("/api/update", "POST", {"force": "false"}) == 400
        assert calls == []
        assert request("/api/update", "POST", {"force": False}, {"Origin": base}) == 202
        assert calls == [{"requested_date": None, "force": False}]
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)
