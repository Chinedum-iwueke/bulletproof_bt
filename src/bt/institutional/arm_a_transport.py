"""Read-only, fixed-destination public data via the admitted VPS1 SSH host."""

import http.client
import json
import socket
import ssl
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlencode

import websocket


class PublicFeed:
    def __init__(self, directory):
        self.directory = Path(directory)

    def _socket(self, host):
        if host not in {"api.bybit.com", "stream.bybit.com"}:
            raise ValueError("Unapproved public destination")
        with socket.socket(socket.AF_UNIX) as raw:
            raw.settimeout(8)
            raw.connect(str(self.directory / host))
            return ssl.create_default_context().wrap_socket(raw, server_hostname=host)

    def get(self, path, params):
        if path not in (
            "/v5/market/instruments-info",
            "/v5/market/tickers",
            "/v5/market/orderbook",
            "/v5/announcements/index",
            "/v5/market/risk-limit",
        ):
            raise ValueError("Public market endpoints only")
        host = "api.bybit.com"
        with self._socket(host) as sock:
            client = http.client.HTTPSConnection(host)
            client.sock = sock
            client.auto_open = False
            client.request("GET", path + "?" + urlencode(params))
            response = client.getresponse()
            if response.status != 200:
                raise ConnectionError(f"HTTP {response.status}")
            return json.loads(response.read(16000000))

    def connect(self):
        host = "stream.bybit.com"
        return websocket.create_connection(
            "wss://stream.bybit.com/v5/public/linear",
            socket=self._socket(host),
            timeout=5,
            redirect_limit=0,
        )


@contextmanager
def vps1():
    with tempfile.TemporaryDirectory(prefix="arm-public-") as directory:
        command = [
            "ssh",
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oExitOnForwardFailure=yes",
            "-oConnectTimeout=8",
            "-oServerAliveInterval=15",
            "-oServerAliveCountMax=2",
        ]
        for host in ("api.bybit.com", "stream.bybit.com"):
            command.extend(["-L", f"{directory}/{host}:{host}:443"])
        command.extend(
            [
                "vps1",
                'test "$(hostname -f)" = vps1.invarianceresearch.xyz && echo ready && cat >/dev/null',
            ]
        )
        with subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE
        ) as process:
            try:
                if process.stdout.readline() != b"ready\n":
                    raise ConnectionError("VPS1 execution host unavailable")
                yield PublicFeed(directory)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
