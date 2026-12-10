"""LimaEigerDetector stream header appendix, against a fake SIMPLON server."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from mxcubecore.HardwareObjects.LimaEigerDetector import LimaEigerDetector
from mxcubecore.model.data_publisher import StreamAppendix

PREFIX = "/stream/api/1.8.0/config/"


@pytest.fixture
def simplon():
    """Minimal SIMPLON: GET/PUT stream/config/{header_appendix,mode,header_detail}."""
    state = {
        "value": "",
        "puts": [],
        "config": {"mode": "disabled", "header_detail": "basic"},
        "config_puts": [],
    }

    def key_of(path):
        key = path[len(PREFIX) :] if path.startswith(PREFIX) else None
        return key if key in ("header_appendix", *state["config"]) else None

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            key = key_of(self.path)
            if key is None:
                self.send_error(404)
                return
            value = state["value"] if key == "header_appendix" else state["config"][key]
            self._json({"value": value, "value_type": "string"})

        def do_PUT(self):
            key = key_of(self.path)
            if key is None:
                self.send_error(404)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if key == "header_appendix":
                state["value"] = body["value"]
                state["puts"].append(body)
            else:
                state["config"][key] = body["value"]
                state["config_puts"].append((key, body["value"]))
            self._json([])

        def _json(self, data):
            raw = json.dumps(data).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state["host"] = f"127.0.0.1:{server.server_address[1]}"
    yield state
    server.shutdown()


def _detector(**props):
    det = LimaEigerDetector("detector")  # init() needs Lima/Tango: not called
    det.get_property = lambda name, default=None: props.get(name, default)
    return det


def test_set_get_clear(simplon):
    det = _detector(simplon_host=simplon["host"])
    appendix = StreamAppendix(dp_source="dozor:/data/x/mesh_1", kind="mesh", columns=4)

    assert det.set_stream_appendix(appendix)
    assert simplon["puts"] == [{"value": appendix.to_header()}]
    assert det.get_stream_appendix() == appendix.to_header()

    assert det.clear_stream_appendix()
    assert simplon["value"] == ""
    assert det.get_stream_appendix() == ""


def test_api_version_and_url(simplon):
    det = _detector(simplon_host=f"http://{simplon['host']}/", simplon_api="1.6.0")
    assert det._simplon_url("stream", "config", "header_appendix") == (
        f"http://{simplon['host']}/stream/api/1.6.0/config/header_appendix"
    )
    assert not det.set_stream_appendix("x")  # fake server only knows 1.8.0: 404


def test_not_configured_or_unreachable():
    assert not _detector().set_stream_appendix({"dp_source": "a"})
    assert _detector().get_stream_appendix() is None
    det = _detector(simplon_host="127.0.0.1:9", simplon_timeout=0.5)
    assert not det.set_stream_appendix({"dp_source": "a"})  # logged, not raised
    assert det.get_stream_appendix() is None


def test_appendix_enables_stream(simplon):
    det = _detector(simplon_host=simplon["host"])
    assert det.set_stream_appendix({"dp_source": "a"})
    assert simplon["config"] == {"mode": "enabled", "header_detail": "all"}
    assert simplon["config_puts"] == [("mode", "enabled"), ("header_detail", "all")]

    assert det.set_stream_appendix({"dp_source": "b"})  # already enabled: no PUT
    assert det.clear_stream_appendix()  # clearing does not touch the stream
    assert len(simplon["config_puts"]) == 2


def test_enable_stream_configuration(simplon):
    det = _detector(simplon_host=simplon["host"], simplon_header_detail="basic")
    assert det.enable_stream()
    assert simplon["config_puts"] == [("mode", "enabled")]

    simplon["config"]["mode"] = "disabled"
    det = _detector(simplon_host=simplon["host"], simplon_enable_stream=False)
    assert not det.enable_stream()
    assert det.set_stream_appendix({"dp_source": "a"})
    assert simplon["config"]["mode"] == "disabled"


def test_enable_stream_not_configured_or_unreachable():
    assert not _detector().enable_stream()
    det = _detector(simplon_host="127.0.0.1:9", simplon_timeout=0.5)
    assert not det.enable_stream()
