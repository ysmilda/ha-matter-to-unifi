"""Runs the real app code against fake Home Assistant and UniFi servers."""

import asyncio
import ssl
import subprocess
import sys
from pathlib import Path

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

sys.path.insert(0, str(Path(__file__).parent.parent / "unifi_matter_sync"))
import sync  # noqa: E402

CODE = "3497-011-2332"


class Fakes:
    def __init__(self):
        # name -> has UniFi fabric, available
        self.devices = {"plug": [False, True], "sensor": [False, True],
                        "synced": [True, True], "dead": [False, False]}
        self.opened, self.posts, self.nodes = [], [], []
        self.fail = set()
        self.get_status = self.post_status = 200
        self.post_answer = None
        self.stale = False
        self.silent = set()
        self.renames, self.put_status, self.clients_status = [], 200, 200
        self.keeps_names = True
        self.areas = {}

    def names(self):
        return list(self.devices)

    async def ha(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_json({"type": "auth_required"})
        auth = await ws.receive_json()
        assert auth == {"type": "auth", "access_token": "supervisor"}
        await ws.send_json({"type": "auth_ok"})
        async for msg in ws:
            m = msg.json()
            ok = lambda r: {"id": m["id"], "type": "result", "success": True, "result": r}
            if m["type"] == "config/device_registry/list":
                r = [{"id": n, "name": "generic", "name_by_user": n,
                      "area_id": self.areas.get(n),
                      "identifiers": [["matter", f"deviceid_AA-{i:016X}-MatterNodeDevice"],
                                      ["matter", f"serial_{i}"]]}
                     for i, n in enumerate(self.devices)]
                r.append({"id": "bridged", "name": "b", "name_by_user": None,
                          "identifiers": [["matter", "deviceid_AA-0000000000000001-3"]]})
                r.append({"id": "hue", "name": "h", "name_by_user": None,
                          "identifiers": [["hue", "x"]]})
                await ws.send_json(ok(r))
            elif m["type"] == "config/area_registry/list":
                await ws.send_json(ok([{"area_id": "garage", "name": "Garage"}]))
            elif m["type"] == "matter/node_diagnostics":
                n = m["device_id"]
                if n in self.silent:
                    continue
                fabric, available = self.devices[n]
                vendors = [4939] + [5587] * fabric
                await ws.send_json(ok({"node_id": self.names().index(n), "available": available,
                                       "ip_adresses": [f"fd00:0:0:0::{self.names().index(n)}"],
                                       "active_fabrics": [{"vendor_id": v} for v in vendors]}))
            elif m["type"] == "matter/open_commissioning_window":
                self.opened.append(m["device_id"])
                await ws.send_json(ok({"setup_pin_code": 1, "setup_manual_code": CODE,
                                       "setup_qr_code": "MT:X"}))
        return ws

    async def get(self, request):
        assert request.headers["X-API-KEY"] == "key"
        for node in self.nodes:
            if node["status"] == "QUEUED":
                node["status"] = "COMMISSIONING"
            elif node["status"] == "COMMISSIONING":
                if node["_name"] in self.fail:
                    node.update(status="FAILED", error_code="COMMISSIONING_TIMED_OUT")
                else:
                    node["status"] = "COMMISSIONED"
                    self.devices[node["_name"]][0] = not self.stale
        return web.json_response(self.nodes, status=self.get_status)

    async def clients(self, request):
        assert request.query["includeMatterThreadClients"] == "true"
        records = [{"type": "WIRED", "id": "x"}]
        for i, n in enumerate(self.devices):
            records.append({"type": "MATTER_THREAD", "id": str(500 + i),
                            "ipv6_address": ["fe80::99", f"fd00::{i}"]})
        return web.json_response(records, status=self.clients_status)

    async def put(self, request):
        node_id = int(request.match_info["id"])
        body = await request.json()
        self.renames.append((node_id, body))
        if self.put_status == 200 and self.keeps_names:
            next(n for n in self.nodes if n["node_id"] == node_id)["name"] = body["name"]
        return web.Response(status=self.put_status)

    def has(self, name, unifi_name=None):
        """UniFi already has this device."""
        self.devices[name] = [True, True]
        i = self.names().index(name)
        self.nodes.append({"node_id": 2000 + i, "status": "COMMISSIONED", "_name": name,
                           "client_id": 500 + i, "name": unifi_name,
                           "display_name": f"Node {2000 + i}"})
        return self.nodes[-1]

    async def post(self, request):
        assert request.headers["X-API-KEY"] == "key"
        self.posts.append(await request.json())
        if self.post_status != 200:
            return web.json_response({}, status=self.post_status)
        # one at a time: nothing else may be in progress
        assert all(n["status"] in ("COMMISSIONED", "FAILED") for n in self.nodes)
        node = {"node_id": 1000 + len(self.nodes), "status": "QUEUED", "_name": self.opened[-1],
                "client_id": 500 + self.names().index(self.opened[-1])}
        self.nodes.append(node)
        return web.json_response(self.post_answer or node)


@pytest.fixture
def run(tmp_path, monkeypatch):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=x",
                    "-keyout", tmp_path / "k", "-out", tmp_path / "c"], check=True, capture_output=True)
    tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls.load_cert_chain(tmp_path / "c", tmp_path / "k")
    monkeypatch.setenv("SUPERVISOR_TOKEN", "supervisor")
    monkeypatch.setattr(sync, "POLL", 0.01)
    fakes = Fakes()

    def runner(rounds=1, attempts=None, sent=None):
        sent = {} if sent is None else sent
        attempts = {} if attempts is None else attempts

        async def go():
            ha_app, unifi_app = web.Application(), web.Application()
            ha_app.router.add_get("/ws", fakes.ha)
            unifi_app.router.add_get(sync.NODES, fakes.get)
            unifi_app.router.add_post(sync.NODES, fakes.post)
            unifi_app.router.add_put(sync.NODES + "/{id}", fakes.put)
            unifi_app.router.add_get(sync.CLIENTS.partition("?")[0], fakes.clients)
            h, u = TestServer(ha_app), TestServer(unifi_app, scheme="https")
            await h.start_server()
            await u.start_server(ssl=tls)
            try:
                monkeypatch.setattr(sync, "HA_URL", str(h.make_url("/ws")))
                options = {"unifi_host": f"127.0.0.1:{u.port}", "unifi_token": "key"}
                async with aiohttp.ClientSession() as s:
                    for _ in range(rounds):
                        await sync.sync(s, options, attempts, sent)
            finally:
                await h.close()
                await u.close()
            return attempts

        return asyncio.run(go())

    return fakes, runner


def test_adds_only_what_is_missing(run):
    fakes, go = run
    attempts = go(rounds=2)
    assert fakes.opened == ["plug", "sensor"]
    assert fakes.posts == [{"setup_code": "34970112332"}] * 2
    assert attempts == {}


def test_failure_does_not_block_others_and_backs_off(run, monkeypatch):
    fakes, go = run
    fakes.fail = {"plug"}
    attempts = go(rounds=3)
    assert fakes.opened == ["plug", "sensor"]
    now = sync.time.monotonic()
    waits = []
    for _ in range(6):
        count, next_try = attempts[0]
        waits.append(round((next_try - now) / 3600))
        attempts[0] = (count, 0)
        go(attempts=attempts)
    assert waits == [1, 2, 4, 8, 16, 24]


def test_stale_fabric_list_does_not_cause_a_second_add(run):
    fakes, go = run
    fakes.stale = True
    go(rounds=3)
    assert fakes.opened == ["plug", "sensor"]


def test_refused_token_opens_no_window(run):
    fakes, go = run
    fakes.get_status = 401
    with pytest.raises(sync.Refused):
        go()
    assert fakes.opened == []


def test_read_only_token_stops_after_one_device(run):
    fakes, go = run
    fakes.post_status = 403
    with pytest.raises(sync.Refused):
        go()
    assert fakes.opened == ["plug"]


def test_unifi_down_opens_no_window(run):
    fakes, go = run
    fakes.get_status = 502
    with pytest.raises(RuntimeError):
        go()
    assert fakes.opened == []


def test_changed_answer_stops(run):
    fakes, go = run
    fakes.post_answer = {"data": {"queued": True}}
    with pytest.raises(sync.Refused):
        go()


def test_silent_device_is_skipped(run, monkeypatch):
    fakes, go = run
    monkeypatch.setattr(sync, "HA_TIMEOUT", 0.3)
    fakes.silent = {"plug"}
    go()
    assert fakes.opened == ["sensor"]


def test_unfinished_add_times_out(run, monkeypatch):
    fakes, go = run
    monkeypatch.setattr(sync, "ADD_TIMEOUT", 0)
    fakes.devices = {"plug": [False, True]}
    assert go()[0][0] == 1


def test_codes_and_token_are_never_logged(run, caplog):
    fakes, go = run
    caplog.set_level("DEBUG", logger="sync")
    fakes.fail = {"plug"}
    go()
    assert "34970112332" not in caplog.text and CODE not in caplog.text
    assert "UniFi reports COMMISSIONING_TIMED_OUT" in caplog.text


def test_new_devices_are_named_on_the_next_round(run):
    fakes, go = run
    go(rounds=3)
    assert fakes.renames == [(1000, {"name": "plug"}), (1001, {"name": "sensor"})]


def test_name_changed_in_unifi_is_changed_back(run):
    fakes, go = run
    fakes.devices = {}
    node, sent = fakes.has("synced", "synced"), {}
    go(sent=sent)
    assert fakes.renames == []
    for _ in range(2):
        node["name"] = "other"
        go(rounds=2, sent=sent)
    assert fakes.renames == [(2000, {"name": "synced"})] * 2


def test_name_unifi_does_not_keep_is_sent_once(run):
    fakes, go = run
    fakes.devices, fakes.keeps_names = {}, False
    fakes.has("synced")
    go(rounds=3)
    assert len(fakes.renames) == 1


def test_unmatched_entry_is_not_renamed(run):
    fakes, go = run
    fakes.devices = {}
    fakes.has("synced", "mine")["client_id"] = 999
    fakes.has("busy", "mine")["status"] = "PROVISIONING"
    fakes.nodes[-1]["client_id"] = None
    go()
    assert fakes.renames == []


@pytest.mark.parametrize("broken", ["put_status", "clients_status"])
def test_refused_names_do_not_stop_adding(run, broken):
    fakes, go = run
    fakes.has("synced")
    setattr(fakes, broken, 403)
    go()
    assert fakes.opened == ["plug", "sensor"]


def test_area_goes_in_front_once(run):
    fakes, go = run
    fakes.devices = {}
    fakes.areas = {"Motion": "garage", "Garage door": "garage"}
    for name in ("Motion", "Garage door", "No area"):
        fakes.has(name)
    go()
    assert [body["name"] for _, body in fakes.renames] == [
        "Garage Motion", "Garage door", "No area"]
