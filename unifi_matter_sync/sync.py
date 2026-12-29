"""Add every Home Assistant Matter device to UniFi Network. One way, add only."""

import asyncio
import json
import logging
import os
import sys
import time

import aiohttp

HA_URL = os.environ.get("HA_URL", "ws://supervisor/core/websocket")
OPTIONS = os.environ.get("OPTIONS", "/data/options.json")
NODES = "/proxy/network/v2/api/site/default/matter/nodes"
UNIFI_VENDOR_ID = 5587  # marks UniFi Network's entry in a device's fabric list
INTERVAL = 600
POLL = 5
ADD_TIMEOUT = 330  # Home Assistant shares a device for 300 seconds
HA_TIMEOUT = 120  # battery devices can be slow to answer
MAX_BACKOFF = 86400

log = logging.getLogger("sync")


class Refused(Exception):
    """UniFi will not accept our requests, so trying more devices is pointless."""


async def ha(session, *commands):
    """Run WebSocket commands in order. A failed command gives None."""
    results = []
    async with session.ws_connect(HA_URL, max_msg_size=0) as ws:
        await ws.receive_json(timeout=HA_TIMEOUT)
        await ws.send_json(
            {"type": "auth", "access_token": os.environ["SUPERVISOR_TOKEN"]}
        )
        if (await ws.receive_json(timeout=HA_TIMEOUT))["type"] != "auth_ok":
            raise RuntimeError("Home Assistant refused the app's token")
        for number, command in enumerate(commands, 1):
            await ws.send_json({"id": number, **command})
            result = None
            try:
                async with asyncio.timeout(HA_TIMEOUT):
                    # Skip late answers to commands that timed out.
                    while (reply := await ws.receive_json()).get("id") != number:
                        pass
                if reply["success"]:
                    result = reply["result"]
                else:
                    log.debug("%s: %s", command["type"], reply["error"])
            except TimeoutError:
                log.debug("%s: timed out", command["type"])
            results.append(result)
    return results


async def unifi(session, options, method="GET", body=None):
    async with session.request(
        method,
        f"https://{options['unifi_host']}{NODES}",
        headers={"X-API-KEY": options["unifi_token"]},
        json=body,
        ssl=False,
        allow_redirects=False,  # never hand the token to another address
        timeout=aiohttp.ClientTimeout(total=30),
    ) as response:
        if response.status in (401, 403, 404, 405):
            raise Refused(f"UniFi refused {method} matter/nodes: HTTP {response.status}")
        if not 200 <= response.status < 300:
            raise RuntimeError(f"UniFi answered HTTP {response.status}")
        data = await response.json(content_type=None)
    return data["data"] if isinstance(data, dict) and "data" in data else data


async def missing_devices(session):
    """Return {node id: (device id, name)} for online devices UniFi lacks."""
    [registry] = await ha(session, {"type": "config/device_registry/list"})
    if registry is None:
        raise RuntimeError("Home Assistant did not list its devices")
    # Exactly one device per Matter node has this identifier; devices behind
    # a Matter bridge do not, as the bridge is shared as a whole.
    devices = [
        device
        for device in registry
        if any(
            i[0] == "matter" and i[1].endswith("-MatterNodeDevice")
            for i in device["identifiers"]
        )
    ]
    found = await ha(
        session,
        *({"type": "matter/node_diagnostics", "device_id": d["id"]} for d in devices),
    )
    missing, synced, offline = {}, 0, []
    for device, info in zip(devices, found):
        name = device["name_by_user"] or device["name"]
        if info is None or not info["available"]:
            offline.append(name)
        elif any(f["vendor_id"] == UNIFI_VENDOR_ID for f in info["active_fabrics"]):
            synced += 1
        else:
            missing[info["node_id"]] = (device["id"], name)
    log.info("%d in UniFi, %d missing, %d offline", synced, len(missing), len(offline))
    if offline:
        log.info("Offline, skipped: %s", ", ".join(offline))
    return missing


async def add(session, options, device_id):
    """Share one device with UniFi and wait until UniFi has added it."""
    [window] = await ha(
        session, {"type": "matter/open_commissioning_window", "device_id": device_id}
    )
    if window is None:
        raise RuntimeError("Home Assistant could not share the device")
    code = window["setup_manual_code"].replace("-", "")
    node = await unifi(session, options, "POST", {"setup_code": code})
    if not isinstance(node, dict) or "node_id" not in node:
        raise Refused("UniFi's answer to an add has changed")
    node_id = node["node_id"]
    deadline = time.monotonic() + ADD_TIMEOUT
    while time.monotonic() < deadline:
        await asyncio.sleep(POLL)
        try:
            nodes = await unifi(session, options)
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            continue  # a hiccup while waiting does not mean the add failed
        node = next((n for n in nodes if n["node_id"] == node_id), {})
        if node.get("status") == "COMMISSIONED":
            return
        if node.get("status") in ("FAILED", "REMOVED"):
            raise RuntimeError(f"UniFi reports {node.get('error_code') or node['status']}")
    raise RuntimeError("UniFi did not finish in time")


async def sync(session, options, attempts):
    """Add what is missing. attempts maps a node id to (count, next try)."""
    await unifi(session, options)  # stop here if UniFi is down or refuses us
    missing = await missing_devices(session)
    for node_id in attempts.keys() - missing.keys():
        del attempts[node_id]
    for node_id, (device_id, name) in missing.items():
        count, next_try = attempts.get(node_id, (0, 0))
        if time.monotonic() < next_try:
            continue
        # Also set for a success, so a stale fabric list can't cause a re-add.
        wait = min(3600 * 2**count, MAX_BACKOFF)
        attempts[node_id] = (count + 1, time.monotonic() + wait)
        log.info("%s: adding", name)
        try:
            await add(session, options, device_id)
            log.info("%s: added", name)
        except (aiohttp.ClientError, TimeoutError, RuntimeError) as err:
            log.warning(
                "%s: failed, next try in %d h: %s",
                name, wait // 3600, err or type(err).__name__,
            )


async def main():
    with open(OPTIONS) as file:
        options = json.load(file)
    attempts = {}
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                await sync(session, options, attempts)
            except Refused as err:
                sys.exit(f"Stopped: {err}. See the app's documentation.")
            except Exception as err:  # keep running through restarts and outages
                log.error("Sync failed: %s", err or type(err).__name__)
            await asyncio.sleep(INTERVAL)


if __name__ == "__main__":
    logging.basicConfig(level="INFO", format="%(asctime)s %(message)s")
    asyncio.run(main())
