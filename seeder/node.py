# seeder/node.py
"""What our own DigiByte node says the chain is: the yardstick for every peer (relaunch review S1, S2).

Read-only. Needs a node login allowed only getblockcount and getblockhash (and getblockfilter when the node keeps
a filter index). The password is read from a file, never from config.yaml."""

import logging
from pathlib import Path

import aiohttp

log = logging.getLogger("node")


async def _rpc(session, url, method, params):
    async with session.post(url, json={"jsonrpc": "1.0", "id": "seeder", "method": method, "params": params}) as r:
        body = await r.json(content_type=None)
        if r.status != 200 or body.get("error"):
            raise RuntimeError(f"{method}: HTTP {r.status} {body.get('error')}")
        return body["result"]


async def node_reference(config) -> dict | None:
    """{height, check_height, count, stop_hash (internal byte order), own_header (or None)}; None if the node can't be read."""
    try:
        password = Path(config.node_rpc_password_file).read_text().strip()
        auth = aiohttp.BasicAuth(config.node_rpc_user, password)
        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(auth=auth, timeout=timeout) as s:
            height = int(await _rpc(s, config.node_rpc_url, "getblockcount", []))
            check = height - config.filter_check_depth
            stop_hex = await _rpc(s, config.node_rpc_url, "getblockhash", [check])
            own = None
            if config.node_has_filter_index:
                f = await _rpc(s, config.node_rpc_url, "getblockfilter", [stop_hex, "basic"])
                own = bytes.fromhex(f["header"])[::-1]
        return {"height": height, "check_height": check, "count": config.filter_check_count,
                "stop_hash": bytes.fromhex(stop_hex)[::-1], "own_header": own}
    except Exception as e:  # never crash a cycle on it: no reference = nobody is verified this cycle
        log.error("Our node could not be read, so no peer is verified this cycle: %s", e)
        return None
