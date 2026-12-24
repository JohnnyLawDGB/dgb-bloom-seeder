# seeder/api.py
"""Lightweight HTTP API serving compact-filter peer data."""

import asyncio
import re
import time
import logging
from aiohttp import web

from seeder.config import Config
from seeder.storage import Storage

log = logging.getLogger("api")

SERVICE_FLAG_NAMES = [
    (0x001, "NETWORK"),
    (0x002, "GETUTXO"),
    (0x004, "BLOOM"),
    (0x008, "WITNESS"),
    (0x040, "COMPACT_FILTERS"),
    (0x400, "NETWORK_LIMITED"),
]


def cap_per_netgroup(peers: list[dict], cap: int) -> list[dict]:
    """At most `cap` peers from one /16, best first (relaunch review S3): one operator with a block of
    addresses cannot fill a wallet's list."""
    seen: dict[str, int] = {}
    out = []
    for p in peers:
        g = ".".join(p["ip"].split(".")[:2])
        if seen.get(g, 0) < cap:
            seen[g] = seen.get(g, 0) + 1
            out.append(p)
    return out


_UA = re.compile(r"^/DigiByte:(\d+)\.(\d+)(?:\.\d+)*")


def dandelion_ok(peer: dict) -> bool:
    """For ?capability=dandelion: DigiByte 8.26 or later (Dandelion++), and not a node that told us relay=0."""
    m = _UA.match(peer.get("user_agent") or "")
    return bool(m) and (int(m.group(1)), int(m.group(2))) >= (8, 26) and peer.get("relay") != 0


def _services_to_capabilities(services: int) -> list[str]:
    """Translate a services bitmask into a list of human-readable capability names."""
    return [name for bit, name in SERVICE_FLAG_NAMES if services & bit]


_start_time = time.time()
_last_crawl_time = 0


def set_last_crawl_time(t: int):
    global _last_crawl_time
    _last_crawl_time = t


def create_app(config: Config, storage: Storage) -> web.Application:
    app = web.Application()

    async def handle_peers(request: web.Request) -> web.Response:
        # Single capability: compact block filters. Any capability value
        # (incl. legacy bloom / dandelion / combined, or anything unknown)
        # soft-aliases to filter — never 400/404. One refinement: the wallet
        # stems a transaction to one peer from ?capability=dandelion, and a
        # peer that told us relay=0 (e.g. -blocksonly) disconnects whoever
        # announces a transaction to it and drops the stem. Those stay filter
        # peers and leave only the dandelion list (unknown relay is kept).
        capability = "dandelion" if request.query.get("capability", "").lower() == "dandelion" else "filter"
        peers = await storage.get_ranked_peers(
            window_days=config.ranking_window_days,
            prior_attempts=config.ranking_prior_attempts,
            prior_successes=config.ranking_prior_successes,
            longevity_cap_days=config.ranking_longevity_cap_days,
            longevity_weight=config.ranking_longevity_weight,
            inclusion_threshold=config.ranking_inclusion_threshold,
            max_age_hours=config.api_max_age_hours,
            limit=100_000,  # every eligible peer: the cap and the filters below must never under-fill
        )
        denied = set(config.denied_peers)
        peers = [p for p in peers if p["ip"] not in denied]
        if capability == "dandelion":
            peers = [p for p in peers if dandelion_ok(p)]
        peers = cap_per_netgroup(peers, config.ranking_max_per_netgroup)[:config.api_max_results]
        for p in peers:
            p["peer_capability"] = "filter"
            p["services_hex"] = f"0x{p['services']:x}"
            p["capabilities"] = _services_to_capabilities(p["services"])

        crawl_age = int(time.time() - _last_crawl_time) if _last_crawl_time else -1
        return web.json_response({
            "peers": peers,
            "count": len(peers),
            "capability": capability,
            "crawl_age_seconds": crawl_age,
        })

    async def handle_stats(request: web.Request) -> web.Response:
        stats = await storage.get_stats(
            max_age_hours=config.api_max_age_hours,
            threshold=config.ranking_inclusion_threshold,
            prior_attempts=config.ranking_prior_attempts,
            prior_successes=config.ranking_prior_successes,
            window_days=config.ranking_window_days,
        )
        stats["last_crawl"] = _last_crawl_time
        stats["uptime_seconds"] = int(time.time() - _start_time)
        return web.json_response(stats)

    app.router.add_get("/peers", handle_peers)
    app.router.add_get("/stats", handle_stats)

    return app


async def start_api(config: Config, storage: Storage):
    """Start the API server (runs forever)."""
    app = create_app(config, storage)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, config.api_host, config.api_port)
    await site.start()
    log.info("API listening on %s:%d", config.api_host, config.api_port)
    # Keep running forever — caller manages the event loop
    await asyncio.sleep(float("inf"))
