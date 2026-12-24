# seeder/crawler.py
"""Network crawler — connects to peers, performs P2P handshake, discovers compact-filter-capable nodes."""

import asyncio
import logging
import socket
import time

from seeder.config import Config
from seeder.protocol import (
    HEADER_SIZE, NODE_COMPACT_FILTERS,
    make_message, parse_message_header, build_version_payload,
    parse_version_payload, build_verack, build_getaddr,
    build_getcfheaders, parse_addr_payload, parse_cfheaders_payload, final_filter_header,
    gossip_peer_ok,
)
from seeder.node import node_reference
from seeder.storage import Storage

log = logging.getLogger("crawler")


async def resolve_seeds(seeds: list[str], port: int) -> list[tuple[str, int]]:
    """Resolve DNS seeds to IP addresses."""
    peers = []
    loop = asyncio.get_event_loop()
    for seed in seeds:
        try:
            infos = await loop.getaddrinfo(seed, None, family=socket.AF_INET)
            for info in infos:
                ip = info[4][0]
                if gossip_peer_ok(ip, port, port):
                    peers.append((ip, port))
        except Exception as e:
            log.warning("Failed to resolve %s: %s", seed, e)
    log.info("Resolved %d peers from %d DNS seeds", len(peers), len(seeds))
    return peers


async def _read_cfheaders(reader, writer, magic, reference, timeout=5.0):
    """Wait for the cfheaders answer to our getcfheaders; answer pings meanwhile. The header it proves, or None."""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=remaining)
        cmd, plen, _ = parse_message_header(header)
        if plen > 100_000:
            return None
        body = await asyncio.wait_for(reader.readexactly(plen), timeout=max(0.1, remaining)) if plen else b""
        if cmd == "ping":
            writer.write(make_message(magic, "pong", body[:8]))
            await writer.drain()
        elif cmd == "cfheaders":
            p = parse_cfheaders_payload(body)
            if (p is None or p["filter_type"] != 0 or p["stop_hash"] != reference["stop_hash"]
                    or len(p["hashes"]) != reference["count"]):
                return None
            return final_filter_header(p["prev_header"], p["hashes"])


async def handshake_peer(
    ip: str, port: int, magic: bytes, timeout: int = 5, reference: dict | None = None, dgb_port: int = 12024
) -> dict | None:
    """Connect to a peer, perform version handshake, request addrs.
    Returns peer info dict or None on failure. With a reference from our node and the
    compact-filter bit advertised, also asks for real filter headers: info["filter_header"]
    is the header they prove, or None. Whether that counts is decided in crawl_cycle."""
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError):
        return None

    try:
        # Send our version
        version_payload = build_version_payload(
            timestamp=int(time.time()),
            user_agent="/DGB-Bloom-Seeder:1.0/",
        )
        writer.write(make_message(magic, "version", version_payload))
        await writer.drain()

        # Read their version
        header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=timeout)
        cmd, payload_len, _ = parse_message_header(header)

        if cmd != "version" or payload_len > 1024:
            return None

        payload = await asyncio.wait_for(reader.readexactly(payload_len), timeout=timeout)
        info = parse_version_payload(payload)
        info["ip"] = ip
        info["port"] = port

        # Send verack
        writer.write(build_verack(magic))
        await writer.drain()

        # Read their verack, then ask for real filter headers (relaunch review S1). Advertising
        # the bit, staying quiet or sending anything else proves nothing.
        addrs = []
        filter_header = None
        try:
            header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=2)
            cmd, plen, _ = parse_message_header(header)
            if plen > 0:
                await asyncio.wait_for(reader.readexactly(plen), timeout=2)

            if reference and info["services"] & NODE_COMPACT_FILTERS:
                start = reference["check_height"] - reference["count"] + 1
                writer.write(build_getcfheaders(magic, 0, start, reference["stop_hash"]))
                await writer.drain()
                try:
                    filter_header = await _read_cfheaders(reader, writer, magic, reference)
                except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
                    filter_header = None

            # Send getaddr to discover more peers
            try:
                writer.write(build_getaddr(magic))
                await writer.drain()

                deadline = time.time() + 3
                while time.time() < deadline:
                    remaining = max(0.1, deadline - time.time())
                    header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=remaining)
                    cmd, plen, _ = parse_message_header(header)
                    body = b""
                    if plen > 0 and plen < 100_000:
                        body = await asyncio.wait_for(reader.readexactly(plen), timeout=remaining)
                    elif plen > 0:
                        break
                    if cmd == "addr" and body:
                        addrs = parse_addr_payload(body, dgb_port)
                        break
            except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
                pass  # addr collection is best-effort

        except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            pass

        info["discovered_peers"] = addrs
        info["filter_header"] = filter_header
        return info

    except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError, Exception) as e:
        log.debug("Handshake failed with %s:%d: %s", ip, port, e)
        return None
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


MIN_PIN_QUORUM = 3  # agreeing pinned /16s needed for an authoritative decision


def _netgroup(ip: str) -> str:
    return ".".join(ip.split(".")[:2])


def decide_headers(proven: dict, own: bytes | None, pinned=frozenset()) -> tuple[set | None, bool]:
    """(the peers that proved the right filter header, or None if undecided; whether the decision is authoritative).

    1. Our node's own header, when it keeps a filter index: authoritative.
    2. Else, when pinned peers from at least two /16s answered: the header of a strict majority of those
       /16s wins, unless the crowd vote (3.) decided a different header: then undecided. Authoritative only
       with max(MIN_PIN_QUORUM, a majority of the configured pinned /16s) agreeing. No strict majority: undecided.
    3. Else (one pinned answer or none) a vote of everyone, one vote per /16: at least two /16s and twice
       any other answer, and not against the one pinned peer that answered. Never authoritative.
    Only an authoritative decision may drop a peer that proved a different header."""
    if own is not None:
        return {k for k, h in proven.items() if h == own}, True
    best, answered, agreeing = pinned_majority(proven, pinned)
    configured = len({_netgroup(ip) for ip, _port in pinned})
    crowd = _crowd_vote(proven)

    if answered >= 2:
        if best is None:
            log.warning("Pinned peers disagree about the filter header: undecided this cycle")
            return None, False
        quorum = max(MIN_PIN_QUORUM, configured // 2 + 1)
        if agreeing >= quorum:
            # A full pinned quorum is the authority: unpinned votes cannot veto it.
            if crowd is not None and crowd != best:
                log.warning("The crowd's filter header contradicts a full pinned quorum: the pins decide")
            return {k for k, h in proven.items() if h == best}, True
        if crowd is not None and crowd != best:
            # Below the quorum neither side wins a contradiction: undecided (crawl_cycle keeps the matching
            # known peers fresh, so a stall cannot empty the served list).
            log.warning("The crowd's filter header contradicts the pinned majority: undecided this cycle")
            return None, False
        return {k for k, h in proven.items() if h == best}, False
    if crowd is None:
        return None, False
    if answered == 1 and best != crowd:
        log.warning("The most common filter header is not the one the pinned peer gave: undecided this cycle")
        return None, False
    return {k for k, h in proven.items() if h == crowd}, False


def pinned_majority(proven: dict, pinned) -> tuple[bytes | None, int, int]:
    """(the header of a strict majority of the pinned /16s that answered, or None; how many pinned /16s
    answered; how many agree with it). With one pinned answer, that answer is returned."""
    pin_groups: dict[bytes, set] = {}
    for k, h in proven.items():
        if k in pinned and h is not None:
            pin_groups.setdefault(h, set()).add(_netgroup(k[0]))
    answered = len(set().union(*pin_groups.values())) if pin_groups else 0
    if not answered:
        return None, 0, 0
    best = max(pin_groups, key=lambda h: len(pin_groups[h]))
    if answered >= 2 and 2 * len(pin_groups[best]) <= answered:
        return None, answered, 0
    return best, answered, len(pin_groups[best])

def _crowd_vote(proven: dict) -> bytes | None:
    """One vote per /16 among everyone: the header with at least two /16s and twice any other, else None."""
    groups: dict[bytes, set] = {}
    for (ip, _port), h in proven.items():
        if h is not None:
            groups.setdefault(h, set()).add(_netgroup(ip))
    if not groups:
        return None
    ranked = sorted(((len(g), h) for h, g in groups.items()), reverse=True)
    best_votes, best = ranked[0]
    runner_up = ranked[1][0] if len(ranked) > 1 else 0
    if best_votes < 2 or best_votes < 2 * runner_up:
        if runner_up:
            log.warning("Filter headers disagree (%d vs %d netgroups)", best_votes, runner_up)
        return None
    return best

def agreed_headers(proven: dict, own: bytes | None, pinned=frozenset()) -> set | None:
    return decide_headers(proven, own, pinned)[0]


async def purge_denied(config, storage):
    """At start: remove every trace of a denied address, and every queued address we would refuse to
    contact (not public, or another port without being pinned), so they cannot take crawl slots."""
    for ip in config.denied_peers:
        for table in ("peers", "all_peers", "peer_attempts", "peer_holds"):
            await storage._db.execute(f"DELETE FROM {table} WHERE ip = ?", (ip,))
    static = {(p["ip"], p["port"]) for p in config.static_peers}
    cur = await storage._db.execute("SELECT ip, port FROM all_peers")
    for ip, port in [tuple(r) for r in await cur.fetchall()]:
        if (ip, port) not in static and not gossip_peer_ok(ip, port, config.dgb_port):
            await storage._db.execute("DELETE FROM all_peers WHERE ip = ? AND port = ?", (ip, port))
    await storage._db.commit()


HOLD_PROBE_UA = "/DGB-Bloom-Seeder-Hold:1.0/"


async def hold_probe(ip: str, port: int, magic: bytes, hold_secs: int,
                     timeout: int = 5) -> "bool | None":
    """Connect, handshake, then HOLD the connection and see whether the peer keeps us.

    This measures the one thing uptime_score structurally cannot: SATURATION. A node at
    maxconnections still accepts a probe -- it evicts some other peer to make room -- so
    a successful connect says nothing about whether a wallet session would survive. Core
    protects the longest-connected and best-ping peers and evicts the YOUNGEST, which on
    a busy node is always our wallet.

    Returns:
        True  -- still connected after hold_secs (the node has room for us)
        False -- the PEER closed on us inside the window (evicted / dropped)
        None  -- never completed a handshake. NOT a survival datapoint: that is a
                 reachability failure and peer_attempts already measures it. Recording
                 it as survived=False would conflate "unreachable" with "evicted".
    """
    handshaked = False
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, port), timeout=timeout
        )
    except (OSError, asyncio.TimeoutError):
        return None

    try:
        writer.write(make_message(magic, "version", build_version_payload(
            timestamp=int(time.time()), user_agent=HOLD_PROBE_UA)))
        await writer.drain()

        got_version = got_verack = False
        hs_deadline = time.monotonic() + timeout
        while not (got_version and got_verack):
            if time.monotonic() >= hs_deadline:
                return None
            header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=timeout)
            cmd, plen, _ = parse_message_header(header)
            body = await asyncio.wait_for(reader.readexactly(plen), timeout=timeout) if plen else b""
            if cmd == "version":
                got_version = True
                writer.write(build_verack(magic))
                await writer.drain()
            elif cmd == "verack":
                got_verack = True

        handshaked = True

        # ---- THE HOLD ----
        end = time.monotonic() + hold_secs
        while True:
            remaining = end - time.monotonic()
            if remaining <= 0:
                return True                      # outlasted the window, still open
            try:
                header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE),
                                                timeout=remaining)
            except asyncio.TimeoutError:
                return True                      # quiet, but still connected
            cmd, plen, _ = parse_message_header(header)
            body = b""
            if plen:
                body = await asyncio.wait_for(
                    reader.readexactly(plen),
                    timeout=max(1.0, end - time.monotonic()))
            if cmd == "ping":
                # MUST answer. An unanswered ping gets us dropped for OUR rudeness,
                # which is indistinguishable from eviction and would make every long
                # hold read as a drop.
                writer.write(make_message(magic, "pong", body[:8]))
                await writer.drain()

    except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.TimeoutError):
        # After a completed handshake, a close/reset IS the signal we came for.
        return False if handshaked else None
    except Exception as e:
        log.debug("hold_probe error %s:%d: %s", ip, port, e)
        return False if handshaked else None
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def hold_probe_cycle(config: Config, storage: Storage) -> dict:
    """Hold-probe the currently ranked filter peers. No-op unless explicitly enabled.

    Scope is deliberately the RANKED set, not the crawl queue. This is expensive in a way
    a handshake is not: every held socket occupies a slot on a node that may be short of
    them, and on a saturated node our connect costs some other peer theirs. Probing the
    ~20 peers we actually hand to wallets IS the question; probing thousands would make
    us part of the problem we are trying to measure.
    """
    if not config.hold_probe_enabled:
        return {"enabled": False}

    peers = await storage.get_ranked_peers(
        window_days=config.ranking_window_days,
        prior_attempts=config.ranking_prior_attempts,
        prior_successes=config.ranking_prior_successes,
        longevity_cap_days=config.ranking_longevity_cap_days,
        longevity_weight=config.ranking_longevity_weight,
        inclusion_threshold=config.ranking_inclusion_threshold,
        max_age_hours=config.api_max_age_hours,
        limit=config.api_max_results,
    )
    sem = asyncio.Semaphore(config.hold_probe_concurrency)
    survived = dropped = skipped = 0

    async def one(ip, port):
        nonlocal survived, dropped, skipped
        async with sem:
            r = await hold_probe(ip, port, config.dgb_magic,
                                 config.hold_probe_seconds, config.hold_probe_timeout)
        if r is None:
            skipped += 1
            return
        await storage.record_hold(ip, port, survived=r,
                                  hold_secs=config.hold_probe_seconds,
                                  ts=int(time.time()))
        if r:
            survived += 1
        else:
            dropped += 1
            log.info("HOLD DROPPED: %s:%d closed on us inside %ds -- saturation signal",
                     ip, port, config.hold_probe_seconds)

    await asyncio.gather(*[one(pr["ip"], pr["port"]) for pr in peers])
    stats = {"enabled": True, "probed": len(peers), "survived": survived,
             "dropped": dropped, "no_handshake": skipped}
    log.info("Hold probe complete: %s", stats)
    return stats


async def crawl_cycle(config: Config, storage: Storage) -> dict:
    """Run one crawl cycle. Returns stats dict."""
    log.info("Starting crawl cycle")
    start = time.time()

    # DNS top-up if queue is small
    peers = await storage.get_uncrawled_peers(limit=config.crawl_max_peers)
    if len(peers) < 50:
        dns_peers = await resolve_seeds(config.dns_seeds, config.dgb_port)
        await storage.add_crawl_peers(dns_peers)
        peers = await storage.get_uncrawled_peers(limit=config.crawl_max_peers)

    # Filter-validated + static peers form the priority set, crawled every cycle.
    # Static peers from config join the priority pool until they validate, so
    # operator-declared peers are crawled every cycle even when they pre-existed
    # in the queue with a recent last_crawled timestamp from earlier organic
    # discovery.
    known_filter = await storage.get_validated_peer_set()
    static_set   = {(p["ip"], p["port"]) for p in config.static_peers}
    # Peers we once verified (a row in peers, validated or dropped) are checked every cycle too, so a
    # dropped one comes back the first cycle it matches again (until prune removes it).
    cur = await storage._db.execute("SELECT ip, port FROM peers")
    once_verified = {(r[0], r[1]) for r in await cur.fetchall()}
    priority     = known_filter | static_set | once_verified

    # Priority peers always get crawled this cycle, taking budget from the queue.
    budget = max(0, config.crawl_max_peers - len(priority))
    normal = await storage.get_uncrawled_peers(limit=budget) if budget > 0 else []
    peers  = list(priority) + [p for p in normal if p not in priority]
    # Checked where we connect, not only where addresses are parsed: only operator-pinned peers may use
    # another port; nothing denied, nothing that is not a public address (review 2026-12-24).
    denied = set(config.denied_peers)
    allowed = lambda ip, port: ip not in denied and ((ip, port) in static_set or gossip_peer_ok(ip, port, config.dgb_port))
    for ip, port in [p for p in peers if not allowed(*p)]:
        # Never contacted, and deleted so it cannot keep taking a slot of the queue.
        await storage._db.execute("DELETE FROM all_peers WHERE ip = ? AND port = ?", (ip, port))
    await storage._db.commit()
    peers = [p for p in peers if allowed(*p)]

    filter_found = 0
    total_checked = 0
    new_peers_discovered = 0
    sem = asyncio.Semaphore(config.crawl_concurrency)

    # Our node is the yardstick. Without it this cycle verifies nobody and records no attempt
    # (a node we could not judge is neither up nor down), but discovery goes on.
    reference = await node_reference(config)
    results: dict[tuple[str, int], dict | None] = {}

    async def check_peer(ip: str, port: int):
        nonlocal total_checked
        async with sem:
            await storage.mark_crawled(ip, port)
            results[(ip, port)] = await handshake_peer(
                ip, port, config.dgb_magic, config.crawl_timeout, reference=reference, dgb_port=config.dgb_port,
            )
            total_checked += 1

    await asyncio.gather(*[check_peer(ip, port) for ip, port in peers])

    verified: set[tuple[str, int]] = set()
    decided = False
    authoritative = False
    proven: dict = {}
    if reference:
        proven = {}
        for k, r in results.items():
            ok = (r is not None and r["services"] & NODE_COMPACT_FILTERS
                  and r.get("start_height", 0) >= reference["height"] - config.max_tip_lag)
            proven[k] = r.get("filter_header") if ok else None
        agreed, authoritative = decide_headers(proven, reference.get("own_header"), pinned=static_set)
        decided = agreed is not None
        verified = agreed or set()
        if not decided:
            # Undecided: take no side. Every known peer that proved an eligible header keeps its last_seen,
            # so /peers (peers seen in the last api_max_age_hours) cannot be emptied by a stall.
            # Capped: only a peer whose last DECIDED verification is younger than max_stall_hours, so a
            # forced stall can keep a peer served for at most that long after it was last really verified.
            now = int(time.time())
            for k in known_filter:
                if proven.get(k) is not None:
                    await storage._db.execute(
                        "UPDATE peers SET last_seen = ? WHERE ip = ? AND port = ? AND filter_validated_at >= ?",
                        (now, k[0], k[1], now - config.max_stall_hours * 3600))
            await storage._db.commit()

    ts = int(time.time())
    for (ip, port), result in results.items():
        try:
            is_verified = (ip, port) in verified
            # Undecided (no node, or a contest) is like no answer at all: nobody is up or down. On a decision
            # that is not authoritative, a peer that proved a DIFFERENT header takes no failed attempt either:
            # only an authoritative decision may count that against it. Not answering always counts.
            # A DIFFERENT header counts against a peer only on an authoritative decision (our node, or a full
            # pinned quorum). Judged on the header that passed the services and tip checks (proven), so a
            # lagging, silent or non-filter peer always counts.
            disagreed = proven.get((ip, port)) is not None and not is_verified
            if decided and ((ip, port) in known_filter or is_verified) and (authoritative or not disagreed):
                await storage.record_attempt(ip, port, success=is_verified, ts=ts)
            if result is None:
                continue

            # A known peer that proved a DIFFERENT header leaves the list at once, but only on an
            # authoritative decision (our node, or the pinned majority); on a plain vote it just takes
            # the failed attempt above. Reversible: it is verified again the first time it matches.
            proven_header = result.get("filter_header")
            if (authoritative and (ip, port) in known_filter
                    and not is_verified and proven_header is not None):
                await storage.clear_validation(ip, port)
                log.warning("FILTER DISPROVEN: %s:%d gave a header the others do not", ip, port)

            # Explicit downgrade: a validated peer that stopped advertising the bit leaves the list now.
            advertised_services = result["services"]
            if (ip, port) in known_filter and not (advertised_services & NODE_COMPACT_FILTERS):
                await storage.clear_validation(ip, port)
                log.info("FILTER DOWNGRADED: %s:%d cleared validation (services=0x%x)",
                         ip, port, advertised_services)

            if is_verified:
                filter_found += 1
                await storage.upsert_filter_peer(
                    ip, port, result["services"], result["protocol_version"],
                    result["user_agent"], ts, relay=result.get("relay"),
                )
                log.info("FILTER VERIFIED: %s:%d %s (services=0x%02x)",
                         ip, port, result["user_agent"], result["services"])

            discovered = result.get("discovered_peers", [])
            if discovered:
                new_peers_discovered += len(discovered)
                await storage.add_crawl_peers([(p["ip"], p["port"]) for p in discovered])
        except Exception:
            # One peer's answer can never stop the others, or the prune below.
            log.exception("Could not process %s:%d", ip, port)

    # An undecided cycle prunes nothing: a forced stalemate must not empty the database.
    pruned = await storage.prune(max_age_hours=config.prune_hours) if decided else 0
    pruned_attempts = await storage.prune_attempts(window_days=config.ranking_window_days)

    elapsed = time.time() - start
    stats = {
        "checked": total_checked,
        "filter_found": filter_found,
        "new_peers": new_peers_discovered,
        "pruned": pruned,
        "pruned_attempts": pruned_attempts,
        "elapsed_seconds": round(elapsed, 1),
    }
    log.info("Crawl complete: %s", stats)
    return stats


async def crawler_loop(config: Config, storage: Storage):
    """Run crawl cycles forever on the configured interval."""
    while True:
        try:
            await crawl_cycle(config, storage)
        except Exception:
            log.exception("Crawl cycle failed")
        # AFTER the crawl, so it probes the set the crawl just validated, and in its own
        # try/except so a probe failure can never cost us a crawl cycle. No-op unless
        # hold_probe_enabled.
        try:
            await hold_probe_cycle(config, storage)
        except Exception:
            log.exception("Hold probe cycle failed")
        await asyncio.sleep(config.crawl_interval)
