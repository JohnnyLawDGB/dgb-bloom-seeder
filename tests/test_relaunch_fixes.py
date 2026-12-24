"""Relaunch review (2026-12-24): what a wallet is handed must be proven, current and spread out.

S1 a node is a filter node only if it answered a real cfheaders that agrees with others (or our node)
S2 a node must be near our tip
S3 at most a few peers per /16
S4 gossiped addresses: public IPv4 on the DigiByte port only
S8 dandelion: user agent 8.26 or later, and relays
"""

import hashlib
import struct
import time
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from aiohttp.test_utils import TestClient, TestServer

from seeder.api import create_app, cap_per_netgroup, dandelion_ok
from seeder.config import Config, load_config
from seeder.crawler import crawl_cycle, agreed_headers, decide_headers
from seeder.protocol import (
    NODE_NETWORK, NODE_COMPACT_FILTERS, encode_varint, parse_cfheaders_payload,
    final_filter_header, gossip_peer_ok, parse_addr_payload,
)
from seeder.storage import Storage


def dsha(b):
    return hashlib.sha256(hashlib.sha256(b).digest()).digest()


def cfheaders_payload(stop, prev, hashes, ftype=0):
    return bytes([ftype]) + stop + prev + encode_varint(len(hashes)) + b"".join(hashes)


# ---------- S1: parsing and the header chain ----------

def test_cfheaders_parse_and_final_header():
    stop, prev = b"\x11" * 32, b"\x22" * 32
    hashes = [bytes([i]) * 32 for i in range(1, 4)]
    p = parse_cfheaders_payload(cfheaders_payload(stop, prev, hashes))
    assert p == {"filter_type": 0, "stop_hash": stop, "prev_header": prev, "hashes": hashes}
    h = prev
    for x in hashes:
        h = dsha(x + h)  # BIP157: header = dSHA256(filter_hash || previous header)
    assert final_filter_header(prev, hashes) == h


@pytest.mark.parametrize("bad", [
    b"",
    b"\x00" + b"\x11" * 32,                                     # cut short
    cfheaders_payload(b"\x11" * 32, b"\x22" * 32, [b"\x33" * 32])[:-1],  # last hash short
    cfheaders_payload(b"\x11" * 32, b"\x22" * 32, [b"\x33" * 32]) + b"x",  # trailing byte
    b"\x00" + b"\x11" * 64 + encode_varint(2001) + b"\x00" * 32 * 2001,  # over BIP157's 2000
])
def test_cfheaders_malformed_is_none(bad):
    assert parse_cfheaders_payload(bad) is None


def test_agreement_without_own_index():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    # two agree, one differs, one gave nothing
    got = {("1.1.1.1", 12024): a, ("2.2.2.2", 12024): a, ("3.3.3.3", 12024): b, ("4.4.4.4", 12024): None}
    assert agreed_headers(got, own=None) == {("1.1.1.1", 12024), ("2.2.2.2", 12024)}
    # one node alone proves nothing
    assert agreed_headers({("1.1.1.1", 12024): a}, own=None) is None
    # a tie is not a majority: undecided, not "everyone failed"
    assert agreed_headers({("1.1.1.1", 12024): a, ("3.3.3.3", 12024): b}, own=None) is None


def test_agreement_with_own_index_wins_over_a_majority():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    got = {("1.1.1.1", 12024): a, ("2.2.2.2", 12024): a, ("3.3.3.3", 12024): b}
    assert agreed_headers(got, own=b) == {("3.3.3.3", 12024)}


# ---------- S1/S2 in the crawl cycle ----------

@pytest_asyncio.fixture
async def db():
    s = Storage(":memory:")
    await s.init()
    yield s
    await s.close()


def cfg():
    c = Config()
    c.crawl_max_peers = 50
    c.crawl_concurrency = 2
    c.dns_seeds = []
    return c


def result(ip, header, start_height=1000, services=NODE_NETWORK | NODE_COMPACT_FILTERS):
    return {"ip": ip, "port": 12024, "protocol_version": 70019, "services": services,
            "user_agent": "/DigiByte:8.26.1/", "timestamp": 0, "start_height": start_height,
            "relay": True, "discovered_peers": [], "filter_header": header}


REF = {"height": 1000, "check_height": 994, "stop_hash": b"\x01" * 32, "own_header": None}


async def run_cycle(db, results, ref=REF):
    for ip in results:
        await db.add_crawl_peers([(ip, 12024)])

    async def fake(ip, port, magic, timeout, reference=None, **kw):
        assert reference == ref
        return results[ip]

    with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
         patch("seeder.crawler.node_reference", new=AsyncMock(return_value=ref)):
        await crawl_cycle(cfg(), db)
    return await db.get_validated_peer_set()


@pytest.mark.asyncio
async def test_only_agreeing_answers_are_verified(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a),
                             "7.7.7.7": result("7.7.7.7", b), "6.6.6.6": result("6.6.6.6", None)})
    assert v == {("8.8.8.8", 12024), ("9.9.9.9", 12024)}


@pytest.mark.asyncio
async def test_a_node_behind_the_tip_is_not_verified(db):
    a = b"\xaa" * 32
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a),
                             "5.5.5.5": result("5.5.5.5", a, start_height=1000 - 21)})
    assert v == {("8.8.8.8", 12024), ("9.9.9.9", 12024)}


@pytest.mark.asyncio
async def test_without_our_node_nothing_is_verified_and_nothing_is_marked_down(db):
    a = b"\xaa" * 32
    await db.upsert_filter_peer("8.8.8.8", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a)}, ref=None)
    assert v == {("8.8.8.8", 12024)}  # kept, not newly verified
    cur = await db._db.execute("SELECT COUNT(*) FROM peer_attempts")
    assert (await cur.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_the_handshake_alone_never_verifies():
    # a node that advertises the bit and goes quiet: the old code counted the timeout as proof
    from seeder import crawler
    src = open(crawler.__file__).read()
    assert "filter_verified = True" not in src


# ---------- S4: gossip ----------

@pytest.mark.parametrize("ip,port,ok", [
    ("8.8.8.8", 12024, True),
    ("8.8.8.8", 22, False),            # not the DigiByte port: never probe other services
    ("172.16.0.5", 12024, False), ("100.64.1.1", 12024, False), ("169.254.169.254", 12024, False),
    ("10.0.0.1", 12024, False), ("192.168.1.1", 12024, False), ("127.0.0.1", 12024, False),
    ("224.0.0.1", 12024, False), ("0.1.2.3", 12024, False), ("255.255.255.255", 12024, False),
    ("198.18.0.1", 12024, False),
])
def test_gossip_peer_ok(ip, port, ok):
    assert gossip_peer_ok(ip, port, 12024) is ok


def test_addr_parse_drops_non_public_and_other_ports():
    import socket
    def entry(ip, port):
        return struct.pack("<I", 0) + struct.pack("<Q", 1) + b"\x00" * 10 + b"\xff\xff" + socket.inet_aton(ip) + struct.pack(">H", port)
    body = encode_varint(3) + entry("8.8.8.8", 12024) + entry("172.20.0.1", 12024) + entry("1.1.1.1", 443)
    assert [p["ip"] for p in parse_addr_payload(body, 12024)] == ["8.8.8.8"]


# ---------- S3, S8 and the answer ----------

def test_cap_per_netgroup():
    peers = [{"ip": ip} for ip in ["1.2.3.4", "1.2.9.9", "1.2.7.7", "5.6.7.8", "1.3.0.1"]]
    assert [p["ip"] for p in cap_per_netgroup(peers, 2)] == ["1.2.3.4", "1.2.9.9", "5.6.7.8", "1.3.0.1"]


@pytest.mark.parametrize("ua,relay,ok", [
    ("/DigiByte:8.26.1/", 1, True), ("/DigiByte:9.26.7/", None, True), ("/DigiByte:8.22.2/", 1, False),
    ("/DigiByte:8.26.1/", 0, False), ("/Satoshi:25.0.0/", 1, False), ("garbage", 1, False), (None, 1, False),
])
def test_dandelion_ok(ua, relay, ok):
    assert dandelion_ok({"user_agent": ua, "relay": relay}) is ok


async def _seed(db, ip, ua="/DigiByte:8.26.1/", relay=1):
    now = int(time.time())
    await db._db.execute(
        "INSERT INTO peers (ip, port, services, protocol_version, user_agent, last_seen, first_seen, filter_validated_at, relay)"
        " VALUES (?, 12024, 1101, 70019, ?, ?, ?, ?, ?)", (ip, ua, now, now - 86400, now, relay))
    for _ in range(10):
        await db.record_attempt(ip, 12024, success=True, ts=now)
    await db._db.commit()


@pytest.mark.asyncio
async def test_api_answer_shape_and_dandelion(db):
    await _seed(db, "8.8.8.8")
    await _seed(db, "9.9.9.9", ua="/DigiByte:8.22.2/")
    client = TestClient(TestServer(create_app(Config(), db)))
    await client.start_server()
    try:
        r = await client.get("/peers?capability=filter")
        j = await r.json()
        assert j["capability"] == "filter"
        assert {p["ip"] for p in j["peers"]} == {"8.8.8.8", "9.9.9.9"}
        assert all(p["services_hex"] == "0x44d" and p["port"] == 12024 for p in j["peers"])
        r = await client.get("/peers?capability=dandelion")
        j = await r.json()
        assert j["capability"] == "dandelion"
        assert [p["ip"] for p in j["peers"]] == ["8.8.8.8"]
        assert len(await r.read()) < 256 * 1024
    finally:
        await client.close()


# ---------- S5, S6: defaults and the shipped config ----------

def test_api_listens_on_loopback_by_default():
    assert Config().api_host == "127.0.0.1"


def test_shipped_config_trusts_no_old_server_and_binds_loopback():
    c = load_config("config.yaml")
    assert c.api_host == "127.0.0.1"
    assert all(p["ip"] != "134.199.198.90" for p in c.static_peers)


# ---------- automated review of the first fix (2026-12-24) ----------

def test_agreement_counts_one_vote_per_netgroup():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    # three liars in ONE /16 do not outvote two honest nodes in two /16s
    got = {("5.5.0.1", 12024): b, ("5.5.0.2", 12024): b, ("5.5.0.3", 12024): b,
           ("1.1.1.1", 12024): a, ("2.2.2.2", 12024): a}
    assert agreed_headers(got, own=None) == {("1.1.1.1", 12024), ("2.2.2.2", 12024)}
    # two nodes of one /16 alone are one vote: undecided
    assert agreed_headers({("5.5.0.1", 12024): a, ("5.5.0.2", 12024): a}, own=None) is None
    # a close contest proves nothing either way
    assert agreed_headers({("1.1.1.1", 12024): a, ("2.2.2.2", 12024): a,
                           ("3.3.3.3", 12024): b, ("4.4.4.4", 12024): b}, own=None) is None


def test_parse_version_drops_impossible_services():
    from seeder.protocol import build_version_payload, parse_version_payload
    p = bytearray(build_version_payload(services=0x449))
    p[4:12] = (2 ** 63 + 0x40).to_bytes(8, "little")
    assert parse_version_payload(bytes(p))["services"] == 0x40   # only bits that exist are kept


@pytest.mark.asyncio
async def test_one_bad_result_does_not_stop_the_others(db):
    a = b"\xaa" * 32
    bad = result("7.7.7.7", a)
    bad["services"] = 2 ** 64 - 1          # as if a parser let it through
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a), "7.7.7.7": bad})
    assert {("8.8.8.8", 12024), ("9.9.9.9", 12024)} <= v


@pytest.mark.asyncio
async def test_denied_and_non_public_peers_are_never_contacted(db):
    seen = []
    c = cfg()
    c.denied_peers = ["134.199.198.90"]
    await db.add_crawl_peers([("134.199.198.90", 12024), ("172.20.0.1", 12024), ("8.8.8.8", 22), ("8.8.8.8", 12024)])

    async def fake(ip, port, magic, timeout, reference=None, **kw):
        seen.append((ip, port))
        return None

    with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
         patch("seeder.crawler.node_reference", new=AsyncMock(return_value=REF)):
        await crawl_cycle(c, db)
    assert seen == [("8.8.8.8", 12024)]


@pytest.mark.asyncio
async def test_denied_peer_is_purged_and_never_served(db):
    from seeder.crawler import purge_denied
    await _seed(db, "134.199.198.90")
    await _seed(db, "8.8.8.8")
    c = Config()
    c.denied_peers = ["134.199.198.90"]
    await purge_denied(c, db)
    cur = await db._db.execute("SELECT COUNT(*) FROM peers WHERE ip = '134.199.198.90'")
    assert (await cur.fetchone())[0] == 0
    client = TestClient(TestServer(create_app(c, db)))
    await client.start_server()
    try:
        ips = [p["ip"] for p in (await (await client.get("/peers")).json())["peers"]]
        assert ips == ["8.8.8.8"]
    finally:
        await client.close()


def test_shipped_config_denies_the_old_server():
    assert "134.199.198.90" in load_config("config.yaml").denied_peers


@pytest.mark.asyncio
async def test_netgroup_cap_does_not_underfill(db):
    # 30 good peers in one /16 rank first; 3 in other /16s must still be served
    for i in range(30):
        await _seed(db, f"5.5.{i}.1")
    for ip in ["1.1.1.1", "2.2.2.2", "3.3.3.3"]:
        await _seed(db, ip)
    c = Config()
    c.api_max_results = 5
    client = TestClient(TestServer(create_app(c, db)))
    await client.start_server()
    try:
        ips = [p["ip"] for p in (await (await client.get("/peers")).json())["peers"]]
        assert len(ips) == 5 and sum(ip.startswith("5.5.") for ip in ips) == 2
    finally:
        await client.close()


# ---------- second automated review (2026-12-24) ----------

def test_pinned_peers_anchor_the_vote():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    many_new = {(f"{i}.{i}.1.1", 12024): b for i in range(20, 30)}       # 10 fresh /16s say b
    pinned = {("1.1.1.1", 12024): a, ("2.2.2.2", 12024): a}             # two pinned /16s say a
    # the pinned majority decides, however many new nodes disagree (they cannot force a stalemate)
    assert decide_headers({**many_new, **pinned}, own=None, pinned=set(pinned)) == (None, False)  # contradiction
    # pinned peers split evenly: undecided
    split = {("1.1.1.1", 12024): a, ("2.2.2.2", 12024): b}
    assert decide_headers({**split, ("3.3.3.3", 12024): a}, own=None, pinned=set(split)) == (None, False)
    # only ONE pinned peer answered: the plain vote, which may not go against it, and is never authoritative
    one = {("1.1.1.1", 12024): a}
    assert decide_headers({**one, **many_new}, own=None, pinned={("1.1.1.1", 12024), ("2.2.2.2", 12024)}) == (None, False)
    v, auth = decide_headers({**one, ("3.3.3.3", 12024): a, ("5.5.5.5", 12024): a, ("4.4.4.4", 12024): b,
                              ("6.6.6.6", 12024): b}, own=None, pinned={("1.1.1.1", 12024)})
    assert v is None   # 3 against 2 is not twice
    v, auth = decide_headers({**one, ("3.3.3.3", 12024): a, ("5.5.5.5", 12024): a, ("4.4.4.4", 12024): b},
                             own=None, pinned={("1.1.1.1", 12024)})
    assert v == {("1.1.1.1", 12024), ("3.3.3.3", 12024), ("5.5.5.5", 12024)} and auth is False


def test_authority_needs_three_agreeing_pins_and_dead_pins_do_not_block_it():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    pins = {(f"{i}.1.1.1", 12024) for i in range(1, 17)}           # sixteen pinned /16s, most of them down
    many_new = {(f"{i}.{i}.1.1", 12024): b for i in range(40, 50)}
    # two or three pins against a crowd: a contradiction, undecided
    two = {("1.1.1.1", 12024): a, ("2.1.1.1", 12024): a}
    assert decide_headers({**two, **many_new}, own=None, pinned=pins) == (None, False)
    # nine of sixteen agree and nobody contradicts: authoritative (9 > 16 // 2)
    nine = {(f"{i}.1.1.1", 12024): a for i in range(1, 10)}
    assert decide_headers(nine, own=None, pinned=pins) == (set(nine), True)


def test_pins_a_a_b_and_a_crowd_of_b_is_undecided():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    pins = {(f"{i}.1.1.1", 12024) for i in range(1, 7)}
    got = {("1.1.1.1", 12024): a, ("2.1.1.1", 12024): a, ("3.1.1.1", 12024): b,
           **{(f"{i}.{i}.1.1", 12024): b for i in range(40, 50)}}
    assert decide_headers(got, own=None, pinned=pins) == (None, False)   # neither the pins nor the crowd


def test_authority_scales_with_the_configured_pins():
    a = b"\xaa" * 32
    pins = {(f"{i}.1.1.1", 12024) for i in range(1, 11)}           # ten pinned /16s: a majority is 6
    five = {(f"{i}.1.1.1", 12024): a for i in range(1, 6)}
    assert decide_headers(five, own=None, pinned=pins) == (set(five), False)
    six = {(f"{i}.1.1.1", 12024): a for i in range(1, 7)}
    assert decide_headers(six, own=None, pinned=pins) == (set(six), True)


@pytest.mark.asyncio
async def test_non_authoritative_decision_gives_no_failed_attempt_to_a_disagreeing_peer(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    await db.upsert_filter_peer("7.7.7.7", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a), "1.0.0.1": result("1.0.0.1", a),
                         "7.7.7.7": result("7.7.7.7", b)})
    cur = await db._db.execute("SELECT COUNT(*) FROM peer_attempts WHERE ip='7.7.7.7'")
    assert (await cur.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_pinned_majority_drops_a_disproven_peer_and_takes_it_back_when_it_matches(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    await db.upsert_filter_peer("7.7.7.7", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    c = cfg()
    c.static_peers = [{"ip": "8.8.8.8", "port": 12024}, {"ip": "9.9.9.9", "port": 12024}, {"ip": "1.0.0.1", "port": 12024}]

    async def cycle(header_of_7):
        res = {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a), "1.0.0.1": result("1.0.0.1", a),
               "7.7.7.7": result("7.7.7.7", header_of_7)}
        for ip in res:
            await db.add_crawl_peers([(ip, 12024)])
        async def fake(ip, port, magic, timeout, reference=None, **kw):
            return res[ip]
        with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
             patch("seeder.crawler.node_reference", new=AsyncMock(return_value=REF)):
            await crawl_cycle(c, db)
        return await db.get_validated_peer_set()

    assert ("7.7.7.7", 12024) not in await cycle(b)
    assert ("7.7.7.7", 12024) in await cycle(a)


@pytest.mark.asyncio
async def test_undecided_cycle_prunes_nothing(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    old = int(time.time()) - 3 * 86400
    await db.upsert_filter_peer("6.6.6.6", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", old, relay=True)
    await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", b), "6.6.6.6": None})
    cur = await db._db.execute("SELECT COUNT(*) FROM peers WHERE ip = '6.6.6.6'")
    assert (await cur.fetchone())[0] == 1


@pytest.mark.asyncio
async def test_undecided_cycle_records_nothing_and_drops_nobody(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    await db.upsert_filter_peer("8.8.8.8", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", b)})
    assert v == {("8.8.8.8", 12024)}
    cur = await db._db.execute("SELECT COUNT(*) FROM peer_attempts")
    assert (await cur.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_peer_votes_alone_never_clear_an_established_peer(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    await db.upsert_filter_peer("7.7.7.7", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a), "7.7.7.7": result("7.7.7.7", b)})
    assert ("7.7.7.7", 12024) in v       # kept: only our own node's header may clear it
    cur = await db._db.execute("SELECT success FROM peer_attempts WHERE ip='7.7.7.7'")
    assert [r[0] for r in await cur.fetchall()] == []    # and on a plain vote not even a failed attempt


@pytest.mark.asyncio
async def test_our_own_header_clears_a_disproven_peer(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    await db.upsert_filter_peer("7.7.7.7", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    v = await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "7.7.7.7": result("7.7.7.7", b)}, ref={**REF, "own_header": a})
    assert v == {("8.8.8.8", 12024)}


@pytest.mark.asyncio
async def test_ineligible_queue_rows_are_deleted(db):
    from seeder.crawler import purge_denied
    await db.add_crawl_peers([("172.20.0.1", 12024), ("8.8.8.8", 22), ("8.8.8.8", 12024), ("134.199.198.90", 12024)])
    c = cfg()
    c.denied_peers = ["134.199.198.90"]
    await purge_denied(c, db)
    cur = await db._db.execute("SELECT ip, port FROM all_peers ORDER BY ip")
    assert [tuple(r) for r in await cur.fetchall()] == [("8.8.8.8", 12024)]


# ---------- seventh automated review (2026-12-24) ----------

def test_a_full_pinned_quorum_is_not_vetoed_by_a_crowd():
    a, b = b"\xaa" * 32, b"\xbb" * 32
    pins = {(f"{i}.1.1.1", 12024) for i in range(1, 11)}
    six = {(f"{i}.1.1.1", 12024): a for i in range(1, 7)}
    crowd = {(f"{i}.{i}.1.1", 12024): b for i in range(40, 70)}
    assert decide_headers({**six, **crowd}, own=None, pinned=pins) == (set(six), True)


@pytest.mark.asyncio
async def test_a_stall_does_not_empty_the_served_list(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    pins = [("8.8.8.8", 12024), ("9.9.9.9", 12024), ("1.0.0.1", 12024), ("1.2.0.1", 12024)]   # 4 pinned /16s: quorum 3
    old = int(time.time()) - 7 * 3600                                              # older than api_max_age_hours
    for ip, _ in pins[:2]:
        await db.upsert_filter_peer(ip, 12024, 0x44d, 70019, "/DigiByte:8.26.1/", old, relay=True)
    c = cfg()
    c.static_peers = [{"ip": ip, "port": port} for ip, port in pins]
    res = {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a), "1.0.0.1": None, "1.2.0.1": None,
           **{f"{i}.{i}.1.1": result(f"{i}.{i}.1.1", b) for i in range(40, 50)}}
    for ip in res:
        await db.add_crawl_peers([(ip, 12024)])

    async def fake(ip, port, magic, timeout, reference=None, **kw):
        return res[ip]

    with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
         patch("seeder.crawler.node_reference", new=AsyncMock(return_value=REF)):
        await crawl_cycle(c, db)
    cur = await db._db.execute("SELECT COUNT(*) FROM peers WHERE ip IN ('8.8.8.8','9.9.9.9') AND last_seen > ?", (old,))
    assert (await cur.fetchone())[0] == 2


@pytest.mark.asyncio
async def test_below_authority_a_different_header_is_not_counted_but_a_laggard_is(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    for ip in ("7.7.7.7", "6.6.6.6"):
        await db.upsert_filter_peer(ip, 12024, 0x44d, 70019, "/DigiByte:8.26.1/", int(time.time()), relay=True)
    c = cfg()
    c.static_peers = [{"ip": ip, "port": 12024} for ip in ("8.8.8.8", "9.9.9.9", "1.0.0.1", "1.2.0.1", "1.3.0.1", "1.4.0.1", "1.5.0.1")]
    res = {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", a),   # 2 of 7 pins: decided, not authoritative
           "1.0.0.1": None, "1.2.0.1": None, "1.3.0.1": None, "1.4.0.1": None, "1.5.0.1": None,
           "7.7.7.7": result("7.7.7.7", b), "6.6.6.6": result("6.6.6.6", a, start_height=1000 - 50)}
    for ip in res:
        await db.add_crawl_peers([(ip, 12024)])

    async def fake(ip, port, magic, timeout, reference=None, **kw):
        return res[ip]

    with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
         patch("seeder.crawler.node_reference", new=AsyncMock(return_value=REF)):
        await crawl_cycle(c, db)
    got = {}
    for ip in ("7.7.7.7", "6.6.6.6"):
        cur = await db._db.execute("SELECT success FROM peer_attempts WHERE ip = ?", (ip,))
        got[ip] = [r[0] for r in await cur.fetchall()]
    assert got == {"7.7.7.7": [], "6.6.6.6": [0]}


@pytest.mark.asyncio
@pytest.mark.parametrize("pins", [[], ["8.8.8.8"], ["8.8.8.8", "9.9.9.9"]])   # no pin, one pin, split pins
async def test_every_kind_of_stall_keeps_known_peers_fresh(db, pins):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    old = int(time.time()) - 7 * 3600
    for ip in ("8.8.8.8", "9.9.9.9"):
        await db.upsert_filter_peer(ip, 12024, 0x44d, 70019, "/DigiByte:8.26.1/", old, relay=True)
    c = cfg()
    c.static_peers = [{"ip": ip, "port": 12024} for ip in pins]
    res = {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", b)}       # a tie: undecided
    for ip in res:
        await db.add_crawl_peers([(ip, 12024)])

    async def fake(ip, port, magic, timeout, reference=None, **kw):
        return res[ip]

    with patch("seeder.crawler.handshake_peer", new=AsyncMock(side_effect=fake)), \
         patch("seeder.crawler.node_reference", new=AsyncMock(return_value=REF)):
        await crawl_cycle(c, db)
    cur = await db._db.execute("SELECT COUNT(*) FROM peers WHERE last_seen > ?", (old,))
    assert (await cur.fetchone())[0] == 2
    cur = await db._db.execute("SELECT COUNT(*) FROM peer_attempts")
    assert (await cur.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_a_stall_keeps_a_peer_fresh_only_for_max_stall_hours_after_its_last_real_verification(db):
    a, b = b"\xaa" * 32, b"\xbb" * 32
    now = int(time.time())
    await db.upsert_filter_peer("8.8.8.8", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", now - 7 * 3600, relay=True)   # recent
    await db.upsert_filter_peer("9.9.9.9", 12024, 0x44d, 70019, "/DigiByte:8.26.1/", now - 30 * 3600, relay=True)  # too old
    await run_cycle(db, {"8.8.8.8": result("8.8.8.8", a), "9.9.9.9": result("9.9.9.9", b)})   # a tie: undecided
    cur = await db._db.execute("SELECT ip FROM peers WHERE last_seen > ? ORDER BY ip", (now - 3600,))
    assert [r[0] for r in await cur.fetchall()] == ["8.8.8.8"]
