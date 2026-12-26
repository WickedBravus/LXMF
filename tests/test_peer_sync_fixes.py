import os
import random
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

import RNS
from RNS.vendor.configobj import ConfigObj
from LXMF.LXMPeer import LXMPeer
from LXMF.LXMRouter import LXMRouter


class _FakeLink:
    def __init__(self, destination, established_callback=None, closed_callback=None):
        self.destination = destination
        self.established_callback = established_callback
        self.closed_callback = closed_callback
        self.identified = 0
        self.requests = []
        self.torn_down = False

    def identify(self, identity):
        self.identified += 1

    def get_establishment_rate(self):
        return 10000.0

    def request(self, path, data, response_callback=None, failed_callback=None):
        self.requests.append((path, data, response_callback, failed_callback))

    def teardown(self):
        self.torn_down = True


def _make_stub_router(tmpdir, static_peers=None, static_peers_in_sync_pool=False):
    router = LXMRouter.__new__(LXMRouter)
    router.identity = RNS.Identity(create_keys=True)
    router.storagepath = os.path.join(tmpdir, "lxmf")
    os.makedirs(router.storagepath, exist_ok=True)
    router.store = None
    router.propagation_node = True
    router.propagation_entries = {}
    router.peers = {}
    router.static_peers = list(static_peers or [])
    router.static_peers_in_sync_pool = bool(static_peers_in_sync_pool)
    router.max_peers = 50
    router.PN_STAMP_THROTTLE = LXMRouter.PN_STAMP_THROTTLE
    router.request_path = lambda h: None
    router.get_stamp_value = lambda tid: 24.0
    router.get_weight = lambda tid: 1.0
    router.get_size = lambda tid: 256
    return router


def _make_stub_peer(router, peer_hash, str_rate=0, alive=True, unhandled=5):
    peer = LXMPeer.__new__(LXMPeer)
    peer.router = router
    peer.destination_hash = peer_hash
    peer.identity = SimpleNamespace(hash=peer_hash)
    peer.destination = SimpleNamespace(hash=peer_hash)
    peer.alive = alive
    peer.last_heard = time.time() - 60
    peer.sync_strategy = LXMPeer.STRATEGY_PERSISTENT
    peer.peering_key = [b"\x01" * 32, 24.0]
    peer.peering_cost = 23.2
    peer.metadata = {}
    peer.next_sync_attempt = 0
    peer.last_sync_attempt = 0
    peer.sync_backoff = 0
    peer.peering_timebase = 0
    peer.link_establishment_rate = 5000
    peer.sync_transfer_rate = str_rate
    peer.propagation_transfer_limit = 256
    peer.propagation_sync_limit = 10240
    peer.propagation_stamp_cost = 16.0
    peer.propagation_stamp_cost_flexibility = 3.0
    peer.currently_transferring_messages = None
    peer.handled_messages_queue = []
    peer.unhandled_messages_queue = []
    peer.offered = 0
    peer.outgoing = 0
    peer.incoming = 0
    peer.rx_bytes = 0
    peer.tx_bytes = 0
    peer._hm_count = 0
    peer._um_count = 0
    peer._hm_counts_synced = False
    peer._um_counts_synced = False
    peer._peering_key_lock = threading.Lock()
    peer.link = None
    peer.state = LXMPeer.IDLE
    peer.last_offer = []
    peer._identify_retries = 0
    router.peers[peer_hash] = peer

    for i in range(unhandled):
        tid = f"msg-{i:04d}".encode().ljust(32, b"\x00")
        if tid not in router.propagation_entries:
            router.propagation_entries[tid] = [peer_hash, "/dev/null", time.time(), 256, [], [], 24.0]
        if peer_hash not in router.propagation_entries[tid][5]:
            router.propagation_entries[tid][5].append(peer_hash)
    return peer


class TestPeerSyncFixes(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self._prev_loglevel = RNS.loglevel
        RNS.loglevel = RNS.LOG_CRITICAL

    def tearDown(self):
        RNS.loglevel = self._prev_loglevel
        self._tmpdir.cleanup()

    def test_error_no_identity_caps_retries_tears_down_logs_warning_and_backs_off(self):
        router = _make_stub_router(self._tmpdir.name)
        peer = _make_stub_peer(router, b"\xf6" * 16, str_rate=0, alive=True, unhandled=10)
        links = []
        warnings = []

        def fake_log(msg, level=RNS.LOG_NOTICE):
            if level == RNS.LOG_WARNING:
                warnings.append(msg)

        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])), \
             mock.patch.object(RNS, "log", side_effect=fake_log):
            peer.sync()
            lk = links[-1]
            peer.link_established(lk)
            rounds = 0
            while lk.requests and rounds < 20:
                _, _, resp_cb, _ = lk.requests.pop(0)
                rounds += 1
                resp_cb(SimpleNamespace(response=LXMPeer.ERROR_NO_IDENTITY))
                if peer.state == LXMPeer.IDLE or lk.torn_down:
                    break

        expected_max = getattr(LXMPeer, "MAX_IDENTIFY_RETRIES", 2)
        self.assertEqual(rounds, expected_max + 1)
        self.assertTrue(lk.torn_down)
        self.assertIsNone(peer.link)
        self.assertEqual(peer.state, LXMPeer.IDLE)
        self.assertGreater(peer.next_sync_attempt, time.time() + LXMPeer.SYNC_BACKOFF_STEP - 5)
        self.assertTrue(any("ERROR_NO_IDENTITY" in w for w in warnings), f"Expected warning log, got {warnings}")

    def test_benign_single_error_no_identity_recovers_on_same_link(self):
        router = _make_stub_router(self._tmpdir.name)
        peer = _make_stub_peer(router, b"\xaa" * 16, str_rate=0, alive=True, unhandled=4)
        links = []

        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])):
            peer.sync()
            lk = links[-1]
            peer.link_established(lk)
            _, _, resp_cb, _ = lk.requests.pop(0)
            resp_cb(SimpleNamespace(response=LXMPeer.ERROR_NO_IDENTITY))
            self.assertEqual(len(lk.requests), 1)
            self.assertFalse(lk.torn_down)
            _, _, resp_cb2, _ = lk.requests.pop(0)
            resp_cb2(SimpleNamespace(response=False))

        self.assertEqual(len(peer.unhandled_messages), 0)
        self.assertEqual(peer.state, LXMPeer.IDLE)
        self.assertEqual(peer.next_sync_attempt, 0)

    def test_sibling_offer_and_transfer_failures_arm_backoff(self):
        for err in [
            LXMPeer.ERROR_INVALID_KEY,
            LXMPeer.ERROR_INVALID_DATA,
            LXMPeer.ERROR_INVALID_STAMP,
            "unexpected_response",
        ]:
            router = _make_stub_router(self._tmpdir.name)
            peer = _make_stub_peer(router, b"\x7c" * 16, str_rate=0, alive=True, unhandled=4)
            links = []
            with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
                 mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])):
                peer.sync()
                lk = links[-1]
                peer.link_established(lk)
                _, _, resp_cb, _ = lk.requests.pop(0)
                resp_cb(SimpleNamespace(response=err))
            self.assertTrue(lk.torn_down, f"link not torn down for {err}")
            self.assertEqual(peer.state, LXMPeer.IDLE, f"state not IDLE for {err}")
            self.assertGreater(peer.next_sync_attempt, time.time() + LXMPeer.SYNC_BACKOFF_STEP - 5, f"no backoff for {err}")

        # request_failed & resource_concluded(FAILED)
        router = _make_stub_router(self._tmpdir.name)
        peer = _make_stub_peer(router, b"\x7d" * 16, str_rate=0, alive=True, unhandled=4)
        lk = _FakeLink(peer.destination)
        peer.link = lk
        peer.state = LXMPeer.REQUEST_SENT
        peer.request_failed(SimpleNamespace())
        self.assertTrue(lk.torn_down)
        self.assertIsNone(peer.link)
        self.assertEqual(peer.state, LXMPeer.IDLE)
        self.assertGreater(peer.next_sync_attempt, time.time() + LXMPeer.SYNC_BACKOFF_STEP - 5)

        peer2 = _make_stub_peer(router, b"\x7e" * 16, str_rate=0, alive=True, unhandled=4)
        lk2 = _FakeLink(peer2.destination)
        peer2.link = lk2
        peer2.state = LXMPeer.RESOURCE_TRANSFERRING
        peer2.resource_concluded(SimpleNamespace(status=RNS.Resource.FAILED))
        self.assertTrue(lk2.torn_down)
        self.assertEqual(peer2.state, LXMPeer.IDLE)
        self.assertGreater(peer2.next_sync_attempt, time.time() + LXMPeer.SYNC_BACKOFF_STEP - 5)

    def test_alive_peer_backoff_gating_and_link_timeout_liveness(self):
        router = _make_stub_router(self._tmpdir.name)
        backed_off = _make_stub_peer(router, b"\x11" * 16, str_rate=50000, alive=True, unhandled=3)
        backed_off.next_sync_attempt = time.time() + 300
        ready = _make_stub_peer(router, b"\x22" * 16, str_rate=10000, alive=True, unhandled=3)

        picked = []
        backed_off.sync = lambda: picked.append("backed_off")
        ready.sync = lambda: picked.append("ready")
        for _ in range(30):
            router.sync_peers()
        self.assertEqual(picked.count("backed_off"), 0)
        self.assertEqual(picked.count("ready"), 30)

        # Link setup timeout marks peer alive=False when link_closed fires during LINK_ESTABLISHING
        timeout_peer = _make_stub_peer(router, b"\x33" * 16, str_rate=0, alive=True, unhandled=3)
        timeout_peer.last_heard = time.time() - 600
        links = []
        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])):
            timeout_peer.sync()
            self.assertEqual(timeout_peer.state, LXMPeer.LINK_ESTABLISHING)
            timeout_peer.link_closed(links[-1])
        self.assertFalse(timeout_peer.alive)
        self.assertEqual(timeout_peer.state, LXMPeer.IDLE)

    def test_uniform_zero_bps_sampling_and_zero_peer_pool_duplicates(self):
        # Cold boot: all 8 peers at 0 bps
        random.seed(123)
        router = _make_stub_router(self._tmpdir.name, static_peers=[b"\x01" * 16], static_peers_in_sync_pool=True)
        peers = [_make_stub_peer(router, bytes([i + 1]) * 16, str_rate=0, alive=True, unhandled=3) for i in range(8)]
        counts = {p.destination_hash: 0 for p in peers}
        for p in peers:
            p.sync = (lambda h=p.destination_hash: counts.__setitem__(h, counts[h] + 1))

        seen_pools = []
        orig_sample = random.sample

        def spy_sample(pop, k):
            res = orig_sample(pop, k)
            seen_pools.append(list(res))
            return res

        with mock.patch.object(random, "sample", side_effect=spy_sample):
            for _ in range(400):
                router.sync_peers()

        # Every 0 bps peer must be reached (zero head-of-line starvation on [0:2])
        for h, c in counts.items():
            self.assertGreater(c, 15, f"0 bps peer {h.hex()[:8]} starved: only {c} picks in 400 ticks")
        self.assertTrue(all(len(s) == len(set(s)) for s in seen_pools))

        # Direct pool uniqueness check with mixed speeds + fast static peer already in fastest_peers
        nebra_h = b"\x9d" * 16
        rome_h = b"\xa7" * 16
        router2 = _make_stub_router(self._tmpdir.name, static_peers=[nebra_h, rome_h], static_peers_in_sync_pool=True)
        _make_stub_peer(router2, nebra_h, str_rate=100000, alive=True, unhandled=3)
        _make_stub_peer(router2, b"\xbc" * 16, str_rate=80000, alive=True, unhandled=3)
        _make_stub_peer(router2, rome_h, str_rate=15000, alive=True, unhandled=3)
        _make_stub_peer(router2, b"\x7c" * 16, str_rate=0, alive=True, unhandled=3)
        _make_stub_peer(router2, b"\x4b" * 16, str_rate=0, alive=True, unhandled=3)
        # Pool size must be 5 distinct peers: [nebra, davinci] + 2 unknown + [rome] (nebra NOT duplicated!)
        observed_max_idx = []
        orig_randint = random.randint

        def spy_randint(a, b):
            observed_max_idx.append(b)
            return orig_randint(a, b)

        for p in router2.peers.values():
            p.sync = lambda: None
        with mock.patch.object(random, "randint", side_effect=spy_randint):
            for _ in range(25):
                router2.sync_peers()
        # len(peer_pool) - 1 == 4 (5 unique entries, never 6)
        self.assertTrue(all(m == 4 for m in observed_max_idx), f"Expected pool size 5 (max_idx=4), saw {set(observed_max_idx)}")

    def test_static_peers_in_sync_pool_flag_off_and_on(self):
        nebra_h = b"\x9d" * 16
        rome_h = b"\xa7" * 16

        def run_with_flag(flag_val):
            random.seed(42)
            rt = _make_stub_router(self._tmpdir.name, static_peers=[nebra_h, rome_h], static_peers_in_sync_pool=flag_val)
            _make_stub_peer(rt, nebra_h, str_rate=107770, alive=True, unhandled=5)
            _make_stub_peer(rt, b"\xbc" * 16, str_rate=76710, alive=True, unhandled=5)
            _make_stub_peer(rt, b"\xcd" * 16, str_rate=34380, alive=True, unhandled=5)
            _make_stub_peer(rt, b"\xef" * 16, str_rate=16750, alive=True, unhandled=5)
            _make_stub_peer(rt, rome_h, str_rate=15820, alive=True, unhandled=5)
            _make_stub_peer(rt, b"\x7c" * 16, str_rate=0, alive=True, unhandled=5)
            _make_stub_peer(rt, b"\x4b" * 16, str_rate=0, alive=True, unhandled=5)
            counts = {h: 0 for h in rt.peers}
            for h, p in rt.peers.items():
                p.sync = (lambda ph=h: counts.__setitem__(ph, counts[ph] + 1))
            for _ in range(200):
                rt.sync_peers()
            return counts

        off_counts = run_with_flag(False)
        on_counts = run_with_flag(True)
        # OFF: exact upstream parity (Rome ranked #5 excluded while top-2 are waiting)
        self.assertEqual(off_counts[rome_h], 0)
        # ON: Rome included fairly without starving discovered Davinci (#2)
        self.assertGreater(on_counts[rome_h], 20)
        self.assertGreater(on_counts[b"\xbc" * 16], 20)
        # Nebra (#1 + static) is NOT double-weighted vs Rome (#5 + static) or Davinci (#2)
        self.assertLess(abs(on_counts[nebra_h] - on_counts[rome_h]), 25)

    def test_lxmd_config_parses_static_peers_in_sync_pool(self):
        from LXMF.Utilities import lxmd as lxmd_util

        prev_cfg = lxmd_util.lxmd_config
        prev_active = dict(lxmd_util.active_configuration)
        prev_ignored = lxmd_util.ignoredpath
        had_allowed = hasattr(lxmd_util, "allowedpath")
        prev_allowed = getattr(lxmd_util, "allowedpath", None)
        try:
            lxmd_util.ignoredpath = os.path.join(self._tmpdir.name, "ignored")
            lxmd_util.allowedpath = os.path.join(self._tmpdir.name, "allowed")

            lxmd_util.lxmd_config = ConfigObj(["[propagation]", "enable_node = yes"])
            lxmd_util.apply_config()
            self.assertFalse(lxmd_util.active_configuration["static_peers_in_sync_pool"])

            lxmd_util.lxmd_config = ConfigObj(["[propagation]", "enable_node = yes", "static_peers_in_sync_pool = yes"])
            lxmd_util.apply_config()
            self.assertTrue(lxmd_util.active_configuration["static_peers_in_sync_pool"])
        finally:
            lxmd_util.lxmd_config = prev_cfg
            lxmd_util.active_configuration = prev_active
            lxmd_util.ignoredpath = prev_ignored
            if had_allowed:
                lxmd_util.allowedpath = prev_allowed
            else:
                delattr(lxmd_util, "allowedpath")

        self.assertIn("static_peers_in_sync_pool", lxmd_util.__default_lxmd_config__)
        self.assertFalse(LXMRouter.STATIC_PEERS_IN_SYNC_POOL)

    def test_error_invalid_key_caps_retries_unpeers_discovered_and_cools_down(self):
        import RNS.Stamps as Stamps
        import LXMF.LXStamper as LXStamper
        from LXMF.LXMF import PN_META_IMPL_NAME, PN_META_VERSION

        router = _make_stub_router(self._tmpdir.name)
        router.max_peering_cost = 24.0
        router.default_sync_strategy = LXMPeer.STRATEGY_PERSISTENT

        peer_id = RNS.Identity(create_keys=True)
        peer_hash = RNS.Destination.hash_from_name_and_identity("lxmf.propagation", peer_id)
        key_material = peer_id.hash + router.identity.hash

        # Simulate legacy lxmd 1.2.1 peer that only validates 25-round expanded workblocks
        def legacy_121_validate(peering_id, peering_key, target_cost):
            wb = Stamps.stamp_workblock(peering_id, expand_rounds=LXStamper.WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY)
            return Stamps.stamp_valid(peering_key, target_cost, wb)

        meta_121 = {PN_META_IMPL_NAME: b"lxmd", PN_META_VERSION: b"1.2.1"}
        with mock.patch.object(RNS.Identity, "recall", return_value=peer_id):
            router.peer(peer_hash, int(time.time()), 256, 10240, 16.0, 3.0, 4.0, meta_121)

        peer = router.peers[peer_hash]
        tid = b"\xab" * 32
        router.propagation_entries[tid] = [peer_hash, "/dev/null", time.time(), 256, [], [peer_hash], 24.0, 4096]

        key_gens = 0
        orig_gen = peer.generate_peering_key

        def tracked_gen():
            nonlocal key_gens
            key_gens += 1
            return orig_gen()

        peer.generate_peering_key = tracked_gen
        links = []
        warnings = []

        def fake_log(msg, level=RNS.LOG_NOTICE):
            if level == RNS.LOG_WARNING:
                warnings.append(msg)

        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS.Identity, "recall", return_value=peer_id), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])), \
             mock.patch.object(RNS, "log", side_effect=fake_log):
            for _ in range(5):
                if peer_hash not in router.peers:
                    break
                peer.next_sync_attempt = 0
                if not peer.peering_key_ready():
                    peer.generate_peering_key()
                peer.sync()
                lk = links[-1]
                peer.link_established(lk)
                _, offer, resp_cb, _ = lk.requests.pop(0)
                ok = legacy_121_validate(key_material, offer[0], 4.0)
                self.assertFalse(ok)
                resp_cb(SimpleNamespace(response=LXMPeer.ERROR_INVALID_KEY))

        # Capped at MAX_INVALID_KEY_RETRIES (2): unpeered and slot freed, not looping 5x
        self.assertEqual(key_gens, LXMPeer.MAX_INVALID_KEY_RETRIES)
        self.assertNotIn(peer_hash, router.peers)
        self.assertTrue(any("ERROR_INVALID_KEY" in w for w in warnings), f"Expected warning, got {warnings}")

        # Re-announcing unchanged 1.2.1 metadata/cost stays cooled down (autopeer skips it)
        with mock.patch.object(RNS.Identity, "recall", return_value=peer_id):
            router.peer(peer_hash, int(time.time()) + 60, 256, 10240, 16.0, 3.0, 4.0, meta_121)
        self.assertNotIn(peer_hash, router.peers)

        # Upgrading peer metadata (e.g. 1.2.1 -> 1.3.2) clears cooldown immediately
        meta_132 = {PN_META_IMPL_NAME: b"lxmd", PN_META_VERSION: b"1.3.2"}
        with mock.patch.object(RNS.Identity, "recall", return_value=peer_id):
            router.peer(peer_hash, int(time.time()) + 120, 256, 10240, 16.0, 3.0, 4.0, meta_132)
        self.assertIn(peer_hash, router.peers)

    def test_error_invalid_key_cooldown_bounded_and_expires(self):
        router = _make_stub_router(self._tmpdir.name)
        router.max_peering_cost = 24.0
        router.default_sync_strategy = LXMPeer.STRATEGY_PERSISTENT

        # Verify bounded LRU eviction at INVALID_KEY_COOLDOWN_MAX
        for i in range(LXMRouter.INVALID_KEY_COOLDOWN_MAX + 15):
            h = i.to_bytes(16, "big")
            router.note_invalid_key_peer(h, {1: b"1.2.1"}, 18.0)
        self.assertEqual(len(router.invalid_key_cooldown), LXMRouter.INVALID_KEY_COOLDOWN_MAX)
        self.assertNotIn((0).to_bytes(16, "big"), router.invalid_key_cooldown)

        # Verify natural expiry clears entry
        h_exp = b"\xee" * 16
        router.note_invalid_key_peer(h_exp, {1: b"1.2.1"}, 18.0)
        self.assertTrue(router._is_invalid_key_cooled_down(h_exp, {1: b"1.2.1"}, 18.0))
        router.invalid_key_cooldown[h_exp] = (time.time() - 1, {1: b"1.2.1"}, 18.0)
        self.assertFalse(router._is_invalid_key_cooled_down(h_exp, {1: b"1.2.1"}, 18.0))
        self.assertNotIn(h_exp, router.invalid_key_cooldown)

    def test_error_invalid_key_static_peer_exponential_backoff_and_benign_recovery(self):
        static_h = b"\x55" * 16
        router = _make_stub_router(self._tmpdir.name, static_peers=[static_h])
        router.max_peering_cost = 24.0
        peer = _make_stub_peer(router, static_h, str_rate=0, alive=True, unhandled=4)
        peer.peering_cost = 18.0
        peer.metadata = {1: b"1.2.1"}
        links = []

        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])):
            delays = []
            for _ in range(3):
                peer.next_sync_attempt = 0
                peer.peering_key = [b"\x01" * 32, 24.0]
                peer.sync()
                lk = links[-1]
                peer.link_established(lk)
                _, _, resp_cb, _ = lk.requests.pop(0)
                t0 = time.time()
                resp_cb(SimpleNamespace(response=LXMPeer.ERROR_INVALID_KEY))
                delays.append(peer.next_sync_attempt - t0)

        # Static peer stays peered, with escalating backoff (12m -> 24m -> 48m)
        self.assertIn(static_h, router.peers)
        self.assertAlmostEqual(delays[0], LXMPeer.SYNC_BACKOFF_STEP, delta=5)
        self.assertAlmostEqual(delays[1], LXMPeer.SYNC_BACKOFF_STEP * 2, delta=5)
        self.assertAlmostEqual(delays[2], LXMPeer.SYNC_BACKOFF_STEP * 4, delta=5)

        # Unchanged periodic announce does NOT wipe static peer's invalid-key backoff
        saved_next = peer.next_sync_attempt
        router.peer(static_h, int(time.time()) + 10, 256, 10240, 16.0, 3.0, 18.0, {1: b"1.2.1"})
        self.assertEqual(peer.next_sync_attempt, saved_next)

        # Config/version change resets _invalid_key_retries and clears backoff
        router.peer(static_h, int(time.time()) + 20, 256, 10240, 16.0, 3.0, 18.0, {1: b"1.3.2"})
        self.assertEqual(peer._invalid_key_retries, 0)
        self.assertEqual(peer.next_sync_attempt, 0)

        # Benign single ERROR_INVALID_KEY followed by accepted offer resets retry counter
        peer2 = _make_stub_peer(router, b"\x66" * 16, str_rate=0, alive=True, unhandled=4)
        with mock.patch.object(RNS.Transport, "has_path", return_value=True), \
             mock.patch.object(RNS, "Link", side_effect=lambda d, established_callback=None, closed_callback=None: (links.append(_FakeLink(d, established_callback, closed_callback)) or links[-1])):
            peer2.sync()
            lk = links[-1]
            peer2.link_established(lk)
            _, _, cb1, _ = lk.requests.pop(0)
            cb1(SimpleNamespace(response=LXMPeer.ERROR_INVALID_KEY))
            self.assertEqual(peer2._invalid_key_retries, 1)
            self.assertIn(peer2.destination_hash, router.peers)

            peer2.next_sync_attempt = 0
            peer2.peering_key = [b"\x02" * 32, 24.0]
            peer2.sync()
            lk2 = links[-1]
            peer2.link_established(lk2)
            _, _, cb2, _ = lk2.requests.pop(0)
            cb2(SimpleNamespace(response=False))
            self.assertEqual(peer2._invalid_key_retries, 0)

    def test_message_storage_size_and_clean_message_store_concurrent_mutation_safe(self):
        import sys

        prev_interval = sys.getswitchinterval()
        sys.setswitchinterval(0.0001)
        try:
            router = _make_stub_router(self._tmpdir.name)
            router.message_storage_limit = 64 * 1000 * 1000
            now = time.time()
            for i in range(8000):
                tid = i.to_bytes(32, "big")
                fp = os.path.join(self._tmpdir.name, f"{tid.hex()}_{now}_24.0")
                router.propagation_entries[tid] = [b"\x00" * 16, fp, now, 512, [], [], 24.0, 4096]

            stop = threading.Event()
            errors = []

            def writer():
                n = 8000
                while not stop.is_set() and n < 24000:
                    tid = n.to_bytes(32, "big")
                    fp = os.path.join(self._tmpdir.name, f"{tid.hex()}_{now}_24.0")
                    router.propagation_entries[tid] = [b"\x00" * 16, fp, now, 512, [], [], 24.0, 4096]
                    n += 1

            t = threading.Thread(target=writer, daemon=True)
            t.start()
            try:
                for _ in range(30):
                    sz = router.message_storage_size()
                    self.assertGreater(sz, 0)
                router.clean_message_store()
            except RuntimeError as e:
                errors.append(str(e))
            finally:
                stop.set()
                t.join(timeout=2)

            self.assertEqual(errors, [], f"Unexpected concurrent mutation RuntimeError: {errors}")
        finally:
            sys.setswitchinterval(prev_interval)


if __name__ == "__main__":
    unittest.main()
