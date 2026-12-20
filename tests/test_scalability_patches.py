import io
import os
import stat
import tempfile
import threading
import time
import unittest
from collections import OrderedDict
from unittest import mock

import RNS
import RNS.vendor.umsgpack as msgpack

import LXMF
import LXMF.LXStamper as LXStamper
from LXMF.Handlers import LXMFDeliveryAnnounceHandler, LXMFPropagationAnnounceHandler
from LXMF.LXMessage import LXMessage
from LXMF.LXMPeer import LXMPeer
from LXMF.LXMRouter import LXMRouter


def _make_stub_router(
    tmpdir,
    filter_wan=False,
    local_interest_path=None,
    local_interest_ttl_days=None,
    filter_wan_exempt_static_peers=True,
    filter_wan_fail_closed=True,
):
    """Build an LXMRouter instance without starting live RNS network threads."""
    router = LXMRouter.__new__(LXMRouter)
    router.identity = RNS.Identity(create_keys=True)
    router.storagepath = os.path.join(tmpdir, "lxmf")
    router.messagepath = os.path.join(router.storagepath, "messagestore")
    router.ratchetpath = os.path.join(router.storagepath, "ratchets")
    os.makedirs(router.messagepath, exist_ok=True)
    os.makedirs(router.ratchetpath, exist_ok=True)
    router.store = None
    router.propagation_node = True
    router.propagation_entries = {}
    router.peers = {}
    router.static_peers = []
    router.prioritised_list = []
    router.delivery_destinations = {}
    router.allowed_list = []
    router.auth_required = False
    router.from_static_only = False
    router.autopeer = False
    router.autopeer_maxdepth = 1
    router.propagation_sequential_validation = True
    router.propagation_static_peer_sequential = False
    router.propagation_max_inbound_syncs = 3
    router.propagation_stamp_cost = 16.0
    router.propagation_stamp_cost_flexibility = 3.0
    router.peering_cost = 18.0
    router.pn_stamp_throttle = 180
    router.throttled_peers = {}
    router.accepted_offer_links = {}
    router.accepted_offer_links_lock = threading.Lock()
    router.validated_peer_links = {}
    router.sequential_validation_lock = threading.Lock()
    router.validating_pn_stamps_from = {}
    router.locally_delivered_transient_ids = {}
    router.locally_processed_transient_ids = {}
    router.delivered_transient_ids_lock = threading.Lock()
    router.processed_transient_ids_lock = threading.Lock()
    router.peer_distribution_queue = []
    router.client_propagation_messages_received = 0
    router.unpeered_propagation_incoming = 0
    router.unpeered_propagation_rx_bytes = 0
    router.message_storage_limit = None
    router.filter_wan_inbound_by_local_interest = filter_wan
    router.filter_wan_exempt_static_peers = bool(filter_wan_exempt_static_peers)
    router.filter_wan_fail_closed = bool(filter_wan_fail_closed)
    router.local_interest_ttl = (
        LXMRouter.LOCAL_INTEREST_TTL
        if local_interest_ttl_days is None
        else max(1.0, float(local_interest_ttl_days)) * 24 * 60 * 60
    )
    router.local_interest_path = local_interest_path
    router.inbound_filter_lru_lock = threading.Lock()
    router.invalid_stamp_ids = OrderedDict()
    router.filtered_nonlocal_ids = OrderedDict()
    router.local_interest_lock = threading.Lock()
    router.local_interest_destinations = OrderedDict()
    router.local_propagation_peers_lock = threading.Lock()
    router.local_propagation_peers = OrderedDict()
    router._interface_mode_cache_lock = threading.Lock()
    router._interface_mode_cache = {}
    router._interface_mode_cache_updated = 0.0
    router._interface_mode_miss_refresh_at = 0.0
    router._has_online_boundary_interface = True
    router.enqueue_peer_distribution = lambda tid, from_peer: router.peer_distribution_queue.append((tid, from_peer))
    router._load_local_interest()
    return router


def _make_raw_pn_message(dest_hash, body_len=200, stamp_bytes=None):
    assert len(dest_hash) == LXMessage.DESTINATION_LENGTH
    # Ensure len(lxm_data) > LXMessage.LXMF_OVERHEAD (112)
    lxm_data = dest_hash + os.urandom(max(LXMessage.LXMF_OVERHEAD + 16, body_len))
    stamp = stamp_bytes if stamp_bytes is not None else (b"\x00" * LXStamper.STAMP_SIZE)
    raw = lxm_data + stamp
    tid = RNS.Identity.full_hash(lxm_data)
    return raw, lxm_data, tid, stamp


class _FakeLink:
    def __init__(self, link_id, remote_identity):
        self.link_id = link_id
        self._remote_identity = remote_identity
        self.torn_down = False

    def get_remote_identity(self):
        return self._remote_identity

    def teardown(self):
        self.torn_down = True


class _FakeResource:
    def __init__(self, payload_obj, link):
        self.status = RNS.Resource.COMPLETE
        self.data = io.BytesIO(msgpack.packb(payload_obj))
        self.link = link


class TestScalabilityPatches(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. Physical block storage accounting (entry[7] vs logical entry[3])
    # ------------------------------------------------------------------
    def test_physical_block_accounting_vs_logical_wire_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp)
            dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            _, lxm_data, tid, stamp = _make_raw_pn_message(dest, body_len=250)

            # Force a known physical allocation of 8 * 512 = 4096 bytes while logical size < 500 bytes
            fake_stat = mock.MagicMock(st_size=len(lxm_data) + len(stamp), st_blocks=8)
            with mock.patch("os.stat", return_value=fake_stat):
                ok = router.lxmf_propagation(lxm_data, stamp_value=20.0, stamp_data=stamp)
                self.assertTrue(ok)

            entry = router.propagation_entries[tid]
            logical_len = len(lxm_data) + len(stamp)
            self.assertEqual(len(entry), 8)
            self.assertEqual(entry[3], logical_len)
            self.assertEqual(entry[7], 4096)
            # Wire size helper MUST still return logical bytes for LXMPeer.sync()
            self.assertEqual(router.get_size(tid), logical_len)
            # Storage accounting and weight MUST use physical entry[7]
            self.assertEqual(router.message_storage_size(), 4096)
            self.assertGreaterEqual(router.get_weight(tid), 4096.0)

            # Verify clean_message_store() evicts using physical entry[7]
            _, lxm_data2, tid2, stamp2 = _make_raw_pn_message(dest, body_len=250)
            with mock.patch("os.stat", return_value=fake_stat):
                router.lxmf_propagation(lxm_data2, stamp_value=20.0, stamp_data=stamp2)
            self.assertEqual(router.message_storage_size(), 8192)
            # Set limit to 5000 bytes (5 KB): logical total is ~600 bytes (< 5000),
            # physical total is 8192 bytes (> 5000), so exactly 1 entry (4096B) must be evicted!
            router.message_storage_limit = 5000
            router.clean_message_store()
            self.assertEqual(len(router.propagation_entries), 1)
            self.assertEqual(router.message_storage_size(), 4096)

            # Verify enable_propagation() re-indexing also computes entry[7] = st_blocks * 512
            remaining_tid = next(iter(router.propagation_entries.keys()))
            remaining_path = router.propagation_entries[remaining_tid][1]
            self.assertTrue(os.path.isfile(remaining_path))
            st_real = os.stat(remaining_path)
            expected_alloc = st_real.st_blocks * 512 if getattr(st_real, "st_blocks", 0) > 0 else st_real.st_size
            # Re-simulate the enable_propagation stat line
            self.assertEqual(router._allocated_file_bytes(remaining_path), expected_alloc)
            self.assertGreaterEqual(expected_alloc, st_real.st_size)

    # ------------------------------------------------------------------
    # 2. Split LRUs + Sequential & Pooled Chunked Invalid-Stamp Abort
    # ------------------------------------------------------------------
    def test_invalid_stamp_lru_skips_reoffered_hashes_and_sequential_abort(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp)
            dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            # Create 25 invalid messages (high target cost=240 guarantees rejection without heavy PoW)
            items = [_make_raw_pn_message(dest) for _ in range(25)]
            raw_list = [x[0] for x in items]
            tids = [x[2] for x in items]

            # Sequential validation (len=25 <= 256) with max_consecutive_invalid=10
            validated, invalid_ids = LXStamper.validate_pn_stamps(
                raw_list,
                target_cost=240,
                max_consecutive_invalid=10,
                return_invalid_ids=True,
            )
            self.assertEqual(validated, [])
            # MUST contain ONLY the 10 actually-checked invalid IDs, NEVER the unvalidated 15-item tail
            self.assertEqual(len(invalid_ids), 10)
            self.assertEqual(invalid_ids, tids[:10])

            # Backwards-compatible 2-arg call returns list directly
            legacy_res = LXStamper.validate_pn_stamps(raw_list[:3], target_cost=240)
            self.assertIsInstance(legacy_res, list)
            self.assertEqual(legacy_res, [])

            # Record invalid IDs into router LRU and verify offer_request() skips them in O(1)
            for inv_tid in invalid_ids:
                router._remember_invalid_stamp(inv_tid)
            # Also record a filtered_nonlocal_id
            router._remember_filtered_nonlocal(tids[10], dest)

            remote_id = RNS.Identity(create_keys=True)
            with mock.patch.object(LXStamper, "validate_peering_key", return_value=True):
                resp = router.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"fake_key", tids[:12]],
                    request_id=b"req1",
                    link_id=b"link1",
                    remote_identity=remote_id,
                    requested_at=time.time(),
                )
            # tids[0..9] are in invalid_stamp_ids, tids[10] in filtered_nonlocal_ids -> ONLY tids[11] wanted!
            self.assertEqual(resp, [tids[11]])

    def test_pooled_chunked_abort_uses_single_pool_and_excludes_unvalidated_tail(self):
        dest = os.urandom(LXMessage.DESTINATION_LENGTH)
        # 300 > PN_VALIDATION_POOL_MIN_SIZE (256) -> triggers pooled path
        items = [_make_raw_pn_message(dest) for _ in range(300)]
        raw_list = [x[0] for x in items]
        tids = [x[2] for x in items]

        pool_creations = []
        starmap_chunk_sizes = []

        class _MockPool:
            def __init__(self, procs):
                pool_creations.append(procs)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def starmap(self, fn, iterable):
                args = list(iterable)
                starmap_chunk_sizes.append(len(args))
                # All invalid (None, None, None, None)
                return [(None, None, None, None) for _ in args]

        fake_ctx = mock.MagicMock()
        fake_ctx.Pool.side_effect = _MockPool

        with mock.patch("multiprocessing.get_context", return_value=fake_ctx), \
             mock.patch.object(RNS.vendor.platformutils, "is_android", return_value=False):
            validated, invalid_ids = LXStamper.validate_pn_stamps(
                raw_list,
                target_cost=240,
                max_consecutive_invalid=10,
                return_invalid_ids=True,
            )

        self.assertEqual(validated, [])
        # Opened ONE pool, ran ONLY chunk 1 (64 items), aborted before chunks 2..5!
        self.assertEqual(len(pool_creations), 1)
        self.assertEqual(starmap_chunk_sizes, [64])
        self.assertEqual(len(invalid_ids), 64)
        self.assertEqual(invalid_ids, tids[:64])

    # ------------------------------------------------------------------
    # 3. Interface-Aware WAN Drop-Before-Stamp Filter + Persistent Interest
    # ------------------------------------------------------------------
    def test_wan_boundary_filter_drops_nonlocal_without_false_throttle_and_persists(self):
        with tempfile.TemporaryDirectory() as tmp:
            li_path = os.path.join(tmp, "local_interest")
            router = _make_stub_router(tmp, filter_wan=True, local_interest_path=li_path)

            local_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            nonlocal_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            router.prioritise(local_dest)

            # Peer identity & destination
            peer_id = RNS.Identity(create_keys=True)
            peer_dest_hash = RNS.Destination.hash(peer_id, LXMF.APP_NAME, "propagation")
            peer = LXMPeer(router, peer_dest_hash)
            peer.alive = False
            peer.sync_backoff = 120
            peer.next_sync_attempt = time.time() + 120
            router.peers[peer_dest_hash] = peer

            # Mock RNS interface resolution: peer is on MODE_BOUNDARY
            fake_rns = mock.MagicMock()
            fake_rns.get_next_hop_if_name.return_value = "TCPInterface[RMAP World/rmap.world:4242]"
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "TCPInterface[RMAP World/rmap.world:4242]", "mode": RNS.Interfaces.Interface.Interface.MODE_BOUNDARY},
                    {"name": "AutoInterfacePeer[wlan0/fe80::1]", "mode": RNS.Interfaces.Interface.Interface.MODE_INTERNAL},
                ]
            }

            raw_nonlocal, _, tid_nonlocal, _ = _make_raw_pn_message(nonlocal_dest)
            raw_local, lxm_local, tid_local, stamp_local = _make_raw_pn_message(local_dest)

            # Case A: 100% filtered batch from MODE_BOUNDARY peer -> LXStamper NOT called, NO throttle, liveness updated!
            link_a = _FakeLink(b"linkA", peer_id)
            router.validated_peer_links[b"linkA"] = True
            res_a = _FakeResource([time.time(), [raw_nonlocal]], link_a)

            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns), \
                 mock.patch.object(LXStamper, "validate_pn_stamps") as mock_val:
                router.propagation_resource_concluded(res_a)
                mock_val.assert_not_called()

            self.assertFalse(link_a.torn_down)
            self.assertNotIn(peer_dest_hash, router.throttled_peers)
            self.assertEqual(router.validating_pn_stamps_from, {})
            self.assertIn(tid_nonlocal, router.filtered_nonlocal_ids)
            self.assertEqual(router.filtered_nonlocal_ids[tid_nonlocal], nonlocal_dest)
            # Inbound liveness updated even on 100% filtered batch!
            self.assertTrue(peer.alive)
            self.assertEqual(peer.sync_backoff, 0)
            self.assertEqual(peer.next_sync_attempt, 0)

            # Case B: Mixed batch (1 non-local + 1 local) -> only local passed to LXStamper, 0 false invalid count
            link_b = _FakeLink(b"linkB", peer_id)
            router.validated_peer_links[b"linkB"] = True
            res_b = _FakeResource([time.time(), [raw_nonlocal, raw_local]], link_b)

            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns), \
                 mock.patch.object(LXStamper, "validate_pn_stamps", return_value=([[tid_local, lxm_local, 20.0, stamp_local]], [])) as mock_val:
                router.propagation_resource_concluded(res_b)
                mock_val.assert_called_once()
                passed_msgs = mock_val.call_args[0][0]
                self.assertEqual(passed_msgs, [raw_local])

            self.assertFalse(link_b.torn_down)
            self.assertNotIn(peer_dest_hash, router.throttled_peers)
            self.assertIn(tid_local, router.propagation_entries)

            # Case C: Non-peer client deposit (link NOT in validated_peer_links) MUST pass unfiltered
            client_id = RNS.Identity(create_keys=True)
            link_c = _FakeLink(b"linkC", client_id)
            res_c = _FakeResource([time.time(), [raw_nonlocal]], link_c)
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns), \
                 mock.patch.object(LXStamper, "validate_pn_stamps", return_value=([], [])) as mock_val:
                router.propagation_resource_concluded(res_c)
                mock_val.assert_called_once()
                self.assertEqual(mock_val.call_args[0][0], [raw_nonlocal])

            # Case D: MODE_INTERNAL peer sync MUST pass unfiltered
            fake_rns.get_next_hop_if_name.return_value = "AutoInterfacePeer[wlan0/fe80::1]"
            link_d = _FakeLink(b"linkD", peer_id)
            router.validated_peer_links[b"linkD"] = True
            res_d = _FakeResource([time.time(), [raw_nonlocal]], link_d)
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns), \
                 mock.patch.object(LXStamper, "validate_pn_stamps", return_value=([], [])) as mock_val:
                router.propagation_resource_concluded(res_d)
                mock_val.assert_called_once()
                self.assertEqual(mock_val.call_args[0][0], [raw_nonlocal])

            # Case E: New local user entering local interest pops matching filtered_nonlocal_ids & persists 0600
            self.assertIn(tid_nonlocal, router.filtered_nonlocal_ids)
            router.register_local_interest(nonlocal_dest)
            self.assertNotIn(tid_nonlocal, router.filtered_nonlocal_ids)
            self.assertTrue(os.path.isfile(li_path))
            self.assertEqual(stat.S_IMODE(os.stat(li_path).st_mode), 0o600)

            # Verify persistence across router restart
            router2 = _make_stub_router(tmp, filter_wan=True, local_interest_path=li_path)
            self.assertTrue(router2.is_local_interest(nonlocal_dest))

            # Verify Source #2 (message_get_request) registers fetching client's delivery hash
            fetch_id = RNS.Identity(create_keys=True)
            fetch_dest_hash = RNS.Destination.hash(fetch_id, LXMF.APP_NAME, "delivery")
            self.assertFalse(router2.is_local_interest(fetch_dest_hash))
            router2.message_get_request("/get", [None, None], b"r1", fetch_id, time.time())
            self.assertTrue(router2.is_local_interest(fetch_dest_hash))

    def test_delivery_announce_source3_checks_hops_before_rpc_and_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp, filter_wan=True)
            handler = LXMFDeliveryAnnounceHandler(router)
            router.pending_outbound = []
            router.update_stamp_cost = lambda dh, sc: None

            far_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            wan_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            none_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            err_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            lora_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            shared_dest = os.urandom(LXMessage.DESTINATION_LENGTH)

            fake_rns = mock.MagicMock()
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "TCPInterface[RMAP]", "mode": RNS.Interfaces.Interface.Interface.MODE_BOUNDARY},
                    {"name": "UDPInterface[LoRa]", "mode": RNS.Interfaces.Interface.Interface.MODE_INTERNAL},
                ]
            }

            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                # 1. hops > 2 -> ZERO RPC calls!
                with mock.patch.object(RNS.Transport, "hops_to", return_value=3):
                    handler.received_announce(far_dest, None, None)
                fake_rns.get_next_hop_if_name.assert_not_called()
                self.assertFalse(router.is_local_interest(far_dest))

                # 2. hops <= 2 on MODE_BOUNDARY -> FAIL CLOSED
                fake_rns.get_next_hop_if_name.return_value = "TCPInterface[RMAP]"
                with mock.patch.object(RNS.Transport, "hops_to", return_value=2):
                    handler.received_announce(wan_dest, None, None)
                self.assertFalse(router.is_local_interest(wan_dest))

                # 3. hops <= 2 with "None" -> FAIL CLOSED
                fake_rns.get_next_hop_if_name.return_value = "None"
                with mock.patch.object(RNS.Transport, "hops_to", return_value=1):
                    handler.received_announce(none_dest, None, None)
                self.assertFalse(router.is_local_interest(none_dest))

                # 4. hops <= 2 with RPC exception -> FAIL CLOSED
                fake_rns.get_next_hop_if_name.side_effect = RuntimeError("rpc down")
                with mock.patch.object(RNS.Transport, "hops_to", return_value=1):
                    handler.received_announce(err_dest, None, None)
                self.assertFalse(router.is_local_interest(err_dest))

                # 5. hops <= 2 on MODE_INTERNAL -> ADDED
                fake_rns.get_next_hop_if_name.side_effect = None
                fake_rns.get_next_hop_if_name.return_value = "UDPInterface[LoRa]"
                with mock.patch.object(RNS.Transport, "hops_to", return_value=1):
                    handler.received_announce(lora_dest, None, None)
                self.assertTrue(router.is_local_interest(lora_dest))

                # 6. hops == 0 on LocalInterface[...] -> ADDED
                fake_rns.get_next_hop_if_name.return_value = "LocalInterface[rns/default]"
                with mock.patch.object(RNS.Transport, "hops_to", return_value=0):
                    handler.received_announce(shared_dest, None, None)
                self.assertTrue(router.is_local_interest(shared_dest))

    # ------------------------------------------------------------------
    # 4. Upstream Linear Backoff Preserved + Throttle-Safe Liveness (14b)
    # ------------------------------------------------------------------
    def test_linear_backoff_preserved_and_throttle_safe_inbound_liveness(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp)
            router.request_path = mock.MagicMock(return_value=True)
            peer_id = RNS.Identity(create_keys=True)
            peer_hash = RNS.Destination.hash(peer_id, LXMF.APP_NAME, "propagation")
            peer = LXMPeer(router, peer_hash)
            peer.propagation_stamp_cost = 16.0
            peer.propagation_stamp_cost_flexibility = 3.0
            peer.peering_cost = 18.0
            peer.peering_key = [b"k" * 32, 18.0]
            router.peers[peer_hash] = peer

            # Verify Patch 14a capped backoff helpers are removed and upstream linear step (12*60) is preserved
            self.assertFalse(hasattr(LXMPeer, "SYNC_BACKOFF_STEPS"))
            self.assertFalse(hasattr(LXMPeer, "_next_backoff"))
            self.assertEqual(LXMPeer.SYNC_BACKOFF_STEP, 12 * 60)

            # Two consecutive unanswered path requests advance backoff linearly (720 -> 1440, no 720s cap)
            with mock.patch.object(RNS.Transport, "has_path", return_value=False), \
                 mock.patch("time.sleep", return_value=None):
                peer.sync()
                self.assertEqual(peer.sync_backoff, LXMPeer.SYNC_BACKOFF_STEP)
                peer.next_sync_attempt = time.time() - 1
                peer.sync()
                self.assertEqual(peer.sync_backoff, 2 * LXMPeer.SYNC_BACKOFF_STEP)

            # Inbound /offer resets sync_backoff > 0 failure backoff
            peer.alive = False
            peer.next_sync_attempt = time.time() + 1440
            with mock.patch.object(LXStamper, "validate_peering_key", return_value=True):
                router.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"k", []],
                    request_id=b"r2",
                    link_id=b"l2",
                    remote_identity=peer_id,
                    requested_at=time.time(),
                )
            self.assertTrue(peer.alive)
            self.assertEqual(peer.sync_backoff, 0)
            self.assertEqual(peer.next_sync_attempt, 0)

            # Active remote ERROR_THROTTLED window (sync_backoff == 0, next_sync_attempt > now) MUST be preserved!
            throttle_until = time.time() + 300
            peer.alive = False
            peer.sync_backoff = 0
            peer.next_sync_attempt = throttle_until
            with mock.patch.object(LXStamper, "validate_peering_key", return_value=True):
                router.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"k", []],
                    request_id=b"r3",
                    link_id=b"l3",
                    remote_identity=peer_id,
                    requested_at=time.time(),
                )
            self.assertTrue(peer.alive)
            self.assertEqual(peer.sync_backoff, 0)
            self.assertEqual(peer.next_sync_attempt, throttle_until)


    def test_peer_serialization_unchanged_and_local_interest_writes_only_on_mutation(self):
        with tempfile.TemporaryDirectory() as td:
            # 1. Verify LXMPeer.to_bytes() / from_bytes() has zero schema/key changes
            dest_hash = b"\x55" * 16
            router = _make_stub_router(td)
            peer = LXMPeer(router, dest_hash, sync_strategy=LXMPeer.STRATEGY_PERSISTENT)
            peer.alive = True
            peer.last_heard = 123456.0
            peer.sync_backoff = 360
            raw = peer.to_bytes()
            restored = LXMPeer.from_bytes(raw, router)
            self.assertEqual(restored.destination_hash, dest_hash)
            self.assertEqual(restored.sync_backoff, 0)  # stock from_bytes does not persist transient backoff

            # 2. Verify local_interest_path is written atomically ONLY on membership mutation
            li_path = os.path.join(td, "local_interest")
            r = _make_stub_router(td, filter_wan=True, local_interest_path=li_path)
            save_calls = []
            orig_save = r._save_local_interest_unlocked
            def spy_save():
                save_calls.append(1)
                return orig_save()
            r._save_local_interest_unlocked = spy_save

            d1 = b"\xaa" * 16
            # First insert mutates membership -> 1 atomic write (0600)
            r.register_local_interest(d1)
            self.assertEqual(len(save_calls), 1)
            self.assertEqual(os.stat(li_path).st_mode & 0o777, 0o600)

            # Re-registering existing destination only refreshes in-memory TTL -> ZERO disk writes
            r.register_local_interest(d1)
            r.register_local_interest(d1)
            self.assertEqual(len(save_calls), 1)

            # New destination mutates membership -> 2nd atomic write
            d2 = b"\xbb" * 16
            r.register_local_interest(d2)
            self.assertEqual(len(save_calls), 2)


    # ------------------------------------------------------------------
    # 5. Patch 17: Static peers exempt from WAN local_interest filter
    #    (both inbound resource ingestion and filtered_nonlocal_ids /offer skip)
    # ------------------------------------------------------------------
    def test_static_peer_exempt_from_wan_local_interest_filter_and_nonlocal_lru(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp, filter_wan=True)

            static_peer_id = RNS.Identity(create_keys=True)
            static_peer_hash = RNS.Destination.hash(static_peer_id, LXMF.APP_NAME, "propagation")
            router.static_peers.append(static_peer_hash)
            static_peer = LXMPeer(router, static_peer_hash)
            router.peers[static_peer_hash] = static_peer

            random_wan_id = RNS.Identity(create_keys=True)
            random_wan_hash = RNS.Destination.hash(random_wan_id, LXMF.APP_NAME, "propagation")

            # Recipient NOT in local_interest
            remote_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            raw_msg, lxm_data, tid, stamp = _make_raw_pn_message(remote_dest, body_len=240)

            def fake_validate(messages, min_cost, max_consecutive_invalid=None, return_invalid_ids=False):
                valid = []
                for m in messages:
                    lxm_part = m[:-LXStamper.STAMP_SIZE]
                    st_part = m[-LXStamper.STAMP_SIZE:]
                    valid.append([RNS.Identity.full_hash(lxm_part), lxm_part, 20.0, st_part])
                return (valid, []) if return_invalid_ids else valid

            # Both peers arrive over MODE_BOUNDARY (or fail-closed unknown path)
            with mock.patch.object(router, "_is_boundary_peer", return_value=True),                  mock.patch.object(LXStamper, "validate_pn_stamps", side_effect=fake_validate),                  mock.patch.object(LXStamper, "validate_peering_key", return_value=True):

                # 1. Random WAN peer sends non-local message first -> MUST be filtered & cached in filtered_nonlocal_ids
                wan_link = _FakeLink(b"wan_link_1", random_wan_id)
                router.validated_peer_links[wan_link.link_id] = True
                router.accepted_offer_links[wan_link.link_id] = router.OFFER_TRANSFERRING
                router.propagation_resource_concluded(_FakeResource([time.time(), [raw_msg]], wan_link))

                self.assertNotIn(tid, router.propagation_entries)
                self.assertIn(tid, router.filtered_nonlocal_ids)

                # Random WAN peer re-offering the same message -> still skipped via filtered_nonlocal_ids
                wan_offer_resp = router.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"key", [tid]],
                    request_id=b"req_wan",
                    link_id=b"wan_link_2",
                    remote_identity=random_wan_id,
                    requested_at=time.time(),
                )
                self.assertIs(wan_offer_resp, False)

                # 2. Pinned static_peer offers the SAME message -> MUST be accepted despite filtered_nonlocal_ids!
                static_offer_resp = router.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"key", [tid]],
                    request_id=b"req_static",
                    link_id=b"static_link_1",
                    remote_identity=static_peer_id,
                    requested_at=time.time(),
                )
                self.assertIs(static_offer_resp, True)

                # 3. Pinned static_peer delivers the message over MODE_BOUNDARY -> MUST be stored, NOT filtered!
                static_link = _FakeLink(b"static_link_1", static_peer_id)
                router.validated_peer_links[static_link.link_id] = True
                router.accepted_offer_links[static_link.link_id] = router.OFFER_TRANSFERRING
                router.propagation_resource_concluded(_FakeResource([time.time(), [raw_msg]], static_link))

                self.assertIn(tid, router.propagation_entries)
                self.assertEqual(static_peer.incoming, 1)

    # ------------------------------------------------------------------
    # 6. Patch 18: Cold-boot static_peers deadlock fix
    #    - sync_peers() never skips static_peers when last_heard == 0 (or > MAX_UNREACHABLE)
    #    - LXMPeer.sync() retries request_path() with upstream linear SYNC_BACKOFF_STEP when stamp costs unknown
    #    - Non-static peers > MAX_UNREACHABLE are still culled as before
    # ------------------------------------------------------------------
    def test_cold_boot_static_peer_deadlock_recovery_and_backoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp)
            router.max_peering_cost = 24.0
            router.request_path = mock.MagicMock(return_value=True)

            static_id = RNS.Identity(create_keys=True)
            static_hash = RNS.Destination.hash(static_id, LXMF.APP_NAME, "propagation")
            router.static_peers.append(static_hash)
            static_peer = LXMPeer(router, static_hash)
            self.assertEqual(static_peer.last_heard, 0)
            self.assertIsNone(static_peer.propagation_stamp_cost)
            self.assertIsNone(static_peer.peering_cost)
            router.peers[static_hash] = static_peer

            # Stale discovered (non-static) peer older than MAX_UNREACHABLE must still be culled
            stale_id = RNS.Identity(create_keys=True)
            stale_hash = RNS.Destination.hash(stale_id, LXMF.APP_NAME, "propagation")
            stale_peer = LXMPeer(router, stale_hash)
            stale_peer.last_heard = time.time() - (LXMPeer.MAX_UNREACHABLE + 60)
            router.peers[stale_hash] = stale_peer

            # 1. Cold-boot static peer with 0 messages and last_heard == 0 -> sync_peers() MUST select it,
            #    trigger request_path(), apply upstream linear backoff (720s), and NOT touch last_sync_attempt.
            t0 = time.time()
            router.sync_peers()

            self.assertNotIn(stale_hash, router.peers)
            self.assertIn(static_hash, router.peers)
            router.request_path.assert_called_once_with(static_hash)
            self.assertEqual(static_peer.sync_backoff, LXMPeer.SYNC_BACKOFF_STEP)
            self.assertGreaterEqual(static_peer.next_sync_attempt, t0 + LXMPeer.SYNC_BACKOFF_STEP - 1)
            self.assertEqual(static_peer.last_sync_attempt, 0)

            # 2. Immediate second sync_peers() tick while in backoff -> MUST NOT spam request_path()
            router.sync_peers()
            self.assertEqual(router.request_path.call_count, 1)

            # 3. After backoff expires (still unresolved) -> retries request_path() and advances backoff linearly to 1440s
            static_peer.next_sync_attempt = time.time() - 1
            router.sync_peers()
            self.assertEqual(router.request_path.call_count, 2)
            self.assertEqual(static_peer.sync_backoff, 2 * LXMPeer.SYNC_BACKOFF_STEP)

            # 4. Once Path Response / announce populates peering config via router.peer(),
            #    last_heard > 0, alive = True, backoff resets to 0, and 0 unhandled msgs triggers no further requests.
            with mock.patch.object(RNS.Identity, "recall", return_value=static_id):
                router.peer(
                    destination_hash=static_hash,
                    timestamp=int(time.time()),
                    propagation_transfer_limit=128,
                    propagation_sync_limit=512,
                    propagation_stamp_cost=22.5,
                    propagation_stamp_cost_flexibility=3.0,
                    peering_cost=23.2,
                    metadata={},
                )
            self.assertTrue(static_peer.alive)
            self.assertGreater(static_peer.last_heard, 0)
            self.assertEqual(static_peer.sync_backoff, 0)
            self.assertEqual(static_peer.next_sync_attempt, 0)

            router.sync_peers()
            self.assertEqual(router.request_path.call_count, 2)

            # 5. Established static peer whose last_heard is > MAX_UNREACHABLE ago with an unhandled message
            #    MUST NOT be culled or skipped by sync_peers().
            static_peer.last_heard = time.time() - (LXMPeer.MAX_UNREACHABLE + 600)
            static_peer.alive = False
            static_peer.next_sync_attempt = 0
            dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            _, lxm_data, tid, stamp = _make_raw_pn_message(dest, body_len=200)
            router.propagation_entries[tid] = [dest, "/dev/null", time.time(), len(lxm_data), [], [static_hash], 22.5, 4096]
            static_peer._um_counts_synced = False
            with mock.patch.object(static_peer, "sync") as spy_sync:
                router.sync_peers()
                spy_sync.assert_called_once()
            self.assertIn(static_hash, router.peers)

    # ------------------------------------------------------------------
    # 7. Patch 19 (#15a): Grid-down WAN-offline bypass, server-interface
    #    clients==0 handling, cold-boot cache refresh, and RPC guardrail
    # ------------------------------------------------------------------
    def test_grid_down_wan_offline_bypass_server_clients_and_rpc_guardrail(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp, filter_wan=True)
            unknown_peer = os.urandom(LXMessage.DESTINATION_LENGTH)
            MODE_BOUNDARY = RNS.Interfaces.Interface.Interface.MODE_BOUNDARY
            MODE_INTERNAL = RNS.Interfaces.Interface.Interface.MODE_INTERNAL

            fake_rns = mock.MagicMock()
            fake_rns.get_next_hop_if_name.return_value = None

            # 1. Cold-boot RPC failure (None or exception) -> MUST stay fail-closed (True), never open floodgates!
            fake_rns.get_interface_stats.return_value = None
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertTrue(router._is_boundary_peer(unknown_peer))

            fake_rns.get_interface_stats.side_effect = RuntimeError("rnsd ipc hiccup")
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertTrue(router._is_boundary_peer(unknown_peer))
            fake_rns.get_interface_stats.side_effect = None

            # 2. Cold-boot grid-down: boundary TCPClient offline + TCPServerInterface & BackboneInterface
            #    listening with clients==0 -> zero online boundary interfaces -> bypass returns False!
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "UDPInterface[RustLoRaPrimary]", "type": "UDPInterface", "mode": MODE_INTERNAL, "status": True, "clients": None},
                    {"name": "TCPInterface[PublicWAN]", "type": "TCPClientInterface", "mode": MODE_BOUNDARY, "status": False, "clients": None},
                    {"name": "TCPServerInterface[BoundSrv]", "type": "TCPServerInterface", "mode": MODE_BOUNDARY, "status": True, "clients": 0},
                    {"name": "BackboneInterface[BoundBB]", "type": "BackboneInterface", "mode": MODE_BOUNDARY, "status": True, "clients": 0},
                ]
            }
            self.assertEqual(router._interface_mode_cache_updated, 0.0)
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertFalse(router._is_boundary_peer(unknown_peer))
            self.assertGreater(router._interface_mode_cache_updated, 0.0)
            self.assertFalse(router._has_online_boundary_interface)

            # 3. Boundary TCPServerInterface with clients > 0 -> WAN is online -> fail-closed (True)!
            router._interface_mode_cache_updated = 0.0
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "TCPServerInterface[BoundSrv]", "type": "TCPServerInterface", "mode": MODE_BOUNDARY, "status": True, "clients": 1},
                ]
            }
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertTrue(router._is_boundary_peer(unknown_peer))
            self.assertTrue(router._has_online_boundary_interface)

            # 4. Transient RPC hiccup while WAN was online MUST preserve last known True (stay fail-closed)!
            router._interface_mode_cache_updated = time.time() - (router.INTERFACE_MODE_CACHE_TTL + 5)
            fake_rns.get_interface_stats.return_value = None
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertTrue(router._is_boundary_peer(unknown_peer))
            self.assertTrue(router._has_online_boundary_interface)

            # 5. Boundary TCPClientInterface online -> fail-closed (True)
            router._interface_mode_cache_updated = 0.0
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "TCPInterface[PublicWAN]", "type": "TCPClientInterface", "mode": MODE_BOUNDARY, "status": True, "clients": None},
                ]
            }
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertTrue(router._is_boundary_peer(unknown_peer))

    # ------------------------------------------------------------------
    # 8. Patch 19 (#15b): Bounded 512-entry LRU of local non-boundary
    #    propagation peers (announce -> path cull -> boundary override)
    # ------------------------------------------------------------------
    def test_local_propagation_peer_lru_announce_cull_boundary_evict_and_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            router = _make_stub_router(tmp, filter_wan=True)
            handler = LXMFPropagationAnnounceHandler(router)
            router.get_outbound_propagation_node = lambda: None

            MODE_BOUNDARY = RNS.Interfaces.Interface.Interface.MODE_BOUNDARY
            MODE_INTERNAL = RNS.Interfaces.Interface.Interface.MODE_INTERNAL

            local_peer_hash = os.urandom(LXMessage.DESTINATION_LENGTH)
            app_data = msgpack.packb([
                False,
                int(time.time()),
                True,
                256,
                10240,
                [16, 3, 18],
                {LXMF.PN_META_IMPL_NAME: b"LXMF", LXMF.PN_META_VERSION: b"1.3.2"},
            ])

            fake_rns = mock.MagicMock()
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "UDPInterface[RustLoRaPrimary]", "type": "UDPInterface", "mode": MODE_INTERNAL, "status": True, "clients": None},
                    {"name": "TCPInterface[PublicWAN]", "type": "TCPClientInterface", "mode": MODE_BOUNDARY, "status": True, "clients": None},
                ]
            }

            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                # 1. Peer announces over local non-boundary interface -> remembered in local_propagation_peers
                fake_rns.get_next_hop_if_name.return_value = "UDPInterface[RustLoRaPrimary]"
                handler.received_announce(local_peer_hash, None, app_data, b"pkt1", False)
                self.assertIn(local_peer_hash, router.local_propagation_peers)

                # 2. Path is later culled (if_name is None) while WAN hub IS online -> still treated as local (False)!
                fake_rns.get_next_hop_if_name.return_value = None
                self.assertFalse(router._is_boundary_peer(local_peer_hash))

                # 3. Peer is later heard on MODE_BOUNDARY -> evicted from local_propagation_peers!
                fake_rns.get_next_hop_if_name.return_value = "TCPInterface[PublicWAN]"
                handler.received_announce(local_peer_hash, None, app_data, b"pkt2", False)
                self.assertNotIn(local_peer_hash, router.local_propagation_peers)

                # 4. If culled again after boundary override -> fails closed (True)!
                fake_rns.get_next_hop_if_name.return_value = None
                self.assertTrue(router._is_boundary_peer(local_peer_hash))

                # 5. Bounded cap at LOCAL_PROPAGATION_PEERS_MAX (512)
                fake_rns.get_next_hop_if_name.return_value = "UDPInterface[RustLoRaPrimary]"
                peers_seq = [os.urandom(LXMessage.DESTINATION_LENGTH) for _ in range(router.LOCAL_PROPAGATION_PEERS_MAX + 25)]
                for ph in peers_seq:
                    router.note_propagation_announce_peer(ph)
                self.assertEqual(len(router.local_propagation_peers), router.LOCAL_PROPAGATION_PEERS_MAX)
                self.assertNotIn(peers_seq[0], router.local_propagation_peers)
                self.assertIn(peers_seq[-1], router.local_propagation_peers)

    # ------------------------------------------------------------------
    # 9. Patch 19: Behavioral config keys (local_interest_ttl_days,
    #    filter_wan_exempt_static_peers, filter_wan_fail_closed) + lxmd
    # ------------------------------------------------------------------
    def test_wan_filter_config_keys_and_lxmd_apply_config(self):
        from RNS.vendor.configobj import ConfigObj
        import LXMF.Utilities.lxmd as lxmd_mod

        with tempfile.TemporaryDirectory() as tmp:
            # 1. Default local_interest_ttl_days = 180 -> 45-day go-bag entry is VALID, 181-day entry EXPIRES
            router_default = _make_stub_router(tmp, filter_wan=True)
            self.assertEqual(router_default.local_interest_ttl, 180 * 24 * 60 * 60)
            gobag_45d = os.urandom(LXMessage.DESTINATION_LENGTH)
            gobag_181d = os.urandom(LXMessage.DESTINATION_LENGTH)
            router_default.local_interest_destinations[gobag_45d] = time.time() - (45 * 86400)
            router_default.local_interest_destinations[gobag_181d] = time.time() - (181 * 86400)
            self.assertTrue(router_default.is_local_interest(gobag_45d))
            self.assertFalse(router_default.is_local_interest(gobag_181d))

            # Custom short TTL = 7 days -> 8-day entry expires
            router_7d = _make_stub_router(tmp, filter_wan=True, local_interest_ttl_days=7)
            gobag_8d = os.urandom(LXMessage.DESTINATION_LENGTH)
            router_7d.local_interest_destinations[gobag_8d] = time.time() - (8 * 86400)
            self.assertFalse(router_7d.is_local_interest(gobag_8d))

            # 2. filter_wan_fail_closed = False -> unknown peer with WAN online fails open (False)
            router_open = _make_stub_router(tmp, filter_wan=True, filter_wan_fail_closed=False)
            fake_rns = mock.MagicMock()
            fake_rns.get_next_hop_if_name.return_value = None
            fake_rns.get_interface_stats.return_value = {
                "interfaces": [
                    {"name": "TCPInterface[PublicWAN]", "type": "TCPClientInterface", "mode": RNS.Interfaces.Interface.Interface.MODE_BOUNDARY, "status": True, "clients": None},
                ]
            }
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns):
                self.assertFalse(router_open._is_boundary_peer(os.urandom(LXMessage.DESTINATION_LENGTH)))

            # 3. filter_wan_exempt_static_peers = False -> static_peer IS filtered at both resource & /offer stages
            router_strict = _make_stub_router(tmp, filter_wan=True, filter_wan_exempt_static_peers=False)
            static_id = RNS.Identity(create_keys=True)
            static_hash = RNS.Destination.hash(static_id, LXMF.APP_NAME, "propagation")
            router_strict.static_peers.append(static_hash)
            router_strict.peers[static_hash] = LXMPeer(router_strict, static_hash)

            stranger_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            raw_msg, _, tid, _ = _make_raw_pn_message(stranger_dest, body_len=240)
            link = _FakeLink(b"strict_static_link", static_id)
            router_strict.validated_peer_links[link.link_id] = True
            router_strict.accepted_offer_links[link.link_id] = router_strict.OFFER_TRANSFERRING

            with mock.patch.object(router_strict, "_is_boundary_peer", return_value=True), \
                 mock.patch.object(LXStamper, "validate_pn_stamps") as mock_val, \
                 mock.patch.object(LXStamper, "validate_peering_key", return_value=True):
                router_strict.propagation_resource_concluded(_FakeResource([time.time(), [raw_msg]], link))
                mock_val.assert_not_called()
                self.assertIn(tid, router_strict.filtered_nonlocal_ids)
                self.assertNotIn(tid, router_strict.propagation_entries)

                # Subsequent /offer from same static_peer MUST also skip via filtered_nonlocal_ids!
                offer_resp = router_strict.offer_request(
                    LXMPeer.OFFER_REQUEST_PATH,
                    [b"key", [tid]],
                    request_id=b"req_strict",
                    link_id=b"strict_link_2",
                    remote_identity=static_id,
                    requested_at=time.time(),
                )
                self.assertIs(offer_resp, False)

            # 4. Verify lxmd.apply_config() parses defaults and explicit overrides cleanly
            cfg_path = os.path.join(tmp, "lxmd.cfg")
            with open(cfg_path, "w") as fh:
                fh.write(
                    "[propagation]\n"
                    "enable_node = yes\n"
                    "filter_wan_inbound_by_local_interest = yes\n"
                    "local_interest_ttl_days = 120\n"
                    "filter_wan_exempt_static_peers = no\n"
                    "filter_wan_fail_closed = no\n"
                )
            old_cfg = getattr(lxmd_mod, "lxmd_config", None)
            old_active = getattr(lxmd_mod, "active_configuration", None)
            old_ign = getattr(lxmd_mod, "ignoredpath", None)
            old_allowed = getattr(lxmd_mod, "allowedpath", None)
            try:
                lxmd_mod.ignoredpath = os.path.join(tmp, "ignored")
                lxmd_mod.allowedpath = os.path.join(tmp, "allowed")
                lxmd_mod.lxmd_config = ConfigObj(cfg_path)
                lxmd_mod.apply_config()
                self.assertTrue(lxmd_mod.active_configuration["filter_wan_inbound_by_local_interest"])
                self.assertEqual(lxmd_mod.active_configuration["local_interest_ttl_days"], 120.0)
                self.assertFalse(lxmd_mod.active_configuration["filter_wan_exempt_static_peers"])
                self.assertFalse(lxmd_mod.active_configuration["filter_wan_fail_closed"])

                # Defaults when omitted
                with open(cfg_path, "w") as fh:
                    fh.write("[propagation]\nenable_node = yes\n")
                lxmd_mod.lxmd_config = ConfigObj(cfg_path)
                lxmd_mod.apply_config()
                self.assertFalse(lxmd_mod.active_configuration["filter_wan_inbound_by_local_interest"])
                self.assertEqual(lxmd_mod.active_configuration["local_interest_ttl_days"], 180.0)
                self.assertTrue(lxmd_mod.active_configuration["filter_wan_exempt_static_peers"])
                self.assertTrue(lxmd_mod.active_configuration["filter_wan_fail_closed"])
            finally:
                lxmd_mod.lxmd_config = old_cfg
                lxmd_mod.active_configuration = old_active
                lxmd_mod.ignoredpath = old_ign
                lxmd_mod.allowedpath = old_allowed

    # ------------------------------------------------------------------
    # 10. Patch 20: Configurable propagation_link_cost (default 0.0) and
    #     delivery_link_cost (default 3.25), clamping, and lxmd config
    # ------------------------------------------------------------------
    def test_link_cost_defaults_overrides_and_lxmd_apply_config(self):
        from RNS.vendor.configobj import ConfigObj
        import LXMF.Utilities.lxmd as lxmd_mod

        self.assertEqual(LXMRouter.PROPAGATION_LINK_COST, 0.0)
        self.assertEqual(LXMRouter.DELIVERY_LINK_COST, 3.25)

        with tempfile.TemporaryDirectory() as tmp:
            # 1. Default LXMRouter.__init__ sets propagation_link_cost=0.0, delivery_link_cost=3.25
            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=mock.MagicMock()):
                r_def = LXMRouter(storagepath=os.path.join(tmp, "def"))
                self.assertEqual(r_def.propagation_link_cost, 0.0)
                self.assertEqual(r_def.delivery_link_cost, 3.25)

                # Explicit overrides + negative clamping
                r_ovr = LXMRouter(storagepath=os.path.join(tmp, "ovr"), propagation_link_cost=3.25, delivery_link_cost=5.5)
                self.assertEqual(r_ovr.propagation_link_cost, 3.25)
                self.assertEqual(r_ovr.delivery_link_cost, 5.5)

                r_neg = LXMRouter(storagepath=os.path.join(tmp, "neg"), propagation_link_cost=-4.0, delivery_link_cost=-1.5)
                self.assertEqual(r_neg.propagation_link_cost, 0.0)
                self.assertEqual(r_neg.delivery_link_cost, 0.0)

                # Verify register_delivery_identity() and enable_propagation() apply the configured costs
                with mock.patch.object(RNS, "Destination") as mock_dest_cls, \
                     mock.patch.object(RNS.Transport, "register_announce_handler"):
                    deliv_dest = mock.MagicMock()
                    deliv_dest.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    prop_dest = mock.MagicMock()
                    prop_dest.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    ctrl_dest = mock.MagicMock()
                    ctrl_dest.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    mock_dest_cls.side_effect = [deliv_dest, prop_dest, ctrl_dest]

                    r_def.register_delivery_identity(RNS.Identity(create_keys=True))
                    deliv_dest.set_link_cost.assert_called_once_with(3.25)

                    with mock.patch.object(r_def, "announce_propagation_node"):
                        r_def.enable_propagation()
                    prop_dest.set_link_cost.assert_called_once_with(0.0)

                    # Override path
                    deliv_dest2 = mock.MagicMock()
                    deliv_dest2.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    prop_dest2 = mock.MagicMock()
                    prop_dest2.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    ctrl_dest2 = mock.MagicMock()
                    ctrl_dest2.hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                    mock_dest_cls.side_effect = [deliv_dest2, prop_dest2, ctrl_dest2]

                    r_ovr.register_delivery_identity(RNS.Identity(create_keys=True))
                    deliv_dest2.set_link_cost.assert_called_once_with(5.5)

                    with mock.patch.object(r_ovr, "announce_propagation_node"):
                        r_ovr.enable_propagation()
                    prop_dest2.set_link_cost.assert_called_once_with(3.25)

            # 2. Verify lxmd.apply_config() parses defaults, explicit overrides, and negative clamping
            cfg_path = os.path.join(tmp, "lxmd_lc.cfg")
            old_cfg = getattr(lxmd_mod, "lxmd_config", None)
            old_active = getattr(lxmd_mod, "active_configuration", None)
            old_ign = getattr(lxmd_mod, "ignoredpath", None)
            old_allowed = getattr(lxmd_mod, "allowedpath", None)
            try:
                lxmd_mod.ignoredpath = os.path.join(tmp, "ignored")
                lxmd_mod.allowedpath = os.path.join(tmp, "allowed")

                # Omitted -> defaults (0.0 / 3.25)
                with open(cfg_path, "w") as fh:
                    fh.write("[lxmf]\n[propagation]\nenable_node = yes\n")
                lxmd_mod.lxmd_config = ConfigObj(cfg_path)
                lxmd_mod.apply_config()
                self.assertEqual(lxmd_mod.active_configuration["propagation_link_cost"], 0.0)
                self.assertEqual(lxmd_mod.active_configuration["delivery_link_cost"], 3.25)

                # Explicit overrides
                with open(cfg_path, "w") as fh:
                    fh.write(
                        "[lxmf]\n"
                        "delivery_link_cost = 4.5\n"
                        "[propagation]\n"
                        "enable_node = yes\n"
                        "propagation_link_cost = 3.25\n"
                    )
                lxmd_mod.lxmd_config = ConfigObj(cfg_path)
                lxmd_mod.apply_config()
                self.assertEqual(lxmd_mod.active_configuration["propagation_link_cost"], 3.25)
                self.assertEqual(lxmd_mod.active_configuration["delivery_link_cost"], 4.5)

                # Negative values clamped to 0.0
                with open(cfg_path, "w") as fh:
                    fh.write(
                        "[lxmf]\n"
                        "delivery_link_cost = -2.0\n"
                        "[propagation]\n"
                        "enable_node = yes\n"
                        "propagation_link_cost = -3.25\n"
                    )
                lxmd_mod.lxmd_config = ConfigObj(cfg_path)
                lxmd_mod.apply_config()
                self.assertEqual(lxmd_mod.active_configuration["propagation_link_cost"], 0.0)
                self.assertEqual(lxmd_mod.active_configuration["delivery_link_cost"], 0.0)
            finally:
                lxmd_mod.lxmd_config = old_cfg
                lxmd_mod.active_configuration = old_active
                lxmd_mod.ignoredpath = old_ign
                lxmd_mod.allowedpath = old_allowed

    # ------------------------------------------------------------------
    # 11. Zero-overhead opt-in guarantee: when filter_wan_inbound_by_local_interest=False,
    #     zero disk I/O (~/.lxmd/local_interest) and zero extra rnsd IPC calls occur
    # ------------------------------------------------------------------
    def test_wan_filter_disabled_zero_disk_writes_and_zero_rnsd_ipc(self):
        with tempfile.TemporaryDirectory() as tmp:
            # 1. Pre-existing local_interest file must NOT be read when filter is disabled
            existing_li = os.path.join(tmp, "existing_local_interest")
            pre_dest = os.urandom(LXMessage.DESTINATION_LENGTH)
            with open(existing_li, "wb") as fh:
                fh.write(msgpack.packb({pre_dest: time.time()}))

            router_with_existing = _make_stub_router(tmp, filter_wan=False, local_interest_path=existing_li)
            self.assertEqual(len(router_with_existing.local_interest_destinations), 0)

            # 2. Fresh path: delivery announce, propagation announce, and /get sync must perform
            #    ZERO disk writes and ZERO rnsd IPC calls when filter_wan_inbound_by_local_interest=False
            fresh_li = os.path.join(tmp, "fresh_local_interest")
            router = _make_stub_router(tmp, filter_wan=False, local_interest_path=fresh_li)
            router.pending_outbound = []
            router.update_stamp_cost = lambda dh, sc: None
            router.get_outbound_propagation_node = lambda: None

            delivery_handler = LXMFDeliveryAnnounceHandler(router)
            prop_handler = LXMFPropagationAnnounceHandler(router)

            fake_rns = mock.MagicMock()
            app_data = msgpack.packb([
                False,
                int(time.time()),
                True,
                256,
                10240,
                [16, 3, 18],
                {LXMF.PN_META_IMPL_NAME: b"LXMF", LXMF.PN_META_VERSION: b"1.3.2"},
            ])

            with mock.patch.object(RNS.Reticulum, "get_instance", return_value=fake_rns) as mock_get_inst, \
                 mock.patch.object(RNS.Transport, "hops_to", return_value=1):
                # Delivery announce (direct + via handler)
                d_hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                self.assertFalse(router.note_delivery_announce_interest(d_hash))
                delivery_handler.received_announce(d_hash, None, None)

                # Propagation announce (direct + via handler)
                p_hash = os.urandom(LXMessage.DESTINATION_LENGTH)
                self.assertFalse(router.note_propagation_announce_peer(p_hash))
                prop_handler.received_announce(p_hash, None, app_data, b"pkt_off", False)

                # Client /get request
                client_id = RNS.Identity(create_keys=True)
                res = router.message_get_request("/get", [None, None], b"req_off", client_id, time.time())
                self.assertEqual(res, [])

            mock_get_inst.assert_not_called()
            fake_rns.get_next_hop_if_name.assert_not_called()
            fake_rns.get_interface_stats.assert_not_called()
            self.assertFalse(os.path.exists(fresh_li))
            self.assertEqual(len(router.local_interest_destinations), 0)
            self.assertEqual(len(router.local_propagation_peers), 0)


if __name__ == "__main__":
    unittest.main()
