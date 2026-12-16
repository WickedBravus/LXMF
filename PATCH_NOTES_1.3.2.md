# LXMF 1.3.2 Fork Technical Audit & Patch Notes

**Upstream Base:** `markqvist/LXMF` `v1.3.2` (`15ca16fc37e7992cbc6c18cc936479befebad91c`)  
**Patched Fork HEAD:** `WickedBravus/LXMF` `master` (`3702d187c7abbeade13d3447a80621bb020905b3`)  
**Total Footprint:** **3 files changed, 99 insertions(+), 21 deletions(-)**  
**Wire Compatibility:** 100% protocol-compatible with stock LXMF 1.3.2 and Reticulum (`RNS`) peers; zero new dependencies.

---

## Executive Summary

During multi-node field operation of LXMF 1.3.2 Propagation Nodes across constrained Raspberry Pi hardware (Lisbon + Rome nodes peered statically and via autopeering over LoRa and `rmap.world:4242`), we encountered recurring peer wedging, silent sync deadlocks after cold boots, false `Unreachable` states, bypassed `max_inbound_syncs` limits, memory leaks in link tracking, and asymmetric routing blackholes after upstream WAN TCP disconnects.

Tracing live `lxmd` logs, `lxmd --peers` snapshots, and `LXMPeer.py` / `LXMRouter.py` source code uncovered **9 distinct bugs in upstream LXMF 1.3.2** plus **1 operational enhancement** (`SIGHUP` zero-downtime re-announce).

| # | Category | Summary | File(s) | Commit |
|---|---|---|---|---|
| **1** | Concurrency / Accounting | Reference-count concurrent PN stamp validation jobs instead of overwriting a single timestamp | `LXMF/LXMRouter.py` | `1a5f238` |
| **2** | Rate Limiting / DoS Guard | Record accept-all offers (`return True`) in `accepted_offer_links` so `max_inbound_syncs` is enforced | `LXMF/LXMRouter.py` | `1a5f238` |
| **3** | Access Control | Enforce `from_static_only` before throttle/busy checks so non-static peers receive `ERROR_NO_ACCESS` | `LXMF/LXMRouter.py` | `1a5f238` |
| **4** | State Machine / Link Leak | Tear down `self.link`, reset `self.state = IDLE`, and handle all error codes in `offer_response()` | `LXMF/LXMPeer.py` | `1a5f238` |
| **5** | Peer Liveness / CLI UX | Update `last_sync_attempt` only when a sync actually starts; clear backoff on manual `lxmd --sync` | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `1a5f238` |
| **6** | Crash Fix | Add missing `return` after aborting in `resource_concluded()` when transfer list is `None` | `LXMF/LXMPeer.py` | `1a5f238` |
| **7** | Input Validation | Fix boolean logic bugs (`and` vs `or`, `type(data[0] == float)`) in inbound msgpack payload checks | `LXMF/LXMRouter.py` | `1a5f238` |
| **8** | Memory Leak | Evict inactive inbound link IDs from `validated_peer_links` during `clean_links()` | `LXMF/LXMRouter.py` | `1a5f238` |
| **9** | Cold-Boot Sync Deadlock | Fix `self.destination == None` deadlock after identity recall + `peer in self.static_peers` type mismatch | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `2d380b3` |
| **10** | Operational Feature | Thread-safe POSIX `SIGHUP` handler in `lxmd` for zero-downtime delivery + propagation re-announce | `LXMF/Utilities/lxmd.py` | `3702d18` |

---

## Detailed Change Breakdown

### Bug 1 — Concurrent PN Stamp Validation Tracking Clobber (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMRouter.offer_request()` (~L2625) and `LXMRouter.propagation_resource_concluded()` (~L2751–2775)

#### Root Cause
`self.validating_pn_stamps_from` mapped `remote_hash -> time.time()`. When `propagation_static_peer_sequential = False` (default) allowed two sync transfers from the same static peer to overlap, the second transfer overwrote the single dictionary entry. When the first job finished, `self.validating_pn_stamps_from.pop(remote_hash)` removed the entry while the second job was still validating — allowing other peers to bypass sequential stamp validation and causing the second job's `finally` block to raise `KeyError` (`Failed to remove PN stamp validation job from sequential tracking`).

#### Exact Change
```python
# Before
self.validating_pn_stamps_from[remote_hash] = time.time()
...
try: self.validating_pn_stamps_from.pop(remote_hash)
except Exception as e: RNS.log(...)

# After
self.validating_pn_stamps_from[remote_hash] = self.validating_pn_stamps_from.get(remote_hash, 0) + 1
...
if remote_hash in self.validating_pn_stamps_from:
    self.validating_pn_stamps_from[remote_hash] -= 1
    if self.validating_pn_stamps_from[remote_hash] <= 0:
        self.validating_pn_stamps_from.pop(remote_hash)
```
`offer_request()` now sums active batch counts under `self.sequential_validation_lock` (`validating_batches = sum(self.validating_pn_stamps_from.values())`).

#### Verified Case
Observed on Raspberry Pi propagation nodes receiving overlapping stamp batches from static peers (`Failed to remove PN stamp validation job from sequential tracking` in `journalctl -u lxmd` and premature concurrent stamp validation spikes on 4-core ARM CPUs). After patching, batch counts stay accurate under concurrent static-peer syncs and zero `KeyError` entries appear.

---

### Bug 2 — Accept-All Offers Bypassed `max_inbound_syncs` (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.offer_request()` (~L2674)

#### Root Cause
When an inbound peer offered messages and the local node wanted *some* of them (returning `wanted_ids`), `offer_request()` recorded `self.accepted_offer_links[link_id] = self.OFFER_ACCEPTED`. However, when the local node wanted *all* offered messages (`len(wanted_ids) == len(transient_ids)`, returning `True`), that line was missing. As a result, `propagation_resource_advertised()` never transitioned accept-all syncs to `OFFER_TRANSFERRING`, leaving `propagation_resources_transferring == 0` and completely bypassing `max_inbound_syncs`.

#### Exact Change
```python
elif len(wanted_ids) == len(transient_ids):
    RNS.log(f"Accepted all {len(wanted_ids)} offered message{'s' if len(wanted_ids) != 1 else ''} from {RNS.prettyhexrep(remote_hash)}", RNS.LOG_DEBUG)
    with self.accepted_offer_links_lock: self.accepted_offer_links[link_id] = self.OFFER_ACCEPTED
    return True
```

#### Verified Case
Freshly booted or empty-vault propagation nodes accept 100% of offered messages from newly discovered peers (`return True`). On stock 1.3.2, `max_inbound_syncs = 2` was bypassed during cold-boot catch-up, allowing simultaneous multi-hundred-message transfers to saturate CPU/RAM. With the fix, accept-all transfers increment `propagation_resources_transferring` identically to partial transfers and obey `max_inbound_syncs`.

---

### Bug 3 — `from_static_only` Evaluated After Throttle/Busy Checks (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.offer_request()` (~L2621)

#### Root Cause
`if self.from_static_only` ran *after* sequential-validation busy checks and `max_inbound_syncs` throttle checks. When a static-only propagation node was busy validating stamps or already handling `max_inbound_syncs`, unauthorized non-static peers received `ERROR_THROTTLED` instead of `ERROR_NO_ACCESS`. Receiving `ERROR_THROTTLED` caused remote peers to keep retrying indefinitely instead of unpeering cleanly.

#### Exact Change
Moved the `from_static_only` check immediately after `remote_hash` is resolved, before any busy/throttle checks.

#### Verified Case
Unit-tested with a `from_static_only=True` router while a validation batch was active: stock 1.3.2 returned `ERROR_THROTTLED` (`0xf3`); patched fork immediately returns `ERROR_NO_ACCESS` (`0xf0`).

---

### Bug 4 — Link Leaks, State Wedging, and Unhandled Error Codes in `offer_response()` (`LXMPeer.py`)
**Commit:** `1a5f238`  
**Location:** `LXMPeer.offer_response()` (~L420–486)

#### Root Cause
Three related defects in `LXMPeer.offer_response()`:
1. `ERROR_NO_ACCESS` and `ERROR_THROTTLED` returned without tearing down `self.link` or resetting `self.state = LXMPeer.IDLE`. Peers remained stuck in `RESPONSE_RECEIVED` with leaked open RNS links until inactivity timeout.
2. `ERROR_INVALID_KEY`, `ERROR_INVALID_DATA`, `ERROR_INVALID_STAMP`, and unexpected/`None` responses had no `elif` branch and fell directly into the `else:` block assuming `response` was a `list` of transient IDs, raising `TypeError` inside the request callback and leaving the peer wedged.
3. `response == False` / `response == True` used loose equality (`==`) instead of identity (`is False` / `is True`) — risky in Python where `0 == False` and `1 == True`.

#### Exact Change
- Tear down `self.link` and reset `self.link = None; self.state = LXMPeer.IDLE` on `ERROR_NO_ACCESS` and `ERROR_THROTTLED`.
- Explicitly handle `ERROR_INVALID_KEY` (clearing `self.peering_key = None` so the node regenerates a valid stamp), `ERROR_INVALID_DATA`, and `ERROR_INVALID_STAMP` with full teardown/reset.
- Use `response is False`, `response is True`, `elif type(response) == list:`, and a final `else:` fallback that logs and tears down cleanly instead of raising `TypeError`.

#### Verified Case
Observed in production whenever remote propagation nodes returned `ERROR_THROTTLED` during busy stamp validation windows (such as Rome's `Propagation offer from node ... postponed, already validating N PN stamp batches`): stock 1.3.2 peers stalled with unhandled message backlogs and dangling links until link timeout. Patched peers cleanly reset to `IDLE`, release the link immediately, and resume smoothly after backoff.

---

### Bug 5 — Premature `last_sync_attempt` Timestamp & Ignored Manual `--sync` Backoff (`LXMPeer.py`, `LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMPeer.sync()` (~L271, L296) and `LXMRouter.peer_sync_request()` (~L951)

#### Root Cause
1. `LXMPeer.sync()` unconditionally executed `self.last_sync_attempt = time.time()` at line 1 — *before* checking whether `sync_time_reached` was true or whether stamp costs were known. Because `LXMPeer.state` / availability diagnostics compare `last_sync_attempt` against `last_heard`, every postponed sync loop overwrote `last_sync_attempt` with the current time, falsely flagging healthy throttled/backed-off peers as `Unreachable`.
2. Calling `lxmd --sync <hash>` invoked `self.peers[data].sync()` without clearing `next_sync_attempt` or `sync_backoff`, so manual operator sync requests were silently postponed whenever the peer was in backoff.

#### Exact Change
- Moved `self.last_sync_attempt = time.time()` into the `else:` branch of `LXMPeer.sync()` so it only updates when a sync is actually initiated.
- In `LXMRouter.peer_sync_request()`, reset `self.peers[data].next_sync_attempt = 0` and `self.peers[data].sync_backoff = 0` before calling `self.peers[data].sync()`.

#### Verified Case
Directly observed via `lxmd --peers` and `lxmd --sync <hash>` on Lisbon and Rome Pis: previously, running `lxmd --sync` on a backed-off peer printed `Sync requested for peer <...>` and did nothing until the backoff timer expired, while healthy peers flipped to `Unreachable` purely due to postponed sync checks. After patching, manual `lxmd --sync` initiates immediately and peer liveness stays accurate.

---

### Bug 6 — Missing `return` on Abort in `resource_concluded()` (`LXMPeer.py`)
**Commit:** `1a5f238`  
**Location:** `LXMPeer.resource_concluded()` (~L528)

#### Root Cause
When `self.currently_transferring_messages == None`, `resource_concluded()` logged `"Aborting."`, tore down the link, and reset `self.state = LXMPeer.IDLE` — then omitted `return`, immediately falling into `for transient_id in self.currently_transferring_messages:` and crashing with `TypeError: 'NoneType' object is not iterable`.

#### Exact Change
Added `return` right after resetting `self.state = LXMPeer.IDLE`.

#### Verified Case
Verified via unit test invoking `resource_concluded()` with `currently_transferring_messages = None`: stock 1.3.2 raised `TypeError`; patched fork aborts cleanly without exception.

---

### Bug 7 — Broken Payload Validation Guards (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMRouter.offer_request()` (~L2646) and `LXMRouter.propagation_resource_concluded()` (~L2691)

#### Root Cause
Two Python expression bugs in untrusted remote payload validation:
1. `if type(data) != list and len(data) < 2:` used `and` instead of `or`. A 1-element list passed (`type(data) != list` was `False`) and crashed with `IndexError` on `data[1]`; a non-sequence (e.g., `int` or `None`) crashed with `TypeError` inside `len(data)`. It also never verified `type(transient_ids) == list`.
2. `type(data[0] == float)` evaluated `type(False)` (`<class 'bool'>`, which is always truthy!) instead of checking whether `data[0]` was a `float` (or `int` timestamp).

#### Exact Change
```python
# offer_request()
if type(data) != list or len(data) < 2: return LXMPeer.ERROR_INVALID_DATA
...
if type(transient_ids) != list: return LXMPeer.ERROR_INVALID_DATA

# propagation_resource_concluded()
if type(data) == list and len(data) == 2 and (type(data[0]) == float or type(data[0]) == int) and type(data[1]) == list:
```

#### Verified Case
Verified with fuzz/malformed msgpack payloads (`None`, `123`, `[b"only_key"]`, `[b"key", "not_a_list"]`, `["not_a_float", []]`): stock 1.3.2 raised `IndexError`/`TypeError` or accepted non-numeric timestamps; patched fork cleanly returns `ERROR_INVALID_DATA` or ignores malformed frames.

---

### Bug 8 — Unbounded Memory Growth in `validated_peer_links` (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.clean_links()` (~L1098)

#### Root Cause
`self.validated_peer_links` caches validated inbound propagation link IDs, but `clean_links()` only removed entries while iterating `self.direct_links` (outbound delivery links). Closed inbound propagation links were never evicted from `validated_peer_links`, leaking entries indefinitely over long uptimes on 24/7 Raspberry Pi nodes.

#### Exact Change
```python
inactive_validated = []
for link_id in list(self.validated_peer_links.keys()):
    if not link_id in active_link_ids: inactive_validated.append(link_id)

for link_id in inactive_validated:
    self.validated_peer_links.pop(link_id, None)
```

#### Verified Case
Verified via unit test inserting stale inbound link IDs into `validated_peer_links` and running `clean_links()`: entries absent from `active_link_ids` are now pruned alongside `accepted_offer_links`.

---

### Bug 9 — Cold-Boot Static Peer Sync Deadlock (`LXMPeer.py`, `LXMRouter.py`)
**Commit:** `2d380b3`  
**Locations:** `LXMPeer.generate_peering_key()` (~L260), `LXMPeer.sync()` (~L314), `LXMRouter.enable_propagation()` (~L710), and `LXMRouter.peer()` (~L2365)

#### Root Cause (Compound 3-Part Bug)
On a cold boot (e.g., fresh `/run` tmpfs or cleared Reticulum path/identity cache with configured `static_peers`), a peer entered a **permanent sync deadlock**:
1. **`LXMRouter.py:710` type mismatch:** `if peer in self.static_peers:` compared an `LXMPeer` object against `self.static_peers` (a list of `bytes` destination hashes). That comparison was **always `False`**, so `LXMRouter` never awaited paths or resolved unknown identities for static peers on startup.
2. **`LXMPeer.generate_peering_key()` + `LXMPeer.sync()` deadlock:** When the peer's announce later arrived, `generate_peering_key()` called `self.identity = RNS.Identity.recall(self.destination_hash)` **without** creating `self.destination`. Then `LXMPeer.sync()` ran:
   ```python
   if self.identity == None:
       self.identity = RNS.Identity.recall(self.destination_hash)
       if self.identity != None:
           self.destination = RNS.Destination(...)
   if self.destination != None:
       ...
   else:
       RNS.log("...since its identity could not be recalled")
   ```
   Because `self.identity` was already non-`None` (set by `generate_peering_key()`), the `if self.identity == None:` block was **skipped forever**, `self.destination` stayed `None` permanently, and `sync()` falsely logged `"since its identity could not be recalled"` on every attempt — even though `RNS.Identity.recall()` and `peering_key` had both already succeeded!
3. **`LXMRouter.peer()` announce refresh gap:** Subsequent peer announces updated `peer.alive = True` and `peer.sync_backoff = 0` without calling `peer.resolve_identity()` when `peer.destination == None`.

#### Exact Change
- **`LXMPeer.generate_peering_key()` & `LXMPeer.sync()`:** Construct `self.destination` whenever `self.destination == None and self.identity != None` (decoupled from `if self.identity == None:`).
- **`LXMRouter.py:710`:** Fix `if peer in self.static_peers:` → `if peer.destination_hash in self.static_peers:`.
- **`LXMRouter.peer()`:** Call `peer.resolve_identity()` on incoming peer announces if `peer.identity == None or peer.destination == None`.

#### Verified Case
Directly reproduced on a cold-booted Lisbon Raspberry Pi (`<59da2ff8...>`) peered statically to Nebra (`<9d100053...>`) and Rome (`<a7bad010...>`). On stock 1.3.2, `lxmd --peers` showed `Sync key: Generated` alongside `0 offered / 0 outgoing` while `journalctl -u lxmd` repeated `Could not sync with peer ... since its identity could not be recalled` indefinitely. Immediately after deploying `2d380b3`, both static peers initialized `self.destination` on boot and synced thousands of messages cleanly (97.8%–98.5% acceptance rate).

---

### Feature 10 — Zero-Downtime `SIGHUP` Re-Announce Handler (`LXMF/Utilities/lxmd.py`)
**Commit:** `3702d18`  
**Locations:** `lxmd.py` (`program_setup`, `_handle_sighup`, `_process_reannounce_if_requested`)

#### Motivation / Problem Observed
Public TCP backbone hubs (e.g., `rmap.world:4242`) periodically drop/reset client TCP sockets. With LoRa-friendly `announce_interval = 360` (6 hours), after `rnsd` reconnects to `rmap.world`, the hub has dropped the inbound routing path to the Pi until the Pi's next announce. We observed this directly between Rome (`<a7bad010...>`) and Lisbon (`<59da2ff8...>`): `Rome → Lisbon` linked in `148ms`, while `Lisbon → Rome` timed out for 20+ minutes until Rome re-announced (immediately restoring `2 hops away` and draining 226 queued messages).

Restarting `lxmd.service` on every WAN hiccup works, but aborts active transfers, loses in-memory peer sync backoff/stats, and restarts stamp validation queues. Adding a POSIX `SIGHUP` handler lets systemd (`systemctl reload lxmd`) trigger an immediate delivery + propagation re-announce with **zero downtime** and zero dropped transfers.

#### Exact Change
- Registered `signal.signal(signal.SIGHUP, _handle_sighup)` (guarded by `if hasattr(signal, "SIGHUP"):` for cross-platform safety).
- Signal handler does nothing except `reannounce_event.set()` (async-signal-safe; no RNS calls or locks inside the signal handler).
- Main loop replaces `time.sleep(1)` with `if reannounce_event.wait(timeout=1.0): _process_reannounce_if_requested()`, executing `message_router.announce(lxmf_destination.hash)` and `message_router.announce_propagation_node()` safely on the main thread, updating `last_peer_announce` / `last_node_announce` so scheduled timers stay in sync.

#### Verified Case
1. Virtualized POSIX signal test suite (`os.kill(pid, signal.SIGHUP)`) verified:
   - Propagation + delivery node re-announces both destinations and updates both timestamps.
   - Delivery-only node (`propagation_node=False`) re-announces delivery only without error.
   - Burst of 5 rapid `SIGHUP` signals coalesces safely into a single main-thread execution.
   - Router exceptions inside `_process_reannounce_if_requested()` are logged cleanly without terminating `lxmd`.
2. Paired with systemd `ExecReload=/bin/kill -HUP $MAINPID` and automated WAN-drop detection (with 5s settle debounce and 15m cooldown).

---

## Upstream Suitability Notes

- **Bugs #1–#9** (`1a5f238` and `2d380b3`) are pure defect fixes (deadlocks, crashes, memory leaks, access-control/accounting bugs) with minimal diff surface (`68 insertions, 20 deletions` across `LXMPeer.py` and `LXMRouter.py`) and are clean candidates for upstream PRs to `markqvist/LXMF`.
- **Feature #10** (`3702d18`) is completely inert unless a node operator or `systemd` unit explicitly sends `SIGHUP` (`31 insertions, 1 deletion` in `lxmd.py`).
