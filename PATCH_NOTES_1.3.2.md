# LXMF 1.3.2 Fork Technical Audit & Patch Notes

**Upstream Base:** `markqvist/LXMF` `v1.3.2` (`15ca16fc37e7992cbc6c18cc936479befebad91c`)  
**Patched Fork:** `WickedBravus/LXMF` `master`  
**Wire Compatibility:** 100% protocol-compatible with stock LXMF 1.3.2 and stock Reticulum (`RNS`); zero new dependencies; zero `RNS` fork.

---

## Quick Patch Classification (Mandatory vs. Optional)

- **Mandatory / Core Fixes (Always Active — Good to Keep on All Nodes):**
  - **Core Upstream Bug Fixes (`#1–#9`, `#14b`, `#18`, `#21`):** Concurrency/accounting (`#1`), `max_inbound_syncs` accept-all (`#2`), `from_static_only` ordering (`#3`), `offer_response` link leaks & crashes (`#4`), `last_sync_attempt` & manual `--sync` (`#5`), `resource_concluded` crash (`#6`), msgpack payload guards (`#7`), `validated_peer_links` memory leak (`#8`), cold-boot `static_peers` deadlocks (`#9`, `#18`), throttle-safe inbound peer liveness (`#14b`), and `ERROR_NO_IDENTITY` retry cap / `alive` backoff gating / uniform `0 bps` peer sampling + opt-in `static_peers_in_sync_pool` (`#21`).
  - **Storage & Stamp-Validation Correctness / Performance (`#11`, `#12`):** Physical block storage accounting (`#11`, prevents `ENOSPC` on `tmpfs`/`ext4` without altering wire transfer sizes) and invalid-stamp LRU + chunked 10-consecutive-invalid early abort (`#12`, protects against invalid-stamp CPU exhaustion; its companion `filtered_nonlocal_ids` dict stays empty unless the optional WAN filter is enabled).
  - **Operational & Interim (`#10`/`#16`, `#20`):** Lock-free `SIGHUP` re-announce (`#10`, `#16`, inert unless signaled) and `RNS 1.6.2` public-testnet `propagation_link_cost = 0.0` mitigation (`#20`, configurable; revert to `3.25` once upstream `RNS` is patched).
- **Optional — Local-Interest WAN Filter for Very Limited-Resource Edge Devices (`#13`, `#15`, `#17`, `#19`):**
  - Controlled by `filter_wan_inbound_by_local_interest` (**disabled by default: `no`**), `filter_wan_exempt_static_peers` (`yes`), `filter_wan_fail_closed` (`yes`), and `local_interest_ttl_days` (`180`).
  - When left off (`no`), `#13`, `#15`, `#17`, and `#19` perform **zero disk writes and zero extra `rnsd` IPC calls** (100% stock relay behavior). Enable only on very constrained gateways (e.g., 1 GB Raspberry Pi CM3 / small `tmpfs`) running `autopeer = yes` and `from_static_only = no` on busy public hubs.

---

## Executive Summary

During 24/7 multi-node field operation of LXMF 1.3.2 Propagation Nodes on constrained ARM hardware (Raspberry Pi CM3 and Raspberry Pi 4 gateways deployed across Location A and Location B, peered statically and via `autopeer = yes` / `from_static_only = no` over LoRa and public TCP hubs such as `rmap.world:4242`), live `lxmd` logs, `lxmd --peers` snapshots, and source audits uncovered:

- **Batch 1 (`1a5f238`, `2d380b3`, `3702d18`):** 9 core bugs in upstream LXMF 1.3.2 plus 1 operational `SIGHUP` re-announce handler.
- **Batch 2 (`4a2fa1e`, `46b904c`, `458c506`, `eb1e882`, `e6123bd`, `d370795`, `HEAD`):** Core storage correctness (`#11`), stamp-validation CPU DoS protection (`#12`), peer liveness (`#14b`), cold-boot `static_peers` deadlock (`#18`), and peer-sync retry cap / scheduler fairness (`#21`) fixes; lock-free `SIGHUP` signal safety (`#16`); interim `RNS 1.6.2` public-testnet link-cost mitigation (`#20`); and **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** patches (`#13`, `#15`, `#17`, `#19`) for very constrained gateways running `autopeer = yes` and `from_static_only = no` on busy public hubs (`rmap.world`).

| # | Scope | Batch | Category | Summary | File(s) | Commit |
|---|---|---|---|---|---|---|
| **1** | **Core Bug Fix** | 1 | Concurrency / Accounting | Reference-count concurrent PN stamp validation jobs instead of overwriting a single timestamp | `LXMF/LXMRouter.py` | `1a5f238` |
| **2** | **Core Bug Fix** | 1 | Rate Limiting / DoS Guard | Record accept-all offers (`return True`) in `accepted_offer_links` so `max_inbound_syncs` is enforced | `LXMF/LXMRouter.py` | `1a5f238` |
| **3** | **Core Bug Fix** | 1 | Access Control | Enforce `from_static_only` before throttle/busy checks so non-static peers receive `ERROR_NO_ACCESS` | `LXMF/LXMRouter.py` | `1a5f238` |
| **4** | **Core Bug Fix** | 1 | State Machine / Link Leak | Tear down `self.link`, reset `self.state = IDLE`, and handle all error codes in `offer_response()` | `LXMF/LXMPeer.py` | `1a5f238` |
| **5** | **Core Bug Fix** | 1 | Peer Liveness / CLI UX | Update `last_sync_attempt` only when a sync actually starts; clear backoff on manual `lxmd --sync` | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `1a5f238` |
| **6** | **Core Bug Fix** | 1 | Crash Fix | Add missing `return` after aborting in `resource_concluded()` when transfer list is `None` | `LXMF/LXMPeer.py` | `1a5f238` |
| **7** | **Core Bug Fix** | 1 | Input Validation | Fix boolean logic bugs (`and` vs `or`, `type(data[0] == float)`) in inbound msgpack payload checks | `LXMF/LXMRouter.py` | `1a5f238` |
| **8** | **Core Bug Fix** | 1 | Memory Leak | Evict inactive inbound link IDs from `validated_peer_links` during `clean_links()` | `LXMF/LXMRouter.py` | `1a5f238` |
| **9** | **Core Bug Fix** | 1 | Cold-Boot Sync Deadlock | Fix `self.destination == None` deadlock after identity recall + `peer in self.static_peers` type mismatch | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `2d380b3` |
| **10** | Operational | 1 | Operational Feature | POSIX `SIGHUP` handler in `lxmd` for zero-downtime delivery + propagation re-announce | `LXMF/Utilities/lxmd.py` | `3702d18` |
| **11** | **Core Fix (Storage Correctness)** | 2 | Storage / `tmpfs` Quota | Track physical allocated bytes (`st_blocks * 512`) in `entry[7]` while keeping logical wire bytes in `entry[3]` | `LXMF/LXMRouter.py` | `4a2fa1e` |
| **12** | **Core Fix (Stamp CPU DoS)** | 2 | Stamp CPU DoS / LRUs | Split bounded `OrderedDict` LRUs (`invalid_stamp_ids`, plus `filtered_nonlocal_ids` when `#13` is enabled) + single-pool 64-chunk early-abort validation | `LXMF/LXStamper.py`, `LXMF/LXMRouter.py` | `4a2fa1e` |
| **13** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | 2 | WAN Local-Interest Filter | Opt-in interface-aware WAN drop-before-stamp filter + atomic `0600` `~/.lxmd/local_interest` persistence | `LXMF/LXMRouter.py`, `LXMF/Handlers.py`, `LXMF/Utilities/lxmd.py` | `4a2fa1e` |
| **14b** | **Core Bug Fix** | 2 | Peer Liveness | Throttle-safe inbound peer liveness refresh on authenticated `/offer` and clean resource completion (upstream linear `SYNC_BACKOFF_STEP = 12*60` preserved) | `LXMF/LXMRouter.py` | `4a2fa1e` |
| **15** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | 2 | WAN Filter Hardening | Fail closed in `_is_boundary_peer()` when `if_name` or `mode` is unknown; explicitly exempt `LocalInterface[` / `Shared Instance[` | `LXMF/LXMRouter.py` | `46b904c` |
| **16** | Operational | 2 | Signal Safety (`SIGHUP`) | Replace `threading.Event` with lock-free boolean `reannounce_requested` in `_handle_sighup` / main loop | `LXMF/Utilities/lxmd.py` | `458c506` |
| **17** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | 2 | Static Peer WAN Sync | Exempt pinned `static_peers` from `filter_wan_inbound_by_local_interest` and `filtered_nonlocal_ids` `/offer` skip | `LXMF/LXMRouter.py` | `eb1e882` |
| **18** | **Core Bug Fix** | 2 | Static Peer Cold-Boot | Never skip `static_peers` on `MAX_UNREACHABLE`/`last_heard == 0` in `sync_peers()`; retry `request_path()` with upstream linear `SYNC_BACKOFF_STEP` when stamp costs are unknown | `LXMF/LXMRouter.py`, `LXMF/LXMPeer.py` | `eb1e882` |
| **19** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | 2 | Grid-Down & Filter Tuning | Grid-down WAN-offline bypass (`#15a`), bounded 512-entry `local_propagation_peers` LRU (`#15b`), 180d `local_interest` TTL & filter config keys | `LXMF/LXMRouter.py`, `LXMF/Handlers.py`, `LXMF/Utilities/lxmd.py` | `e6123bd` |
| **20** | Interim RNS 1.6.2 Mitigation | 2 | Link-Cost Config | Default `PROPAGATION_LINK_COST = 0.0` (until `markqvist/Reticulum` patches `1.6.2` transit path-poisoning) + configurable link costs | `LXMF/LXMRouter.py`, `LXMF/Utilities/lxmd.py` | `d370795` |
| **21** | **Core Bug Fix** | 2 | Sync Storm / Scheduler | Cap `ERROR_NO_IDENTITY` retries (`MAX_IDENTIFY_RETRIES = 2`), arm backoff on sibling failures, `link_closed()` timeout liveness guard, gate `waiting_peers` on `next_sync_attempt`, uniform `0 bps` sampling with zero duplicates, and opt-in `static_peers_in_sync_pool` (default `False`) | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py`, `LXMF/Utilities/lxmd.py` | `HEAD` |

---

## Batch 1 — Core Bug Fixes & `SIGHUP` Handler

### Bug 1 — Concurrent PN Stamp Validation Tracking Clobber (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMRouter.offer_request()` and `LXMRouter.propagation_resource_concluded()`

#### Root Cause
`self.validating_pn_stamps_from` mapped `remote_hash -> time.time()`. When `propagation_static_peer_sequential = False` (default) allowed two sync transfers from the same static peer to overlap, the second transfer overwrote the single dictionary entry. When the first job finished, `self.validating_pn_stamps_from.pop(remote_hash)` removed the entry while the second job was still validating — allowing other peers to bypass sequential stamp validation and causing the second job's `finally` block to raise `KeyError` (`Failed to remove PN stamp validation job from sequential tracking`).

#### Exact Change
Replaced the timestamp entry with a per-peer integer reference count incremented under `self.sequential_validation_lock` and decremented/popped in `finally:`. `offer_request()` sums `self.validating_pn_stamps_from.values()`.

#### Verified Case
Observed on Raspberry Pi propagation nodes receiving overlapping stamp batches from static peers (`Failed to remove PN stamp validation job from sequential tracking` in `journalctl -u lxmd` and premature concurrent stamp validation spikes on 4-core ARM CPUs). After patching, batch counts stay accurate under concurrent static-peer syncs and zero `KeyError` entries appear.

---

### Bug 2 — Accept-All Offers Bypassed `max_inbound_syncs` (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.offer_request()`

#### Root Cause
When an inbound peer offered messages and the local node wanted *some* of them (returning `wanted_ids`), `offer_request()` recorded `self.accepted_offer_links[link_id] = self.OFFER_ACCEPTED`. However, when the local node wanted *all* offered messages (`len(wanted_ids) == len(transient_ids)`, returning `True`), that line was missing. As a result, `propagation_resource_advertised()` never transitioned accept-all syncs to `OFFER_TRANSFERRING`, leaving `propagation_resources_transferring == 0` and completely bypassing `max_inbound_syncs`.

#### Exact Change
Added `with self.accepted_offer_links_lock: self.accepted_offer_links[link_id] = self.OFFER_ACCEPTED` before `return True`.

#### Verified Case
Freshly booted or empty-vault propagation nodes accept 100% of offered messages from newly discovered peers (`return True`). On stock 1.3.2, `max_inbound_syncs = 2` was bypassed during cold-boot catch-up, allowing simultaneous multi-hundred-message transfers to saturate CPU/RAM. With the fix, accept-all transfers obey `max_inbound_syncs` identically to partial transfers.

---

### Bug 3 — `from_static_only` Evaluated After Throttle/Busy Checks (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.offer_request()`

#### Root Cause
`if self.from_static_only` ran *after* sequential-validation busy checks and `max_inbound_syncs` throttle checks. When a static-only propagation node was busy validating stamps or already handling `max_inbound_syncs`, unauthorized non-static peers received `ERROR_THROTTLED` instead of `ERROR_NO_ACCESS`, causing remote peers to retry indefinitely instead of unpeering cleanly.

#### Exact Change
Moved the `from_static_only` check immediately after `remote_hash` is resolved, before any busy/throttle checks.

#### Verified Case
Unit-tested with a `from_static_only=True` router while a validation batch was active: stock 1.3.2 returned `ERROR_THROTTLED` (`0xf3`); patched fork immediately returns `ERROR_NO_ACCESS` (`0xf0`).

---

### Bug 4 — Link Leaks, State Wedging, and Unhandled Error Codes in `offer_response()` (`LXMPeer.py`)
**Commit:** `1a5f238`  
**Location:** `LXMPeer.offer_response()`

#### Root Cause
Three related defects in `LXMPeer.offer_response()`:
1. `ERROR_NO_ACCESS` and `ERROR_THROTTLED` returned without tearing down `self.link` or resetting `self.state = LXMPeer.IDLE`. Peers remained stuck in `RESPONSE_RECEIVED` with leaked open RNS links until inactivity timeout.
2. `ERROR_INVALID_KEY`, `ERROR_INVALID_DATA`, `ERROR_INVALID_STAMP`, and unexpected/`None` responses had no `elif` branch and fell directly into the `else:` block assuming `response` was a `list` of transient IDs, raising `TypeError` inside the request callback and leaving the peer wedged.
3. `response == False` / `response == True` used loose equality (`==`) instead of identity (`is False` / `is True`).

#### Exact Change
- Tear down `self.link` and reset `self.link = None; self.state = LXMPeer.IDLE` on `ERROR_NO_ACCESS` and `ERROR_THROTTLED`.
- Explicitly handle `ERROR_INVALID_KEY` (clearing `self.peering_key = None` so the node regenerates a valid stamp), `ERROR_INVALID_DATA`, and `ERROR_INVALID_STAMP` with full teardown/reset.
- Use `response is False`, `response is True`, `elif type(response) == list:`, and a final `else:` fallback that logs and tears down cleanly.

#### Verified Case
Observed in production whenever remote propagation nodes returned `ERROR_THROTTLED` during busy stamp validation windows (e.g., Location B node reporting `Propagation offer from node ... postponed, already validating N PN stamp batches`). Patched peers cleanly reset to `IDLE`, release the link immediately, and resume smoothly after backoff.

---

### Bug 5 — Premature `last_sync_attempt` Timestamp & Ignored Manual `--sync` Backoff (`LXMPeer.py`, `LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMPeer.sync()` and `LXMRouter.peer_sync_request()`

#### Root Cause
1. `LXMPeer.sync()` unconditionally executed `self.last_sync_attempt = time.time()` at line 1 — *before* checking whether `sync_time_reached` was true or whether stamp costs were known. Because peer availability diagnostics compare `last_sync_attempt` against `last_heard`, every postponed sync loop falsely flagged healthy throttled/backed-off peers as `Unreachable`.
2. Calling `lxmd --sync <hash>` invoked `self.peers[data].sync()` without clearing `next_sync_attempt` or `sync_backoff`, so manual operator sync requests were silently postponed whenever the peer was in backoff.

#### Exact Change
- Moved `self.last_sync_attempt = time.time()` into the `else:` branch of `LXMPeer.sync()` so it only updates when a sync is actually initiated.
- In `LXMRouter.peer_sync_request()`, reset `self.peers[data].next_sync_attempt = 0` and `self.peers[data].sync_backoff = 0` before calling `self.peers[data].sync()`.

#### Verified Case
Directly observed via `lxmd --peers` and `lxmd --sync <hash>` across Pi 4 and CM3 nodes in Location A and Location B: manual `lxmd --sync` now initiates immediately and peer liveness stays accurate.

---

### Bug 6 — Missing `return` on Abort in `resource_concluded()` (`LXMPeer.py`)
**Commit:** `1a5f238`  
**Location:** `LXMPeer.resource_concluded()`

#### Root Cause
When `self.currently_transferring_messages == None`, `resource_concluded()` logged `"Aborting."`, tore down the link, and reset `self.state = LXMPeer.IDLE` — then omitted `return`, immediately falling into `for transient_id in self.currently_transferring_messages:` and crashing with `TypeError: 'NoneType' object is not iterable`.

#### Exact Change
Added `return` right after resetting `self.state = LXMPeer.IDLE`.

---

### Bug 7 — Broken Payload Validation Guards (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Locations:** `LXMRouter.offer_request()` and `LXMRouter.propagation_resource_concluded()`

#### Root Cause
Two Python expression bugs in untrusted remote payload validation:
1. `if type(data) != list and len(data) < 2:` used `and` instead of `or` and never checked `type(transient_ids) == list`.
2. `type(data[0] == float)` evaluated `type(False)` (`<class 'bool'>`, always truthy) instead of checking whether `data[0]` was a numeric timestamp.

#### Exact Change
```python
# offer_request()
if type(data) != list or len(data) < 2: return LXMPeer.ERROR_INVALID_DATA
...
if type(transient_ids) != list: return LXMPeer.ERROR_INVALID_DATA

# propagation_resource_concluded()
if type(data) == list and len(data) == 2 and (type(data[0]) == float or type(data[0]) == int) and type(data[1]) == list:
```

---

### Bug 8 — Unbounded Memory Growth in `validated_peer_links` (`LXMRouter.py`)
**Commit:** `1a5f238`  
**Location:** `LXMRouter.clean_links()`

#### Root Cause
`self.validated_peer_links` cached validated inbound propagation link IDs, but `clean_links()` only evicted entries while iterating outbound `self.direct_links`. Closed inbound propagation links leaked indefinitely over long uptimes on 24/7 Raspberry Pi nodes.

#### Exact Change
Evict all `validated_peer_links` keys absent from `active_link_ids` during `clean_links()`.

---

### Bug 9 — Cold-Boot Static Peer Sync Deadlock (`LXMPeer.py`, `LXMRouter.py`)
**Commit:** `2d380b3`  
**Locations:** `LXMPeer.generate_peering_key()`, `LXMPeer.sync()`, `LXMRouter.enable_propagation()`, and `LXMRouter.peer()`

#### Root Cause (Compound 3-Part Bug)
On a cold boot (e.g., fresh `/run` `tmpfs` or cleared Reticulum path/identity cache with configured `static_peers`), a peer entered a **permanent sync deadlock**:
1. **`LXMRouter.enable_propagation()` type mismatch:** `if peer in self.static_peers:` compared an `LXMPeer` object against `self.static_peers` (a list of `bytes` destination hashes) — always `False`.
2. **`LXMPeer.generate_peering_key()` + `LXMPeer.sync()` deadlock:** `generate_peering_key()` set `self.identity = RNS.Identity.recall(self.destination_hash)` without constructing `self.destination`. `LXMPeer.sync()` only constructed `self.destination` inside `if self.identity == None:`, leaving `self.destination` permanently `None` and logging `"since its identity could not be recalled"` forever even though `peering_key` had already been generated.
3. **`LXMRouter.peer()` announce refresh gap:** Subsequent announces updated `alive` and cleared `sync_backoff` without calling `peer.resolve_identity()` when `peer.destination == None`.

#### Exact Change
- Construct `self.destination` whenever `self.destination == None and self.identity != None` in both `generate_peering_key()` and `sync()`.
- Fix `if peer in self.static_peers:` → `if peer.destination_hash in self.static_peers:`.
- Call `peer.resolve_identity()` on incoming peer announces if `peer.identity == None or peer.destination == None`.

#### Verified Case
Reproduced on a cold-booted Pi 4 gateway in Location A peered statically to a CM3 Pi gateway in Location A and a Pi 4 node in Location B: stock 1.3.2 showed `Sync key: Generated` with `0 offered / 0 outgoing` indefinitely. Immediately after deploying `2d380b3`, both static peers initialized `self.destination` on boot and synced thousands of messages cleanly (97.8%–98.5% acceptance rate).

---

### Feature 10 — Zero-Downtime `SIGHUP` Re-Announce Handler (`LXMF/Utilities/lxmd.py`)
**Commit:** `3702d18`  
**Locations:** `lxmd.py` (`program_setup`, `_handle_sighup`, `_process_reannounce_if_requested`)

#### Motivation
Public TCP backbone hubs (`rmap.world:4242`) periodically drop/reset client TCP sockets. With LoRa-friendly `announce_interval = 360` (6 hours), after `rnsd` reconnects, the hub no longer holds an inbound route to the edge Pi until the next announce. Restarting `lxmd.service` aborts active transfers and drops in-memory peer stats; `SIGHUP` enables `systemctl reload lxmd` to re-announce delivery + propagation destinations safely on the main loop thread with **zero downtime**.

#### Exact Change
Registered a `signal.SIGHUP` handler that originally called `reannounce_event.set()` and was hardened in Patch 16 (`458c506`) to set a lock-free boolean (`reannounce_requested = True`) polled in the main loop before executing `message_router.announce(...)` and `message_router.announce_propagation_node()` on the main thread.

---

## Batch 2 — Core Storage/Stamp/Liveness/Static-Peer Fixes & `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER` Patches

### Patch 11 — Physical Block Storage Accounting (`st_blocks * 512`) Without Breaking Wire Limits (`LXMRouter.py`)
**Commit:** `4a2fa1e`  
**Locations:** `LXMRouter._allocated_file_bytes()`, `_entry_allocated_size()`, `enable_propagation()`, `lxmf_propagation()`, `message_storage_size()`, `clean_message_store()`, `get_weight()`

#### Root Cause
RAM-backed propagation vaults (`/run/lxmd-vault` on Linux `tmpfs`) allocate space in 4 KB pages. Under high-volume `rmap.world` peering (e.g., 16,000+ overnight propagation messages averaging ~500–900 bytes each), physical page allocation runs **4×–8× higher** than logical `os.path.getsize()` totals — exhausting a 64 MB `tmpfs` (`ENOSPC`) when `message_storage_size()` only reports ~10–14 MB.

#### Exact Change
- Preserved `propagation_entries[tid][3]` as **logical byte size** so `get_size()` and `LXMPeer.sync()` wire transfer/sync limits (`propagation_sync_max_accepted_size`) remain 100% unchanged.
- Appended `entry[7]` storing physical allocated bytes (`st.st_blocks * 512 if st.st_blocks > 0 else st.st_size`) computed from the single `os.stat()` call in `enable_propagation()` and right after closing the file handle in `lxmf_propagation()`.
- Updated `message_storage_size()`, `clean_message_store()`, and `get_weight()` to use `_entry_allocated_size(entry)` (`entry[7] if len(entry) > 7 else entry[3]`).

---

### Patch 12 — Split Bounded LRUs & Chunked Invalid-Stamp Early Abort (`LXStamper.py`, `LXMRouter.py`)
**Commit:** `4a2fa1e`  
**Locations:** `LXStamper.validate_pn_stamps*()`, `LXMRouter.__init__()`, `offer_request()`, `propagation_resource_concluded()`

#### Root Cause
On constrained ARM nodes (CM3 / Pi 4), peers repeatedly re-offered transient IDs whose stamps had already failed validation (or had already been dropped as non-local WAN traffic when `#13` is enabled). In addition, a single large batch of invalid stamps triggered a full `multiprocessing.Pool.starmap()` across the entire batch before rejecting it, pinning all CPU cores for minutes.

#### Exact Change
- Added two separate bounded `OrderedDict` LRUs guarded by `self.inbound_filter_lru_lock`:
  - `self.invalid_stamp_ids` (cap `4,096`)
  - `self.filtered_nonlocal_ids` (cap `16,384`, mapping `transient_id -> destination_hash`; stays empty unless optional WAN filter `#13` is enabled)
- `offer_request()` skips transient IDs present in either LRU in O(1) (calling `move_to_end`).
- Extended `LXStamper.validate_pn_stamps()` with backwards-compatible optional parameters `max_consecutive_invalid=None, return_invalid_ids=False`:
  - Sequential path aborts after `PN_STAMP_MAX_CONSECUTIVE_INVALID = 10` consecutive invalid stamps.
  - Pooled path (`> PN_VALIDATION_POOL_MIN_SIZE`) spawns **one** `multiprocessing.Pool` and submits `PN_VALIDATION_CHUNK_SIZE = 64` chunks inside that single pool, breaking early once `>= 10` consecutive invalid stamps occur.
  - Returns **only** actually-validated invalid `transient_id`s (never adding the unvalidated tail to `invalid_stamp_ids`).

---

### Patch 13 — Opt-In Interface-Aware WAN Drop-Before-Stamp Local-Interest Filter (`LXMRouter.py`, `Handlers.py`, `LXMF/Utilities/lxmd.py`) — `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`
**Commit:** `4a2fa1e`  
**Locations:** `LXMRouter` (`register_local_interest`, `is_local_interest`, `_is_boundary_peer`, `note_delivery_announce_interest`, `message_get_request`, `propagation_resource_concluded`), `LXMFDeliveryAnnounceHandler.received_announce()`, `lxmd.py`

#### Root Cause
Edge LoRa gateways connected to public hubs (`rmap.world:4242` over a `MODE_BOUNDARY` `TCPClientInterface`) received tens of thousands of unrelated global propagation messages per day. Validating stamps and storing those messages wasted CPU, filled `tmpfs` vaults, and evicted local RF/LAN messages — while `from_static_only = yes` would break local `autopeer = yes` mesh discovery.

#### Exact Change
- Added opt-in `filter_wan_inbound_by_local_interest` (default `False` in `LXMRouter` and `lxmd`; enabled via `filter_wan_inbound_by_local_interest = yes` under `[propagation]`). When disabled (default), `_load_local_interest()`, `note_delivery_announce_interest()`, `note_propagation_announce_peer()`, and `message_get_request()` short-circuit immediately — performing **zero disk writes and zero extra `rnsd` IPC calls** for 100% stock upstream behavior.
- Wired persistent local-interest storage at `<configdir>/local_interest` (`0600` atomic write via temp file + `os.replace`, 30-day rolling TTL, cap `4,096`, written **only** on membership mutation — never on TTL-only refreshes).
- Three local-interest sources:
  1. Permanent: `self.prioritised_list` and `self.delivery_destinations`.
  2. Authenticated fetching clients in `message_get_request()` via `RNS.Destination.hash(remote_identity, APP_NAME, "delivery")`.
  3. Local/RF/LAN delivery announces in `LXMFDeliveryAnnounceHandler.received_announce()` → `note_delivery_announce_interest()`, which checks `RNS.Transport.hops_to(destination_hash) <= 2` **before** any shared-instance RPC and **fails closed** on `"None"`, RPC exception, unknown interface mode, or `MODE_BOUNDARY` (accepting `LocalInterface[...]`, `Shared Instance[...]`, and explicitly non-`MODE_BOUNDARY` interfaces).
- Lazy `{if_name: mode}` cache populated from `RNS.Reticulum.get_instance().get_interface_stats()` (60s TTL + 5s miss cooldown, zero background polling threads); `_is_boundary_peer()` initially failed open on unknown interface/path; hardened to **fail closed** in Patch 15 (`46b904c`) to prevent unpeered WAN nodes with no cached path from bypassing the filter.
- Pre-validation filter runs inside `try:` in `propagation_resource_concluded()` **only** when `filter_wan_inbound_by_local_interest` is enabled, `peering_key_valid` is true, and `_is_boundary_peer(remote_hash)` is true:
  - Drops non-local messages **before** `validate_pn_stamps()`, records `(tid -> dest_hash)` in `filtered_nonlocal_ids`, and skips `validate_pn_stamps()` cleanly when 100% filtered while keeping `validating_pn_stamps_from` balanced in `finally:`.
  - Computes `invalid_message_count = len(messages_to_validate) - len(validated_messages)` so filtered non-local messages **never** falsely throttle or tear down the WAN peer.
  - Registering a new local destination pops matching entries from `filtered_nonlocal_ids` so future offers for that newly seen destination are accepted immediately.

---

### Patch 14b — Throttle-Safe Inbound Peer Liveness (`LXMRouter.py`)
**Commit:** `4a2fa1e` *(earlier capped backoff experiment `14a` removed to preserve upstream RF/LoRa linear `SYNC_BACKOFF_STEP = 12*60`)*  
**Locations:** `LXMRouter._mark_peer_inbound_liveness()`, `offer_request()`, `propagation_resource_concluded()`

#### Root Cause
Receiving an authenticated inbound `/offer` or clean propagation sync from a peer proved bidirectional reachability, yet stock `1.3.2` never refreshed `peer.alive` / `peer.last_heard` or cleared stale outbound `sync_backoff` until the next periodic announce.

#### Exact Change
- Added `_mark_peer_inbound_liveness(remote_hash)` called on accepted `/offer` and clean peer resource completion (`peering_key_valid and invalid_message_count == 0`, including when 100% filtered as non-local):
  - Updates `peer.alive = True` and `peer.last_heard = time.time()`.
  - Resets `peer.sync_backoff = 0` and `peer.next_sync_attempt = 0` **only** when `peer.sync_backoff > 0`, strictly preserving any active remote `ERROR_THROTTLED` backoff window (where `next_sync_attempt > now` and `sync_backoff == 0`).
- Upstream linear `LXMPeer.SYNC_BACKOFF_STEP = 12*60` is kept unmodified so offline LoRa/SX1302 or static peers back off cleanly without repeated 12-minute RF polling.


---

### Patch 15 — Fail-Closed `_is_boundary_peer()` for Unknown-Path Unpeered WAN Syncs (`LXMRouter.py`) — `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`

**Commit:** `46b904c`  
**Location:** `LXMRouter._is_boundary_peer()` (`LXMF/LXMRouter.py:773–782`)

#### Root Cause
When `filter_wan_inbound_by_local_interest = yes` and `from_static_only = no` were active on edge gateways bridged to public WAN hubs (`rmap.world:4242`, `rns.stoppedcold.com:4242` with `mode = boundary`), unpeered public WAN propagation nodes 2+ hops away initiated inbound syncs whose `lxmf.propagation` destination hash (`remote_hash`) had no cached path table entry in `rnsd`. Because `_is_boundary_peer()` returned `False` whenever `get_next_hop_if_name(remote_hash)` or `_get_interface_mode(if_name)` returned `None`, those inbound WAN dumps bypassed the local-interest filter completely — filling a 48 MB `tmpfs` vault to 99.82% (`10,493` unpeered messages) and burying static-peer sync queues under thousands of non-local messages.

#### Exact Change
- Changed `_is_boundary_peer()` to **fail closed** (`return True`) when `if_name is None` or `mode is None`, applying `is_local_interest(dest_hash)` unless the peer is confirmed to be on a local/non-boundary interface.
- Added an explicit `LocalInterface[` / `Shared Instance[` exemption (`return False`), mirroring `note_delivery_announce_interest()` while keeping known local RF/LAN/AutoInterface peers (`mode != MODE_BOUNDARY`) unfiltered.

---

### Patch 16 — Lock-Free `SIGHUP` Re-Announce Flag (`LXMF/Utilities/lxmd.py`)

**Commit:** `458c506`  
**Locations:** `LXMF/Utilities/lxmd.py` (`reannounce_requested`, main loop, `_handle_sighup`, `_process_reannounce_if_requested`)

#### Root Cause
Patch 10 (`3702d18`) signaled `SIGHUP` re-announces by calling `reannounce_event.set()` inside `_handle_sighup()`. Because Python's `threading.Event` acquires a non-reentrant `threading.Condition`/`Lock` on the main thread, a `SIGHUP` arriving during the window when the main loop already held that lock (`wait()`, `is_set()`, or `clear()`) could theoretically self-deadlock `lxmd`.

#### Exact Change
- Replaced `reannounce_event = threading.Event()` with a plain lock-free module boolean `reannounce_requested = False` (commenting out the previous `reannounce_event` lines in place for reference).
- Updated `_handle_sighup()` to set `reannounce_requested = True` with zero lock acquisitions.
- Updated the main loop to poll `time.sleep(1.0)` + `if reannounce_requested:` and clear `reannounce_requested = False` inside `_process_reannounce_if_requested()` before invoking `announce()` / `announce_propagation_node()`.

---

### Patch 17 — Exempt Pinned `static_peers` from WAN `local_interest` Filter (`LXMRouter.py`) — `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`

**Commit:** `eb1e882`  
**Locations:** `LXMRouter.offer_request()` and `LXMRouter.propagation_resource_concluded()` (`LXMF/LXMRouter.py`)

#### Root Cause
When `filter_wan_inbound_by_local_interest = yes` was active across WAN hubs configured with `mode = boundary`, inbound transfers from explicitly configured `static_peers` had `_is_boundary_peer(remote_hash) == True` (both over known `MODE_BOUNDARY` links and under Patch 15's fail-closed unknown-path check). Any offline message addressed to a destination not yet present in the receiving gateway's local `~/.lxmd/local_interest` cache was silently dropped before stamp validation on the receiver, while the sending static peer saw `RNS.Resource.COMPLETE`, marked the message `handled`, and never re-offered it. In addition, if an unpeered public WAN node offered a message first and populated `filtered_nonlocal_ids`, a subsequent `/offer` of the same message from a pinned `static_peer` was skipped in `offer_request()`.

#### Exact Change
- Added `and remote_hash not in self.static_peers` to the pre-validation WAN filter guard in `propagation_resource_concluded()`.
- Added `remote_hash not in self.static_peers and` to the `filtered_nonlocal_ids` skip inside `offer_request()`.
- Random/autopeered/unpeered public WAN nodes remain strictly filtered by `local_interest` (including Patch 15 fail-closed protection), and peering-key + PoW propagation stamp validation (`validate_pn_stamps()` / `invalid_stamp_ids`) continues to apply identically to all peers.

---

### Patch 18 — Cold-Boot `static_peers` Sync Deadlock Fix (`LXMRouter.py`, `LXMPeer.py`)

**Commit:** `eb1e882`  
**Locations:** `LXMRouter.sync_peers()` (`LXMF/LXMRouter.py`), `LXMPeer.sync()` (`LXMF/LXMPeer.py`)

#### Root Cause
When `lxmd` started with `static_peers` whose identities were not yet cached in `rnsd`, `enable_propagation()` instantiated `LXMPeer` with `last_heard = 0`, `propagation_stamp_cost = None`, and `peering_cost = None`, and issued `self.request_path(static_peer)` only once. If WAN TCP hubs had not yet established or missed that single boot-time path request:
1. `LXMRouter.sync_peers()` evaluated `if time.time() > peer.last_heard + LXMPeer.MAX_UNREACHABLE:` before the `else:` sync branch. Because `0 + 14 days` is always in the past, `static_peers` with `last_heard == 0` (or unreachable > 14 days) skipped the `else:` branch completely and were never scheduled for sync.
2. Even when `LXMPeer.sync()` was invoked directly, `self.router.request_path(self.destination_hash)` was only reached after `stamp_costs_known` passed — which remained `False` until a Path Response or live announce populated the peer's stamp/peering costs. Running a manual `rnpath` broke the deadlock immediately via `LXMFPropagationAnnounceHandler`'s `static_peer.last_heard == 0` path-response branch.

#### Exact Change
- Updated `LXMRouter.sync_peers()` so the `MAX_UNREACHABLE` culling check applies only to `peer_id not in self.static_peers`, ensuring pinned static peers always remain eligible for sync recovery.
- Added `needs_initial_discovery` for cold-boot static peers (`peer_id in self.static_peers and peer.last_heard == 0` with missing stamp/peering costs) so they enter `unresponsive_peers` when backoff expires even when `unhandled_messages` is empty.
- Inside `LXMPeer.sync()`'s `elif not stamp_costs_known:` branch, for `self.destination_hash in self.router.static_peers`, call `self.router.request_path(self.destination_hash)` (inheriting `LXMRouter`'s slow-interface debounce) and advance upstream RF-safe linear backoff (`self.sync_backoff += LXMPeer.SYNC_BACKOFF_STEP`) without mutating `self.last_sync_attempt` (preserving Bug 5a) or blocking the jobloop. Once a Path Response or announce arrives, `LXMRouter.peer()` populates costs/identity and resets backoff to `0`.

---

### Patch 19 — Grid-Down WAN-Offline Bypass, Local Propagation Peer LRU & WAN Filter Config Keys (`LXMRouter.py`, `Handlers.py`, `lxmd.py`) — `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`

**Locations:** `LXMRouter.__init__()`, `_refresh_interface_mode_cache_unlocked()`, `_has_online_boundary_interface_cached()`, `note_propagation_announce_peer()`, `_is_boundary_peer()`, `offer_request()`, `propagation_resource_concluded()` (`LXMF/LXMRouter.py`), `LXMFPropagationAnnounceHandler.received_announce()` (`LXMF/Handlers.py`), `apply_config()` & `DEFAULT_CONFIG` (`LXMF/Utilities/lxmd.py`)

#### Root Cause
1. **Grid-down / path-cull blind spot under Patch 15:** When `filter_wan_inbound_by_local_interest = yes` was enabled and a node suffered a cold reboot during a WAN blackout—or when `RNS 1.6.2` evicted a non-static local LAN/AutoInterface (105m fast linger) or LoRa neighbor from its path table—`get_next_hop_if_name(remote_hash)` returned `None`, causing `_is_boundary_peer()` to fail closed (`True`) and silently drop local emergency syncs.
2. **Standby "go-bag" expiration:** Hardcoded 30-day `LOCAL_INTEREST_TTL` expired locally seen standby devices that stayed powered off for >1 month, dropping incoming WAN-relayed messages unless pinned in `prioritise_destinations`.
3. **Behavioral tunability:** Operators had no `[propagation]` config knobs to tune `local_interest` TTL, disable `static_peers` WAN exemption when intentionally pinning a WAN hub, or override unknown-interface fail-closed behavior.

#### Exact Change
- **`#15a` Grid-down WAN-offline bypass (`_refresh_interface_mode_cache_unlocked` / `_has_online_boundary_interface_cached`):** Tracks `_has_online_boundary_interface` inside the existing 60s `get_interface_stats()` refresh (zero extra RPC calls). Listening server interfaces (`TCPServerInterface`, `BackboneInterface`) with `clients == 0` are treated as offline so idle bound sockets do not falsely report WAN as online. When `if_name is None` or `mode is None`, `_is_boundary_peer()` refreshes an uninitialized/stale cache first and returns `False` if zero boundary interfaces are online. **RPC safety guardrail:** `_has_online_boundary_interface` initializes `True` (fail-closed) and is updated *only* when `get_interface_stats()` succeeds with a valid `interfaces` list, so transient `rnsd` IPC errors never disable WAN filtering.
- **`#15b` Bounded local propagation peer LRU (`note_propagation_announce_peer`, cap `512`):** `LXMFPropagationAnnounceHandler.received_announce()` records propagation peers heard on verified non-boundary interfaces into `local_propagation_peers` (and evicts them immediately if heard on `MODE_BOUNDARY`). `_is_boundary_peer()` consults this LRU strictly when `if_name is None`, protecting culled local neighbors even while WAN hubs are online (and evicts if live resolution ever returns `MODE_BOUNDARY`).
- **3 behavioral `[propagation]` config keys in `apply_config()` (no SIGHUP config-reloader added):**
  - `local_interest_ttl_days` (default `180`, min `1`, replaces hardcoded 30-day TTL while `LOCAL_INTEREST_MAX = 4096` keeps RAM bounded).
  - `filter_wan_exempt_static_peers` (default `yes`, honored consistently in both `offer_request()` and `propagation_resource_concluded()`).
  - `filter_wan_fail_closed` (default `yes`, fallback when `if_name`/`mode` is unknown and WAN is online).

---

### Patch 20 — Configurable Link Costs & Public-Testnet Propagation Mitigation (`LXMRouter.py`, `lxmd.py`)

**Locations:** `LXMRouter.PROPAGATION_LINK_COST`, `LXMRouter.__init__()`, `register_delivery_identity()`, `enable_propagation()` (`LXMF/LXMRouter.py`), `apply_config()`, `program_setup()`, `__default_lxmd_config__` (`LXMF/Utilities/lxmd.py`)

#### Root Cause
In upstream `Reticulum 1.6.2`, two transport defects interact destructively on public testnet hubs (such as `rmap.world:4242` and `rns.stoppedcold.com:4242`) whenever an LXMF propagation destination advertises a non-zero link-request stamp cost (`PROPAGATION_LINK_COST = 3.25`):
1. `RNS/Transport.py:2437` inserts transit `LINKREQUEST` packets into `Transport.link_table` without verifying the link-request stamp against `RNS.Identity.recall_link_cost()`. Any single under-stamped or pre-`1.6` `LINKREQUEST` is silently dropped at `RNS/Link.py:198`, times out at `IDX_LT_PROOF_TMO`, and poisons the hub's healthy `1-hop` route to `STATE_UNRESPONSIVE`.
2. `RNS/Transport.py:4025` answers external `PATH_REQUEST`s from cached `T0` announces on shared transport instances (`rnsd` with `enable_transport = True` + `lxmd`), which upstream hubs reject at `Transport.py:2631` (`announce_emitted > path_timebase`), preventing self-healing until the next periodic announce (3–6 hours).

Full technical root cause, minimal reproducer, and upstream-ready `RNS/Transport.py` patches are documented in [`WickedBravus/Reticulum` `1.6.2_PATCHES.md`](https://github.com/WickedBravus/Reticulum/blob/master/1.6.2_PATCHES.md).

Because edge operators cannot force public third-party hubs to upgrade `RNS` immediately, setting `PROPAGATION_LINK_COST = 0.0` is the **least intrusive edge-side mitigation**: `stamp_valid(peer_pub_bytes, 0.0, material)` always returns `True`, preventing silent proof drops at `RNS/Link.py:198` and eliminating hub path-poisoning while keeping `RNS` (`[stamps]`) and `DELIVERY_LINK_COST = 3.25` completely untouched.

#### Exact Change
- Changed `LXMRouter.PROPAGATION_LINK_COST` from `3.25` to `0.0  # change back to 3.25 when markqvist/Reticulum is patched`; kept `LXMRouter.DELIVERY_LINK_COST = 3.25` untouched.
- Added optional `propagation_link_cost=None` and `delivery_link_cost=None` kwargs to `LXMRouter.__init__()`, defaulting to `self.PROPAGATION_LINK_COST` (`0.0`) and `self.DELIVERY_LINK_COST` (`3.25`), clamping `< 0.0` to `0.0`, and wired `self.delivery_link_cost` / `self.propagation_link_cost` into `set_link_cost(...)` in `register_delivery_identity()` and `enable_propagation()`.
- Added optional float config parsing in `lxmd.py` `apply_config()` matching stock `ConfigObj` `as_float()` style (`[propagation] propagation_link_cost` and `[lxmf] delivery_link_cost`, clamped `>= 0.0`), passed both into `LXMRouter(...)`, and documented both as commented defaults in `__default_lxmd_config__`.

---

### Patch 21 — `ERROR_NO_IDENTITY` Retry Cap, Failure Backoff Gating, Uniform `0 bps` Sampling & Opt-in `static_peers_in_sync_pool` (`LXMPeer.py`, `LXMRouter.py`, `lxmd.py`)

**Locations:** `LXMPeer.MAX_IDENTIFY_RETRIES`, `LXMPeer.__init__()`, `request_failed()`, `offer_response()`, `resource_concluded()`, `link_established()`, `link_closed()` (`LXMF/LXMPeer.py`); `LXMRouter.STATIC_PEERS_IN_SYNC_POOL`, `LXMRouter.__init__()`, `sync_peers()` (`LXMF/LXMRouter.py`); `apply_config()`, `program_setup()`, `__default_lxmd_config__` (`LXMF/Utilities/lxmd.py`)

#### Root Cause
Field diagnostics on Raspberry Pi 4 propagation nodes (`autopeer = yes`, peering over public TCP testnets `rmap.world` and `rns.stoppedcold.com`) surfaced four coupled upstream `LXMF 1.3.2` sync defects:
1. **Unbounded `ERROR_NO_IDENTITY` retry spin loop (`LXMPeer.py:offer_response`):** `link_established()` fires an unacknowledged `LINKIDENTIFY` packet and immediately sends `/offer`. If a remote peer repeatedly answers `ERROR_NO_IDENTITY` (`0xf0`), `offer_response()` recursively called `link.identify()` + `self.sync()` on the same `LINK_READY` link with zero retry cap and zero delay — observed live at **~4 offers/second (`4,552` sync logs in 30 minutes, `29.50 MB` / `225 Kbps` continuous upload)** against a single remote peer (`lxmd 1.3.1`) while `0` LXMF messages succeeded.
2. **Sibling offer/transfer failures omitted backoff (`LXMPeer.py`):** `ERROR_INVALID_KEY`, `ERROR_INVALID_DATA`, `ERROR_INVALID_STAMP`, unexpected responses, `offer_response` exceptions, `request_failed()`, and failed `resource_concluded()` tore down the link and reset `state = IDLE` without arming `next_sync_attempt`, allowing broken peers to be re-picked every 24 seconds.
3. **`waiting_peers` bypassed `next_sync_attempt` (`LXMRouter.py:sync_peers`):** `if peer.alive: waiting_peers.append(peer)` ignored `next_sync_attempt` completely (only `unresponsive_peers` checked it), causing throttled (`ERROR_THROTTLED`) and backed-off `alive` peers to keep getting selected and wasting 24-second scheduler ticks. Additionally, upstream only flipped timed-out peers to `alive = False` by accident when `sync_peers()` kept calling `sync()` during backoff (`LXMPeer.py:284`).
4. **Deterministic `0 bps` head-of-line blocking & cold-boot duplicate bias (`LXMRouter.py:sync_peers`):** `unknown_speed_peers[0:min(len, len(fastest_peers))]` always sliced the first 2 `0 bps` peers in dict order. Two stuck `0 bps` peers (`0 offered, 0 outgoing`) permanently burned ~50% of every 24-second tick and starved 39 other `0 bps` peers behind them; on cold boot (all peers `0 bps`), `fastest_peers` and `unknown_speed_peers` overlapped and duplicated the first 2 peers in `peer_pool`.

#### Exact Change
- **`LXMPeer.py` (`+23 / -2`):**
  - Added `MAX_IDENTIFY_RETRIES = 2` and `self._identify_retries = 0` (reset in `link_established()` and `link_closed()`). Benign 1–2 hop `LINKIDENTIFY` races still recover on the same link; past the cap, logs a clear `RNS.LOG_WARNING`, tears down `self.link`, resets `IDLE`, and arms `next_sync_attempt = time.time() + SYNC_BACKOFF_STEP` (`720s`).
  - Armed `next_sync_attempt = time.time() + SYNC_BACKOFF_STEP` across sibling offer/transfer failure paths (`request_failed`, `ERROR_INVALID_KEY`, `ERROR_INVALID_DATA`/`ERROR_INVALID_STAMP`, unexpected response, `offer_response` exception, `resource_concluded` failure) and cleared `self.link = None` in `request_failed()`.
  - Added a 2-line timeout liveness guard in `link_closed()`: `if self.state == LXMPeer.LINK_ESTABLISHING and self.last_sync_attempt > self.last_heard: self.alive = False` so timed-out peers still transition to `Unreachable` once `sync_peers()` stops re-calling `sync()` during backoff. Upstream's `sync_backoff` and `rotate_peers()` models remain untouched.
- **`LXMRouter.py` (`+22 / -12`) & `Utilities/lxmd.py` (`+13 / -0`):**
  - Gated both `waiting_peers` (`peer.alive`) and `unresponsive_peers` on `ready_for_sync = (not hasattr(peer, "next_sync_attempt")) or time.time() > peer.next_sync_attempt`.
  - Separated measured peers (`sync_transfer_rate > 0`) from `unknown_speed_peers` (`sync_transfer_rate == 0`) and sampled `unknown_speed_peers` via `random.sample()` (with `unknown_slots = len(fastest_peers) if len(fastest_peers) > 0 else FASTEST_N_RANDOM_POOL`), mathematically guaranteeing zero duplicates in `peer_pool` and uniform cold-boot sampling.
  - Added opt-in `[propagation] static_peers_in_sync_pool` boolean (default `no` / `False` for strict upstream parity), wired to `LXMRouter(..., static_peers_in_sync_pool=...)`. When enabled, appends eligible (non-backed-off) waiting `static_peers` to `peer_pool` with strict `p not in peer_pool` deduplication and without starving discovered WAN peers.

#### Verified Case
Tested directly against official PyPI `lxmf==1.3.2` + `rns==1.6.2` via `tests/test_peer_sync_fixes.py`: stock `1.3.2` fails 6/7 checks (unbounded 20/20 `ERROR_NO_IDENTITY` loop, `17/30` ticks wasted on backed-off `alive` peer, `0` picks for `0 bps` peers past index 1, zero backoff on sibling offer failures); patched fork passes **7/7** cleanly alongside all 14 existing tests in `tests/test_scalability_patches.py` (**21/21 PASS**).

---

## Automated Verification (`tests/test_scalability_patches.py` & `tests/test_peer_sync_fixes.py`)

Twenty-one unit tests run directly against real `RNS 1.6.2` (`python3 -m unittest discover -s tests -v`):
1. Physical block accounting (`entry[7]`) vs logical wire byte size (`entry[3]` / `get_size()`).
2. Invalid-stamp LRU O(1) `/offer` skipping & sequential 10-consecutive-invalid abort.
3. Single-pool 64-item chunked early abort excluding the unvalidated tail from `invalid_stamp_ids`.
4. WAN `MODE_BOUNDARY` drop-before-stamp filter, zero false throttling, `filtered_nonlocal_ids` eviction on new local destination, and `local_interest` persistence reload.
5. Source 3 delivery-announce `hops <= 2` pre-check before RPC and fail-closed behavior on `MODE_BOUNDARY` / `"None"` / RPC errors.
6. Upstream linear `SYNC_BACKOFF_STEP = 12*60` preserved (no 720s cap) and throttle-safe `_mark_peer_inbound_liveness()` (Patch 14b).
7. `LXMPeer.to_bytes()` / `from_bytes()` schema compatibility and `local_interest_path` atomic `0600` write firing strictly on membership mutation.
8. Patch 17 (`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`): pinned `static_peers` exempted from WAN `local_interest` drop and `filtered_nonlocal_ids` `/offer` skip while non-static WAN peers remain filtered.
9. Patch 18: cold-boot `static_peers` (`last_heard == 0`) and >`MAX_UNREACHABLE` static peers never skipped by `sync_peers()`, periodic `request_path()` retry with upstream linear backoff (`720s → 1440s`), non-static stale peer culling preserved, and clean reset after `router.peer()`.
10. Patch 19 (`#15a`, `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`): grid-down WAN-offline bypass on cold boot, `TCPServerInterface`/`BackboneInterface` `clients == 0` vs `clients > 0` handling, and `rnsd` IPC failure preserving fail-closed state.
11. Patch 19 (`#15b`, `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`): bounded 512-entry `local_propagation_peers` LRU (`announce → path cull → boundary override eviction` + cap enforcement).
12. Patch 19 config keys (`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`): `local_interest_ttl_days` (180d default + custom override), `filter_wan_exempt_static_peers=no` (both resource and `/offer` stages), `filter_wan_fail_closed=no`, and `lxmd.apply_config()` parsing.
13. Patch 20 link-cost configurability: `PROPAGATION_LINK_COST == 0.0`, `DELIVERY_LINK_COST == 3.25`, `LXMRouter` kwargs + negative clamping + `set_link_cost()` application, and `lxmd.apply_config()` defaults/overrides/clamping (plus live `RNS.Identity.recall_link_cost()` verification).
14. Zero-overhead opt-in guarantee: with `filter_wan_inbound_by_local_interest=False`, `_load_local_interest()`, `note_delivery_announce_interest()`, `note_propagation_announce_peer()`, and `message_get_request()` perform zero disk writes (`~/.lxmd/local_interest`) and zero extra `rnsd` IPC calls.
15–21. Patch 21 (`tests/test_peer_sync_fixes.py`): `ERROR_NO_IDENTITY` retry cap + warning + teardown + backoff, benign 1× `ERROR_NO_IDENTITY` same-link recovery, sibling offer/transfer failure backoff, `alive` peer backoff gating + `link_closed()` timeout liveness, uniform `0 bps` sampling with zero `peer_pool` duplicates, `static_peers_in_sync_pool` OFF/ON fairness, and `lxmd.apply_config()` parsing.

---

## Upstream Suitability Notes

- **Core Bug Fixes (`#1–#9`, `#14b`, `#18`, `#21`):** Pure defect fixes (deadlocks, crashes, memory leaks, access-control/accounting bugs, inbound liveness, cold-boot `static_peers` recovery, `ERROR_NO_IDENTITY` retry storm, `alive` backoff gating, and uniform `0 bps` sampling) and clean candidates for upstream PRs to `markqvist/LXMF`.
- **Storage & Stamp-Validation Correctness/Performance (`#11`, `#12`):** Always-on storage quota correctness (`st_blocks * 512` preventing `tmpfs`/`ext4` `ENOSPC` without changing wire sizes) and invalid-stamp CPU DoS protection (`invalid_stamp_ids` LRU + chunked 10-consecutive-invalid early abort); good to keep on all nodes (`#12`'s companion `filtered_nonlocal_ids` dict stays empty unless `#13` is enabled).
- **Operational (`#10`, `#16`):** Completely inert unless an operator or `systemd` unit sends `SIGHUP`.
- **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER` (`#13`, `#15`, `#17`, `#19`):** Specifically designed for very constrained ARM gateways (e.g., 1 GB Raspberry Pi CM3 / small `tmpfs`) surviving high-volume public testnets while keeping `autopeer = yes` and `from_static_only = no`; 100% wire-compatible with upstream `LXMF 1.3.2`, disabled by default (`filter_wan_inbound_by_local_interest = no`, with **zero disk writes and zero extra `rnsd` IPC** when off), and require zero `RNS` modifications.
- **Interim Mitigation (`#20`):** `propagation_link_cost = 0.0` default + config keys is an intentional interim edge mitigation for nodes operating on unpatched `RNS 1.6.2` public testnets; operators on private patched hubs can set `propagation_link_cost = 3.25` in `~/.lxmd/config`, and the default should revert to `3.25` once upstream `markqvist/Reticulum` patches `1.6.2`.
