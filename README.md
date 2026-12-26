# Lightweight Extensible Message Format (LXMF) — Hardened 1.3.2 Fork, Drop-In Replacement for Pis

> **Upstream Attribution, Licensing, Good-Faith Anti-Flooding Intent & Zero-Training AI Policy:**
> - **Original Author & Unmodified License:** LXMF was designed and created by **Mark Qvist** ([unsigned.io](https://unsigned.io) / [markqvist/LXMF](https://github.com/markqvist/LXMF)) as part of the [Reticulum Network Stack](https://reticulum.network). This fork preserves Mark Qvist's original [`LICENSE`](./LICENSE) (**Reticulum License**, `Copyright (c) 2020-2026 Mark Qvist`) and `setup.py` attribution **completely unmodified**, with **no relicensing or independent license grant** over upstream LXMF.
> - **Unofficial Patch Fork — Not Affiliated or Endorsed:** This repository is an **independent, unofficial community patch fork** based on upstream `markqvist/LXMF` **`v1.3.2`** (`15ca16fc37e7992cbc6c18cc936479befebad91c`), **not affiliated with, endorsed by, or officially recognized by Mark Qvist or unsigned.io**. Operators seeking the authoritative reference implementation should install upstream [`markqvist/LXMF`](https://github.com/markqvist/LXMF).
> - **Good-Faith Anti-Flooding & Ecosystem Protection:** Every modification in this fork was performed strictly in **good faith** to fix propagation-node bugs and prevent constrained ARM/Raspberry Pi gateways from **flooding or being flooded by** the shared Reticulum/LXMF ecosystem (stopping link leaks, `max_inbound_syncs` bypasses, `from_static_only` retry storms, invalid-stamp CPU storms, `tmpfs` `ENOSPC` crashes, and unsolicited WAN flood amplification). It is **not** a rewrite or competing protocol — all wire formats, cryptography, stamp rules, `/offer`/`/get` endpoints, and `LXMPeer` serialization remain **100% compatible** with stock `LXMF 1.3.2` and stock `RNS`.
> - **AI/LLM Zero-Training Compliance:** All AI-assisted work on this fork was performed exclusively under a **paid/protected Google AI account tier whose policy strictly prohibits using prompts, inputs, or source code to train AI/ML/LLM models** — ensuring no Reticulum-licensed source code was used to train any AI model in accordance with Clause 2 of [`LICENSE`](./LICENSE).

---

## Quick Patch Classification (Mandatory vs. Optional)

- **Mandatory / Core Fixes (Always Active — Good to Keep on All Nodes):**
  - **Core Upstream Bug Fixes (`#1–#9`, `#14b`, `#18`, `#21`, `#22`):** Concurrency/accounting (`#1`), `max_inbound_syncs` accept-all (`#2`), `from_static_only` ordering (`#3`), `offer_response` link leaks & crashes (`#4`), `last_sync_attempt` & manual `--sync` (`#5`), `resource_concluded` crash (`#6`), msgpack payload guards (`#7`), `validated_peer_links` memory leak (`#8`), cold-boot `static_peers` deadlocks (`#9`, `#18`), throttle-safe inbound peer liveness (`#14b`), `ERROR_NO_IDENTITY` retry cap / `alive` backoff gating / uniform `0 bps` peer sampling + opt-in `static_peers_in_sync_pool` (`#21`), and `ERROR_INVALID_KEY` re-grind cap + bounded cooldown / concurrent `propagation_entries` snapshot safety (`#22`).
  - **Storage & Stamp-Validation Correctness / Performance (`#11`, `#12`):** Physical block storage accounting (`#11`, prevents `ENOSPC` on `tmpfs`/`ext4` without altering wire transfer sizes) and invalid-stamp LRU + chunked 10-consecutive-invalid early abort (`#12`, protects against invalid-stamp CPU exhaustion; its companion `filtered_nonlocal_ids` dict stays empty unless the optional WAN filter is enabled).
  - **Operational & Interim (`#10`/`#16`, `#20`):** Lock-free `SIGHUP` re-announce (`#10`, `#16`, inert unless signaled) and `RNS 1.6.2` public-testnet `propagation_link_cost = 0.0` mitigation (`#20`, configurable; revert to `3.25` once upstream `RNS` is patched).
- **Optional — Local-Interest WAN Filter for Very Limited-Resource Edge Devices (`#13`, `#15`, `#17`, `#19`):**
  - Controlled by `filter_wan_inbound_by_local_interest` (**disabled by default: `no`**), `filter_wan_exempt_static_peers` (`yes`), `filter_wan_fail_closed` (`yes`), and `local_interest_ttl_days` (`180`).
  - When left off (`no`), `#13`, `#15`, `#17`, and `#19` perform **zero disk writes and zero extra `rnsd` IPC calls** (100% stock relay behavior). Enable only on very constrained gateways (e.g., 1 GB Raspberry Pi CM3 / small `tmpfs`) running `autopeer = yes` and `from_static_only = no` on busy public hubs.

---

## Why This Fork Exists 
(TL;DR: It allows a 1GB Ram Raspberry Pi Compute Module 3 to survive continuous operation with 16 Peer Depth & 50 Peers in 2 world-wide TCP Interfaces, Avg CPU Usage < 2%, and still propagating Offline/Direct/Opportunistic LXMF messages)

P.S: Patches #13, #15, #17, #19 are NOT needed and I created them just to experiment until I realized the issues I experienced regarding performance issues and link stability issues over major TCP Hubs was due to all the other little bugs combined plus one major RNS 1.6.2 link poisoning bug that can be completely bypassed by anyone by setting propagation_link_cost = 0.0 in LXMF, which helps a lot. The last minor bugs only became aparent once links stopped dropping and I could run LXMF for days uninterrupted exposed to global network traffic to stress test my repo. But since I use AI and I can't create Pull requests I didn't have the guts to bother to RNS/LXMF Contributors and just quietly tried to get this working for *my* needs. 

During continuous 24/7 operation of `lxmd` Propagation Nodes on resource-constrained ARM hardware (**Raspberry Pi CM3** and **Raspberry Pi 4** gateways deployed across **Location A** and **Location B**, bridging LoRa RF meshes with public TCP backbone hubs such as `rmap.world:4242`), field diagnostics surfaced two distinct classes of failure:

1. **Batch 1 — Core Propagation Sync, Accounting, Validation & Cold-Boot Defects (Bugs #1–#9 + `SIGHUP` Feature #10):** Recurring peer link leaks, permanent cold-boot static-peer sync deadlocks, bypassed `max_inbound_syncs` limits during catch-up, false `Unreachable` peer states, malformed payload crashes, unbounded link-cache growth, and zero-downtime `SIGHUP` re-announce.
2. **Batch 2 — Core Storage/Stamp/Liveness/Static-Peer/Scheduler Fixes (#11, #12, #14b, #18, #21), Operational/Interim (#16, #20), and `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER` Patches (#13, #15, #17, #19):** Real-world exposure to public backbone hubs with `autopeer = yes` and `from_static_only = no` (16,000+ small overnight propagation messages, repeated invalid-stamp re-offers, high-peer-count sync storms, and grid-down / go-bag edge cases) exposed `tmpfs` 4 KB page-amplification `ENOSPC` crashes (`#11`), multi-core ARM stamp-validation CPU exhaustion (`#12`), unsolicited non-local WAN flood amplification (`#13`, `#15`, `#17`), fail-closed blind spots during offline reboots (`#19`), and unbounded `ERROR_NO_IDENTITY` retry loops / `0 bps` scheduler head-of-line starvation (`#21`).

Every patch below is **100% wire-compatible** with stock `LXMF 1.3.2`, introduces **zero new dependencies**, requires **no fork of `RNS`**, preserves `autopeer = yes` and `LXMPeer` disk serialization (`to_bytes()` / `from_bytes()`), and is covered by automated verification tests.

---

## Summary of All Fork Patches (`v1.3.2` Base → `master`)

### Batch 1 — Core Propagation Reliability, Security & Cold-Boot Fixes (`1a5f238`, `2d380b3`, `3702d18`)

| # | Category | Problem Observed | Fix Implemented | File(s) | Commit |
|---|---|---|---|---|---|
| **1** | Concurrency / Accounting | `validating_pn_stamps_from` stored a single timestamp per peer; overlapping static-peer batches clobbered and popped the entry early, bypassing sequential validation and logging `KeyError`. | Replaced single timestamp with a per-peer integer reference count under `sequential_validation_lock`; `offer_request()` sums active batch counts. | `LXMF/LXMRouter.py` | `1a5f238` |
| **2** | Rate Limiting / DoS Guard | Accept-all offers (`len(wanted_ids) == len(transient_ids)`, returning `True`) omitted recording `accepted_offer_links[link_id] = OFFER_ACCEPTED`, bypassing `max_inbound_syncs` on empty/cold-boot vaults. | Record `accepted_offer_links[link_id] = OFFER_ACCEPTED` on accept-all offers identically to partial offers. | `LXMF/LXMRouter.py` | `1a5f238` |
| **3** | Access Control | `from_static_only` ran *after* busy/throttle checks, returning `ERROR_THROTTLED` instead of `ERROR_NO_ACCESS` to unauthorized peers and causing endless retries. | Moved `from_static_only` check immediately after `remote_hash` resolution, before busy/throttle checks. | `LXMF/LXMRouter.py` | `1a5f238` |
| **4** | State Machine / Link Leak | `offer_response()` leaked open links and wedged peers in `RESPONSE_RECEIVED` on `ERROR_NO_ACCESS` / `ERROR_THROTTLED`, crashed with `TypeError` on `ERROR_INVALID_KEY` / `ERROR_INVALID_DATA` / `ERROR_INVALID_STAMP`, and used `==` instead of `is` for booleans. | Tear down link and reset `state = IDLE` across all error codes, clear `peering_key` on `ERROR_INVALID_KEY`, use `is True`/`is False` + `elif type(response) == list:` + safe fallback. | `LXMF/LXMPeer.py` | `1a5f238` |
| **5** | Peer Liveness / CLI UX | `LXMPeer.sync()` updated `last_sync_attempt` *before* checking backoff/readiness, falsely marking healthy backed-off peers `Unreachable`; manual `lxmd --sync <hash>` did not clear backoff. | Update `last_sync_attempt` only when a sync actually starts; clear `next_sync_attempt` and `sync_backoff` in `peer_sync_request()`. | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `1a5f238` |
| **6** | Crash Fix | `LXMPeer.resource_concluded()` logged `"Aborting."` when `currently_transferring_messages is None` without returning, immediately crashing with `TypeError: 'NoneType' object is not iterable`. | Added `return` immediately after resetting `self.state = LXMPeer.IDLE`. | `LXMF/LXMPeer.py` | `1a5f238` |
| **7** | Input Validation | Inbound msgpack guards had two Python bugs: `type(data) != list and len(data) < 2` (`and` instead of `or`) and `type(data[0] == float)` (always truthy `<class 'bool'>`), risking `IndexError`/`TypeError` on malformed frames. | Fixed to `type(data) != list or len(data) < 2`, validated `type(transient_ids) == list`, and fixed timestamp guard to `(type(data[0]) == float or type(data[0]) == int)`. | `LXMF/LXMRouter.py` | `1a5f238` |
| **8** | Memory Leak | `clean_links()` only removed entries from `validated_peer_links` while iterating outbound `direct_links`, leaking closed inbound propagation link IDs indefinitely on 24/7 nodes. | Evict any `validated_peer_links` key absent from `active_link_ids` during `clean_links()`. | `LXMF/LXMRouter.py` | `1a5f238` |
| **9** | Cold-Boot Sync Deadlock | Compound 3-part deadlock on cold boot: `if peer in self.static_peers:` compared an `LXMPeer` object against `bytes` hashes (always `False`); `generate_peering_key()` set `self.identity` without `self.destination`, permanently skipping destination creation in `sync()`; incoming peer announces did not call `resolve_identity()`. | Fixed `peer.destination_hash in self.static_peers`, decoupled `self.destination` construction (`if self.destination == None and self.identity != None:`) in `sync()` and `generate_peering_key()`, and call `peer.resolve_identity()` on announces. | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `2d380b3` |
| **10** | Operational Feature | After public TCP hub disconnects (`rmap.world:4242`), hubs dropped inbound routes to edge Pis using long LoRa-safe announce intervals (`360` min) until the next scheduled announce or a disruptive `lxmd` restart. | Added an async-signal-safe POSIX `SIGHUP` handler (`reannounce_event`) in `lxmd` so `systemctl reload lxmd` triggers immediate delivery + propagation re-announce with zero downtime or dropped transfers. | `LXMF/Utilities/lxmd.py` | `3702d18` |

---

### Batch 2 — Core Fixes (#11, #12, #14b, #18, #21, #22), Operational/Interim (#16, #20) & `OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER` Patches (#13, #15, #17, #19) (`4a2fa1e`, `46b904c`, `458c506`, `eb1e882`, `e6123bd`, `d370795`, `56aa59a`, `HEAD`)

> **Scope Legend:** Mandatory/core fixes (`#1–#9`, `#11`, `#12`, `#14b`, `#18`, `#21`, `#22`) apply to all deployments (storage correctness, stamp CPU DoS guard, and upstream bug fixes). Only patches tagged **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** (`#13`, `#15`, `#17`, `#19`) belong to the opt-in WAN local-interest filter (`filter_wan_inbound_by_local_interest = yes`), which stays completely off by default (`no`) and is intended only for very constrained gateways (e.g., 1 GB Raspberry Pi CM3 / small `tmpfs`) running `autopeer = yes` and `from_static_only = no` on busy public hubs.

| # | Scope | Category | Problem Observed | Fix Implemented | File(s) | Commit |
|---|---|---|---|---|---|---|
| **11** | **Core Fix (Storage Correctness)** | Storage / `tmpfs` Quota | On Linux `tmpfs` (4 KB page allocation), 16,000+ tiny ~500–900 B `rmap.world` propagation messages consume **4 KB each** (~64 MB physical RAM) while `os.path.getsize()` only reports ~10–14 MB logical bytes — triggering `ENOSPC` long before `message_storage_limit` prunes the store. | Kept `propagation_entries[tid][3]` as **logical byte size** so `get_size()` and `LXMPeer.sync()` wire transfer limits stay 100% unchanged, and added `entry[7]` storing physical allocated bytes (`st_blocks * 512`, falling back to `st_size`). `message_storage_size()`, `clean_message_store()`, and `get_weight()` now account by physical allocated bytes. | `LXMF/LXMRouter.py` | `4a2fa1e` |
| **12** | **Core Fix (Stamp CPU DoS)** | Stamp CPU DoS / Re-Offer Storm | Repeated offers of already-rejected invalid-stamp messages and large poisoned batches saturated CM3 / Pi 4 CPUs across `multiprocessing` validation workers, starving local LoRa/LAN messaging. | Added two bounded `OrderedDict` LRUs under `inbound_filter_lru_lock`: `invalid_stamp_ids` (cap `4,096`) and `filtered_nonlocal_ids` (cap `16,384`; stays empty unless optional WAN filter `#13` is enabled), skipped in O(1) inside `offer_request()`. Extended `LXStamper.validate_pn_stamps()` with backwards-compatible `max_consecutive_invalid=10` and `return_invalid_ids=True`: sequential mode breaks after 10 consecutive invalid stamps; pooled mode opens **one** `multiprocessing.Pool` and evaluates `PN_VALIDATION_CHUNK_SIZE = 64` chunks inside it, breaking early after 10 consecutive invalid stamps and recording **only** actually-validated invalid IDs (never the unvalidated tail). | `LXMF/LXStamper.py`, `LXMF/LXMRouter.py` | `4a2fa1e` |
| **13** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | WAN Flood / Local-Interest Filter | Peering with high-traffic WAN hubs (`rmap.world`) while keeping `autopeer = yes` and `from_static_only = no` flooded edge CM3/Pi 4 nodes with thousands of global propagation messages addressed to unrelated destinations, burning CPU on stamp validation and evicting local RF/LAN messages. | Added opt-in `filter_wan_inbound_by_local_interest` (default `False` in LXMF; performs **zero disk writes and zero extra `rnsd` IPC calls** when disabled; enable via `[propagation]` in `~/.lxmd/config`) with atomic `0600` persistence at `~/.lxmd/local_interest` (rolling 180-day default TTL, cap `4,096`, written **only** on membership mutation). Tracks local interest from 3 sources: (1) `prioritised_list` + `delivery_destinations`, (2) authenticated fetching clients in `message_get_request()`, and (3) local/RF/LAN delivery announces (`hops <= 2`, failing closed on `MODE_BOUNDARY` or unknown interface). Uses a lazy 60s-TTL `get_interface_stats()` cache (zero background threads) to filter inbound peer transfers from `MODE_BOUNDARY` WAN peers **before** stamp validation — keeping `invalid_message_count` accurate (zero false peer throttling), keeping local RF/LAN/AutoInterface peering untouched, and evicting matching hashes from `filtered_nonlocal_ids` when a new local destination registers. | `LXMF/LXMRouter.py`, `LXMF/Handlers.py`, `LXMF/Utilities/lxmd.py` | `4a2fa1e` |
| **14b** | **Core Bug Fix** | Peer Liveness Recovery | Healthy authenticated inbound `/offer` requests or clean propagation resource transfers proved bidirectional peer liveness, yet stock `1.3.2` never refreshed `peer.alive`/`peer.last_heard` or cleared stale outbound failure backoff until the next periodic announce. | Added `_mark_peer_inbound_liveness()` on accepted `/offer` and clean peer resource completion (even if 100% filtered as non-local): marks `alive = True` / updates `last_heard`, and clears `sync_backoff` & `next_sync_attempt` **only** when `peer.sync_backoff > 0` so active remote `ERROR_THROTTLED` windows (`sync_backoff == 0`) are strictly respected. Upstream linear `SYNC_BACKOFF_STEP = 12*60` is preserved unchanged for RF/LoRa airtime hygiene. | `LXMF/LXMRouter.py` | `4a2fa1e` |
| **15** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | WAN Filter Hardening (Fail-Closed) | Unpeered public WAN propagation nodes 2+ hops away (whose `lxmf.propagation` destination hash had no cached path table entry in `rnsd`) returned `if_name is None` in `_is_boundary_peer()`, failing open (`False`) and bypassing `filter_wan_inbound_by_local_interest = yes` — flooding edge 48 MB vaults to 99.8% with 10,000+ unpeered global messages and starving local/static peer sync queues. | Hardened `LXMRouter._is_boundary_peer()` to **fail closed** (`return True`) whenever `if_name is None` or `mode is None`, while explicitly exempting `LocalInterface[` and `Shared Instance[` (`return False`) and non-`MODE_BOUNDARY` local RF/LAN/AutoInterface paths (`mode != MODE_BOUNDARY`). | `LXMF/LXMRouter.py` | `46b904c` |
| **16** | Operational (`SIGHUP`) | Signal Safety (`SIGHUP`) | `_handle_sighup()` called `threading.Event.set()` inside a Python signal handler on the main thread; because `threading.Event` acquires a non-reentrant lock, a `SIGHUP` arriving while the main loop held that lock (`wait()`/`clear()`) could theoretically self-deadlock `lxmd`. | Replaced `reannounce_event` (`threading.Event`) with a lock-free module boolean (`reannounce_requested = False`, leaving prior `reannounce_event` lines commented for reference) polled in the `time.sleep(1.0)` main loop and cleared before re-announcing. | `LXMF/Utilities/lxmd.py` | `458c506` |
| **17** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | Static Peer WAN Sync Exemption | When `filter_wan_inbound_by_local_interest = yes` was enabled across WAN hubs (`mode = boundary`), inbound propagation transfers from explicitly pinned `static_peers` were filtered against `local_interest` (and blocked in `offer_request()` if an unpeered WAN peer had previously populated `filtered_nonlocal_ids`), silently dropping offline messages between paired static gateways while the sender marked them `handled`. | Exempted pinned `static_peers` (`remote_hash not in self.static_peers`) from the pre-validation `local_interest` drop in `propagation_resource_concluded()` and from the `filtered_nonlocal_ids` skip in `offer_request()`. Random public WAN peers remain strictly filtered (including Patch 15 fail-closed protection), and PoW stamp/peering-key validation still applies to all peers. | `LXMF/LXMRouter.py` | `eb1e882` |
| **18** | **Core Bug Fix** | Cold-Boot `static_peers` Deadlock | At startup, a `static_peer` whose identity was not yet cached initialized with `last_heard = 0` and sent `request_path()` only once. Because `sync_peers()` checked `time.time() > peer.last_heard + MAX_UNREACHABLE` before the `else:` sync branch, `last_heard == 0` permanently skipped the static peer; even if called directly, `LXMPeer.sync()` gated `request_path()` behind `stamp_costs_known`, stranding static peers until manual `rnpath` or the next multi-hour announce. | Excluded `self.static_peers` from the `MAX_UNREACHABLE` branch in `sync_peers()`, allowed unresolved cold-boot static peers (`last_heard == 0` with missing stamp/peering costs) to enter `unresponsive_peers` when backoff expires, and retried `self.router.request_path(self.destination_hash)` using upstream RF-safe linear backoff (`self.sync_backoff += LXMPeer.SYNC_BACKOFF_STEP`) inside `LXMPeer.sync()` when `not stamp_costs_known` (preserving Bug 5a `last_sync_attempt` semantics). | `LXMF/LXMRouter.py`, `LXMF/LXMPeer.py` | `eb1e882` |
| **19** | **`OPTIONAL — LIMITED-RESOURCE EDGE WAN FILTER`** | Grid-Down Resilience & WAN Filter Tuning | Under Patch 15's fail-closed `_is_boundary_peer()`, a cold reboot with WAN unplugged (or RNS 1.6.2 path culling of a non-static local LAN/LoRa neighbor) returned `if_name is None` and silently dropped local emergency syncs; 30-day `LOCAL_INTEREST_TTL` also expired standby "go-bag" devices after a month. | Added `#15a` **grid-down WAN-offline bypass** inside `_refresh_interface_mode_cache_unlocked()` (bypasses fail-closed when zero `MODE_BOUNDARY` interfaces are online, treating listening `TCPServerInterface`/`BackboneInterface` with `clients == 0` as offline, refreshing uninitialized cold-boot cache before checking, and preserving last-known / fail-closed `True` on `rnsd` IPC errors); added `#15b` bounded 512-entry `local_propagation_peers` LRU populated from local non-boundary propagation announces (consulted only when `if_name is None`, evicted immediately if heard on `MODE_BOUNDARY`); raised default `LOCAL_INTEREST_TTL` to **180 days** and exposed `local_interest_ttl_days`, `filter_wan_exempt_static_peers`, and `filter_wan_fail_closed` in `[propagation]`. | `LXMF/LXMRouter.py`, `LXMF/Handlers.py`, `LXMF/Utilities/lxmd.py` | `e6123bd` |
| **20** | Interim RNS 1.6.2 Mitigation | Public-Testnet Propagation Mitigation & Link-Cost Config | In upstream `Reticulum 1.6.2`, transit hubs do not pre-validate `LINKREQUEST` stamps before `link_table` insertion (`RNS/Transport.py:2437`), and shared transport instances (`rnsd + lxmd`) replay stale `T0` cached announces on external `PATH_REQUEST`s (`RNS/Transport.py:4025`). Any single pre-`1.6` or under-stamped `LINKREQUEST` targeting a propagation node with `PROPAGATION_LINK_COST = 3.25` triggers silent drop at `RNS/Link.py:198`, poisoning the hub path to `PATH_UNRESPONSIVE` and dropping offline propagation syncs for hours. See [`WickedBravus/Reticulum` `1.6.2_PATCHES.md`](https://github.com/WickedBravus/Reticulum/blob/master/1.6.2_PATCHES.md). | Changed `LXMRouter.PROPAGATION_LINK_COST` default from `3.25` to `0.0` (with `# change back to 3.25 when markqvist/Reticulum is patched`) while leaving `DELIVERY_LINK_COST = 3.25` untouched — the least intrusive edge-side mitigation for nodes on public testnets until upstream `Reticulum` is patched. Exposed optional `propagation_link_cost` (`[propagation]`) and `delivery_link_cost` (`[lxmf]`) floats in `LXMRouter.__init__()` and `lxmd.py` (clamped `>= 0.0`). | `LXMF/LXMRouter.py`, `LXMF/Utilities/lxmd.py` | `d370795` |
| **21** | **Core Bug Fix** | Sync Storm / Scheduler Starvation | Four coupled upstream `1.3.2` sync defects observed live on public testnets: (1) `offer_response()` retried `ERROR_NO_IDENTITY` recursively with no cap or delay (observed 4×/sec, 4,552 offers / 30m, ~225 Kbps continuous upload loop); (2) sibling offer/transfer failures (`ERROR_INVALID_*`, `request_failed`, `Resource.FAILED`) tore down without arming `next_sync_attempt`; (3) `sync_peers()` ignored `next_sync_attempt` whenever `peer.alive` was `True`; and (4) `unknown_speed_peers[0:2]` deterministically head-of-line blocked all other `0 bps` peers (and could duplicate entries on cold boot). | Capped `ERROR_NO_IDENTITY` retries to `MAX_IDENTIFY_RETRIES = 2` per link (preserving benign 1-hop race recovery) with `LOG_WARNING`, clean teardown, and `SYNC_BACKOFF_STEP` (`720s`) backoff; armed `SYNC_BACKOFF_STEP` on sibling offer/transfer failure branches; added 2-line `link_closed()` timeout guard (`state == LINK_ESTABLISHING` & `last_sync_attempt > last_heard` → `alive = False`); gated `waiting_peers` on `next_sync_attempt`; separated `STR > 0` from uniformly `random.sample()`d `0 bps` peers (zero duplicates); and added opt-in `static_peers_in_sync_pool` (default `no`/`False`) to include eligible waiting `static_peers` in `peer_pool`. | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py`, `LXMF/Utilities/lxmd.py` | `56aa59a` |
| **22** | **Core Bug Fix** | `ERROR_INVALID_KEY` Re-Grind Loop & Message-Store Iteration Race | Two defects observed during 24/7 public-hub peering: (1) when an `lxmd 1.3.2` node (non-expanded `WORKBLOCK_EXPAND_ROUNDS_PEERING = 0` keys) auto-peered with a legacy `lxmd 1.2.1` node (25-round expanded keys only) or any peer persistently returning `ERROR_INVALID_KEY`, `offer_response()` cleared `peering_key = None` and backed off a flat 12 min forever without capping retries or freeing the peer slot (observed 157 consecutive PoW re-grinds in 34 h, `0` sent); and (2) `message_storage_size()` / `clean_message_store()` iterated `propagation_entries` without snapshotting items/values, raising `RuntimeError: dictionary changed size during iteration` when inbound propagation messages arrived concurrently. | Capped consecutive `ERROR_INVALID_KEY` rejections at `MAX_INVALID_KEY_RETRIES = 2` (resetting on accepted offers, manual `--sync`, or changed `peering_cost`/`metadata`), breaking peering for discovered peers with a bounded 24 h / 512-entry `invalid_key_cooldown` LRU (auto-cleared immediately if the peer announces an updated version/metadata or peering cost) and escalating static-peer backoff exponentially up to `6 h` (`INVALID_KEY_STATIC_BACKOFF_MAX`, preserved across unchanged announces). Snapshotted `list(self.propagation_entries.values())` / `list(self.propagation_entries.items())` with `.pop(..., None)` in `message_storage_size()` and `clean_message_store()`. | `LXMF/LXMPeer.py`, `LXMF/LXMRouter.py` | `HEAD` |

For deep line-by-line technical breakdowns of every patch, see [`PATCH_NOTES_1.3.2.md`](./PATCH_NOTES_1.3.2.md).

---

## Configuration Directives Added by This Fork

All new behavior is either strictly bug-fix or **opt-in** so existing configurations behave identically until enabled:

```ini
[propagation]
  # Opt-in (default: no). When enabled, inbound propagation transfers arriving from
  # MODE_BOUNDARY WAN interfaces (e.g., public TCP hubs like rmap.world) are filtered
  # against locally interested destinations BEFORE stamp validation.
  # Local RF, LoRa, LAN, AutoInterface, non-boundary peers, and pinned static_peers are never filtered.
  filter_wan_inbound_by_local_interest = yes

  # Optional tuning keys (applied at startup via apply_config(); only active when filter_wan_inbound_by_local_interest = yes):
  # Rolling local-interest TTL in days for standby/go-bag devices (default: 180, min: 1).
  local_interest_ttl_days = 180
  # Exempt configured static_peers from WAN local-interest filtering & filtered_nonlocal_ids skip (default: yes).
  filter_wan_exempt_static_peers = yes
  # Fail closed when a peer's next-hop interface is unknown and at least one MODE_BOUNDARY interface is online (default: yes).
  filter_wan_fail_closed = yes

  # Optional Reticulum link-request stamp cost for the propagation destination (default: 0.0; clamped >= 0.0).
  # Mitigates upstream Reticulum 1.6.2 transit path-poisoning on public testnets without patching RNS;
  # see https://github.com/WickedBravus/Reticulum/blob/master/1.6.2_PATCHES.md
  propagation_link_cost = 0.0  # change back to 3.25 when markqvist/Reticulum is patched

  # Opt-in scheduler fairness toggle (default: no for upstream parity).
  # When enabled, eligible (non-backed-off) waiting static_peers are included in the
  # sync selection pool alongside discovered peers without duplicates or WAN starvation.
  # static_peers_in_sync_pool = no

[lxmf]
  # Optional Reticulum link-request stamp cost for the delivery destination (default: 3.25; clamped >= 0.0).
  # delivery_link_cost = 3.25
```

- **Local-interest persistence:** Automatically stored at `<configdir>/local_interest` (`0600` permissions, atomic temp-file swap, written only when membership changes, 180-day default rolling TTL, max 4,096 hashes) **only when `filter_wan_inbound_by_local_interest = yes`** — when disabled (default), the filter performs **zero disk writes and zero extra `rnsd` IPC calls**.
- **Zero-downtime re-announce (`SIGHUP`):** Send `kill -HUP <lxmd_pid>` or configure `ExecReload=/bin/kill -HUP $MAINPID` in `lxmd.service` to re-announce delivery and propagation destinations without interrupting transfers (note: `SIGHUP` triggers re-announce only; config file changes apply on restart).

---

## Installing This Fork & Running Tests

Install directly from this repository into a Python virtual environment (requires stock `rns` already installed):

```bash
pip install --no-deps --force-reinstall "lxmf @ git+https://github.com/WickedBravus/LXMF.git@master"
```

Run the included unit test suite (`tests/test_scalability_patches.py` and `tests/test_peer_sync_fixes.py`):

```bash
python3 -m unittest discover -s tests -v
```

---

## Upstream LXMF Overview & Documentation

The sections below are retained from Mark Qvist's upstream `LXMF` documentation for convenience.

> [!WARNING]
> Several hastily launched, incorrect, and in most cases entirely LLM-generated fakes of LXMF and associated tools are currently being circulated and marketed. Most of these "projects" violate the open source license that LXMF was published under, but claim independent ownership and license grants. Such claims or grants are **not** legally valid, and **not** recognized by the LXMF authors and copyright holders.
>
> For software and projects recognized by the Reticulum community, see the [Programs Using Reticulum](https://reticulum.network/manual/software.html) chapter of the Reticulum Manual.

LXMF is a simple and flexible messaging format and delivery protocol that allows a wide variety of implementations, while using as little bandwidth as possible. It is built on top of [Reticulum](https://reticulum.network) and offers zero-conf message routing, end-to-end encryption and Forward Secrecy, and can be transported over any kind of medium that Reticulum supports.

LXMF is efficient enough that it can deliver messages over extremely low-bandwidth systems such as packet radio or LoRa. Encrypted LXMF messages can also be encoded as QR-codes or text-based URIs, allowing completely analog *paper message* transport.

User-facing clients built on LXMF include:
- [Sideband](https://unsigned.io/sideband)
- [MeshChatX](https://meshchatx.com/)
- [Nomad Network](https://unsigned.io/nomadnet)
- [Columba](https://github.com/torlando-tech/columba)

Community-provided tools and utilities for LXMF include:
- [LXMFy](https://lxmfy.quad4.io/)
- [LXMF-Bot](https://github.com/randogoth/lxmf-bot)
- [LXMF Messageboard](https://github.com/chengtripp/lxmf_messageboard)
- [LXMEvent](https://github.com/faragher/LXMEvent)
- [RangeMap](https://github.com/faragher/RangeMap)
- [LXMF Tools](https://github.com/SebastianObi/LXMF-Tools)

### Message Structure

LXMF messages follow this general structure:
- **Destination** (16-byte Reticulum destination hash)
- **Source** (16-byte Reticulum destination hash)
- **Ed25519 Signature** (64-byte signature of Destination, Source, Payload, and message-id)
- **Payload** ([msgpacked](https://msgpack.org) 4-element list):
  1. **Timestamp** (double-precision UNIX epoch float)
  2. **Content** (optional message body)
  3. **Title** (optional message title)
  4. **Fields** (optional extensible dictionary)

1. A message is identified by its **message-id** (SHA-256 of Destination, Source, and Payload), inferred rather than transmitted. When encrypted at rest on a Propagation Node, a **transient-id** is used in storage and transit.
2. Total wire overhead on default Reticulum settings is **111 bytes** (16 + 16 + 64 + msgpack framing).

### Propagation Nodes & The LXM Router

LXM Propagation Nodes store and forward encrypted messages for offline recipients and automatically peer with neighboring nodes to form a distributed message store.

```python
import LXMF

lxm_router = LXMF.LXMRouter()
message = LXMF.LXMessage(destination, source, "This is a short, simple message.")
lxm_router.handle_outbound(message)
```

- **Link delivery (default):** Ephemeral AES-128 keys derived via ECDH on Curve25519 (Forward Secrecy).
- **Opportunistic delivery:** Single-packet per-packet ECDH Curve25519 encryption.
- **GROUP delivery:** Symmetric AES-128 key of the Reticulum GROUP destination.

For full examples, see [`docs/example_receiver.py`](./docs/example_receiver.py), [`docs/example_sender.py`](./docs/example_sender.py), and the [Reticulum Manual](https://reticulum.network/manual/).

### Daemon (`lxmd`)

The package includes the `lxmd` propagation node and message router daemon:

```text
$ lxmd --help
usage: lxmd [-h] [--config CONFIG] [--rnsconfig RNSCONFIG] [-p] [-i PATH] [-v] [-q] [-s] [--exampleconfig] [--version]

Lightweight Extensible Messaging Daemon
```

Run `lxmd --exampleconfig` to print a commented configuration file.

### Support Upstream LXMF & Reticulum Development

Please support the original creator of Reticulum and LXMF (**Mark Qvist**) via the official upstream channels:

- **Monero:** `84FpY1QbxHcgdseePYNmhTHcrgMX4nFfBYtz2GKYToqHVVhJp8Eaw1Z1EedRnKD19b3B8NiLCGVxzKV17UMmmeEsCrPyA5w`
- **Bitcoin:** `bc1pgqgu8h8xvj4jtafslq396v7ju7hkgymyrzyqft4llfslz5vp99psqfk3a6`
- **Ethereum:** `0x91C421DdfB8a30a49A71d63447ddb54cEBe3465E`
- **Liberapay:** https://liberapay.com/Reticulum/
- **Ko-Fi:** https://ko-fi.com/markqvist

### Caveat Emptor

LXMF is beta software and has not been externally security audited. See [`LICENSE`](./LICENSE) for full licensing terms.
