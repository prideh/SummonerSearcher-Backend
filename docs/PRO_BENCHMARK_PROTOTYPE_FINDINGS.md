# Pro-Game Benchmark Private Prototype — Findings & Error Bounds (Issue #15)

**Branch:** `feature/pro-benchmark-prototype-issue-15` (review only — not merged, not deployed, zero changes to `master` or the live Spring Boot app).  
**Date:** 2026-12-31  
**Ingested Patch:** `16.22.834.8910` (latest completed pro patch available on `lolesports.com/api/gql`; Data Dragon live is `16.24.1` during the Dec offseason, Worlds 2026 was on `16.20.826.3891`).  
**Sample Size:** 8 completed pro games (80 player-games, 16 player-games per role, 57 unique `(role, champion)` pairs) from LCP P&R 2026 (`SGW vs DFM` G1–G4, `NTH vs SGW` G1–G3, `FAK vs GZ` G1).

> **Scope note:** This sample is 8 games and 16 player-games per role, so it is a measurement prototype, not a usable baseline for anything public yet.

---

## 1. Ingestion Summary & Feed Behaviour

- **Discovery:** `https://lolesports.com/api/gql` (`homeEvents` Apollo persisted query, `sha256Hash=e4da9fd0ab89ecdb783912d74799688d1f52f1edc9b87497d3409c74d9b4291a`, requiring headers `apollo-require-preflight: true`, `apollographql-client-name: Esports Web`, `apollographql-client-version: 1.0.0`). No API key required.
- **Timeline walk:** `https://feed.lolesports.com/livestats/v1/window/{gameId}?startingTime=...` (camelCase `startingTime`, 10s-aligned UTC ISO-8601) walked until `gameState == "finished"`, plus `https://feed.lolesports.com/livestats/v1/details/{gameId}` sampled at 60s intervals with 10s binary search on brackets where completed items first appear (giving 1-second item purchase timestamps with ~80% fewer `/details` requests).
- **Politeness & reliability:** Single-threaded HTTPS keep-alive with `150 ms` minimum pacing and exponential backoff. **0 HTTP retries, 0 errors** across all 8 games (`~260–340` requests per game).
- **Reproducibility:** Stdlib-only Python scripts in `prototype/pro-benchmarks/`:
  - `ingest_pro_games.py`
  - `analyze_pro_games.py`

---

## 2. Clock-Alignment Findings & Measured Error Bounds

### 2.1 Verdict

- **Naive raw elapsed feed time (`ts - firstFrameTimestamp`) is NOT acceptable** as an in-game clock proxy:
  - Every game has a systematic **+4.19s to +5.07s** pre-game offset (the first frame has `totalGold = 0` before spawn/starting gold).
  - **2 of 8 games (25%) had technical pauses** (`133.43s` in `NTH vs SGW G1` and `74.30s` in `NTH vs SGW G2`). Without pause subtraction, raw elapsed time at `T = 10:00` produced up to **`-30 CS` and `-965 gold` error** (mean absolute error `2.80 CS` / `104.39 gold` across all 80 player-games).
- **Calibrated + pause-adjusted in-game time IS viable with tight early-game error bounds (`±1.5s` for 1Hz/event timestamps, `±5s` for 10s-snapshot `@T` lookups):**
  - Every game exhibits two independent, deterministic early-game clock anchors under Patch 26.1+ (Season 16) Summoner's Rift rules:
    1. **Starting-gold transition (`0 -> 500g` across all 10 players):** occurs at `+4.31s` to `+5.07s` after `firstFrameTimestamp` (mean `+4.60s`).
    2. **Ambient (passive) gold start (`1:05` / 65s in-game; first `+2g` integer tick at `~1:06`):** detected cleanly in **8/8 games** via simultaneous `+2g` ticks across `>= 2` blue and `>= 2` red zero-CS/zero-kill players.
  - **Cross-anchor agreement:** Across all 8 games — **including `NTH vs SGW G1` across a 133.43-second pre-1:05 technical pause** — `t_gold500 - t0_ambient_calibrated` is **`+0.10s` to `+0.13s` (total spread `0.03s`)**.
  - **First mid-lane CS validation (Patch 26.1+ first wave spawns at `0:30`, meets mid `~0:55`, first melee dies `~1:00–1:02`):**
    - Calibrated pause-adjusted first mid CS: **`58.99s` to `61.99s`** (mean **`60.12s`**, total spread **`3.00s`** across 8 games).
    - Naive raw elapsed first mid CS: **`63.64s` to `197.38s`** (spread **`133.74s`**).
  - **CS@10 theoretical ceiling check:** Under Patch 26.1+ wave rules (`0:30` spawn, 30s cadence, cannon every 3rd wave from wave 3), 120 lane minions are reachable by `10:00`. Maximum observed laner CS@10 in the sample is **`107`** (consistent with pro play, no impossible overshoot).
  - **Unflagged wall-clock gaps (`> 15s` without `gameState == "paused"`):** **`0 / 8` games**.

### 2.2 Critical Feed Quirk Discovered (Pause Buffer Replay)

While `gameState == "paused"`, subsequent `startingTime` 10s requests **replay the last frozen ~10s pre-pause frame buffer** (timestamps go backwards repeatedly) until the game unpauses. Any parser that sums `paused` intervals without **strictly monotonic `rfc460Timestamp` deduplication** will corrupt pause durations. With monotonic deduplication, `NTH vs SGW G1` (`133.43s` pause) aligned back to `+0.11s` of its `gold500` anchor.

### 2.3 Per-Game Clock-Alignment Table

| Game ID | Match | Patch | Cal. Duration | `gold500` Offset | Ambient-Cal. `0:00` | `gold500 - cal0` | Pause Total | Mid 1st CS (Cal.) | Mid 1st CS (Raw) |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `117393592614464349` | FAK vs GZ G1 | 16.22.834.8910 | 29.18m | +4.37s | +4.28s | +0.10s | 0.00s | 60.99s | 65.27s |
| `117393592614464355` | NTH vs SGW G1 | 16.22.834.8910 | 34.79m | +5.07s | +4.96s | +0.11s | 133.43s | 58.99s | 197.38s |
| `117393592614464356` | NTH vs SGW G2 | 16.22.834.8910 | 31.86m | +4.74s | +4.62s | +0.12s | 74.30s | 60.00s | 64.61s |
| `117393592614464357` | NTH vs SGW G3 | 16.22.834.8910 | 35.52m | +4.77s | +4.65s | +0.12s | 0.00s | 58.99s | 63.64s |
| `117393592614464361` | SGW vs DFM G1 | 16.22.834.8910 | 29.09m | +4.80s | +4.69s | +0.12s | 0.00s | 61.99s | 66.68s |
| `117393592614464362` | SGW vs DFM G2 | 16.22.834.8910 | 35.63m | +4.35s | +4.22s | +0.12s | 0.00s | 60.00s | 64.22s |
| `117393592614464363` | SGW vs DFM G3 | 16.22.834.8910 | 37.20m | +4.42s | +4.29s | +0.13s | 0.00s | 60.00s | 64.29s |
| `117393592614464364` | SGW vs DFM G4 | 16.22.834.8910 | 30.90m | +4.31s | +4.19s | +0.12s | 0.00s | 59.99s | 64.18s |

---

## 3. Private Sample Baseline Tables (Calibrated Pause-Adjusted In-Game Time)

Stored privately under `prototype/pro-benchmarks/data/processed/` (`baselines_by_role.json`, `baselines_by_role_champion.json/.csv`, `item_timings.json/.csv`, `per_player_samples.csv`).

### 3.1 By Role (8 games = 16 player-games per role)

| Role | n | CS@5 | CS@10 | CS@15 | CS@20 | Gold@10 | Gold@15 | Lvl@10 | Tier-2 Boots | 1st Legendary | 2nd Legendary |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Top | 16 | 38.2 | 84.8 | 133.9 | 183.8 | 3,519 | 5,379 | 8.38 | 12:30.7 | 13:16.9 | 22:14.4 |
| Jungle | 16 | 34.0 | 76.5 | 117.7 | 157.9 | 3,674 | 5,795 | 7.31 | 19:46.4 | 10:59.4 | 19:30.2 |
| Mid | 16 | 37.1 | 88.9 | 137.0 | 187.4 | 3,563 | 5,494 | 8.44 | 12:06.9 | 11:57.1 | 20:09.4 |
| Bottom | 16 | 39.1 | 89.1 | 144.4 | 199.6 | 3,786 | 6,207 | 7.06 | 17:18.6 | 11:35.9 | 18:42.6 |
| Support | 16 | 6.4 | 15.1 | 23.8 | 28.4 | 2,458 | 3,704 | 5.75 | 18:38.5 | 13:54.6 | 26:09.0 |

### 3.2 Per Role + Champion Sample Table (all pairs with `n >= 2`; full 57-row table in `baselines_by_role_champion.csv`)

| Role | Champion | n | CS@10 | Gold@10 | Lvl@10 | CS@15 | Gold@15 | 1st Legendary (Mean) | 1st Item(s) Observed | 2nd Legendary (Mean) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Top | Olaf | 3 | 79.0 | 3,602 | 8.7 | 122.7 | 5,276 | 13:20.2 | Experimental Hexplate, Stridebreaker | 22:42.1 |
| Top | Ambessa | 2 | 86.0 | 3,410 | 8.0 | 133.5 | 5,412 | 10:20.5 | Eclipse | 20:50.0 |
| Top | Gnar | 2 | 98.5 | 3,658 | 8.5 | 159.5 | 5,560 | 14:21.2 | Trinity Force | 21:40.5 |
| Top | Rumble | 2 | 83.0 | 3,537 | 8.5 | 127.5 | 5,358 | 13:07.6 | Liandry's Torment | 21:22.6 |
| Jungle | Qiyana | 3 | 78.7 | 3,698 | 7.3 | 116.3 | 5,900 | 10:45.6 | Bastionbreaker, Voltaic Cyclosword | 17:33.1 |
| Jungle | Pantheon | 2 | 74.0 | 3,566 | 7.5 | 109.5 | 5,888 | 11:47.3 | Black Cleaver | 18:30.5 |
| Jungle | Skarner | 2 | 74.0 | 3,482 | 7.0 | 111.5 | 5,854 | 11:06.0 | Heartsteel | 20:26.8 |
| Mid | Aurora | 2 | 95.0 | 3,486 | 8.5 | 139.0 | 5,558 | 11:44.1 | Stormsurge | 21:57.8 |
| Mid | Galio | 2 | 95.0 | 3,712 | 9.0 | 145.5 | 5,447 | 10:05.1 | Abyssal Mask, Kaenic Rookern | 19:55.3 |
| Mid | Orianna | 2 | 93.5 | 3,696 | 8.5 | 145.5 | 5,739 | 12:04.9 | Blackfire Torch, Rod of Ages | 17:30.7 |
| Bottom | Ezreal | 3 | 86.7 | 3,495 | 7.0 | 141.7 | 5,592 | 13:00.8 | Trinity Force | 22:15.7 |
| Bottom | Jhin | 3 | 91.7 | 3,661 | 7.0 | 147.0 | 6,127 | 12:16.0 | Hubris | 17:41.8 |
| Bottom | Yunara | 2 | 97.0 | 3,999 | 7.0 | 148.5 | 6,531 | 10:37.5 | Kraken Slayer, Yun Tal Wildarrows | 16:36.1 |
| Support | Alistar | 3 | 15.0 | 2,331 | 5.7 | 23.3 | 3,560 | 15:24.1 | Zeke's Convergence | 28:32.4 |
| Support | Nautilus | 3 | 14.0 | 2,453 | 5.3 | 23.0 | 3,598 | 13:11.4 | Locket of the Iron Solari | 27:04.5 |
| Support | Karma | 2 | 16.5 | 2,535 | 5.5 | 25.5 | 3,918 | 12:02.0 | Shurelya's Battlesong | 25:33.6 |
| Support | Lulu | 2 | 16.5 | 2,662 | 6.0 | 28.0 | 3,890 | 11:44.0 | Ardent Censer | 24:01.5 |

---

## 4. What Could Not Be Measured

1. **Direct VOD / observer-overlay HUD clock verification (especially late game `20:00+`):**
   - `homeEvents` BFF provides YouTube/Twitch VOD IDs and `firstFrameTime` (the broadcast stream start UTC timestamp, not game `0:00`; `None` for the entire `NTH vs SGW` series and `offset: 0` on all 8 games). We did not download/OCR YouTube video frames or access a live Riot observer client, so **late-game cumulative drift** (past 15–35 minutes) and exact item-purchase HUD timestamps remain unverified against an external video/observer clock.
2. **Mid-game pause boundary residual error:**
   - While the pre-1:05 pause in `NTH vs SGW G1` (`133.43s`) was independently verified to `0.11s` by the subsequent `1:05` ambient-gold anchor, the mid-game pause in `NTH vs SGW G2` (`74.30s` at ~11:30) has no subsequent deterministic server-clock anchor to confirm whether `±1–3s` residual latency exists across mid-game pause/unpause boundaries.
3. **Chronobreak / remake edge cases:**
   - None of the 8 games contained a Chronobreak or remake; feed timestamp behaviour under Chronobreak is unmeasured.
4. **Live SoloQ patch `16.24` coverage:**
   - Because pro leagues are in offseason as of 2026-12-31, no pro games exist on `16.23`/`16.24` yet. All 8 ingested games are on `16.22.834.8910` (the latest pro patch available on `homeEvents`).
5. **Statistical stability per `(role, champion)`:**
   - Bounded to 8 games (`n = 1..3` per champion), so the per-champion table validates pipeline mechanics and data shape rather than providing production-grade statistical baselines.
6. **Public-use licensing / rate-limit ceiling:**
   - Feed terms remain unpublished; polite `150 ms` pacing triggered zero `429` responses, so the hard rate-limit threshold was intentionally not probed.
