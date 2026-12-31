# Pro-Game Benchmark Private Prototype (Issue #15)

Bounded, private prototype for evaluating `feed.lolesports.com/livestats/v1` + `lolesports.com/api/gql` (`homeEvents`) as a source for pro-game comparisons, and for measuring wall-clock-to-in-game-clock alignment error bounds.

**Scope & guardrails:**
- Private prototype on a review branch only (`feature/pro-benchmark-prototype-issue-15`).
- No Spring Boot application changes, no public API endpoints, no frontend/UI changes, no recurring ingestion jobs.
- No API keys, no paid services, no signups.
- Polite single-threaded HTTP pacing (`--pace-ms`, default 180 ms) with persistent HTTPS keep-alive and exponential backoff on `429`/`5xx`/transient errors.

## Reproduction

Requires Python 3.10+ (standard library only; no third-party packages).

```bash
# 1. One-off bounded ingest (5-10 completed games on the latest available pro patch)
python3 prototype/pro-benchmarks/ingest_pro_games.py --limit 8 --pace-ms 150 --resume

# 2. Clock-alignment analysis + private role/champion baselines & item timings
python3 prototype/pro-benchmarks/analyze_pro_games.py
```

## Outputs (private, under `data/`)

- `data/manifest.json`: ingest metadata, patch version, HTTP request/retry counts, game list.
- `data/ddragon_items.json`: Data Dragon Summoner's Rift item catalog for the ingested patch.
- `data/raw/game_<gameId>.json`: compact per-game snapshots (early-game sub-second change frames, all `gameState` transitions, 10s window snapshots, 60s `/details` samples, and 1-second-bisected completed-item timestamps).
- `data/processed/clock_alignment.json`: per-game and aggregate clock-alignment measurements and error bounds.
- `data/processed/baselines_by_role.json`: per-role CS/gold/level@T and item timing summaries.
- `data/processed/baselines_by_role_champion.json` & `.csv`: per-(role, champion) sample table.
- `data/processed/item_timings.json` & `.csv`: per-player completed legendary & Tier-2 boots timings.
- `data/processed/per_player_samples.csv`: per-player raw + calibrated metrics at T=5, 10, 15, 20 min.

Written findings and error-bound conclusions live in [PRO_BENCHMARK_PROTOTYPE_FINDINGS.md](../../docs/PRO_BENCHMARK_PROTOTYPE_FINDINGS.md).
