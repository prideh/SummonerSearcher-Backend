#!/usr/bin/env python3
"""
Bounded one-off pro-game ingest prototype (Issue #15).

Discovers 5-10 completed pro games on the latest available patch via the
lolesports.com GraphQL BFF (homeEvents persisted query), walks
feed.lolesports.com/livestats/v1/window/{gameId} in 10s steps until
gameState == "finished", and pinpoints completed-item purchase timestamps via
coarse 60s + binary-search 10s /details/{gameId} calls.

Polite single-threaded pacing with exponential backoff; no API keys, no
recurring jobs, no writes to the live application.
"""

from __future__ import annotations

import argparse
import http.client
import json
import random
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BFF_URL = "https://lolesports.com/api/gql"
FEED_BASE = "https://feed.lolesports.com/livestats/v1"
DDRAGON_VERSIONS_URL = "https://ddragon.leagueoflegends.com/api/versions.json"
DDRAGON_ITEMS_URL = "https://ddragon.leagueoflegends.com/cdn/{version}/data/en_US/item.json"

DEFAULT_HOME_EVENTS_SHA256 = (
    "e4da9fd0ab89ecdb783912d74799688d1f52f1edc9b87497d3409c74d9b4291a"
)

USER_AGENT = "SummonerSearcher-PrivatePrototype/0.1 (bounded-research; +https://github.com/prideh/SummonerSearcher-Backend/issues/15)"


def parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def fmt_iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def floor10(dt: datetime) -> datetime:
    return dt.astimezone(timezone.utc).replace(second=(dt.second // 10) * 10, microsecond=0)


class PoliteHttpClient:
    def __init__(self, pace_ms: int = 180, max_retries: int = 5, timeout_s: int = 20):
        self.pace_s = max(0.0, pace_ms / 1000.0)
        self.max_retries = max_retries
        self.timeout_s = timeout_s
        self._last_req_ts = 0.0
        self._conns: dict[str, http.client.HTTPSConnection] = {}
        self._ssl_ctx = ssl.create_default_context()
        self.stats = {"requests": 0, "retries": 0, "errors": 0, "http_204": 0}

    def _get_conn(self, host: str) -> http.client.HTTPSConnection:
        conn = self._conns.get(host)
        if conn is None:
            conn = http.client.HTTPSConnection(host, timeout=self.timeout_s, context=self._ssl_ctx)
            self._conns[host] = conn
        return conn

    def _reset_conn(self, host: str) -> None:
        conn = self._conns.pop(host, None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def close(self) -> None:
        for host in list(self._conns.keys()):
            self._reset_conn(host)

    def get_json(self, url: str, headers: dict[str, str] | None = None) -> dict[str, Any] | list[Any] | None:
        parsed = urllib.parse.urlsplit(url)
        host = parsed.netloc
        path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        req_headers = {
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Connection": "keep-alive",
        }
        if headers:
            req_headers.update(headers)

        for attempt in range(self.max_retries + 1):
            now = time.monotonic()
            wait = self.pace_s - (now - self._last_req_ts)
            if wait > 0:
                time.sleep(wait)
            self._last_req_ts = time.monotonic()
            self.stats["requests"] += 1

            try:
                conn = self._get_conn(host)
                conn.request("GET", path, headers=req_headers)
                resp = conn.getresponse()
                raw_bytes = resp.read()
                status = resp.status
                retry_after = resp.getheader("Retry-After")
            except (http.client.HTTPException, OSError, TimeoutError) as exc:
                self._reset_conn(host)
                if attempt < self.max_retries:
                    delay = (1.5 * (2**attempt)) + random.uniform(0.1, 0.5)
                    self.stats["retries"] += 1
                    print(
                        f"  [backoff] {type(exc).__name__} on {url[:90]}... sleeping {delay:.1f}s (attempt {attempt + 1}/{self.max_retries})",
                        file=sys.stderr,
                    )
                    time.sleep(delay)
                    continue
                self.stats["errors"] += 1
                raise

            if status == 204:
                self.stats["http_204"] += 1
                return None
            if status == 404:
                return None
            if 200 <= status < 300:
                body = raw_bytes.decode("utf-8")
                if not body.strip():
                    return None
                return json.loads(body)

            retryable = status in (429, 500, 502, 503, 504)
            if retryable and attempt < self.max_retries:
                if retry_after and retry_after.isdigit():
                    delay = float(retry_after)
                else:
                    delay = (1.5 * (2**attempt)) + random.uniform(0.1, 0.5)
                self.stats["retries"] += 1
                print(
                    f"  [backoff] HTTP {status} on {url[:90]}... sleeping {delay:.1f}s (attempt {attempt + 1}/{self.max_retries})",
                    file=sys.stderr,
                )
                time.sleep(delay)
                continue

            self.stats["errors"] += 1
            raise urllib.error.HTTPError(url, status, f"HTTP {status}", None, None)
        return None


def fetch_completed_events(client: PoliteHttpClient, sha256_hash: str, page_size: int = 40) -> list[dict[str, Any]]:
    params = urllib.parse.urlencode(
        {
            "operationName": "homeEvents",
            "variables": json.dumps(
                {
                    "hl": "en-US",
                    "sport": ["lol"],
                    "eventState": ["completed"],
                    "eventType": "match",
                    "pageSize": page_size,
                },
                separators=(",", ":"),
            ),
            "extensions": json.dumps(
                {"persistedQuery": {"version": 1, "sha256Hash": sha256_hash}},
                separators=(",", ":"),
            ),
        }
    )
    url = f"{BFF_URL}?{params}"
    headers = {
        "apollo-require-preflight": "true",
        "apollographql-client-name": "Esports Web",
        "apollographql-client-version": "1.0.0",
        "Referer": "https://lolesports.com/en-US",
    }
    data = client.get_json(url, headers=headers)
    if not isinstance(data, dict):
        raise RuntimeError("Unexpected response from lolesports BFF homeEvents")
    return data.get("data", {}).get("esports", {}).get("events", [])


def fetch_ddragon_items(client: PoliteHttpClient, major_minor: str) -> tuple[str, dict[int, dict[str, Any]]]:
    versions = client.get_json(DDRAGON_VERSIONS_URL)
    if not isinstance(versions, list) or not versions:
        raise RuntimeError("Could not fetch Data Dragon versions")
    matched = next((v for v in versions if v.startswith(f"{major_minor}.")), versions[0])
    raw = client.get_json(DDRAGON_ITEMS_URL.format(version=matched))
    assert isinstance(raw, dict)
    catalog: dict[int, dict[str, Any]] = {}
    for item_id_str, info in raw.get("data", {}).items():
        if not item_id_str.isdigit():
            continue
        item_id = int(item_id_str)
        gold = info.get("gold", {})
        tags = info.get("tags", [])
        into = info.get("into", [])
        maps = info.get("maps", {})
        # Summoner's Rift = map 11
        if maps and not maps.get("11", True):
            continue
        depth = info.get("depth", 1)
        total_gold = int(gold.get("total", 0))
        is_boots = "Boots" in tags
        # Completed legendary item: >= 2000g, purchasable, not a consumable/trinket,
        # and either no `into` upgrades or only Ornn Masterwork (>= 7000 id) upgrades.
        non_ornn_into = [x for x in into if x.isdigit() and int(x) < 7000]
        is_completed_legendary = (
            total_gold >= 2000
            and not is_boots
            and "Consumable" not in tags
            and "Trinket" not in tags
            and len(non_ornn_into) == 0
        )
        is_tier2_boots = is_boots and total_gold >= 900 and depth >= 2
        catalog[item_id] = {
            "id": item_id,
            "name": info.get("name", str(item_id)),
            "totalGold": total_gold,
            "depth": depth,
            "tags": tags,
            "isCompletedLegendary": is_completed_legendary,
            "isTier2Boots": is_tier2_boots,
        }
    return matched, catalog


def compact_window_frame(frame: dict[str, Any]) -> dict[str, Any]:
    def team_summary(team: dict[str, Any]) -> dict[str, Any]:
        return {
            "totalGold": team.get("totalGold"),
            "inhibitors": team.get("inhibitors"),
            "towers": team.get("towers"),
            "barons": team.get("barons"),
            "totalKills": team.get("totalKills"),
            "dragons": team.get("dragons", []),
            "participants": [
                {
                    "participantId": p.get("participantId"),
                    "totalGold": p.get("totalGold"),
                    "level": p.get("level"),
                    "kills": p.get("kills"),
                    "deaths": p.get("deaths"),
                    "assists": p.get("assists"),
                    "creepScore": p.get("creepScore"),
                }
                for p in team.get("participants", [])
            ],
        }

    return {
        "rfc460Timestamp": frame.get("rfc460Timestamp"),
        "gameState": frame.get("gameState"),
        "blueTeam": team_summary(frame.get("blueTeam", {})),
        "redTeam": team_summary(frame.get("redTeam", {})),
    }


def frame_change_sig(frame: dict[str, Any]) -> tuple[Any, ...]:
    b = tuple(
        (p["totalGold"], p["creepScore"], p["level"], p["kills"], p["deaths"])
        for p in frame["blueTeam"]["participants"]
    )
    r = tuple(
        (p["totalGold"], p["creepScore"], p["level"], p["kills"], p["deaths"])
        for p in frame["redTeam"]["participants"]
    )
    return (frame["gameState"], b, r)


def ingest_game(
    client: PoliteHttpClient,
    game_entry: dict[str, Any],
    item_catalog: dict[int, dict[str, Any]],
    max_minutes: int = 75,
) -> dict[str, Any]:
    game_id = game_entry["gameId"]
    print(
        f"[ingest] gameId={game_id} ({game_entry['league']} | {' vs '.join(game_entry['teams'])} G{game_entry['gameNumber']})",
        flush=True,
    )

    init_data = client.get_json(f"{FEED_BASE}/window/{game_id}")
    if not isinstance(init_data, dict) or not init_data.get("frames"):
        raise RuntimeError(f"No initial window frames for gameId={game_id}")

    metadata = init_data.get("gameMetadata", {})
    first_ts = init_data["frames"][0]["rfc460Timestamp"]
    t0_dt = parse_iso(first_ts)
    t0_aligned = floor10(t0_dt)

    early_frames: list[dict[str, Any]] = []
    window_snapshots: list[dict[str, Any]] = []
    pause_transitions: list[dict[str, Any]] = []
    finished_frame: dict[str, Any] | None = None

    last_sig = None
    last_state: str | None = None
    empty_streak = 0
    max_steps = max_minutes * 6  # 10s steps

    for step in range(max_steps):
        win_dt = t0_aligned + timedelta(seconds=step * 10)
        st = fmt_iso_z(win_dt)
        data = client.get_json(f"{FEED_BASE}/window/{game_id}?startingTime={st}")
        if not isinstance(data, dict) or not data.get("frames"):
            empty_streak += 1
            if empty_streak >= 6 and window_snapshots:
                print(f"  [warn] {empty_streak} consecutive empty windows at {st}, stopping walk.")
                break
            continue
        empty_streak = 0
        frames = data["frames"]

        # Record representative snapshot for this 10s window (last frame in window)
        window_snapshots.append(compact_window_frame(frames[-1]))

        for f in frames:
            st_state = f.get("gameState")
            if st_state != last_state:
                pause_transitions.append(
                    {
                        "rfc460Timestamp": f.get("rfc460Timestamp"),
                        "fromState": last_state,
                        "toState": st_state,
                    }
                )
                last_state = st_state

            # Keep sub-second change frames for the first 210s (3.5 min)
            if step <= 21:
                cf = compact_window_frame(f)
                sig = frame_change_sig(cf)
                if sig != last_sig:
                    early_frames.append(cf)
                    last_sig = sig

            if st_state == "finished" and finished_frame is None:
                finished_frame = compact_window_frame(f)

        if finished_frame is not None:
            break

    if finished_frame is None and window_snapshots:
        finished_frame = window_snapshots[-1]

    finish_dt = parse_iso(finished_frame["rfc460Timestamp"])
    total_wall_s = (finish_dt - t0_dt).total_seconds()
    print(
        f"  [window] {len(window_snapshots)} windows walked, wall_duration={total_wall_s:.1f}s, state_transitions={len(pause_transitions)}",
        flush=True,
    )

    # --- /details: coarse 60s walk + 10s binary search for completed items ---
    tracked_item_ids = {
        iid
        for iid, meta in item_catalog.items()
        if meta["isCompletedLegendary"] or meta["isTier2Boots"]
    }

    details_cache: dict[str, list[dict[str, Any]]] = {}

    def get_details_window(dt_aligned: datetime) -> list[dict[str, Any]]:
        key = fmt_iso_z(dt_aligned)
        if key not in details_cache:
            resp = client.get_json(f"{FEED_BASE}/details/{game_id}?startingTime={key}")
            details_cache[key] = resp.get("frames", []) if isinstance(resp, dict) else []
        return details_cache[key]

    coarse_times: list[datetime] = []
    cur = t0_aligned + timedelta(seconds=180)
    end_aligned = floor10(finish_dt)
    while cur <= end_aligned:
        coarse_times.append(cur)
        cur += timedelta(seconds=60)
    if not coarse_times or coarse_times[-1] < end_aligned:
        coarse_times.append(end_aligned)

    # Track first coarse bracket (prev_dt, curr_dt) where (participantId, itemId) appears
    seen_completed: set[tuple[int, int]] = set()
    brackets_to_bisect: list[tuple[datetime, datetime, list[tuple[int, int]]]] = []
    details_samples: list[dict[str, Any]] = []

    prev_dt = t0_aligned + timedelta(seconds=120)
    for dt_c in coarse_times:
        frames = get_details_window(dt_c)
        if not frames:
            prev_dt = dt_c
            continue
        last_f = frames[-1]
        details_samples.append(
            {
                "rfc460Timestamp": last_f.get("rfc460Timestamp"),
                "participants": [
                    {
                        "participantId": p.get("participantId"),
                        "level": p.get("level"),
                        "totalGoldEarned": p.get("totalGoldEarned"),
                        "creepScore": p.get("creepScore"),
                        "items": p.get("items", []),
                        "wardsPlaced": p.get("wardsPlaced"),
                        "wardsDestroyed": p.get("wardsDestroyed"),
                        "killParticipation": p.get("killParticipation"),
                        "championDamageShare": p.get("championDamageShare"),
                    }
                    for p in last_f.get("participants", [])
                ],
            }
        )
        newly_appeared: list[tuple[int, int]] = []
        for p in last_f.get("participants", []):
            pid = p["participantId"]
            for iid in set(p.get("items", [])):
                if iid in tracked_item_ids and (pid, iid) not in seen_completed:
                    seen_completed.add((pid, iid))
                    newly_appeared.append((pid, iid))
        if newly_appeared:
            brackets_to_bisect.append((prev_dt, dt_c, newly_appeared))
        prev_dt = dt_c

    # Bisect each bracket at 10s granularity to find the exact sub-second frame of purchase
    item_completions: list[dict[str, Any]] = []

    def has_item_in_window(dt_w: datetime, pid: int, iid: int) -> str | None:
        frames = get_details_window(dt_w)
        for f in frames:
            for p in f.get("participants", []):
                if p.get("participantId") == pid and iid in p.get("items", []):
                    return f.get("rfc460Timestamp")
        return None

    for dt_lo, dt_hi, pairs in brackets_to_bisect:
        n_steps = int((dt_hi - dt_lo).total_seconds() // 10)
        for pid, iid in pairs:
            lo = 0
            hi = max(0, n_steps)
            found_ts: str | None = None
            while lo < hi:
                mid = (lo + hi) // 2
                mid_dt = dt_lo + timedelta(seconds=mid * 10)
                ts = has_item_in_window(mid_dt, pid, iid)
                if ts is not None:
                    found_ts = ts
                    hi = mid
                else:
                    lo = mid + 1
            if found_ts is None:
                found_ts = has_item_in_window(dt_lo + timedelta(seconds=lo * 10), pid, iid)
            if found_ts is not None:
                meta = item_catalog[iid]
                item_completions.append(
                    {
                        "participantId": pid,
                        "itemId": iid,
                        "itemName": meta["name"],
                        "totalGold": meta["totalGold"],
                        "category": "tier2_boots" if meta["isTier2Boots"] else "legendary",
                        "rfc460Timestamp": found_ts,
                    }
                )

    item_completions.sort(key=lambda x: (x["rfc460Timestamp"], x["participantId"], x["itemId"]))
    print(
        f"  [details] {len(details_cache)} /details calls (coarse+bisect), {len(item_completions)} completed-item events pinpointed",
        flush=True,
    )

    return {
        "event": game_entry,
        "gameId": game_id,
        "gameMetadata": metadata,
        "firstFrameTimestamp": first_ts,
        "finishedFrameTimestamp": finished_frame["rfc460Timestamp"],
        "pauseTransitions": pause_transitions,
        "earlyFrames": early_frames,
        "windowSnapshots": window_snapshots,
        "detailsSamples": details_samples,
        "itemCompletions": item_completions,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Bounded one-off pro-game ingest prototype (Issue #15)")
    parser.add_argument("--limit", type=int, default=8, help="Number of completed games to ingest (5-10)")
    parser.add_argument("--patch", type=str, default=None, help="Filter patch prefix (e.g. 16.22); default: latest pro patch found")
    parser.add_argument("--pace-ms", type=int, default=180, help="Minimum delay between HTTP requests in ms")
    parser.add_argument("--out-dir", type=Path, default=Path(__file__).resolve().parent / "data", help="Output data directory")
    parser.add_argument("--sha256", type=str, default=DEFAULT_HOME_EVENTS_SHA256, help="homeEvents persistedQuery sha256Hash")
    parser.add_argument("--resume", action="store_true", help="Reuse existing raw/game_<id>.json files instead of re-fetching")
    args = parser.parse_args()

    if not (1 <= args.limit <= 10):
        raise SystemExit("Bounded prototype limit must be between 1 and 10 games.")

    out_raw = args.out_dir / "raw"
    out_raw.mkdir(parents=True, exist_ok=True)

    client = PoliteHttpClient(pace_ms=args.pace_ms)
    t_start = time.monotonic()

    print("[discover] Querying lolesports.com/api/gql homeEvents (completed matches)...", flush=True)
    events = fetch_completed_events(client, args.sha256, page_size=40)
    print(f"[discover] Retrieved {len(events)} completed events.", flush=True)

    # Probe recent events (newest first) to determine patch versions
    candidates: list[dict[str, Any]] = []
    probed_patches: dict[str, str] = {}
    for ev in reversed(events):
        match = ev.get("match") or {}
        games = [g for g in (match.get("games") or []) if g.get("state") == "completed"]
        if not games:
            continue
        first_gid = games[0]["id"]
        probe = client.get_json(f"{FEED_BASE}/window/{first_gid}")
        if not isinstance(probe, dict) or not probe.get("frames"):
            continue
        patch = (probe.get("gameMetadata") or {}).get("patchVersion", "")
        major_minor = ".".join(patch.split(".")[:2]) if patch else ""
        probed_patches[ev["id"]] = major_minor
        league = (ev.get("league") or {}).get("name", "Unknown")
        tournament = (ev.get("tournament") or {}).get("name", "")
        teams = [t.get("code", "?") for t in (ev.get("matchTeams") or [])]
        for g in games:
            vods = [
                {
                    "provider": v.get("provider"),
                    "parameter": v.get("parameter"),
                    "locale": (v.get("mediaLocale") or {}).get("locale"),
                    "firstFrameTime": v.get("firstFrameTime"),
                    "startMillis": v.get("startMillis"),
                    "endMillis": v.get("endMillis"),
                    "offset": v.get("offset"),
                }
                for v in (g.get("vods") or [])
            ]
            candidates.append(
                {
                    "eventId": ev.get("id"),
                    "startTime": ev.get("startTime"),
                    "league": league,
                    "tournament": tournament,
                    "teams": teams,
                    "matchId": match.get("id"),
                    "gameId": g["id"],
                    "gameNumber": g.get("number"),
                    "patchVersion": patch,
                    "patchMajorMinor": major_minor,
                    "vods": vods,
                }
            )
        if len(probed_patches) >= 10:
            break

    if not candidates:
        raise SystemExit("No completed games with livestats data found.")

    def patch_key(mm: str) -> tuple[int, int]:
        parts = mm.split(".")
        return (int(parts[0]), int(parts[1])) if len(parts) == 2 and all(p.isdigit() for p in parts) else (0, 0)

    target_patch = args.patch or max({c["patchMajorMinor"] for c in candidates}, key=patch_key)
    selected = [c for c in candidates if c["patchMajorMinor"] == target_patch][: args.limit]
    print(
        f"[discover] Target patch={target_patch} (available patches in recent window: {sorted({c['patchMajorMinor'] for c in candidates})}); selected {len(selected)} games.",
        flush=True,
    )

    dd_version, item_catalog = fetch_ddragon_items(client, target_patch)
    print(f"[ddragon] Loaded Data Dragon {dd_version} item catalog ({len(item_catalog)} SR items).", flush=True)

    (args.out_dir / "ddragon_items.json").write_text(
        json.dumps({"ddragonVersion": dd_version, "items": item_catalog}, indent=2),
        encoding="utf-8",
    )

    manifest_games: list[dict[str, Any]] = []
    try:
        for entry in selected:
            out_path = out_raw / f"game_{entry['gameId']}.json"
            if args.resume and out_path.exists():
                print(f"[resume] Reusing existing {out_path.name}", flush=True)
                game_doc = json.loads(out_path.read_text(encoding="utf-8"))
            else:
                game_doc = ingest_game(client, entry, item_catalog)
                out_path.write_text(json.dumps(game_doc, separators=(",", ":")), encoding="utf-8")
            manifest_games.append(
                {
                    "gameId": entry["gameId"],
                    "league": entry["league"],
                    "teams": entry["teams"],
                    "gameNumber": entry["gameNumber"],
                    "startTime": entry["startTime"],
                    "patchVersion": game_doc["gameMetadata"].get("patchVersion"),
                    "firstFrameTimestamp": game_doc["firstFrameTimestamp"],
                    "finishedFrameTimestamp": game_doc["finishedFrameTimestamp"],
                    "windowCount": len(game_doc["windowSnapshots"]),
                    "itemCompletionCount": len(game_doc["itemCompletions"]),
                    "file": f"raw/game_{entry['gameId']}.json",
                }
            )
    finally:
        client.close()

    elapsed = time.monotonic() - t_start
    manifest = {
        "ingestedAtUtc": fmt_iso_z(datetime.now(timezone.utc)),
        "targetPatchMajorMinor": target_patch,
        "ddragonVersion": dd_version,
        "paceMs": args.pace_ms,
        "httpStats": client.stats,
        "elapsedSeconds": round(elapsed, 2),
        "games": manifest_games,
    }
    (args.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(
        f"[done] Ingested {len(manifest_games)} games in {elapsed:.1f}s | HTTP requests={client.stats['requests']} retries={client.stats['retries']} errors={client.stats['errors']}",
        flush=True,
    )


if __name__ == "__main__":
    main()
