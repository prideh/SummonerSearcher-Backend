#!/usr/bin/env python3
"""
Clock-alignment analysis and private pro-benchmark aggregation (Issue #15).

Reads raw game snapshots from prototype/pro-benchmarks/data/raw/, measures:
  1. First-frame zero anchor offset vs starting-gold (500g) and Patch 26.1+
     ambient gold start (1:05 / 65s in-game).
  2. Pause intervals (gameState == "paused") and unflagged wall-clock gaps.
  3. Early-game CS curves against Patch 26.1+ minion wave spawn rules (0:30
     first wave) and jungle camp spawn rules (0:55 buffs/raptors/wolves).
  4. VOD metadata cross-check (firstFrameTime / offset from BFF).
  5. Measured error bounds for raw elapsed feed time vs calibrated pause-
     adjusted in-game time.

If bounds are acceptable, computes private per-(role, champion) and per-role
CS/gold/level@T (T=5,10,15,20m) plus completed-item timings.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

# Patch 26.1+ (Season 16 / 2026) Summoner's Rift deterministic game clock rules:
# - First minion wave spawns at 0:30 (30s); waves every 30s until 14:00
# - Mid wave meets ~0:54-0:55; first melee dies ~1:00-1:03
# - Side waves (top/bot) meet ~1:01-1:03; first melee dies ~1:07-1:11
# - Jungle buffs/wolves/raptors spawn at 0:55 (55s); gromp/krugs at 1:07 (67s)
# - Ambient (passive) gold generation starts at 1:05 (65s); first +2g integer
#   tick appears at ~1:06 (66s) on all zero-CS/zero-kill participants.
AMBIENT_GOLD_FIRST_TICK_INGAME_S = 66.0  # first +2g integer tick after 65.0s start
TARGET_MINUTES = [5, 10, 15, 20]
ROLE_ORDER = ["top", "jungle", "mid", "bottom", "support"]


def parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def fmt_mmss(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    sign = "-" if seconds < 0 else ""
    s = abs(seconds)
    m = int(s // 60)
    rem = s - m * 60
    return f"{sign}{m:02d}:{rem:04.1f}"


def all_participants(frame: dict[str, Any]) -> list[dict[str, Any]]:
    return (frame.get("blueTeam", {}).get("participants", []) or []) + (
        frame.get("redTeam", {}).get("participants", []) or []
    )


def participant_meta_map(game_doc: dict[str, Any]) -> dict[int, dict[str, Any]]:
    meta = game_doc.get("gameMetadata", {})
    out: dict[int, dict[str, Any]] = {}
    for side_key, side_name in [("blueTeamMetadata", "blue"), ("redTeamMetadata", "red")]:
        team = meta.get(side_key, {})
        for p in team.get("participantMetadata", []):
            pid = p["participantId"]
            out[pid] = {
                "participantId": pid,
                "side": side_name,
                "summonerName": p.get("summonerName", ""),
                "championId": p.get("championId", ""),
                "role": (p.get("role") or "").lower(),
            }
    return out


def compute_pause_intervals(game_doc: dict[str, Any]) -> list[tuple[datetime, datetime]]:
    """
    Extract real pause intervals from pauseTransitions.

    Important feed quirk discovered in prototype testing: while a game is paused,
    subsequent 10s startingTime requests replay the last pre-pause buffer
    (timestamps going backwards). Deduplicating strictly monotonically by
    rfc460Timestamp collapses replayed buffers into exact [pause_start, unpause]
    intervals.
    """
    transitions = game_doc.get("pauseTransitions", [])
    clean: list[tuple[datetime, str]] = []
    max_ts: datetime | None = None
    for tr in transitions:
        ts = parse_iso(tr["rfc460Timestamp"])
        if max_ts is None or ts > max_ts:
            clean.append((ts, tr.get("toState") or ""))
            max_ts = ts

    intervals: list[tuple[datetime, datetime]] = []
    pause_start: datetime | None = None
    for ts, to_state in clean:
        if to_state == "paused" and pause_start is None:
            pause_start = ts
        elif to_state != "paused" and pause_start is not None:
            intervals.append((pause_start, ts))
            pause_start = None
    if pause_start is not None:
        intervals.append((pause_start, parse_iso(game_doc["finishedFrameTimestamp"])))
    return intervals


def paused_seconds_before(ts: datetime, intervals: list[tuple[datetime, datetime]]) -> float:
    total = 0.0
    for start, end in intervals:
        if ts <= start:
            continue
        total += (min(ts, end) - start).total_seconds()
    return total


def deduplicate_monotonic_frames(frames: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    max_ts: datetime | None = None
    for f in frames:
        ts = parse_iso(f["rfc460Timestamp"])
        if max_ts is None or ts > max_ts:
            out.append(f)
            max_ts = ts
    return out


def analyze_game_clock(game_doc: dict[str, Any]) -> dict[str, Any]:
    gid = game_doc["gameId"]
    pmeta = participant_meta_map(game_doc)
    first_dt = parse_iso(game_doc["firstFrameTimestamp"])
    finish_dt = parse_iso(game_doc["finishedFrameTimestamp"])
    early_frames = deduplicate_monotonic_frames(game_doc.get("earlyFrames", []))
    snapshots = deduplicate_monotonic_frames(game_doc.get("windowSnapshots", []))
    pause_intervals = compute_pause_intervals(game_doc)
    total_pause_s = sum((e - s).total_seconds() for s, e in pause_intervals)

    # 1. First frame where all 10 players have totalGold >= 500
    gold500_dt: datetime | None = None
    for f in early_frames:
        parts = all_participants(f)
        if len(parts) == 10 and all((p.get("totalGold") or 0) >= 500 for p in parts):
            gold500_dt = parse_iso(f["rfc460Timestamp"])
            break

    # 2. First ambient gold tick (Patch 26.1+: starts at 1:05, first +2g integer tick at ~1:06):
    #    Find first monotonic frame where >= 2 blue AND >= 2 red players with unchanged
    #    CS/kills/assists simultaneously gain exactly +2 gold compared to the prior frame.
    ambient_dt: datetime | None = None
    ambient_tick_count = 0
    for idx in range(1, len(early_frames)):
        prev_f = early_frames[idx - 1]
        curr_f = early_frames[idx]
        if curr_f.get("gameState") != "in_game":
            continue
        prev_by_id = {p["participantId"]: p for p in all_participants(prev_f)}
        blue_hits = 0
        red_hits = 0
        for p in all_participants(curr_f):
            pid = p["participantId"]
            pp = prev_by_id.get(pid)
            if not pp:
                continue
            dg = (p.get("totalGold") or 0) - (pp.get("totalGold") or 0)
            dcs = (p.get("creepScore") or 0) - (pp.get("creepScore") or 0)
            dk = (p.get("kills") or 0) - (pp.get("kills") or 0)
            da = (p.get("assists") or 0) - (pp.get("assists") or 0)
            if dg == 2 and dcs == 0 and dk == 0 and da == 0:
                if pmeta[pid]["side"] == "blue":
                    blue_hits += 1
                else:
                    red_hits += 1
        if blue_hits >= 2 and red_hits >= 2:
            ambient_dt = parse_iso(curr_f["rfc460Timestamp"])
            ambient_tick_count = blue_hits + red_hits
            break

    # Calibrated in-game 0:00 wall-clock timestamp
    if ambient_dt is not None:
        pauses_before_ambient = paused_seconds_before(ambient_dt, pause_intervals)
        calibrated_zero_offset_s = (
            (ambient_dt - first_dt).total_seconds()
            - pauses_before_ambient
            - AMBIENT_GOLD_FIRST_TICK_INGAME_S
        )
    else:
        calibrated_zero_offset_s = None

    def to_raw_s(dt: datetime) -> float:
        return (dt - first_dt).total_seconds()

    def to_cal_s(dt: datetime) -> float | None:
        if calibrated_zero_offset_s is None:
            return None
        return (dt - first_dt).total_seconds() - paused_seconds_before(dt, pause_intervals) - calibrated_zero_offset_s

    # 3. First CS per role (mid, top, bottom, jungle)
    first_cs_by_role: dict[str, dict[str, Any]] = {}
    for f in early_frames:
        dt = parse_iso(f["rfc460Timestamp"])
        for p in all_participants(f):
            if (p.get("creepScore") or 0) >= 1:
                role = pmeta[p["participantId"]]["role"]
                if role not in first_cs_by_role:
                    first_cs_by_role[role] = {
                        "rawElapsedS": round(to_raw_s(dt), 2),
                        "calibratedIngameS": round(to_cal_s(dt), 2) if to_cal_s(dt) is not None else None,
                        "player": pmeta[p["participantId"]]["summonerName"],
                        "champion": pmeta[p["participantId"]]["championId"],
                        "cs": p["creepScore"],
                    }

    # 4. Unflagged wall-clock gaps in windowSnapshots (> 15s between consecutive snapshots when not paused)
    unflagged_gaps: list[dict[str, Any]] = []
    for i in range(1, len(snapshots)):
        dt_prev = parse_iso(snapshots[i - 1]["rfc460Timestamp"])
        dt_curr = parse_iso(snapshots[i]["rfc460Timestamp"])
        gap_s = (dt_curr - dt_prev).total_seconds()
        if gap_s > 15.0 and snapshots[i - 1].get("gameState") != "paused" and snapshots[i].get("gameState") != "paused":
            unflagged_gaps.append(
                {
                    "from": snapshots[i - 1]["rfc460Timestamp"],
                    "to": snapshots[i]["rfc460Timestamp"],
                    "gapS": round(gap_s, 2),
                }
            )

    # 5. VOD metadata check
    vods = game_doc.get("event", {}).get("vods", [])
    vod_checks: list[dict[str, Any]] = []
    for v in vods:
        fft = v.get("firstFrameTime")
        diff_s = None
        if fft:
            diff_s = round((first_dt - parse_iso(fft)).total_seconds(), 2)
        vod_checks.append(
            {
                "provider": v.get("provider"),
                "parameter": v.get("parameter"),
                "locale": v.get("locale"),
                "vodFirstFrameTime": fft,
                "offset": v.get("offset"),
                "feedFirstMinusVodFirstS": diff_s,
            }
        )

    wall_duration_s = (finish_dt - first_dt).total_seconds()
    cal_duration_s = to_cal_s(finish_dt)

    gold500_off = (gold500_dt - first_dt).total_seconds() if gold500_dt else None
    gold500_minus_cal = (
        round(gold500_off - calibrated_zero_offset_s, 2)
        if gold500_off is not None and calibrated_zero_offset_s is not None
        else None
    )

    return {
        "gameId": gid,
        "league": game_doc["event"]["league"],
        "teams": game_doc["event"]["teams"],
        "gameNumber": game_doc["event"]["gameNumber"],
        "patchVersion": game_doc["gameMetadata"].get("patchVersion"),
        "firstFrameTimestamp": game_doc["firstFrameTimestamp"],
        "finishedFrameTimestamp": game_doc["finishedFrameTimestamp"],
        "wallDurationS": round(wall_duration_s, 2),
        "calibratedDurationS": round(cal_duration_s, 2) if cal_duration_s is not None else None,
        "gold500OffsetFromFirstFrameS": round(gold500_off, 2) if gold500_off is not None else None,
        "ambientGoldFirstTickOffsetS": round((ambient_dt - first_dt).total_seconds(), 2) if ambient_dt else None,
        "ambientTickParticipants": ambient_tick_count,
        "calibratedZeroOffsetFromFirstFrameS": round(calibrated_zero_offset_s, 2)
        if calibrated_zero_offset_s is not None
        else None,
        "gold500MinusCalZeroS": gold500_minus_cal,
        "pauseCount": len(pause_intervals),
        "totalPauseS": round(total_pause_s, 2),
        "pauseIntervals": [
            {"start": s.isoformat(), "end": e.isoformat(), "durationS": round((e - s).total_seconds(), 2)}
            for s, e in pause_intervals
        ],
        "unflaggedGaps": unflagged_gaps,
        "firstCsByRole": first_cs_by_role,
        "vodChecks": vod_checks,
    }


def extract_game_metrics(game_doc: dict[str, Any], clock_info: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    gid = game_doc["gameId"]
    pmeta = participant_meta_map(game_doc)
    first_dt = parse_iso(game_doc["firstFrameTimestamp"])
    pause_intervals = compute_pause_intervals(game_doc)
    cal_zero = clock_info["calibratedZeroOffsetFromFirstFrameS"]
    if cal_zero is None:
        return [], []

    snapshots = deduplicate_monotonic_frames(game_doc.get("windowSnapshots", []))
    # Precompute calibrated & raw times for each snapshot
    timed_snaps: list[tuple[float, float, dict[str, Any]]] = []
    for snap in snapshots:
        dt = parse_iso(snap["rfc460Timestamp"])
        raw_s = (dt - first_dt).total_seconds()
        cal_s = raw_s - paused_seconds_before(dt, pause_intervals) - cal_zero
        timed_snaps.append((cal_s, raw_s, snap))

    def snapshot_at(target_s: float, use_calibrated: bool = True) -> dict[str, Any] | None:
        best = None
        best_err = 999999.0
        for cal_s, raw_s, snap in timed_snaps:
            t = cal_s if use_calibrated else raw_s
            err = abs(t - target_s)
            if err < best_err:
                best_err = err
                best = snap
        # Only accept if game lasted at least target_s - 10s
        return best if best is not None and best_err <= 12.0 else None

    # Per-player metrics at TARGET_MINUTES
    player_rows: list[dict[str, Any]] = []
    snap_by_min_cal = {m: snapshot_at(m * 60.0, True) for m in TARGET_MINUTES}
    snap_by_min_raw = {m: snapshot_at(m * 60.0, False) for m in TARGET_MINUTES}

    for pid, pm in sorted(pmeta.items()):
        row: dict[str, Any] = {
            "gameId": gid,
            "patch": game_doc["gameMetadata"].get("patchVersion"),
            "teams": " vs ".join(game_doc["event"]["teams"]),
            "gameNumber": game_doc["event"]["gameNumber"],
            "side": pm["side"],
            "role": pm["role"],
            "champion": pm["championId"],
            "player": pm["summonerName"],
            "gameDurationCalS": clock_info["calibratedDurationS"],
        }
        for m in TARGET_MINUTES:
            sc = snap_by_min_cal[m]
            sr = snap_by_min_raw[m]
            if sc is not None:
                p_c = next(p for p in all_participants(sc) if p["participantId"] == pid)
                row[f"cs_at_{m}"] = p_c["creepScore"]
                row[f"gold_at_{m}"] = p_c["totalGold"]
                row[f"level_at_{m}"] = p_c["level"]
            else:
                row[f"cs_at_{m}"] = None
                row[f"gold_at_{m}"] = None
                row[f"level_at_{m}"] = None
            if sr is not None and sc is not None:
                p_r = next(p for p in all_participants(sr) if p["participantId"] == pid)
                row[f"cs_raw_minus_cal_at_{m}"] = p_r["creepScore"] - row[f"cs_at_{m}"]
                row[f"gold_raw_minus_cal_at_{m}"] = p_r["totalGold"] - row[f"gold_at_{m}"]
        player_rows.append(row)

    # Item completion timings
    item_rows: list[dict[str, Any]] = []
    legendary_rank: dict[int, int] = defaultdict(int)
    for ic in game_doc.get("itemCompletions", []):
        pid = ic["participantId"]
        pm = pmeta[pid]
        dt = parse_iso(ic["rfc460Timestamp"])
        raw_s = (dt - first_dt).total_seconds()
        cal_s = raw_s - paused_seconds_before(dt, pause_intervals) - cal_zero
        order_idx = None
        if ic["category"] == "legendary":
            legendary_rank[pid] += 1
            order_idx = legendary_rank[pid]
        item_rows.append(
            {
                "gameId": gid,
                "role": pm["role"],
                "champion": pm["championId"],
                "player": pm["summonerName"],
                "category": ic["category"],
                "legendarySlot": order_idx,
                "itemId": ic["itemId"],
                "itemName": ic["itemName"],
                "totalGold": ic["totalGold"],
                "calibratedIngameS": round(cal_s, 1),
                "calibratedMMSS": fmt_mmss(cal_s),
                "rawElapsedS": round(raw_s, 1),
                "rawMinusCalS": round(raw_s - cal_s, 1),
            }
        )

    return player_rows, item_rows


def mean_or_none(vals: list[float | int | None]) -> float | None:
    clean = [v for v in vals if v is not None]
    return round(statistics.mean(clean), 2) if clean else None


def median_or_none(vals: list[float | int | None]) -> float | None:
    clean = [v for v in vals if v is not None]
    return round(statistics.median(clean), 2) if clean else None


def main() -> None:
    parser = argparse.ArgumentParser(description="Analyze clock alignment and compute private pro baselines (Issue #15)")
    parser.add_argument("--data-dir", type=Path, default=Path(__file__).resolve().parent / "data")
    args = parser.parse_args()

    raw_dir = args.data_dir / "raw"
    proc_dir = args.data_dir / "processed"
    proc_dir.mkdir(parents=True, exist_ok=True)

    game_files = sorted(raw_dir.glob("game_*.json"))
    if not game_files:
        raise SystemExit(f"No raw game files found in {raw_dir}")

    clock_results: list[dict[str, Any]] = []
    all_player_rows: list[dict[str, Any]] = []
    all_item_rows: list[dict[str, Any]] = []

    for gf in game_files:
        game_doc = json.loads(gf.read_text(encoding="utf-8"))
        ci = analyze_game_clock(game_doc)
        clock_results.append(ci)
        p_rows, i_rows = extract_game_metrics(game_doc, ci)
        all_player_rows.extend(p_rows)
        all_item_rows.extend(i_rows)

    # Aggregate clock-alignment error bounds
    zero_offsets = [c["calibratedZeroOffsetFromFirstFrameS"] for c in clock_results if c["calibratedZeroOffsetFromFirstFrameS"] is not None]
    gold500_offsets = [c["gold500OffsetFromFirstFrameS"] for c in clock_results if c["gold500OffsetFromFirstFrameS"] is not None]
    pause_totals = [c["totalPauseS"] for c in clock_results]
    mid_cs_cal = [c["firstCsByRole"]["mid"]["calibratedIngameS"] for c in clock_results if "mid" in c["firstCsByRole"]]
    mid_cs_raw = [c["firstCsByRole"]["mid"]["rawElapsedS"] for c in clock_results if "mid" in c["firstCsByRole"]]
    top_cs_cal = [c["firstCsByRole"]["top"]["calibratedIngameS"] for c in clock_results if "top" in c["firstCsByRole"]]
    bot_cs_cal = [c["firstCsByRole"]["bottom"]["calibratedIngameS"] for c in clock_results if "bottom" in c["firstCsByRole"]]
    jg_cs_cal = [c["firstCsByRole"]["jungle"]["calibratedIngameS"] for c in clock_results if "jungle" in c["firstCsByRole"]]

    # Max CS@10 among non-jungle laners (sanity check vs Patch 26.1+ 120 lane minions reachable by 10:00)
    laner_cs10 = [r["cs_at_10"] for r in all_player_rows if r["role"] in ("top", "mid", "bottom") and r["cs_at_10"] is not None]

    # Raw vs calibrated impact on CS@10 and Gold@10
    cs10_deltas = [r["cs_raw_minus_cal_at_10"] for r in all_player_rows if r.get("cs_raw_minus_cal_at_10") is not None]
    gold10_deltas = [r["gold_raw_minus_cal_at_10"] for r in all_player_rows if r.get("gold_raw_minus_cal_at_10") is not None]

    clock_summary = {
        "sampleGames": len(clock_results),
        "ambientGoldAnchorDetectedGames": len(zero_offsets),
        "firstFrameToCalibratedZeroS": {
            "min": round(min(zero_offsets), 2) if zero_offsets else None,
            "max": round(max(zero_offsets), 2) if zero_offsets else None,
            "mean": mean_or_none(zero_offsets),
            "median": median_or_none(zero_offsets),
            "stdev": round(statistics.stdev(zero_offsets), 2) if len(zero_offsets) > 1 else 0.0,
        },
        "firstFrameToGold500S": {
            "min": round(min(gold500_offsets), 2) if gold500_offsets else None,
            "max": round(max(gold500_offsets), 2) if gold500_offsets else None,
            "mean": mean_or_none(gold500_offsets),
        },
        "pauses": {
            "gamesWithPauses": sum(1 for p in pause_totals if p > 0),
            "totalPauseSPerGame": pause_totals,
            "maxPauseS": round(max(pause_totals), 2) if pause_totals else 0.0,
        },
        "unflaggedWallClockGapGames": sum(1 for c in clock_results if c["unflaggedGaps"]),
        "firstCsSanityCheckS": {
            "midCalibrated": {"min": min(mid_cs_cal) if mid_cs_cal else None, "max": max(mid_cs_cal) if mid_cs_cal else None, "mean": mean_or_none(mid_cs_cal)},
            "midRawElapsed": {"min": min(mid_cs_raw) if mid_cs_raw else None, "max": max(mid_cs_raw) if mid_cs_raw else None, "mean": mean_or_none(mid_cs_raw)},
            "topCalibrated": {"min": min(top_cs_cal) if top_cs_cal else None, "max": max(top_cs_cal) if top_cs_cal else None, "mean": mean_or_none(top_cs_cal)},
            "bottomCalibrated": {"min": min(bot_cs_cal) if bot_cs_cal else None, "max": max(bot_cs_cal) if bot_cs_cal else None, "mean": mean_or_none(bot_cs_cal)},
            "jungleCalibrated": {"min": min(jg_cs_cal) if jg_cs_cal else None, "max": max(jg_cs_cal) if jg_cs_cal else None, "mean": mean_or_none(jg_cs_cal)},
        },
        "lanerMaxCsAt10Calibrated": max(laner_cs10) if laner_cs10 else None,
        "rawVsCalibratedAt10Impact": {
            "csDeltaMinMax": [min(cs10_deltas), max(cs10_deltas)] if cs10_deltas else None,
            "csDeltaMeanAbs": round(statistics.mean(abs(x) for x in cs10_deltas), 2) if cs10_deltas else None,
            "goldDeltaMinMax": [min(gold10_deltas), max(gold10_deltas)] if gold10_deltas else None,
            "goldDeltaMeanAbs": round(statistics.mean(abs(x) for x in gold10_deltas), 2) if gold10_deltas else None,
        },
        "games": clock_results,
    }
    (proc_dir / "clock_alignment.json").write_text(json.dumps(clock_summary, indent=2), encoding="utf-8")

    # Aggregate baselines by role
    by_role: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_role_champ: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in all_player_rows:
        by_role[r["role"]].append(r)
        by_role_champ[(r["role"], r["champion"])].append(r)

    # Item timings grouped by (role, champion) and by role
    items_by_role: dict[str, list[dict[str, Any]]] = defaultdict(list)
    items_by_role_champ: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for ir in all_item_rows:
        items_by_role[ir["role"]].append(ir)
        items_by_role_champ[(ir["role"], ir["champion"])].append(ir)

    def summarize_group(rows: list[dict[str, Any]], items: list[dict[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {"games": len(rows)}
        for m in TARGET_MINUTES:
            out[f"cs@{m}_mean"] = mean_or_none([r[f"cs_at_{m}"] for r in rows])
            out[f"cs@{m}_median"] = median_or_none([r[f"cs_at_{m}"] for r in rows])
            out[f"gold@{m}_mean"] = mean_or_none([r[f"gold_at_{m}"] for r in rows])
            out[f"level@{m}_mean"] = mean_or_none([r[f"level_at_{m}"] for r in rows])
        first_leg = [i for i in items if i["category"] == "legendary" and i["legendarySlot"] == 1]
        second_leg = [i for i in items if i["category"] == "legendary" and i["legendarySlot"] == 2]
        # Take earliest Tier-2 boots per (gameId, player) so Season 16 Tier-3 boot upgrades do not skew the mean
        earliest_boots: dict[tuple[str, str], dict[str, Any]] = {}
        for i in items:
            if i["category"] == "tier2_boots":
                key = (i["gameId"], i["player"])
                if key not in earliest_boots or i["calibratedIngameS"] < earliest_boots[key]["calibratedIngameS"]:
                    earliest_boots[key] = i
        boots2 = list(earliest_boots.values())
        out["firstItem_meanS"] = mean_or_none([i["calibratedIngameS"] for i in first_leg])
        out["firstItem_MMSS"] = fmt_mmss(out["firstItem_meanS"])
        out["firstItems"] = sorted({i["itemName"] for i in first_leg})
        out["secondItem_meanS"] = mean_or_none([i["calibratedIngameS"] for i in second_leg])
        out["secondItem_MMSS"] = fmt_mmss(out["secondItem_meanS"])
        out["tier2Boots_meanS"] = mean_or_none([i["calibratedIngameS"] for i in boots2])
        out["tier2Boots_MMSS"] = fmt_mmss(out["tier2Boots_meanS"])
        return out

    role_baselines = {
        role: summarize_group(by_role[role], items_by_role[role])
        for role in ROLE_ORDER
        if role in by_role
    }
    (proc_dir / "baselines_by_role.json").write_text(json.dumps(role_baselines, indent=2), encoding="utf-8")

    rc_baselines: list[dict[str, Any]] = []
    for role in ROLE_ORDER:
        champs = sorted(
            [(r, c) for (r, c) in by_role_champ if r == role],
            key=lambda rc: (-len(by_role_champ[rc]), rc[1]),
        )
        for rc in champs:
            entry = {"role": rc[0], "champion": rc[1]}
            entry.update(summarize_group(by_role_champ[rc], items_by_role_champ[rc]))
            rc_baselines.append(entry)

    (proc_dir / "baselines_by_role_champion.json").write_text(json.dumps(rc_baselines, indent=2), encoding="utf-8")
    (proc_dir / "item_timings.json").write_text(json.dumps(all_item_rows, indent=2), encoding="utf-8")

    # CSV exports
    if all_player_rows:
        with (proc_dir / "per_player_samples.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(all_player_rows[0].keys()))
            writer.writeheader()
            writer.writerows(all_player_rows)

    if rc_baselines:
        csv_fields = [
            "role", "champion", "games",
            "cs@5_mean", "gold@5_mean", "level@5_mean",
            "cs@10_mean", "cs@10_median", "gold@10_mean", "level@10_mean",
            "cs@15_mean", "gold@15_mean", "level@15_mean",
            "cs@20_mean", "gold@20_mean", "level@20_mean",
            "tier2Boots_MMSS", "firstItem_MMSS", "secondItem_MMSS", "firstItems",
        ]
        with (proc_dir / "baselines_by_role_champion.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=csv_fields)
            writer.writeheader()
            for r in rc_baselines:
                row_copy = {k: ("; ".join(r[k]) if isinstance(r[k], list) else r[k]) for k in csv_fields}
                writer.writerow(row_copy)

    if all_item_rows:
        with (proc_dir / "item_timings.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(all_item_rows[0].keys()))
            writer.writeheader()
            writer.writerows(all_item_rows)

    print("=== CLOCK ALIGNMENT SUMMARY ===")
    print(json.dumps({k: v for k, v in clock_summary.items() if k != "games"}, indent=2))
    print("\n=== ROLE BASELINES (CALIBRATED IN-GAME TIME) ===")
    for role, stats in role_baselines.items():
        print(
            f"  {role:7s} (n={stats['games']:2d}) | CS@10={stats['cs@10_mean']:5.1f} | Gold@10={stats['gold@10_mean']:6.0f} | Lvl@10={stats['level@10_mean']:4.2f} | 1stItem={stats['firstItem_MMSS']} | 2ndItem={stats['secondItem_MMSS']}"
        )


if __name__ == "__main__":
    main()
