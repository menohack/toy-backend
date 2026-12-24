"""Print the KPIs from telemetry's per-minute rollups, read straight from its MongoDB the way a BI tool reads a warehouse.

    kpis.py [minutes]   the newest minutes that have any data, 10 by default

Runs where Docker is reachable: in WSL, or on Windows, where it calls Docker through wsl.exe.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import workspace

HEADERS = ("minute (UTC)", "signups", "matches (duel/brawl)", "queue wait p50/p95 ms", "coins granted", "orders ok/failed", "coins spent")


def percentile(samples: list[float], p: float) -> str:
    return f"{sorted(samples)[min(len(samples) - 1, int(p * len(samples)))]:g}" if samples else "-"


def row(minute: dict) -> tuple[str, ...]:
    queues, orders, waits = (minute.get(key) or {} for key in ("matches_by_queue", "orders", "queue_wait_ms"))
    return (
        minute["_id"],
        str((minute.get("counts") or {}).get("account_created", 0)),
        f"{queues.get('duel', 0)}/{queues.get('brawl', 0)}",
        f"{percentile(waits or [], 0.5)}/{percentile(waits or [], 0.95)}",
        str(minute.get("coins_granted", 0)),
        f"{orders.get('COMPLETE', 0)}/{orders.get('FAILED', 0)}",
        str(minute.get("coins_spent", 0)),
    )


def table(minutes: list[dict]) -> str:
    rows = [HEADERS, *map(row, minutes)]
    widths = [max(map(len, column)) for column in zip(*rows)]
    return "\n".join("  ".join(cell.rjust(width) for cell, width in zip(r, widths)) for r in rows)


def main(args: list[str]) -> int:
    if len(args) > 1 or not all(a.isdecimal() and int(a) > 0 for a in args):
        print(__doc__)
        return 2
    count = int(args[0]) if args else 10
    query = f"EJSON.stringify(db.kpi_minute.find().sort({{_id: -1}}).limit({count}).toArray().reverse())"
    try:
        out = workspace.docker("compose", "exec", "-T", "telemetry-db", "mongosh", "--quiet", "telemetry", "--eval", query,
                               cwd=Path(__file__).resolve().parents[1])
    except workspace.WorkspaceError as exc:
        print(f"kpis: {exc}", file=sys.stderr)
        return 1
    minutes = json.loads(out)
    if not minutes:
        print("kpis: telemetry has no data yet: play some matches first", file=sys.stderr)
        return 1
    print(table(minutes))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
