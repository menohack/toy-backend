#!/bin/sh
# KPIs from telemetry's per-minute rollups, read straight from its MongoDB the way a BI tool reads a
# warehouse.   usage (WSL, repo root): sh scripts/kpis.sh [minutes]
set -eu
cd "$(dirname "$0")/.."
docker compose exec -T telemetry-db mongosh --quiet telemetry --eval "
const rows = db.kpi_minute.find().sort({_id: -1}).limit(${1:-10}).toArray().reverse();
const pct = (a, p) => { if (!a || !a.length) return '-'; a = a.slice().sort((x, y) => x - y);
                        return a[Math.min(a.length - 1, Math.floor(p * a.length))]; };
const pad = (s, n) => String(s).padStart(n);
print('minute (UTC)        signups  matches(duel/brawl)  queue wait p50/p95 ms  coins granted  orders ok/failed  coins spent');
rows.forEach(r => {
  const c = r.counts || {}, q = r.matches_by_queue || {}, o = r.orders || {};
  print(r._id + pad(c.account_created || 0, 10) + pad((q.duel || 0) + '/' + (q.brawl || 0), 21) +
        pad(pct(r.queue_wait_ms, .5) + '/' + pct(r.queue_wait_ms, .95), 23) + pad(r.coins_granted || 0, 15) +
        pad((o.COMPLETE || 0) + '/' + (o.FAILED || 0), 18) + pad(r.coins_spent || 0, 13));
});
"
