#!/bin/sh
# M3 check: the read APIs (profile, inventory, leaderboards), a botclient run (each bot waits until
# its profile and inventory show its match), then that the projections agree with their sources:
#   - leaderboard and matchmaking hold every player's latest MMR from profile
#   - every wallet equals the sum of its ledger
#   - telemetry stored every match this run played
#   usage (WSL, repo root): docker compose up -d --build ...;  sh scripts/m3-check.sh [bots]
set -eu
cd "$(dirname "$0")/.."

URL=${URL:-http://$(docker compose port lb 8000)}
BOTS=${1:-40}
RUN=p$(date +%s)
fail=0
tmp=$(mktemp -d)

req() {  # req METHOD PATH [TOKEN] -> "<status> <body>"
    code=$(curl -s -o "$tmp/body" -w '%{http_code}' -X "$1" "$URL$2" ${3:+-H "Authorization: Bearer $3"})
    echo "$code $(cat "$tmp/body")"
}
expect() {
    got=${3%% *}
    if [ "$got" = "$1" ]; then echo "ok   $2 -> $got"; else echo "FAIL $2 -> $3 (want $1)"; fail=1; fi
}
num() { echo "$1" | sed -n "s/.*\"$2\":\([0-9-]*\).*/\1/p"; }
q() { docker compose exec -T "$@"; }

echo "waiting for a ready gateway behind the load balancer..."
for _ in $(seq 60); do [ "$(req GET /healthz | cut -c1-3)" = 200 ] && break; sleep 1; done

echo "== read APIs for a new player"
r=$(curl -s -X POST "$URL/signup" -H 'Content-Type: application/json' \
    -d "{\"username\":\"${RUN}_carol\",\"password\":\"password-123\"}")
t=$(echo "$r" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
for _ in $(seq 50); do [ "$(req GET /profile "$t" | cut -c1-3)" = 200 ] && break; sleep 0.2; done
r=$(req GET /profile "$t"); expect 200 "profile (created from account.created)" "$r"
[ "$(num "$r" mmr)" = 1000 ] && [ "$(num "$r" level)" = 1 ] || { echo "FAIL fresh profile: $r"; fail=1; }
for _ in $(seq 50); do [ "$(num "$(req GET /inventory "$t")" coins)" = 500 ] && break; sleep 0.2; done
r=$(req GET /inventory "$t"); expect 200 "inventory" "$r"
[ "$(num "$r" coins)" = 500 ] || { echo "FAIL want 500 starter coins: $r"; fail=1; }
for _ in $(seq 50); do echo "$(req GET /leaderboards/mmr "$t")" | grep -q '"me"' && break; sleep 0.2; done
r=$(req GET "/leaderboards/mmr?limit=3" "$t"); expect 200 "leaderboard mmr" "$r"
echo "$r" | grep -q '"me"' || { echo "FAIL leaderboard has no rank for the new player: $r"; fail=1; }
expect 404 "unknown board"          "$(req GET /leaderboards/nope "$t")"
expect 401 "profile without token"  "$(req GET /profile)"

echo "== botclient: $BOTS bots (each waits for its profile and inventory to show the match)"
docker compose --profile tools build -q botclient >/dev/null 2>&1
docker compose run --rm -T botclient --bots "$BOTS" >"$tmp/bots" 2>/dev/null || fail=1
grep -v '^match ' "$tmp/bots" | sed 's/^/  /'
matches=$(grep '^match ' "$tmp/bots" | cut -d' ' -f2)
n=$(echo "$matches" | grep -c . || true)
sleep 3  # let the slower projections (leaderboard, matchmaking, telemetry) drain

echo "== projections agree with profile"
q profile-db mongosh --quiet profile --eval \
    'db.profiles.find({}, {mmr: 1}).forEach(p => print(p._id + " " + p.mmr))' | sort >"$tmp/profile"
q leaderboard-db redis-cli ZRANGE lb:board:mmr 0 -1 WITHSCORES | paste - - | tr '\t' ' ' | sort >"$tmp/lb"
q matchmaking-db redis-cli HGETALL mm:mmr | paste - - | tr '\t' ' ' | sort >"$tmp/mm"
total=$(wc -l <"$tmp/profile")
lb_bad=$(join -a1 "$tmp/profile" "$tmp/lb" | awk 'NF < 3 || $2 != $3' | wc -l)
mm_bad=$(join -a1 "$tmp/profile" "$tmp/mm" | awk 'NF < 3 || $2 != $3' | wc -l)
echo "  profiles: $total; leaderboard disagrees on $lb_bad; matchmaking disagrees on $mm_bad"
[ "$lb_bad" -eq 0 ] && [ "$mm_bad" -eq 0 ] || fail=1
drift=$(awk '{ s += $2 - 1000 } END { print s + 0 }' "$tmp/profile")
echo "  total MMR drift from 1000 per player: $drift (Elo is zero-sum up to rounding)"

echo "== inventory: every wallet equals its ledger"
bad=$(q inventory-db psql -U toy -d inventory -tAc \
    "SELECT count(*) FROM wallets w WHERE coins <> (SELECT COALESCE(sum(delta), 0) FROM ledger l WHERE l.player_id = w.player_id)")
wallets=$(q inventory-db psql -U toy -d inventory -tAc "SELECT count(*) FROM wallets")
echo "  wallets: $wallets; out of balance: $bad"
[ "$bad" -eq 0 ] || fail=1

echo "== telemetry stored every match of this run ($n)"
ids=$(echo "$matches" | sed 's/.*/"&"/' | paste -sd, -)
got=$(q telemetry-db mongosh --quiet telemetry --eval \
    "db.events.countDocuments({type: 'match.completed', key: {\$in: [$ids]}})")
echo "  match.completed events: $got"
[ "$got" -eq "$n" ] || fail=1
sh scripts/kpis.sh 5 | sed 's/^/  /'

rm -rf "$tmp"
[ "$fail" -eq 0 ] && echo "OK" || echo "FAILURES above"
exit $fail
