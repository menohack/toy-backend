#!/bin/sh
# M4 check: live ops and the store's purchase saga.
#   - admin API: auth, validation
#   - store for a new player: an unaffordable order FAILS and charges nothing, an affordable one
#     COMPLETES; a sale (store.discount_pct) changes the price and ends by itself at its `until`
#   - queues.closed refuses tickets; xp_multiplier doubles XP for a botclient run (bots also shop)
#   - money adds up across services: every wallet equals its ledger, no order is left PENDING, and
#     store's completed orders match inventory's purchase ledger row for row
#   usage (WSL, repo root): docker compose up -d --build ...;  sh scripts/m4-check.sh [bots]
set -eu
cd "$(dirname "$0")/.."

URL=${URL:-http://$(docker compose port lb 8000)}
ADMIN_KEY=${ADMIN_KEY:-dev-admin-key}
BOTS=${1:-40}
RUN=s$(date +%s)
fail=0
tmp=$(mktemp -d)

req() {  # req METHOD PATH [TOKEN] [BODY] -> "<status> <body>"
    code=$(curl -s -o "$tmp/body" -w '%{http_code}' -X "$1" "$URL$2" ${3:+-H "Authorization: Bearer $3"} \
        ${4:+-H 'Content-Type: application/json' -d "$4"})
    echo "$code $(cat "$tmp/body")"
}
admin() {  # admin KEY JSON [ADMIN_KEY] -> "<status> <body>"
    code=$(curl -s -o "$tmp/body" -w '%{http_code}' -X PUT "$URL/admin/liveops/$1" \
        -H "X-Admin-Key: ${3-$ADMIN_KEY}" -H 'Content-Type: application/json' -d "$2")
    echo "$code $(cat "$tmp/body")"
}
expect() {
    got=${3%% *}
    if [ "$got" = "$1" ]; then echo "ok   $2 -> $got"; else echo "FAIL $2 -> $3 (want $1)"; fail=1; fi
}
check() {  # check DESCRIPTION CONDITION-RESULT(0/1) DETAIL
    if [ "$2" = 0 ]; then echo "ok   $1"; else echo "FAIL $1: $3"; fail=1; fi
}
num() { echo "$1" | sed -n "s/.*\"$2\":\([0-9-]*\).*/\1/p" | head -1; }
str() { echo "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p" | head -1; }
q() { docker compose exec -T "$@"; }
in_s() { date -u -d "+$1 seconds" +%Y-%m-%dT%H:%M:%SZ; }
order() {  # order TOKEN ITEM -> the settled order's body
    o=$(req POST /store/orders "$1" "{\"item_id\":\"$2\"}")
    [ "${o%% *}" = 202 ] || { echo "$o"; return; }
    id=$(str "$o" order_id)
    for _ in $(seq 100); do
        o=$(req GET "/store/orders/$id" "$1")
        [ "$(str "$o" status)" != PENDING ] && break
        sleep 0.1
    done
    echo "${o#* }"
}
# Waits (up to ~5s) until every store instance applies the config: polls the catalog as fresh players,
# which spread over store's partitions and so over its instances.
catalog_discount() {  # catalog_discount TOKEN... -> the discounts seen, space-separated
    for tk in "$@"; do printf '%s ' "$(num "$(req GET /store/catalog "$tk")" discount_pct)"; done
}
signup() {
    r=$(curl -s -X POST "$URL/signup" -H 'Content-Type: application/json' \
        -d "{\"username\":\"${RUN}_$1\",\"password\":\"password-123\"}")
    echo "$r" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p'
}

echo "waiting for a ready gateway behind the load balancer..."
for _ in $(seq 60); do [ "$(req GET /healthz | cut -c1-3)" = 200 ] && break; sleep 1; done
for k in xp_multiplier store.discount_pct queues.closed; do admin "$k" '{"value":null}' >/dev/null; done

echo "== admin API"
expect 403 "set without the admin key"   "$(admin xp_multiplier '{"value":2}' '')"
expect 403 "set with a wrong key"         "$(admin xp_multiplier '{"value":2}' wrong)"
expect 400 "unknown key"                  "$(admin xp_multipler '{"value":2}')"
expect 400 "value out of range"           "$(admin xp_multiplier '{"value":50}')"
expect 400 "bad until"                    "$(admin xp_multiplier '{"value":2,"until":"tomorrow"}')"

echo "== store: a new player with 500 starter coins"
t=$(signup dave)
for _ in $(seq 50); do [ "$(num "$(req GET /inventory "$t")" coins)" = 500 ] && break; sleep 0.2; done
r=$(req GET /store/catalog "$t"); expect 200 "catalog" "$r"
expect 404 "order an unknown item" "$(req POST /store/orders "$t" '{"item_id":"nope"}')"
expect 401 "order without a token"  "$(req POST /store/orders '' '{"item_id":"potion"}')"
o=$(order "$t" skin_gold)
check "gold skin (1000) fails: insufficient_funds" "$([ "$(str "$o" status)" = FAILED ] && [ "$(str "$o" reason)" = insufficient_funds ]; echo $?)" "$o"
o=$(order "$t" potion)
check "potion (50) completes" "$([ "$(str "$o" status)" = COMPLETE ]; echo $?)" "$o"
r=$(req GET /inventory "$t")
check "inventory: 450 coins and a potion" "$([ "$(num "$r" coins)" = 450 ] && echo "$r" | grep -q '"potion"'; echo $?)" "$r"
keyed() {  # keyed TOKEN KEY ITEM -> "<status> <body>"
    code=$(curl -s -o "$tmp/body" -w '%{http_code}' -X POST "$URL/store/orders" -H "Authorization: Bearer $1" \
        -H "Idempotency-Key: $2" -H 'Content-Type: application/json' -d "{\"item_id\":\"$3\"}")
    echo "$code $(cat "$tmp/body")"
}
k1=$(keyed "$t" "$RUN-k1" shield); k2=$(keyed "$t" "$RUN-k1" shield)
check "a retried order (same Idempotency-Key) returns the first order" \
    "$([ "$(str "$k1" order_id)" = "$(str "$k2" order_id)" ] && echo "$k2" | grep -q '"replayed":true'; echo $?)" "$k1 / $k2"
expect 422 "the same key for another item" "$(keyed "$t" "$RUN-k1" sword)"
for _ in $(seq 50); do [ "$(num "$(req GET /inventory "$t")" coins)" = 250 ] && break; sleep 0.1; done
r=$(req GET /inventory "$t")
check "the shield was charged once (250 coins)" "$([ "$(num "$r" coins)" = 250 ]; echo $?)" "$r"

echo "== live ops: a sale that ends by itself"
until=$(in_s 8)
expect 200 "store.discount_pct = 50 until $until" "$(admin store.discount_pct "{\"value\":50,\"until\":\"$until\"}")"
buyers="$(signup e1) $(signup e2) $(signup e3) $(signup e4)"
for _ in $(seq 50); do seen=$(catalog_discount $buyers); [ "$seen" = "50 50 50 50 " ] && break; sleep 0.1; done
check "every store instance applies the sale" "$([ "$seen" = "50 50 50 50 " ]; echo $?)" "saw: $seen"
r=$(req GET /liveops "$t")
check "GET /liveops shows it active" "$(echo "$r" | grep -q '"store.discount_pct":{"active":true'; echo $?)" "$r"
o=$(order "$t" potion)
check "potion at half price (25)" "$([ "$(num "$o" price)" = 25 ] && [ "$(str "$o" status)" = COMPLETE ]; echo $?)" "$o"
sleep $(( $(date -d "$until" +%s) - $(date +%s) + 1 ))
seen=$(catalog_discount $buyers)
check "the sale ended at its until, with no one publishing" "$([ "$seen" = "0 0 0 0 " ]; echo $?)" "saw: $seen"

echo "== live ops: close a queue"
admin queues.closed '{"value":["brawl"]}' >/dev/null
sleep 1
expect 409 "brawl ticket while brawl is closed" "$(req POST /matchmaking/tickets "$t" '{"queue":"brawl"}')"
admin queues.closed '{"value":null}' >/dev/null
sleep 1
r=$(req POST /matchmaking/tickets "$t" '{"queue":"brawl"}'); expect 202 "brawl ticket once reopened" "$r"
req DELETE "/matchmaking/tickets/$(str "$r" ticket_id)" "$t" >/dev/null

echo "== live ops: double XP for a botclient run of $BOTS bots (each also buys a sword, then fails a gold skin)"
admin xp_multiplier '{"value":2}' >/dev/null
sleep 1
docker compose --profile tools build -q botclient >/dev/null 2>&1
docker compose run --rm -T botclient --bots "$BOTS" --xp-multiplier 2 >"$tmp/bots" 2>/dev/null || fail=1
admin xp_multiplier '{"value":null}' >/dev/null
grep -v '^match ' "$tmp/bots" | sed 's/^/  /'
sleep 3  # let the saga's tail and telemetry drain

echo "== money adds up across store and inventory"
pending=$(q store-db psql -U toy -d store -tAc \
    "SELECT count(*) FROM orders WHERE status = 'PENDING' AND created_at < now() - interval '2 seconds'")
check "no order left PENDING" "$([ "$pending" -eq 0 ]; echo $?)" "$pending pending"
bad=$(q inventory-db psql -U toy -d inventory -tAc \
    "SELECT count(*) FROM wallets w WHERE coins <> (SELECT COALESCE(sum(delta), 0) FROM ledger l WHERE l.player_id = w.player_id)")
check "every wallet equals its ledger" "$([ "$bad" -eq 0 ]; echo $?)" "$bad out of balance"
q store-db psql -U toy -d store -tAc \
    "SELECT order_id || ' ' || player_id || ' ' || price FROM orders WHERE status = 'COMPLETE' ORDER BY 1" >"$tmp/store"
q inventory-db psql -U toy -d inventory -tAc \
    "SELECT ref || ' ' || player_id || ' ' || -delta FROM ledger WHERE reason = 'purchase' ORDER BY 1" >"$tmp/ledger"
orders=$(grep -c . "$tmp/store" || true)
diffs=$(diff "$tmp/store" "$tmp/ledger" | grep -c '^[<>]' || true)
check "store's $orders completed orders = inventory's purchase ledger" "$([ "$diffs" -eq 0 ]; echo $?)" \
    "$diffs rows differ: $(diff "$tmp/store" "$tmp/ledger" | head -4 | tr '\n' ' ')"
failed_charged=$(q store-db psql -U toy -d store -tAc "SELECT order_id FROM orders WHERE status = 'FAILED'" |
    grep -cxFf "$(q inventory-db psql -U toy -d inventory -tAc "SELECT ref FROM ledger WHERE reason='purchase'" >"$tmp/refs"; echo "$tmp/refs")" || true)
check "no FAILED order was charged" "$([ "$failed_charged" -eq 0 ]; echo $?)" "$failed_charged charged"
sh scripts/kpis.sh 4 | sed 's/^/  /'

rm -rf "$tmp"
[ "$fail" -eq 0 ] && echo "OK" || echo "FAILURES above"
exit $fail
