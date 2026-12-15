#!/bin/sh
# M1 check: signup/login/me through the load balancer, the error paths, a burst of concurrent
# traffic, and that every signup produced exactly one account.created event.
#   usage (WSL, repo root): docker compose up -d --build --scale gateway=3 --scale account=2
#                           sh scripts/m1-check.sh [burst_size]
set -eu
cd "$(dirname "$0")/.."

URL=${URL:-http://localhost:8000}
BURST=${1:-200}
RUN=r$(date +%s)          # username prefix for this run
PW=correct-horse-battery
fail=0

# req METHOD PATH [JSON] [TOKEN] -> prints "<status> <body>"
req() {
    tmp=$(mktemp)
    code=$(curl -s -o "$tmp" -w '%{http_code}' -X "$1" "$URL$2" \
        ${3:+-H 'Content-Type: application/json' -d "$3"} ${4:+-H "Authorization: Bearer $4"})
    echo "$code $(cat "$tmp")"; rm -f "$tmp"
}
expect() {  # expect <want status> <label> <response>
    got=${3%% *}
    if [ "$got" = "$1" ]; then echo "ok   $2 -> $got"; else echo "FAIL $2 -> $3 (want $1)"; fail=1; fi
}
field() { echo "$1" | sed -n "s/.*\"$2\":\"\([^\"]*\)\".*/\1/p"; }

echo "waiting for a ready gateway behind the load balancer..."
for _ in $(seq 60); do [ "$(req GET /healthz | cut -c1-3)" = 200 ] && break; sleep 1; done

echo "== functional"
r=$(req POST /signup "{\"username\":\"${RUN}_alice\",\"password\":\"$PW\"}"); expect 201 "signup" "$r"
token=$(field "$r" token)
expect 409 "signup same name"     "$(req POST /signup "{\"username\":\"${RUN}_alice\",\"password\":\"$PW\"}")"
expect 400 "signup bad username"  "$(req POST /signup '{"username":"a!","password":"whatever123"}')"
expect 400 "signup short pw"      "$(req POST /signup "{\"username\":\"${RUN}_bob\",\"password\":\"short\"}")"
expect 400 "signup not json"      "$(req POST /signup 'nope')"
expect 401 "login wrong pw"       "$(req POST /login "{\"username\":\"${RUN}_alice\",\"password\":\"wrong-password\"}")"
expect 401 "login no such user"   "$(req POST /login "{\"username\":\"${RUN}_nobody\",\"password\":\"$PW\"}")"
r=$(req POST /login "{\"username\":\"${RUN}_alice\",\"password\":\"$PW\"}"); expect 200 "login" "$r"
r=$(req GET /me "" "$token"); expect 200 "me" "$r"
[ "$(field "$r" username)" = "${RUN}_alice" ] || { echo "FAIL me returned wrong user: $r"; fail=1; }
expect 401 "me without token"     "$(req GET /me)"
expect 401 "me tampered token"    "$(req GET /me "" "${token%?}x")"

echo "== burst: $BURST signups then $BURST logins, 25 concurrent"
seq "$BURST" | xargs -P 25 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST "$URL/signup" \
    -H 'Content-Type: application/json' -d "{\"username\":\"${RUN}_u{}\",\"password\":\"$PW\"}" \
    | sort | uniq -c | sed 's/^/  signup /'
seq "$BURST" | xargs -P 25 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST "$URL/login" \
    -H 'Content-Type: application/json' -d "{\"username\":\"${RUN}_u{}\",\"password\":\"$PW\"}" \
    | sort | uniq -c | sed 's/^/  login  /'

echo "== account.created events for this run (want $((BURST + 1)))"
events=$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic account.created --from-beginning --timeout-ms 8000 2>/dev/null | grep -c "\"${RUN}_" || true)
echo "  $events"
[ "$events" -eq $((BURST + 1)) ] || { echo "FAIL expected $((BURST + 1)) account.created events"; fail=1; }

echo "== requests served per gateway instance (whole log)"
for c in $(docker ps --format '{{.Names}}' --filter label=com.docker.compose.service=gateway); do
    echo "  $c: $(docker logs "$c" 2>&1 | grep -c ' -> ')"
done

[ "$fail" -eq 0 ] && echo "OK" || echo "FAILURES above"
exit $fail
