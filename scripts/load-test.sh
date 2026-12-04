#!/usr/bin/env bash
# Simulates library visitors: mostly browsing/searching the catalogue (cache hits),
# plus some borrowing and returning (which invalidates the cache).
# Usage: ./scripts/load-test.sh [seconds]
# Needs: kubectl -n library port-forward svc/library-api 8080:80
URL=${URL:-http://localhost:8080}
DURATION=${1:-180}
END=$((SECONDS + DURATION))
SEARCHES=(austen orwell tolkien kalam the harari "" "" "")
echo "Simulating library traffic against $URL for ${DURATION}s..."
while [ $SECONDS -lt $END ]; do
  for _ in $(seq 15); do
    q=${SEARCHES[$((RANDOM % ${#SEARCHES[@]}))]}
    curl -s -o /dev/null "$URL/api/books?q=$q" &
  done
  wait
  # every round, one visitor borrows a book and returns it 90% of the time
  loan=$(curl -s -X POST -H 'Content-Type: application/json' \
           -d "{\"member\":\"visitor-$RANDOM\",\"days\":14}" \
           "$URL/api/books/$((RANDOM % 12 + 1))/borrow" | sed -n 's/.*"id": *\([0-9]*\).*/\1/p' | head -1)
  if [ -n "$loan" ] && [ $((RANDOM % 10)) -ne 0 ]; then
    curl -s -o /dev/null -X POST "$URL/api/loans/$loan/return"
  fi
done
echo "Done."
