#!/usr/bin/env bash
# End-to-end check of the packaged consumer with a disposable local Kafka broker.
set -euo pipefail
cd "$(dirname "$0")"
jar="$PWD/inventory/target/inventory-example.jar"
if [[ ! -f "$jar" ]]; then
    echo "Build the inventory example first. See spring-kafka/README.md." >&2
    exit 1
fi

work=$(mktemp -d)
broker=""
app=""
cleanup() {
    if [[ -n "$app" ]]; then
        kill "$app" 2>/dev/null || true
        wait "$app" 2>/dev/null || true
    fi
    if [[ -n "$broker" ]]; then
        docker stop "$broker" >/dev/null 2>&1 || true
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

broker=$(docker run --detach --rm -p 127.0.0.1:9092:9092 apache/kafka:4.2.2)
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
cd "$work"
java -jar "$jar" --spring.kafka.bootstrap-servers=localhost:9092 \
    --spring.datasource.url="jdbc:h2:file:$work/stock" >consumer.log 2>&1 &
app=$!

wait_for_log() {
    local deadline=$((SECONDS + 60))
    until grep -Fq "$1" consumer.log; do
        if ! kill -0 "$app" 2>/dev/null || (( SECONDS >= deadline )); then
            tail -n 60 consumer.log >&2
            echo "Missing consumer log: $1" >&2
            exit 1
        fi
        sleep 1
    done
}
wait_for_log "partitions assigned:"
docker exec -i "$broker" /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic redelivery.inventory.v1 \
    --reader-property parse.key=true --reader-property 'key.separator=|' <<'EVENTS'
BOLT|{"id":"shipment-1","delta":12}
BOLT|{"id":"shipment-1","delta":12}
BOLT|{"id":"shipment-1","delta":99}
BOLT|{"id":"sale-2","delta":-3}
EVENTS

wait_for_log "Applied movement sale-2 for BOLT"
grep -F "Applied movement shipment-1 for BOLT" consumer.log
grep -F "Ignored duplicate movement shipment-1 for BOLT" consumer.log
grep -F "Applied movement sale-2 for BOLT" consumer.log
[[ $(grep -Fc "Applied movement shipment-1 for BOLT" consumer.log) == 1 ]]
rejected=$(docker exec "$broker" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic redelivery.inventory.v1.dlt \
    --from-beginning --max-messages 1 --timeout-ms 15000 --formatter-property print.key=true)
printf 'Dead letter: %s\n' "$rejected"
[[ "$rejected" == $'BOLT\t{"id":"shipment-1","delta":99}' ]]
echo "Packaged consumer verified."
