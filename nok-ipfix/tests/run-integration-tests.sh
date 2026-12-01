#!/usr/bin/env bash

# Integration tests for the GoFlow2 -> Kafka -> consumer -> PostgreSQL pipeline.

set -Eeuo pipefail

NAMESPACE="${NAMESPACE:-nok-ipfix}"
CLUSTER_ID="${CLUSTER_ID:-bng-1}"
KUBECTL="${KUBECTL:-kubectl}"
GENERATOR_IMAGE="${GENERATOR_IMAGE:-python:3.12-alpine}"
E2E_MESSAGES="${E2E_MESSAGES:-10}"
LOAD_MESSAGES="${LOAD_MESSAGES:-6000}"
MIN_SCALE_LAG="${MIN_SCALE_LAG:-1500}"
EXPECTED_SCALE_REPLICAS="${EXPECTED_SCALE_REPLICAS:-2}"
TEST_TIMEOUT="${TEST_TIMEOUT:-300}"
POLL_SECONDS="${POLL_SECONDS:-5}"

CONSUMER_DEPLOYMENT="${CONSUMER_DEPLOYMENT:-ipfix-consumer}"
SCALED_OBJECT="${SCALED_OBJECT:-ipfix-consumer-scaler}"
POSTGRES_STATEFULSET="${POSTGRES_STATEFULSET:-ipfix-postgres}"
KAFKA_GROUP="${KAFKA_GROUP:-ipfix-postgres-consumer}"
DLQ_TOPIC="${DLQ_TOPIC:-ipfix-dlq}"

RUN_E2E=1
RUN_DLQ=1
RUN_SCALING=1
PASS_COUNT=0
PASS_RESULTS=()
GENERATOR_JOB=""
SCALING_MUTATED=0
ORIGINAL_REPLICAS=""
ORIGINAL_PAUSED=""

usage() {
    cat <<EOF
Usage: $(basename "$0") [options]

Options:
  --cluster ID       Cluster from clusters.conf (default: ${CLUSTER_ID})
  --skip-e2e         Skip the end-to-end persistence test
  --skip-dlq         Skip the invalid-message DLQ test
  --skip-scaling     Skip the KEDA consumer scale-up test
  -h, --help         Show this help

Useful environment variables:
  KUBECTL, NAMESPACE, GENERATOR_IMAGE, E2E_MESSAGES, LOAD_MESSAGES,
  MIN_SCALE_LAG, EXPECTED_SCALE_REPLICAS, TEST_TIMEOUT, POLL_SECONDS,
  DLQ_TOPIC

Examples:
  ./tests/run-integration-tests.sh --cluster bng-1
  LOAD_MESSAGES=10000 ./tests/run-integration-tests.sh --cluster bng-1
EOF
}

log() {
    printf '[INFO] %s\n' "$*"
}

test_start() {
    printf '\n[TEST] %s\n' "$*"
}

evidence() {
    printf '[EVIDENCE] %s\n' "$*"
}

skip() {
    printf '[SKIP] %s\n' "$*"
}

pass() {
    PASS_COUNT=$((PASS_COUNT + 1))
    PASS_RESULTS+=("$*")
    printf '[PASS] %s\n' "$*"
}

fail() {
    printf '[FAIL] %s\n' "$*" >&2
    exit 1
}

while (($# > 0)); do
    case "$1" in
        --cluster)
            (($# >= 2)) || fail "--cluster requires a value"
            CLUSTER_ID="$2"
            shift 2
            ;;
        --skip-e2e)
            RUN_E2E=0
            shift
            ;;
        --skip-dlq)
            RUN_DLQ=0
            shift
            ;;
        --skip-scaling)
            RUN_SCALING=0
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            fail "Unknown option: $1"
            ;;
    esac
done

[[ "$CLUSTER_ID" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]] ||
    fail "Invalid cluster ID: ${CLUSTER_ID}"

TOPIC="ipfix-${CLUSTER_ID}"
GOFLOW_DEPLOYMENT="goflow-${CLUSTER_ID}"
GOFLOW_SERVICE="goflow-${CLUSTER_ID}"

k() {
    "$KUBECTL" "$@"
}

cleanup() {
    local exit_code=$?
    trap - EXIT INT TERM

    if [[ -n "$GENERATOR_JOB" ]]; then
        k delete job "$GENERATOR_JOB" -n "$NAMESPACE" \
            --ignore-not-found --wait=false >/dev/null 2>&1 || true
    fi

    if ((SCALING_MUTATED == 1)); then
        log "Restoring KEDA pause annotation and consumer replica count"
        if [[ -n "$ORIGINAL_PAUSED" ]]; then
            k annotate scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" \
                "autoscaling.keda.sh/paused=${ORIGINAL_PAUSED}" --overwrite \
                >/dev/null 2>&1 || true
        else
            k annotate scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" \
                autoscaling.keda.sh/paused- >/dev/null 2>&1 || true
        fi

        if [[ "$ORIGINAL_REPLICAS" =~ ^[0-9]+$ ]]; then
            k scale deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
                --replicas="$ORIGINAL_REPLICAS" >/dev/null 2>&1 || true
        fi
        evidence "Restoration requested: paused=${ORIGINAL_PAUSED:-false}, consumer replicas=${ORIGINAL_REPLICAS}"
    fi

    exit "$exit_code"
}
trap cleanup EXIT INT TERM

wait_for_deployment() {
    local deployment="$1"
    k rollout status "deployment/${deployment}" -n "$NAMESPACE" \
        --timeout="${TEST_TIMEOUT}s" >/dev/null
}

wait_for_replicas() {
    local minimum="$1"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local ready

    while ((SECONDS < deadline)); do
        ready="$(k get deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
            -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)"
        ready="${ready:-0}"
        if [[ "$ready" =~ ^[0-9]+$ ]] && ((ready >= minimum)); then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

get_postgres_pod() {
    k get pod -n "$NAMESPACE" -l app="$POSTGRES_STATEFULSET" \
        -o jsonpath='{.items[0].metadata.name}'
}

get_broker_pod() {
    k get pod -n "$NAMESPACE" -l app=kafka \
        -o jsonpath='{.items[0].metadata.name}'
}

flow_count() {
    local postgres_pod="$1"
    k exec -n "$NAMESPACE" "$postgres_pod" -- \
        psql -U ipfix -d ipfix -Atqc \
        "SELECT count(*) FROM ipfix_flows WHERE cluster_id = '${CLUSTER_ID}';" \
        | tr -d '[:space:]'
}

source_flow_count() {
    local postgres_pod="$1"
    local source_partition="$2"
    local source_offset="$3"

    k exec -n "$NAMESPACE" "$postgres_pod" -- \
        psql -U ipfix -d ipfix -Atqc \
        "SELECT count(*) FROM ipfix_flows
         WHERE source_topic = '${TOPIC}'
           AND source_partition = ${source_partition}
           AND source_offset = ${source_offset};" \
        | tr -d '[:space:]'
}

topic_partition_offsets() {
    local broker_pod="$1"
    local topic="$2"

    k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
        /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka:9092 \
        --topic "$topic" 2>/dev/null |
        awk -F: -v expected_topic="$topic" '
            $1 == expected_topic && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ {
                print $2, $3
            }
        '
}

topic_total_offset() {
    local broker_pod="$1"
    local topic="$2"

    topic_partition_offsets "$broker_pod" "$topic" |
        awk '{ total += $2 } END { print total + 0 }'
}

consumer_committed_offset() {
    local broker_pod="$1"
    local topic="$2"
    local partition="$3"
    local output

    output="$(k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
        /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka:9092 \
        --describe --group "$KAFKA_GROUP" 2>/dev/null || true)"

    awk -v expected_topic="$topic" -v expected_partition="$partition" '
        /^GROUP[[:space:]]/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "TOPIC") topic_column = i
                if ($i == "PARTITION") partition_column = i
                if ($i == "CURRENT-OFFSET") offset_column = i
            }
            next
        }
        topic_column && partition_column && offset_column &&
        $topic_column == expected_topic &&
        $partition_column == expected_partition {
            print $offset_column
            found = 1
            exit
        }
        END {
            if (!found) print -1
        }
    ' <<<"$output"
}

consumer_lag() {
    local broker_pod="$1"
    local output

    output="$(k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
        /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka:9092 \
        --describe --group "$KAFKA_GROUP" 2>/dev/null || true)"

    awk '
        /^GROUP[[:space:]]/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "LAG") lag_column = i
            }
            next
        }
        lag_column && $lag_column ~ /^[0-9]+$/ {
            total += $lag_column
            found = 1
        }
        END {
            if (found) print total
            else print 0
        }
    ' <<<"$output"
}

wait_for_lag_at_least() {
    local broker_pod="$1"
    local minimum="$2"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local lag

    while ((SECONDS < deadline)); do
        lag="$(consumer_lag "$broker_pod")"
        log "Kafka consumer lag: ${lag} (waiting for >= ${minimum})"
        if [[ "$lag" =~ ^[0-9]+$ ]] && ((lag >= minimum)); then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

wait_for_lag_to_drain() {
    local broker_pod="$1"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local lag

    while ((SECONDS < deadline)); do
        lag="$(consumer_lag "$broker_pod")"
        log "Kafka consumer lag: ${lag} (waiting for 0)"
        if [[ "$lag" == "0" ]]; then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

wait_for_topic_offset_increase() {
    local broker_pod="$1"
    local topic="$2"
    local baseline="$3"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local current

    while ((SECONDS < deadline)); do
        current="$(topic_total_offset "$broker_pod" "$topic")"
        log "${topic} total end offset: ${current} (baseline ${baseline})"
        if [[ "$current" =~ ^[0-9]+$ ]] && ((current > baseline)); then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

wait_for_source_commit() {
    local broker_pod="$1"
    local source_partition="$2"
    local source_offset="$3"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local committed

    while ((SECONDS < deadline)); do
        committed="$(
            consumer_committed_offset \
                "$broker_pod" "$TOPIC" "$source_partition"
        )"
        log "Consumer committed offset for ${TOPIC}[${source_partition}]: ${committed}"
        if [[ "$committed" =~ ^[0-9]+$ ]] &&
            ((committed > source_offset)); then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

wait_for_flow_increase() {
    local postgres_pod="$1"
    local baseline="$2"
    local deadline=$((SECONDS + TEST_TIMEOUT))
    local current

    while ((SECONDS < deadline)); do
        current="$(flow_count "$postgres_pod")"
        log "PostgreSQL flow count: ${current} (baseline ${baseline})"
        if [[ "$current" =~ ^[0-9]+$ ]] && ((current > baseline)); then
            return 0
        fi
        sleep "$POLL_SECONDS"
    done
    return 1
}

send_ipfix() {
    local count="$1"
    GENERATOR_JOB="ipfix-it-${CLUSTER_ID}-${RANDOM}"

    log "Sending ${count} synthetic IPFIX records through ${GOFLOW_SERVICE}:4739"
    cat <<EOF | k apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata:
  name: ${GENERATOR_JOB}
  namespace: ${NAMESPACE}
  labels:
    app: ipfix-integration-test
spec:
  backoffLimit: 1
  ttlSecondsAfterFinished: 300
  template:
    metadata:
      labels:
        app: ipfix-integration-test
    spec:
      restartPolicy: Never
      containers:
        - name: generator
          image: ${GENERATOR_IMAGE}
          imagePullPolicy: IfNotPresent
          env:
            - name: TARGET_HOST
              value: "${GOFLOW_SERVICE}.${NAMESPACE}.svc.cluster.local"
            - name: MESSAGE_COUNT
              value: "${count}"
          command: ["python3", "-c"]
          args:
            - |
              import os
              import socket
              import struct
              import time

              host = os.environ["TARGET_HOST"]
              count = int(os.environ["MESSAGE_COUNT"])
              target = (host, 4739)
              sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

              template_record = (
                  struct.pack("!HH", 256, 3)
                  + struct.pack("!HH", 8, 4)
                  + struct.pack("!HH", 12, 4)
                  + struct.pack("!HH", 2, 8)
              )
              template_set = struct.pack(
                  "!HH", 2, 4 + len(template_record)
              ) + template_record

              for sequence in range(count):
                  data = (
                      socket.inet_aton("192.0.2.1")
                      + socket.inet_aton("198.51.100.1")
                      + struct.pack("!Q", sequence + 1)
                  )
                  data_set = struct.pack("!HH", 256, 4 + len(data)) + data
                  length = 16 + len(template_set) + len(data_set)
                  header = struct.pack(
                      "!HHIII",
                      10,
                      length,
                      int(time.time()),
                      sequence,
                      4242,
                  )
                  sock.sendto(header + template_set + data_set, target)

              print(f"sent {count} IPFIX records to {host}:4739")
EOF

    if ! k wait -n "$NAMESPACE" --for=condition=complete \
        "job/${GENERATOR_JOB}" --timeout="${TEST_TIMEOUT}s" >/dev/null; then
        k logs -n "$NAMESPACE" "job/${GENERATOR_JOB}" --all-containers=true >&2 || true
        fail "Synthetic IPFIX generator did not complete"
    fi

    k logs -n "$NAMESPACE" "job/${GENERATOR_JOB}" --all-containers=true
    k delete job "$GENERATOR_JOB" -n "$NAMESPACE" --wait=false >/dev/null
    GENERATOR_JOB=""
}

publish_malformed_message() {
    local broker_pod="$1"
    local payload="$2"

    log "Publishing malformed JSON to ${TOPIC}"
    if ! printf '%s\n' "$payload" |
        k exec -i -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
            /opt/kafka/bin/kafka-console-producer.sh \
            --bootstrap-server kafka:9092 \
            --topic "$TOPIC" >/dev/null; then
        fail "Could not publish malformed JSON to ${TOPIC}"
    fi
}

validate_dlq_record() {
    local record="$1"
    local expected_payload="$2"

    python3 -c '
import json
import sys
from datetime import datetime

expected_cluster, expected_topic, expected_payload = sys.argv[1:]
record = json.loads(sys.stdin.read())

assert record["cluster_id"] == expected_cluster

source = record["source"]
assert source["topic"] == expected_topic
assert isinstance(source["partition"], int) and source["partition"] >= 0
assert isinstance(source["offset"], int) and source["offset"] >= 0
assert isinstance(source["timestamp"], int) and source["timestamp"] >= 0

failure = record["failure"]
assert failure["stage"] == "message_validation"
assert failure["error_type"] == "JSONDecodeError"
assert isinstance(failure["error_message"], str) and failure["error_message"]
assert failure["retry_count"] == 0
datetime.fromisoformat(failure["failed_at"].replace("Z", "+00:00"))

assert record["original_message"] == expected_payload
print(
    source["partition"],
    source["offset"],
    failure["stage"],
    failure["error_type"],
    failure["retry_count"],
    failure["failed_at"],
    sep="\t",
)
' "$CLUSTER_ID" "$TOPIC" "$expected_payload" <<<"$record" 2>/dev/null
}

find_and_validate_dlq_record() {
    local broker_pod="$1"
    local expected_payload="$2"
    local baseline_name="$3"
    local -n baseline_offsets_ref="$baseline_name"
    local partition
    local current_offset
    local start_offset
    local message_count
    local output
    local record
    local parsed

    while read -r partition current_offset; do
        start_offset="${baseline_offsets_ref[$partition]:-0}"
        message_count=$((current_offset - start_offset))
        ((message_count > 0)) || continue

        output="$(k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
            /opt/kafka/bin/kafka-console-consumer.sh \
            --bootstrap-server kafka:9092 \
            --topic "$DLQ_TOPIC" \
            --partition "$partition" \
            --offset "$start_offset" \
            --max-messages "$message_count" \
            --timeout-ms 10000 2>/dev/null || true)"

        while IFS= read -r record; do
            [[ -n "$record" ]] || continue
            if parsed="$(
                validate_dlq_record "$record" "$expected_payload"
            )"; then
                printf '%s\n' "$parsed"
                return 0
            fi
        done <<<"$output"
    done < <(topic_partition_offsets "$broker_pod" "$DLQ_TOPIC")

    return 1
}

preflight() {
    local resource
    local consumer_ready
    local goflow_ready

    test_start "Core workload readiness"
    command -v "${KUBECTL%% *}" >/dev/null 2>&1 ||
        fail "kubectl is not installed or not in PATH"
    if ((RUN_DLQ == 1)); then
        command -v python3 >/dev/null 2>&1 ||
            fail "python3 is required to validate DLQ JSON records"
    fi
    k cluster-info >/dev/null 2>&1 ||
        fail "kubectl cannot connect to the Kubernetes cluster"
    k get namespace "$NAMESPACE" >/dev/null 2>&1 ||
        fail "Namespace ${NAMESPACE} does not exist"

    for resource in \
        "deployment/${GOFLOW_DEPLOYMENT}" \
        "service/${GOFLOW_SERVICE}" \
        "statefulset/kafka-broker" \
        "service/kafka" \
        "statefulset/${POSTGRES_STATEFULSET}" \
        "deployment/${CONSUMER_DEPLOYMENT}"; do
        k get "$resource" -n "$NAMESPACE" >/dev/null 2>&1 ||
            fail "Required resource is missing: ${resource}"
    done

    wait_for_deployment "$GOFLOW_DEPLOYMENT" ||
        fail "GoFlow2 deployment is not ready"
    wait_for_deployment "$CONSUMER_DEPLOYMENT" ||
        fail "Consumer deployment is not ready"
    k rollout status "statefulset/kafka-broker" -n "$NAMESPACE" \
        --timeout="${TEST_TIMEOUT}s" >/dev/null ||
        fail "Kafka broker is not ready"
    k rollout status "statefulset/${POSTGRES_STATEFULSET}" -n "$NAMESPACE" \
        --timeout="${TEST_TIMEOUT}s" >/dev/null ||
        fail "PostgreSQL is not ready"

    goflow_ready="$(k get deployment "$GOFLOW_DEPLOYMENT" -n "$NAMESPACE" \
        -o jsonpath='{.status.readyReplicas}')"
    consumer_ready="$(k get deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
        -o jsonpath='{.status.readyReplicas}')"
    evidence "GoFlow2 ready replicas=${goflow_ready:-0}; consumer ready replicas=${consumer_ready:-0}; Kafka and PostgreSQL rollouts are ready"
    pass "Core GoFlow2, Kafka, consumer, and PostgreSQL workloads are ready"
}

test_kafka() {
    local broker_pod="$1"
    local description
    local partition_count

    test_start "Kafka source topic"
    description="$(k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 \
        --describe --topic "$TOPIC" 2>&1)" ||
        fail "Kafka topic ${TOPIC} is not available"

    printf '%s\n' "$description"
    grep -q "Topic: ${TOPIC}" <<<"$description" ||
        fail "Kafka topic description did not contain ${TOPIC}"
    partition_count="$(
        awk '
            /PartitionCount:/ {
                for (i = 1; i <= NF; i++) {
                    if ($i == "PartitionCount:") {
                        print $(i + 1)
                        exit
                    }
                }
            }
        ' <<<"$description"
    )"
    evidence "Topic=${TOPIC}; partitions=${partition_count:-unknown}; broker pod=${broker_pod}"
    pass "Kafka topic ${TOPIC} is available"
}

test_e2e() {
    local postgres_pod="$1"
    local baseline
    local final_count
    local inserted

    test_start "End-to-end IPFIX persistence"
    baseline="$(flow_count "$postgres_pod")"
    [[ "$baseline" =~ ^[0-9]+$ ]] ||
        fail "Could not read the initial PostgreSQL flow count"
    evidence "Initial PostgreSQL row count for cluster ${CLUSTER_ID}: ${baseline}"

    send_ipfix "$E2E_MESSAGES"
    if ! wait_for_flow_increase "$postgres_pod" "$baseline"; then
        k logs -n "$NAMESPACE" "deployment/${GOFLOW_DEPLOYMENT}" \
            --since=10m >&2 || true
        k logs -n "$NAMESPACE" "deployment/${CONSUMER_DEPLOYMENT}" \
            --since=10m >&2 || true
        fail "No new ${CLUSTER_ID} flow reached PostgreSQL"
    fi
    final_count="$(flow_count "$postgres_pod")"
    inserted=$((final_count - baseline))
    evidence "Generated IPFIX records=${E2E_MESSAGES}; PostgreSQL rows before=${baseline}, after=${final_count}, increase=${inserted}"
    pass "Synthetic IPFIX traversed GoFlow2, Kafka, consumer, and PostgreSQL"
}

test_dlq() {
    local broker_pod="$1"
    local postgres_pod="$2"
    local test_id
    local malformed_payload
    local baseline_total
    local parsed_source
    local source_partition
    local source_offset
    local failure_stage
    local error_type
    local retry_count
    local failed_at
    local persisted_count
    local partition
    local offset
    declare -A baseline_offsets=()

    test_start "Invalid-message dead-letter queue"
    k exec -n "$NAMESPACE" "$broker_pod" -c kafka-broker -- \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka:9092 \
        --describe --topic "$DLQ_TOPIC" >/dev/null 2>&1 ||
        fail "DLQ topic ${DLQ_TOPIC} is not available"

    while read -r partition offset; do
        baseline_offsets["$partition"]="$offset"
        evidence "Initial ${DLQ_TOPIC}[${partition}] end offset=${offset}"
    done < <(topic_partition_offsets "$broker_pod" "$DLQ_TOPIC")
    ((${#baseline_offsets[@]} > 0)) ||
        fail "Could not record current ${DLQ_TOPIC} offsets"

    baseline_total="$(topic_total_offset "$broker_pod" "$DLQ_TOPIC")"
    test_id="dlq-${CLUSTER_ID}-$(date +%s)-${RANDOM}"
    malformed_payload="{\"type\":\"IPFIX\",\"integration_test\":\"${test_id}\""

    log "Recorded ${DLQ_TOPIC} total end offset: ${baseline_total}"
    publish_malformed_message "$broker_pod" "$malformed_payload"

    wait_for_topic_offset_increase \
        "$broker_pod" "$DLQ_TOPIC" "$baseline_total" ||
        fail "No new record appeared in ${DLQ_TOPIC}"

    parsed_source="$(
        find_and_validate_dlq_record \
            "$broker_pod" "$malformed_payload" baseline_offsets
    )" || fail "No matching valid DLQ envelope was found"
    IFS=$'\t' read -r \
        source_partition \
        source_offset \
        failure_stage \
        error_type \
        retry_count \
        failed_at <<<"$parsed_source"
    evidence "DLQ envelope validated: cluster=${CLUSTER_ID}, source=${TOPIC}[${source_partition}]@${source_offset}"
    evidence "Failure metadata: stage=${failure_stage}, type=${error_type}, retry_count=${retry_count}, failed_at=${failed_at}"
    evidence "Original malformed payload matched test payload: ${malformed_payload}"

    wait_for_source_commit \
        "$broker_pod" "$source_partition" "$source_offset" ||
        fail "Consumer did not commit rejected source record ${TOPIC}[${source_partition}]@${source_offset}"

    persisted_count="$(
        source_flow_count "$postgres_pod" "$source_partition" "$source_offset"
    )"
    [[ "$persisted_count" == "0" ]] ||
        fail "Malformed source record was unexpectedly persisted to PostgreSQL"
    evidence "Rejected source record committed by consumer; matching PostgreSQL rows=${persisted_count}"

    pass "Malformed JSON was rejected, committed, and preserved with error metadata in ${DLQ_TOPIC}"
}

test_keda_scaling() {
    local broker_pod="$1"
    local postgres_pod="$2"
    local baseline
    local scaled_desired
    local scaled_ready
    local final_count
    local final_lag

    test_start "KEDA consumer autoscaling"
    k get crd scaledobjects.keda.sh >/dev/null 2>&1 ||
        fail "KEDA ScaledObject CRD is not installed"
    k get scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" >/dev/null 2>&1 ||
        fail "ScaledObject ${SCALED_OBJECT} is missing"

    ORIGINAL_REPLICAS="$(k get deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
        -o jsonpath='{.spec.replicas}')"
    ORIGINAL_PAUSED="$(k get scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" \
        -o jsonpath='{.metadata.annotations.autoscaling\.keda\.sh/paused}' \
        2>/dev/null || true)"
    SCALING_MUTATED=1
    baseline="$(flow_count "$postgres_pod")"
    evidence "Original consumer replicas=${ORIGINAL_REPLICAS}; PostgreSQL baseline=${baseline}"

    log "Pausing KEDA and stopping the consumer to build deterministic Kafka lag"
    k annotate scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" \
        autoscaling.keda.sh/paused=true --overwrite >/dev/null
    sleep "$POLL_SECONDS"
    k scale deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
        --replicas=0 >/dev/null

    send_ipfix "$LOAD_MESSAGES"
    wait_for_lag_at_least "$broker_pod" "$MIN_SCALE_LAG" ||
        fail "Kafka lag did not reach ${MIN_SCALE_LAG}; increase LOAD_MESSAGES"

    log "Re-enabling KEDA autoscaling"
    k annotate scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" \
        autoscaling.keda.sh/paused- >/dev/null

    if ! wait_for_replicas "$EXPECTED_SCALE_REPLICAS"; then
        k describe scaledobject "$SCALED_OBJECT" -n "$NAMESPACE" >&2 || true
        k get hpa -n "$NAMESPACE" >&2 || true
        fail "Consumer did not scale to ${EXPECTED_SCALE_REPLICAS} ready replicas"
    fi
    scaled_desired="$(k get deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
        -o jsonpath='{.spec.replicas}')"
    scaled_ready="$(k get deployment "$CONSUMER_DEPLOYMENT" -n "$NAMESPACE" \
        -o jsonpath='{.status.readyReplicas}')"
    evidence "KEDA scale result: desired replicas=${scaled_desired:-0}, ready replicas=${scaled_ready:-0}, expected minimum=${EXPECTED_SCALE_REPLICAS}"
    pass "KEDA scaled the consumer to at least ${EXPECTED_SCALE_REPLICAS} replicas"

    wait_for_lag_to_drain "$broker_pod" ||
        fail "Consumer did not drain Kafka lag within ${TEST_TIMEOUT}s"
    wait_for_flow_increase "$postgres_pod" "$baseline" ||
        fail "Scaling load was not persisted to PostgreSQL"
    final_lag="$(consumer_lag "$broker_pod")"
    final_count="$(flow_count "$postgres_pod")"
    evidence "Drain result: Kafka lag=${final_lag}; PostgreSQL rows before=${baseline}, after=${final_count}, increase=$((final_count - baseline))"
    pass "Scaled consumers drained Kafka lag and persisted flow records"
}

main() {
    local broker_pod
    local postgres_pod

    printf '\nNokia IPFIX integration tests (cluster: %s)\n\n' "$CLUSTER_ID"
    preflight

    broker_pod="$(get_broker_pod)"
    postgres_pod="$(get_postgres_pod)"
    [[ -n "$broker_pod" ]] || fail "Kafka broker pod was not found"
    [[ -n "$postgres_pod" ]] || fail "PostgreSQL pod was not found"

    test_kafka "$broker_pod"
    if ((RUN_E2E == 1)); then
        test_e2e "$postgres_pod"
    else
        skip "End-to-end IPFIX persistence"
    fi
    if ((RUN_DLQ == 1)); then
        test_dlq "$broker_pod" "$postgres_pod"
    else
        skip "Invalid-message dead-letter queue"
    fi
    if ((RUN_SCALING == 1)); then
        test_keda_scaling "$broker_pod" "$postgres_pod"
    else
        skip "KEDA consumer autoscaling"
    fi

    printf '\n[SUMMARY] Passed validations:\n'
    printf '  - %s\n' "${PASS_RESULTS[@]}"
    printf '[SUCCESS] %d integration checks passed for %s\n' \
        "$PASS_COUNT" "$CLUSTER_ID"
}

main
