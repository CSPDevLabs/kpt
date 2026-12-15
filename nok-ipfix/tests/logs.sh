#!/usr/bin/env bash

# ==============================================================================
# IPFIX Log Management
#
# Displays logs for all IPFIX pipeline components.
#
# Usage:
#   ./logs.sh all
#   ./logs.sh consumer
#   ./logs.sh goflow2
#   ./logs.sh kafka
#   ./logs.sh kafka-controller
#   ./logs.sh postgres
#   ./logs.sh postgres-exporter
#   ./logs.sh keda
#   ./logs.sh topic [topic-name] [kafka-consumer-options]
#   ./logs.sh dlq [kafka-consumer-options]
#
# Options:
#   --tail <number>   Number of recent log lines (default: 500)
#   --follow          Stream logs continuously
#   --previous       Show logs from previous container instance
#   --help            Display usage information
#
# Kafka topic examples:
#   ./logs.sh topic
#   ./logs.sh topic ipfix-bng-1 --from-beginning
#   ./logs.sh topic ipfix-bng-1 --max-messages 100
# ==============================================================================

set -uo pipefail

# ------------------------------------------------------------------------------
# Configuration
# ------------------------------------------------------------------------------

NAMESPACE="${IPFIX_NAMESPACE:-nok-ipfix}"
KUBECTL="${KUBECTL:-kubectl}"

CONSUMER_DEPLOYMENT="${IPFIX_CONSUMER_DEPLOYMENT:-ipfix-consumer}"
KAFKA_CONTROLLER_STATEFULSET="${IPFIX_KAFKA_CONTROLLER_STATEFULSET:-kafka-controller}"
KAFKA_BROKER_STATEFULSET="${IPFIX_KAFKA_BROKER_STATEFULSET:-kafka-broker}"
KAFKA_BROKER="${IPFIX_KAFKA_BROKER:-kafka.nok-ipfix.svc.cluster.local:9092}"
POSTGRES_STATEFULSET="${IPFIX_POSTGRES_STATEFULSET:-ipfix-postgres}"
POSTGRES_EXPORTER_DEPLOYMENT="${IPFIX_POSTGRES_EXPORTER_DEPLOYMENT:-postgres-exporter}"
DLQ_TOPIC="${IPFIX_KAFKA_DLQ_TOPIC:-ipfix-dlq}"
KEDA_NAMESPACE="${IPFIX_KEDA_NAMESPACE:-keda}"
KEDA_OPERATOR_DEPLOYMENT="${IPFIX_KEDA_OPERATOR_DEPLOYMENT:-keda-operator}"

# Every generated GoFlow2 Deployment has this label.
# Selecting the label key without a value discovers all cluster instances.
GOFLOW_LABEL_SELECTOR="${IPFIX_GOFLOW_LABEL_SELECTOR:-ipfix.cluster}"

DEFAULT_TAIL=500

TAIL="$DEFAULT_TAIL"
FOLLOW=false
PREVIOUS=false
COMPONENT=""

# ------------------------------------------------------------------------------
# Usage
# ------------------------------------------------------------------------------

usage() {
    cat <<EOF

============================================================
 IPFIX: Log Management
============================================================

Usage:
  $0 <component> [options]

Components:
  all         All IPFIX components
  consumer    Kafka-to-PostgreSQL consumer
  goflow2     All GoFlow2 collectors
  kafka       Kafka broker
  kafka-controller
              Kafka KRaft controllers
  postgres    PostgreSQL database
  postgres-exporter
              PostgreSQL metrics exporter
  keda        KEDA operator
  topic       Consume records from a Kafka topic
  dlq         Consume records from ipfix-dlq

Options:
  --tail N    Number of recent log lines (default: 500)
  --follow    Follow logs continuously
  --previous  Show previous container logs
  --help      Display this help message

Examples:
  $0 all
  $0 all --tail 1000
  $0 consumer --follow
  $0 goflow2 --tail 500
  $0 goflow2 --follow
  $0 consumer --previous
  $0 kafka --follow
  $0 kafka-controller --tail 200
  $0 topic ipfix-bng-1 --from-beginning --max-messages 10
  $0 dlq --from-beginning --max-messages 10
  $0 keda --follow

Environment:
  IPFIX_NAMESPACE               Kubernetes namespace (default: nok-ipfix)
  KUBECTL                       kubectl executable (default: kubectl)
  IPFIX_CONSUMER_DEPLOYMENT     Consumer Deployment name
  IPFIX_KAFKA_CONTROLLER_STATEFULSET Kafka controller StatefulSet name
  IPFIX_KAFKA_BROKER_STATEFULSET Kafka broker StatefulSet name
  IPFIX_POSTGRES_STATEFULSET    PostgreSQL StatefulSet name
  IPFIX_POSTGRES_EXPORTER_DEPLOYMENT PostgreSQL exporter Deployment name
  IPFIX_GOFLOW_LABEL_SELECTOR   GoFlow2 Deployment label selector
  IPFIX_KEDA_NAMESPACE          KEDA namespace (default: keda)
  IPFIX_KEDA_OPERATOR_DEPLOYMENT KEDA operator Deployment name

============================================================

EOF
}

# ------------------------------------------------------------------------------
# Argument Parsing
# ------------------------------------------------------------------------------

if [[ $# -eq 0 || "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    [[ $# -eq 0 ]] && exit 1
    exit 0
fi

COMPONENT="$1"
shift

TOPIC_ARGS=()

if [[ "$COMPONENT" == "topic" ]]; then
    TOPIC_NAME=""

    if [[ $# -gt 0 && "$1" != --* ]]; then
        TOPIC_NAME="$1"
        shift
    fi

    # All remaining arguments are passed directly
    # to kafka-console-consumer.sh.
    TOPIC_ARGS=("$TOPIC_NAME" "$@")
    set --
elif [[ "$COMPONENT" == "dlq" ]]; then
    TOPIC_ARGS=("$DLQ_TOPIC" "$@")
    set --
fi

while [[ $# -gt 0 ]]; do
    case "$1" in
        --tail)
            if [[ $# -lt 2 || ! "$2" =~ ^[1-9][0-9]*$ ]]; then
                echo "[ERROR] --tail requires a positive integer."
                exit 1
            fi
            TAIL="$2"
            shift 2
            ;;

        --follow)
            FOLLOW=true
            shift
            ;;

        --previous)
            PREVIOUS=true
            shift
            ;;

        --help|-h)
            usage
            exit 0
            ;;

        *)
            echo "[ERROR] Unknown option: $1"
            usage
            exit 1
            ;;
    esac
done

# ------------------------------------------------------------------------------
# Validation
# ------------------------------------------------------------------------------

case "$COMPONENT" in
    all|consumer|goflow2|kafka|kafka-controller|postgres|postgres-exporter|keda|topic|dlq)
        ;;
    *)
        echo "[ERROR] Invalid component: $COMPONENT"
        usage
        exit 1
        ;;
esac

if [[ "$FOLLOW" == true && "$PREVIOUS" == true ]]; then
    echo "[ERROR] --follow and --previous cannot be used together."
    exit 1
fi

if ! command -v "$KUBECTL" >/dev/null 2>&1; then
    echo "[ERROR] kubectl command not found: $KUBECTL"
    exit 1
fi

if ! "$KUBECTL" get namespace "$NAMESPACE" >/dev/null 2>&1; then
    echo "[ERROR] Kubernetes namespace not found: $NAMESPACE"
    exit 1
fi

if [[ "$COMPONENT" == "keda" ]] &&
    ! "$KUBECTL" get namespace "$KEDA_NAMESPACE" >/dev/null 2>&1; then
    echo "[ERROR] Kubernetes namespace not found: $KEDA_NAMESPACE"
    exit 1
fi

# ------------------------------------------------------------------------------
# GoFlow2 Deployment Discovery
# ------------------------------------------------------------------------------

get_goflow2_deployments() {
    "$KUBECTL" get deployments \
        -n "$NAMESPACE" \
        -l "$GOFLOW_LABEL_SELECTOR" \
        -o name 2>/dev/null
}

# ------------------------------------------------------------------------------
# Log Display
# ------------------------------------------------------------------------------

show_logs() {
    local resource="$1"
    local description="$2"
    local log_namespace="${3:-$NAMESPACE}"

    echo ""
    echo "============================================================"
    echo " $description"
    echo " Resource: $resource"
    echo " Namespace: $log_namespace"
    echo " Tail: $TAIL"
    echo "============================================================"

    local args=(
        logs
        "$resource"
        -n "$log_namespace"
        "--tail=$TAIL"
        --all-containers=true
        --prefix=true
    )

    if [[ "$PREVIOUS" == true ]]; then
        args+=(--previous)
    fi

    if [[ "$FOLLOW" == true ]]; then
        args+=(--follow)
    fi

    "$KUBECTL" "${args[@]}"
}

# ------------------------------------------------------------------------------
# Component Handlers
# ------------------------------------------------------------------------------

show_consumer() {
    show_logs \
        "deployment/$CONSUMER_DEPLOYMENT" \
        "IPFIX CONSUMER"
}

show_goflow2() {
    local deployments
    local count=0
    local failed=0

    deployments="$(get_goflow2_deployments)" || {
        echo "[ERROR] Failed to discover GoFlow2 deployments."
        return 1
    }

    if [[ -z "$deployments" ]]; then
        echo "[WARN] No GoFlow2 deployments found using label:"
        echo "       $GOFLOW_LABEL_SELECTOR"
        return 1
    fi

    # Follow all GoFlow2 instances concurrently.
    if [[ "$FOLLOW" == true ]]; then
        local resources=()

        while IFS= read -r deployment; do
            [[ -z "$deployment" ]] && continue
            resources+=("$deployment")
        done <<< "$deployments"

        follow_resources "${resources[@]}"
        return $?
    fi

    # Display logs from each GoFlow2 instance sequentially.
    while IFS= read -r deployment; do
        [[ -z "$deployment" ]] && continue

        show_logs "$deployment" "GOFLOW2 COLLECTOR: $deployment"
        local rc=$?

        if [[ $rc -ne 0 ]]; then
            echo "[WARN] Failed to retrieve logs: $deployment"
            failed=1
        fi

        count=$((count + 1))

    done <<< "$deployments"

    echo ""
    echo "[INFO] GoFlow2 deployments discovered: $count"

    return "$failed"
}

show_kafka() {
    show_logs \
        "statefulset/$KAFKA_BROKER_STATEFULSET" \
        "KAFKA BROKER"
}

show_kafka_controller() {
    show_logs \
        "statefulset/$KAFKA_CONTROLLER_STATEFULSET" \
        "KAFKA KRAFT CONTROLLERS"
}

show_kafka_topic() {
    local topic="${1:-}"
    shift || true

    if [[ -z "$topic" ]]; then
        echo ""
        read -r -p "Enter Kafka topic name: " topic
    fi

    if [[ -z "$topic" ]]; then
        echo "[ERROR] Kafka topic name cannot be empty."
        return 1
    fi

    echo ""
    echo "============================================================"
    echo " KAFKA TOPIC: $topic"
    echo " Namespace: $NAMESPACE"
    echo " Broker: $KAFKA_BROKER"
    echo "============================================================"

    "$KUBECTL" exec -i \
        -n "$NAMESPACE" \
        "statefulset/$KAFKA_BROKER_STATEFULSET" \
        -c kafka-broker \
        -- /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$KAFKA_BROKER" \
        --topic "$topic" \
        "$@"
}


show_postgres() {
    show_logs \
        "statefulset/$POSTGRES_STATEFULSET" \
        "POSTGRESQL DATABASE"
}

show_postgres_exporter() {
    show_logs \
        "deployment/$POSTGRES_EXPORTER_DEPLOYMENT" \
        "POSTGRESQL EXPORTER"
}

show_keda() {
    show_logs \
        "deployment/$KEDA_OPERATOR_DEPLOYMENT" \
        "KEDA OPERATOR" \
        "$KEDA_NAMESPACE"
}

# ------------------------------------------------------------------------------
# Follow Multiple Resources Concurrently
# ------------------------------------------------------------------------------

follow_resources() {
    local resources=("$@")
    local pids=()
    local resource
    local pid

    if [[ ${#resources[@]} -eq 0 ]]; then
        echo "[WARN] No resources available for log streaming."
        return 1
    fi

    cleanup() {
        echo ""
        echo "[INFO] Stopping log streams..."

        for pid in "${pids[@]}"; do
            kill "$pid" 2>/dev/null || true
        done

        for pid in "${pids[@]}"; do
            wait "$pid" 2>/dev/null || true
        done
    }

    trap cleanup INT TERM

    echo ""
    echo "============================================================"
    echo " IPFIX: Following component logs"
    echo " Namespace: $NAMESPACE"
    echo " Tail: $TAIL"
    echo " Resources: ${#resources[@]}"
    echo "============================================================"

    for resource in "${resources[@]}"; do
        (
            echo ""
            echo "========== $resource =========="

            "$KUBECTL" logs "$resource" \
                -n "$NAMESPACE" \
                "--tail=$TAIL" \
                --all-containers=true \
                --prefix=true \
                --follow
        ) &

        pids+=("$!")
    done

    echo ""
    echo "[INFO] Streaming logs. Press Ctrl+C to stop."

    # Wait for all streams. A stream may exit if its resource fails.
    local failed=0

    for pid in "${pids[@]}"; do
        wait "$pid" || failed=1
    done

    trap - INT TERM

    return "$failed"
}

# ------------------------------------------------------------------------------
# Follow All Components Concurrently
# ------------------------------------------------------------------------------

follow_all() {
    local resources=(
        "deployment/$CONSUMER_DEPLOYMENT"
        "statefulset/$KAFKA_CONTROLLER_STATEFULSET"
        "statefulset/$KAFKA_BROKER_STATEFULSET"
        "statefulset/$POSTGRES_STATEFULSET"
        "deployment/$POSTGRES_EXPORTER_DEPLOYMENT"
    )

    local goflow_deployments

    goflow_deployments="$(get_goflow2_deployments)" || {
        echo "[ERROR] Failed to discover GoFlow2 deployments."
        return 1
    }

    while IFS= read -r deployment; do
        [[ -z "$deployment" ]] && continue
        resources+=("$deployment")
    done <<< "$goflow_deployments"

    follow_resources "${resources[@]}"
}

# ------------------------------------------------------------------------------
# Main
# ------------------------------------------------------------------------------

echo ""
echo "============================================================"
echo " IPFIX: Log Management"
echo " Component: $COMPONENT"
echo " Namespace: $NAMESPACE"
echo "============================================================"

RESULT=0

if [[ "$COMPONENT" == "all" && "$FOLLOW" == true ]]; then
    follow_all
    exit $?
fi

case "$COMPONENT" in

    all)
        show_consumer || RESULT=1
        show_goflow2 || RESULT=1
        show_kafka_controller || RESULT=1
        show_kafka || RESULT=1
        show_postgres || RESULT=1
        show_postgres_exporter || RESULT=1
        ;;

    consumer)
        show_consumer || RESULT=1
        ;;

    goflow2)
        show_goflow2 || RESULT=1
        ;;

    kafka)
        show_kafka || RESULT=1
        ;;

    kafka-controller)
        show_kafka_controller || RESULT=1
        ;;

    postgres)
        show_postgres || RESULT=1
        ;;

    postgres-exporter)
        show_postgres_exporter || RESULT=1
        ;;

    keda)
        show_keda || RESULT=1
        ;;
    
    topic|dlq)
        show_kafka_topic "${TOPIC_ARGS[@]}" || RESULT=1
        ;;

esac

echo ""
echo "============================================================"
echo " IPFIX: Log retrieval completed"
echo "============================================================"

exit "$RESULT"
