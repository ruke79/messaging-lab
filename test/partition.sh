#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# Splits the cluster in two without stopping anything, which is the failure a stopped
# node cannot imitate.
#
# When a node stops, the others agree it is gone. In a partition every node is running,
# every node believes it is fine, and each side can only see itself -- so both sides may
# decide they are the cluster. That is what cluster_partition_handling is for, and it is
# the one setting in this project that was configured and never exercised.
#
#   ./test/partition.sh split          # node 1 on one side, nodes 2 and 3 on the other
#   ./test/partition.sh status
#   ./test/partition.sh heal
#
# Only the clustering port is blocked, not AMQP. Clients can still reach every node,
# which is what makes this a partition rather than an outage: the brokers lose each
# other while the applications notice nothing at first. Blocking is done with iptables
# inside each container's network namespace, so it needs to run on the Docker host.

set -eu

MINORITY=${MINORITY:-rabbitmq}
MAJORITY=${MAJORITY:-"rabbitmq2 rabbitmq3"}
# 25672 is the inter-node listener and 4369 is epmd, which nodes use to find each
# other's port in the first place. Blocking only one of them leaves a way through.
PORTS=${PORTS:-25672,4369}

ip_of() { docker inspect "$1" --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'; }
pid_of() { docker inspect "$1" --format '{{.State.Pid}}'; }

# iptables inside the container's network namespace. The image has no iptables of its
# own and no NET_ADMIN, so the rules are applied from the host into its namespace.
in_netns() {
    container=$1
    shift
    nsenter -t "$(pid_of "$container")" -n "$@"
}

# INPUT matches on the peer as source and OUTPUT on the peer as destination. Using -s
# for both looks symmetric and silently leaves outbound traffic flowing.
rule_for() {
    case $1 in
        INPUT) printf 'INPUT -s %s' "$2" ;;
        OUTPUT) printf 'OUTPUT -d %s' "$2" ;;
    esac
}

block() {
    from=$1
    to=$2
    for chain in INPUT OUTPUT; do
        # shellcheck disable=SC2046
        in_netns "$from" iptables -C $(rule_for "$chain" "$(ip_of "$to")") -p tcp -m multiport --ports "$PORTS" -j DROP 2>/dev/null \
            || in_netns "$from" iptables -I $(rule_for "$chain" "$(ip_of "$to")") -p tcp -m multiport --ports "$PORTS" -j DROP
    done
}

unblock() {
    from=$1
    to=$2
    for chain in INPUT OUTPUT; do
        # shellcheck disable=SC2046
        while in_netns "$from" iptables -C $(rule_for "$chain" "$(ip_of "$to")") -p tcp -m multiport --ports "$PORTS" -j DROP 2>/dev/null; do
            in_netns "$from" iptables -D $(rule_for "$chain" "$(ip_of "$to")") -p tcp -m multiport --ports "$PORTS" -j DROP
        done
    done
}

case ${1:-status} in
    split)
        echo "cutting $MINORITY off from $MAJORITY on ports $PORTS"
        for other in $MAJORITY; do
            block "$MINORITY" "$other"
            block "$other" "$MINORITY"
        done
        echo "both sides are still running and still accept AMQP connections"
        ;;

    heal)
        echo "restoring the link"
        for other in $MAJORITY; do
            unblock "$MINORITY" "$other"
            unblock "$other" "$MINORITY"
        done
        echo "autoheal now has to choose a winner; the losing side restarts"
        ;;

    status)
        for node in $MINORITY $MAJORITY; do
            echo "--- $node ---"
            # A node in a partition reports the others as unreachable and lists the
            # partition explicitly; a healthy one prints neither.
            docker exec "$node" rabbitmqctl -q cluster_status 2>/dev/null \
                | awk 'BEGIN{s=""}
                       /^Running Nodes/{s="up"; next}
                       /^Network Partitions/{s="split"; next}
                       /^[A-Z]/{s=""; next}
                       /^[[:space:]]*$/{next}
                       s!="" {print "  " s ": " $0}' || echo "  unreachable"
        done
        ;;

    *)
        echo "usage: partition.sh [split|heal|status]" >&2
        exit 2
        ;;
esac
