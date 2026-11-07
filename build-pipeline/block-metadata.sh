#!/bin/sh
# block-metadata.sh - stop containers and k3s pods from reaching the GCP
# metadata server (169.254.169.254), which hands out the VM's credentials.
#
# The same address is also the VM's DNS server, so port 53 stays open;
# otherwise builds can't look up pypi.org. DNS gives out no credentials.
#
# The rules go in the raw table's PREROUTING chain. Every packet that arrives
# from a container or pod passes through it first, and Docker and k3s don't
# manage that chain. (k3s's kube-router keeps its own rule at the top of
# FORWARD and accepts pod traffic there, so a DROP in FORWARD never sees it.)
# The VM's own requests go through OUTPUT instead, so gcloud and docker push
# keep working.
#
# Safe to run any number of times: it removes its own rules, then adds them
# back in order. Run at boot by block-metadata.service (see SETUP.md §3).
set -eu
M=169.254.169.254

# Delete every copy of a rule, then insert it at the top of its chain.
put() {
    table=$1; chain=$2; shift 2
    while iptables -t "$table" -D "$chain" "$@" 2>/dev/null; do :; done
    iptables -t "$table" -I "$chain" "$@"
}

# -I puts a rule first, so the DROP goes in before the exceptions above it.
put raw PREROUTING -d "$M" -j DROP
put raw PREROUTING -d "$M" -p udp --dport 53 -j ACCEPT
put raw PREROUTING -d "$M" -p tcp --dport 53 -j ACCEPT

# Remove rules from the older setup (DOCKER-USER and FORWARD), if present.
while iptables -D DOCKER-USER -d "$M" -j DROP 2>/dev/null; do :; done
while iptables -D DOCKER-USER -d "$M" -p udp --dport 53 -j ACCEPT 2>/dev/null; do :; done
while iptables -D DOCKER-USER -d "$M" -p tcp --dport 53 -j ACCEPT 2>/dev/null; do :; done
while iptables -D FORWARD -s 10.42.0.0/16 -d "$M" -j DROP 2>/dev/null; do :; done

echo "metadata server blocked for containers and pods"
