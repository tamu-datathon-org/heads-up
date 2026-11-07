#!/bin/sh
# block-metadata.sh - stop containers and k3s pods from reaching the GCP
# metadata server (169.254.169.254), which hands out the VM's credentials.
#
# The same address is also the VM's DNS server, so Docker containers may still
# use its port 53; otherwise builds can't look up pypi.org. DNS gives out no
# credentials.
#
# Safe to run any number of times: it removes its own rules, then adds them
# back in order. Run at boot by block-metadata.service (see SETUP.md §3).
set -eu
M=169.254.169.254

# Delete every copy of a rule, then insert it at the top of its chain.
put() {
    while iptables -D "$@" 2>/dev/null; do :; done
    iptables -I "$@"
}

# Docker containers, including build steps. -I puts a rule first, so the
# DROP goes in before the DNS exceptions that must sit above it.
put DOCKER-USER -d "$M" -j DROP
put DOCKER-USER -d "$M" -p udp --dport 53 -j ACCEPT
put DOCKER-USER -d "$M" -p tcp --dport 53 -j ACCEPT

# k3s pods (10.42.0.0/16 is k3s's default pod network). Match pods need no
# DNS, and their NetworkPolicy blocks it anyway.
put FORWARD -s 10.42.0.0/16 -d "$M" -j DROP

echo "metadata server blocked for containers and pods"
