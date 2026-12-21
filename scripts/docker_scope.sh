#!/bin/sh
# Docker helpers scoped to one compose project. POSIX sh: make runs recipes with /bin/sh, which is
# bash 3.2 on macOS. Never removes volumes, never touches data/, never clears the build cache.
#
#   docker_scope.sh stop-others PROJECT   stop running containers outside PROJECT (no removal)
#   docker_scope.sh clean PROJECT         remove PROJECT's stopped containers and dangling images
#   docker_scope.sh mem PROJECT           memory use of PROJECT's running containers vs Docker's
set -eu

usage() {
    echo "usage: $0 stop-others|clean|mem PROJECT" >&2
    exit 2
}

[ $# -eq 2 ] || usage
cmd=$1
project=$2
case $project in
    "" | *[!a-z0-9_-]*) echo "invalid project name: $project" >&2; exit 2 ;;
esac
label="com.docker.compose.project=$project"

# A container belongs to the project if it has the project's compose label or is attached to one
# of the project's networks (compose names them PROJECT_<network>).
belongs() {
    [ "$1" = "$project" ] && return 0
    old_ifs=$IFS
    IFS=,
    for net in $2; do
        case $net in "${project}_"*) IFS=$old_ifs; return 0 ;; esac
    done
    IFS=$old_ifs
    return 1
}

stop_others() {
    stopped=0
    list=$(docker ps --format '{{.ID}}|{{.Names}}|{{.Label "com.docker.compose.project"}}|{{.Networks}}')
    while IFS='|' read -r id name owner nets; do
        [ -n "$id" ] || continue
        belongs "$owner" "$nets" && continue
        docker stop -t 20 "$id" >/dev/null
        echo "stopped $name (${owner:-no compose project})"
        stopped=$((stopped + 1))
    done <<EOF
$list
EOF
    echo "stopped $stopped container(s) outside $project; their containers, volumes and data are kept"
}

clean() {
    echo "== before"
    docker system df
    echo "== removing $project's stopped containers"
    docker container prune -f --filter "label=$label" | tail -n 3
    echo "== removing $project's dangling images"
    docker image prune -f --filter "label=$label" | tail -n 3
    echo "== after"
    docker system df
}

mem() {
    ids=$(docker ps -q --filter "label=$label")
    if [ -z "$ids" ]; then
        echo "no running $project containers"
        return 0
    fi
    # shellcheck disable=SC2086 # one id per word is intended
    docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}' $ids | awk -F'|' -v total="$(docker info --format '{{.MemTotal}}')" '
        function mib(s,  n, u) {
            n = s; sub(/[A-Za-z]+$/, "", n); u = s; sub(/^[0-9.]+/, "", u)
            if (u == "B") return n / 1048576
            if (u == "KiB" || u == "kB") return n / 1024
            if (u == "MiB" || u == "MB") return n + 0
            if (u == "GiB" || u == "GB") return n * 1024
            return 0
        }
        {
            split($2, parts, " / "); used = mib(parts[1]); sum += used
            printf "%-40s %8.0f MiB  (limit %s)\n", $1, used, parts[2]
        }
        END {
            printf "%-40s %8.0f MiB of %.0f MiB Docker memory\n", "total", sum, total / 1048576
        }'
    # Memory kills fail fast and show here instead of hiding behind a restart.
    # shellcheck disable=SC2086 # one id per word is intended
    docker inspect --format '{{.Name}}|{{.State.OOMKilled}}|{{.RestartCount}}' $ids |
        awk -F'|' '$2 == "true" || $3 > 0 { sub(/^\//, "", $1); printf "WARNING %s: oom_killed=%s restarts=%s\n", $1, $2, $3; n++ }
                   END { if (n == 0) print "no OOM kills or restarts" }'
}

case $cmd in
    stop-others) stop_others ;;
    clean) clean ;;
    mem) mem ;;
    *) usage ;;
esac
