#!/bin/sh
# SPDX-License-Identifier: Apache-2.0

# One Grafana for every project on this machine.
#
# The alternative -- a Grafana service in each project's compose file -- means a
# separate instance per project, each with its own dashboards, its own port and its own
# login, and nothing to compare across them. This keeps one instance and lets each
# project contribute only its own parameters: a datasource file, optionally some
# dashboards, and the name of the Docker network its services are on.
#
#   ./grafana-shared.sh status                what is installed and running
#   ./grafana-shared.sh up [--port <n>]       create or start the shared Grafana
#   ./grafana-shared.sh down                  stop it, keeping its data
#   ./grafana-shared.sh add <name> [options]  register a project
#   ./grafana-shared.sh remove <name>         unregister it
#   ./grafana-shared.sh list                  registered projects
#   ./grafana-shared.sh reload                re-read provisioning without a restart
#   ./grafana-shared.sh attach                reconnect to every project network
#   ./grafana-shared.sh logs                  follow the Grafana log
#
# Options for `add`:
#   --from <dir>          directory holding datasources.yaml and dashboards/ .
#                         Defaults to <project>/grafana when --project-dir is given.
#   --from-provisioning <dir>
#                         adopt a project's existing Grafana provisioning tree, so a
#                         project that runs its own Grafana can stop doing so
#   --project-dir <dir>   the project itself; the network is guessed from its name
#   --network <name>      Docker network to attach to; repeatable
#   --datasource <spec>   inline datasource as name=type=url; repeatable
#
# Everything is idempotent: running `add` again replaces that project's parameters and
# touches no other project's.

set -eu

HERE=$(cd "$(dirname "$0")" && pwd)
PROVISIONING=$HERE/provisioning
PROJECTS=$HERE/projects

CONTAINER=${GRAFANA_SHARED_CONTAINER:-grafana-shared}
IMAGE=${GRAFANA_SHARED_IMAGE:-grafana/grafana:13.1.0}
NETWORK=${GRAFANA_SHARED_NETWORK:-grafana-shared}
VOLUME=${GRAFANA_SHARED_VOLUME:-grafana-shared-data}
PORT=${GRAFANA_SHARED_PORT:-3000}
ADMIN_USER=${GRAFANA_SHARED_ADMIN_USER:-admin}
ADMIN_PASSWORD=${GRAFANA_SHARED_ADMIN_PASSWORD:-admin}

usage() {
    sed -n '6,37p' "$0" | sed 's/^# \{0,1\}//'
}

die() {
    echo "$*" >&2
    exit 1
}

# ---------------------------------------------------------------- detection

native_grafana() {
    # A packaged install owns port 3000 and its own provisioning directory, so
    # starting a container as well would give two Grafanas and one of them would fail
    # to bind. Report it rather than fighting it.
    if command -v grafana-server >/dev/null 2>&1 || command -v grafana >/dev/null 2>&1; then
        return 0
    fi
    [ -d /etc/grafana ] && return 0
    return 1
}

container_exists() {
    docker container inspect "$CONTAINER" >/dev/null 2>&1
}

container_running() {
    [ "$(docker container inspect "$CONTAINER" --format '{{.State.Running}}' 2>/dev/null)" = "true" ]
}

require_running() {
    container_running || die "$CONTAINER is not running; start it with: $0 up"
}

# Which container, if any, publishes the port we want. Asked of Docker rather than of
# the kernel because this is the answer that is actionable: it names the thing to stop
# or the project to give another port to.
port_holder_container() {
    docker ps --format '{{.Names}}\t{{.Ports}}' 2>/dev/null |
        grep -E ":$1->" |
        grep -v "^$CONTAINER	" |
        cut -f1 |
        head -1
}

# Whether anything at all is listening, which also covers a packaged Grafana, an ssh
# tunnel or a process outside Docker. Each probe is optional; a machine with none of
# them falls through and lets `docker run` produce the bind error itself.
port_in_use() {
    if command -v ss >/dev/null 2>&1; then
        ss -ltn 2>/dev/null | grep -qE "[:.]$1[[:space:]]" && return 0
    elif command -v netstat >/dev/null 2>&1; then
        netstat -ltn 2>/dev/null | grep -qE "[:.]$1[[:space:]]" && return 0
    elif command -v python3 >/dev/null 2>&1; then
        python3 - "$1" <<'PY' && return 0
import socket, sys
probe = socket.socket()
probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
    probe.bind(("0.0.0.0", int(sys.argv[1])))
except OSError:
    sys.exit(0)   # in use
sys.exit(1)       # free
PY
    fi
    return 1
}

# The next free port at or above the one asked for, so a collision has an answer rather
# than only a complaint.
next_free_port() {
    candidate=$1
    limit=$((candidate + 20))
    while [ "$candidate" -lt "$limit" ]; do
        if [ -z "$(port_holder_container "$candidate")" ] && ! port_in_use "$candidate"; then
            echo "$candidate"
            return 0
        fi
        candidate=$((candidate + 1))
    done
    return 1
}

check_port() {
    holder=$(port_holder_container "$PORT")
    if [ -n "$holder" ]; then
        echo "port $PORT is already published by container '$holder'." >&2
        return 1
    fi
    if port_in_use "$PORT"; then
        echo "port $PORT is already in use on this host (not by a container)." >&2
        return 1
    fi
    return 0
}

api() {
    method=$1
    path=$2
    shift 2
    docker exec "$CONTAINER" curl -sS -u "$ADMIN_USER:$ADMIN_PASSWORD" \
        -X "$method" -H 'Content-Type: application/json' \
        "http://localhost:3000$path" "$@"
}

# ---------------------------------------------------------------- lifecycle

up() {
    port_pinned=0
    while [ $# -gt 0 ]; do
        case $1 in
            --port) PORT=$2; port_pinned=1; shift 2 ;;
            *) die "unknown option: $1" ;;
        esac
    done
    [ -n "${GRAFANA_SHARED_PORT:-}" ] && port_pinned=1

    if native_grafana; then
        echo "a packaged Grafana is present on this host:"
        command -v grafana-server grafana 2>/dev/null || true
        [ -d /etc/grafana ] && echo "  /etc/grafana"
        echo
        echo "Not starting a container as well -- two Grafanas would fight over port"
        echo "$PORT. Point this script at the packaged one by provisioning into"
        echo "/etc/grafana/provisioning instead, or stop it first."
        return 1
    fi

    docker network inspect "$NETWORK" >/dev/null 2>&1 \
        || docker network create "$NETWORK" >/dev/null

    if container_exists; then
        # An existing container already has its published port baked in; changing it
        # means recreating the container, which would be a surprising thing for `up` to
        # do to an instance other projects are using.
        requested=$PORT
        existing=$(docker container inspect "$CONTAINER" \
            --format '{{range $p, $b := .NetworkSettings.Ports}}{{range $b}}{{.HostPort}}{{end}}{{end}}' 2>/dev/null)
        [ -n "$existing" ] && PORT=$existing
        container_running || docker start "$CONTAINER" >/dev/null
        echo "$CONTAINER is running on http://localhost:$PORT"
        if [ "$port_pinned" = 1 ] && [ "$existing" != "$requested" ]; then
            echo "note: you asked for $requested but the container publishes $existing."
            echo "Recreate it to change that: docker rm -f $CONTAINER && $0 up --port $requested"
        fi
        attach
        return 0
    fi

    if ! check_port; then
        if [ "$port_pinned" = 1 ]; then
            die "refusing to start on a port that is taken; pick another with --port"
        fi
        free=$(next_free_port $((PORT + 1))) ||
            die "no free port found near $PORT; pick one with --port"
        echo "using port $free instead. Pin one with --port or GRAFANA_SHARED_PORT."
        PORT=$free
    fi

    docker run -d \
        --name "$CONTAINER" \
        --network "$NETWORK" \
        --restart unless-stopped \
        -p "$PORT:3000" \
        -v "$VOLUME:/var/lib/grafana" \
        -v "$PROVISIONING:/etc/grafana/provisioning:ro" \
        -e "GF_SECURITY_ADMIN_USER=$ADMIN_USER" \
        -e "GF_SECURITY_ADMIN_PASSWORD=$ADMIN_PASSWORD" \
        -e "GF_USERS_DEFAULT_THEME=light" \
        "$IMAGE" >/dev/null

    printf 'waiting for Grafana'
    waited=0
    while ! docker exec "$CONTAINER" curl -sf http://localhost:3000/api/health >/dev/null 2>&1; do
        [ "$waited" -gt 90 ] && { echo; die "Grafana did not become healthy; see: $0 logs"; }
        printf '.'
        sleep 3
        waited=$((waited + 3))
    done
    echo

    echo "$CONTAINER is running on http://localhost:$PORT ($ADMIN_USER / $ADMIN_PASSWORD)"
    attach
}

down() {
    container_exists || die "$CONTAINER does not exist"
    docker stop "$CONTAINER" >/dev/null
    echo "stopped $CONTAINER; its dashboards and settings are kept in volume $VOLUME"
}

status() {
    echo "--- host ---"
    if native_grafana; then
        echo "packaged Grafana: present"
    else
        echo "packaged Grafana: not installed"
    fi

    echo "--- container ---"
    if container_exists; then
        docker ps -a --filter "name=^/$CONTAINER$" \
            --format 'name={{.Names}} status={{.Status}} image={{.Image}}'
        published=$(docker container inspect "$CONTAINER" \
            --format '{{range $p, $b := .NetworkSettings.Ports}}{{range $b}}{{.HostPort}}{{end}}{{end}}' 2>/dev/null)
        [ -n "$published" ] && PORT=$published
        if container_running; then
            echo "url=http://localhost:$PORT"
            echo "networks=$(docker container inspect "$CONTAINER" \
                --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}')"
            echo "health=$(docker exec "$CONTAINER" curl -sf http://localhost:3000/api/health 2>/dev/null || echo unreachable)"
        fi
    else
        echo "not created; run: $0 up"
        holder=$(port_holder_container "$PORT")
        if [ -n "$holder" ]; then
            echo "port $PORT is published by container '$holder'; up will pick another"
        elif port_in_use "$PORT"; then
            echo "port $PORT is in use on this host; up will pick another"
        else
            echo "port $PORT is free"
        fi
    fi

    echo "--- projects ---"
    list
}

logs() {
    require_running
    docker logs -f --tail 100 "$CONTAINER"
}

# ---------------------------------------------------------------- projects

# One provider per project, pointing at the path this script copied the dashboards to.
# Each project gets its own Grafana folder, which is what keeps a shared instance
# navigable once more than two projects are in it.
write_dashboard_provider() {
    cat > "$PROVISIONING/dashboards/$1.yaml" <<EOF
# Generated by grafana-shared.sh for project: $1
apiVersion: 1
providers:
  - name: $1
    folder: $1
    type: file
    disableDeletion: false
    updateIntervalSeconds: 30
    allowUiUpdates: true
    options:
      path: /etc/grafana/provisioning/dashboards/$1
      foldersFromFilesStructure: false
EOF
}

# Each project owns exactly one datasource file and one dashboard directory, both named
# after it, so adding one can never disturb another and removing one is a delete.
list() {
    found=0
    for record in "$PROJECTS"/*.conf; do
        [ -e "$record" ] || continue
        found=1
        name=$(basename "$record" .conf)
        networks=$(sed -n 's/^network=//p' "$record" | tr '\n' ' ')
        datasources=0
        [ -f "$PROVISIONING/datasources/$name.yaml" ] &&
            datasources=$(grep -c '^  - name:' "$PROVISIONING/datasources/$name.yaml" 2>/dev/null || echo 0)
        dashboards=0
        [ -d "$PROVISIONING/dashboards/$name" ] &&
            dashboards=$(find "$PROVISIONING/dashboards/$name" -name '*.json' | wc -l | tr -d ' ')
        printf '%-28s datasources=%-3s dashboards=%-3s networks=%s\n' \
            "$name" "$datasources" "$dashboards" "${networks:-none}"
    done
    [ "$found" = 1 ] || echo "(none registered)"
}

# Connecting the shared container to a project's own network is what makes a datasource
# URL like http://prometheus:9090 resolve. Without it the datasource saves fine and
# every query fails, which reads like a Grafana problem and is a networking one.
attach() {
    container_running || return 0
    for record in "$PROJECTS"/*.conf; do
        [ -e "$record" ] || continue
        name=$(basename "$record" .conf)
        sed -n 's/^network=//p' "$record" | while read -r net; do
            [ -n "$net" ] || continue
            if ! docker network inspect "$net" >/dev/null 2>&1; then
                echo "  $name: network $net does not exist yet (project not started?)"
                continue
            fi
            if docker network connect "$net" "$CONTAINER" 2>/dev/null; then
                echo "  $name: attached to $net"
            fi
        done
    done
}

reload() {
    require_running
    # Grafana re-reads the provisioning directory on demand, so a project can be added
    # without restarting the instance every other project is also using.
    api POST /api/admin/provisioning/datasources/reload >/dev/null
    api POST /api/admin/provisioning/dashboards/reload >/dev/null
    echo "provisioning reloaded"
}

add() {
    [ $# -ge 1 ] || die "usage: $0 add <name> [--from <dir>] [--project-dir <dir>] [--network <net>] [--datasource name=type=url]"
    name=$1
    shift

    from=""
    adopt=""
    project_dir=""
    networks=""
    inline=""

    while [ $# -gt 0 ]; do
        case $1 in
            --from) from=$2; shift 2 ;;
            --from-provisioning) adopt=$2; shift 2 ;;
            --project-dir) project_dir=$2; shift 2 ;;
            --network) networks="$networks$2
"; shift 2 ;;
            --datasource) inline="$inline$2
"; shift 2 ;;
            *) die "unknown option: $1" ;;
        esac
    done

    if [ -z "$from" ] && [ -n "$project_dir" ]; then
        from=$project_dir/grafana
    fi

    # Compose names a project's default network <directory>_default. Guessing it saves
    # the common case and is only a guess, so anything else has to be given explicitly.
    if [ -z "$networks" ] && [ -n "$project_dir" ]; then
        networks="$(basename "$(cd "$project_dir" && pwd)")_default
"
    fi

    [ -n "$from$adopt$inline" ] ||
        die "nothing to add: give --from, --from-provisioning, --project-dir or --datasource"

    datasource_file=$PROVISIONING/datasources/$name.yaml

    # A project that already runs its own Grafana already has a provisioning tree, with
    # several datasource files and its own dashboard providers. Adopting it wholesale is
    # how that project stops needing its own Grafana at all.
    if [ -n "$adopt" ]; then
        [ -d "$adopt" ] || die "$adopt is not a directory"

        # Datasource files are concatenated into this project's single file, keeping the
        # one-file-per-project rule that makes remove a delete.
        {
            echo "# Adopted by grafana-shared.sh from $adopt"
            echo "apiVersion: 1"
            echo "datasources:"
            for source in "$adopt"/datasources/*.y*ml; do
                [ -e "$source" ] || continue
                # Everything under the datasources: key, with the key and any
                # apiVersion or comments of its own dropped.
                awk '
                    /^datasources:/ { inside = 1; next }
                    /^[^[:space:]#]/ { inside = 0 }
                    inside && NF { print }
                ' "$source"
            done
        } > "$datasource_file"

        # Dashboards are copied and given one provider of our own, because the adopted
        # providers point at paths that only exist inside that project's container.
        if [ -d "$adopt/dashboards" ]; then
            rm -rf "$PROVISIONING/dashboards/$name"
            mkdir -p "$PROVISIONING/dashboards/$name"
            find "$adopt/dashboards" -name '*.json' -exec cp {} "$PROVISIONING/dashboards/$name/" \;
            write_dashboard_provider "$name"
        fi

        adopted=$(grep -c '^[[:space:]]*-[[:space:]]*name:' "$datasource_file" 2>/dev/null || echo 0)
        echo "adopted $adopted datasources from $adopt"
    fi

    if [ -n "$from" ] && [ -f "$from/datasources.yaml" ]; then
        cp "$from/datasources.yaml" "$datasource_file"
    elif [ -n "$inline" ]; then
        {
            echo "# Generated by grafana-shared.sh for project: $name"
            echo "apiVersion: 1"
            echo "datasources:"
            printf '%s' "$inline" | while IFS= read -r spec; do
                [ -n "$spec" ] || continue
                ds_name=${spec%%=*}
                rest=${spec#*=}
                ds_type=${rest%%=*}
                ds_url=${rest#*=}
                [ "$ds_name" != "$spec" ] && [ "$ds_type" != "$rest" ] ||
                    die "bad --datasource '$spec'; expected name=type=url"
                echo "  - name: $ds_name"
                echo "    uid: ${name}-${ds_name}"
                echo "    type: $ds_type"
                echo "    access: proxy"
                echo "    url: $ds_url"
                # Without this a second run of the same project fails provisioning
                # rather than replacing what it wrote last time.
                echo "    editable: true"
            done
        } > "$datasource_file"
    elif [ -n "$from" ]; then
        die "$from/datasources.yaml not found"
    fi

    if [ -n "$from" ] && [ -d "$from/dashboards" ]; then
        rm -rf "$PROVISIONING/dashboards/$name"
        mkdir -p "$PROVISIONING/dashboards/$name"
        cp "$from"/dashboards/*.json "$PROVISIONING/dashboards/$name/" 2>/dev/null || true
        write_dashboard_provider "$name"
    fi

    {
        echo "# Registered by grafana-shared.sh"
        echo "name=$name"
        [ -n "$project_dir" ] && echo "project_dir=$(cd "$project_dir" && pwd)"
        printf '%s' "$networks" | while IFS= read -r net; do
            [ -n "$net" ] && echo "network=$net"
        done
    } > "$PROJECTS/$name.conf"

    echo "registered $name"
    [ -f "$datasource_file" ] && echo "  datasources: $datasource_file"
    [ -d "$PROVISIONING/dashboards/$name" ] && echo "  dashboards:  $PROVISIONING/dashboards/$name"

    if container_running; then
        attach
        reload
    else
        echo "  ($CONTAINER is not running; start it with: $0 up)"
    fi
}

remove() {
    [ $# -eq 1 ] || die "usage: $0 remove <name>"
    name=$1
    record=$PROJECTS/$name.conf
    [ -f "$record" ] || die "$name is not registered"

    datasource_file=$PROVISIONING/datasources/$name.yaml

    if container_running; then
        # Deleting the provisioning file is not enough. Grafana treats provisioning as
        # "make sure these exist", never as "and nothing else", so a datasource whose
        # file has gone stays in the database and keeps working. Removing it takes an
        # explicit delete, either a deleteDatasources block or this.
        if [ -f "$datasource_file" ]; then
            sed -n 's/^[[:space:]]*uid:[[:space:]]*//p' "$datasource_file" | while read -r uid; do
                [ -n "$uid" ] || continue
                api DELETE "/api/datasources/uid/$uid" >/dev/null 2>&1 || true
            done
        fi

        # Same for dashboards: the folder is what holds them, so the folder goes.
        folder_uid=$(api GET /api/folders 2>/dev/null | python3 -c "
import json, sys
try:
    for folder in json.load(sys.stdin):
        if folder.get('title') == '$name':
            print(folder['uid'])
            break
except Exception:
    pass
" 2>/dev/null || true)
        [ -n "${folder_uid:-}" ] && api DELETE "/api/folders/$folder_uid" >/dev/null 2>&1 || true

        sed -n 's/^network=//p' "$record" | while read -r net; do
            [ -n "$net" ] || continue
            docker network disconnect "$net" "$CONTAINER" 2>/dev/null || true
        done
    fi

    rm -f "$record" "$datasource_file" "$PROVISIONING/dashboards/$name.yaml"
    rm -rf "$PROVISIONING/dashboards/$name"
    echo "removed $name"

    container_running && reload || true
}

# ---------------------------------------------------------------- dispatch

[ $# -ge 1 ] || { usage; exit 2; }
COMMAND=$1
shift

case $COMMAND in
    up) up "$@" ;;
    down) down ;;
    status) status ;;
    logs) logs ;;
    list) list ;;
    attach) require_running; attach ;;
    reload) reload ;;
    add) add "$@" ;;
    remove) remove "$@" ;;
    -h|--help|help) usage ;;
    *) echo "unknown command: $COMMAND" >&2; usage; exit 2 ;;
esac
