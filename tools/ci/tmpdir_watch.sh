#!/usr/bin/env bash
# Watch the test TMPDIR (a size-capped tmpfs in CI) and record what fills it.
#
#   tools/ci/tmpdir_watch.sh start  <dir> <log>   # start the watcher in the background
#   tools/ci/tmpdir_watch.sh report <dir> <log>   # stop it, take a final snapshot, print the log
#
# Every few seconds the watcher appends a timeline line when usage moved by at least
# STEP_MB. The first time usage crosses each of THRESHOLDS (percent of the filesystem), it
# appends a snapshot: the biggest directories with the processes (i.e. nextest test
# binaries) holding files in them, size per file kind, the biggest files, and files that
# are deleted but still open (they use space but are invisible to `du`).
#
# Diagnostics only: never fails, and the log must live outside <dir>.

set -u

INTERVAL_SEC=${INTERVAL_SEC:-2}
STEP_MB=${STEP_MB:-256}
THRESHOLDS=${THRESHOLDS:-"20 35 50 75 90 97"}

mode=${1:?usage: $0 start|report <dir> <log>}
dir=${2:?usage: $0 start|report <dir> <log>}
log=${3:?usage: $0 start|report <dir> <log>}
pidfile="$log.pid"

# Used MB, size MB, used inodes, total inodes of the filesystem holding $dir.
fs_usage() {
    df -P -m "$dir" 2>/dev/null | awk 'NR == 2 { printf "%s %s ", $3, $2 }'
    df -P -i "$dir" 2>/dev/null | awk 'NR == 2 { printf "%s %s\n", $3, $2 }'
}

# PIDs with an open file descriptor or a mapping under the given path, as "pid cmdline".
holders() {
    local path=$1 pid
    for pid in $(ls /proc | grep -E '^[0-9]+$'); do
        if ls -l "/proc/$pid/fd" 2>/dev/null | grep -qF -- "$path" ||
            grep -qF -- "$path" "/proc/$pid/maps" 2>/dev/null; then
            echo "$pid $(tr '\0\n' '  ' < "/proc/$pid/cmdline" 2>/dev/null | cut -c1-200)"
        fi
    done
}

snapshot() {
    local reason=$1
    local used size iused itotal
    read -r used size iused itotal <<< "$(fs_usage)"
    echo "=== snapshot ($reason) $(date -u +%T) used=${used}MB/${size}MB inodes=${iused}/${itotal}"

    echo "--- top-level entries (MB, allocated) and processes holding files in them"
    du -x -m -s "$dir"/* "$dir"/.[!.]* 2>/dev/null | sort -rn | head -n 12 |
        while read -r mb path; do
            echo "$mb $path"
            [ "$mb" -ge 64 ] && holders "$path" | sed 's/^/      held by pid /' | head -n 5
        done

    echo "--- biggest directories (MB, allocated)"
    du -x -m -d 4 "$dir" 2>/dev/null | sort -rn | head -n 25

    # Path below the top-level entry, with numbers and ids collapsed, so that e.g. all WAL
    # segments or all gridstore pages of all segments add up into one line.
    echo "--- size per file kind (MB allocated, file count, kind)"
    find "$dir" -xdev -type f -printf '%b %P\n' 2>/dev/null |
        awk '{
            blocks = $1; $1 = ""; path = substr($0, 2)
            sub(/^[^\/]*\//, "", path)
            gsub(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/, "<uuid>", path)
            gsub(/[0-9]+/, "N", path)
            kind[path] += blocks * 512; count[path]++
        }
        END { for (k in kind) printf "%d %d %s\n", kind[k] / 1048576, count[k], k }' |
        sort -rn | head -n 30

    echo "--- biggest files (MB allocated, MB apparent, path)"
    find "$dir" -xdev -type f -printf '%b %s %p\n' 2>/dev/null | sort -rn | head -n 15 |
        awk '{ printf "%d %d %s\n", $1 * 512 / 1048576, $2 / 1048576, $3 }'

    echo "--- deleted but still open files under the dir (pid, MB, path)"
    local fd target
    for fd in /proc/[0-9]*/fd/*; do
        target=$(readlink "$fd" 2>/dev/null) || continue
        case "$target" in
            "$dir"/*" (deleted)")
                echo "$(echo "$fd" | cut -d/ -f3) $(( $(stat -L -c '%b * %B' "$fd" 2>/dev/null || echo 0) / 1048576 )) $target"
                ;;
        esac
    done | sort -k2 -rn | head -n 15
    echo "=== end snapshot"
}

watch_loop() {
    local last_logged=-100000 used size iused itotal pct t
    declare -A crossed=()
    echo "watching $dir every ${INTERVAL_SEC}s, timeline step ${STEP_MB}MB, snapshots at ${THRESHOLDS}%"
    while true; do
        read -r used size iused itotal <<< "$(fs_usage)"
        if [ -n "${size:-}" ] && [ "$size" -gt 0 ]; then
            if [ $(( used - last_logged )) -ge "$STEP_MB" ] || [ $(( last_logged - used )) -ge "$STEP_MB" ]; then
                echo "$(date -u +%T) used=${used}MB/${size}MB inodes=${iused}/${itotal} entries=$(ls -A "$dir" 2>/dev/null | wc -l)"
                last_logged=$used
            fi
            pct=$(( used * 100 / size ))
            for t in $THRESHOLDS; do
                if [ "$pct" -ge "$t" ] && [ -z "${crossed[$t]:-}" ]; then
                    crossed[$t]=1
                    snapshot "crossed ${t}%"
                elif [ "$pct" -lt $(( t / 2 )) ]; then
                    # Re-arm once usage has clearly dropped, to catch a second balloon.
                    unset "crossed[$t]"
                fi
            done
        fi
        sleep "$INTERVAL_SEC"
    done
}

case "$mode" in
    start)
        setsid nohup "$0" _loop "$dir" "$log" >> "$log" 2>&1 < /dev/null &
        echo $! > "$pidfile"
        echo "tmpdir watcher started (pid $(cat "$pidfile")), log: $log"
        ;;
    _loop)
        watch_loop
        ;;
    report)
        if [ -f "$pidfile" ]; then
            kill "$(cat "$pidfile")" 2>/dev/null
            rm -f "$pidfile"
        fi
        snapshot "end of tests" >> "$log" 2>&1
        cat "$log"
        ;;
    *)
        echo "unknown mode: $mode" >&2
        ;;
esac
exit 0
