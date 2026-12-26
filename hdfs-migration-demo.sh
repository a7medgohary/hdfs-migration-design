#!/usr/bin/env bash
# ============================================================================
# hdfs-migration-demo.sh
#
# An illustrative demo of the design described in README.md of this repository:
# moving a large HDFS dataset between two clusters with distcp, inside a fixed
# daily window (07:00 to 23:00), resumable, without ever copying the same day
# twice, and off the cluster by the time the window closes.
#
# READ THIS FIRST:
#   * This is a demo, not the production script. The real script is not public:
#     it was written for a specific cluster and carries that cluster's
#     configuration.
#   * Error handling, retries, logging and alerting are deliberately simplified
#     here. The production version does more of all four.
#   * Nothing in here has been dressed up. It shows the shape of the five parts
#     the README describes, in the form the commands are actually written.
#
# The five parts, in the order the script runs them:
#   1. window controller   - read the clock before doing anything
#   2. per-day loop        - one day at a time, oldest first
#   3. size comparison     - is this day done, incomplete, or a problem?
#   4. state record        - one record per day, so a re-run does not duplicate
#   5. stop path           - at 23:00, kill the YARN jobs, close the application,
#                            then write the state record and exit
#
# The script is meant to be started once per night (cron, or a scheduler).
# Running it again while a day is in progress resumes that day rather than
# restarting it.
# ============================================================================

set -uo pipefail

# ----------------------------------------------------------------------------
# Configuration
#
# Every cluster-specific value lives here and nowhere else. The names are
# placeholders: no real hostnames, nameservice, queue, database or table names.
# ----------------------------------------------------------------------------

SOURCE_URI="hdfs://SOURCE_NAMESERVICE/data/DATASET"     # source cluster path
TARGET_URI="hdfs://TARGET_NAMESERVICE/data/DATASET"     # target cluster path

QUEUE_NAME="MIGRATION_QUEUE"                            # the one YARN queue all work is attributed to
APP_NAME="hdfs_migration_DATASET"                       # prefix that identifies this migration's YARN applications

STATE_DIR="hdfs://SOURCE_NAMESERVICE/user/USER/migration_state"   # state records live on the cluster
LOG_FILE="/var/log/hdfs_migration.log"                            # one line per day per attempt

WINDOW_START="07:00"          # work starts no earlier than this
WINDOW_END="23:00"            # work is off the cluster by this time, not winding down
MIN_WINDOW_MINUTES=120        # do not start another day with less than this left

FIRST_DAY="YYYY-MM-DD"        # first day of the dataset to consider
LAST_DAY="YYYY-MM-DD"         # last day of the dataset to consider

# The dataset is laid out by day: <root>/<YYYY-MM-DD>. One day is one distcp
# invocation, so an interruption can only ever cost part of one day.

# ----------------------------------------------------------------------------
# Small helpers
# ----------------------------------------------------------------------------

log_line() {
    # One line per day per attempt: the day, the two sizes, the decision taken.
    printf '%s %s\n' "$(date -Is)" "$*" >> "$LOG_FILE"
}

to_minutes() {
    # "07:30" -> 450. The 10# keeps bash from reading 08 and 09 as octal.
    local hh="${1%%:*}" mm="${1##*:}"
    echo $(( 10#$hh * 60 + 10#$mm ))
}

window_minutes_left() {
    # How much of the window is left, in minutes. Zero outside the window.
    local now start end
    now=$(to_minutes "$(date +%H:%M)")
    start=$(to_minutes "$WINDOW_START")
    end=$(to_minutes "$WINDOW_END")

    if [ "$now" -lt "$start" ] || [ "$now" -ge "$end" ]; then
        echo 0
        return
    fi
    echo $(( end - now ))
}

next_day() {
    date -d "$1 + 1 day" +%F
}

# ----------------------------------------------------------------------------
# 3. Size comparison
#
# Two numbers answer "is this day finished?" without copying the day again to
# find out. Equal sizes mean done. Target smaller means incomplete, carry on.
# Target larger is a problem to look at, not progress.
# ----------------------------------------------------------------------------

hdfs_size() {
    # Bytes for a path, or 0 when the path does not exist yet.
    local path="$1" bytes
    bytes=$(hdfs dfs -du -s "$path" 2>/dev/null | awk '{print $1}')
    if [ -z "${bytes:-}" ]; then
        echo 0
    else
        echo "$bytes"
    fi
}

# ----------------------------------------------------------------------------
# 4. State record
#
# One record per day, kept on the cluster: the day, its status, the size it last
# saw, and when it last ran. A day marked complete is skipped without touching
# it. A day marked in_progress is resumed, not restarted. That record is what
# stops a re-run from duplicating work, and what lets the script survive being
# restarted or moved to another host.
# ----------------------------------------------------------------------------

state_path() {
    echo "${STATE_DIR%/}/$1.state"
}

state_get() {
    # state_get <day> <key>
    local day="$1" key="$2"
    hdfs dfs -cat "$(state_path "$day")" 2>/dev/null | awk -F= -v k="$key" '$1 == k {print $2}'
}

state_set() {
    # state_set <day> <status> <size_last_seen>
    local day="$1" status="$2" size="$3" tmp
    tmp=$(mktemp)
    {
        printf 'day=%s\n'            "$day"
        printf 'status=%s\n'         "$status"
        printf 'size_last_seen=%s\n' "$size"
        printf 'last_run=%s\n'       "$(date -Is)"
    } > "$tmp"
    hdfs dfs -put -f "$tmp" "$(state_path "$day")"
    rm -f "$tmp"
}

# ----------------------------------------------------------------------------
# 2. Per-day loop: one day, one distcp invocation
#
# distcp is scoped to that day's directory, so its own resume behaviour applies
# to that day alone. Nothing is batched across days.
# ----------------------------------------------------------------------------

run_day() {
    local day="$1"
    local src_size tgt_size

    src_size=$(hdfs_size "$SOURCE_URI/$day")
    tgt_size=$(hdfs_size "$TARGET_URI/$day")

    # Already done: skip without touching it.
    if [ "$src_size" -gt 0 ] && [ "$src_size" -eq "$tgt_size" ]; then
        log_line "$day src=$src_size tgt=$tgt_size decision=skip_complete"
        state_set "$day" complete "$src_size"
        return 0
    fi

    # Target larger than source: a problem to look at, not progress.
    if [ "$tgt_size" -gt "$src_size" ]; then
        log_line "$day src=$src_size tgt=$tgt_size decision=target_larger_than_source"
        return 0
    fi

    # Otherwise the day is incomplete: resume it.
    CURRENT_DAY="$day"
    CURRENT_SIZE="$src_size"
    state_set "$day" in_progress "$src_size"

    log_line "$day src=$src_size tgt=$tgt_size decision=transfer_start"

    # The real invocation: the queue is fixed in the configuration, so all work
    # is attributed to that one queue and the cap applies to it. -update is what
    # makes a resumed day continue instead of re-reading what it already copied.
    #
    # It is launched in the background on purpose. A distcp running in the
    # foreground blocks the script inside the call, so the script can never look
    # at the clock again and the 23:00 stop path would never run. Backgrounded,
    # the script keeps the PID and polls the window while the transfer works.
    hadoop distcp \
        -Dmapreduce.job.queuename="$QUEUE_NAME" \
        -Dmapreduce.job.name="$APP_NAME/$day" \
        -update \
        -skipcrccheck \
        "$SOURCE_URI/$day" \
        "$TARGET_URI/$day" &

    local distcp_pid=$!

    # Poll the clock while the day is copying. If the window closes, the stop
    # path kills the YARN jobs, closes the application, writes the state record
    # and exits; the day stays in_progress so the next run resumes it.
    while kill -0 "$distcp_pid" 2>/dev/null; do
        if [ "$(window_minutes_left)" -eq 0 ]; then
            stop_path
        fi
        sleep 30
    done

    # distcp finished on its own: fall through to the size comparison below.
    wait "$distcp_pid"
    local distcp_status=$?
    if [ "$distcp_status" -ne 0 ]; then
        log_line "$day src=$src_size tgt=$tgt_size decision=distcp_exit_$distcp_status"
    fi

    # Re-read the two sizes after the run: the same comparison decides whether
    # the day is now done or still incomplete.
    tgt_size=$(hdfs_size "$TARGET_URI/$day")
    if [ "$src_size" -eq "$tgt_size" ]; then
        log_line "$day src=$src_size tgt=$tgt_size decision=transfer_complete"
        state_set "$day" complete "$tgt_size"
    else
        log_line "$day src=$src_size tgt=$tgt_size decision=transfer_incomplete"
        state_set "$day" in_progress "$tgt_size"
    fi
}

# ----------------------------------------------------------------------------
# 5. Stop path
#
# At 23:00 the first thing the script does is stop the work it started: it kills
# the YARN jobs that belong to the migration application, then closes the
# application. Only once the cluster is clean does it write the state record and
# exit. The order is the point: closing the application before the containers are
# released leaves the queue holding resources after the window has closed.
# ----------------------------------------------------------------------------

stop_path() {
    local apps app state i

    log_line "${CURRENT_DAY:-none} decision=window_closed_stopping"

    # The YARN jobs that belong to this migration, by application name prefix.
    apps=$(yarn application -list -appStates RUNNING 2>/dev/null \
           | awk -v name="$APP_NAME" '$2 ~ name {print $1}')

    # 1. Kill the jobs the migration started.
    for app in $apps; do
        yarn application -kill "$app"
    done

    # 2. Wait until they are actually gone, so the application is closed and the
    #    queue is not left holding containers after the window has closed.
    for app in $apps; do
        for i in $(seq 1 30); do
            state=$(yarn application -status "$app" 2>/dev/null \
                    | awk -F': *' '/^[[:space:]]*State :/ {print $2}')
            case "$state" in
                FINISHED|KILLED|FAILED) break ;;
            esac
            sleep 10
        done
    done

    # 3. Only now, with the cluster clean, write the state record and exit. The
    #    day stays in_progress, so the next run resumes it rather than
    #    restarting it.
    if [ -n "${CURRENT_DAY:-}" ]; then
        state_set "$CURRENT_DAY" in_progress "${CURRENT_SIZE:-0}"
    fi

    exit 0
}

# A manual interruption must not throw away the day's progress either.
trap 'stop_path' INT TERM

# ----------------------------------------------------------------------------
# 1. Window controller
#
# The script is a single entry point and the first thing it does is read the
# clock. If there is not enough window left to start another day, it does not
# start one.
# ----------------------------------------------------------------------------

main() {
    local left day status

    left=$(window_minutes_left)
    if [ "$left" -lt "$MIN_WINDOW_MINUTES" ]; then
        log_line "none decision=no_window_left left=${left}min"
        exit 0
    fi

    day="$FIRST_DAY"
    while [[ ! "$day" > "$LAST_DAY" ]]; do

        # Check the clock before every day, not only at the start.
        if [ "$(window_minutes_left)" -eq 0 ]; then
            stop_path
        fi
        if [ "$(window_minutes_left)" -lt "$MIN_WINDOW_MINUTES" ]; then
            log_line "$day decision=not_enough_window_for_another_day"
            break
        fi

        # A day marked complete is skipped without touching it.
        status=$(state_get "$day" status)
        if [ "$status" = "complete" ]; then
            day=$(next_day "$day")
            continue
        fi

        # Days are handled one at a time, oldest first.
        run_day "$day"
        day=$(next_day "$day")
    done
}

main "$@"
