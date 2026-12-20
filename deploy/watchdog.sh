#!/bin/bash
# Landline daemon watchdog — secondary safety net for when launchd fails.
# Also leaves a heartbeat and can watch one peer monitor's heartbeat (see env below).
# Runs on an interval via its own launchd plist. If the daemon plist isn't
# loaded, re-bootstraps it and alerts the operator: Telegram Bot API first
# (Keychain services telegram-bot-token + telegram-chat-id), iMessage as the
# fallback (osascript from launchd contexts times out ~half the time).
#
# Config via env:
#   LANDLINE_WORKSPACE          agent workspace (default: $HOME/.landline)
#   LANDLINE_PLIST              plist to check + boot
#                               (default: $HOME/Library/LaunchAgents/com.landline.transport.telegram-daemon.plist)
#   LANDLINE_LABEL              launchd label
#                               (default: com.landline.transport.telegram-daemon)
#   LANDLINE_WATCHDOG_LOG       watchdog log file
#                               (default: <workspace>/logs/telegram-daemon/watchdog.log)
#   LANDLINE_KEYCHAIN_ACCOUNT   Keychain account holding owner-imsg-handle
#                               (default: landline; MUST match landline.json's
#                               "keychain_account")
#   LANDLINE_WATCHDOG_HEARTBEAT file touched on every run, so another monitor can
#                               tell this watchdog is alive
#                               (default: <dir of the watchdog log>/watchdog.heartbeat)
#   LANDLINE_PEER_HEARTBEAT_FILE  optional: a file some OTHER monitor updates on every
#                               run. When it goes quiet this watchdog alerts, so two
#                               monitors watch each other. Unset = no peer check.
#   LANDLINE_PEER_NAME          what to call the peer in alerts (default: peer monitor)
#   LANDLINE_PEER_MAX_AGE_SECONDS   silence before alerting (default: 1200)
#   LANDLINE_PEER_REALERT_SECONDS   repeat interval while still silent (default: 21600)

LANDLINE_WORKSPACE="${LANDLINE_WORKSPACE:-$HOME/.landline}"
LANDLINE_PLIST="${LANDLINE_PLIST:-$HOME/Library/LaunchAgents/com.landline.transport.telegram-daemon.plist}"
LANDLINE_LABEL="${LANDLINE_LABEL:-com.landline.transport.telegram-daemon}"
LANDLINE_WATCHDOG_LOG="${LANDLINE_WATCHDOG_LOG:-$LANDLINE_WORKSPACE/logs/telegram-daemon/watchdog.log}"
LANDLINE_KEYCHAIN_ACCOUNT="${LANDLINE_KEYCHAIN_ACCOUNT:-landline}"
LANDLINE_WATCHDOG_HEARTBEAT="${LANDLINE_WATCHDOG_HEARTBEAT:-$(dirname "$LANDLINE_WATCHDOG_LOG")/watchdog.heartbeat}"
LANDLINE_PEER_HEARTBEAT_FILE="${LANDLINE_PEER_HEARTBEAT_FILE:-}"
LANDLINE_PEER_NAME="${LANDLINE_PEER_NAME:-peer monitor}"
LANDLINE_PEER_MAX_AGE_SECONDS="${LANDLINE_PEER_MAX_AGE_SECONDS:-1200}"
LANDLINE_PEER_REALERT_SECONDS="${LANDLINE_PEER_REALERT_SECONDS:-21600}"
# "ok", or "stale <epoch of the last alert>"; rewritten in place, never deleted.
PEER_STATE_FILE="$(dirname "$LANDLINE_WATCHDOG_LOG")/watchdog-peer.state"

OWNER_HANDLE=$(security find-generic-password \
    -a "$LANDLINE_KEYCHAIN_ACCOUNT" \
    -s owner-imsg-handle -w 2>/dev/null)
UID_NUM=$(id -u)

mkdir -p "$(dirname "$LANDLINE_WATCHDOG_LOG")" 2>/dev/null || true

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $1" >> "$LANDLINE_WATCHDOG_LOG"
}

# send_alert <message>
#
# Telegram Bot API first (plain HTTPS; the daemon being down doesn't affect
# the API, and it's the channel the operator actually reads). iMessage is the
# fallback only: AppleEvents from a launchd context time out roughly half the
# time (error -1712), which is why it can't be the primary channel.
# Every outcome is logged truthfully — a failed send must never log as sent.
send_alert() {
    local msg="$1"
    local delivered=0

    local token chat_id
    token=$(security find-generic-password \
        -a "$LANDLINE_KEYCHAIN_ACCOUNT" -s telegram-bot-token -w 2>/dev/null)
    chat_id=$(security find-generic-password \
        -a "$LANDLINE_KEYCHAIN_ACCOUNT" -s telegram-chat-id -w 2>/dev/null)
    if [[ -n "$token" && -n "$chat_id" ]]; then
        # URL via `curl -K -` on stdin keeps the bot token out of argv (ps-visible).
        local response
        response=$(printf 'url = "https://api.telegram.org/bot%s/sendMessage"\n' "$token" | \
            curl -sS -m 15 -K - \
                --data-urlencode "chat_id=${chat_id}" \
                --data-urlencode "text=${msg}" 2>>"$LANDLINE_WATCHDOG_LOG")
        if [[ "$response" == *'"ok":true'* ]]; then
            log "Sent Telegram alert"
            delivered=1
        else
            log "Telegram alert send FAILED"
        fi
    else
        log "Telegram alert skipped (telegram-bot-token / telegram-chat-id not in Keychain)"
    fi

    if [[ "$delivered" -eq 0 && -n "$OWNER_HANDLE" ]]; then
        if osascript -e "tell application \"Messages\" to send \"$msg\" to participant \"$OWNER_HANDLE\"" \
                2>>"$LANDLINE_WATCHDOG_LOG"; then
            log "Sent iMessage alert (fallback)"
        else
            log "iMessage alert send FAILED"
        fi
    fi
}

# check_peer_heartbeat
#
# Who watches the watcher: alert when the peer monitor's heartbeat file has not
# been updated for LANDLINE_PEER_MAX_AGE_SECONDS (or is missing), repeat every
# LANDLINE_PEER_REALERT_SECONDS while it stays silent, and say so once when it
# comes back. A missing file counts as silent.
check_peer_heartbeat() {
    [[ -z "$LANDLINE_PEER_HEARTBEAT_FILE" ]] && return 0
    local now mtime age state last_alert
    now=$(date +%s)
    mtime=$(stat -f %m "$LANDLINE_PEER_HEARTBEAT_FILE" 2>/dev/null || echo 0)
    age=$((now - mtime))
    state=$(cat "$PEER_STATE_FILE" 2>/dev/null || echo ok)

    if [[ "$age" -le "$LANDLINE_PEER_MAX_AGE_SECONDS" ]]; then
        if [[ "$state" == stale* ]]; then
            log "Peer $LANDLINE_PEER_NAME is running again"
            send_alert "[Landline watchdog] $LANDLINE_PEER_NAME is running again (as of $(date '+%Y-%m-%d %H:%M:%S'))."
            echo ok > "$PEER_STATE_FILE"
        fi
        return 0
    fi

    last_alert=0
    [[ "$state" == stale* ]] && last_alert="${state#stale }"
    [[ "$last_alert" =~ ^[0-9]+$ ]] || last_alert=0
    if [[ $((now - last_alert)) -lt "$LANDLINE_PEER_REALERT_SECONDS" ]]; then
        return 0
    fi
    if [[ "$mtime" -eq 0 ]]; then
        log "ALERT: peer $LANDLINE_PEER_NAME heartbeat file is missing"
        send_alert "[Landline watchdog] $LANDLINE_PEER_NAME has no heartbeat file. It may not be running."
    else
        log "ALERT: peer $LANDLINE_PEER_NAME silent for $((age / 60)) min"
        send_alert "[Landline watchdog] $LANDLINE_PEER_NAME has not run for $((age / 60)) minutes (expected every few minutes). It may have stopped."
    fi
    echo "stale $now" > "$PEER_STATE_FILE"
}

touch "$LANDLINE_WATCHDOG_HEARTBEAT" 2>/dev/null || true
check_peer_heartbeat

# Check if the daemon is loaded in launchd
if launchctl list "$LANDLINE_LABEL" &>/dev/null; then
    # Loaded — check if the process is actually running
    PID=$(launchctl list "$LANDLINE_LABEL" 2>/dev/null | awk 'NR==1{print $1}')
    if [[ "$PID" != "-" && "$PID" =~ ^[0-9]+$ ]]; then
        # Process is running, all good
        exit 0
    fi
    # Loaded but PID is "-" (not running) — launchd will restart it via KeepAlive.
    # Just verify it comes back within the next check cycle.
    exit 0
fi

# NOT loaded in launchd — the failure case this watchdog exists for.
log "ALERT: $LANDLINE_LABEL not loaded in launchd. Re-bootstrapping..."

if launchctl bootstrap "gui/$UID_NUM" "$LANDLINE_PLIST" 2>>"$LANDLINE_WATCHDOG_LOG"; then
    log "Successfully re-bootstrapped $LANDLINE_LABEL"
    MSG="[Landline watchdog] $LANDLINE_LABEL was not loaded in launchd. Re-bootstrapped at $(date '+%Y-%m-%d %H:%M:%S')."
else
    log "ERROR: Failed to bootstrap $LANDLINE_LABEL"
    MSG="[Landline watchdog] $LANDLINE_LABEL crashed and FAILED to relaunch at $(date '+%Y-%m-%d %H:%M:%S'). Manual intervention needed."
fi

send_alert "$MSG"
