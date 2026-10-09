#!/bin/bash
# Uninstall NodeSpace Sync (ADR-084 section 6.1). Shipped inside the app bundle
# (Contents/Resources/uninstall-sync.sh, copied there by build-sync-pkg.sh) for the app's
# "Uninstall NodeSpace Sync..." command, and runnable by hand:
#
#   sudo /Applications/NodeSpace.app/Contents/Resources/uninstall-sync.sh
#
# It needs administrator rights for the machine-wide pieces (the app, /usr/local/bin/nodespaced,
# /Library/LaunchAgents, the package receipt). Run without them it still does the user-level
# steps and says what it left.
#
# What it does
#   - stops the shared launchd job (app.nodespace.daemon) for the user and for every other user
#   - clears the keychain items of EVERY workspace the daemon signed into on this Mac for the
#     user (service nodespace.<tenant schema>), even offline; the best-effort sign-out at the
#     server (scope local) is the app's step, made through the running daemon before this runs
#   - removes the Sync registrations (/Library/LaunchAgents and each user's own) and the Sync
#     daemon binaries (/usr/local/bin/nodespaced and each user's ~/.nodespace/bin/nodespaced)
#   - removes /Applications/NodeSpace.app only when it declares NodeSpaceProduct = sync, and the
#     package receipt
#   - points the person to core's download
# What it never touches: /usr/local/bin/nodespace (core's CLI) and everything under
# ~/.nodespace except the daemon's own runtime files (socket, lock) and the staged daemon
# binary. Databases, the registry, models and local-only AI chats stay.
#
# Each product removes only what it installed: with neither a Sync app nor the Sync package
# receipt on the Mac there is nothing of Sync to remove, and the script only clears the
# keychain items. Every step is idempotent, so running it again is safe.
#
# Exit status
#   0  Sync was found and everything was removed
#   1  Sync was found and some of it was left (no administrator rights)
#   3  there was nothing of Sync to remove (NOTHING_TO_REMOVE_EXIT below; the app reads it)
#
# Test seam (tests set these; the app and a person do not): NS_TEST_ROOT prefixes every system
# path, NS_TEST_BIN is searched first for the tools below, NS_TEST_USERS (one per line) lists the user
# homes to treat as the Mac's users.

# No `set -e`: every step is best effort and the exit status reports what was left.
set -uo pipefail
PATH="/usr/bin:/bin:/usr/sbin:/sbin"

# The script lives inside the app it removes: run from a copy so deleting the bundle cannot pull
# the script out from under the shell.
case "${BASH_SOURCE[0]}" in
    *.app/Contents/*)
        if [[ -z "${NS_UNINSTALL_COPY:-}" ]]; then
            copy="$(mktemp -t nodespace-uninstall-sync)" && cp "${BASH_SOURCE[0]}" "${copy}" \
                && NS_UNINSTALL_COPY="${copy}" exec /bin/bash "${copy}" "$@"
        fi
        ;;
esac
[[ -z "${NS_UNINSTALL_COPY:-}" ]] || trap 'rm -f "${NS_UNINSTALL_COPY}"' EXIT

# Test seams are for unprivileged test runs only: as root they are dropped, so an inherited
# environment can never redirect what this script removes or runs.
if [[ "${EUID}" -eq 0 ]]; then
    unset NS_TEST_BIN NS_TEST_ROOT NS_TEST_USERS NS_TEST_USER NS_TEST_USER_HOME NS_TEST_SLEEP
fi

ROOT="${NS_TEST_ROOT:-}"
LAUNCHD_LABEL="app.nodespace.daemon"
PKG_ID="com.nodespace.sync.pkg"
APP="${ROOT}/Applications/NodeSpace.app"
SYSTEM_PLIST="${ROOT}/Library/LaunchAgents/app.nodespace.daemon.plist"
SYSTEM_DAEMON="${ROOT}/usr/local/bin/nodespaced"
CORE_DOWNLOAD="https://github.com/NodeSpaceAI/nodespace-core/releases/latest"
NOTHING_TO_REMOVE_EXIT=3

tool() { if [[ -n "${NS_TEST_BIN:-}" && -x "${NS_TEST_BIN}/$1" ]]; then echo "${NS_TEST_BIN}/$1"; else echo "$2"; fi; }
LAUNCHCTL="$(tool launchctl /bin/launchctl)"
PLUTIL="$(tool plutil /usr/bin/plutil)"
PKGUTIL="$(tool pkgutil /usr/sbin/pkgutil)"
SECURITY="$(tool security /usr/bin/security)"
SUDO="$(tool sudo /usr/bin/sudo)"
ID="$(tool id /usr/bin/id)"
STAT="$(tool stat /usr/bin/stat)"

say() { printf '%s\n' "$*"; }
warn() { printf 'Warning: %s\n' "$*" >&2; }

IS_ROOT=0
[[ "$("${ID}" -u)" == "0" ]] && IS_ROOT=1

# The person this is for: the user who invoked sudo, else the console owner, else whoever runs it.
if [[ "${IS_ROOT}" == 1 ]]; then
    TARGET_USER="${SUDO_USER:-}"
    if [[ -z "${TARGET_USER}" || "${TARGET_USER}" == "root" ]]; then
        TARGET_USER="$("${STAT}" -f %Su /dev/console 2>/dev/null || true)"
    fi
    [[ "${TARGET_USER}" != "root" ]] || TARGET_USER=""
else
    TARGET_USER="$("${ID}" -un)"
fi
TARGET_UID=""
[[ -z "${TARGET_USER}" ]] || TARGET_UID="$("${ID}" -u "${TARGET_USER}" 2>/dev/null || true)"

# Runs a command as the target user in that user's login session (the keychain is per user and
# per session). Unprivileged, it is just the command.
as_user() {
    if [[ "${IS_ROOT}" == 1 && -n "${TARGET_USER}" && -n "${TARGET_UID}" ]]; then
        "${LAUNCHCTL}" asuser "${TARGET_UID}" "${SUDO}" -u "${TARGET_USER}" -H "$@"
    else
        "$@"
    fi
}

# The user homes on this Mac: all of /Users when root, else the person's own.
user_homes() {
    if [[ -n "${NS_TEST_USERS:-}" ]]; then
        printf '%s\n' "${NS_TEST_USERS}"
    elif [[ "${IS_ROOT}" == 1 ]]; then
        local h
        for h in /Users/*; do
            [[ -d "${h}/Library" ]] && printf '%s\n' "${h}"
        done
    else
        printf '%s\n' "${HOME}"
    fi
}
# The user a home directory belongs to (its owner).
home_uid() { "${STAT}" -f %u "$1" 2>/dev/null || true; }

# ---------------------------------------------------------------------------
# Is there anything of Sync on this Mac? Its app declares sync, or its receipt is recorded.
# ---------------------------------------------------------------------------
APP_PRODUCT=""
[[ -d "${APP}" ]] && APP_PRODUCT="$("${PLUTIL}" -extract NodeSpaceProduct raw -o - "${APP}/Contents/Info.plist" 2>/dev/null || true)"
HAS_RECEIPT=0
"${PKGUTIL}" --pkg-info "${PKG_ID}" >/dev/null 2>&1 && HAS_RECEIPT=1

SYNC_PRESENT=0
if [[ "${APP_PRODUCT}" == "sync" || "${HAS_RECEIPT}" == 1 ]]; then
    SYNC_PRESENT=1
fi
if [[ -d "${APP}" && "${APP_PRODUCT}" != "sync" && "${HAS_RECEIPT}" == 0 ]]; then
    say "The NodeSpace app on this Mac is not NodeSpace Sync, so its app, daemon and background service are left as they are."
fi

# ---------------------------------------------------------------------------
# Stop the shared launchd job for every user (ignored when it is not loaded).
# ---------------------------------------------------------------------------
if [[ "${SYNC_PRESENT}" == 1 ]]; then
    while IFS= read -r home; do
        [[ -n "${home}" ]] || continue
        uid="$(home_uid "${home}")"
        [[ -n "${uid}" ]] || continue
        "${LAUNCHCTL}" bootout "gui/${uid}/${LAUNCHD_LABEL}" >/dev/null 2>&1 || true
    done < <(user_homes)
    [[ -z "${TARGET_UID}" ]] || "${LAUNCHCTL}" bootout "gui/${TARGET_UID}/${LAUNCHD_LABEL}" >/dev/null 2>&1 || true
    say "Stopped the NodeSpace background service."
fi

# ---------------------------------------------------------------------------
# Keychain: every workspace's item for this person (service nodespace.<tenant schema>). The
# listing reads attributes only, never a secret. Every account under a service is deleted.
# ---------------------------------------------------------------------------
cleared=0
services="$(as_user "${SECURITY}" dump-keychain 2>/dev/null \
    | grep -Eo '"svce"<blob>="nodespace\.tenant_[A-Za-z0-9_]+"' \
    | sed -e 's/^"svce"<blob>="//' -e 's/"$//' | sort -u || true)"
for svc in ${services}; do
    guard=0
    while as_user "${SECURITY}" delete-generic-password -s "${svc}" >/dev/null 2>&1; do
        cleared=$((cleared + 1))
        guard=$((guard + 1))
        [[ "${guard}" -lt 100 ]] || break
    done
done
say "Cleared ${cleared} saved sign-in(s) from the keychain."

# ---------------------------------------------------------------------------
# Per-user pieces: the user's own registration, the staged daemon binary, the runtime files.
# ---------------------------------------------------------------------------
if [[ "${SYNC_PRESENT}" == 1 ]]; then
    while IFS= read -r home; do
        [[ -n "${home}" ]] || continue
        plist="${home}/Library/LaunchAgents/app.nodespace.daemon.plist"
        if [[ -f "${plist}" ]]; then
            program="$("${PLUTIL}" -extract ProgramArguments.0 raw -o - "${plist}" 2>/dev/null || true)"
            if [[ "$(basename "${program:-}")" == "nodespaced" ]]; then
                rm -f "${plist}" && say "Removed ${plist}"
            fi
        fi
        rm -f "${home}/.nodespace/bin/nodespaced"
        rmdir "${home}/.nodespace/bin" 2>/dev/null || true
        rm -f "${home}/.nodespace/daemon.sock" "${home}/.nodespace/daemon.lock"
    done < <(user_homes)
fi

# ---------------------------------------------------------------------------
# Machine-wide pieces (administrator): registration, daemon binary, the app, the receipt.
# ---------------------------------------------------------------------------
LEFT=""
if [[ "${SYNC_PRESENT}" == 1 ]]; then
    if [[ "${IS_ROOT}" == 1 ]]; then
        rm -f "${SYSTEM_PLIST}" && say "Removed ${SYSTEM_PLIST#"${ROOT}"}"
        rm -f "${SYSTEM_DAEMON}" && say "Removed ${SYSTEM_DAEMON#"${ROOT}"}"
        if [[ "${APP_PRODUCT}" == "sync" ]]; then
            rm -rf "${APP}" && say "Removed /Applications/NodeSpace.app"
        fi
        if [[ "${HAS_RECEIPT}" == 1 ]]; then
            "${PKGUTIL}" --forget "${PKG_ID}" >/dev/null 2>&1 || warn "could not forget the package receipt ${PKG_ID}"
        fi
    else
        LEFT="the app, ${SYSTEM_DAEMON#"${ROOT}"}, ${SYSTEM_PLIST#"${ROOT}"} and the package receipt"
    fi
fi

say ""
if [[ "${SYNC_PRESENT}" == 0 ]]; then
    say "There is no NodeSpace Sync on this Mac, so nothing was removed."
    exit "${NOTHING_TO_REMOVE_EXIT}"
fi
if [[ -n "${LEFT}" ]]; then
    warn "not removed without administrator rights: ${LEFT}. Run this script again with sudo."
fi
say "Your databases and everything else under ~/.nodespace stay on this Mac, and /usr/local/bin/nodespace (the NodeSpace command) is unchanged."
say "Databases that were connected to NodeSpace Sync cannot be opened by the free NodeSpace until you reinstall NodeSpace Sync or export their content from it."
say "To go back to the free NodeSpace, download it from ${CORE_DOWNLOAD}"

[[ -z "${LEFT}" ]]
