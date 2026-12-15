#!/bin/bash
# Uninstall NodeSpace Sync (ADR-084 section 6.1). Installed root-owned, outside the app bundle
# (which belongs to the person who installed it), at
# /Library/Application Support/NodeSpace/uninstall-sync.sh by build-sync-pkg.sh, for the app's
# "Uninstall NodeSpace Sync..." command, and runnable by hand:
#
#   sudo "/Library/Application Support/NodeSpace/uninstall-sync.sh"
#
# Never run a copy inside the app bundle as root: the person who owns the bundle can change it.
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
#     daemon binaries (the launcher /usr/local/bin/nodespaced and each user's
#     ~/.nodespace/bin/nodespaced), and
#     each user's ~/.nodespace/bin/nodespace when it is identical to the app's bundled CLI
#   - removes /Applications/NodeSpace.app only when it declares NodeSpaceProduct = sync, the
#     package receipt, and itself with its directory
#   - removes the package's symlinks into the bundle (/usr/local/bin/nodespace, the CLI, and
#     /usr/local/bin/nodespace-skill-installer and /usr/local/bin/skill, which `nodespace skill ...`
#     looks for beside it), only when they are symlinks into NodeSpace.app
#   - points the person to core's download
# What it never touches: a /usr/local/bin/nodespace that is not a symlink into NodeSpace.app, and everything under
# ~/.nodespace except the daemon's own runtime files (socket, lock) and the staged daemon
# binary. Databases, the registry, models and local-only AI chats stay.
#
# Each product removes only what it installed: a NodeSpace app of another product keeps its
# daemon and registration (a stale Sync receipt is then just forgotten); with no Sync app, receipt,
# daemon binary or registration there is nothing of Sync to remove and nothing is touched. Every step is idempotent, so running it again is safe.
#
# Exit status
#   0  Sync was found and everything was removed
#   1  Sync was found and a step failed or some of it was left (e.g. no administrator rights);
#      the output names each failing step and each leftover
#   3  there was nothing of Sync to remove: no Sync app, package receipt, daemon binary or
#      LaunchAgent registration (NOTHING_TO_REMOVE_EXIT below; the app reads it)
#
# Test seam (tests set these; the app and a person do not): NS_TEST_ROOT prefixes every system
# path, NS_TEST_BIN is searched first for the tools below, NS_TEST_USERS (one per line) lists the user
# homes to treat as the Mac's users.

# No `set -e`: every step is best effort and the exit status reports what was left.
set -uo pipefail
PATH="/usr/bin:/bin:/usr/sbin:/sbin"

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
# This script, where the package installs it (removed last; bash keeps reading the open file).
SELF_DIR="${ROOT}/Library/Application Support/NodeSpace"
SELF="${SELF_DIR}/uninstall-sync.sh"
INSTALL_STAMP="${SELF_DIR}/install-stamp"
INSTALL_UPDATE="${SELF_DIR}/install-update.sh"
# The package's symlinks into the app bundle besides the daemon's: the CLI, and the skill installer
# and skill it looks for beside itself.
BUNDLE_LINKS=("${ROOT}/usr/local/bin/nodespace" "${ROOT}/usr/local/bin/nodespace-skill-installer" "${ROOT}/usr/local/bin/skill")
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
# Is there anything of Sync on this Mac? Its app declares sync, or its receipt is recorded, or
# (the app having been moved to the Trash or removed by hand) its daemon binary or LaunchAgent
# registration is still in place. A NodeSpace app that declares another product (core's) with no
# Sync receipt means the daemon and registration belong to that product: they are left alone.
# ---------------------------------------------------------------------------
APP_PRODUCT=""
[[ -d "${APP}" ]] && APP_PRODUCT="$("${PLUTIL}" -extract NodeSpaceProduct raw -o - "${APP}/Contents/Info.plist" 2>/dev/null || true)"
HAS_RECEIPT=0
"${PKGUTIL}" --pkg-info "${PKG_ID}" >/dev/null 2>&1 && HAS_RECEIPT=1

# True when the path exists at all (a dangling symlink counts).
exists() { [[ -e "$1" || -L "$1" ]]; }

# Removes the package's symlinks into the bundle; a path that is not a symlink into NodeSpace.app
# (another install's real file or directory, or a link elsewhere) is never touched. readlink
# prints nothing for a path that is not a symlink.
remove_bundle_links() {
    local link target
    for link in "${BUNDLE_LINKS[@]}"; do
        target="$(readlink "${link}" 2>/dev/null || true)"
        [[ "${target}" == *NodeSpace.app/Contents/* ]] || continue
        remove_file "${link#"${ROOT}"}" "${link}"
    done
}

# True when the plist is Sync's registration: it runs a program named nodespaced.
is_sync_plist() {
    local program
    program="$("${PLUTIL}" -extract ProgramArguments.0 raw -o - "$1" 2>/dev/null || true)"
    [[ "${program:-}" == "/usr/local/bin/nodespaced" || "${program:-}" == */.nodespace/bin/nodespaced ]]
}

# Sync's daemon binaries and registrations still on this Mac (machine-wide and per user).
sync_leftovers_exist() {
    exists "${SYSTEM_DAEMON}" && return 0
    [[ -f "${SYSTEM_PLIST}" ]] && is_sync_plist "${SYSTEM_PLIST}" && return 0
    local home
    while IFS= read -r home; do
        [[ -n "${home}" ]] || continue
        exists "${home}/.nodespace/bin/nodespaced" && return 0
        [[ -f "${home}/Library/LaunchAgents/app.nodespace.daemon.plist" ]] \
            && is_sync_plist "${home}/Library/LaunchAgents/app.nodespace.daemon.plist" && return 0
    done < <(user_homes)
    return 1
}

SYNC_PRESENT=0
if [[ "${APP_PRODUCT}" == "sync" || "${HAS_RECEIPT}" == 1 ]]; then
    SYNC_PRESENT=1
elif [[ ! -d "${APP}" ]] && sync_leftovers_exist; then
    SYNC_PRESENT=1
fi
# The daemon, registrations and runtime files are Sync's to remove only when the app is Sync's or
# gone: with another product's app installed they belong to that product, even if a stale Sync
# receipt remains (then only the receipt is forgotten).
DAEMON_OURS=0
if [[ "${SYNC_PRESENT}" == 1 && ( ! -d "${APP}" || "${APP_PRODUCT}" == "sync" ) ]]; then
    DAEMON_OURS=1
fi
if [[ -d "${APP}" && "${APP_PRODUCT}" != "sync" && "${HAS_RECEIPT}" == 0 ]]; then
    say "The NodeSpace app on this Mac is not NodeSpace Sync, so its app, daemon and background service are left as they are."
fi

# Steps that failed, named for the closing report (a step that cannot be done must never read as
# a removal).
FAILED=()
fail_step() { FAILED+=("$1"); warn "could not $1"; }

# Removes one file; reports it removed, or names the step when rm failed. (The closing check
# below also looks at what is actually still there, whatever a step reported.)
remove_file() {
    local label="$1" path="$2"
    exists "${path}" || return 0
    if rm -f "${path}"; then
        say "Removed ${label}"
    else
        fail_step "remove ${label}"
    fi
}

# ---------------------------------------------------------------------------
# Stop the shared launchd job for every user (ignored when it is not loaded).
# ---------------------------------------------------------------------------
if [[ "${DAEMON_OURS}" == 1 ]]; then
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
if [[ "${SYNC_PRESENT}" == 1 ]]; then
    cleared=0
    if dump="$(as_user "${SECURITY}" dump-keychain 2>/dev/null)"; then
        services="$(printf '%s\n' "${dump}" \
            | grep -Eo '"svce"<blob>="nodespace\.tenant_[A-Za-z0-9_]+"' \
            | sed -e 's/^"svce"<blob>="//' -e 's/"$//' | sort -u || true)"
    else
        services=""
        fail_step "list the saved sign-ins in the keychain"
    fi
    for svc in ${services}; do
        guard=0
        while as_user "${SECURITY}" delete-generic-password -s "${svc}" >/dev/null 2>&1; do
            cleared=$((cleared + 1))
            guard=$((guard + 1))
            [[ "${guard}" -lt 100 ]] || break
        done
        # The loop ends on any failure: check the service is really empty.
        if as_user "${SECURITY}" find-generic-password -s "${svc}" >/dev/null 2>&1; then
            fail_step "clear the saved sign-ins of ${svc} from the keychain"
        fi
    done
    say "Cleared ${cleared} saved sign-in(s) from the keychain."
fi

# ---------------------------------------------------------------------------
# Per-user pieces: the user's own registration, the staged daemon binary, the runtime files.
# ---------------------------------------------------------------------------
if [[ "${DAEMON_OURS}" == 1 ]]; then
    while IFS= read -r home; do
        [[ -n "${home}" ]] || continue
        plist="${home}/Library/LaunchAgents/app.nodespace.daemon.plist"
        if [[ -f "${plist}" ]] && is_sync_plist "${plist}"; then
            remove_file "${plist}" "${plist}"
        fi
        remove_file "${home}/.nodespace/bin/nodespaced" "${home}/.nodespace/bin/nodespaced"
        # Earlier versions of the app put a plain copy of their bundled CLI there at launch. It goes
        # only when it is byte-for-byte the bundled one (proof this app made it); a CLI copy of any
        # other version, or one core's own app put there, stays.
        bundled_cli="${APP}/Contents/MacOS/nodespace"
        if [[ -f "${bundled_cli}" ]] && exists "${home}/.nodespace/bin/nodespace" \
            && cmp -s "${bundled_cli}" "${home}/.nodespace/bin/nodespace"; then
            remove_file "${home}/.nodespace/bin/nodespace" "${home}/.nodespace/bin/nodespace"
        fi
        rmdir "${home}/.nodespace/bin" 2>/dev/null || true
        remove_file "${home}/.nodespace/daemon.sock" "${home}/.nodespace/daemon.sock"
        remove_file "${home}/.nodespace/daemon.lock" "${home}/.nodespace/daemon.lock"
    done < <(user_homes)
fi

# ---------------------------------------------------------------------------
# Machine-wide pieces (administrator): registration, daemon binary, the app, the receipt.
# ---------------------------------------------------------------------------
LEFT=""
if [[ "${SYNC_PRESENT}" == 1 ]]; then
    if [[ "${IS_ROOT}" == 1 ]]; then
        if [[ "${DAEMON_OURS}" == 1 ]]; then
            if [[ -f "${SYSTEM_PLIST}" ]] && is_sync_plist "${SYSTEM_PLIST}"; then
                remove_file "${SYSTEM_PLIST#"${ROOT}"}" "${SYSTEM_PLIST}"
            fi
            remove_file "${SYSTEM_DAEMON#"${ROOT}"}" "${SYSTEM_DAEMON}"
            remove_bundle_links
        fi
        if [[ "${APP_PRODUCT}" == "sync" ]]; then
            if rm -rf "${APP}"; then
                say "Removed /Applications/NodeSpace.app"
            else
                fail_step "remove /Applications/NodeSpace.app"
            fi
        fi
        remove_file "${INSTALL_STAMP#"${ROOT}"}" "${INSTALL_STAMP}"
        remove_file "${INSTALL_UPDATE#"${ROOT}"}" "${INSTALL_UPDATE}"
        remove_file "${SELF#"${ROOT}"}" "${SELF}"
        rmdir "${SELF_DIR}" 2>/dev/null || true
        if [[ "${HAS_RECEIPT}" == 1 ]]; then
            if "${PKGUTIL}" --forget "${PKG_ID}" >/dev/null 2>&1 \
                && ! "${PKGUTIL}" --pkg-info "${PKG_ID}" >/dev/null 2>&1; then
                say "Forgot the package receipt ${PKG_ID}"
            else
                fail_step "forget the package receipt ${PKG_ID}"
            fi
        fi
    else
        # Without administrator rights the machine-wide pieces that exist are left.
        pieces=()
        [[ "${APP_PRODUCT}" == "sync" ]] && pieces+=("the app")
        if [[ "${DAEMON_OURS}" == 1 ]]; then
            exists "${SYSTEM_DAEMON}" && pieces+=("${SYSTEM_DAEMON#"${ROOT}"}")
            [[ -f "${SYSTEM_PLIST}" ]] && is_sync_plist "${SYSTEM_PLIST}" && pieces+=("${SYSTEM_PLIST#"${ROOT}"}")
        fi
        [[ "${HAS_RECEIPT}" == 1 ]] && pieces+=("the package receipt")
        if [[ ${#pieces[@]} -gt 0 ]]; then
            LEFT="$(IFS=,; printf '%s' "${pieces[*]}" | sed 's/,/, /g')"
        fi
    fi
fi

say ""
if [[ "${SYNC_PRESENT}" == 0 ]]; then
    say "There is no NodeSpace Sync on this Mac, so nothing was removed."
    exit "${NOTHING_TO_REMOVE_EXIT}"
fi

# Check what is actually still there, whatever each step reported.
if [[ "${IS_ROOT}" == 1 ]]; then
    [[ "${APP_PRODUCT}" != "sync" ]] || ! exists "${APP}" || LEFT="${LEFT:+${LEFT}, }the app"
    if [[ "${DAEMON_OURS}" == 1 ]]; then
        ! exists "${SYSTEM_DAEMON}" || LEFT="${LEFT:+${LEFT}, }${SYSTEM_DAEMON#"${ROOT}"}"
        if [[ -f "${SYSTEM_PLIST}" ]] && is_sync_plist "${SYSTEM_PLIST}"; then
            LEFT="${LEFT:+${LEFT}, }${SYSTEM_PLIST#"${ROOT}"}"
        fi
    fi
    [[ "${HAS_RECEIPT}" == 0 ]] || ! "${PKGUTIL}" --pkg-info "${PKG_ID}" >/dev/null 2>&1 || LEFT="${LEFT:+${LEFT}, }the package receipt"
fi
while [[ "${DAEMON_OURS}" == 1 ]] && IFS= read -r home; do
    [[ -n "${home}" ]] || continue
    ! exists "${home}/.nodespace/bin/nodespaced" || LEFT="${LEFT:+${LEFT}, }${home}/.nodespace/bin/nodespaced"
    plist="${home}/Library/LaunchAgents/app.nodespace.daemon.plist"
    if [[ -f "${plist}" ]] && is_sync_plist "${plist}"; then
        LEFT="${LEFT:+${LEFT}, }${plist}"
    fi
done < <(user_homes)

if [[ ${#FAILED[@]} -gt 0 || -n "${LEFT}" ]]; then
    if [[ ${#FAILED[@]} -gt 0 ]]; then
        warn "failed steps: $(IFS=';'; printf '%s' "${FAILED[*]}" | sed 's/;/; /g')."
    fi
    if [[ -n "${LEFT}" ]]; then
        if [[ "${IS_ROOT}" == 1 ]]; then
            warn "left on this Mac: ${LEFT}."
        else
            warn "not removed without administrator rights: ${LEFT}. Run this script again with sudo."
        fi
    fi
    warn "NodeSpace Sync was NOT completely removed."
    exit 1
fi
say "Your databases and everything else under ~/.nodespace stay on this Mac."
say "Databases that were connected to NodeSpace Sync cannot be opened by the free NodeSpace until you reinstall NodeSpace Sync or export their content from it."
say "To go back to the free NodeSpace, download it from ${CORE_DOWNLOAD}"
exit 0
