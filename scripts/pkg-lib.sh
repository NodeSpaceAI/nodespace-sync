# shellcheck shell=bash
# Functions shared by build-sync-pkg.sh, build-sync-app.sh and their tests. Sourced, never run.
#
# Every function reports a problem on stderr and returns 1; none of them calls `exit`, and
# none relies on `set -e` (it is switched off inside a function that is called from a
# condition), so a caller must test the return status: `ns_x || exit 1`.
#
# bash 3.2 compatible (the macOS system bash): no mapfile, no associative arrays.

# The one host that serves sign-in, /token, /provision, the download page, the installer and
# GET /sync/latest-version (ADR-096 section 6). It is the default of SYNC_HOST.
NS_DEFAULT_SYNC_HOST="sync.nodespace.ai"

# A placeholder in a template: __NAME__.
NS_PLACEHOLDER_RE='__[A-Z][A-Z0-9_]*__'

# The shared launchd label and the daemon path of the Sync package (ADR-084 section 4).
NS_LAUNCHD_LABEL="app.nodespace.daemon"
NS_DAEMON_PATH="/usr/local/bin/nodespaced"

# ── Release configuration ──────────────────────────────────────────────────────────────────
# The three values that the package fixes into the launchd plist (ADR-096 section 6):
#   SYNC_SUPABASE_URL  the Supabase project URL, https only
#   SYNC_ANON_KEY      the project's publishable anon key (public by design; it is still never
#                      echoed by these functions)
#   SYNC_HOST          the Worker host, a bare host or host:port, never a URL; defaults to
#                      sync.nodespace.ai
# On success sets NS_SUPABASE_URL, NS_ANON_KEY and NS_HOST; on failure names every problem.
ns_resolve_release_config() {
    local url="${SYNC_SUPABASE_URL:-}" key="${SYNC_ANON_KEY:-}" host="${SYNC_HOST:-$NS_DEFAULT_SYNC_HOST}"
    local bare='^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]{1,5})?$'
    local bad=0

    if [ -z "$url" ]; then
        echo "error: SYNC_SUPABASE_URL is not set (the Supabase project URL, https://<ref>.supabase.co)" >&2
        bad=1
    elif [[ "$url" == http://* ]]; then
        echo "error: SYNC_SUPABASE_URL must use https:// (got an http:// URL)" >&2
        bad=1
    elif ! [[ "$url" =~ ^https://[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?(:[0-9]{1,5})?$ ]]; then
        echo "error: SYNC_SUPABASE_URL must be https://<host> with no path, query or credentials" >&2
        bad=1
    fi

    if [ -z "$key" ]; then
        echo "error: SYNC_ANON_KEY is not set (the project's publishable anon key)" >&2
        bad=1
    elif ! [[ "$key" =~ ^[A-Za-z0-9._-]+$ ]]; then
        echo "error: SYNC_ANON_KEY has characters a publishable key never contains" >&2
        bad=1
    fi

    if [ -z "$host" ]; then
        echo "error: SYNC_HOST is empty (unset it to use $NS_DEFAULT_SYNC_HOST)" >&2
        bad=1
    elif [[ "$host" == http://* ]]; then
        echo "error: SYNC_HOST must not be an http host (the Worker is https only)" >&2
        bad=1
    elif ! [[ "$host" =~ $bare ]]; then
        echo "error: SYNC_HOST must be a bare host or host:port, not a URL (no scheme, path or credentials)" >&2
        bad=1
    fi

    [ "$bad" = 0 ] || return 1
    NS_SUPABASE_URL="$url"
    NS_ANON_KEY="$key"
    NS_HOST="$host"
}

# Refuses a signing identity that is not a Developer ID certificate name of the right kind, and
# one whose team differs from APPLE_TEAM_ID (notarization rejects the mismatch after a long
# wait). Names the variable, never a secret: the identities are certificate names.
ns_check_identities() {
    local app="${APPLE_SIGNING_IDENTITY:-}" inst="${APPLE_INSTALLER_IDENTITY:-}" team="${APPLE_TEAM_ID:-}" bad=0 t
    local re='^Developer ID (Application|Installer): .+ \(([A-Z0-9]{10})\)$'
    if ! [[ "$app" =~ $re ]] || [ "${BASH_REMATCH[1]}" != Application ]; then
        echo "error: APPLE_SIGNING_IDENTITY must look like \"Developer ID Application: Name (TEAMID)\"" >&2; bad=1
    else
        t="${BASH_REMATCH[2]}"
        [ -z "$team" ] || [ "$t" = "$team" ] || { echo "error: APPLE_SIGNING_IDENTITY names a team that is not APPLE_TEAM_ID" >&2; bad=1; }
    fi
    if ! [[ "$inst" =~ $re ]] || [ "${BASH_REMATCH[1]}" != Installer ]; then
        echo "error: APPLE_INSTALLER_IDENTITY must look like \"Developer ID Installer: Name (TEAMID)\"" >&2; bad=1
    else
        t="${BASH_REMATCH[2]}"
        [ -z "$team" ] || [ "$t" = "$team" ] || { echo "error: APPLE_INSTALLER_IDENTITY names a team that is not APPLE_TEAM_ID" >&2; bad=1; }
    fi
    [ "$bad" = 0 ]
}

# Refuses an app bundle whose compiled-in update team is not the team the package is signed by.
# The app checks an update's signature against the team it was built with (build-sync-app.sh
# stamps it into the bundle as NodeSpaceReleaseTeam); the root step the package installs trusts
# the team of the signing identity. If they differ, no update would ever install on a person's
# Mac, so the build fails here instead. `$2` is empty only for a dry run with no team (nothing
# to compare).
ns_check_release_team() {
    local app="$1" team="$2" v
    [ -n "$team" ] || return 0
    v="$(ns_plist_value "$app" NodeSpaceReleaseTeam)"
    [ -n "$v" ] || { echo "error: $app declares no NodeSpaceReleaseTeam; it was built without NODESPACE_RELEASE_TEAM_ID (scripts/build-sync-app.sh)" >&2; return 1; }
    [ "$v" = "$team" ] || { echo "error: $app updates only from team '$v', but the package is signed by team '$team'; rebuild the app with NODESPACE_RELEASE_TEAM_ID=$team" >&2; return 1; }
}

# ── Templates ──────────────────────────────────────────────────────────────────────────────
# Escapes a value for XML text.
ns_xml_escape() {
    local v="$1"
    v="${v//&/&amp;}"
    v="${v//</&lt;}"
    v="${v//>/&gt;}"
    v="${v//\"/&quot;}"
    v="${v//\'/&apos;}"
    printf '%s' "$v"
}

# Fails when a file still contains a __PLACEHOLDER__.
ns_assert_no_placeholders() {
    local f left
    for f in "$@"; do
        left="$(grep -Eo "$NS_PLACEHOLDER_RE" "$f" 2>/dev/null | sort -u | tr '\n' ' ')"
        if [ -n "$left" ]; then
            echo "error: $f still contains placeholders: $left" >&2
            return 1
        fi
    done
}

# ns_render_template <template> <output> NAME=value ...
# Replaces every __NAME__ with the value, literally (no regex or escape processing of the
# value), then fails if any placeholder of any name is left. The values are written as given:
# escape them first (ns_xml_escape) for an XML template.
ns_render_template() {
    local template="$1" out="$2" pair name tmp
    shift 2
    [ -f "$template" ] || { echo "error: template not found: $template" >&2; return 1; }
    tmp="$(mktemp "${out}.XXXXXX")" || return 1
    cp "$template" "$tmp" || return 1
    for pair in "$@"; do
        name="${pair%%=*}"
        NS_RT_KEY="__${name}__" NS_RT_VAL="${pair#*=}" awk '
            BEGIN { k = ENVIRON["NS_RT_KEY"]; v = ENVIRON["NS_RT_VAL"] }
            { line = $0; res = ""
              while ((i = index(line, k)) > 0) { res = res substr(line, 1, i - 1) v; line = substr(line, i + length(k)) }
              print res line }' "$tmp" > "$tmp.next" || { rm -f "$tmp" "$tmp.next"; return 1; }
        mv "$tmp.next" "$tmp" || { rm -f "$tmp" "$tmp.next"; return 1; }
    done
    mv "$tmp" "$out" || return 1
    if ! ns_assert_no_placeholders "$out"; then
        rm -f "$out"
        return 1
    fi
}

# Renders the LaunchAgent plist from the template with the validated release configuration
# (ns_resolve_release_config must have succeeded) and checks the result.
ns_render_daemon_plist() {
    local template="$1" out="$2"
    ns_render_template "$template" "$out" \
        "NODESPACED_SYNC_SUPABASE_URL=$(ns_xml_escape "$NS_SUPABASE_URL")" \
        "NODESPACED_SYNC_ANON_KEY=$(ns_xml_escape "$NS_ANON_KEY")" \
        "NODESPACED_SYNC_HOST=$(ns_xml_escape "$NS_HOST")" || return 1
    ns_check_daemon_plist "$out"
}

# Asserts the LaunchAgent plist is what ADR-084 section 3.2 and installer-distribution say:
# valid, the shared label, nodespaced --tray, KeepAlive { SuccessfulExit = false }, and the
# three environment variables present and non-empty (a package without them is a Sync app
# whose sync is permanently unavailable).
ns_check_daemon_plist() {
    local p="$1" v name
    /usr/bin/plutil -lint "$p" >/dev/null || { echo "error: $p is not a valid property list" >&2; return 1; }
    ns_assert_no_placeholders "$p" || return 1
    for name in NODESPACED_SYNC_SUPABASE_URL NODESPACED_SYNC_ANON_KEY NODESPACED_SYNC_HOST; do
        v="$(/usr/bin/plutil -extract "EnvironmentVariables.$name" raw -o - "$p" 2>/dev/null)" || v=""
        [ -n "$v" ] || { echo "error: $p: $name is missing or empty" >&2; return 1; }
    done
    v="$(/usr/bin/plutil -extract EnvironmentVariables.NODESPACED_SYNC_SUPABASE_URL raw -o - "$p")"
    [[ "$v" == https://* ]] || { echo "error: $p: NODESPACED_SYNC_SUPABASE_URL is not an https URL" >&2; return 1; }
    v="$(/usr/bin/plutil -extract EnvironmentVariables.NODESPACED_SYNC_HOST raw -o - "$p")"
    [[ "$v" != *://* && "$v" != */* ]] || { echo "error: $p: NODESPACED_SYNC_HOST is not a bare host" >&2; return 1; }
    v="$(/usr/bin/plutil -extract EnvironmentVariables.NODESPACE_UI_BINARY raw -o - "$p" 2>/dev/null)" || v=""
    [ "$v" = "/Applications/NodeSpace.app/Contents/MacOS/nodespace-sync-app" ] || { echo "error: $p: NODESPACE_UI_BINARY is '$v', expected the Sync app executable" >&2; return 1; }
    v="$(/usr/bin/plutil -extract Label raw -o - "$p" 2>/dev/null)" || v=""
    [ "$v" = "$NS_LAUNCHD_LABEL" ] || { echo "error: $p: Label is '$v', expected $NS_LAUNCHD_LABEL" >&2; return 1; }
    v="$(/usr/bin/plutil -extract ProgramArguments.0 raw -o - "$p" 2>/dev/null)" || v=""
    [ "$v" = "$NS_DAEMON_PATH" ] || { echo "error: $p: ProgramArguments[0] is '$v', expected $NS_DAEMON_PATH" >&2; return 1; }
    v="$(/usr/bin/plutil -extract ProgramArguments.1 raw -o - "$p" 2>/dev/null)" || v=""
    [ "$v" = "--tray" ] || { echo "error: $p: ProgramArguments[1] is '$v', expected --tray" >&2; return 1; }
    v="$(/usr/bin/plutil -extract KeepAlive.SuccessfulExit raw -o - "$p" 2>/dev/null)" || v=""
    [ "$v" = "false" ] || { echo "error: $p: KeepAlive must be { SuccessfulExit = false }" >&2; return 1; }
}

# ── Code signing ───────────────────────────────────────────────────────────────────────────
# The bundle's executables are found by content, not by path: Tauri puts an externalBin
# sidecar in Contents/MacOS, an extra resource in Contents/Resources, a library anywhere. A
# file is code to sign when its first four bytes are a Mach-O or universal magic number.
ns_is_macho() {
    local magic
    magic="$(od -An -tx1 -N4 "$1" 2>/dev/null | tr -d ' \n')"
    case "$magic" in
        feedface|feedfacf|cefaedfe|cffaedfe|cafebabe|bebafeca) return 0 ;;
    esac
    return 1
}

# Every Mach-O regular file under a directory, deepest first (the order to sign in: a nested
# object before the one that seals it). Symlinks are not followed.
ns_list_macho() {
    local root="$1" f
    find "$root" -type f ! -type l -print | while IFS= read -r f; do
        if ns_is_macho "$f"; then printf '%s\n' "$f"; fi
    done | awk '{ n = gsub("/", "/"); print n "\t" $0 }' | sort -rn | cut -f2-
}

# Nested bundles (helper apps, frameworks, XPC services), deepest first, root excluded.
ns_list_nested_bundles() {
    find "$1" -mindepth 1 -type d \( -name '*.app' -o -name '*.framework' -o -name '*.xpc' -o -name '*.appex' \) -print \
        | awk '{ n = gsub("/", "/"); print n "\t" $0 }' | sort -rn | cut -f2-
}

# Signs EVERY Mach-O in the bundle, wherever it lands, then each nested bundle, then the
# bundle itself, all with the hardened runtime and a secure timestamp (what notarization
# requires). `--deep` is not used: it does not apply those options to nested code.
ns_sign_bundle() {
    local root="$1" identity="$2" f
    while IFS= read -r f; do
        [ -n "$f" ] || continue
        codesign --force --options runtime --timestamp --sign "$identity" "$f" || { echo "error: signing failed: $f" >&2; return 1; }
    done < <(ns_list_macho "$root")
    while IFS= read -r f; do
        [ -n "$f" ] || continue
        codesign --force --options runtime --timestamp --sign "$identity" "$f" || { echo "error: signing failed: $f" >&2; return 1; }
    done < <(ns_list_nested_bundles "$root")
    case "$root" in
        *.app|*.framework|*.xpc|*.appex)
            codesign --force --options runtime --timestamp --sign "$identity" "$root" || { echo "error: signing failed: $root" >&2; return 1; }
            ;;
    esac
}

# Fails, naming every offender, unless each Mach-O in the bundle verifies and carries the
# hardened runtime, and the sealed bundle verifies as a whole. Run it after signing: it is
# the check that nothing executable was missed.
ns_assert_all_signed() {
    local root="$1" f bad=0 n=0 info
    while IFS= read -r f; do
        [ -n "$f" ] || continue
        n=$((n + 1))
        if ! codesign --verify --strict "$f" >/dev/null 2>&1; then
            echo "error: not signed (or signature invalid): $f" >&2
            bad=1
            continue
        fi
        info="$(codesign -d --verbose=2 "$f" 2>&1 || true)"
        if ! printf '%s\n' "$info" | grep -Eq 'flags=.*runtime'; then
            echo "error: signed without the hardened runtime: $f" >&2
            bad=1
        fi
    done < <(ns_list_macho "$root")
    [ "$n" -gt 0 ] || { echo "error: no executable found under $root" >&2; return 1; }
    case "$root" in
        *.app|*.framework|*.xpc|*.appex)
            if ! codesign --verify --deep --strict "$root" >/dev/null 2>&1; then
                echo "error: the sealed bundle does not verify: $root" >&2
                bad=1
            fi
            ;;
    esac
    [ "$bad" = 0 ]
}

# Apple Silicon only (ADR-084 section 8): fails when any Mach-O carries an x86_64 slice.
# A file lipo cannot read is skipped; the file names it could not read are not an error here.
ns_assert_arm64_only() {
    local root="$1" f archs bad=0
    while IFS= read -r f; do
        [ -n "$f" ] || continue
        archs="$(lipo -archs "$f" 2>/dev/null || true)"
        case " $archs " in
            *" x86_64 "*|*" i386 "*) echo "error: not Apple-Silicon only ($archs): $f" >&2; bad=1 ;;
        esac
    done < <(ns_list_macho "$root")
    [ "$bad" = 0 ]
}

# Prints the install stamp (see build-sync-pkg.sh): the install scripts in <scripts>, then each
# entry of the bill of materials <bom> outside Applications/NodeSpace.app with its mode, owner and
# content read from the payload <root> (extended-attribute records left out). Sorted,
# tab-separated, LC_ALL=C. Fails on an entry the
# payload does not hold as the bill of materials says.
ns_install_stamp() {
    local scripts="$1" root="$2" bom="$3" name path mode uid gid link content sha listing
    listing="$(/usr/bin/lsbom -p fmugl "$bom")" || { echo "error: cannot read $bom" >&2; return 1; }
    {
        for name in $(cd "$scripts" && LC_ALL=C ls); do
            [ -f "$scripts/$name" ] || continue
            sha="$(/usr/bin/shasum -a 256 "$scripts/$name" | awk '{print $1}')" || return 1
            printf 'script\t%s\t%s\n' "$name" "$sha"
        done
        while IFS=$'\t' read -r path mode uid gid link; do
            [ -n "$path" ] || continue
            path="${path#./}"
            case "$path" in
                .|Applications/NodeSpace.app|Applications/NodeSpace.app/*) continue ;;
                "Library/Application Support/NodeSpace/install-stamp") continue ;;
                # pkgbuild's AppleDouble record of a file's extended attributes (a build machine's
                # own, such as com.apple.provenance), not a file the payload puts anywhere.
                ._*|*/._*) continue ;;
            esac
            case "$mode" in
                4*) [ -d "$root/$path" ] && [ ! -L "$root/$path" ] || { echo "error: $path is not a directory in the payload" >&2; return 1; }
                    content="dir" ;;
                12*) [ -L "$root/$path" ] && [ "$(readlink "$root/$path")" = "$link" ] || { echo "error: $path is not the link the bill of materials records" >&2; return 1; }
                    content="link:$link" ;;
                10*) [ -f "$root/$path" ] && [ ! -L "$root/$path" ] || { echo "error: $path is not a file in the payload" >&2; return 1; }
                    sha="$(/usr/bin/shasum -a 256 "$root/$path" | awk '{print $1}')" || return 1
                    content="sha256:$sha" ;;
                *) echo "error: $path has a type the stamp does not record ($mode)" >&2; return 1 ;;
            esac
            printf 'entry\t%s\t%s\t%s\t%s\t%s\n' "$path" "$mode" "$uid" "$gid" "$content"
        done <<< "$listing"
    } | LC_ALL=C sort
    [ "${PIPESTATUS[0]}" = 0 ]
}

# What /usr/local/bin holds: relative symlinks into the app bundle, never copies, so the bundle is
# the one place the installed code lives and replacing the bundle replaces all of it (an update
# swaps the bundle; nothing outside it needs administrator rights). The links are:
#   nodespaced                 Contents/MacOS/nodespaced, what the LaunchAgent runs
#   nodespace                  Contents/MacOS/nodespace, the CLI
#   nodespace-skill-installer  Contents/MacOS/nodespace-skill-installer
#   skill                      Contents/Resources/resources/skill
# `nodespace skill ...` resolves the running executable's directory and wants
# `nodespace-skill-installer` and a `skill/` directory (with SKILL.md) in it; the links give it the
# installed app's own installer and skill, and nothing is added to the sealed app.
#   ns_link_bundle_tools <app bundle> <bin dir in the payload> <the app, relative to the bin dir>
# (the last is ../../../Applications/NodeSpace.app for /usr/local/bin and /Applications).
ns_link_bundle_tools() {
    local app="$1" bindir="$2" rel="$3" name
    for name in nodespaced nodespace nodespace-skill-installer; do
        [ -x "$app/Contents/MacOS/$name" ] || { echo "error: $app has no executable Contents/MacOS/$name" >&2; return 1; }
    done
    [ -f "$app/Contents/Resources/resources/skill/SKILL.md" ] || { echo "error: $app has no Contents/Resources/resources/skill/SKILL.md (the CLI's skill commands need it)" >&2; return 1; }
    # The daemon is not linked: /usr/local/bin/nodespaced is the root-owned launcher
    # (pkg-resources/nodespaced-launcher), which runs it only for the bundle's owner.
    for name in nodespace nodespace-skill-installer; do
        ln -sfn "$rel/Contents/MacOS/$name" "$bindir/$name" || return 1
    done
    ln -sfn "$rel/Contents/Resources/resources/skill" "$bindir/skill" || return 1
}

# ── Bundle facts ───────────────────────────────────────────────────────────────────────────
# Reads one key of a bundle's Info.plist (empty when absent).
ns_plist_value() {
    /usr/bin/plutil -extract "$2" raw -o - "$1/Contents/Info.plist" 2>/dev/null || true
}

# The embedding model a release ships, and the smallest size it can be (the placeholder a debug
# build stages is a few bytes; release.yml checks the built bundle with ns_check_bundled_model).
NS_MODEL_FILE="nomic-embed-text-v1.5.Q8_0.gguf"
NS_MODEL_MIN_BYTES=100000000

# ns_require_model_in <dir> <label>: the model file must exist under <dir> and be large enough to
# be the model, not the debug placeholder.
ns_require_model_in() {
    local dir="$1" label="$2" model size
    model="$(find "$dir" -name "$NS_MODEL_FILE" -type f -print -quit 2>/dev/null || true)"
    [ -n "$model" ] || { echo "error: $label has no embedding model ($NS_MODEL_FILE under $dir); a release must ship it" >&2; return 1; }
    size="$(wc -c < "$model" | tr -d ' ')"
    [ "$size" -gt "$NS_MODEL_MIN_BYTES" ] || { echo "error: $model is $size bytes, too small to be the embedding model (a placeholder?)" >&2; return 1; }
}

# ns_check_bundled_model <app>: the built bundle carries the real embedding model.
ns_check_bundled_model() {
    ns_require_model_in "$1" "the app bundle $1"
}

# ns_stage_model_dir <models-dir> <profile>: the bundler fails on core's resources/models glob
# when nothing matches it. A debug build with no model stages a placeholder marker (the app then
# finds no model); a release build must have the real model staged and fails otherwise.
ns_stage_model_dir() {
    local dir="$1" profile="$2"
    mkdir -p "$dir"
    if [ "$profile" = release ]; then
        ns_require_model_in "$dir" "the staged models directory" || return 1
        rm -f "$dir/NO-MODEL-STAGED.txt"
        return 0
    fi
    if [ -z "$(find "$dir" -type f ! -name NO-MODEL-STAGED.txt -print -quit)" ]; then
        echo "no embedding model staged: this local build has none" > "$dir/NO-MODEL-STAGED.txt"
    else
        rm -f "$dir/NO-MODEL-STAGED.txt"
    fi
}

# Checks the app bundle declares what the installer assumes (ADR-084 section 5): product
# `sync`, the bundle identifier core's app has, the core version this Sync is built on, and
# the Sync release version.
ns_check_app_bundle() {
    local app="$1" version="$2" v
    [ -d "$app" ] || { echo "error: app bundle not found: $app" >&2; return 1; }
    [ -f "$app/Contents/Info.plist" ] || { echo "error: $app has no Contents/Info.plist" >&2; return 1; }
    v="$(ns_plist_value "$app" NodeSpaceProduct)"
    [ "$v" = "sync" ] || { echo "error: $app declares NodeSpaceProduct '${v:-none}', expected 'sync'" >&2; return 1; }
    v="$(ns_plist_value "$app" CFBundleIdentifier)"
    [ "$v" = "com.nodespace.desktop" ] || { echo "error: $app has bundle identifier '${v:-none}', expected com.nodespace.desktop" >&2; return 1; }
    v="$(ns_plist_value "$app" NodeSpaceCoreVersion)"
    [[ "$v" =~ ^[0-9]+(\.[0-9]+){1,3}$ ]] || { echo "error: $app declares NodeSpaceCoreVersion '${v:-none}', expected a release version like 0.3.4" >&2; return 1; }
    v="$(ns_plist_value "$app" CFBundleShortVersionString)"
    [ "$v" = "$version" ] || { echo "error: $app is version '${v:-none}', the package is $version" >&2; return 1; }
}
