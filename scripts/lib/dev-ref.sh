# Shared by the rig scripts that inject NODESPACED_SYNC_ACCESS_TOKEN (a dev/test shortcut
# that skips the browser sign-in). Source it, then call `ns_dev_ref`; it sets REF and URL
# from NS_SUPABASE_REF, which MUST name a NON-production Supabase project. There is no
# default, and the production project ref is refused here as the daemon refuses it too.
NS_PRODUCTION_REF="vorydxpabgkmikbhwdse"
ns_dev_ref() {
  REF="${NS_SUPABASE_REF:-}"
  if [ -z "$REF" ]; then
    echo "NS_SUPABASE_REF is not set: name a NON-production Supabase project ref (there is no default)" >&2
    return 1
  fi
  case "$(printf '%s' "$REF" | tr '[:upper:]' '[:lower:]')" in
    *"$NS_PRODUCTION_REF"*)
      echo "NS_SUPABASE_REF names the production project: the dev access token is never used against it" >&2
      return 1 ;;
  esac
  URL="https://$REF.supabase.co"
}
