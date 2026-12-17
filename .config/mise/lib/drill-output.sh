# shellcheck shell=bash
drill_line() {
  if [[ -t 1 && -z ${NO_COLOR:-} && ${TERM:-} != dumb ]]; then
    printf '\033[1;%sm%s\033[0m\n' "$1" "$2"
  else
    printf '%s\n' "$2"
  fi
}

drill_heading() { drill_line 36 "$1"; }
drill_note() { drill_line 33 "$1"; }
drill_pass() { drill_line 32 "✅ PASS  $1"; }
drill_fail() {
  drill_line 31 "❌ FAIL  $1" >&2
  exit 1
}
