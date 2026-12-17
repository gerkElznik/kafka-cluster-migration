# shellcheck shell=bash
lab_line() {
  if [[ -t 1 && -z ${NO_COLOR:-} && ${TERM:-} != dumb ]]; then
    printf '\033[1;%sm%s\033[0m\n' "$1" "$2"
  else
    printf '%s\n' "$2"
  fi
}

lab_heading() { lab_line 36 "$1"; }
lab_note() { lab_line 33 "$1"; }
lab_success() { lab_line 32 "$1"; }
lab_pass() { lab_success "✅ PASS  $1"; }
fail() {
  lab_line 31 "❌ FAIL  $*" >&2
  exit 1
}
