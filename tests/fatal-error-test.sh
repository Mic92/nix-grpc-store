#!/bin/sh
# A fatal error reaches stderr, and so the journal, as plain text.
set -u
err=$(timeout 30 "$1" --idle-timeout x 2>&1 </dev/null >/dev/null)
code=$?
[ "$code" = 1 ] || { echo "exit $code, expected 1: $err"; exit 1; }
case $err in *"$(printf '\033')"*) echo "escape codes in: $err"; exit 1 ;; esac
case $err in *"--idle-timeout expects"*) ;; *) echo "not the expected error: $err"; exit 1 ;; esac
