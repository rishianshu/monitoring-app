#!/bin/sh
set -eu

uname_s=$(uname -s 2>/dev/null || printf 'unknown')
uname_r=$(uname -r 2>/dev/null || printf 'unknown')
printf 'OS: %s %s\n' "$uname_s" "$uname_r"
printf 'PATH: %s\n' "$PATH"

print_version() {
  tool=$1
  label=$2
  if command -v "$tool" >/dev/null 2>&1; then
    version=$($tool --version 2>&1 | head -n 1)
    printf '%s: %s\n' "$label" "$version"
  else
    printf '%s: missing\n' "$label"
  fi
}

print_version make make
print_version rustc rustc
print_version node node
print_version duckdb duckdb
print_version jq jq
print_version yq yq
