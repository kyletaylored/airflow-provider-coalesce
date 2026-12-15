#!/usr/bin/env bash
# Write a build's sdist and wheel, with their sizes, and twine check's result to the GitHub Actions job summary.
#   build_summary.sh TITLE TWINE_OUTCOME TWINE_OUTPUT_FILE
set -euo pipefail
title=$1 outcome=$2 output=$3
shopt -s nullglob
files=(dist/*)

{
  icon="❌"
  [ "$outcome" = success ] && [ "${#files[@]}" -gt 0 ] && icon="✅"
  echo "### $icon $title"
  echo
  if [ "${#files[@]}" -eq 0 ]; then
    echo "Nothing was built."
  else
    echo "| File | Size |"
    echo "| --- | --- |"
    for file in "${files[@]}"; do
      echo "| \`$(basename "$file")\` | $(numfmt --to=iec --suffix=B "$(stat -c %s "$file")") |"
    done
  fi
  echo
  case $outcome in
    success) echo "\`twine check --strict\` passed." ;;
    failure)
      echo "\`twine check --strict\` failed:"
      echo '```'
      head -n 50 "$output" 2>/dev/null || true
      echo '```'
      ;;
    *) echo "\`twine check --strict\` didn't run." ;;
  esac
} >>"$GITHUB_STEP_SUMMARY"
