# Shared by the lineage backends' run.sh scripts: on GitHub Actions, setup output goes in collapsed groups.

# Start a collapsed group on GitHub Actions, or a heading elsewhere.
group() {
  if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::group::$1"; else echo "== $1"; fi
}

endgroup() {
  if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::endgroup::"; fi
}
