import 'base.just'

svg := "$(" + ls-files + " '*.svg' | " + on-disk + ")"

# ------------------------------------ All -------------------------------------

# Format every source
[group('all')]
fmt: fmt-nix fmt-rust fmt-python fmt-latex fmt-js fmt-toml fmt-yaml fmt-markdown fmt-svg

# Report formatting drift in every source, changing nothing
[group('all')]
fmt-check: fmt-check-nix fmt-check-rust fmt-check-python fmt-check-latex fmt-check-js fmt-check-toml fmt-check-yaml fmt-check-svg

# ------------------------------------ SVG -------------------------------------

# svgo reads its options from svgo.config.mjs, producing deterministic
# pretty-formatted SVGs.
#
# Format the SVG files
[group('svg')]
[script]
fmt-svg:
  files={{ svg }}
  [ -n "$files" ] || exit 0
  {{ enter }}
  svgo_each() {
    local f
    for f in $files; do
      svgo --quiet --config svgo.config.mjs --input "$f" --output "$f" || return
    done
  }
  step svgo svgo_each

# Report SVG formatting drift as a diff, changing nothing
[group('svg')]
[script]
fmt-check-svg:
  files={{ svg }}
  [ -n "$files" ] || exit 0
  {{ enter }}
  svgo_check_each() {
    local f s=0
    for f in $files; do
      if ! svgo --quiet --config svgo.config.mjs --input "$f" --output - | diff -u --label "$f" --label "$f (formatted)" "$f" -; then
        s=1
      fi
    done
    return $s
  }
  step 'svgo --check' svgo_check_each
