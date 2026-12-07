#!/usr/bin/env bash
set -euo pipefail

root=$(git rev-parse --show-toplevel)
revision=$(git rev-parse HEAD)
cd "$1"

assets=()
for platform in aarch64-apple-darwin x86_64-unknown-linux-gnu; do
  runner="redsuite-runner-$RELEASE_TAG-$platform"
  archive="$runner.tar.gz"
  sha256sum "$archive" | cmp "$archive.sha256" -
  tar -xOf "$archive" "$runner/manifest.json" |
    jq -e --arg revision "$revision" --arg platform "$platform" \
      '.kind == "runner" and .revision == $revision and .platform == $platform'
  tar -xOf "$archive" "$runner/components.toml" | cmp "$root/shared/components.toml" -
  tar -tf "$archive" | grep -Fx "$runner/bin/redsuite"
  assets+=("$archive" "$archive.sha256")
done

ref="refs/tags/$RELEASE_TAG"
remote_ref=$(git ls-remote origin "$ref")
if [[ -z "$remote_ref" ]]; then
  git -c user.name=github-actions -c user.email=github-actions@users.noreply.github.com \
    tag -a "$RELEASE_TAG" "$revision" -m "RedSuite $RELEASE_TAG"
  git push origin "$ref"
fi
git fetch --no-tags origin "$ref"
[[ "$(git rev-parse 'FETCH_HEAD^{commit}')" == "$revision" ]] ||
  { echo "$ref points to a different revision" >&2; exit 1; }

if ! gh release view "$RELEASE_TAG" >/dev/null 2>&1; then
  notes=(--generate-notes)
  if [[ -n "$RELEASE_NOTES" ]]; then
    notes=(--notes "$RELEASE_NOTES")
  fi
  gh release create "$RELEASE_TAG" --verify-tag --draft --title "$RELEASE_TAG" "${notes[@]}"
fi

draft=$(gh release view "$RELEASE_TAG" --json isDraft --jq .isDraft)
if [[ "$draft" == true ]]; then
  gh release upload "$RELEASE_TAG" "${assets[@]}" --clobber
fi

expected=$(sha256sum "${assets[@]}" | LC_ALL=C sort)
uploaded=$(gh release view "$RELEASE_TAG" --json assets |
  jq -r '.assets[] | select(.state == "uploaded") | "\(.digest | sub("^sha256:"; ""))  \(.name)"' |
  LC_ALL=C sort)
[[ "$uploaded" == "$expected" ]] ||
  { echo 'Published asset names or hashes do not match the build' >&2; exit 1; }

if [[ "$draft" == true ]]; then
  gh release edit "$RELEASE_TAG" --draft=false --latest
fi
gh release view "$RELEASE_TAG" --json isDraft,isPrerelease,url |
  jq -er 'select(.isDraft == false and .isPrerelease == false) | .url'
