#!/usr/bin/env bash
# Copyright 2025 The Aibrix Team.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Checks the default image tags in throwaway repositories. Never calls docker.
set -euo pipefail
makefile="$(cd "$(dirname "$0")/.." && pwd)/Makefile"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
unset GIT_COMMIT_HASH IMAGE_TAG IMG AIBRIX_CONTAINER_REGISTRY_NAMESPACE MAKEFLAGS MAKELEVEL
# A caller such as a git hook may export GIT_INDEX_FILE or GIT_DIR, which would point these checks at its repository.
# shellcheck disable=SC2046
unset $(git rev-parse --local-env-vars)

fail=0
report() { # name, problem (empty when the case passed)
  if [ -n "$2" ]; then echo "FAIL $1: $2"; fail=1; else echo "ok   $1"; fi
}

new_repo() { # directory name; leaves the shell inside a clean one-commit repository
  mkdir -p "$work/$1/config/manager" && cd "$work/$1"
  cp "$makefile" Makefile
  echo 'committed' > main.go
  echo 'committed' > 'with space.go'
  echo 'image: a' > config/manager/kustomization.yaml
  echo '*.log' > .gitignore
  git init -q .
  git add -A
  git -c user.name=t -c user.email=t@example.com -c maintenance.auto=false commit -qm init
}

# Prints the tag the build target hands to the container tool. Arguments go to make.
tag() { make -n docker-build-controller-manager "$@" 2>/dev/null | sed -n 's/.* -t [^ ]*:\([^ ]*\).*/\1/p'; }
# Everything in the repository except git's object for an empty file, which "git add --intent-to-add" may store.
state() { find . -type f ! -path '*/e6/9de29bb2d1d6434b8b29ae775ad8c2e48c5391' -exec cksum {} + | sort; find . -path ./.git -prune -o -print | sort; }

# name | change made after the commit | kind of tag expected
cases=(
  "clean tree|true|clean"
  "ignored file|echo x > build.log|clean"
  "touched, same content|touch -t 202001010000 main.go|clean"
  "manifest rewritten by build-installer|echo 'image: b' > config/manager/kustomization.yaml|clean"
  "same manifest staged|echo 'image: b' > config/manager/kustomization.yaml; git add -A|clean"
  "edit|echo 'edited-01' > main.go|dirty"
  "second edit of the same length|echo 'edited-02' > main.go|dirty"
  "edit as long as the committed text|echo 'COMMITTED' > main.go|dirty"
  "staged edit|echo 'edited-03' > main.go; git add main.go|dirty"
  "staged, then edited again|echo 'edited-03' > main.go; git add main.go; echo 'edited-04' > main.go|dirty"
  "deleted file|rm main.go|dirty"
  "mode change|chmod +x main.go|dirty"
  "edit in a name with a space|echo 'edited-05' > 'with space.go'|dirty"
  "untracked file|echo one > new.go|dirty"
  "untracked file, other content|echo two > new.go|dirty"
  "untracked name with space and quote|echo one > \"it's new.go\"|dirty"
  "empty untracked file|: > empty.go|dirty"
  "ignored file added by force|echo x > build.log; git add -f build.log|dirty"
  "directory link and a new file|ln -s config a-link; echo one > z.go|dirty"
  "directory link and other content|ln -s config a-link; echo two > z.go|dirty"
  "broken link|ln -s nowhere a-link|dirty"
  "binary file|printf 'a\\0b' > data.bin|dirty"
  "binary file, other content|printf 'a\\0c' > data.bin|dirty"
)
seen="$work/seen"; : > "$seen"
n=0
for entry in "${cases[@]}"; do
  IFS='|' read -r name change kind <<< "$entry"
  n=$((n + 1))
  new_repo "case$n"
  eval "$change"
  sha="$(git rev-parse HEAD)"
  before="$(state)"
  got="$(tag)"; again="$(tag)"
  problem=
  if [ "$kind" = clean ]; then
    [ "$got" = "$sha" ] || problem="tag is '$got', want the commit '$sha'"
  elif ! [[ "$got" =~ ^$sha-dirty-[0-9a-f]{12}$ ]]; then
    problem="tag is '$got', want '$sha-dirty-' and 12 hex digits"
  elif grep -qx -- "${got#"$sha"}" "$seen"; then
    problem="shares '${got#"$sha"}' with an earlier case"
  fi
  [ "$got" = "$again" ] || problem="tag changed from '$got' to '$again' with no edit"
  [ "$before" = "$(state)" ] || problem="working out the tag changed the repository"
  [ "$kind" = clean ] || echo "${got#"$sha"}" >> "$seen"
  report "$name" "$problem"
done

# The user's own values win, also on a dirty tree.
new_repo override; echo 'edited' > main.go
for var in GIT_COMMIT_HASH IMAGE_TAG; do
  got="$(tag "$var=v1") $(export "$var=v1"; tag)"
  report "own $var" "$([ "$got" = 'v1 v1' ] || echo "command line and environment give '$got', want 'v1 v1'")"
done

# A git failure on a dirty tree must not fall back to the clean tag.
new_repo unhashable; git init -q nested
got="$(tag)"
report "nested repository without commits" "$([[ "$got" == *-dirty-unknown ]] || echo "tag is '$got', want -dirty-unknown")"
new_repo hashfails; echo 'edited' > main.go
mkdir "$work/bin"
# shellcheck disable=SC2016
printf '#!/bin/sh\n[ "$1" != hash-object ] || exit 1\nexec "%s" "$@"\n' "$(command -v git)" > "$work/bin/git"
chmod +x "$work/bin/git"
got="$(PATH="$work/bin:$PATH" tag)"
report "git cannot hash the changes" "$([[ "$got" == *-dirty-unknown ]] || echo "tag is '$got', want -dirty-unknown")"

# The temporary index must not count as an untracked file.
new_repo tmpinside
got="$(TMPDIR="$PWD" tag)"
report "TMPDIR inside a clean checkout" "$([ "$got" = "$(git rev-parse HEAD)" ] || echo "tag is '$got', want the commit")"

# An unusable /tmp must not give every state of the tree the same tag.
new_repo notmp
mkdir "$work/notmp-bin"
# shellcheck disable=SC2016
printf '#!/bin/sh\ncase "$*" in *" /tmp/"*|/tmp/*) exit 1 ;; esac\nexec "%s" "$@"\n' "$(command -v mktemp)" > "$work/notmp-bin/mktemp"
chmod +x "$work/notmp-bin/mktemp"
sha="$(git rev-parse HEAD)"
got="$(PATH="$work/notmp-bin:$PATH" tag)"
report "clean checkout without /tmp" "$([ "$got" = "$sha" ] || echo "tag is '$got', want the commit")"
echo 'edited' > main.go
got="$(PATH="$work/notmp-bin:$PATH" tag)"
report "edit without /tmp" "$([[ "$got" =~ ^$sha-dirty-[0-9a-f]{12}$ ]] || echo "tag is '$got', want '$sha-dirty-' and 12 hex digits")"

new_repo readonlygit; chmod a-w .git
got="$(tag)"; chmod u+w .git
report "clean checkout with a read-only git directory" "$([ "$got" = "$(git rev-parse HEAD)" ] || echo "tag is '$got', want the commit")"

# The index lists every file name, so other users must not be able to read the copy.
new_repo private
mkdir "$work/private-bin"
# shellcheck disable=SC2016
printf '#!/bin/sh\n[ "$1" != add ] || ls -ld "$(dirname "$GIT_INDEX_FILE")" > "%s"\nexec "%s" "$@"\n' "$work/mode" "$(command -v git)" > "$work/private-bin/git"
chmod +x "$work/private-bin/git"
: > "$work/mode"
PATH="$work/private-bin:$PATH" tag > /dev/null
report "copy of the index is private" "$(grep -q '^drwx------' "$work/mode" || echo "its directory is '$(cut -c1-10 "$work/mode")', want drwx------")"

# One run builds and pushes every image under one tag, even if a file changes meanwhile.
new_repo onerun
cat > "$work/tool" <<EOF
#!/bin/sh
echo "\$@" >> "$work/calls"
echo "\$1 \$\$" >> main.go
EOF
chmod +x "$work/tool"
echo 'edited' > main.go
want="$(tag)"
make docker-build-all docker-push-all CONTAINER_TOOL="$work/tool" > /dev/null 2>&1
got="$(sed -n 's/^build .*-t \([^ ]*\) .*/build \1/p; /^push /p' "$work/calls" | grep -v ':nightly$' | sort || true)"
want="$(for op in build push; do
  for image in controller-manager gateway-plugins kvcache-watcher metadata-service runtime; do echo "$op aibrix/$image:$want"; done
done | sort)"
report "one tag for five builds and five pushes" "$(diff <(echo "$want") <(echo "$got") || true)"

# Outside a git checkout the tag stays empty, as before.
mkdir "$work/plain"; cd "$work/plain"; cp "$makefile" Makefile
got="$(GIT_CEILING_DIRECTORIES="$work" make -n docker-build-controller-manager 2>/dev/null | grep -oE -- '-t [^ ]+' | head -1)"
report "outside git" "$([ "$got" = "-t aibrix/controller-manager:" ] || echo "image is '$got'")"

exit "$fail"
