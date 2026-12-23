#!/usr/bin/env bash
# The Go API changes since the last release (compiler plan 0056, F3):
# apidiff of each Go module of the repository against its last tag. An
# incompatible change fails unless a commit since the tag says why with a
# line "Breaks-API: <why>" — behind a framework flag it would not break.
#
#   ci/api-diff.sh [module-dir ...]     the root module by default
#
# The old version is built from its tag as released (GOWORK=off); the new
# one as the checkout builds (a go.work of local checkouts that holds it is
# used).
set -euo pipefail
apidiff=$(command -v apidiff || true)
if [ -z "$apidiff" ]; then
	GOBIN=${TMPDIR:-/tmp}/reasonr-apidiff go install golang.org/x/exp/cmd/apidiff@v0.0.0-20261218190411-d2ce13eaf1d9
	apidiff=${TMPDIR:-/tmp}/reasonr-apidiff/apidiff
fi
[ $# -gt 0 ] || set -- .
root=$(git rev-parse --show-toplevel)
fail=0
for dir in "$@"; do
	prefix=""
	[ "$dir" = . ] || prefix="$dir/"
	if ! tag=$(git describe --tags --abbrev=0 --match "${prefix}v[0-9]*" --exclude '*-rc.*' 2>/dev/null); then
		echo "$dir: no release yet"
		continue
	fi
	mod=$(cd "$root/$dir" && GOWORK=off go list -m)
	tmp=$(mktemp -d)
	git -C "$root" worktree add -q --detach "$tmp/old" "$tag"
	old=$(cd "$tmp/old/$dir" && GOWORK=off go list -m)
	if [ "$old" != "$mod" ]; then
		# The module moved (github.com/reasonr-lang, compiler plan 0062):
		# every name differs across the move; the release's plan compares
		# the APIs across it.
		echo "$mod: moved from $old since $tag, no API diff across the move"
		git -C "$root" worktree remove --force "$tmp/old"
		rm -rf "$tmp"
		continue
	fi
	(cd "$tmp/old/$dir" && GOWORK=off GOFLAGS=-mod=mod "$apidiff" -m -w "$tmp/old.api" "$mod")
	work=${GOWORK:-}
	if ! (cd "$root/$dir" && go list -m 2>/dev/null | grep -qx "$mod"); then
		work=off # a go.work that does not hold this module
	fi
	(cd "$root/$dir" && GOWORK=$work "$apidiff" -m -w "$tmp/new.api" "$mod")
	git -C "$root" worktree remove --force "$tmp/old"
	changes=$("$apidiff" -m "$tmp/old.api" "$tmp/new.api")
	breaking=$("$apidiff" -m -incompatible "$tmp/old.api" "$tmp/new.api")
	rm -rf "$tmp"
	if [ -z "$changes" ]; then
		echo "$mod: no API change since $tag"
		continue
	fi
	echo "$mod: the API changes since $tag:"
	echo "$changes" | sed 's/^/  /'
	if [ -n "$breaking" ]; then
		if git -C "$root" log --format=%B "$tag..HEAD" | grep -q '^Breaks-API:'; then
			echo "$mod: incompatible, accepted (Breaks-API: in a commit since $tag)"
		else
			echo "$mod: INCOMPATIBLE: ship it behind a framework flag, or say why in a commit (Breaks-API: <why>)"
			fail=1
		fi
	fi
done
exit $fail
