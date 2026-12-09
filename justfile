# List the recipes.
default:
    @just --list

# Colocate a Jujutsu (jj 0.46 or newer) repository with the main git checkout. Safe to run again.
jj-init:
    #!/usr/bin/env bash
    set -euo pipefail
    version="$(jj --version | awk '{print $2}')"
    if ! printf '0.46.0\n%s\n' "${version%%-*}" | sort -V -C; then
        echo "jj $version is too old: colocated workspaces need jj 0.46 or newer" >&2
        exit 1
    fi
    # In a git worktree the common dir is the main checkout's .git, where jj belongs.
    common="$(git rev-parse --path-format=absolute --git-common-dir)"
    root="$(dirname "$common")"
    if [ -d "$root/.jj" ]; then
        echo "jj is already colocated in $root"
    else
        (cd "$root" && jj git init --colocate)
    fi
    default="$(git -C "$root" symbolic-ref --short refs/remotes/origin/HEAD 2>/dev/null || echo origin/main)"
    (cd "$root" && jj bookmark track "${default#origin/}@origin" 2>/dev/null || true)
