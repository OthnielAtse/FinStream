#!/usr/bin/env bash

set -Eeuo pipefail

PROJECT_ROOT="$(git rev-parse --show-toplevel)"
cd "$PROJECT_ROOT"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

success() {
    echo -e "${GREEN}PASS${NC} $1"
}

fail() {
    echo -e "${RED}FAIL${NC} $1"
    exit 1
}

section() {
    echo ""
    echo "========== $1 =========="
}

# 1. Check required commands
section "DEPENDENCIES"

for cmd in ruff pytest databricks; do
    command -v "$cmd" >/dev/null 2>&1 || {
        fail "$cmd is not installed or unavailable in PATH."
    }
done

success "Required tools available"

# 2. Check remote synchronization
section "REMOTE SYNCHRONIZATION"

BRANCH="$(git branch --show-current)"

if [[ -z "$BRANCH" ]]; then
    fail "Unable to determine current branch."
fi

UPSTREAM="$(git rev-parse --abbrev-ref --symbolic-full-name '@{u}' 2>/dev/null || true)"

if [[ -n "$UPSTREAM" ]]; then
    REMOTE="${UPSTREAM%%/*}"
    REMOTE_BRANCH="${UPSTREAM#*/}"

    git fetch --quiet "$REMOTE" \
        "+refs/heads/$REMOTE_BRANCH:refs/remotes/$UPSTREAM" \
        || fail "Unable to fetch remote changes."

    if ! git merge-base --is-ancestor "$UPSTREAM" HEAD; then
        fail "Remote branch contains commits not integrated locally.

Run:
git pull --rebase $REMOTE $REMOTE_BRANCH"
    fi

    success "Branch synchronized with $UPSTREAM"
else
    echo -e "${YELLOW}WARNING${NC} No upstream configured."
fi

# 3. Check staged changes
section "GIT VALIDATION"

git diff --cached --check \
    || fail "Git diff check failed."

success "Git diff check"

# 4. Code quality
section "CODE QUALITY"

ruff check . \
    || fail "Ruff lint failed."

success "Ruff lint"

ruff format --check . \
    || fail "Ruff formatting failed."

success "Ruff format"

# 5. Unit tests
section "UNIT TESTS"

pytest tests/ -v \
    || fail "Unit tests failed."

success "Pytest"

# 6. Databricks bundle validation
section "DATABRICKS VALIDATION"

databricks bundle validate -t dev -p FINSTREAM_DEV \
    || fail "Databricks Bundle dev validation failed."

databricks bundle validate -t prod -p FINSTREAM_PROD \
    || fail "Databricks Bundle prod validation failed."

success "Databricks Bundle validation"

echo ""
echo -e "${GREEN}ALL CHECKS PASSED${NC}"
echo "Commit allowed."