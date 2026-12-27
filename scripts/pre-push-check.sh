#!/usr/bin/env bash

set -Eeuo pipefail

# Se placer à la racine du projet
PROJECT_ROOT="$(git rev-parse --show-toplevel)"
cd "$PROJECT_ROOT"

echo "======================================"
echo " FinStream - Local Pre-Push Checks"
echo "======================================"

run_check() {
    local description="$1"
    shift

    echo ""
    echo ">>> $description"

    if "$@"; then
        echo "PASS: $description"
    else
        echo "FAIL: $description"
        exit 1
    fi
}

# 1. Vérification des modifications Git
run_check "Git diff check (unstaged)" git diff --check
run_check "Git diff check (staged)" git diff --cached --check

# 2. Qualité du code Python
run_check "Ruff lint" ruff check .

# 3. Formatage Python
run_check "Ruff format" ruff format --check .

# 4. Tests unitaires
run_check "Pytest" pytest tests/ -v

# 5. Validation Databricks Asset Bundle
run_check "Databricks Bundle validation (DEV)" databricks bundle validate -t dev -p FINSTREAM_DEV
run_check "Databricks Bundle validation (PROD)" databricks bundle validate -t prod -p FINSTREAM_PROD

echo ""
echo "======================================"
echo " SUCCESS: All checks passed!"
echo " You can safely proceed with your push."
echo "======================================"