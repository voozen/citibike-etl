#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

if [ ! -d ".venv" ]; then
    python3 -m venv .venv
fi

.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements-lock.txt

if [ ! -f ".env" ] && [ -f ".env.example" ]; then
    cp .env.example .env
    echo "Utworzono plik .env na podstawie .env.example – uzupełnij w nim CITIBIKE_ATLAS_URI."
fi

echo "Środowisko gotowe. Sprawdź konfigurację poleceniem: ./.venv/bin/python main.py doctor"
