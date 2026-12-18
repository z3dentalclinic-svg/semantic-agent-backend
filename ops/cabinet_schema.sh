#!/usr/bin/env bash
# Схема таблиц кабинета (только структура, без данных).
set -uo pipefail
sqlite3 "file:/var/data/cabinet.sqlite?mode=ro" ".schema runs" ".schema run_ops" 2>&1 | head -40
