#!/usr/bin/env bash
# 交付前一键核对: 语法编译 + 进程内端到端自测(75 项断言, 含回包背压 T8)。
# 用法: bash scripts/check.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1/2 Python 语法编译 =="
python3 -m py_compile app/*.py scripts/selftest.py
echo "compile OK"

echo "== 2/2 进程内端到端自测 =="
# 若本机已有占用 15050/15020 的验证栈, 可用环境变量换端口:
# SELFTEST_SLAVE_PORT=16050 SELFTEST_GW_PORT=16020 bash scripts/check.sh
exec python3 -u scripts/selftest.py inproc
