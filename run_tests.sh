#!/usr/bin/env bash
# 一键复跑全部用例（仅依赖 Python 3.11+ 标准库）
set -euo pipefail
cd "$(dirname "$0")"
python3 -m unittest \
    tests.test_exact_amount \
    tests.test_concurrency \
    tests.test_batch_dispatch \
    tests.test_batch_http \
    tests.test_remittance \
    tests.test_remittance_http \
    tests.test_alerting \
    tests.test_alert_http -v
