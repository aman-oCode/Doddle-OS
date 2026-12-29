#!/usr/bin/env bash
set -euo pipefail
awslocal s3 mb s3://doddle-artifacts 2>/dev/null || true
