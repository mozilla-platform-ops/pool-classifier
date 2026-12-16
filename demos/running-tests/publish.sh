#!/usr/bin/env bash
set -euo pipefail

demo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec quick deploy "$demo_dir/site" aerickson-pool-classifier-demo
