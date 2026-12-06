#!/usr/bin/env bash

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    echo "Run this script with: source bin/env.sh" >&2
    exit 1
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
env_file="${script_dir}/../.env"
if [[ ! -f "$env_file" ]]; then
    echo "Environment file not found: $env_file" >&2
    return 1
fi

set -a
source "$env_file"
source_status=$?
set +a
return "$source_status"
