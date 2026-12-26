#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: bin/generate-data.sh MODULE_ID NUMBER_OF_FILES VALID_RECORDS WRONG_RECORDS DATE

Generates fixed-width files for MODULE_ID and entities 0001 through N, with at
most six jobs running at once. VALID_RECORDS is passed to
generate-fixed-width's --records option (complete operation groups).
EOF
}

if [[ $# -ne 5 ]]; then
  usage >&2
  exit 2
fi

module_id=$1
number_of_files=$2
valid_records=$3
wrong_records=$4
file_date=$5

for value_name in number_of_files valid_records wrong_records; do
  value=${!value_name}
  if [[ ! $value =~ ^[0-9]+$ ]]; then
    echo "Error: $value_name must be a non-negative integer." >&2
    exit 2
  fi
done

# Entity identifiers are limited to four characters by generate-fixed-width.
if [[ ${#number_of_files} -gt 4 ]]; then
  echo "Error: NUMBER_OF_FILES must be between 1 and 9999." >&2
  exit 2
fi
number_of_files=$((10#$number_of_files))
if (( number_of_files < 1 || number_of_files > 9999 )); then
  echo "Error: NUMBER_OF_FILES must be between 1 and 9999." >&2
  exit 2
fi

if [[ ! $file_date =~ ^[0-9]{8}$ ]]; then
  echo "Error: DATE must use YYYYMMDD format." >&2
  exit 2
fi
if [[ -z $module_id ]]; then
  echo "Error: MODULE_ID must not be empty." >&2
  exit 2
fi

project_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export project_root valid_records wrong_records file_date module_id

{
  for ((index = 1; index <= number_of_files; index++)); do
    printf '%s\n' "$index"
  done
} | xargs -P 6 -I '{}' bash -c '
  entity=$(printf "%04d" "$1")
  cd "$project_root"
  uv run --package jobs jobs generate-fixed-width \
    --module "$module_id" \
    --entity "$entity" \
    --records "$valid_records" \
    --wrong-records "$wrong_records" \
    --date "$file_date"
' _ '{}'
