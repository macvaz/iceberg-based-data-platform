#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: bin/generate-data.sh NUMBER_OF_FILES VALID_RECORDS WRONG_RECORDS DATE

Generates Module I fixed-width files for entities 0001 through N, with at most
six jobs running at once. VALID_RECORDS is passed to generate-fixed-width's
--records option (complete operation groups).
EOF
}

if [[ $# -ne 4 ]]; then
  usage >&2
  exit 2
fi

number_of_files=$1
valid_records=$2
wrong_records=$3
file_date=$4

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

project_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export project_root valid_records wrong_records file_date

{
  for ((index = 1; index <= number_of_files; index++)); do
    printf '%s\n' "$index"
  done
} | xargs -P 6 -I '{}' bash -c '
  entity=$(printf "%04d" "$1")
  cd "$project_root"
  uv run --package jobs jobs generate-fixed-width \
    --module I \
    --entity "$entity" \
    --records "$valid_records" \
    --wrong-records "$wrong_records" \
    --date "$file_date"
' _ '{}'
