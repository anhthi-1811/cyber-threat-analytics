#!/usr/bin/env bash
# Tải bộ Parquet BigFlow-NIDS V2 (Mendeley Data, CC BY 4.0), kiểm tra checksum,
# giải nén file cần dùng vào data/raw/bigflow/ rồi xoá file zip.
#   bash scripts/get_bigflow_sample.sh                  # mặc định: part_0, part_1, part_10
#   bash scripts/get_bigflow_sample.sh merged_part_5.parquet
#   bash scripts/get_bigflow_sample.sh --all             # đủ 67 file cho Batch full
set -euo pipefail

URL="https://data.mendeley.com/public-files/datasets/nv729tbdgz/files/2e5f4f53-1e01-4f5c-9407-6cd8c714bfae/file_downloaded"
SHA256="8912f5ad3d0c429ffd0da1d4d0d8a3a05e9b34f327cf20935f0935c570b40bf8"
DEST="data/raw/bigflow"
ZIP="/tmp/BigFlow-NIDS-V2-Merged-Parquet.zip"

EXTRACT_ALL=0
if [ "$#" -eq 1 ] && [ "$1" = "--all" ]; then
  EXTRACT_ALL=1
  FILES=()
elif [ "$#" -gt 0 ]; then
  FILES=("$@")
else
  FILES=(merged_part_0.parquet merged_part_1.parquet merged_part_10.parquet)
fi

mkdir -p "$DEST"
if [ ! -f "$ZIP" ]; then
  echo ">> Đang tải file zip (~2,6 GB)..."
  curl -L --fail --retry 3 -o "$ZIP" "$URL"
fi
echo ">> Kiểm tra checksum..."
echo "$SHA256  $ZIP" | sha256sum -c -

if [ "$EXTRACT_ALL" -eq 1 ]; then
  mapfile -t ENTRIES < <(unzip -Z1 "$ZIP" | grep -E '(^|/)merged_part_[0-9]+\.parquet$' | sort -V)
  if [ "${#ENTRIES[@]}" -ne 67 ]; then
    echo "!! Kỳ vọng 67 file Parquet, tìm thấy ${#ENTRIES[@]} trong archive" >&2
    exit 1
  fi
  for i in $(seq 0 66); do
    expected="merged_part_${i}.parquet"
    if ! printf '%s\n' "${ENTRIES[@]}" | grep -qE "(^|/)${expected//./\\.}$"; then
      echo "!! Archive thiếu $expected" >&2
      exit 1
    fi
  done
  for entry in "${ENTRIES[@]}"; do
    echo ">> Giải nén $entry"
    unzip -j -o "$ZIP" "$entry" -d "$DEST" >/dev/null
  done
else
  for f in "${FILES[@]}"; do
    entry=$(unzip -Z1 "$ZIP" | grep -E "(^|/)${f//./\\.}$" | head -n1 || true)
    if [ -z "$entry" ]; then echo "!! Không thấy $f trong file zip"; exit 1; fi
    echo ">> Giải nén $entry"
    unzip -j -o "$ZIP" "$entry" -d "$DEST" >/dev/null
  done
fi

rm -f "$ZIP"
echo ">> Xong. Dữ liệu trong $DEST:"
ls -lh "$DEST"
