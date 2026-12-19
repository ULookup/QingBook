#!/usr/bin/env bash
# Fetch only the tools needed by this job. Never install into the host system.
set -euo pipefail
cd "$(dirname "$0")"
prefix=$(mktemp -d "${RUNNER_TEMP:-/tmp}/qingbook-tools.XXXXXXXX")
mkdir -p "$prefix/bin"
for tool in "$@"; do
  read -r _ digest url < <(awk -v tool="$tool" '$1==tool {print}' tools.lock)
  file="$prefix/${url##*/}"
  curl -fsSL --proto '=https' --retry 3 --connect-timeout 20 --max-time 180 "$url" -o "$file"
  echo "$digest  $file" | sha256sum -c -
  case $file in
    *.zip) unzip -q "$file" 'bin/*' 'include/*' -d "$prefix" ;;
    *.tar.gz|*.tar.xz)
      tar -xOf "$file" --wildcards --no-anchored "$tool" > "$prefix/bin/$tool"
      ;;
    *) cp "$file" "$prefix/bin/$tool" ;;
  esac
  chmod +x "$prefix/bin/$tool"
  test -s "$prefix/bin/$tool"
  rm -- "$file"
done
if [[ -n ${GITHUB_PATH:-} ]]; then
  echo "$prefix/bin" >> "$GITHUB_PATH"
else
  echo "Add $prefix/bin to PATH."
fi
