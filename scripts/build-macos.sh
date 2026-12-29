#!/usr/bin/env bash
# 构建 macOS 桌面版（StrmCache.app + .dmg 安装包）
# 依赖：python3 + pip install -r requirements-desktop.txt pyinstaller
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PY="${PYTHON:-python3}"
if [ -x ".venv-desktop/bin/python" ] && [ -z "${PYTHON:-}" ]; then
  PY=".venv-desktop/bin/python"
fi

VERSION="$("$PY" -c "import re;print(re.search(r'APP_VERSION = \"([^\"]+)\"', open('app.py', encoding='utf-8').read()).group(1))")"
ARCH="$(uname -m)"

rm -rf build dist
"$PY" -m PyInstaller --noconfirm --clean desktop/strmcache.spec

STAGE="$(mktemp -d)"
cp -R "dist/StrmCache.app" "$STAGE/"
ln -s /Applications "$STAGE/Applications"
OUT="dist/StrmCache-${VERSION}-macOS-${ARCH}.dmg"
rm -f "$OUT"
hdiutil create -volname "StrmCache ${VERSION}" -srcfolder "$STAGE" -ov -format UDZO "$OUT" >/dev/null
rm -rf "$STAGE"
echo "==> 已生成 $OUT"
