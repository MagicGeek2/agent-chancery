#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PKG_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_CONFIG="release"
INSTALL_TO_APPS=0
INSTALL_DIR="/Applications"
SKIP_ACTOOL=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --debug) BUILD_CONFIG="debug"; shift ;;
    --release) BUILD_CONFIG="release"; shift ;;
    --install) INSTALL_TO_APPS=1; shift ;;
    --skip-actool) SKIP_ACTOOL=1; shift ;;
    --install-dir)
      if [[ $# -lt 2 ]]; then
        echo "Missing path after --install-dir" >&2
        exit 2
      fi
      INSTALL_TO_APPS=1
      INSTALL_DIR="$2"
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      echo "Usage: $0 [--release|--debug] [--install] [--install-dir <DIR>] [--skip-actool]" >&2
      exit 2
      ;;
  esac
done

TMP_CACHE_ROOT="/tmp/chancery-swift-build-cache"
MODCACHE="${TMP_CACHE_ROOT}/modcache"
mkdir -p "${MODCACHE}" "${TMP_CACHE_ROOT}/cache" "${TMP_CACHE_ROOT}/cfg" "${TMP_CACHE_ROOT}/sec"

export CLANG_MODULE_CACHE_PATH="${MODCACHE}"
export SWIFTPM_MODULECACHE_OVERRIDE="${MODCACHE}"

echo "[1/4] Building ChanceryMenuBar (${BUILD_CONFIG})..."
swift build \
  --package-path "${PKG_DIR}" \
  --configuration "${BUILD_CONFIG}" \
  --disable-sandbox \
  --cache-path "${TMP_CACHE_ROOT}/cache" \
  --config-path "${TMP_CACHE_ROOT}/cfg" \
  --security-path "${TMP_CACHE_ROOT}/sec" \
  -Xswiftc -module-cache-path -Xswiftc "${MODCACHE}"

BIN_DIR="$(swift build \
  --package-path "${PKG_DIR}" \
  --configuration "${BUILD_CONFIG}" \
  --disable-sandbox \
  --cache-path "${TMP_CACHE_ROOT}/cache" \
  --config-path "${TMP_CACHE_ROOT}/cfg" \
  --security-path "${TMP_CACHE_ROOT}/sec" \
  -Xswiftc -module-cache-path -Xswiftc "${MODCACHE}" \
  --show-bin-path)"

BIN_PATH="${BIN_DIR}/ChanceryMenuBar"
if [[ ! -x "${BIN_PATH}" ]]; then
  echo "Expected compiled executable not found at ${BIN_PATH}" >&2
  exit 1
fi

APP_BUNDLE="${PKG_DIR}/dist/ChanceryMenuBar.app"
CONTENTS="${APP_BUNDLE}/Contents"
MACOS_DIR="${CONTENTS}/MacOS"
RESOURCES_DIR="${CONTENTS}/Resources"

echo "[2/4] Assembling macOS .app bundle..."
rm -rf "${APP_BUNDLE}"
mkdir -p "${MACOS_DIR}" "${RESOURCES_DIR}"
cp "${BIN_PATH}" "${MACOS_DIR}/ChanceryMenuBar"
chmod 0755 "${MACOS_DIR}/ChanceryMenuBar"
if [[ -d "${PKG_DIR}/Sources/ChanceryMenuBar/Resources/Icons" ]]; then
  cp -R "${PKG_DIR}/Sources/ChanceryMenuBar/Resources/Icons" "${RESOURCES_DIR}/Icons"
fi

cat > "${CONTENTS}/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>zh_CN</string>
  <key>CFBundleDisplayName</key>
  <string>机枢院</string>
  <key>CFBundleExecutable</key>
  <string>ChanceryMenuBar</string>
  <key>CFBundleIconFile</key>
  <string>AppIcon</string>
  <key>CFBundleIconName</key>
  <string>AppIcon</string>
  <key>CFBundleIdentifier</key>
  <string>com.agentchancery.menubar</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>ChanceryMenuBar</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>0.4.0</string>
  <key>CFBundleVersion</key>
  <string>8</string>
  <key>LSMinimumSystemVersion</key>
  <string>14.0</string>
  <key>LSUIElement</key>
  <true/>
  <key>NSHighResolutionCapable</key>
  <true/>
</dict>
</plist>
PLIST

plutil -lint "${CONTENTS}/Info.plist" >/dev/null

ICON_BUNDLE="${PKG_DIR}/Resources/AppIcon.icon"
ICON_PNG="${ICON_BUNDLE}/Assets/ChanceryAstrolabe.png"

echo "[3/4] Compiling macOS native app icon..."
ACTOOL_OK=0
if [[ "${SKIP_ACTOOL}" -eq 0 && -d "${ICON_BUNDLE}" ]] && xcrun --find actool >/dev/null 2>&1; then
  if xcrun actool "${ICON_BUNDLE}" \
    --compile "${RESOURCES_DIR}" \
    --platform macosx \
    --minimum-deployment-target 14.0 \
    --app-icon AppIcon \
    --target-device mac \
    --output-partial-info-plist "${TMP_CACHE_ROOT}/icon-partial.plist" \
    --output-format human-readable-text >/dev/null 2>&1; then
    ACTOOL_OK=1
    echo "Compiled native macOS 26 Liquid Glass Assets.car + AppIcon.icns via actool."
  else
    echo "Note: actool unavailable in current environment; falling back to classic squircle AppIcon.icns."
  fi
fi

if [[ "${ACTOOL_OK}" -eq 0 || ! -f "${RESOURCES_DIR}/AppIcon.icns" ]]; then
  if [[ -f "${ICON_PNG}" ]]; then
    swift -module-cache-path "${MODCACHE}" "${SCRIPT_DIR}/make_icon.swift" "${RESOURCES_DIR}/AppIcon.icns" "${ICON_PNG}"
  else
    swift -module-cache-path "${MODCACHE}" "${SCRIPT_DIR}/make_icon.swift" "${RESOURCES_DIR}/AppIcon.icns"
  fi
fi

echo "[4/4] Ad-hoc signing ChanceryMenuBar.app..."
codesign --force --deep --sign - "${APP_BUNDLE}"
codesign --verify --deep --strict "${APP_BUNDLE}"

echo "Built ready-to-launch bundle: ${APP_BUNDLE}"

if [[ "${INSTALL_TO_APPS}" -eq 1 ]]; then
  TARGET="${INSTALL_DIR}/ChanceryMenuBar.app"
  mkdir -p "${INSTALL_DIR}"
  rm -rf "${TARGET}"
  cp -R "${APP_BUNDLE}" "${TARGET}"
  codesign --verify --deep --strict "${TARGET}"
  touch "${TARGET}"
  echo "Installed to: ${TARGET}"
fi
