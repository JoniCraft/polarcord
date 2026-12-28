#!/usr/bin/env bash
# Собирает универсальное приложение Polarcord.app (Apple Silicon и Intel).
# Запускать на macOS: bash scripts/build-macos.sh
set -euo pipefail
cd "$(dirname "$0")/.."

[ "$(uname)" = "Darwin" ] || { echo "Этот скрипт работает только на macOS" >&2; exit 1; }

# Пустая переменная не должна встраиваться в программу как настройка.
for v in POLARCORD_SERVER POLARCORD_PASSWORD POLARCORD_PORT POLARCORD_MS_CLIENT_ID; do
  [ -n "${!v:-}" ] || unset "$v"
done

export MACOSX_DEPLOYMENT_TARGET=11.0
TARGETS=(aarch64-apple-darwin x86_64-apple-darwin)
rustup target add "${TARGETS[@]}"
for t in "${TARGETS[@]}"; do
  cargo build --release --locked --target "$t" -p polarcord-client
done

VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' client/Cargo.toml | head -n1)
OUT=target/macos
APP="$OUT/Polarcord.app"
rm -rf "$OUT"
mkdir -p "$APP/Contents/MacOS"
lipo -create -output "$APP/Contents/MacOS/polarcord-client" \
  target/aarch64-apple-darwin/release/polarcord-client \
  target/x86_64-apple-darwin/release/polarcord-client

cat > "$APP/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>Polarcord</string>
  <key>CFBundleIdentifier</key><string>io.github.polarcord.client</string>
  <key>CFBundleExecutable</key><string>polarcord-client</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>$VERSION</string>
  <key>CFBundleVersion</key><string>$VERSION</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>NSHighResolutionCapable</key><true/>
</dict>
</plist>
PLIST

# Локальная подпись (без сертификата Apple): без неё приложение не запустится на Apple Silicon.
codesign --force --sign - "$APP"
# ditto сохраняет права на запуск и структуру .app.
ditto -c -k --keepParent "$APP" "$OUT/Polarcord-macos.zip"
echo "Готово: $APP и $OUT/Polarcord-macos.zip"
