#!/usr/bin/env bash
# Build a version-stamped pike runtime from this checkout, install it into ~/.t3,
# and switch the local t3code.service (and optionally the desktop AppImage) to it.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
T3_HOME="${T3CODE_HOME:-$HOME/.t3}"
RUNTIME_VERSIONS="$T3_HOME/runtime/versions"
APPIMAGE_DST="$HOME/.local/share/t3code/T3-Code.AppImage"
UNIT_FILE="$HOME/.config/systemd/user/t3code.service"
STATE_FILE="$T3_HOME/runtime/service-state.json"
CLI_LINK="$HOME/.local/bin/t3"
RELEASE_DIR="$REPO_DIR/release"
HEALTH_URL="${T3_SWITCH_HEALTH_URL:-http://127.0.0.1:3773/}"

WITH_DESKTOP=0
SKIP_BUILD=0
ASSUME_YES=0
NEW_VER=""

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Builds a pike release versioned <apps/server base>-pike.<yyyymmdd>.<n>, installs
the CLI runtime, and switches t3code.service to it without losing pairing state.

Options:
  --with-desktop   Also build and replace the desktop AppImage (needed for web/desktop UI changes).
  --skip-build     Reuse existing artifacts in release/ (requires --version).
  --version <ver>  Override the auto-generated version.
  -y, --yes        Skip the confirmation prompt before restarting the service.
  -h, --help       Show this help.
EOF
}

while (($#)); do
  case "$1" in
    --with-desktop) WITH_DESKTOP=1 ;;
    --skip-build) SKIP_BUILD=1 ;;
    --version)
      [[ $# -ge 2 ]] || { echo "--version requires a value" >&2; exit 2; }
      NEW_VER="$2"
      shift
      ;;
    -y|--yes) ASSUME_YES=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
  shift
done

if [[ "$SKIP_BUILD" == "1" && -z "$NEW_VER" ]]; then
  echo "--skip-build requires --version <ver>" >&2
  exit 2
fi

if [[ -z "$NEW_VER" ]]; then
  BASE_VER="$(node -p "require('$REPO_DIR/apps/server/package.json').version")"
  DATE_STAMP="$(date +%Y%m%d)"
  PREFIX="${BASE_VER}-pike.${DATE_STAMP}."
  MAX_SEQ=0
  for candidate in "$RELEASE_DIR"/t3-"$PREFIX"*-linux-x64.tar.gz "$RUNTIME_VERSIONS/$PREFIX"*; do
    [[ -e "$candidate" ]] || continue
    seq_part="$(basename "$candidate")"
    seq_part="${seq_part#t3-}"
    seq_part="${seq_part%-linux-x64.tar.gz}"
    seq_part="${seq_part#"$PREFIX"}"
    if [[ "$seq_part" =~ ^[0-9]+$ ]] && ((10#$seq_part > MAX_SEQ)); then
      MAX_SEQ=$((10#$seq_part))
    fi
  done
  NEW_VER="${PREFIX}$((MAX_SEQ + 1))"
fi

if [[ ! "$NEW_VER" =~ ^[0-9]+\.[0-9]+\.[0-9]+-[0-9A-Za-z.-]+$ ]]; then
  echo "Invalid pike version: $NEW_VER" >&2
  exit 2
fi

TARBALL_SRC="$RELEASE_DIR/t3-$NEW_VER-linux-x64.tar.gz"
APPIMAGE_SRC="$RELEASE_DIR/T3-Code-$NEW_VER-x86_64.AppImage"
RUNTIME_DIR="$RUNTIME_VERSIONS/$NEW_VER"
STAGING_DIR="$RUNTIME_VERSIONS/.staging-$NEW_VER"

echo "==> Target version: $NEW_VER (repo: $REPO_DIR)"

if [[ "$SKIP_BUILD" == "0" ]]; then
  BACKUP_DIR="$(mktemp -d)"
  RELEASE_FILES=(
    apps/server/package.json
    apps/desktop/package.json
    apps/web/package.json
    packages/contracts/package.json
  )
  restore_manifests() {
    for rel in "${RELEASE_FILES[@]}"; do
      if [[ -f "$BACKUP_DIR/$rel" ]]; then
        cp "$BACKUP_DIR/$rel" "$REPO_DIR/$rel"
      fi
    done
    rm -rf "$BACKUP_DIR"
    if [[ -n "${SHIM_DIR:-}" ]]; then
      rm -rf "$SHIM_DIR"
    fi
  }
  trap restore_manifests EXIT

  for rel in "${RELEASE_FILES[@]}"; do
    mkdir -p "$BACKUP_DIR/$(dirname "$rel")"
    cp "$REPO_DIR/$rel" "$BACKUP_DIR/$rel"
  done

  cd "$REPO_DIR"
  export APP_VERSION="$NEW_VER"
  echo "==> Aligning release package versions to $NEW_VER"
  node scripts/update-release-package-versions.ts "$NEW_VER"

  echo "==> Building web + server + electron bundles"
  vp run build:desktop:bundle

  echo "==> Building CLI single executable"
  node apps/server/scripts/cli.ts build-exe --target linux-x64

  echo "==> Building resource monitor"
  vp run build:resource-monitor
  mkdir -p apps/server/dist/resource-monitor
  cp native/resource-monitor/target/release/t3-resource-monitor apps/server/dist/resource-monitor/
  chmod +x apps/server/dist/resource-monitor/t3-resource-monitor

  # build-cli-archive.ts records the libatomic package owner via dpkg-query, which Arch lacks.
  if ! command -v dpkg-query >/dev/null 2>&1; then
    SHIM_DIR="$(mktemp -d)"
    LIBATOMIC_VER="$(pacman -Q gcc-libs 2>/dev/null | awk '{print $2}' || true)"
    LIBATOMIC_VER="${LIBATOMIC_VER:-15.2.0-1}"
    cat > "$SHIM_DIR/dpkg-query" <<EOF
#!/usr/bin/env bash
if [[ "\${1:-}" == "-S" ]]; then
  echo "gcc-libs: \${2:-/usr/lib/libatomic.so.1}"
elif [[ "\${1:-}" == "-W" ]]; then
  echo "$LIBATOMIC_VER gcc-libs $LIBATOMIC_VER"
else
  exit 1
fi
EOF
    chmod +x "$SHIM_DIR/dpkg-query"
    export PATH="$SHIM_DIR:$PATH"
  fi

  echo "==> Building CLI archive"
  node scripts/build-cli-archive.ts \
    --platform linux \
    --arch x64 \
    --version "$NEW_VER" \
    --output-dir release

  if [[ "$WITH_DESKTOP" == "1" ]]; then
    echo "==> Building desktop AppImage"
    T3CODE_DESKTOP_VERSION="$NEW_VER" vp run dist:desktop:linux
  fi

  restore_manifests
  trap - EXIT
fi

for f in "$TARBALL_SRC" "$UNIT_FILE"; do
  if [[ ! -f "$f" ]]; then
    echo "Missing required file: $f" >&2
    exit 1
  fi
done
if [[ "$WITH_DESKTOP" == "1" && ! -f "$APPIMAGE_SRC" ]]; then
  echo "Missing required file: $APPIMAGE_SRC" >&2
  exit 1
fi

echo "==> Staging runtime $NEW_VER"
rm -rf "$STAGING_DIR"
mkdir -p "$STAGING_DIR"
tar -xzf "$TARBALL_SRC" -C "$STAGING_DIR" --strip-components=1
chmod +x "$STAGING_DIR/t3"
BUILT_VERSION="$("$STAGING_DIR/t3" --version)"
if [[ "$BUILT_VERSION" != *"$NEW_VER"* ]]; then
  echo "Built binary reports '$BUILT_VERSION', expected '$NEW_VER'. Aborting before touching the live service." >&2
  exit 1
fi
printf '%s\n' "$NEW_VER" > "$STAGING_DIR/.install-complete"
echo "==> Verified binary version: $BUILT_VERSION"

if [[ "$WITH_DESKTOP" == "1" ]]; then
  mkdir -p "$(dirname "$APPIMAGE_DST")"
  cp "$APPIMAGE_SRC" "$APPIMAGE_DST.new"
  chmod +x "$APPIMAGE_DST.new"
fi

if [[ "$ASSUME_YES" == "0" ]]; then
  echo
  echo "Ready to switch active runtime and restart t3code.service."
  echo "Any running agent turn (including one inside T3 Code) will be interrupted."
  read -r -p "Continue? [y/N] " answer
  if [[ "${answer,,}" != "y" ]]; then
    echo "Aborted before restarting the service. Staged files were kept."
    exit 0
  fi
fi

echo "==> Backing up service state and systemd unit"
[[ -f "$STATE_FILE" ]] && cp "$STATE_FILE" "$STATE_FILE.bak-$NEW_VER"
cp "$UNIT_FILE" "$UNIT_FILE.bak-$NEW_VER"

echo "==> Stopping t3code.service"
systemctl --user stop t3code.service || true

echo "==> Activating $NEW_VER"
rm -rf "$RUNTIME_DIR"
mv "$STAGING_DIR" "$RUNTIME_DIR"
if [[ "$WITH_DESKTOP" == "1" ]]; then
  mv -f "$APPIMAGE_DST.new" "$APPIMAGE_DST"
fi

PROTOCOL="$(node -e 'try{console.log(JSON.parse(require("fs").readFileSync(process.argv[1],"utf8")).protocol||4)}catch{console.log(4)}' "$STATE_FILE")"
cat > "$STATE_FILE" <<EOF
{
  "protocol": $PROTOCOL,
  "activeVersion": "$NEW_VER"
}
EOF
sed -i -E "s|^ExecStart=.*$|ExecStart=$RUNTIME_DIR/t3 __service-launcher|" "$UNIT_FILE"
cat > "$CLI_LINK" <<EOF
#!/bin/sh
exec '$RUNTIME_DIR/t3' "\$@"
EOF
chmod +x "$CLI_LINK"

echo "==> Starting t3code.service"
systemctl --user daemon-reload
systemctl --user reset-failed t3code.service || true
systemctl --user start t3code.service

echo "==> Waiting for HTTP 200 on $HEALTH_URL"
for _ in $(seq 1 30); do
  if [[ "$(curl -s -o /dev/null -w '%{http_code}' "$HEALTH_URL" || true)" == "200" ]]; then
    echo "Service is up and running $NEW_VER."
    systemctl --user status t3code.service --no-pager | head -n 8
    if [[ "$WITH_DESKTOP" == "1" ]]; then
      echo
      echo "Done. Relaunch the T3 Code desktop window to load the new AppImage."
    else
      echo
      echo "Done. Existing desktop client will reconnect automatically (use --with-desktop after web/desktop UI changes)."
    fi
    exit 0
  fi
  sleep 1
done

echo "Service did not respond with HTTP 200 within 30s. Check: systemctl --user status t3code.service" >&2
exit 1
