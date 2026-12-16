#!/usr/bin/env bash
# One-shot deploy: pull, build, restart pm2.
#
# Use this instead of `pm2 restart api-node` when you want to be sure
# dist/ is rebuilt. The ecosystem.config.js setup auto-builds via the
# prestart hook, but if you're running pm2 directly on dist/index.js
# (e.g. created with `pm2 start dist/index.js`) you NEED the explicit
# build before restart.
#
# Usage (from anywhere):
#   bash /var/www/nswpsn/backends/node/scripts/deploy.sh
#
# Or via npm:
#   cd /var/www/nswpsn/backends/node && npm run deploy

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NODE_DIR="$(dirname "$SCRIPT_DIR")"
REPO_ROOT="$(cd "$NODE_DIR/../.." && pwd)"

echo "[deploy] repo: $REPO_ROOT"
echo "[deploy] node: $NODE_DIR"

cd "$REPO_ROOT"
# `npm install` (below) rewrites package-lock.json every deploy, leaving the
# working tree dirty and making the NEXT `git pull --ff-only` abort with
# "local changes would be overwritten". Discard that auto-generated drift
# before pulling — the committed lockfile is authoritative and npm install
# re-resolves it anyway. Scoped to the lockfile so real edits are untouched.
git checkout -- backends/node/package-lock.json 2>/dev/null || true
echo "[deploy] git pull…"
# Fingerprint THIS script before the pull. bash reads a script lazily, by byte
# offset — so when the pull rewrites deploy.sh underneath a running deploy, the
# rest of this run either executes the old buffered content or resumes at a
# shifted offset in the new file. Either way the newly-pulled steps are skipped
# silently, and the deploy looks like it succeeded.
#
# This has bitten twice: a new agent build block was added and the deploy that
# pulled it did not run it, so the binaries were only built on the NEXT deploy.
_SELF="$SCRIPT_DIR/deploy.sh"
_BEFORE="$(sha256sum "$_SELF" 2>/dev/null | awk '{print $1}' || true)"

git pull --ff-only

# If the pull changed this script, re-exec the new one so the rest of the
# deploy is the version that was just pulled. DEPLOY_REEXEC guards against a
# loop: the second run's pull is a no-op, so the hash cannot change again, but
# the flag makes that guarantee explicit rather than assumed.
_AFTER="$(sha256sum "$_SELF" 2>/dev/null | awk '{print $1}' || true)"
if [ -n "$_BEFORE" ] && [ -n "$_AFTER" ] && [ "$_BEFORE" != "$_AFTER" ] && [ -z "${DEPLOY_REEXEC:-}" ]; then
  echo "[deploy] deploy.sh changed in this pull — re-running the updated script…"
  DEPLOY_REEXEC=1 exec bash "$_SELF" "$@"
fi

cd "$NODE_DIR"
# Install any newly-added deps from package.json so the build can find
# them. Includes dev deps because tsc + @types are dev-scoped and the
# prestart hook runs `tsc`. `npm ci` would be stricter but bails out on
# any node_modules drift, which is too brittle for a one-shot deploy.
echo "[deploy] npm install…"
npm install --no-audit --no-fund

# Playwright pins a specific Chromium revision per release. When the playwright
# package is bumped (e.g. a dependabot update), the OLD browser stays on disk,
# so chromium.launch() fails and the headless-browser workers go not-ready —
# /api/marinetraffic/vessels then returns 503 (and centralwatch breaks too).
# Reinstall the matching Chromium on every deploy; idempotent + fast when it's
# already current. Non-fatal so a browser hiccup doesn't abort the whole deploy.
echo "[deploy] playwright install chromium…"
npx playwright install chromium || echo "[deploy] WARNING: playwright chromium install failed — marinetraffic/centralwatch browser may not start"

# The Wire's video pipeline (watermark burn-in + bitrate normalisation + EXIF
# strip + poster) shells out to the ffmpeg binary that `ffmpeg-static` unpacks
# during npm install. Surface a broken/missing install HERE rather than at the
# first video upload — without it, videos are silently served exactly as
# uploaded. Non-fatal: everything else still works.
FFMPEG_BIN="$(node -e 'try{const m=require("ffmpeg-static");process.stdout.write(String((typeof m==="string"?m:m&&m.default)||""))}catch(e){}' 2>/dev/null || true)"
if [ -n "$FFMPEG_BIN" ] && [ -x "$FFMPEG_BIN" ]; then
  echo "[deploy] ffmpeg: $("$FFMPEG_BIN" -version 2>/dev/null | head -1)"
else
  echo "[deploy] WARNING: ffmpeg-static unusable — Wire videos will be served un-transcoded (no watermark, no bitrate normalisation)"
fi

echo "[deploy] npm run build…"
npm run build

# Build the node-agent binaries into the webroot downloads dir so volunteers
# fetch the latest agent (see NODE_DOWNLOADS_BASE). Needs Go >= 1.26 — snap
# installs it to /snap/bin. Non-fatal: if Go is missing the rest of the deploy
# still runs (existing binaries just aren't refreshed). The SDR-Trunk runtime
# and the rdio binary are NOT built here — the manifest points at their own
# GitHub release assets, which is why those two entries carry a hand-written
# sha256 while the agents' are hashed from these files at serve time.
AGENT_SRC="$REPO_ROOT/feeder-nodes/radio-node"
PAGER_SRC="$REPO_ROOT/feeder-nodes/pager-node"
ADSB_SRC="$REPO_ROOT/feeder-nodes/aircraft-node"
POLL_SRC="$REPO_ROOT/feeder-nodes/poll-node"
DOWNLOADS_DIR="$REPO_ROOT/downloads"
EXPECTED_AGENTS="nodeagent-linux-amd64 nodeagent-windows-amd64.exe nodeagent-linux-arm64"
# Pager agent: Linux only (rtl_fm | multimon-ng stack), amd64 + arm64 (Pi).
PAGER_AGENTS="nodeagent-pager-linux-amd64 nodeagent-pager-linux-arm64"
# ADS-B agent: Linux only (dump1090 stack), amd64 + arm64 (Pi).
ADSB_AGENTS="nodeagent-adsb-linux-amd64 nodeagent-adsb-linux-arm64"
# Poll agent: no radio, so Windows too. Linux amd64 + arm64 (Pi), Windows amd64.
POLL_AGENTS="nodeagent-poll-linux-amd64 nodeagent-poll-linux-arm64 nodeagent-poll-windows-amd64.exe"
export PATH="$PATH:/snap/bin"

# Update signing. The publisher's ed25519 key lives root-only on this host
# (default /root/.ausaware/node-signing.key, or NODE_SIGNING_KEY_FILE). Its
# public half is built into every agent; an agent built with it refuses any
# update the manifest does not carry a valid signature for. Without the key the
# agents are built unsigned and check sha256 only, as before. Setup and key
# recovery: docs/components/forked-runtimes.md ("Signed updates").
SIGN_PUB="$(node "$NODE_DIR/scripts/sign-node-artifacts.mjs" --public-key 2>/dev/null || true)"
if [ -n "$SIGN_PUB" ]; then
  echo "[deploy] update signing key found (public $SIGN_PUB)"
  WANT_KEY="$SIGN_PUB"
else
  echo "[deploy] WARNING: no update signing key readable — agents are built WITHOUT signature checks"
  WANT_KEY="none"
fi
# Prints the signing key a built agent carries ("none" for an unsigned or older build).
built_key() {
  local k
  k="$("$1" version 2>/dev/null | sed -nE 's/^update-signing-key (.+)$/\1/p' || true)"
  echo "${k:-none}"
}
# -X flag for one module's update package, empty when there is no key.
sign_ldflag() {
  if [ -n "$SIGN_PUB" ]; then echo " -X $1/internal/update.SigningPublicKey=$SIGN_PUB"; fi
}

if command -v go >/dev/null 2>&1 && [ -d "$AGENT_SRC" ]; then
  mkdir -p "$DOWNLOADS_DIR"
  # The built agent's version is stamped (below) to match the manifest's
  # agent.version, so self-update compares EQUAL and doesn't loop. To push a
  # new agent to running nodes: bump `agent.version` in node-versions.json.
  AGENT_VERSION="$(node -e 'process.stdout.write(String(require(process.argv[1]).agent.version||"0.0.0"))' "$NODE_DIR/assets/node-versions.json" 2>/dev/null || echo 0.0.0)"

  # Skip the rebuild if the already-published binary is already this version —
  # only the native linux-amd64 build can be run here to read its version.
  BUILT_VERSION=""
  BUILT_KEY="none"
  if [ -x "$DOWNLOADS_DIR/nodeagent-linux-amd64" ]; then
    BUILT_VERSION="$("$DOWNLOADS_DIR/nodeagent-linux-amd64" version 2>/dev/null | sed -nE 's/^radio-node ([^ ]+).*/\1/p')"
    BUILT_KEY="$(built_key "$DOWNLOADS_DIR/nodeagent-linux-amd64")"
  fi
  if [ -n "$AGENT_VERSION" ] && [ "$BUILT_VERSION" = "$AGENT_VERSION" ] && [ "$BUILT_KEY" = "$WANT_KEY" ]; then
    echo "[deploy] node-agent v$AGENT_VERSION already built — skipping rebuild."
  else
    LDFLAGS="-s -w -X github.com/AkumasCoffin/nswpsn-node/radio-node/internal/version.Version=$AGENT_VERSION$(sign_ldflag github.com/AkumasCoffin/nswpsn-node/radio-node)"
    echo "[deploy] building node-agent v$AGENT_VERSION (was '${BUILT_VERSION:-none}'; $(go version | awk '{print $3}'))…"
    (
      cd "$AGENT_SRC"
      GOOS=linux   GOARCH=amd64 go build -ldflags "$LDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-linux-amd64"       ./cmd/nodeagent
      GOOS=windows GOARCH=amd64 go build -ldflags "$LDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-windows-amd64.exe" ./cmd/nodeagent
      GOOS=linux   GOARCH=arm64 go build -ldflags "$LDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-linux-arm64"       ./cmd/nodeagent
    )
    # Publish a sha256 sidecar next to each binary so install.sh can verify the
    # download against the published publisher hash (not just TLS).
    for b in $EXPECTED_AGENTS; do
      if [ -f "$DOWNLOADS_DIR/$b" ]; then
        ( cd "$DOWNLOADS_DIR" && sha256sum "$b" | awk '{print $1}' > "$b.sha256" )
      fi
    done
    echo "[deploy] node-agent binaries + sha256 sidecars updated in $DOWNLOADS_DIR"
  fi

  # ---- Pager node agent (separate module + binary, Linux amd64/arm64) --------
  if [ -d "$PAGER_SRC" ]; then
    PAGER_VERSION="$(node -e 'process.stdout.write(String((require(process.argv[1])["pager-agent"]||{}).version||"0.0.0"))' "$NODE_DIR/assets/node-versions.json" 2>/dev/null || echo 0.0.0)"
    PAGER_BUILT=""
    PAGER_KEY="none"
    if [ -x "$DOWNLOADS_DIR/nodeagent-pager-linux-amd64" ]; then
      PAGER_BUILT="$("$DOWNLOADS_DIR/nodeagent-pager-linux-amd64" version 2>/dev/null | sed -nE 's/^pager-node ([^ ]+).*/\1/p')"
      PAGER_KEY="$(built_key "$DOWNLOADS_DIR/nodeagent-pager-linux-amd64")"
    fi
    if [ -n "$PAGER_VERSION" ] && [ "$PAGER_BUILT" = "$PAGER_VERSION" ] && [ "$PAGER_KEY" = "$WANT_KEY" ]; then
      echo "[deploy] pager-agent v$PAGER_VERSION already built — skipping rebuild."
    else
      PLDFLAGS="-s -w -X github.com/AkumasCoffin/nswpsn-node/pager-node/internal/version.Version=$PAGER_VERSION$(sign_ldflag github.com/AkumasCoffin/nswpsn-node/pager-node)"
      echo "[deploy] building pager-agent v$PAGER_VERSION (was '${PAGER_BUILT:-none}')…"
      (
        cd "$PAGER_SRC"
        GOOS=linux GOARCH=amd64 go build -ldflags "$PLDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-pager-linux-amd64" ./cmd/nodeagent
        GOOS=linux GOARCH=arm64 go build -ldflags "$PLDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-pager-linux-arm64" ./cmd/nodeagent
      )
      for b in $PAGER_AGENTS; do
        if [ -f "$DOWNLOADS_DIR/$b" ]; then
          ( cd "$DOWNLOADS_DIR" && sha256sum "$b" | awk '{print $1}' > "$b.sha256" )
        fi
      done
      echo "[deploy] pager-agent binaries + sha256 sidecars updated in $DOWNLOADS_DIR"
    fi
  fi

  # ---- ADS-B node agent (separate module + binary, Linux amd64/arm64) -------
  if [ -d "$ADSB_SRC" ]; then
    ADSB_VERSION="$(node -e 'process.stdout.write(String((require(process.argv[1])["adsb-agent"]||{}).version||"0.0.0"))' "$NODE_DIR/assets/node-versions.json" 2>/dev/null || echo 0.0.0)"
    ADSB_BUILT=""
    ADSB_KEY="none"
    if [ -x "$DOWNLOADS_DIR/nodeagent-adsb-linux-amd64" ]; then
      ADSB_BUILT="$("$DOWNLOADS_DIR/nodeagent-adsb-linux-amd64" version 2>/dev/null | sed -nE 's/^aircraft-node ([^ ]+).*/\1/p')"
      ADSB_KEY="$(built_key "$DOWNLOADS_DIR/nodeagent-adsb-linux-amd64")"
    fi
    if [ -n "$ADSB_VERSION" ] && [ "$ADSB_BUILT" = "$ADSB_VERSION" ] && [ "$ADSB_KEY" = "$WANT_KEY" ]; then
      echo "[deploy] adsb-agent v$ADSB_VERSION already built — skipping rebuild."
    else
      ALDFLAGS="-s -w -X github.com/AkumasCoffin/nswpsn-node/aircraft-node/internal/version.Version=$ADSB_VERSION$(sign_ldflag github.com/AkumasCoffin/nswpsn-node/aircraft-node)"
      echo "[deploy] building adsb-agent v$ADSB_VERSION (was '${ADSB_BUILT:-none}')…"
      (
        cd "$ADSB_SRC"
        GOOS=linux GOARCH=amd64 go build -ldflags "$ALDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-adsb-linux-amd64" ./cmd/nodeagent
        GOOS=linux GOARCH=arm64 go build -ldflags "$ALDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-adsb-linux-arm64" ./cmd/nodeagent
      )
      for b in $ADSB_AGENTS; do
        if [ -f "$DOWNLOADS_DIR/$b" ]; then
          ( cd "$DOWNLOADS_DIR" && sha256sum "$b" | awk '{print $1}' > "$b.sha256" )
        fi
      done
      echo "[deploy] adsb-agent binaries + sha256 sidecars updated in $DOWNLOADS_DIR"
    fi
  fi

  # ---- Poll node agent (separate module + binary, Linux + Windows) ----------
  if [ -d "$POLL_SRC" ]; then
    POLL_VERSION="$(node -e 'process.stdout.write(String((require(process.argv[1])["poll-agent"]||{}).version||"0.0.0"))' "$NODE_DIR/assets/node-versions.json" 2>/dev/null || echo 0.0.0)"
    POLL_BUILT=""
    POLL_KEY="none"
    if [ -x "$DOWNLOADS_DIR/nodeagent-poll-linux-amd64" ]; then
      POLL_BUILT="$("$DOWNLOADS_DIR/nodeagent-poll-linux-amd64" version 2>/dev/null | sed -nE 's/^poll-node ([^ ]+).*/\1/p')"
      POLL_KEY="$(built_key "$DOWNLOADS_DIR/nodeagent-poll-linux-amd64")"
    fi
    if [ -n "$POLL_VERSION" ] && [ "$POLL_BUILT" = "$POLL_VERSION" ] && [ "$POLL_KEY" = "$WANT_KEY" ]; then
      echo "[deploy] poll-agent v$POLL_VERSION already built — skipping rebuild."
    else
      OLDFLAGS="-s -w -X github.com/AkumasCoffin/nswpsn-node/poll-node/internal/version.Version=$POLL_VERSION$(sign_ldflag github.com/AkumasCoffin/nswpsn-node/poll-node)"
      echo "[deploy] building poll-agent v$POLL_VERSION (was '${POLL_BUILT:-none}')…"
      (
        cd "$POLL_SRC"
        GOOS=linux   GOARCH=amd64 go build -ldflags "$OLDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-poll-linux-amd64"       ./cmd/nodeagent
        GOOS=linux   GOARCH=arm64 go build -ldflags "$OLDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-poll-linux-arm64"       ./cmd/nodeagent
        GOOS=windows GOARCH=amd64 go build -ldflags "$OLDFLAGS" -o "$DOWNLOADS_DIR/nodeagent-poll-windows-amd64.exe" ./cmd/nodeagent
      )
      for b in $POLL_AGENTS; do
        if [ -f "$DOWNLOADS_DIR/$b" ]; then
          ( cd "$DOWNLOADS_DIR" && sha256sum "$b" | awk '{print $1}' > "$b.sha256" )
        fi
      done
      echo "[deploy] poll-agent binaries + sha256 sidecars updated in $DOWNLOADS_DIR"
    fi
  fi

  # Remove any stale agent binaries no longer in the built set (e.g. an arch we
  # stopped shipping) so downloads/ never serves an orphaned old build. A
  # `<name>.sha256` sidecar is kept iff its base binary is still expected.
  for f in "$DOWNLOADS_DIR"/nodeagent-*; do
    [ -e "$f" ] || continue
    base="$(basename "$f")"
    check="${base%.sha256}"
    case " $EXPECTED_AGENTS $PAGER_AGENTS $ADSB_AGENTS $POLL_AGENTS " in
      *" $check "*) ;;
      *) echo "[deploy] removing stale $base"; rm -f "$f" ;;
    esac
  done
else
  echo "[deploy] WARNING: 'go' not found (or agent source missing) — skipping node-agent build."
  echo "[deploy]          install Go 1.26+ with: sudo snap install go --classic"
fi

# Sign what is published now: the agent binaries just built (or kept) plus the
# sdrtrunk/rdio hashes in node-versions.json. Runs on every deploy, because a
# manifest change alone (new sdrtrunk/rdio pin) needs a fresh signature. The API
# serves a signature only for the exact version + sha256 it covers.
if [ -n "$SIGN_PUB" ]; then
  echo "[deploy] signing node update artifacts…"
  node "$NODE_DIR/scripts/sign-node-artifacts.mjs" || echo "[deploy] WARNING: signing failed — signed agents will skip updates until the next successful run"
fi

# Apply any pending DB migrations BEFORE the restart — new code often
# depends on new columns (e.g. incidents.units), and the migration
# runner is idempotent so this is a no-op when everything is applied.
echo "[deploy] npm run migrate…"
npm run migrate

echo "[deploy] pm2 restart api-node…"
# Try `api-node` by name first; if that fails, try id 6 (current
# process id on the host as of writing). Either resolves to the same
# process; this just future-proofs against rename.
#
# --kill-timeout 30000: how long pm2 waits after SIGINT before SIGKILL.
# It lives HERE, not in ecosystem.config.js, because this deployment does
# not manage the process through the ecosystem file (changing anything
# there means pm2 delete + start, which drops the API) — and pm2 applies
# restart flags to the stored process config, so setting it on every
# deploy keeps it true no matter how the process was first created.
# Checked on this box: the running process had NO kill_timeout at all,
# so pm2's 1.6s default applied.
#
# 30s because /api/whisper/v1/audio/transcriptions is an in-flight
# request that legitimately runs for seconds (measured up to ~3.2s, and
# a cold backend can take far longer), and a SIGKILL through one loses
# that call's transcript for good — rdio does not retry a transcription.
# shutdown() in src/index.ts already waits for in-flight requests; this
# gives that wait room to matter. A quiet restart is still instant:
# server.close() returns as soon as nothing is in flight.
pm2 restart api-node --kill-timeout 30000 2>/dev/null || pm2 restart 6 --kill-timeout 30000

echo "[deploy] done — recent logs:"
sleep 2
pm2 logs api-node --lines 20 --nostream || pm2 logs 6 --lines 20 --nostream
