#!/usr/bin/env bash
set -euo pipefail

PROXY_PORT="${WARP_PROXY_PORT:-40000}"
WORK_DIR="/tmp/warp-proxy"
mkdir -p "$WORK_DIR"
cd "$WORK_DIR"

verify_proxy() {
  local max_wait="${1:-12}"
  local attempt trace ip colo warp_state
  for attempt in $(seq 1 "$max_wait"); do
    trace="$(curl -4 -sS -m 5 --socks5 "127.0.0.1:${PROXY_PORT}" "https://www.cloudflare.com/cdn-cgi/trace" || true)"
    if echo "$trace" | grep -qE '^warp=(on|plus)'; then
      ip="$(echo "$trace" | awk -F= '/^ip=/{print $2}')"
      colo="$(echo "$trace" | awk -F= '/^colo=/{print $2}')"
      warp_state="$(echo "$trace" | awk -F= '/^warp=/{print $2}')"
      echo "[WARP] Ready via 127.0.0.1:${PROXY_PORT} (warp=${warp_state}, ip=${ip}, colo=${colo})"
      return 0
    fi
    sleep 1
  done
  return 1
}

try_wireproxy() {
  echo "[WARP] Thử thiết lập wgcf + wireproxy (userspace IPv4-only)..."
  curl -fsSL -o "${WORK_DIR}/wgcf" "https://github.com/ViRb3/wgcf/releases/download/v2.3.1/wgcf_2.3.1_linux_amd64"
  chmod +x "${WORK_DIR}/wgcf"
  curl -fsSL -o "${WORK_DIR}/wireproxy.tar.gz" "https://github.com/windtf/wireproxy/releases/download/v1.1.3/wireproxy_linux_amd64.tar.gz"
  tar -xzf "${WORK_DIR}/wireproxy.tar.gz" -C "${WORK_DIR}"
  chmod +x "${WORK_DIR}/wireproxy"

  # Jitter nhỏ để tránh matrix 7 shard đụng rate limit lúc register cùng lúc
  sleep $((RANDOM % 5))
  local registered=0
  for delay in 0 3 6 12; do
    [ "$delay" -gt 0 ] && sleep "$delay"
    rm -f "${WORK_DIR}/wgcf-account.toml"
    if "${WORK_DIR}/wgcf" register --accept-tos </dev/null >/dev/null 2>&1; then
      registered=1
      break
    fi
  done
  if [ "$registered" -ne 1 ]; then
    echo "[WARP] wgcf register thất bại"
    return 1
  fi

  "${WORK_DIR}/wgcf" generate --keepalive=25 >/dev/null

  local priv_key pub_key addr_v4 mtu ep_ip port wp_pid
  priv_key="$(awk -F' = ' '/^PrivateKey =/{print $2; exit}' "${WORK_DIR}/wgcf-profile.conf")"
  pub_key="$(awk -F' = ' '/^PublicKey =/{print $2; exit}' "${WORK_DIR}/wgcf-profile.conf")"
  addr_v4="$(grep -E '^Address = ' "${WORK_DIR}/wgcf-profile.conf" | grep -oE '[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+/[0-9]+' | head -n1)"
  mtu="$(awk -F' = ' '/^MTU =/{print $2; exit}' "${WORK_DIR}/wgcf-profile.conf")"
  ep_ip="$(getent ahostsv4 engage.cloudflareclient.com | awk 'NR==1{print $1}')"
  ep_ip="${ep_ip:-162.159.192.1}"

  for port in 2408 500 1701 4500; do
    cat > "${WORK_DIR}/wireproxy.conf" <<EOF
[Interface]
PrivateKey = ${priv_key}
Address = ${addr_v4}
MTU = ${mtu:-1280}
DNS = 1.1.1.1

[Peer]
PublicKey = ${pub_key}
Endpoint = ${ep_ip}:${port}
AllowedIPs = 0.0.0.0/0
PersistentKeepalive = 25

[Socks5]
BindAddress = 127.0.0.1:${PROXY_PORT}
EOF

    nohup "${WORK_DIR}/wireproxy" -s -c "${WORK_DIR}/wireproxy.conf" </dev/null >"${WORK_DIR}/wireproxy.log" 2>&1 &
    wp_pid=$!
    if verify_proxy 6; then
      echo "$wp_pid" > "${WORK_DIR}/wireproxy.pid"
      return 0
    fi
    kill "$wp_pid" >/dev/null 2>&1 || true
    wait "$wp_pid" >/dev/null 2>&1 || true
    echo "[WARP] wireproxy port ${port} không thông, thử port khác..."
  done
  cat "${WORK_DIR}/wireproxy.log" || true
  return 1
}

try_warp_cli() {
  echo "[WARP] Fallback sang cloudflare-warp (warp-cli proxy mode + MASQUE)..."
  local codename
  codename="$(lsb_release -cs 2>/dev/null || echo noble)"
  curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | sudo gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg
  echo "deb [signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ ${codename} main" | sudo tee /etc/apt/sources.list.d/cloudflare-client.list >/dev/null
  sudo apt-get update -qq
  sudo apt-get install -y -qq cloudflare-warp

  sleep 2
  warp-cli --accept-tos registration new || true
  warp-cli --accept-tos mode proxy
  warp-cli --accept-tos proxy port "${PROXY_PORT}"
  warp-cli --accept-tos tunnel protocol set MASQUE || true
  warp-cli --accept-tos connect
  verify_proxy 15
}

if try_wireproxy || try_warp_cli; then
  if [ -n "${GITHUB_ENV:-}" ]; then
    echo "P4K_SOCKS_PROXY=socks5://127.0.0.1:${PROXY_PORT}" >> "$GITHUB_ENV"
    echo "P4K_IPV4_ONLY=1" >> "$GITHUB_ENV"
  fi
  echo "[WARP] Exported P4K_SOCKS_PROXY=socks5://127.0.0.1:${PROXY_PORT}"
  exit 0
fi

echo "[WARP] LỖI: Không thể khởi tạo Cloudflare WARP proxy trên runner" >&2
exit 1
