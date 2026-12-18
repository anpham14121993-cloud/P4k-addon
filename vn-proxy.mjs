// vn-proxy.mjs — Quản lý và tự động xoay vòng Proxy Việt Nam (vượt Cloudflare WAF Geo-Block).
import { execFile } from "child_process";
import { promisify } from "util";

const execFileAsync = promisify(execFile);

export const IS_GH_ACTIONS = !!process.env.GITHUB_ACTIONS;

export const P4K_HEADERS = {
  "Accept": "application/json",
  "API-KEY": "bbbb411dea44849",
  "Authorization": "Basic " + Buffer.from("admin:").toString("base64"),
  "User-Agent": "okhttp/4.9.0",
};

function buildCurlArgs(proxy, url, headers = P4K_HEADERS, connectSec = 3, maxSec = 6) {
  const args = [
    "-s",
    "-x",
    String(proxy || ""),
    "--compressed",
    "--connect-timeout",
    String(connectSec),
    "-m",
    String(maxSec),
  ];
  for (const [k, v] of Object.entries(headers || P4K_HEADERS)) {
    if (v != null && v !== "") args.push("-H", `${k}: ${v}`);
  }
  args.push(String(url || ""));
  return args;
}

export class VNProxyManager {
  constructor() {
    this.activeProxy = process.env.VN_PROXY || null;
    this.cachedList = [];
    this.deadProxies = new Set();
    this.lastProbeFailedAt = 0;
    this.probeCooldownMs = Math.max(0, parseInt(process.env.P4K_VN_PROXY_COOLDOWN_MS || "180000", 10) || 180000);
    this.lastFailReason = "";
    this.probeInFlight = null;
  }

  async loadProxies(forceRefresh = false) {
    if (!forceRefresh && this.cachedList.length > 0) return this.cachedList;
    const all = new Set();

    // 1. Proxifly VN (~390 proxies: http, https, socks4, socks5)
    try {
      const res = await fetch("https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/VN/data.txt", { signal: AbortSignal.timeout(6000) });
      if (res.ok) {
        const text = await res.text();
        for (const l of text.split("\n")) {
          const p = l.trim();
          if (p) all.add(p);
        }
      }
    } catch (e) {
      console.warn(`[Proxy VN] Lỗi tải Proxifly: ${e.message}`);
    }

    // 2. Geonode VN API (~100 proxies hoạt động kèm protocol)
    try {
      const res = await fetch("https://proxylist.geonode.com/api/proxy-list?country=VN&limit=100&page=1&sort_by=lastChecked&sort_type=desc", { signal: AbortSignal.timeout(6000) });
      if (res.ok) {
        const json = await res.json();
        if (Array.isArray(json.data)) {
          for (const item of json.data) {
            const proto = (item.protocols && item.protocols[0]) || "http";
            all.add(`${proto}://${item.ip}:${item.port}`);
          }
        }
      }
    } catch (e) {
      console.warn(`[Proxy VN] Lỗi tải Geonode: ${e.message}`);
    }

    // 3. Proxyscrape VN (phân loại rõ socks5, socks4, http)
    for (const proto of ["socks5", "socks4", "http"]) {
      try {
        const res = await fetch(`https://api.proxyscrape.com/v2/?request=displayproxies&protocol=${proto}&timeout=5000&country=VN&ssl=all&anonymity=all`, { signal: AbortSignal.timeout(6000) });
        if (res.ok) {
          const text = await res.text();
          for (const l of text.split("\n")) {
            const p = l.trim();
            if (p) all.add(`${proto}://${p}`);
          }
        }
      } catch {}
    }

    this.cachedList = Array.from(all);
    console.log(`[Proxy VN] Tổng hợp thành công ${this.cachedList.length} proxy VN từ các nguồn.`);
    return this.cachedList;
  }

  async findWorkingProxy(probeUrl = "https://api.phim4k.space/rest-api/v130/movies?page=1", headers = P4K_HEADERS) {
    if (this.probeInFlight) return this.probeInFlight;
    if (this.lastProbeFailedAt && Date.now() - this.lastProbeFailedAt < this.probeCooldownMs) {
      return null;
    }

    this.probeInFlight = (async () => {
      let list = await this.loadProxies();
      if (!list.length) {
        this.lastProbeFailedAt = Date.now();
        this.lastFailReason = "danh sách proxy VN trống";
        console.warn("[Proxy VN] Danh sách proxy trống!");
        return null;
      }

      let candidates = list.filter(p => !this.deadProxies.has(p));
      if (candidates.length === 0) {
        this.deadProxies.clear();
        candidates = list.slice();
      }

      // Ưu tiên SOCKS5 > HTTP/HTTPS > SOCKS4, chỉ thử tối đa 25 proxy nhanh nhất để không treo runner
      candidates.sort((a, b) => {
        const score = (p) => p.startsWith("socks5://") ? 2 : (p.startsWith("http") ? 1 : 0);
        return score(b) - score(a);
      });
      const pool = candidates.slice(0, 25);
      console.log(`[Proxy VN] Đang tìm proxy VN sống (kiểm tra nhanh ${pool.length} ứng viên)...`);

      const batchSize = 10;
      for (let i = 0; i < pool.length; i += batchSize) {
        const batch = pool.slice(i, i + batchSize);
        try {
          const winner = await Promise.any(
            batch.map(p => new Promise((resolve, reject) => {
              execFileAsync("curl", buildCurlArgs(p, probeUrl, headers, 3, 6), { maxBuffer: 10 * 1024 * 1024 })
                .then(({ stdout }) => {
                  if (stdout && stdout.startsWith("[") && stdout.includes("videos_id")) {
                    resolve({ proxy: p, sample: stdout });
                  } else {
                    this.deadProxies.add(p);
                    reject(new Error("invalid payload"));
                  }
                })
                .catch((err) => {
                  this.deadProxies.add(p);
                  reject(err);
                });
            }))
          );

          this.activeProxy = winner.proxy;
          this.lastProbeFailedAt = 0;
          this.lastFailReason = "";
          console.log(`[Proxy VN] => Đã kết nối thành công qua Proxy VN: ${this.activeProxy}`);
          return winner;
        } catch {}
      }

      this.lastProbeFailedAt = Date.now();
      this.lastFailReason = `0/${pool.length} proxy VN hợp lệ`;
      console.warn(`[Proxy VN] Không tìm thấy proxy VN nào phản hồi 200 OK (tạm bỏ qua proxy trong ${Math.round(this.probeCooldownMs / 1000)}s để tránh lặp lại).`);
      return null;
    })();

    try {
      return await this.probeInFlight;
    } finally {
      this.probeInFlight = null;
    }
  }

  async fetchJson(url, maxRetries = 2, opts = {}) {
    const headers = (opts && opts.headers) || P4K_HEADERS;
    const probeUrl = opts.probeUrl || url.replace(/\/rest-api\/v\d+\/.*$/, "/rest-api/v130/movies?page=1");
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
      if (!this.activeProxy) {
        const win = await this.findWorkingProxy(probeUrl, headers);
        if (!win || !win.proxy) {
          if (!this.lastFailReason) this.lastFailReason = "chưa tìm được proxy khả dụng";
          return null;
        }
        if (url.includes("movies?page=1") && win && win.sample) {
          try { return JSON.parse(win.sample); } catch {}
        }
      }

      // Cho activeProxy thử 1 lần
      try {
        const { stdout } = await execFileAsync(
          "curl",
          buildCurlArgs(this.activeProxy, url, headers, 5, 12),
          { maxBuffer: 20 * 1024 * 1024 }
        );
        if (!stdout || stdout.trim().length === 0) throw new Error("Empty response");
        const data = JSON.parse(stdout);
        if (data && (Array.isArray(data) || data.videos_id || data.status !== "error")) {
          return data;
        }
        throw new Error("Invalid payload: " + stdout.slice(0, 100));
      } catch (e) {
        console.warn(`[Proxy VN] Proxy ${this.activeProxy} thất bại (${e.message}), hủy proxy.`);
        this.deadProxies.add(this.activeProxy);
        this.activeProxy = null;
      }
    }
    return null;
  }
}

export const vnProxy = new VNProxyManager();
