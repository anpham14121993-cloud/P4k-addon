// socks-fetch.mjs — HTTP/HTTPS fetch thuần Node qua IPv4 (trực tiếp hoặc SOCKS5 ATYP=0x01 + TLS SNI).
import dns from "node:dns/promises";
import http from "node:http";
import net from "node:net";
import tls from "node:tls";

const DNS_TTL_MS = 60_000;
const dnsCache = new Map(); // hostname -> { ip, at }

async function resolveIpv4(hostname) {
  if (net.isIPv4(hostname)) return hostname;
  const cached = dnsCache.get(hostname);
  if (cached && Date.now() - cached.at < DNS_TTL_MS) return cached.ip;
  const { address } = await dns.lookup(hostname, { family: 4 });
  if (!net.isIPv4(address)) throw new Error(`IPv4 lookup failed for ${hostname}`);
  dnsCache.set(hostname, { ip: address, at: Date.now() });
  return address;
}

/** Đọc chính xác N byte từ socket đang tạm dừng; đẩy phần dư (nếu có) về lại stream. */
function createSocketReader(socket) {
  const chunks = [];
  let buffered = 0;
  let waiting = null;
  let closedErr = null;

  const tryFinish = () => {
    if (!waiting) return;
    if (buffered >= waiting.need) {
      const { need, resolve } = waiting;
      waiting = null;
      const merged = Buffer.concat(chunks, buffered);
      chunks.length = 0;
      buffered = 0;
      if (merged.length > need) {
        const rest = merged.subarray(need);
        chunks.push(rest);
        buffered = rest.length;
      }
      resolve(merged.subarray(0, need));
    } else if (closedErr) {
      const { reject } = waiting;
      waiting = null;
      reject(closedErr);
    }
  };

  const onData = (chunk) => {
    chunks.push(chunk);
    buffered += chunk.length;
    tryFinish();
  };
  const onError = (err) => {
    closedErr = err || new Error("socket error");
    tryFinish();
  };
  const onClose = () => {
    if (!closedErr) closedErr = new Error("socket closed during SOCKS5 handshake");
    tryFinish();
  };

  socket.on("data", onData);
  socket.once("error", onError);
  socket.once("close", onClose);

  return {
    readExact(need) {
      if (buffered >= need) {
        return new Promise((resolve, reject) => {
          waiting = { need, resolve, reject };
          tryFinish();
        });
      }
      if (closedErr) return Promise.reject(closedErr);
      return new Promise((resolve, reject) => {
        waiting = { need, resolve, reject };
      });
    },
    release() {
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
      if (buffered > 0) {
        const rest = Buffer.concat(chunks, buffered);
        chunks.length = 0;
        buffered = 0;
        socket.unshift(rest);
      }
    },
  };
}

/** Mở tunnel SOCKS5 bằng địa chỉ IPv4 tường minh (ATYP=0x01) để ép proxy đi IPv4-only. */
async function openSocks5Tunnel(proxyHost, proxyPort, targetIp, targetPort, signal) {
  const socket = net.connect(proxyPort, proxyHost);
  const onAbort = () => socket.destroy((signal && signal.reason) || new DOMException("Aborted", "AbortError"));
  if (signal) signal.addEventListener("abort", onAbort, { once: true });
  try {
    await new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
  } catch (err) {
    if (signal) signal.removeEventListener("abort", onAbort);
    socket.destroy();
    throw err;
  }

  const reader = createSocketReader(socket);
  try {
    socket.write(Buffer.from([0x05, 0x01, 0x00]));
    const greet = await reader.readExact(2);
    if (greet[0] !== 0x05 || greet[1] !== 0x00) {
      throw new Error(`SOCKS5 auth rejected (${greet[0]}, ${greet[1]})`);
    }

    const ipParts = targetIp.split(".").map((n) => Number(n));
    const req = Buffer.from([
      0x05, 0x01, 0x00, 0x01,
      ipParts[0], ipParts[1], ipParts[2], ipParts[3],
      (targetPort >> 8) & 0xff, targetPort & 0xff,
    ]);
    socket.write(req);

    const hdr = await reader.readExact(4);
    if (hdr[0] !== 0x05 || hdr[1] !== 0x00) {
      throw new Error(`SOCKS5 CONNECT failed (reply=${hdr[1]})`);
    }
    const atyp = hdr[3];
    if (atyp === 0x01) await reader.readExact(6);
    else if (atyp === 0x04) await reader.readExact(18);
    else if (atyp === 0x03) {
      const [len] = await reader.readExact(1);
      await reader.readExact(len + 2);
    } else {
      throw new Error(`SOCKS5 unknown ATYP=${atyp}`);
    }
    reader.release();
    if (signal) signal.removeEventListener("abort", onAbort);
    return socket;
  } catch (err) {
    if (signal) signal.removeEventListener("abort", onAbort);
    reader.release();
    socket.destroy();
    throw err;
  }
}

function buildFetchResponse(res, status, rawHeaders, bodyBuf) {
  const headersMap = new Map();
  for (const [k, v] of Object.entries(rawHeaders || {})) {
    headersMap.set(k.toLowerCase(), Array.isArray(v) ? v.join(", ") : String(v));
  }
  return {
    ok: status >= 200 && status < 300,
    status,
    headers: {
      get: (name) => headersMap.get(String(name || "").toLowerCase()) ?? null,
    },
    body: {
      cancel: async () => {
        try { res.destroy(); } catch {}
      },
    },
    async arrayBuffer() {
      return bodyBuf.buffer.slice(bodyBuf.byteOffset, bodyBuf.byteOffset + bodyBuf.byteLength);
    },
    async text() {
      return bodyBuf.toString("utf8");
    },
    async json() {
      return JSON.parse(bodyBuf.toString("utf8"));
    },
  };
}

/**
 * Tạo hàm fetch()-tương thích chạy strictly IPv4-only.
 * Nếu truyền `socksProxyUrl` (vd: socks5://127.0.0.1:40000), mọi kết nối được mở qua SOCKS5
 * với IPv4 tường minh (ATYP=0x01) nhưng vẫn giữ TLS SNI & Header Host gốc.
 */
export function createIpv4Fetch(socksProxyUrl = "") {
  let proxyHost = "";
  let proxyPort = 0;
  if (socksProxyUrl) {
    const u = new URL(socksProxyUrl);
    if (!/^socks5h?:$/i.test(u.protocol)) {
      throw new Error(`Unsupported proxy protocol: ${u.protocol} (chỉ hỗ trợ socks5://)`);
    }
    proxyHost = u.hostname;
    proxyPort = Number(u.port || 1080);
  }

  async function singleFetch(targetUrl, init = {}) {
    const u = new URL(targetUrl);
    const isHttps = u.protocol === "https:";
    const targetPort = Number(u.port || (isHttps ? 443 : 80));
    const targetIp = await resolveIpv4(u.hostname);
    const signal = init.signal;
    if (signal && signal.aborted) {
      throw signal.reason || new DOMException("Aborted", "AbortError");
    }

    const reqHeaders = { ...(init.headers || {}) };
    if (!Object.keys(reqHeaders).some((k) => k.toLowerCase() === "host")) {
      reqHeaders.Host = u.host;
    }
    if (!Object.keys(reqHeaders).some((k) => k.toLowerCase() === "accept-encoding")) {
      reqHeaders["Accept-Encoding"] = "identity";
    }
    if (!Object.keys(reqHeaders).some((k) => k.toLowerCase() === "connection")) {
      reqHeaders.Connection = "close";
    }

    let rawSocket = null;
    if (proxyHost) {
      rawSocket = await openSocks5Tunnel(proxyHost, proxyPort, targetIp, targetPort, signal);
    } else {
      rawSocket = net.connect({ host: targetIp, port: targetPort, family: 4 });
      await new Promise((resolve, reject) => {
        const onAbortConnect = () => rawSocket.destroy((signal && signal.reason) || new DOMException("Aborted", "AbortError"));
        if (signal) signal.addEventListener("abort", onAbortConnect, { once: true });
        rawSocket.once("connect", () => {
          if (signal) signal.removeEventListener("abort", onAbortConnect);
          resolve();
        });
        rawSocket.once("error", (err) => {
          if (signal) signal.removeEventListener("abort", onAbortConnect);
          reject(err);
        });
      });
    }

    if (signal && signal.aborted) {
      rawSocket.destroy();
      throw signal.reason || new DOMException("Aborted", "AbortError");
    }

    const transportSocket = isHttps
      ? tls.connect({ socket: rawSocket, servername: u.hostname, ALPNProtocols: ["http/1.1"] })
      : rawSocket;

    return new Promise((resolve, reject) => {
      let settled = false;
      const done = (fn, val) => {
        if (settled) return;
        settled = true;
        if (signal) signal.removeEventListener("abort", onAbort);
        fn(val);
      };

      const agent = new http.Agent({ keepAlive: false });
      agent.createConnection = () => transportSocket;

      const req = http.request({
        hostname: u.hostname,
        port: targetPort,
        path: u.pathname + u.search,
        method: init.method || "GET",
        headers: reqHeaders,
        agent,
      }, (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => {
          done(resolve, buildFetchResponse(res, res.statusCode || 0, res.headers, Buffer.concat(chunks)));
        });
        res.on("error", (err) => done(reject, err));
      });

      const onAbort = () => {
        const err = (signal && signal.reason) || new DOMException("Aborted", "AbortError");
        try { req.destroy(err); } catch {}
        try { transportSocket.destroy(err); } catch {}
        try { rawSocket.destroy(err); } catch {}
        done(reject, err);
      };
      if (signal) signal.addEventListener("abort", onAbort, { once: true });

      transportSocket.on("error", (err) => {
        try { req.destroy(err); } catch {}
        done(reject, err);
      });
      req.on("error", (err) => {
        try { transportSocket.destroy(); } catch {}
        try { rawSocket.destroy(); } catch {}
        done(reject, err);
      });
      if (init.body != null) req.write(init.body);
      req.end();
    });
  }

  return async function ipv4Fetch(url, init = {}) {
    let curUrl = String(url);
    const manual = init.redirect === "manual";
    for (let hop = 0; hop <= 5; hop++) {
      const res = await singleFetch(curUrl, init);
      if (manual || res.status < 300 || res.status >= 400) return res;
      const loc = res.headers.get("location");
      await res.body.cancel();
      if (!loc) return res;
      curUrl = new URL(loc, curUrl).toString();
    }
    throw new Error("Too many redirects");
  };
}
