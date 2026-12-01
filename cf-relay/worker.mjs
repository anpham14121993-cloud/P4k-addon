// Cloudflare Worker pass-through relay for Phim4K CDN resolvers (*.cryboiz.workers.dev)
// and upstream API. Supports both HTTP fetch and Cloudflare Service Binding calls.

const DEFAULT_RELAY_SECRET = "p4k_sec_7a9f82d1e0b5c439";

function jsonResp(obj, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...extraHeaders },
  });
}

function jsonError(status, message) {
  return jsonResp({ error: message }, status);
}

function parseTotalSize(status, contentRange, contentLength) {
  const cr = String(contentRange || "");
  if (cr.includes("/")) {
    const n = Number(cr.split("/").pop().trim());
    if (Number.isFinite(n) && n > 0) return n;
  }
  if (status === 200) {
    const n = Number(String(contentLength || "").trim());
    if (Number.isFinite(n) && n > 0) return n;
  }
  return 0;
}

function toBase64(u8) {
  let bin = "";
  for (let i = 0; i < u8.length; i++) bin += String.fromCharCode(u8[i]);
  return btoa(bin);
}

async function handleProbeRail(request, target, host, colo) {
  if (!/(^|\.)cryboiz\.workers\.dev$/i.test(host)) {
    return jsonError(403, "host not allowed");
  }
  const railUa = request.headers.get("x-user-agent") || "Mozilla/5.0 (compatible; p4k-match/1.0)";
  try {
    const mintResp = await fetch(target, {
      headers: { Accept: "application/json" },
      redirect: "follow",
    });
    const mintBody = await mintResp.text();
    if (!mintResp.ok) {
      return jsonResp({
        ok: false,
        stage: "mint",
        mintStatus: mintResp.status,
        body: mintBody.slice(0, 200),
        colo,
      });
    }

    let mintUrl = "";
    try {
      mintUrl = String(JSON.parse(mintBody).url || "");
    } catch {}
    if (!mintUrl || /\/dmm_vo_cc\//.test(mintUrl)) {
      return jsonResp({
        ok: false,
        stage: "mint",
        mintStatus: mintResp.status,
        body: mintBody.slice(0, 200),
        colo,
      });
    }

    let nodeHost = "";
    try {
      nodeHost = new URL(mintUrl).hostname;
    } catch {}
    if (!/(^|\.)up\.railway\.app$/i.test(nodeHost)) {
      return jsonResp({
        ok: false,
        stage: "mint",
        mintStatus: mintResp.status,
        nodeHost,
        body: "disallowed node host",
        colo,
      });
    }

    const r1 = await fetch(mintUrl, {
      headers: { "User-Agent": railUa, Range: "bytes=0-31" },
      redirect: "manual",
    });
    const totalSize = parseTotalSize(r1.status, r1.headers.get("content-range"), r1.headers.get("content-length"));
    try { await r1.body?.cancel(); } catch {}

    if ((r1.status !== 200 && r1.status !== 206) || totalSize <= 1024) {
      return jsonResp({
        ok: false,
        stage: "rail",
        mintStatus: mintResp.status,
        railStatus: r1.status,
        totalSize,
        nodeHost,
        colo,
      });
    }

    const midOffset = totalSize > 4096 ? Math.floor(totalSize / 2) : 0;
    const r2 = await fetch(mintUrl, {
      headers: { "User-Agent": railUa, Range: `bytes=${midOffset}-${midOffset + 31}` },
      redirect: "manual",
    });
    if (r2.status !== 200 && r2.status !== 206) {
      try { await r2.body?.cancel(); } catch {}
      return jsonResp({
        ok: false,
        stage: "mid",
        mintStatus: mintResp.status,
        railStatus: r1.status,
        midStatus: r2.status,
        totalSize,
        nodeHost,
        colo,
      });
    }

    const bytes = new Uint8Array(await r2.arrayBuffer()).subarray(0, 32);
    return jsonResp({
      ok: bytes.length >= 16,
      stage: bytes.length >= 16 ? "ok" : "mid",
      mintStatus: mintResp.status,
      railStatus: r1.status,
      midStatus: r2.status,
      totalSize,
      midOffset,
      midB64: toBase64(bytes),
      nodeHost,
      colo,
    });
  } catch (e) {
    return jsonResp({
      ok: false,
      stage: "error",
      error: String((e && e.message) || e).slice(0, 160),
      colo,
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const relaySecret = (env && env.RELAY_SECRET) || DEFAULT_RELAY_SECRET;
    const auth = request.headers.get("x-relay-key") || url.searchParams.get("key");
    if (relaySecret && auth !== relaySecret) {
      return jsonError(401, "unauthorized");
    }

    const target = url.searchParams.get("url");
    if (!target) {
      return jsonError(400, "missing url");
    }

    let host;
    try {
      host = new URL(target).hostname;
    } catch {
      return jsonError(400, "bad url");
    }

    const colo = (request.cf && request.cf.colo) || "cf";
    if (url.pathname === "/api/probe-rail") {
      return handleProbeRail(request, target, host, colo);
    }

    if (!/(^|\.)cryboiz\.workers\.dev$/i.test(host) && host !== "api.phim4k.space") {
      return jsonError(403, "host not allowed");
    }

    const fwdHeaders = new Headers({
      Accept: "application/json",
    });
    const xUa = request.headers.get("x-user-agent");
    if (xUa) fwdHeaders.set("User-Agent", xUa);
    const apiKey = request.headers.get("api-key");
    if (apiKey) fwdHeaders.set("API-KEY", apiKey);
    const authorization = request.headers.get("authorization");
    if (authorization) fwdHeaders.set("Authorization", authorization);

    try {
      const upstream = await fetch(target, {
        headers: fwdHeaders,
        redirect: "follow",
      });
      const body = await upstream.text();
      return new Response(body, {
        status: upstream.status,
        headers: {
          "content-type": upstream.headers.get("content-type") || "application/json",
          "x-relay-host": host,
          "x-relay-colo": (request.cf && request.cf.colo) || "cf",
        },
      });
    } catch (e) {
      return jsonError(502, String((e && e.message) || e));
    }
  },
};
