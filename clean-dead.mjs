// clean-dead.mjs — xoá file còn sót của repo dead / account junk. Idempotent, chạy được định kỳ.
// Quét theo REPO (index idx_files_repo) nên không bao giờ quét toàn bảng files (tránh đốt quota rows read).
// Turso: TURSO_DATABASE_URL=... TURSO_AUTH_TOKEN=... node clean-dead.mjs
// Local: P4K_TURSO_LOCAL=1 P4K_DB=/path.db node clean-dead.mjs
import { createRequire } from "node:module";
import { tursoClient } from "./turso-http.mjs";
const require = createRequire(import.meta.url);
const LIMIT = parseInt(process.env.P4K_CLEAN_CHUNK || "500", 10);
const REPO_ROUNDS = Math.max(1, parseInt(process.env.P4K_CLEAN_ROUNDS || "20", 10));
const ORPHAN_ROUNDS = Math.max(0, parseInt(process.env.P4K_ORPHAN_ROUNDS || "40", 10));

let exec;
if (process.env.P4K_TURSO_LOCAL) {
  const { DatabaseSync } = require("node:sqlite");
  const d = new DatabaseSync(process.env.P4K_DB || "/tmp/p4k-turso-local.db");
  d.exec("PRAGMA busy_timeout=15000");
  exec = (sql, args = []) => {
    if (/^\s*(select|with|pragma)/i.test(sql)) return { rows: d.prepare(sql).all(...args), changes: 0 };
    return { rows: [], changes: d.prepare(sql).run(...args).changes };
  };
} else {
  const c = tursoClient({ url: process.env.TURSO_DATABASE_URL, token: process.env.TURSO_AUTH_TOKEN });
  exec = (sql, args = []) => c.exec(sql, args);
}

const DEAD = "SELECT id,kind,nfile FROM repos WHERE state='dead' AND nfile>0 LIMIT ?";
const JUNK = "SELECT id,kind,nfile FROM repos WHERE junk=1 AND nfile>0 LIMIT ?";

// Mỗi lần chạy phải quét 2 tập repos lớn (dead + junk) nên chỉ chạy tối đa 1 lần/6h.
const GUARD_MS = Math.max(0, parseInt(process.env.P4K_CLEAN_EVERY || "21600", 10)) * 1000;
try {
  const prev = (await exec("SELECT val FROM meta WHERE key='clean_dead_at'")).rows[0];
  const last = prev ? Number(prev.val) || 0 : 0;
  if (GUARD_MS > 0 && last && Date.now() - last < GUARD_MS) {
    console.log(`SKIP clean-dead (lan truoc ${((Date.now() - last) / 3600000).toFixed(1)}h)`);
    process.exit(0);
  }
} catch { }

let dead = 0, junk = 0, orphanReset = 0;
for (const [label, sql] of [["dead", DEAD], ["junk", JUNK]]) {
  let removed = 0, rounds = 0;
  for (; rounds < REPO_ROUNDS; rounds++) {
    const rows = (await exec(sql, [LIMIT])).rows;
    if (!rows.length) break;
    for (const r of rows) {
      const d = await exec("DELETE FROM files WHERE repo_id=? AND kind=?", [r.id, r.kind]);
      const u = await exec("UPDATE repos SET nfile=0, size=0, has_id=0 WHERE id=? AND kind=? AND nfile>0", [r.id, r.kind]);
      removed += d.changes; void u;
    }
    console.log(`${label} -${rows.length} repo (file -${removed})`);
  }
  if (label === "dead") dead = removed; else junk = removed;
}

// Reset các episodes_streams.hf_id trỏ tới file đã bị xóa khỏi bảng files (dùng index idx_stream_hf & idx_files_sizename).
const ORPHAN_HF_SQL = `
  UPDATE episodes_streams
  SET hf_id = NULL, hf_status = NULL, hf_fails = NULL, hf_checked_at = NULL, rail_size = NULL
  WHERE id IN (
    SELECT id FROM episodes_streams
    WHERE hf_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM files f WHERE f.name >= episodes_streams.hf_id || '.' AND f.name < episodes_streams.hf_id || '/')
    LIMIT ?
  )
`;
for (let rounds = 0; rounds < ORPHAN_ROUNDS; rounds++) {
  const res = await exec(ORPHAN_HF_SQL, [LIMIT]);
  const ch = Number(res.changes || 0);
  if (ch <= 0) break;
  orphanReset += ch;
  if (orphanReset % (LIMIT * 5) === 0 || ch < LIMIT) {
    console.log(`orphan_hf -${ch} (tong -${orphanReset})`);
  }
  if (ch < LIMIT) break;
}

console.log(`DONE dead_files=${dead} junk_files=${junk} orphan_hf_reset=${orphanReset} rounds_ok`);
try { await exec("INSERT OR REPLACE INTO meta(key,val) VALUES('clean_dead_at',?)", [String(Date.now())]); } catch { }
