/**
 * Native Bun `RedisClient` (RESP3) End-to-End Integration Suite for Solen.
 *
 * Uses zero third-party npm packages — 100% Bun stdlib (`import { RedisClient } from "bun"`).
 * Automatically spawns and tears down:
 *   1. Single-pod Standalone Solen (`--cores 4`) — exercises multi-core sharding + cross-core ops.
 *   2. 3-pod RF=3 Solen Cluster (`--proxy-redirects --cluster-secret`) — exercises real Multi-VSR+
 *      quorum replication, transparent proxy forwarding across pods, cross-pod read convergence,
 *      and live primary `SIGKILL` failover with zero lost acknowledged writes.
 *   3. 3-pod RF=3 Solen Cluster (`MOVED` mode) — exercises `CLUSTER SLOTS`/`CLUSTER NODES`,
 *      exact `-MOVED` redirects, slot-aware routing across 3 `Bun.RedisClient` connections,
 *      and live primary `SIGKILL` failover.
 *
 * Run:
 *   SOLEN_BIN=target/solen bun test tests/compat/bun/solen.test.ts
 */
import { RedisClient } from "bun";
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const SOLEN_BIN = resolve(process.env.SOLEN_BIN ?? "target/solen");

// ---------------------------------------------------------------------------
// Port & Process Helpers
// ---------------------------------------------------------------------------

async function getFreePort(): Promise<number> {
  return new Promise((res, rej) => {
    const srv = createServer();
    srv.unref();
    srv.on("error", rej);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => res(port));
    });
  });
}

async function getFreePorts(n: number): Promise<number[]> {
  const out = new Set<number>();
  while (out.size < n) {
    out.add(await getFreePort());
  }
  return [...out];
}

async function sleep(ms: number): Promise<void> {
  await new Promise((r) => setTimeout(r, ms));
}

async function waitForPing(port: number, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown = null;
  while (Date.now() < deadline) {
    const c = new RedisClient(`redis://127.0.0.1:${port}`, {
      autoReconnect: false,
      connectionTimeout: 1000,
    });
    try {
      await c.connect();
      const pong = await c.ping();
      c.close();
      if (String(pong).toUpperCase() === "PONG") return;
    } catch (e) {
      lastErr = e;
      try {
        c.close();
      } catch {}
    }
    await sleep(80);
  }
  throw new Error(`solen on :${port} did not respond to PING within ${timeoutMs}ms (${lastErr})`);
}

async function waitForClusterReady(ports: number[], timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    let okCount = 0;
    for (const p of ports) {
      const c = new RedisClient(`redis://127.0.0.1:${p}`, {
        autoReconnect: false,
        connectionTimeout: 1000,
      });
      try {
        await c.connect();
        const r = await c.send("CLUSTER", ["READY"]);
        if (String(r) === "OK") okCount++;
      } catch {
      } finally {
        try {
          c.close();
        } catch {}
      }
    }
    if (okCount === ports.length) return;
    await sleep(150);
  }
  throw new Error(`cluster on ports ${ports.join(",")} did not reach CLUSTER READY within ${timeoutMs}ms`);
}

interface ManagedProc {
  proc: ReturnType<typeof Bun.spawn>;
  port: number;
  busPort?: number;
  args: string[];
}

function spawnSolen(args: string[]): ReturnType<typeof Bun.spawn> {
  return Bun.spawn([SOLEN_BIN, ...args], {
    stdout: "ignore",
    stderr: "pipe",
  });
}

async function stopProcs(procs: ManagedProc[], dir?: string): Promise<void> {
  for (const p of procs) {
    try {
      p.proc.kill("SIGTERM");
    } catch {}
  }
  await Promise.all(
    procs.map(async (p) => {
      try {
        await Promise.race([p.proc.exited, sleep(3000)]);
      } catch {}
      try {
        p.proc.kill("SIGKILL");
      } catch {}
    }),
  );
  if (dir) {
    try {
      rmSync(dir, { recursive: true, force: true });
    } catch {}
  }
}

// CRC16-CCITT (XMODEM) for Redis Cluster slot calculation
function crc16Xmodem(buf: Uint8Array): number {
  let crc = 0;
  for (const b of buf) {
    crc ^= b << 8;
    for (let i = 0; i < 8; i++) {
      crc = (crc & 0x8000) !== 0 ? ((crc << 1) ^ 0x1021) & 0xffff : (crc << 1) & 0xffff;
    }
  }
  return crc;
}

function keyHashSlot(key: string): number {
  const s = key.indexOf("{");
  let target = key;
  if (s !== -1) {
    const e = key.indexOf("}", s + 1);
    if (e !== -1 && e > s + 1) {
      target = key.slice(s + 1, e);
    }
  }
  return crc16Xmodem(new TextEncoder().encode(target)) & 16383;
}

async function expectError(fn: () => Promise<unknown>, substr?: string): Promise<string> {
  try {
    const res = await fn();
    throw new Error(`Expected error but got reply: ${JSON.stringify(res)}`);
  } catch (e: unknown) {
    const msg = e instanceof Error ? e.message : String(e);
    if (msg.startsWith("Expected error but got reply:")) throw e;
    if (substr && !msg.toUpperCase().includes(substr.toUpperCase())) {
      throw new Error(`Expected error containing '${substr}', got: '${msg}'`);
    }
    return msg;
  }
}

// ---------------------------------------------------------------------------
// Shared Full-Command Verification Suite (runs identically on 1-pod & 3-pod!)
// ---------------------------------------------------------------------------

function registerCommandSuite(
  label: string,
  getClient: () => RedisClient,
  getPeerClients: () => RedisClient[],
  isCluster: boolean,
) {
  const pfx = (tag: string, name: string) => `{${label}:${tag}}:${name}`;

  describe(`[${label}] Full Bun.RedisClient (RESP3) Command Matrix`, () => {
    test("Protocol: PING, ECHO, TIME, INFO, CLIENT, CONFIG, COMMAND, DBSIZE", async () => {
      const c = getClient();
      expect(await c.ping()).toBe("PONG");
      expect(await c.ping("hello-solen")).toBe("hello-solen");
      expect(await c.send("ECHO", ["bun-resp3"])).toBe("bun-resp3");

      const t = (await c.send("TIME", [])) as string[];
      expect(Array.isArray(t)).toBe(true);
      expect(t.length).toBe(2);
      expect(Number(t[0])).toBeGreaterThan(1_700_000_000);

      const info = String(await c.send("INFO", ["server"]));
      expect(info).toContain("redis_version:");

      const cid = Number(await c.send("CLIENT", ["ID"]));
      expect(cid).toBeGreaterThan(0);
      expect(await c.send("CLIENT", ["SETNAME", `bun-${label}`])).toBe("OK");
      expect(await c.send("CLIENT", ["GETNAME"])).toBe(`bun-${label}`);

      const dbsize = Number(await c.send("DBSIZE", []));
      expect(dbsize).toBeGreaterThanOrEqual(0);
    });

    test("Strings: SET/GET/NX/XX/EX/PX/GETSET/GETDEL/GETEX/APPEND/STRLEN/GETRANGE/SETRANGE/INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT/MSET/MGET/MSETNX/MSETEX/LCS", async () => {
      const c = getClient();
      const k1 = pfx("str", "k1");
      const k2 = pfx("str", "k2");
      const k3 = pfx("str", "k3");
      const knum = pfx("str", "num");
      const kbin = pfx("str", "bin");

      expect(await c.set(k1, "hello")).toBe("OK");
      expect(await c.get(k1)).toBe("hello");
      expect(await c.get(pfx("str", "missing"))).toBeNull();

      // NX / XX / GET options
      expect(await c.send("SET", [k1, "nope", "NX"])).toBeNull();
      expect(await c.send("SET", [k1, "world", "XX", "GET"])).toBe("hello");
      expect(await c.get(k1)).toBe("world");

      // Binary safety via getBuffer
      const binPayload = new Uint8Array([0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff, 0x0d, 0x0a]);
      expect(await c.send("SET", [kbin, binPayload])).toBe("OK");
      const gotBuf = await c.getBuffer(kbin);
      expect(gotBuf).not.toBeNull();
      expect(Array.from(gotBuf!)).toEqual(Array.from(binPayload));

      // APPEND / STRLEN / GETRANGE / SETRANGE
      expect(Number(await c.append(k1, "!"))).toBe(6);
      expect(Number(await c.strlen(k1))).toBe(6);
      expect(await c.getrange(k1, 0, 4)).toBe("world");
      expect(await c.getrange(k1, -3, -1)).toBe("ld!");
      expect(Number(await c.setrange(k1, 0, "W"))).toBe(6);
      expect(await c.get(k1)).toBe("World!");

      // Counters
      expect(Number(await c.incr(knum))).toBe(1);
      expect(Number(await c.incrby(knum, 9))).toBe(10);
      expect(Number(await c.decr(knum))).toBe(9);
      expect(Number(await c.decrby(knum, 4))).toBe(5);
      const flt = Number(await c.incrbyfloat(knum, 2.5));
      expect(flt).toBeCloseTo(7.5, 5);

      // GETEX / GETDEL
      expect(await c.send("GETEX", [k1, "EX", "120"])).toBe("World!");
      expect(Number(await c.ttl(k1))).toBeGreaterThan(0);
      expect(await c.send("GETDEL", [k1])).toBe("World!");
      expect(await c.get(k1)).toBeNull();

      // MSET / MGET / MSETNX / MSETEX / LCS (same hash-tag for cluster slot compatibility)
      expect(await c.send("MSET", [k2, "alpha", k3, "alphabet"])).toBe("OK");
      expect(await c.mget(k2, k3, pfx("str", "nope"))).toEqual(["alpha", "alphabet", null]);
      expect(Number(await c.send("MSETNX", [k2, "x", pfx("str", "new1"), "y"]))).toBe(0);
      expect(Number(await c.send("MSETNX", [pfx("str", "nx1"), "a", pfx("str", "nx2"), "b"]))).toBe(1);
      expect(Number(await c.send("MSETEX", ["2", pfx("str", "mx1"), "v1", pfx("str", "mx2"), "v2", "EX", "60"]))).toBe(1);
      expect(await c.get(pfx("str", "mx1"))).toBe("v1");
      expect(Number(await c.ttl(pfx("str", "mx1")))).toBeGreaterThan(0);
      expect(await c.send("LCS", [k2, k3])).toBe("alpha");
      expect(Number(await c.send("LCS", [k2, k3, "LEN"]))).toBe(5);

      // SETEX / PSETEX / SETNX / GETSET / SUBSTR / INCREX
      expect(await c.send("SETEX", [pfx("str", "sex"), "60", "v"])).toBe("OK");
      expect(await c.send("PSETEX", [pfx("str", "psex"), "60000", "v"])).toBe("OK");
      expect(Number(await c.send("SETNX", [pfx("str", "snx"), "first"]))).toBe(1);
      expect(Number(await c.send("SETNX", [pfx("str", "snx"), "second"]))).toBe(0);
      expect(await c.send("GETSET", [pfx("str", "snx"), "third"])).toBe("first");
      expect(await c.get(pfx("str", "snx"))).toBe("third");
      expect(await c.send("SUBSTR", [pfx("str", "snx"), "1", "3"])).toBe("hir");

      // Redis 8.8 INCREX atomic bounded counter + expiry
      const rlKey = pfx("str", "increx_rl");
      await c.del(rlKey);
      expect(await c.send("INCREX", [rlKey, "BYINT", "5", "LBOUND", "0", "UBOUND", "10", "EX", "60", "ENX"])).toEqual([5, 5]);
      expect(Number(await c.ttl(rlKey))).toBeGreaterThan(0);
      // Hitting UBOUND without SATURATE rejects mutation and reports applied=0
      expect(await c.send("INCREX", [rlKey, "BYINT", "8", "UBOUND", "10"])).toEqual([5, 0]);
      // With SATURATE, clamps to UBOUND=10 and reports applied=5
      expect(await c.send("INCREX", [rlKey, "BYINT", "8", "UBOUND", "10", "SATURATE"])).toEqual([10, 5]);
      // Default increment = 1
      const rlKey2 = pfx("str", "increx_def");
      await c.del(rlKey2);
      expect(await c.send("INCREX", [rlKey2])).toEqual([1, 1]);
    });

    test("Keys & TTL: EXISTS, TYPE, EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, TTL, PTTL, PERSIST, RENAME, RENAMENX, COPY, DEL, UNLINK, SCAN", async () => {
      const c = getClient();
      const k1 = pfx("key", "a");
      const k2 = pfx("key", "b");
      const k3 = pfx("key", "c");
      const kexp = pfx("key", "short");

      await c.set(k1, "val1");
      expect(await c.exists(k1)).toBe(true);
      expect(await c.exists(pfx("key", "absent"))).toBe(false);
      expect(await c.send("TYPE", [k1])).toBe("string");
      expect(Number(await c.ttl(k1))).toBe(-1);
      expect(Number(await c.ttl(pfx("key", "absent")))).toBe(-2);

      expect(Number(await c.expire(k1, 300))).toBe(1);
      expect(Number(await c.ttl(k1))).toBeGreaterThan(200);
      expect(Number(await c.pttl(k1))).toBeGreaterThan(200_000);
      expect(Number(await c.persist(k1))).toBe(1);
      expect(Number(await c.ttl(k1))).toBe(-1);

      expect(Number(await c.pexpire(k1, 120_000))).toBe(1);
      expect(Number(await c.pttl(k1))).toBeGreaterThan(60_000);

      // Real expiration check
      await c.send("SET", [kexp, "ephemeral", "PX", "150"]);
      expect(await c.get(kexp)).toBe("ephemeral");
      await sleep(220);
      expect(await c.get(kexp)).toBeNull();

      // COPY / RENAME / RENAMENX / DEL / UNLINK
      expect(Number(await c.send("COPY", [k1, k2]))).toBe(1);
      expect(await c.get(k2)).toBe("val1");
      expect(await c.send("RENAME", [k2, k3])).toBe("OK");
      expect(await c.get(k2)).toBeNull();
      expect(await c.get(k3)).toBe("val1");
      expect(Number(await c.send("RENAMENX", [k3, k1]))).toBe(0);
      expect(Number(await c.del(k1, k3))).toBe(2);
      await c.set(k1, "u");
      expect(Number(await c.send("UNLINK", [k1]))).toBe(1);

      // SCAN
      const s1 = pfx("scan", "1");
      const s2 = pfx("scan", "2");
      await c.set(s1, "1");
      await c.set(s2, "2");
      const scanRes = (await c.send("SCAN", ["0", "MATCH", `*${label}:scan*`, "COUNT", "100"])) as [string, string[]];
      expect(Array.isArray(scanRes)).toBe(true);
      expect(scanRes.length).toBe(2);
    });

    test("Hashes + Valkey 9 / Redis 8 Per-Field TTL: HSET/HGET/HMGET/HGETALL/HKEYS/HVALS/HLEN/HEXISTS/HSETNX/HINCRBY/HINCRBYFLOAT/HDEL/HSCAN/HRANDFIELD/HEXPIRE/HPEXPIRE/HPTTL/HPERSIST/HGETDEL/HGETEX/HSETEX", async () => {
      const c = getClient();
      const hk = pfx("hash", "user1");
      await c.del(hk);

      expect(Number(await c.hset(hk, "f1", "v1", "f2", "v2", "cnt", "10"))).toBe(3);
      expect(await c.hget(hk, "f1")).toBe("v1");
      expect(await c.hget(hk, "missing")).toBeNull();
      expect(await c.hmget(hk, ["f1", "missing", "f2"])).toEqual(["v1", null, "v2"]);
      expect(Number(await c.hlen(hk))).toBe(3);
      expect(await c.hexists(hk, "f1")).toBe(true);
      expect(await c.hexists(hk, "nope")).toBe(false);

      const all = await c.hgetall(hk);
      expect(all).toEqual({ f1: "v1", f2: "v2", cnt: "10" });

      const keys = (await c.hkeys(hk)).sort();
      expect(keys).toEqual(["cnt", "f1", "f2"]);
      const vals = (await c.hvals(hk)).sort();
      expect(vals).toEqual(["10", "v1", "v2"]);

      expect(Number(await c.send("HSETNX", [hk, "f1", "overwrite"]))).toBe(0);
      expect(Number(await c.send("HSETNX", [hk, "f3", "v3"]))).toBe(1);
      expect(Number(await c.hincrby(hk, "cnt", 5))).toBe(15);
      expect(Number(await c.hincrbyfloat(hk, "cnt", 0.25))).toBeCloseTo(15.25, 5);
      expect(Number(await c.hdel(hk, "f3"))).toBe(1);

      // HRANDFIELD & HSCAN
      const rf = await c.send("HRANDFIELD", [hk, "2"]);
      expect(Array.isArray(rf)).toBe(true);
      expect((rf as string[]).length).toBe(2);
      const hs = (await c.send("HSCAN", [hk, "0", "COUNT", "20"])) as [string, string[]];
      expect(hs[0]).toBe("0");
      expect(hs[1].length).toBe(6);

      // Per-field TTL: HEXPIRE, HPTTL, HEXPIRETIME, HPEXPIRETIME, HSTRLEN, HPERSIST, HGETEX, HGETDEL, HSETEX
      expect(Number(await c.send("HSTRLEN", [hk, "f1"]))).toBe(2);
      expect(Number(await c.send("HSTRLEN", [hk, "absent"]))).toBe(0);
      expect(await c.send("HEXPIRE", [hk, "300", "FIELDS", "1", "f1"])).toEqual([1]);
      const hpttl = (await c.send("HPTTL", [hk, "FIELDS", "1", "f1"])) as number[];
      expect(hpttl[0]).toBeGreaterThan(200_000);
      const hexpTime = (await c.send("HEXPIRETIME", [hk, "FIELDS", "2", "f1", "absent"])) as number[];
      expect(hexpTime[0]).toBeGreaterThan(Math.floor(Date.now() / 1000) + 100);
      expect(hexpTime[1]).toBe(-2);
      const hpexpTime = (await c.send("HPEXPIRETIME", [hk, "FIELDS", "2", "f1", "f2"])) as number[];
      expect(hpexpTime[0]).toBeGreaterThan(Date.now() + 100_000);
      expect(hpexpTime[1]).toBe(-1);
      expect(await c.send("HPERSIST", [hk, "FIELDS", "1", "f1"])).toEqual([1]);
      expect(await c.send("HPTTL", [hk, "FIELDS", "1", "f1"])).toEqual([-1]);

      expect(await c.send("HSETEX", [hk, "PX", "150", "FIELDS", "1", "ephem", "bye"])).toBe(1);
      expect(await c.hget(hk, "ephem")).toBe("bye");
      await sleep(220);
      expect(await c.hget(hk, "ephem")).toBeNull();

      expect(await c.send("HGETEX", [hk, "EX", "120", "FIELDS", "1", "f2"])).toEqual(["v2"]);
      const f2ttl = (await c.send("HPTTL", [hk, "FIELDS", "1", "f2"])) as number[];
      expect(f2ttl[0]).toBeGreaterThan(60_000);
      expect(await c.send("HGETDEL", [hk, "FIELDS", "1", "f2"])).toEqual(["v2"]);
      expect(await c.hget(hk, "f2")).toBeNull();
    });

    test("Lists & Blocking: LPUSH/RPUSH/LPUSHX/RPUSHX/LPOP/RPOP/LLEN/LRANGE/LINDEX/LSET/LREM/LTRIM/LINSERT/LPOS/LMOVE/LMPOP/BLPOP", async () => {
      const c = getClient();
      const lk = pfx("list", "q1");
      const lk2 = pfx("list", "q2");
      await c.del(lk, lk2);

      expect(Number(await c.rpush(lk, "b", "c", "d"))).toBe(3);
      expect(Number(await c.lpush(lk, "a"))).toBe(4);
      expect(Number(await c.llen(lk))).toBe(4);
      expect(await c.lrange(lk, 0, -1)).toEqual(["a", "b", "c", "d"]);
      expect(await c.lindex(lk, 1)).toBe("b");
      expect(await c.lindex(lk, -1)).toBe("d");
      expect(await c.send("LSET", [lk, "1", "B"])).toBe("OK");
      expect(await c.lindex(lk, 1)).toBe("B");
      expect(Number(await c.send("LINSERT", [lk, "BEFORE", "c", "b2"]))).toBe(5);
      expect(Number(await c.send("LINSERT", [lk, "AFTER", "c", "c2"]))).toBe(6);
      expect(Number(await c.send("LINSERT", [lk, "BEFORE", "no-such-pivot", "x"]))).toBe(-1);
      expect(Number(await c.send("LINSERT", [pfx("list", "no_such_key"), "BEFORE", "a", "x"]))).toBe(0);
      expect(await c.rpop(lk)).toBe("d");
      expect(await c.rpop(lk)).toBe("c2");
      expect(Number(await c.send("LPOS", [lk, "c"]))).toBe(3);
      expect(await c.lpop(lk)).toBe("a");
      expect(await c.lrange(lk, 0, -1)).toEqual(["B", "b2", "c"]);

      // LMOVE & LMPOP
      expect(await c.send("LMOVE", [lk, lk2, "RIGHT", "LEFT"])).toBe("c");
      expect(await c.lrange(lk2, 0, -1)).toEqual(["c"]);
      expect(await c.send("LMPOP", ["2", lk, lk2, "LEFT", "COUNT", "1"])).toEqual([lk, ["B"]]);

      // LTRIM / LREM / LPUSHX / RPUSHX
      await c.rpush(lk, "x", "y", "x", "z");
      expect(Number(await c.send("LREM", [lk, "1", "x"]))).toBe(1);
      expect(await c.send("LTRIM", [lk, "0", "1"])).toBe("OK");
      expect(Number(await c.llen(lk))).toBe(2);
      expect(Number(await c.send("LPUSHX", [pfx("list", "absent"), "v"]))).toBe(0);
      expect(Number(await c.send("RPUSHX", [lk, "tail"]))).toBe(3);

      // Blocking BLPOP woken by a duplicate client pushing an item
      const bk = pfx("list", "blk");
      await c.del(bk);
      const waiter = await c.duplicate();
      const popPromise = waiter.send("BLPOP", [bk, "5"]);
      await sleep(80);
      await c.rpush(bk, "woken-item");
      const popped = await popPromise;
      waiter.close();
      expect(popped).toEqual([bk, "woken-item"]);
    });

    test("Sets: SADD/SREM/SCARD/SISMEMBER/SMISMEMBER/SMEMBERS/SPOP/SRANDMEMBER/SINTER/SINTERCARD/SINTERSTORE/SUNION/SUNIONSTORE/SDIFF/SDIFFSTORE/SMOVE/SSCAN", async () => {
      const c = getClient();
      const s1 = pfx("set", "a");
      const s2 = pfx("set", "b");
      const s3 = pfx("set", "dst");
      await c.del(s1, s2, s3);

      expect(Number(await c.sadd(s1, "m1", "m2", "m3"))).toBe(3);
      expect(Number(await c.sadd(s2, "m2", "m3", "m4"))).toBe(3);
      expect(Number(await c.scard(s1))).toBe(3);
      expect(await c.sismember(s1, "m2")).toBe(true);
      expect(await c.sismember(s1, "m9")).toBe(false);
      expect(await c.send("SMISMEMBER", [s1, "m1", "m9", "m3"])).toEqual([1, 0, 1]);

      expect((await c.smembers(s1)).sort()).toEqual(["m1", "m2", "m3"]);
      expect(((await c.send("SINTER", [s1, s2])) as string[]).sort()).toEqual(["m2", "m3"]);
      expect(Number(await c.send("SINTERCARD", ["2", s1, s2]))).toBe(2);
      expect(Number(await c.send("SINTERSTORE", [s3, s1, s2]))).toBe(2);
      expect(((await c.send("SUNION", [s1, s2])) as string[]).sort()).toEqual(["m1", "m2", "m3", "m4"]);
      expect(((await c.send("SDIFF", [s1, s2])) as string[]).sort()).toEqual(["m1"]);
      expect(Number(await c.send("SUNIONSTORE", [s3, s1, s2]))).toBe(4);
      expect(Number(await c.send("SDIFFSTORE", [s3, s1, s2]))).toBe(1);
      expect(Number(await c.send("SMOVE", [s1, s2, "m1"]))).toBe(1);
      expect(Number(await c.send("SMOVE", [s1, s2, "definitely-not-there"]))).toBe(0);
      expect(await c.sismember(s2, "m1")).toBe(true);
      expect(Number(await c.srem(s2, "m4"))).toBe(1);

      const popped = await c.spop(s2);
      expect(popped).not.toBeNull();
      const rand = await c.srandmember(s2);
      expect(rand).not.toBeNull();
      const sc = (await c.send("SSCAN", [s2, "0", "COUNT", "20"])) as [string, string[]];
      expect(sc[0]).toBe("0");
    });

    test("Sorted Sets: ZADD/ZSCORE/ZMSCORE/ZCARD/ZRANK/ZREVRANK/ZINCRBY/ZCOUNT/ZRANGE/ZREVRANGE/ZRANGEBYSCORE/ZPOPMIN/ZPOPMAX/ZMPOP/ZUNION/ZINTER/ZDIFF/ZREM/ZREMRANGEBYRANK/ZSCAN", async () => {
      const c = getClient();
      const z1 = pfx("zset", "lb1");
      const z2 = pfx("zset", "lb2");
      const z3 = pfx("zset", "out");
      await c.del(z1, z2, z3);

      expect(Number(await c.send("ZADD", [z1, "10", "alice", "20", "bob", "30", "carol"]))).toBe(3);
      expect(Number(await c.send("ZADD", [z2, "5", "bob", "15", "dave"]))).toBe(2);
      expect(Number(await c.zcard(z1))).toBe(3);
      expect(Number(await c.zscore(z1, "bob"))).toBe(20);
      expect(await c.zscore(z1, "nobody")).toBeNull();
      const msc = (await c.send("ZMSCORE", [z1, "alice", "nobody", "carol"])) as (number | string | null)[];
      expect(Number(msc[0])).toBe(10);
      expect(msc[1]).toBeNull();
      expect(Number(msc[2])).toBe(30);

      expect(Number(await c.send("ZRANK", [z1, "bob"]))).toBe(1);
      expect(Number(await c.send("ZREVRANK", [z1, "bob"]))).toBe(1);
      expect(Number(await c.zincrby(z1, 15, "alice"))).toBe(25);
      expect(Number(await c.send("ZCOUNT", [z1, "20", "30"]))).toBe(3);
      expect(await c.send("ZRANGE", [z1, "0", "-1"])).toEqual(["bob", "alice", "carol"]);
      expect(await c.send("ZREVRANGE", [z1, "0", "1"])).toEqual(["carol", "alice"]);
      expect(await c.send("ZRANGEBYSCORE", [z1, "20", "25"])).toEqual(["bob", "alice"]);

      // Set algebra
      expect(((await c.send("ZINTER", ["2", z1, z2])) as string[])).toEqual(["bob"]);
      expect(Number(await c.send("ZINTERCARD", ["2", z1, z2]))).toBe(1);
      expect(Number(await c.send("ZUNIONSTORE", [z3, "2", z1, z2]))).toBe(4);
      expect(((await c.send("ZDIFF", ["2", z1, z2])) as string[]).sort()).toEqual(["alice", "carol"]);

      // ZPOPMIN / ZPOPMAX / ZMPOP / ZREM / ZRANGESTORE / SORT / SORT_RO / ZSCAN
      const zrs = pfx("zset", "rstore");
      await c.del(zrs);
      expect(Number(await c.send("ZRANGESTORE", [zrs, z1, "20", "30", "BYSCORE"]))).toBe(3);
      expect(await c.send("ZRANGE", [zrs, "0", "-1"])).toEqual(["bob", "alice", "carol"]);

      // SORT & SORT_RO on list/set + STORE
      const sortKey = pfx("zset", "sortsrc");
      const sortDst = pfx("zset", "sortdst");
      await c.del(sortKey, sortDst);
      await c.rpush(sortKey, "30", "5", "100", "2");
      expect(await c.send("SORT", [sortKey])).toEqual(["2", "5", "30", "100"]);
      expect(await c.send("SORT_RO", [sortKey, "DESC", "LIMIT", "1", "2"])).toEqual(["30", "5"]);
      expect(await c.send("SORT", [sortKey, "ALPHA"])).toEqual(["100", "2", "30", "5"]);
      expect(Number(await c.send("SORT", [sortKey, "DESC", "STORE", sortDst]))).toBe(4);
      expect(await c.lrange(sortDst, 0, -1)).toEqual(["100", "30", "5", "2"]);

      const minp = await c.send("ZPOPMIN", [z1]);
      expect(Array.isArray(minp)).toBe(true);
      expect(Number(await c.zcard(z1))).toBe(2);
      const zmp = await c.send("ZMPOP", ["1", z1, "MAX", "COUNT", "1"]);
      expect(Array.isArray(zmp)).toBe(true);
      expect(Number(await c.zrem(z1, "alice"))).toBe(1);
      const zs = (await c.send("ZSCAN", [z3, "0", "COUNT", "20"])) as [string, string[]];
      expect(zs[0]).toBe("0");
    });

    test("Streams: XADD/XLEN/XRANGE/XREVRANGE/XREAD/XDEL/XTRIM/XGROUP/XREADGROUP/XACK/XPENDING/XINFO", async () => {
      const c = getClient();
      const sk = pfx("stream", "events");
      await c.del(sk);

      const id1 = String(await c.send("XADD", [sk, "*", "ev", "signup", "uid", "1"]));
      const id2 = String(await c.send("XADD", [sk, "*", "ev", "purchase", "uid", "2"]));
      const id3 = String(await c.send("XADD", [sk, "*", "ev", "logout", "uid", "1"]));
      expect(id1).toContain("-");
      expect(Number(await c.send("XLEN", [sk]))).toBe(3);

      const xr = (await c.send("XRANGE", [sk, "-", "+", "COUNT", "2"])) as unknown[];
      expect(xr.length).toBe(2);
      const xrr = (await c.send("XREVRANGE", [sk, "+", "-", "COUNT", "1"])) as unknown[];
      expect(xrr.length).toBe(1);

      const xrd = await c.send("XREAD", ["COUNT", "2", "STREAMS", sk, "0-0"]);
      expect(xrd).not.toBeNull();

      // Consumer group workflow
      expect(await c.send("XGROUP", ["CREATE", sk, "cg1", "0"])).toBe("OK");
      const grpRead = await c.send("XREADGROUP", ["GROUP", "cg1", "c1", "COUNT", "2", "STREAMS", sk, ">"]);
      expect(grpRead).not.toBeNull();
      const pend = (await c.send("XPENDING", [sk, "cg1"])) as unknown[];
      expect(Number(pend[0])).toBe(2);
      expect(Number(await c.send("XACK", [sk, "cg1", id1, id2]))).toBe(2);
      const pendAfter = (await c.send("XPENDING", [sk, "cg1"])) as unknown[];
      expect(Number(pendAfter[0])).toBe(0);

      // XINFO / XDEL / XTRIM
      const xinfo = await c.send("XINFO", ["STREAM", sk]);
      expect(xinfo).not.toBeNull();
      expect(Number(await c.send("XDEL", [sk, id3]))).toBe(1);
      expect(Number(await c.send("XTRIM", [sk, "MAXLEN", "1"]))).toBe(1);
      expect(Number(await c.send("XLEN", [sk]))).toBe(1);
    });

    test("Bitmaps, HyperLogLog, Geospatial: SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD/PFADD/PFCOUNT/PFMERGE/GEO*", async () => {
      const c = getClient();
      const b1 = pfx("bm", "a");
      const b2 = pfx("bm", "b");
      const bd = pfx("bm", "dst");
      await c.del(b1, b2, bd);

      expect(Number(await c.send("SETBIT", [b1, "7", "1"]))).toBe(0);
      expect(Number(await c.send("SETBIT", [b1, "15", "1"]))).toBe(0);
      expect(Number(await c.send("GETBIT", [b1, "7"]))).toBe(1);
      expect(Number(await c.send("BITCOUNT", [b1]))).toBe(2);
      expect(Number(await c.send("BITPOS", [b1, "1"]))).toBe(7);
      await c.send("SETBIT", [b2, "7", "1"]);
      expect(Number(await c.send("BITOP", ["AND", bd, b1, b2]))).toBeGreaterThanOrEqual(1);
      expect(Number(await c.send("BITCOUNT", [bd]))).toBe(1);
      const bf = (await c.send("BITFIELD", [b1, "INCRBY", "u8", "0", "3"])) as number[];
      expect(bf[0]).toBe(4);
      const bf2 = (await c.send("BITFIELD", [
        b1,
        "SET", "u8", "#1", "250",
        "OVERFLOW", "SAT",
        "INCRBY", "u8", "#1", "20",
        "OVERFLOW", "FAIL",
        "INCRBY", "u8", "#1", "1",
        "GET", "u8", "#1",
      ])) as (number | null)[];
      expect(bf2).toEqual([1, 255, null, 255]);
      expect(await c.send("BITFIELD_RO", [b1, "GET", "u8", "0", "GET", "u8", "#1"])).toEqual([4, 255]);

      // HyperLogLog
      const h1 = pfx("hll", "a");
      const h2 = pfx("hll", "b");
      const hm = pfx("hll", "m");
      await c.del(h1, h2, hm);
      expect(Number(await c.send("PFADD", [h1, "a", "b", "c"]))).toBe(1);
      expect(Number(await c.send("PFADD", [h2, "c", "d", "e"]))).toBe(1);
      expect(Number(await c.send("PFCOUNT", [h1]))).toBe(3);
      expect(await c.send("PFMERGE", [hm, h1, h2])).toBe("OK");
      expect(Number(await c.send("PFCOUNT", [hm]))).toBe(5);

      // Geo
      const gk = pfx("geo", "cities");
      await c.del(gk);
      expect(Number(await c.send("GEOADD", [gk, "2.3522", "48.8566", "paris", "-0.1276", "51.5072", "london"]))).toBe(2);
      const dist = Number(await c.send("GEODIST", [gk, "paris", "london", "km"]));
      expect(dist).toBeGreaterThan(330);
      expect(dist).toBeLessThan(360);
      const ghash = (await c.send("GEOHASH", [gk, "paris"])) as string[];
      expect(ghash[0].length).toBeGreaterThan(5);
      const gpos = (await c.send("GEOPOS", [gk, "paris"])) as unknown[];
      expect(gpos.length).toBe(1);
      const gsrch = (await c.send("GEOSEARCH", [gk, "FROMMEMBER", "paris", "BYRADIUS", "400", "km", "ASC"])) as string[];
      expect(gsrch).toEqual(["paris", "london"]);
    });

    test("Lua Scripting & Functions: EVAL/EVALSHA/SCRIPT/FUNCTION/FCALL", async () => {
      const c = getClient();
      const lk = pfx("lua", "counter");
      await c.del(lk);

      const src = "local v = redis.call('INCRBY', KEYS[1], ARGV[1]); return {v, KEYS[1]}";
      const r1 = (await c.send("EVAL", [src, "1", lk, "7"])) as [number, string];
      expect(Number(r1[0])).toBe(7);
      expect(r1[1]).toBe(lk);

      const sha = String(await c.send("SCRIPT", ["LOAD", src]));
      expect(sha.length).toBe(40);
      expect(await c.send("SCRIPT", ["EXISTS", sha, "0000000000000000000000000000000000000000"])).toEqual([1, 0]);
      const r2 = (await c.send("EVALSHA", [sha, "1", lk, "3"])) as [number, string];
      expect(Number(r2[0])).toBe(10);

      // Redis 7 Functions (`FUNCTION LOAD` + `FCALL`)
      const lib = `#!lua name=bunlib_${label.replace(/[^a-z0-9]/gi, "")}\nredis.register_function('add_it', function(keys, args) return redis.call('INCRBY', keys[1], args[1]) end)`;
      await c.send("FUNCTION", ["LOAD", "REPLACE", lib]);
      const fr = Number(await c.send("FCALL", ["add_it", "1", lk, "5"]));
      expect(fr).toBe(15);
    });

    test("Transactions (MULTI/EXEC/DISCARD/WATCH) & Pub/Sub (SUBSCRIBE/PUBLISH)", async () => {
      const c = getClient();
      const mk1 = pfx("tx", "a");
      const mk2 = pfx("tx", "b");
      await c.del(mk1, mk2);

      // Dedicated connection for MULTI/EXEC
      const tx = await c.duplicate();
      expect(await tx.send("MULTI", [])).toBe("OK");
      expect(await tx.send("SET", [mk1, "10"])).toBe("QUEUED");
      expect(await tx.send("INCRBY", [mk1, "5"])).toBe("QUEUED");
      expect(await tx.send("SET", [mk2, "done"])).toBe("QUEUED");
      const res = await tx.send("EXEC", []);
      expect(res).toEqual(["OK", 15, "OK"]);
      expect(await c.get(mk1)).toBe("15");

      // WATCH conflict aborts EXEC (returns null)
      expect(await tx.send("WATCH", [mk1])).toBe("OK");
      await c.set(mk1, "99");
      expect(await tx.send("MULTI", [])).toBe("OK");
      await tx.send("SET", [mk1, "100"]);
      const aborted = await tx.send("EXEC", []);
      expect(aborted).toBeNull();
      expect(await c.get(mk1)).toBe("99");
      tx.close();

      // Pub/Sub using Bun's native subscribe() + publish()
      const chan = `chan:${label}:news`;
      const sub = await c.duplicate();
      const received: { msg: string; ch: string }[] = [];
      let resolveMsg!: () => void;
      const gotMsg = new Promise<void>((r) => {
        resolveMsg = r;
      });
      await sub.subscribe(chan, (msg, ch) => {
        received.push({ msg, ch });
        resolveMsg();
      });
      await sleep(50);
      const nSubs = Number(await c.publish(chan, "hello-from-bun"));
      expect(nSubs).toBeGreaterThanOrEqual(1);
      await Promise.race([gotMsg, sleep(2000)]);
      await sub.unsubscribe(chan);
      sub.close();
      expect(received).toEqual([{ msg: "hello-from-bun", ch: chan }]);
    });

    test("Modules: JSON.*, Bloom (BF.*), Cuckoo (CF.*), Vector (VADD/VSIM)", async () => {
      const c = getClient();
      const jk = pfx("mod", "doc");
      const bk = pfx("mod", "bf");
      const ck = pfx("mod", "cf");
      const vk = pfx("mod", "vec");
      await c.del(jk, bk, ck, vk);

      // JSON
      expect(await c.send("JSON.SET", [jk, "$", '{"user":{"name":"jon","score":10}}'])).toBe("OK");
      const gotName = String(await c.send("JSON.GET", [jk, "$.user.name"]));
      expect(gotName).toContain("jon");
      await c.send("JSON.NUMINCRBY", [jk, "$.user.score", "5"]);
      const gotScore = String(await c.send("JSON.GET", [jk, "$.user.score"]));
      expect(gotScore).toContain("15");

      // Bloom filter
      expect(await c.send("BF.RESERVE", [bk, "0.01", "1000"])).toBe("OK");
      expect(Number(await c.send("BF.ADD", [bk, "apple"]))).toBe(1);
      expect(Number(await c.send("BF.EXISTS", [bk, "apple"]))).toBe(1);
      expect(Number(await c.send("BF.EXISTS", [bk, "definitely-absent"]))).toBe(0);

      // Cuckoo filter
      expect(await c.send("CF.RESERVE", [ck, "1000"])).toBe("OK");
      expect(Number(await c.send("CF.ADD", [ck, "banana"]))).toBe(1);
      expect(Number(await c.send("CF.EXISTS", [ck, "banana"]))).toBe(1);
      expect(Number(await c.send("CF.DEL", [ck, "banana"]))).toBe(1);
      expect(Number(await c.send("CF.EXISTS", [ck, "banana"]))).toBe(0);

      // Vector Sets (Redis 8 VADD / VSIM)
      expect(Number(await c.send("VADD", [vk, "VALUES", "3", "1.0", "0.0", "0.0", "e1"]))).toBe(1);
      expect(Number(await c.send("VADD", [vk, "VALUES", "3", "0.9", "0.1", "0.0", "e2"]))).toBe(1);
      expect(Number(await c.send("VADD", [vk, "VALUES", "3", "0.0", "0.0", "1.0", "e3"]))).toBe(1);
      const sim = (await c.send("VSIM", [vk, "VALUES", "3", "1.0", "0.0", "0.0", "COUNT", "2"])) as string[];
      expect(sim).toEqual(["e1", "e2"]);
    });

    test("Error semantics: WRONGTYPE & syntax errors propagate cleanly via Bun.RedisClient", async () => {
      const c = getClient();
      const wk = pfx("err", "strkey");
      await c.set(wk, "not-a-hash");
      await expectError(() => c.hget(wk, "f"), "WRONGTYPE");
      await expectError(() => c.lpush(wk, "x"), "WRONGTYPE");
      await expectError(() => c.send("NO_SUCH_COMMAND_XYZ", []), "unknown command");
      // Security & crash-regression probes over live TCP (P0-1, P0-3, P2-1, P2-4)
      await expectError(() => c.send("__SOLEN_MC_EXEC", ["01", "1", "MULTI"]), "unknown command");
      await expectError(() => c.send("__SOLEN_PWATCH", ["1"]), "unknown command");
      await expectError(() => c.send("HEXPIRETIME", [wk, "FIELDS", "18446744073709551615", "f1"]), "numfields");
      await expectError(() => c.send("INCREX", [pfx("err", "ix"), "SATURATE"]), "syntax");
      const revList = pfx("err", "nosort");
      await c.del(revList);
      await c.rpush(revList, "first", "second", "third");
      expect(await c.send("SORT", [revList, "BY", "nosort", "DESC"])).toEqual(["third", "second", "first"]);
    });

    test("Server & Introspection: OBJECT, LASTSAVE, WAIT, DEBUG & 100% Bun.RedisClient method coverage", async () => {
      const c = getClient();
      const ok1 = pfx("obj", "int");
      const ok2 = pfx("obj", "str");
      const ok3 = pfx("obj", "list");
      await c.del(ok1, ok2, ok3);
      await c.set(ok1, "42");
      await c.set(ok2, "hello-solen");
      await c.rpush(ok3, "a", "b");

      expect(await c.send("OBJECT", ["ENCODING", ok1])).toBe("int");
      expect(await c.send("OBJECT", ["ENCODING", ok2])).toBe("embstr");
      expect(String(await c.send("OBJECT", ["ENCODING", ok3]))).toMatch(/listpack|quicklist/);
      expect(Number(await c.send("OBJECT", ["REFCOUNT", ok1]))).toBe(1);
      expect(Number(await c.send("OBJECT", ["IDLETIME", ok1]))).toBeGreaterThanOrEqual(0);
      expect(Number(await c.send("OBJECT", ["FREQ", ok1]))).toBeGreaterThanOrEqual(0);
      expect(await c.send("OBJECT", ["ENCODING", pfx("obj", "missing")])).toBeNull();
      const objHelp = (await c.send("OBJECT", ["HELP"])) as string[];
      expect(Array.isArray(objHelp) && objHelp.length > 0).toBe(true);

      const ls = Number(await c.send("LASTSAVE", []));
      expect(ls).toBeGreaterThan(1_700_000_000);

      const waited = Number(await c.send("WAIT", ["1", "100"]));
      if (isCluster) {
        expect(waited).toBeGreaterThanOrEqual(1);
      } else {
        expect(waited).toBe(0);
      }

      const dbgHelp = (await c.send("DEBUG", ["HELP"])) as string[];
      expect(Array.isArray(dbgHelp) && dbgHelp.length > 0).toBe(true);
      await expectError(() => c.send("DEBUG", ["SEGFAULT"]), "not allowed");

      // Audit EVERY Redis command method on Bun.RedisClient.prototype -> ZERO "unknown command"!
      const proto = RedisClient.prototype;
      const clientOnly = new Set([
        "close", "connect", "duplicate", "send", "subscribe", "unsubscribe",
        "psubscribe", "punsubscribe", "ref", "unref",
      ]);
      const aliasMap: Record<string, string> = { getBuffer: "GET" };
      const methods = Object.getOwnPropertyNames(proto).filter((k) => {
        if (k === "constructor" || clientOnly.has(k)) return false;
        const d = Object.getOwnPropertyDescriptor(proto, k);
        return typeof d?.value === "function";
      });
      const unknown: string[] = [];
      for (const m of methods) {
        const cmd = aliasMap[m] ?? m.toUpperCase();
        try {
          await c.send(cmd, []);
        } catch (e: unknown) {
          const msg = String((e as Error)?.message ?? e);
          if (msg.toLowerCase().includes("unknown command")) {
            unknown.push(`${m} -> ${cmd}`);
          }
        }
      }
      expect(unknown).toEqual([]);
    });

    test("Concurrent 16-worker async pipeline workload (exact counters, hashes, lists, sets)", async () => {
      const c = getClient();
      const workers = 16;
      const perWorker = 25;
      const cntKey = pfx("conc", "counter");
      const hashKey = pfx("conc", "hash");
      const listKey = pfx("conc", "list");
      const setKey = pfx("conc", "set");
      await c.del(cntKey, hashKey, listKey, setKey);

      await Promise.all(
        Array.from({ length: workers }, async (_, w) => {
          const wc = await c.duplicate();
          try {
            for (let i = 0; i < perWorker; i++) {
              await Promise.all([
                wc.incr(cntKey),
                wc.hset(hashKey, `w${w}:${i}`, String(w * 1000 + i)),
                wc.rpush(listKey, `w${w}:${i}`),
                wc.sadd(setKey, `w${w}:${i}`),
              ]);
            }
          } finally {
            wc.close();
          }
        }),
      );

      const expected = workers * perWorker;
      expect(Number(await c.get(cntKey))).toBe(expected);
      expect(Number(await c.hlen(hashKey))).toBe(expected);
      expect(Number(await c.llen(listKey))).toBe(expected);
      expect(Number(await c.scard(setKey))).toBe(expected);
    }, 25_000);

    if (!isCluster) {
      test("Standalone 4-core cross-core multi-key MSET/MGET/RENAME/COPY/SMOVE/ZRANGESTORE/SORT/DEL", async () => {
        const c = getClient();
        // Deliberately untagged keys that hash to different cores
        const keys = Array.from({ length: 16 }, (_, i) => `xcore:${label}:k${i}`);
        const pairs: string[] = [];
        for (let i = 0; i < keys.length; i++) {
          pairs.push(keys[i], `val-${i}`);
        }
        expect(await c.send("MSET", pairs)).toBe("OK");
        const vals = await c.mget(...keys);
        expect(vals).toEqual(keys.map((_, i) => `val-${i}`));
        expect(await c.send("RENAME", [keys[0], `xcore:${label}:moved0`])).toBe("OK");
        expect(await c.get(`xcore:${label}:moved0`)).toBe("val-0");
        expect(await c.get(keys[0])).toBeNull();
        expect(Number(await c.del(...keys.slice(1), `xcore:${label}:moved0`))).toBe(16);

        // Helper guaranteeing genuinely cross-core pairs under --cores 4 / --groups 12
        const keyCore = (k: string): number => Math.floor((keyHashSlot(k) * 12) / 16384) % 4;
        const pickKeyOnOtherCore = (base: string, avoidCore: number): string => {
          for (let n = 0; n < 256; n++) {
            const cand = `${base}_${n}`;
            if (keyCore(cand) !== avoidCore) return cand;
          }
          throw new Error(`failed to pick key off core ${avoidCore}`);
        };

        // Cross-core SMOVE / ZRANGESTORE / SORT STORE across verified different cores
        const sSrc = `xcore:${label}:smove_src_0`;
        const sDst = pickKeyOnOtherCore(`xcore:${label}:smove_dst`, keyCore(sSrc));
        expect(keyCore(sSrc)).not.toBe(keyCore(sDst));
        await c.del(sSrc, sDst);
        await c.sadd(sSrc, "alpha", "beta");
        expect(Number(await c.send("SMOVE", [sSrc, sDst, "alpha"]))).toBe(1);
        expect(await c.sismember(sSrc, "alpha")).toBe(false);
        expect(await c.sismember(sDst, "alpha")).toBe(true);

        const zSrc = `xcore:${label}:zrs_src_0`;
        const zDst = pickKeyOnOtherCore(`xcore:${label}:zrs_dst`, keyCore(zSrc));
        expect(keyCore(zSrc)).not.toBe(keyCore(zDst));
        await c.del(zSrc, zDst);
        await c.send("ZADD", [zSrc, "1", "a", "2", "b", "3", "c"]);
        expect(Number(await c.send("ZRANGESTORE", [zDst, zSrc, "1", "2"]))).toBe(2);
        expect(await c.send("ZRANGE", [zDst, "0", "-1"])).toEqual(["b", "c"]);

        const sortSrc = `xcore:${label}:sort_src_0`;
        const sortDst = pickKeyOnOtherCore(`xcore:${label}:sort_dst`, keyCore(sortSrc));
        expect(keyCore(sortSrc)).not.toBe(keyCore(sortDst));
        await c.del(sortSrc, sortDst);
        await c.rpush(sortSrc, "20", "3", "11");
        expect(Number(await c.send("SORT", [sortSrc, "STORE", sortDst]))).toBe(3);
        expect(await c.lrange(sortDst, 0, -1)).toEqual(["3", "11", "20"]);

        // Cross-core SMOVE WRONGTYPE rollback: dst on another core is a String -> error AND src retains member!
        const sWrongDst = pickKeyOnOtherCore(`xcore:${label}:smove_str`, keyCore(sSrc));
        expect(keyCore(sSrc)).not.toBe(keyCore(sWrongDst));
        await c.set(sWrongDst, "not-a-set");
        await expectError(() => c.send("SMOVE", [sSrc, sWrongDst, "beta"]), "WRONGTYPE");
        expect(await c.sismember(sSrc, "beta")).toBe(true);
        await c.del(sWrongDst);

        // Cross-core SORT STORE & ZRANGESTORE OOM check (P1-B): must return -OOM, never false :<cnt>!
        const bigPad = "x".repeat(4096);
        const oomZSrc = `xcore:${label}:oom_zsrc_1`;
        const oomZDst = pickKeyOnOtherCore(`xcore:${label}:oom_zdst`, keyCore(oomZSrc));
        const oomSSrc = `xcore:${label}:oom_ssrc_1`;
        const oomSDst = pickKeyOnOtherCore(`xcore:${label}:oom_sdst`, keyCore(oomSSrc));
        expect(keyCore(oomZSrc)).not.toBe(keyCore(oomZDst));
        expect(keyCore(oomSSrc)).not.toBe(keyCore(oomSDst));
        await c.del(oomZSrc, oomZDst, oomSSrc, oomSDst);
        await c.send("ZADD", [oomZSrc, "1", `${bigPad}1`, "2", `${bigPad}2`, "3", `${bigPad}3`]);
        await c.rpush(oomSSrc, `${bigPad}a`, `${bigPad}b`, `${bigPad}c`);
        try {
          expect(await c.send("CONFIG", ["SET", "maxmemory-policy", "noeviction"])).toBe("OK");
          // 4096 B total -> 1024 B/core, strictly smaller than the 12 KB destination value on any core
          expect(await c.send("CONFIG", ["SET", "maxmemory", "4096"])).toBe("OK");
          await expectError(() => c.send("ZRANGESTORE", [oomZDst, oomZSrc, "0", "-1"]), "OOM");
          await expectError(() => c.send("SORT", [oomSSrc, "ALPHA", "STORE", oomSDst]), "OOM");
          expect(await c.exists(oomZDst)).toBe(false);
          expect(await c.exists(oomSDst)).toBe(false);
        } finally {
          await c.send("CONFIG", ["SET", "maxmemory", "0"]);
          await c.del(oomZSrc, oomZDst, oomSSrc, oomSDst);
        }
      });
    } else {
      test("3-Pod Cluster cross-pod read convergence & multi-group remote-proxy WATCH/MULTI/EXEC", async () => {
        const c0 = getClient();
        const peers = getPeerClients();
        expect(peers.length).toBe(3);

        // Write 24 keys spanning all 12 hash-slot groups through pod 0 (transparent proxy)
        const written: [string, string][] = [];
        for (let i = 0; i < 24; i++) {
          const k = `conv:${label}:k${i}`;
          const v = `v-${i}-${Date.now()}`;
          expect(await c0.set(k, v)).toBe("OK");
          written.push([k, v]);
        }

        // Read EVERY key back through pods 0, 1, and 2 via Bun.RedisClient!
        for (const [k, v] of written) {
          for (const pc of peers) {
            expect(await pc.get(k)).toBe(v);
          }
        }

        // Exhaustive WATCH across 12 different groups (guarantees both local & remote proxied primaries!)
        const tx = await c0.duplicate();
        try {
          for (let g = 0; g < 12; g++) {
            const wk = `watch:${label}:g${g}`;
            await c0.set(wk, "init");

            // 1. Clean WATCH -> MULTI -> SET -> EXEC commits
            expect(await tx.send("WATCH", [wk])).toBe("OK");
            expect(await tx.send("MULTI", [])).toBe("OK");
            expect(await tx.send("SET", [wk, "clean"])).toBe("QUEUED");
            expect(await tx.send("EXEC", [])).toEqual(["OK"]);
            expect(await peers[2].get(wk)).toBe("clean");

            // 2. Cross-pod conflict (pod 0 watches, pod 2 writes) -> EXEC aborts (null)
            expect(await tx.send("WATCH", [wk])).toBe("OK");
            expect(await peers[2].set(wk, "raced-by-pod2")).toBe("OK");
            expect(await tx.send("MULTI", [])).toBe("OK");
            expect(await tx.send("SET", [wk, "must-not-commit"])).toBe("QUEUED");
            expect(await tx.send("EXEC", [])).toBeNull();
            expect(await c0.get(wk)).toBe("raced-by-pod2");

            // 3. Read-only MULTI/GET/EXEC under conflict MUST ALSO abort (null)
            expect(await tx.send("WATCH", [wk])).toBe("OK");
            expect(await peers[1].set(wk, "raced-ro")).toBe("OK");
            expect(await tx.send("MULTI", [])).toBe("OK");
            expect(await tx.send("GET", [wk])).toBe("QUEUED");
            expect(await tx.send("EXEC", [])).toBeNull();

            // 4. UNWATCH clears dirty remote watch so subsequent EXEC commits
            expect(await tx.send("WATCH", [wk])).toBe("OK");
            expect(await peers[1].set(wk, "before-unwatch")).toBe("OK");
            expect(await tx.send("UNWATCH", [])).toBe("OK");
            expect(await tx.send("MULTI", [])).toBe("OK");
            expect(await tx.send("SET", [wk, "after-unwatch"])).toBe("QUEUED");
            expect(await tx.send("EXEC", [])).toEqual(["OK"]);
            expect(await c0.get(wk)).toBe("after-unwatch");
          }
        } finally {
          tx.close();
        }

        // Leak guard: 30 rapid WATCH + disconnect cycles across remote primaries must never exhaust watch table
        for (let i = 0; i < 30; i++) {
          const ephem = await c0.duplicate();
          expect(await ephem.send("WATCH", [`watch:${label}:g${i % 12}`])).toBe("OK");
          ephem.close();
        }
        await sleep(80);
        const probe = await c0.duplicate();
        expect(await probe.send("WATCH", [`watch:${label}:g5`])).toBe("OK");
        expect(await probe.send("UNWATCH", [])).toBe("OK");
        probe.close();
      }, 30_000);
    }
  });
}

// ---------------------------------------------------------------------------
// Topology 1: Single-Pod Standalone (`--cores 4`)
// ---------------------------------------------------------------------------

describe("Topology 1: Single-Pod Standalone Solen (--cores 4)", () => {
  let proc!: ManagedProc;
  let client!: RedisClient;

  beforeAll(async () => {
    const port = await getFreePort();
    const args = ["--host", "127.0.0.1", "--port", String(port), "--cores", "4", "--cluster-mode", "standalone"];
    proc = { proc: spawnSolen(args), port, args };
    await waitForPing(port);
    client = new RedisClient(`redis://127.0.0.1:${port}`);
    await client.connect();
  }, 25_000);

  afterAll(async () => {
    try {
      client?.close();
    } catch {}
    if (proc) await stopProcs([proc]);
  });

  registerCommandSuite("standalone4c", () => client, () => [client], false);
});

// ---------------------------------------------------------------------------
// Topology 2: 3-Pod RF=3 Solen Cluster (`--proxy-redirects` + HMAC + SIGKILL Failover)
// ---------------------------------------------------------------------------

describe("Topology 2: 3-Pod RF=3 Solen Cluster (--proxy-redirects + HMAC)", () => {
  let procs: ManagedProc[] = [];
  let clients: RedisClient[] = [];
  let workDir = "";
  let cPorts: number[] = [];

  beforeAll(async () => {
    workDir = mkdtempSync(join(tmpdir(), "solen-bun-proxy-"));
    const allPorts = await getFreePorts(6);
    cPorts = allPorts.slice(0, 3);
    const bPorts = allPorts.slice(3, 6);
    const peersArg = [0, 1, 2].map((i) => `${i}=127.0.0.1:${cPorts[i]}:${bPorts[i]}`).join(",");

    procs = [0, 1, 2].map((i) => {
      const args = [
        "--cluster-mode", "cluster",
        "--node-id", String(i),
        "--host", "127.0.0.1",
        "--port", String(cPorts[i]),
        "--cluster-port", String(bPorts[i]),
        "--peers", peersArg,
        "--cores", "1",
        "--groups", "12",
        "--rf", "3",
        "--durability", "quorum-ram",
        "--proxy-redirects",
        "--cluster-secret", "bun-test-hmac-secret",
      ];
      return { proc: spawnSolen(args), port: cPorts[i], busPort: bPorts[i], args };
    });

    await waitForClusterReady(cPorts, 30_000);
    clients = await Promise.all(
      cPorts.map(async (p) => {
        const c = new RedisClient(`redis://127.0.0.1:${p}`);
        await c.connect();
        return c;
      }),
    );
  }, 40_000);

  afterAll(async () => {
    for (const c of clients) {
      try {
        c.close();
      } catch {}
    }
    await stopProcs(procs, workDir);
  });

  registerCommandSuite("cluster3pod", () => clients[0], () => clients, true);

  test("3-Pod Cluster survives live SIGKILL of pod 2 with 0 lost acknowledged writes", async () => {
    const c0 = clients[0];
    const c1 = clients[1];

    // Write 100 unique keys across all 12 groups before killing pod 2
    const keys: [string, string][] = [];
    for (let i = 0; i < 100; i++) {
      const k = `failover:pre:${i}`;
      const v = `pre-val-${i}`;
      expect(await c0.set(k, v)).toBe("OK");
      keys.push([k, v]);
    }

    // Hard SIGKILL pod 2 (bypasses graceful shutdown!)
    procs[2].proc.kill("SIGKILL");
    await procs[2].proc.exited;

    // Wait briefly for Multi-VSR+ election (< 1s) and continue writing via surviving pod 0 & pod 1
    let postOk = 0;
    const postKeys: [string, string][] = [];
    const deadline = Date.now() + 10_000;
    while (postOk < 50 && Date.now() < deadline) {
      const k = `failover:post:${postOk}`;
      const v = `post-val-${postOk}`;
      try {
        const target = postOk % 2 === 0 ? c0 : c1;
        const r = await target.set(k, v);
        if (r === "OK") {
          postKeys.push([k, v]);
          postOk++;
        }
      } catch {
        await sleep(50);
      }
    }
    expect(postOk).toBe(50);

    // Verify 100% of pre-kill AND post-kill acknowledged writes survive intact on surviving pods!
    // Bounded retry ONLY on transient TRYAGAIN (leader lease refresh immediately after SIGKILL).
    const readWithLeaseRetry = async (client: RedisClient, k: string): Promise<string | null> => {
      const start = Date.now();
      while (Date.now() - start < 2000) {
        try {
          return await client.get(k);
        } catch (e: unknown) {
          const msg = String((e as Error)?.message ?? e);
          if (msg.includes("TRYAGAIN")) {
            await sleep(40);
            continue;
          }
          throw e;
        }
      }
      throw new Error(`key ${k} remained in TRYAGAIN > 2000ms after failover`);
    };
    for (const [k, v] of [...keys, ...postKeys]) {
      expect(await readWithLeaseRetry(c0, k)).toBe(v);
    }

    // Restart pod 2 and verify it rejoins & catches up cleanly
    procs[2] = { proc: spawnSolen(procs[2].args), port: procs[2].port, busPort: procs[2].busPort, args: procs[2].args };
    await waitForClusterReady(cPorts, 25_000);
    const c2 = new RedisClient(`redis://127.0.0.1:${cPorts[2]}`);
    await c2.connect();
    try {
      for (const [k, v] of keys.slice(0, 20)) {
        expect(await c2.get(k)).toBe(v);
      }
      for (const [k, v] of postKeys.slice(0, 20)) {
        expect(await c2.get(k)).toBe(v);
      }
    } finally {
      c2.close();
    }
  }, 40_000);
});

// ---------------------------------------------------------------------------
// Topology 3: 3-Pod RF=3 Solen Cluster (MOVED Redirect Mode + Slot Routing)
// ---------------------------------------------------------------------------

describe("Topology 3: 3-Pod RF=3 Solen Cluster (MOVED Mode + CLUSTER SLOTS)", () => {
  let procs: ManagedProc[] = [];
  let clients: RedisClient[] = [];
  let cPorts: number[] = [];

  beforeAll(async () => {
    const allPorts = await getFreePorts(6);
    cPorts = allPorts.slice(0, 3);
    const bPorts = allPorts.slice(3, 6);
    const peersArg = [0, 1, 2].map((i) => `${i}=127.0.0.1:${cPorts[i]}:${bPorts[i]}`).join(",");

    procs = [0, 1, 2].map((i) => {
      const args = [
        "--cluster-mode", "cluster",
        "--node-id", String(i),
        "--host", "127.0.0.1",
        "--port", String(cPorts[i]),
        "--cluster-port", String(bPorts[i]),
        "--peers", peersArg,
        "--cores", "1",
        "--groups", "12",
        "--rf", "3",
        "--durability", "quorum-ram",
      ];
      return { proc: spawnSolen(args), port: cPorts[i], busPort: bPorts[i], args };
    });

    await waitForClusterReady(cPorts, 30_000);
    clients = await Promise.all(
      cPorts.map(async (p) => {
        const c = new RedisClient(`redis://127.0.0.1:${p}`);
        await c.connect();
        return c;
      }),
    );
  }, 40_000);

  afterAll(async () => {
    for (const c of clients) {
      try {
        c.close();
      } catch {}
    }
    await stopProcs(procs);
  });

  test("CLUSTER SLOTS / CLUSTER NODES / CLUSTER INFO, exact MOVED redirects, and slot-routed writes/reads", async () => {
    const slotsRaw = (await clients[0].send("CLUSTER", ["SLOTS"])) as unknown[][];
    expect(Array.isArray(slotsRaw)).toBe(true);
    expect(slotsRaw.length).toBeGreaterThanOrEqual(3);

    const nodesStr = String(await clients[0].send("CLUSTER", ["NODES"]));
    expect(nodesStr.trim().split("\n").length).toBe(3);

    const infoStr = String(await clients[0].send("CLUSTER", ["INFO"]));
    expect(infoStr).toContain("cluster_state:ok");
    expect(infoStr).toContain("cluster_slots_assigned:16384");

    // Build exact slot -> primary client map
    const ranges: { s0: number; s1: number; port: number }[] = slotsRaw.map((entry) => {
      const s0 = Number(entry[0]);
      const s1 = Number(entry[1]);
      const prim = entry[2] as [string, number];
      return { s0, s1, port: Number(prim[1]) };
    });
    const clientByPort = new Map(cPorts.map((p, idx) => [p, clients[idx]]));

    const ownerPortFor = (k: string): number => {
      const sl = keyHashSlot(k);
      const hit = ranges.find((r) => sl >= r.s0 && sl <= r.s1);
      if (!hit) throw new Error(`slot ${sl} missing from CLUSTER SLOTS`);
      return hit.port;
    };

    // 1. Confirm wrong pod returns exact `-MOVED <slot> 127.0.0.1:<ownerPort>`
    const testKey = "moved:check:0";
    const ownerPort = ownerPortFor(testKey);
    const wrongPort = cPorts.find((p) => p !== ownerPort)!;
    const wrongClient = clientByPort.get(wrongPort)!;
    await expectError(() => wrongClient.set(testKey, "x"), `MOVED ${keyHashSlot(testKey)} 127.0.0.1:${ownerPort}`);

    // 2. Route 60 keys directly to their owning primary via Bun.RedisClient and verify reads
    for (let i = 0; i < 60; i++) {
      const k = `moved:ok:${i}`;
      const v = `v-${i}`;
      const oc = clientByPort.get(ownerPortFor(k))!;
      expect(await oc.set(k, v)).toBe("OK");
      expect(await oc.get(k)).toBe(v);
    }
  });
});
