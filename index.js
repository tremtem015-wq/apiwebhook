import { onRequest } from "firebase-functions/v2/https";
import { onDocumentCreated } from "firebase-functions/v2/firestore";
import { onSchedule } from "firebase-functions/v2/scheduler";
import { initializeApp } from "firebase-admin/app";
import { getFirestore, FieldValue } from "firebase-admin/firestore";
import { createHash, randomUUID } from "node:crypto";

initializeApp();
const db = getFirestore();

const REQUEST_TIMEOUT_MS = 8000;
const WORK_MS = 100000;
const LOCK_MS = 115000;
const MAX_ATTEMPTS = 5;
const BATCH = 25;
const MAX_BODY_BYTES = 100000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const keyOf = (url) => createHash("sha1").update(url).digest("hex").slice(0, 20);

async function trySend(url, body) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const r = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
      signal: controller.signal
    });

    if (r.status === 429) {
      let retry = Number(r.headers.get("retry-after"));
      if (!retry) {
        try {
          retry = Number((await r.json()).retry_after);
        } catch {
          retry = 1;
        }
      }
      return { status: "limited", waitMs: Math.ceil((retry || 1) * 1000) };
    }

    if (r.ok) {
      const remaining = r.headers.get("x-ratelimit-remaining");
      const resetAfter = Number(r.headers.get("x-ratelimit-reset-after"));
      const waitMs = remaining === "0" && resetAfter ? Math.ceil(resetAfter * 1000) : 0;
      return { status: "sent", waitMs };
    }

    const gone = r.status === 404 || r.status === 401 || r.status === 403;
    return { status: "error", waitMs: gone ? 600000 : 30000 };
  } catch {
    return { status: "error", waitMs: 30000 };
  } finally {
    clearTimeout(timer);
  }
}

async function acquireLock(ref, owner) {
  return db.runTransaction(async (tx) => {
    const snap = await tx.get(ref);
    if (!snap.exists) return false;
    const lock = snap.data().lock;
    if (lock && lock.until > Date.now()) return false;
    tx.update(ref, { lock: { owner, until: Date.now() + LOCK_MS } });
    return true;
  });
}

async function releaseLock(ref, owner) {
  try {
    const snap = await ref.get();
    if (snap.exists && snap.data().lock && snap.data().lock.owner === owner) {
      await ref.update({ lock: FieldValue.delete() });
    }
  } catch {}
}

async function processServer(id) {
  const ref = db.collection("webhooks").doc(id);
  const owner = randomUUID();

  if (!(await acquireLock(ref, owner))) return;

  const end = Date.now() + WORK_MS;

  try {
    const snap = await ref.get();
    if (!snap.exists) return;

    const urls = snap.data().urls || [];
    if (urls.length === 0) return;

    const blocked = { ...(snap.data().limits || {}) };
    const queueRef = ref.collection("queue");

    while (Date.now() < end) {
      const q = await queueRef.orderBy("createdAt").limit(BATCH).get();
      if (q.empty) break;

      const now = Date.now();
      const free = urls
        .filter((u) => (blocked[keyOf(u)] || 0) <= now)
        .sort((a, b) => (blocked[keyOf(a)] || 0) - (blocked[keyOf(b)] || 0));

      if (free.length === 0) {
        const soonest = Math.min(...urls.map((u) => blocked[keyOf(u)] || 0));
        const wait = Math.max(soonest - now, 0);
        if (Date.now() + wait > end) break;
        await sleep(wait + 50);
        continue;
      }

      const jobs = q.docs.slice(0, free.length);
      const updates = {};

      await Promise.all(
        jobs.map(async (msg, i) => {
          const url = free[i];
          const data = msg.data();
          const result = await trySend(url, data.body);

          if (result.status === "sent") {
            await msg.ref.delete();
          } else if (result.status === "error") {
            const attempts = (data.attempts || 0) + 1;
            if (attempts >= MAX_ATTEMPTS) {
              await ref.collection("failed").doc(msg.id).set({ ...data, attempts, failedAt: Date.now() });
              await msg.ref.delete();
            } else {
              await msg.ref.update({ attempts });
            }
          }

          if (result.waitMs > 0) {
            const until = Date.now() + result.waitMs;
            blocked[keyOf(url)] = until;
            updates[`limits.${keyOf(url)}`] = until;
          }
        })
      );

      if (Object.keys(updates).length > 0) {
        try {
          await ref.update(updates);
        } catch {}
      }
    }
  } finally {
    await releaseLock(ref, owner);
  }
}

export const broadcast = onRequest(
  { cors: true, maxInstances: 100, concurrency: 80 },
  async (req, res) => {
    if (req.method !== "POST") {
      return res.status(405).json({ error: "POST only" });
    }

    const id = req.path.split("/").filter(Boolean)[0];
    const token = req.get("x-api-key");

    if (!id || !token) {
      return res.status(401).json({ error: "unauthorized" });
    }

    const ref = db.collection("webhooks").doc(id);
    const snap = await ref.get();

    if (!snap.exists || snap.data().token !== token) {
      return res.status(401).json({ error: "unauthorized" });
    }

    if ((snap.data().urls || []).length === 0) {
      return res.status(400).json({ error: "no webhook urls" });
    }

    const payload = req.body && Object.keys(req.body).length ? req.body : { content: "" };
    const body = JSON.stringify(payload);

    if (Buffer.byteLength(body) > MAX_BODY_BYTES) {
      return res.status(413).json({ error: "payload too large" });
    }

    const msg = await ref.collection("queue").add({
      body,
      attempts: 0,
      createdAt: Date.now()
    });

    res.status(202).json({ ok: true, queued: true, id: msg.id });
  }
);

export const processQueue = onDocumentCreated(
  { document: "webhooks/{id}/queue/{msgId}", timeoutSeconds: 120, maxInstances: 50 },
  async (event) => {
    await processServer(event.params.id);
  }
);

export const drainQueues = onSchedule(
  { schedule: "every 1 minutes", timeoutSeconds: 120 },
  async () => {
    const snap = await db.collectionGroup("queue").limit(200).get();
    const ids = new Set();

    snap.docs.forEach((d) => {
      const parent = d.ref.parent.parent;
      if (parent && parent.parent.id === "webhooks") ids.add(parent.id);
    });

    await Promise.all([...ids].map((id) => processServer(id)));
  }
);