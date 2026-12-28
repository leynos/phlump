// PGliteManager embeds this module in its generated Node listener.
// The pinned bridge queues individual messages. Keep its executor and
// transaction handling, but admit one extended query cycle at a time.
// In particular, an unnamed portal belongs to its client through Sync.
function protectQueryCycles(server, db) {
  const upstream = queueAdapter(server.queryQueue);
  server.queryQueue = scheduleFrames(upstream, trackProtocol(upstream, db));
}

function queueAdapter(upstream) {
  if (!upstream || typeof upstream.enqueue !== "function" ||
      typeof upstream.clearTransactionIfNeeded !== "function") {
    throw new Error("Incompatible PGlite query queue");
  }
  return {
    enqueue: upstream.enqueue.bind(upstream),
    clearTransactionIfNeeded: upstream.clearTransactionIfNeeded.bind(upstream),
    getQueueLength: () => upstream.getQueueLength(),
  };
}

const SYNC = "S";
const EXTENDED = new Set(["P", "B", "D", "C", "E"]);

function classifyFrame(frame) {
  const kind = String.fromCharCode(frame[0]);
  if (kind === SYNC) return "sync";
  return EXTENDED.has(kind) ? "extended" : "other";
}

// Protocol state belongs to the one backend, independent of queue length.
function trackProtocol(upstream, db) {
  let owner = null;
  let extended = false;

  async function release(id) {
    if (owner !== id) return;
    // A disconnect can arrive between Parse or Bind and Sync. Finish that
    // protocol cycle before the upstream queue decides whether to roll back.
    if (extended) {
      console.error("PHLUMP drain");
      await upstream.enqueue(id, Uint8Array.of(SYNC.charCodeAt(0), 0, 0, 0, 4), () => {});
      extended = false;
    }
    console.error("PHLUMP transaction=" + Boolean(db.isInTransaction()));
    await upstream.clearTransactionIfNeeded(id);
    owner = null;
  }

  async function execute({ id, frame, send }) {
    if (!frame) return release(id);
    const kind = classifyFrame(frame);
    if (kind === "extended") extended = true;
    const count = await upstream.enqueue(id, frame, send);
    if (kind === "sync") extended = false;
    owner = extended || db.isInTransaction() ? id : null;
    return count;
  }

  return {execute, owner: () => owner};
}

// Preserve arrival order among eligible jobs, allowing disconnect cleanup
// through even while a different client holds the transaction.
function scheduleFrames(upstream, protocol) {
  let busy = false;
  const pending = [];

  async function pump() {
    if (busy) return;
    busy = true;
    try {
      while (pending.length) {
        const owner = protocol.owner();
        const index = owner === null ? 0 :
          pending.findIndex(job => job.id === owner || !job.frame);
        if (index < 0) break;
        const [job] = pending.splice(index, 1);
        try {
          job.resolve(await protocol.execute(job));
        } catch (error) {
          console.error(job.frame ? "PHLUMP execute-failed" : "PHLUMP release-failed");
          job.reject(error);
        }
      }
    } finally {
      busy = false;
    }
  }

  function schedule(id, frame, send) {
    return new Promise((resolve, reject) => {
      pending.push({id, frame, send, resolve, reject});
      void pump();
    });
  }

  return {
    enqueue: schedule,
    getQueueLength: () => pending.length + upstream.getQueueLength(),
    clearQueueForHandler(id) {
      const initial = pending.length;
      for (let index = pending.length - 1; index >= 0; index--) {
        const job = pending[index];
        if (job.id === id && job.frame) {
          pending.splice(index, 1);
          job.reject(new Error("Handler disconnected"));
        }
      }
      const removed = initial - pending.length;
      if (removed) console.error("PHLUMP rejected=" + removed);
    },
    clearTransactionIfNeeded: id => schedule(id),
  };
}
