// Exercise arbitrary interleavings, including disconnects after any action.
// The single simulated portal returns the last parameter actually admitted.
const assert = require("node:assert/strict");

function backend() {
  let owner = null;
  let parameter;
  return {
    getQueueLength: () => 0,
    clearTransactionIfNeeded(id) {
      assert.equal(owner, null, "abandoned extended protocol was not synced");
    },
    async enqueue(id, frame, send) {
      const kind = String.fromCharCode(frame[0]);
      if (owner !== null) assert.equal(id, owner, "interleaved portal");
      if (kind === "B") parameter = frame[1];
      if (kind === "E") send(parameter);
      owner = kind === "S" || kind === "Q" ? null : id;
      return 1;
    },
  };
}

async function exercise(actions) {
  const server = {queryQueue: backend()};
  protectQueryCycles(server, {isInTransaction: () => false});
  const queue = server.queryQueue;
  const clients = new Map();
  const jobs = [];
  let serial = 0;

  function submit(id, kind) {
    if (kind === "X") {
      queue.clearQueueForHandler(id);
      jobs.push(queue.clearTransactionIfNeeded(id));
      clients.delete(id);
      return;
    }
    const bound = clients.get(id);
    // Interpret an invalid Execute as a fresh Bind, and a simple query
    // inside an extended cycle as Sync. Reconnect with a fresh handler.
    if (kind === "E" && !bound) kind = "B";
    if (kind === "Q" && clients.has(id)) kind = "S";
    const expected = kind === "B" ? ++serial : bound;
    if (kind === "S" || kind === "Q") clients.delete(id);
    else clients.set(id, expected);
    const frame = Buffer.from([kind.charCodeAt(0), expected || 0]);
    let replied = false;
    jobs.push(queue.enqueue(id, frame, value => {
      assert.equal(value, expected, "wrong client's parameter");
      replied = true;
    }).then(() => assert.equal(replied, kind === "E"), error => {
      assert.match(error.message, /^Handler disconnected$/);
    }));
  }

  const generations = new Map();
  for (const [client, kind] of actions) {
    const id = generations.get(client) || client;
    submit(id, kind);
    if (kind === "X") generations.set(client, id + 5);
    await new Promise(resolve => setImmediate(resolve));
  }
  for (const id of clients.keys()) submit(id, "S");
  await Promise.all(jobs);
  assert.equal(queue.getQueueLength(), 0);
  console.log("drained");
}

exercise(JSON.parse(process.argv[1]));
