// Observe only the messages admitted to the upstream executor. No database
// or socket timing can conceal a conflicting Bind in this test.
const assert = require("node:assert/strict");

async function run({frames, contenders, dropOwner, transaction}) {
  const observed = [];
  let active = transaction;
  const server = {queryQueue: {
    async enqueue(id, frame) {
      const kind = String.fromCharCode(frame[0]);
      observed.push([id, kind]);
      if (kind === "Q" && id === 0) active = false;
      return 1;
    },
    async clearTransactionIfNeeded(id) {
      observed.push([id, "rollback"]);
      active = false;
    },
    getQueueLength: () => 0,
  }};
  protectQueryCycles(server, {isInTransaction: () => active});
  const queue = server.queryQueue;
  const submit = (id, kind) => queue.enqueue(id, Buffer.from(kind), () => {});
  const waiting = [];
  for (const [index, frame] of Array.from(frames).entries()) {
    await submit(0, frame);
    for (const [offset, [at, cancel]] of contenders.entries()) {
      if (index !== at % frames.length) continue;
      const id = offset + 1;
      const request = submit(id, "Q");
      if (cancel) {
        queue.clearQueueForHandler(id);
        await assert.rejects(request, /Handler disconnected/);
        await queue.clearTransactionIfNeeded(id);
      } else {
        waiting.push(request);
      }
    }
  }
  if (dropOwner) {
    await queue.clearTransactionIfNeeded(0);
  } else {
    await submit(0, "S");
    if (transaction) await submit(0, "Q");
  }
  await Promise.all(waiting);
  assert.equal(queue.getQueueLength(), 0);
  return observed;
}

run(JSON.parse(process.argv[1])).then(result => console.log(JSON.stringify(result)));
