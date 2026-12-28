// Measure the engine alone. The transport benchmark also exercises fresh clients.
import { createRequire } from 'node:module'
import { readFileSync } from 'node:fs'
import { performance } from 'node:perf_hooks'

const [root, countArg = '2100', budgetArg = '0'] = process.argv.slice(2)
const count = Number(countArg)
const budget = Number(budgetArg)
const require = createRequire(root + '/package.json')
const { PGlite } = require('@electric-sql/pglite')
const version = JSON.parse(readFileSync(root + '/node_modules/@electric-sql/pglite/package.json')).version
if (!Number.isInteger(count) || count < 1 || !Number.isInteger(budget) || budget < 0) {
  throw new Error('Expected a positive cycle count and a nonnegative recycle budget')
}
const sql = [
  'DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;',
  ...Array.from({length: 12}, (_, i) =>
    `CREATE TABLE t${i} (k integer PRIMARY KEY, slug text NOT NULL UNIQUE, payload jsonb);
     INSERT INTO t${i} VALUES (1, 'cycle', '{}');`),
].join('\n')
let db, done = 0
const resets = [], starts = []
function sample() {
  const {rss, heapUsed, arrayBuffers} = process.memoryUsage()
  console.log(JSON.stringify({version, count, budget, done, rss, heapUsed, arrayBuffers}))
}
try {
  for (; done < count;) {
    if (!db || (budget && done % budget === 0)) {
      await db?.close()
      const start = performance.now()
      db = new PGlite()
      await db.waitReady
      starts.push(performance.now() - start)
    }
    const start = performance.now()
    await db.exec(sql)
    resets.push(performance.now() - start)
    done++
    if (done === 1 || done % 100 === 0) sample()
  }
} catch (error) {
  console.error(String(error).slice(0, 500))
  process.exitCode = 1
} finally {
  sample()
  resets.sort((a,b) => a-b)
  console.log(JSON.stringify({version, done, budget, starts, medianMs: resets[Math.floor(done/2)],
    p95Ms: resets[Math.floor(done*0.95)], peakRssKiB: process.resourceUsage().maxRSS}))
  await db?.close()
}
