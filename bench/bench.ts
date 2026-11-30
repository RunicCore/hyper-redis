import { RedisClient } from '../src/index.ts'

function computeMedian(values: readonly number[]): number {
  const sorted: number[] = []
  for (let i = 0; i < values.length; i += 1) {
    const v = values[i]
    if (v !== undefined) {
      sorted.push(v)
    }
  }
  sorted.sort((a, b) => a - b)
  const mid = Math.floor(sorted.length / 2)
  const hi = sorted[mid] ?? 0
  if (sorted.length % 2 === 1) {
    return hi
  }
  const lo = sorted[mid - 1] ?? hi
  return (lo + hi) / 2
}

function formatOps(ops: number, ms: number): string {
  if (ms <= 0) {
    return '0'
  }
  const s = String(Math.round((ops / ms) * 1000))
  let out = ''
  for (let i = 0; i < s.length; i += 1) {
    if (i > 0 && (s.length - i) % 3 === 0) {
      out += ','
    }
    out += s.charAt(i)
  }
  return out
}

async function runSequentialGet(
  client: RedisClient,
  keys: readonly string[],
  totalOps: number,
): Promise<number> {
  const keyCount = keys.length
  const t0 = performance.now()
  for (let i = 0; i < totalOps; i += 1) {
    const key = keys[i % keyCount]
    if (key !== undefined) {
      const val = await client.get(key)
      if (val === null) {
        throw new Error(`Unexpected null for key ${key}`)
      }
    }
  }
  return performance.now() - t0
}

async function runPipelinedGet(
  client: RedisClient,
  keys: readonly string[],
  batches: number,
  batchSize: number,
): Promise<number> {
  const keyCount = keys.length
  const t0 = performance.now()
  for (let b = 0; b < batches; b += 1) {
    const pipe = client.pipeline()
    for (let i = 0; i < batchSize; i += 1) {
      const key = keys[(b * batchSize + i) % keyCount]
      if (key !== undefined) {
        pipe.get(key)
      }
    }
    const results = await pipe.exec()
    if (results.length !== batchSize) {
      throw new Error(
        `Unexpected pipeline result length: expected ${batchSize}, got ${results.length}`,
      )
    }
  }
  return performance.now() - t0
}

async function runWideDecode(
  client: RedisClient,
  hash20Key: string,
  tenKeys: readonly string[],
  hgetallOps: number,
  mgetOps: number,
): Promise<number> {
  const t0 = performance.now()
  for (let i = 0; i < hgetallOps; i += 1) {
    const map = await client.hGetAll(hash20Key)
    if (map.size !== 20) {
      throw new Error(`Unexpected HGETALL size: expected 20, got ${map.size}`)
    }
  }
  for (let i = 0; i < mgetOps; i += 1) {
    const vals = await client.mGet(tenKeys)
    if (vals.length !== 10) {
      throw new Error(`Unexpected MGET length: expected 10, got ${vals.length}`)
    }
  }
  return performance.now() - t0
}

export async function runBench(
  redisUrl: string,
  label: string,
  rounds = 3,
): Promise<void> {
  const client = new RedisClient({
    url: redisUrl,
    reconnect: false,
  })

  const prefix = `bench:${Date.now()}:`
  const keys: string[] = []
  for (let i = 0; i < 100; i += 1) {
    keys.push(`${prefix}k:${i}`)
  }
  const hash50Key = `${prefix}h50`
  const hash20Key = `${prefix}h20`
  const tenKeys = keys.slice(0, 10)

  try {
    await client.connect()

    // Seed 100 keys + 50-field hash + 20-field hash
    const seedPairs: [string, string][] = []
    for (let i = 0; i < keys.length; i += 1) {
      const k = keys[i]
      if (k !== undefined) {
        seedPairs.push([k, `payload-value-${i}-0123456789abcdef`])
      }
    }
    await client.mSet(seedPairs)

    const fields50: [string, string][] = []
    for (let i = 0; i < 50; i += 1) {
      fields50.push([`field_${i}`, `hash50-value-${i}-0123456789`])
    }
    await client.hSet(hash50Key, fields50)

    const fields20: [string, string][] = []
    for (let i = 0; i < 20; i += 1) {
      fields20.push([`field_${i}`, `hash20-value-${i}-0123456789`])
    }
    await client.hSet(hash20Key, fields20)

    // Warmup: 500 sequential GETs
    await runSequentialGet(client, keys, 500)

    const seqOps = 5_000
    const pipeBatches = 50
    const pipeBatchSize = 100
    const pipeOps = pipeBatches * pipeBatchSize
    const hgetallOps = 2_000
    const mgetOps = 1_000
    const wideDecodedItems = hgetallOps * 20 + mgetOps * 10

    const seqTimes: number[] = []
    const pipeTimes: number[] = []
    const wideTimes: number[] = []

    console.log(`=== ${label} (RESP${client.negotiatedProtocol}, ${rounds} rounds) ===`)

    for (let r = 0; r < rounds; r += 1) {
      const seqMs = await runSequentialGet(client, keys, seqOps)
      seqTimes.push(seqMs)

      const pipeMs = await runPipelinedGet(client, keys, pipeBatches, pipeBatchSize)
      pipeTimes.push(pipeMs)

      const wideMs = await runWideDecode(client, hash20Key, tenKeys, hgetallOps, mgetOps)
      wideTimes.push(wideMs)

      console.log(
        `  round ${r + 1}: seq_get=${seqMs.toFixed(2)}ms | pipe_50x100=${pipeMs.toFixed(2)}ms | wide_decode=${wideMs.toFixed(2)}ms`,
      )
    }

    const seqMedian = computeMedian(seqTimes)
    const pipeMedian = computeMedian(pipeTimes)
    const wideMedian = computeMedian(wideTimes)

    console.log(
      `MEDIAN | ${label} | seq_get (5000 ops): ${seqMedian.toFixed(2)}ms (${formatOps(seqOps, seqMedian)} ops/s)`,
    )
    console.log(
      `MEDIAN | ${label} | pipe_50x100 (5000 ops): ${pipeMedian.toFixed(2)}ms (${formatOps(pipeOps, pipeMedian)} ops/s)`,
    )
    console.log(
      `MEDIAN | ${label} | wide_decode (50000 items): ${wideMedian.toFixed(2)}ms (${formatOps(wideDecodedItems, wideMedian)} items/s)`,
    )

    await client.unlink([...keys, hash50Key, hash20Key])
  } finally {
    await client.close()
  }
}
