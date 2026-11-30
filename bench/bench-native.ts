import { env, exit } from '@hyperts/sys/process'

import { runBench } from './bench.ts'

async function main(): Promise<void> {
  const url = env['REDIS_URL'] ?? 'redis://127.0.0.1:16379'
  await runBench(url, 'hyper-redis (HyperTS Native)')
  exit(0)
}

main().catch((err: unknown) => {
  console.error(err)
  exit(1)
})
