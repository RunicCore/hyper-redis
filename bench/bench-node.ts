import { runBench } from './bench.ts'

async function main(): Promise<void> {
  const url = process.env['REDIS_URL'] ?? 'redis://127.0.0.1:16379'
  await runBench(url, 'hyper-redis (Node 24)')
}

main().catch((err: unknown) => {
  console.error(err)
  process.exit(1)
})
