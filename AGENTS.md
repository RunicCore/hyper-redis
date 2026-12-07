# hyper-redis: agent rules

`hyper-redis` is a full-featured RESP2/RESP3 Redis & Valkey client written in strict TypeScript for Node.js 24+ and native TypeScript runtimes, with zero runtime npm dependencies.

## Hard constraints

- **Strict TypeScript only:** Zero `any`, zero `as T` casts, zero `enum`, zero `namespace`, zero `Proxy`, zero decorators, and zero non-null assertions (`!`).
- **Dual typecheck & standalone Node build:** `tsconfig.json`, `tsconfig.node.json`, and `tsconfig.build.json` (standalone `dist/` build with zero optional peer packages) must all pass with zero errors.
- **Zero module-level mutable state in core (`src/` outside subpaths):** No module-level `let` bindings and no module-level heap constants (`Uint8Array`, `Uint16Array`, `Map`, `Set`, object/array literals). Buffers, decoders, CRC tables, and timers live on instances.
- **Pay only for what you reach:** Core (`src/index.ts` and everything it imports) imports zero symbols from optional peer packages. Optional integrations live strictly under `./realms`, `./di`, and `./schema` as optional `peerDependencies`.
- **No ad-hoc regexes for structured syntax:** Redis URIs, RESP2/RESP3 framing, cluster slot tags, and error prefixes use character-by-character scanners.
- **Day-1 hot path:** Zero-copy in-place scalar/string RESP decoding (slice only for owned binary `Uint8Array` values returned to callers), synchronous reply dispatch inside `onSocketData` (zero per-reply Promises on buffered chunks), strict framing-vs-decode error separation, `closing`/`closePromise` race guard, and `AbortSignal` racing with `{ once: true }` cleanup.
- **Host imports:** Import host capabilities only via package `#` subpaths (`#net`, `#tls`, `#crypto`, `#url`, `#buffer`, `#simd`), never directly from `node:*` in shared core files.

## Commands

- `npm run build` — standalone Node `dist/` ESM JS + `.d.ts` build.
- `npm run typecheck` — strict typecheck (`tsconfig.json` and `tsconfig.node.json`).
- `npm test` — unit tests under Node 24.
- `npm run test:conformance` — offline RESP2/RESP3, 1-byte TCP fragmentation fuzz, URI, and CRC16 conformance suite.
- `npm run test:integration` — Docker Redis/Sentinel/Cluster integration suites.

## Worktrees

- Work on a branch in a git worktree under `.worktrees/<name>`. Keep `main` clean.
