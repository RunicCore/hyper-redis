# hyper-redis: agent rules

`hyper-redis` is a full-featured RESP2/RESP3 Redis & Valkey client written in strict TypeScript for HyperTS native and Node.js 24+, with zero runtime npm dependencies.

## Hard constraints

- **Strict mode only:** Every file compiles under `@hyperts/compiler` `strict` mode with zero `//! level: checked` exceptions, zero `any`, zero `as T` casts, zero `enum`, zero `namespace`, zero `Proxy`, zero decorators under `cli.ts`, and zero non-null assertions (`!`).
- **Dual typecheck & standalone Node build:** `tsconfig.json` (`customConditions: ["native"]`), `tsconfig.node.json` (Node 24+), and `tsconfig.build.json` (`dist/` build requiring zero `@hyperts/*` packages) must all pass with zero errors.
- **Zero module-level heap state in core (`src/` outside subpaths):** No module-level `let` bindings and no module-level heap constants (`Uint8Array`, `Uint16Array`, `Map`, `Set`, object/array literals). Buffers, decoders, CRC tables, and timers live on instances.
- **Pay only for what you reach:** Core (`src/index.ts` and everything it imports) imports zero symbols from `@hyperts/threads`, `@hyperts/di`, or `@hyperts/schema`. Optional integrations live strictly under `./realms`, `./di`, and `./schema` as optional `peerDependencies`.
- **No ad-hoc regexes for structured syntax:** Redis URIs, RESP2/RESP3 framing, cluster slot tags, and error prefixes use character-by-character scanners.
- **Day-1 hot path:** Zero-copy in-place scalar/string RESP decoding (slice only for owned binary `Uint8Array` values returned to callers), synchronous reply dispatch inside `onSocketData` (zero per-reply Promises on buffered chunks), strict framing-vs-decode error separation, `closing`/`closePromise` race guard, and `AbortSignal` racing with `{ once: true }` cleanup.
- **Verified HyperTS strict-mode rules:**
  - `new TextDecoder()` takes 0 arguments and `decode(bytes)` takes 1 complete UTF-8 slice; export `type Utf8Decoder = InstanceType<typeof TextDecoder>`.
  - `Error` subclasses passing `ErrorOptions` to `super(message, options)` never declare an uninitialized `cause` field; construct custom `RedisError` subclasses via non-generic helpers when throwing inside generic methods.
  - Use a guarded forward copy loop instead of `Uint8Array.prototype.copyWithin`; use global `NaN`/`Infinity`/`-Infinity` instead of `Number.*`.
  - Never name a local variable `self` inside a class method (collides with HyperTS C `self_`).
  - Use a `class` instead of object-literal `get prop()` accessors; use non-generic acquire/release guards instead of generic `async` wrapper methods; use `async function*` generators instead of hand-rolled `AsyncIterableIterator` classes; branch with `instanceof` instead of calling methods on union receivers.
  - Always use 3-arg `socket.write(chunk, undefined, cb)` and `socket.end(undefined, undefined, cb)` for `@hyperts/sys/stream` compatibility.
  - Import host capabilities only via package `#` subpaths (`#net`, `#tls`, `#crypto`, `#url`, `#buffer`), never directly from `node:*` or `@hyperts/sys/*` in shared core files.

## Commands

- `npm run build` — standalone Node `dist/` ESM JS + `.d.ts` build (works with zero `@hyperts/*` packages).
- `npm run typecheck` — dual strict check (`tsconfig.json` native + `tsconfig.node.json` Node).
- `npm test` — unit tests under Node 24.
- `npm run test:conformance` — offline RESP2/RESP3, 1-byte TCP fragmentation fuzz, URI, and CRC16 conformance suite.
- `npm run test:integration` — Docker Redis/Sentinel/Cluster integration suites.
- Native strict build check: `HEAVY_WEIGHT=2 ~/Projects/hyperts/tools/heavy.sh node ~/Projects/hyperts/packages/compiler/core/cli.ts build <tsconfig> --check`

## Worktrees

- Work on a branch in a git worktree under `.worktrees/<name>`. Keep `main` clean.
