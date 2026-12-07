import { readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

function isIdentStart(ch) {
  return (
    (ch >= 0x41 && ch <= 0x5a) ||
    (ch >= 0x61 && ch <= 0x7a) ||
    ch === 0x5f ||
    ch === 0x24
  )
}

function isIdentPart(ch) {
  return isIdentStart(ch) || (ch >= 0x30 && ch <= 0x39)
}

function isWhitespace(ch) {
  return ch === 0x20 || ch === 0x09 || ch === 0x0d || ch === 0x0a
}

function shouldRewriteRelativeTs(spec) {
  if (!spec.startsWith('./') && !spec.startsWith('../')) {
    return false
  }
  if (!spec.endsWith('.ts') || spec.endsWith('.d.ts')) {
    return false
  }
  return true
}

/**
 * Character-level lexical scanner that rewrites relative `.ts` module
 * specifiers to `.js` in TypeScript `.d.ts` declaration files without
 * using regular expressions.
 */
export function rewriteDtsExtensions(source) {
  const len = source.length
  const parts = []
  let copyFrom = 0
  let i = 0
  // Track whether the next string literal is a module specifier:
  // 'none' | 'expect-spec' | 'after-import'
  let state = 'none'

  while (i < len) {
    const ch = source.charCodeAt(i)

    // Whitespace preserves current expectation state
    if (isWhitespace(ch)) {
      i += 1
      continue
    }

    // Line comment: // ...
    if (ch === 0x2f && i + 1 < len && source.charCodeAt(i + 1) === 0x2f) {
      i += 2
      while (i < len && source.charCodeAt(i) !== 0x0a) {
        i += 1
      }
      continue
    }

    // Block comment: /* ... */
    if (ch === 0x2f && i + 1 < len && source.charCodeAt(i + 1) === 0x2a) {
      i += 2
      while (i + 1 < len) {
        if (
          source.charCodeAt(i) === 0x2a &&
          source.charCodeAt(i + 1) === 0x2f
        ) {
          i += 2
          break
        }
        i += 1
      }
      continue
    }

    // String literal: '...' or "..."
    if (ch === 0x27 || ch === 0x22) {
      const quote = ch
      const strStart = i
      i += 1
      while (i < len) {
        const c = source.charCodeAt(i)
        if (c === 0x5c) {
          // Escaped character
          i += 2
          continue
        }
        if (c === quote) {
          i += 1
          break
        }
        i += 1
      }
      const strEnd = i
      if (
        (state === 'expect-spec' || state === 'after-import') &&
        strEnd - strStart >= 2
      ) {
        const inner = source.slice(strStart + 1, strEnd - 1)
        if (shouldRewriteRelativeTs(inner)) {
          const rewritten = inner.slice(0, inner.length - 3) + '.js'
          parts.push(source.slice(copyFrom, strStart + 1))
          parts.push(rewritten)
          copyFrom = strEnd - 1
        }
      }
      state = 'none'
      continue
    }

    // Template literal: `...` (skip safely without treating contents as code)
    if (ch === 0x60) {
      i += 1
      while (i < len) {
        const c = source.charCodeAt(i)
        if (c === 0x5c) {
          i += 2
          continue
        }
        if (c === 0x60) {
          i += 1
          break
        }
        i += 1
      }
      state = 'none'
      continue
    }

    // Open paren immediately after `import` -> `import("./foo.ts")`
    if (ch === 0x28 && state === 'after-import') {
      state = 'expect-spec'
      i += 1
      continue
    }

    // Identifier / keyword
    if (isIdentStart(ch)) {
      const identStart = i
      i += 1
      while (i < len && isIdentPart(source.charCodeAt(i))) {
        i += 1
      }
      const word = source.slice(identStart, i)
      if (word === 'from') {
        state = 'expect-spec'
      } else if (word === 'import') {
        state = 'after-import'
      } else {
        state = 'none'
      }
      continue
    }

    // Any other punctuation resets state
    state = 'none'
    i += 1
  }

  if (parts.length === 0) {
    return source
  }
  parts.push(source.slice(copyFrom))
  return parts.join('')
}

function walkDtsFiles(dir, out) {
  const entries = readdirSync(dir)
  for (let i = 0; i < entries.length; i += 1) {
    const name = entries[i]
    const fullPath = join(dir, name)
    const st = statSync(fullPath)
    if (st.isDirectory()) {
      walkDtsFiles(fullPath, out)
    } else if (name.endsWith('.d.ts') && !name.endsWith('.map')) {
      out.push(fullPath)
    }
  }
}

const distDir = join(process.cwd(), 'dist')
const files = []
walkDtsFiles(distDir, files)

let changed = 0
for (let i = 0; i < files.length; i += 1) {
  const filePath = files[i]
  const before = readFileSync(filePath, 'utf8')
  const after = rewriteDtsExtensions(before)
  if (after !== before) {
    writeFileSync(filePath, after, 'utf8')
    changed += 1
  }
}

process.stdout.write(
  `fix-dts-extensions: scanned ${files.length} .d.ts files, rewrote ${changed}\n`,
)
