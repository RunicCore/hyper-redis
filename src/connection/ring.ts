const INITIAL_CAPACITY = 16
const SHRINK_THRESHOLD = 4096

export class RingQueue<T> {
  private buf: (T | undefined)[] = new Array<T | undefined>(INITIAL_CAPACITY)
  private head = 0
  private tail = 0
  private size = 0

  get length(): number {
    return this.size
  }

  get capacity(): number {
    return this.buf.length
  }

  push(item: T): void {
    if (this.size === this.buf.length) {
      this.grow()
    }
    this.buf[this.tail] = item
    this.tail = (this.tail + 1) & (this.buf.length - 1)
    this.size += 1
  }

  shift(): T | undefined {
    if (this.size === 0) {
      return undefined
    }
    const item = this.buf[this.head]
    this.buf[this.head] = undefined
    this.head = (this.head + 1) & (this.buf.length - 1)
    this.size -= 1
    if (this.size === 0) {
      if (this.buf.length > SHRINK_THRESHOLD) {
        this.buf = new Array<T | undefined>(INITIAL_CAPACITY)
      }
      this.head = 0
      this.tail = 0
    }
    return item
  }

  peek(): T | undefined {
    if (this.size === 0) {
      return undefined
    }
    return this.buf[this.head]
  }

  clear(): void {
    if (this.buf.length > SHRINK_THRESHOLD) {
      this.buf = new Array<T | undefined>(INITIAL_CAPACITY)
    } else {
      const mask = this.buf.length - 1
      for (let i = 0; i < this.size; i += 1) {
        this.buf[(this.head + i) & mask] = undefined
      }
    }
    this.head = 0
    this.tail = 0
    this.size = 0
  }

  drainAll(): T[] {
    const out: T[] = []
    while (this.size > 0) {
      const item = this.shift()
      if (item !== undefined) {
        out.push(item)
      }
    }
    return out
  }

  forEach(fn: (item: T) => void): void {
    const mask = this.buf.length - 1
    for (let i = 0; i < this.size; i += 1) {
      const item = this.buf[(this.head + i) & mask]
      if (item !== undefined) {
        fn(item)
      }
    }
  }

  removeOne(pred: (item: T) => boolean): T | undefined {
    const mask = this.buf.length - 1
    for (let i = 0; i < this.size; i += 1) {
      const idx = (this.head + i) & mask
      const item = this.buf[idx]
      if (item !== undefined && pred(item)) {
        if (i === 0) {
          return this.shift()
        }
        for (let j = i; j < this.size - 1; j += 1) {
          const dst = (this.head + j) & mask
          const src = (this.head + j + 1) & mask
          this.buf[dst] = this.buf[src]
        }
        this.tail = (this.tail - 1) & mask
        this.buf[this.tail] = undefined
        this.size -= 1
        if (this.size === 0) {
          if (this.buf.length > SHRINK_THRESHOLD) {
            this.buf = new Array<T | undefined>(INITIAL_CAPACITY)
          }
          this.head = 0
          this.tail = 0
        }
        return item
      }
    }
    return undefined
  }

  private grow(): void {
    const oldCap = this.buf.length
    const next = new Array<T | undefined>(oldCap * 2)
    const mask = oldCap - 1
    for (let i = 0; i < this.size; i += 1) {
      next[i] = this.buf[(this.head + i) & mask]
    }
    this.buf = next
    this.head = 0
    this.tail = this.size
  }
}
