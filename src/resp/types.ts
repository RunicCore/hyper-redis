export type Utf8Decoder = InstanceType<typeof TextDecoder>
export type Utf8Encoder = InstanceType<typeof TextEncoder>

export type RespArg = string | Uint8Array | number | bigint

export interface RespMapEntry {
  readonly key: RespValue
  readonly value: RespValue
}

export type RespValue =
  | { readonly kind: 'simple'; readonly value: string }
  | { readonly kind: 'error'; readonly prefix: string; readonly message: string }
  | { readonly kind: 'integer'; readonly value: number }
  | { readonly kind: 'bigint'; readonly value: bigint }
  | { readonly kind: 'bulk'; readonly bytes: Uint8Array }
  | { readonly kind: 'null' }
  | { readonly kind: 'boolean'; readonly value: boolean }
  | { readonly kind: 'double'; readonly value: number }
  | {
      readonly kind: 'verbatim'
      readonly format: string
      readonly bytes: Uint8Array
    }
  | { readonly kind: 'array'; readonly items: readonly RespValue[] }
  | { readonly kind: 'map'; readonly entries: readonly RespMapEntry[] }
  | { readonly kind: 'set'; readonly items: readonly RespValue[] }
  | { readonly kind: 'push'; readonly items: readonly RespValue[] }

export interface RespReply {
  readonly value: RespValue
  readonly attrs: readonly RespMapEntry[] | null
}

export interface RespDecoderLimits {
  readonly maxNestingDepth?: number
  readonly maxBulkBytes?: number
  readonly maxCollectionLen?: number
  readonly returnBuffers?: boolean
}
