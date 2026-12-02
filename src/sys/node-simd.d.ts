export interface U8x16Simd {
  findByte(buf: Uint8Array, byteOffset: number, byte: number): number
}

export declare const U8x16: U8x16Simd
