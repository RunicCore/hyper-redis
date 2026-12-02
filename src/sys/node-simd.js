export const U8x16 = {
  findByte(buf, byteOffset, byte) {
    if (!Number.isInteger(byteOffset) || byteOffset < 0 || byteOffset > buf.length) {
      throw new RangeError(`U8x16.findByte: byteOffset ${byteOffset} out of range 0..${buf.length}`)
    }
    const target = byte & 0xff
    for (let i = byteOffset; i < buf.length; i += 1) {
      if (buf[i] === target) {
        return i
      }
    }
    return -1
  },
}
