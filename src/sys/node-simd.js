export const U8x16 = {
  findByte(buf, byte, offset = 0) {
    const start = offset > 0 ? offset : 0
    for (let i = start; i < buf.length; i += 1) {
      if (buf[i] === byte) {
        return i
      }
    }
    return -1
  },
}
