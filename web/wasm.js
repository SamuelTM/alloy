// Changes the memory that a WebAssembly module declares.
//
// A browser has nothing like the limits of Wasmtime: a page cannot refuse the
// growth of a memory. But the browser itself refuses growth past the maximum
// that the module declares, so the worker writes the limit of the job there.

/** Bytes in a page of WebAssembly memory. */
export const PAGE = 65536;
/** The most pages that a memory can have, which is 4 GB. */
const MAX_PAGES = 65536;
const MEMORY_SECTION = 5;

/** The module starts with more memory than the job declared. */
export class OverLimit extends Error {}

/** Reads a number in the LEB128 format. Returns it and the position after it. */
function read(bytes, at) {
  let value = 0;
  for (let scale = 1; ; scale *= 128) {
    const byte = bytes[at++];
    if (byte === undefined) throw new Error("the module ends too soon");
    value += (byte & 0x7f) * scale;
    if (byte < 0x80) return [value, at];
  }
}

function write(value) {
  const bytes = [];
  do {
    const rest = Math.floor(value / 128);
    bytes.push((value % 128) | (rest ? 0x80 : 0));
    value = rest;
  } while (value);
  return bytes;
}

/**
 * Returns the module with a memory that cannot pass `pages` pages, and how many
 * its memory can have. With `shared`, other threads can see that memory, and so
 * its size while the module runs.
 */
export function limit(module, pages, shared) {
  // After the 8 bytes that every module starts with, each section has a number
  // for its kind, its size, and its content.
  for (let at = 8; at < module.length; ) {
    const [size, start] = read(module, at + 1);
    if (module[at] !== MEMORY_SECTION) {
      at = start + size;
      continue;
    }
    const [count, flagsAt] = read(module, start);
    const flags = module[flagsAt];
    if (count !== 1 || flags > 3) throw new Error("the module must have one memory of 32 bits");
    let [min, next] = read(module, flagsAt + 1);
    let max = Math.min(pages, MAX_PAGES);
    if (flags & 1) max = Math.min(max, read(module, next)[0]);
    if (min > max) throw new OverLimit();
    // 1 says that a maximum follows, and 2 that the memory is shared.
    const memory = [1, shared ? 3 : 1, ...write(min), ...write(max)];
    const section = [MEMORY_SECTION, ...write(memory.length), ...memory];
    const rest = module.subarray(start + size);
    const changed = new Uint8Array(at + section.length + rest.length);
    changed.set(module.subarray(0, at));
    changed.set(section, at);
    changed.set(rest, at + section.length);
    return { code: changed, max };
  }
  // Without a memory of its own, the module fails when it starts.
  return { code: module, max: 0 };
}
