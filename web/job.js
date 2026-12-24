// Runs one job, in a thread of its own. The page ends this thread to stop the job.
//
// The module exports `memory`, `alloc(len) -> address` and
// `run(address, len) -> answer`, and imports nothing. The answer has the address
// of the output in its high 32 bits, and the length in its low ones.

onmessage = ({ data: { module, max, input, shared } }) => {
  let memory, alloc, run;
  try {
    ({ memory, alloc, run } = new WebAssembly.Instance(module, {}).exports);
    if (!(memory instanceof WebAssembly.Memory)) throw new Error("the module does not export `memory`");
    for (const [name, export_] of Object.entries({ alloc, run })) {
      if (typeof export_ !== "function") throw new Error(`the module does not export \`${name}\``);
    }
  } catch (error) {
    // The browser had no memory for the module to start with.
    return postMessage({ invalid: String(error), refused: error instanceof RangeError });
  }
  const size = () => memory.buffer.byteLength;
  // The page reads the size of a shared memory by itself, while the job runs.
  postMessage({ started: size(), memory: shared ? memory : null });
  try {
    const address = alloc(input.length) >>> 0;
    part(memory, address, input.length, "`alloc` returned an address").set(input);
    const answer = BigInt.asUintN(64, run(address, input.length));
    const place = part(memory, Number(answer >> 32n), Number(answer & 0xffffffffn), "`run` returned an output");
    // A copy, because the memory ends with this thread.
    const output = place.slice();
    postMessage({ output, size: size() }, [output.buffer]);
  } catch (error) {
    // Some browsers leave the message out of the stack.
    const text = String(error);
    const stack = error.stack || "";
    const used = size();
    postMessage({ error: stack.includes(text) ? stack : `${text}\n${stack}`, size: used, refused: !grows(memory, max) });
  }
};

/**
 * Whether the browser gives the memory up to `max` pages. It does not say that it
 * refused some to the module, which then stops with an error like any other.
 */
function grows(memory, max) {
  try {
    memory.grow(max - memory.buffer.byteLength / 65536);
    return true;
  } catch {
    return false;
  }
}

function part(memory, address, len, what) {
  if (address + len > memory.buffer.byteLength) throw new Error(`${what} outside of the memory`);
  return new Uint8Array(memory.buffer, address, len);
}
