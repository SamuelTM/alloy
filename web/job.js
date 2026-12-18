// Runs one job, in a thread of its own. The page ends this thread to stop the job.
//
// The module exports `memory`, `alloc(len) -> address` and
// `run(address, len) -> answer`, and imports nothing. The answer has the address
// of the output in its high 32 bits, and the length in its low ones.

onmessage = ({ data: { module, input, shared } }) => {
  let memory, alloc, run;
  try {
    ({ memory, alloc, run } = new WebAssembly.Instance(module, {}).exports);
    if (!(memory instanceof WebAssembly.Memory)) throw new Error("the module does not export `memory`");
    for (const [name, export_] of Object.entries({ alloc, run })) {
      if (typeof export_ !== "function") throw new Error(`the module does not export \`${name}\``);
    }
  } catch (error) {
    return postMessage({ invalid: String(error) });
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
    postMessage({ error: stack.includes(text) ? stack : `${text}\n${stack}`, size: size() });
  }
};

function part(memory, address, len, what) {
  if (address + len > memory.buffer.byteLength) throw new Error(`${what} outside of the memory`);
  return new Uint8Array(memory.buffer, address, len);
}
