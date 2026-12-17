# Runs before a job, in the process that becomes the job. It takes the amounts of GPU
# memory that the worker asks for, so that the worker can tell which process it is.
import ctypes, os, sys

try:
    cuda = ctypes.CDLL("libcuda.so.1")

    def call(name, *args):
        if error := getattr(cuda, name)(*args):
            raise RuntimeError(f"{name} returned {error}")

    device, context = ctypes.c_int(), ctypes.c_void_p()
    call("cuInit", 0)
    call("cuDeviceGet", ctypes.byref(device), 0)
    call("cuCtxCreate_v2", ctypes.byref(context), 0, device)
    os.write(0, b"y")
    while chunks := os.read(0, 1)[0]:
        call("cuMemAlloc_v2", ctypes.byref(ctypes.c_uint64()), ctypes.c_size_t(chunks << 21))
        os.write(0, b"y")
    # Otherwise the old memory is still counted when the job starts to use the GPU.
    call("cuCtxDestroy_v2", context)
except Exception:
    os.write(0, b"n")

# Becoming another program keeps the process id.
os.execv(sys.executable, [sys.executable, *sys.argv[1:]])
