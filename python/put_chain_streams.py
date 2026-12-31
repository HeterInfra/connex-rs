# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the Connex project
"""put_chain driven by CUDA streams: no application thread on the data path.

The sender's stream produces iteration i into a source slot and rings a
doorbell with cuStreamWriteValue32; the connex-rs progress thread sees the
doorbell, waits for the receiver's gate, puts the bytes and then writes the
receiver's flag. The receiver's stream waits for the flag with
cuStreamWaitValue32, consumes the data and opens the gate for the next
iteration with cuStreamWriteValue32. Neither side's CPU waits for a GPU or
for the network per iteration; the sender's CPU only arms chains ahead and
recycles source slots.

Control words live in pinned host memory (cuMemHostAlloc with DEVICEMAP),
one u32 per (peer, phase):

  sender   words[r][DOORBELL]   written by the sender's stream, read by its
                                progress thread (local; not registered)
  receiver words[0][GATE]       written by the receiver's stream, read by
                                the sender with one-sided gets (registered)
  receiver words[0][FLAG]       written by the sender with a put, waited on
                                by the receiver's stream (registered)

All counters start at 1 and compare cyclically, as CU_STREAM_WAIT_VALUE_GEQ
does, so they may wrap. The flag is written only after the data put has
completed remotely and its last word has been read back, so a stream that
waits for the flag sees the data (this holds over cuda_ipc from connex-rs
0.1.10 on; 0.1.9 could signal before a cuda_ipc copy finished).

Self-check: each receiver copies the first and last u32 of every iteration
it consumed into pinned host memory; both must equal the iteration number.

  python3 put_chain_streams.py [--receivers 1] [--size 4194304] [--iters 200]
          [--slots 2] [--sender-gpu 0] [--receiver-gpus 1]

Runs the sender and each receiver as separate processes on this host (GPU
ordinals as this process sees them); pick
the transport with UCX_TLS (e.g. cuda_ipc,cuda_copy,tcp,self or ^cuda_ipc).
Prints one JSON line and exits 1 on any stale or wrong word. Without a CUDA
driver or GPU it prints SKIP and exits 0. Needs only connex_rs and libcuda
(driver API through ctypes); sizes below UCX_ZCOPY_THRESH (4096) are refused
for GPU puts.
"""
import argparse
import ctypes
import json
import os
import subprocess
import sys
import time

DOORBELL, GATE, FLAG = 0, 1, 2
PHASES = 3
CU_MEMHOSTALLOC_PORTABLE = 0x01
CU_MEMHOSTALLOC_DEVICEMAP = 0x02
CU_STREAM_NON_BLOCKING = 0x1
CU_STREAM_WAIT_VALUE_GEQ = 0x0
CU_STREAM_WRITE_VALUE_DEFAULT = 0x0


class Cuda:
    """The few driver API calls this example needs, through ctypes."""

    def __init__(self, ordinal):
        self.lib = ctypes.CDLL("libcuda.so.1")
        self._check(self.lib.cuInit(0), "cuInit")
        dev = ctypes.c_int()
        self._check(self.lib.cuDeviceGet(ctypes.byref(dev), ordinal), "cuDeviceGet")
        ctx = ctypes.c_void_p()
        self._check(self.lib.cuDevicePrimaryCtxRetain(ctypes.byref(ctx), dev), "PrimaryCtxRetain")
        self._check(self.lib.cuCtxSetCurrent(ctx), "cuCtxSetCurrent")
        # The _v2 stream memory ops (CUDA >= 11.7) need no opt-in; the
        # original entry points need stream mem ops enabled in the driver.
        self.write_value = self._sym("cuStreamWriteValue32_v2", "cuStreamWriteValue32")
        self.wait_value = self._sym("cuStreamWaitValue32_v2", "cuStreamWaitValue32")
        for f in (self.write_value, self.wait_value):
            f.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint32, ctypes.c_uint]
        self.lib.cuMemsetD32Async.argtypes = [ctypes.c_uint64, ctypes.c_uint, ctypes.c_size_t,
                                              ctypes.c_void_p]
        self.lib.cuMemcpyDtoHAsync_v2.argtypes = [ctypes.c_void_p, ctypes.c_uint64,
                                                  ctypes.c_size_t, ctypes.c_void_p]
        self.lib.cuMemHostAlloc.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_size_t,
                                            ctypes.c_uint]
        self.lib.cuMemHostGetDevicePointer_v2.argtypes = [ctypes.POINTER(ctypes.c_uint64),
                                                          ctypes.c_void_p, ctypes.c_uint]
        self.lib.cuMemAlloc_v2.argtypes = [ctypes.POINTER(ctypes.c_uint64), ctypes.c_size_t]
        self.lib.cuStreamSynchronize.argtypes = [ctypes.c_void_p]
        self.lib.cuStreamQuery.argtypes = [ctypes.c_void_p]

    def _sym(self, *names):
        for n in names:
            try:
                return getattr(self.lib, n)
            except AttributeError:
                continue
        raise RuntimeError(f"libcuda has none of {names}")

    @staticmethod
    def _check(rc, what):
        if rc != 0:
            raise RuntimeError(f"{what} failed: CUresult {rc}")

    def stream(self):
        s = ctypes.c_void_p()
        self._check(self.lib.cuStreamCreate(ctypes.byref(s), CU_STREAM_NON_BLOCKING),
                    "cuStreamCreate")
        return s

    def host_words(self, n):
        """n u32 of zeroed pinned host memory: (ctypes array, host ptr, device ptr)."""
        p = ctypes.c_void_p()
        self._check(self.lib.cuMemHostAlloc(ctypes.byref(p), 4 * n,
                                            CU_MEMHOSTALLOC_PORTABLE | CU_MEMHOSTALLOC_DEVICEMAP),
                    "cuMemHostAlloc")
        arr = (ctypes.c_uint32 * n).from_address(p.value)
        ctypes.memset(p.value, 0, 4 * n)
        d = ctypes.c_uint64()
        self._check(self.lib.cuMemHostGetDevicePointer_v2(ctypes.byref(d), p, 0),
                    "cuMemHostGetDevicePointer")
        return arr, p.value, d.value

    def alloc(self, n):
        d = ctypes.c_uint64()
        self._check(self.lib.cuMemAlloc_v2(ctypes.byref(d), n), "cuMemAlloc")
        return d.value

    def memset32(self, ptr, val, count, s):
        self._check(self.lib.cuMemsetD32Async(ptr, val, count, s), "cuMemsetD32Async")

    def d2h(self, host, dev, n, s):
        self._check(self.lib.cuMemcpyDtoHAsync_v2(host, dev, n, s), "cuMemcpyDtoHAsync")

    def write32(self, s, dptr, val):
        self._check(self.write_value(s, dptr, val, CU_STREAM_WRITE_VALUE_DEFAULT),
                    "cuStreamWriteValue32")

    def wait32(self, s, dptr, val):
        self._check(self.wait_value(s, dptr, val, CU_STREAM_WAIT_VALUE_GEQ),
                    "cuStreamWaitValue32")

    def sync(self, s):
        self._check(self.lib.cuStreamSynchronize(s), "cuStreamSynchronize")


def word(base, peer, phase):
    """Address of the u32 for (peer, phase) in a words array at `base`."""
    return base + 4 * (peer * PHASES + phase)


def receiver(a):
    import connex_rs
    cu = Cuda(a.gpu)  # CUDA context before the engine
    e = connex_rs.Engine("pcs", 1 + a.index, listen_ip="127.0.0.1")
    s = cu.stream()
    dst = cu.alloc(a.size)
    words, wh, wd = cu.host_words(PHASES)  # one peer: the sender
    seen, seen_h, _ = cu.host_words(2 * a.iters)
    assert e.register_memory(dst, a.size) == 0
    assert e.register_memory(wh, 4 * PHASES) == 0
    words[GATE] = 1  # ready for iteration 1
    # Publish first: queueing the run below can block once the stream's
    # queue is full, and the stream only drains when the sender runs.
    print(json.dumps({"url": e.local_url, "dst": dst, "words": wh}), flush=True)
    # Queue the whole run on the stream; it blocks on each flag in turn.
    for i in range(1, a.iters + 1):
        cu.wait32(s, word(wd, 0, FLAG), i)
        cu.d2h(seen_h + 8 * (i - 1), dst, 4, s)
        cu.d2h(seen_h + 8 * (i - 1) + 4, dst + a.size - 4, 4, s)
        cu.write32(s, word(wd, 0, GATE), i + 1)  # dst is free for i + 1
    cu.sync(s)
    bad_first = sum(seen[2 * k] != k + 1 for k in range(a.iters))
    bad_last = sum(seen[2 * k + 1] != k + 1 for k in range(a.iters))
    print(json.dumps({"bad_first": bad_first, "bad_last": bad_last}), flush=True)
    sys.stdin.readline()  # keep the engine up until the sender is done
    e.close()


def sender(a, peers):
    import connex_rs
    cu = Cuda(a.gpu)
    e = connex_rs.Engine("pcs", 0, listen_ip="127.0.0.1")
    s = cu.stream()
    slots = [cu.alloc(a.size) for _ in range(a.slots)]
    for p in slots:
        assert e.register_memory(p, a.size) == 0
    words, wh, wd = cu.host_words(PHASES * len(peers))
    for p in peers:
        e.connect(p["url"])
    inflight = []  # (iteration, [transfers])
    t0 = time.perf_counter()
    for i in range(1, a.iters + 1):
        # Recycle the slot: chains of iteration i - slots must be done.
        if len(inflight) == a.slots:
            for t in inflight.pop(0)[1]:
                t.wait()
        src = slots[(i - 1) % a.slots]
        # Arm first, then queue the producer and the doorbells.
        ts = []
        for r, p in enumerate(peers):
            ts.append(e.put_chain(p["url"], doorbell=word(wh, r, DOORBELL), doorbell_val=i,
                                  gate=word(p["words"], 0, GATE), gate_val=i,
                                  src_ptr=src, dst_ptr=p["dst"], length=a.size,
                                  flag=word(p["words"], 0, FLAG), flag_val=i,
                                  queue=r, timeout_ms=30000, arm_timeout_ms=30000))
        cu.memset32(src, i, a.size // 4, s)  # stands in for a kernel
        for r in range(len(peers)):
            cu.write32(s, word(wd, r, DOORBELL), i)
        inflight.append((i, ts))
    for _, ts in inflight:
        for t in ts:
            t.wait()
    dt = time.perf_counter() - t0
    e.close()
    return dt


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("role", nargs="?", default="run", choices=["run", "receiver"])
    ap.add_argument("--receivers", type=int, default=1)
    ap.add_argument("--index", type=int, default=0)
    ap.add_argument("--size", type=int, default=4 << 20)
    ap.add_argument("--iters", type=int, default=200)
    ap.add_argument("--slots", type=int, default=2)
    ap.add_argument("--sender-gpu", type=int, default=0, help="device ordinal")
    ap.add_argument("--receiver-gpus", default=None,
                    help="comma list of ordinals, one per receiver (reused cyclically); "
                         "default 1, or 0 on a one-GPU host")
    ap.add_argument("--gpu", type=int, default=0, help=argparse.SUPPRESS)
    a = ap.parse_args()
    if a.size % 4 or a.size < 4096:
        sys.exit("--size must be a multiple of 4 and >= 4096")
    if a.role == "receiver":
        receiver(a)
        return
    try:
        lib = ctypes.CDLL("libcuda.so.1")
        n = ctypes.c_int()
        if lib.cuInit(0) != 0 or lib.cuDeviceGetCount(ctypes.byref(n)) != 0 or n.value < 1:
            raise OSError("no CUDA device")
    except OSError as err:
        print(f"SKIP: {err}")
        return
    gpus = (a.receiver_gpus or ("1" if n.value > 1 else "0")).split(",")
    a.gpu = a.sender_gpu
    procs, peers, results = [], [], []
    try:
        for r in range(a.receivers):
            p = subprocess.Popen([sys.executable, __file__, "receiver", "--index", str(r),
                                  "--gpu", gpus[r % len(gpus)], "--size", str(a.size),
                                  "--iters", str(a.iters)],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            procs.append(p)
            peers.append(json.loads(p.stdout.readline()))
        dt = sender(a, peers)
        for p in procs:
            results.append(json.loads(p.stdout.readline()))
            p.stdin.write("\n")
            p.stdin.close()
            p.wait(timeout=60)
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
    bad = sum(r["bad_first"] + r["bad_last"] for r in results)
    print(json.dumps({"type": "put_chain_streams", "tls": os.environ.get("UCX_TLS", ""),
                      "receivers": a.receivers, "size": a.size, "iters": a.iters,
                      "slots": a.slots, "us_per_iter": round(dt / a.iters * 1e6, 1),
                      "GBps": round(a.size * a.iters * a.receivers / dt / 1e9, 2),
                      "bad": bad, "per_receiver": results}))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
