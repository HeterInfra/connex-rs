# Changelog

## Unreleased

Collectives (first step of HeterInfra/connex#43):

- `Engine::group` / `Engine.group(urls)`: a fixed-membership group. Ranks
  are the sort order of the members' logical ids, the same on every member
  without a coordinator; each collective takes the next per-group sequence
  number, carried in the tag of each of its messages.
- `all_to_all_v` and `all_to_all`: one engine command per collective; the
  progress thread posts every per-peer receive and send as UCX tagged
  messages from the caller's host or GPU memory (no registration, no
  remote address exchange). Receive sizes are exchanged first (one 8-byte
  message per peer) unless the caller passes them. Zero sizes post
  nothing; a message of the wrong size, a peer failure or a timeout fails
  the collective and breaks the group (later collectives raise at once).
  The own slice is copied with a host memcpy (`copy_self=False` for GPU
  memory). Tests: `tests/coll.rs` (uneven, zero and 1 MiB slices,
  exchanged and known sizes, mismatch, missing member, peer death) and
  `python/test_coll.py` (2 to 4 processes).

Fixes:

- Put chains on endpoints without RDMA no longer read back the last data
  word before the flag. The readback was a 4-byte GET of the destination,
  usually GPU memory. Over TCP the peer's progress thread serves such a GET
  with a CUDA D2H copy and waits for it; when a stream of that process is
  parked in `cuStreamWaitValue32` on the same hardware queue (default
  `CUDA_DEVICE_MAX_CONNECTIONS=8`), the copy never runs and the peer's
  progress thread hangs inside `ucp_worker_progress`, stopping every chain
  of that rank. Seen as a rare combine stall (about once per 1000 layers)
  in 4 ranks on 4x A40 with cuda_ipc, and reproduced by
  `python/put_chain_streams.py` on 2x A40: with the readback the cuda_ipc
  chain hangs (also with `CUDA_DEVICE_MAX_CONNECTIONS=32`; the peer's
  thread blocks in UCX's lazy `cuStreamCreate` for its copy stream),
  without it all sizes pass with 0 stale words. Without RDMA the readback was not needed: a chain's put
  counts as done only when it is remotely complete (its own request and a
  flush), so the data is in place before the flag is sent. RDMA keeps the
  readback (GPU memory written by the NIC). `CONNEX_RS_CHAIN_READBACK=1`
  brings it back. Each chain also takes one round trip less (4 MiB over
  cuda_ipc: 381 us per iteration against 775 us with 0.1.10).
  Not fixed by this: chains into GPU memory over TCP (no cuda_ipc, no
  RDMA). There the peer's progress thread copies the data in itself, and
  it blocks the same way when the receiver parks a stream; such a
  receiver should wait on the host (now noted in the put_chain docs).

Debugging:

- `Engine.debug_dump(timeout_ms=2000)` (Rust `Engine::debug_dump`): a text
  dump of the progress thread's state, answered by that thread: armed chains
  per queue with their stage (doorbell, gate, data, readback, flag), time in
  that stage and the current doorbell word; in-flight RMAs with their age
  and flush state; rkey waits per peer; pending flushes and counters. If the
  thread does not answer in time (stuck inside a UCX or CUDA call), the
  result says so instead. The format is not stable.
- `Engine.progress_state()`: loop passes, the step of the current pass
  (`ucp_worker_progress`, `chains`, `sleep`, ...) and the time spent in it,
  read without the progress thread's help, so it works when the thread is
  stuck. Gate-open-to-flag latency is unchanged (median 95 to 100 us before
  and after on TCP loopback).
- `CONNEX_RS_STALL_DUMP_S=<seconds>` (read when the engine starts): the
  progress thread writes a `CONNEX_RS_STALL_DUMP` to stderr when an RMA or
  a chain step has made no progress for that long, once per stuck item. A
  chain waiting for its doorbell or for the peer's gate is not a stall.
  `stats()["stall_dumps"]` counts the dumps. `python/test_stall_dump.py`
  stops a peer process and checks the dump.
- With `CONNEX_RS_STALL_DUMP_S` set, a side thread also watches the progress
  loop from outside. When one pass of the loop lasts that long (the thread
  is stuck inside a UCX, CUDA or system call, so its own dump cannot run),
  it prints the step, the kernel state, wait channel and syscall of the
  thread, and makes the thread print its native stack through a signal
  handler (`SIGRTMIN+7`, `backtrace_symbols_fd`). No ptrace needed. Once per
  stuck pass.
- `CONNEX_RS_STALL_SIGNAL` picks that signal: a number or `RTMIN+<k>`
  (default `RTMIN+7`); `off` or `0` turns the stack capture off. If the
  application already has a handler on the signal, connex-rs leaves it
  alone, says so on stderr and prints the step line without the stack.

Docs:

- `put_chain`: over cuda_ipc, finish one transfer with each peer and region
  before a stream of the same process parks in `cuStreamWaitValue32`. In one
  application (4 ranks on 4x A40 in one host, UCX 1.16) the first cuda_ipc
  copy to a peer was held behind such a parked stream until the stream was
  released; every later transfer ran correctly with the stream wait. Minimal
  two-rank repros did not hang (A40, A100, L40S; UCX 1.16 and 1.21).

Examples:

- `python/put_chain_streams.py`: `put_chain` driven by CUDA streams. The
  sender's stream rings a doorbell with `cuStreamWriteValue32`, the
  receiver's stream waits for the flag with `cuStreamWaitValue32` and opens
  the gate for the next iteration; control words are pinned host memory, one
  u32 per (peer, phase). Driver API through ctypes, no torch. It checks the
  first and last word of every iteration on the GPU side and exits 1 on a
  stale one: 2x A40, 200 iterations, 0 stale with 0.1.10 over cuda_ipc and
  without it (16 KiB to 4 MiB, one and two receivers); 0.1.9 over cuda_ipc
  fails it (14 of 200 at 1 MiB, about half at 4 MiB).

## 0.1.10

Fixes:

- Puts (and `put_signal`) now complete only after their own UCX request has,
  not only after the endpoint flush they share. UCX's cuda_ipc transport
  flushes an endpoint at once (`ep_flush` is `uct_base_ep_flush`) while its
  copy is still running on the GPU, so over cuda_ipc a put could report
  completion, and `put_signal` send its message, before the bytes were in the
  peer's memory (UCX 1.16 to 1.20). Two ranks on one host, 2x A40, UCX 1.16,
  `UCX_TLS=cuda_ipc,cuda_copy,tcp,self`: 4 MiB `put_signal`, data stale when
  the signal arrived in 173 of 200 iterations before, 0 after (16 KiB and
  1 MiB: 0 both); a 4 MiB put now takes 0.32 ms (13 GB/s) instead of
  "completing" in 0.05 ms. Paths without cuda_ipc are unchanged.

## 0.1.9

Fixes:

- A panic in the progress thread now runs the same teardown as a shutdown
  before the UCP context is destroyed: endpoints force-closed, outstanding
  requests freed, registered regions unmapped, rkeys destroyed. Before, the
  unwind dropped the state field by field, the endpoint (and with it the
  context) first, so regions were never unmapped and rkeys were destroyed
  after `ucp_cleanup`. UCX builds with assertions (Ubuntu's libucx 1.20)
  abort in `ucp_cleanup` (`rcache.c: Assertion 'region->refcount == 0'`),
  which failed `progress_thread_panic_answers_callers` in CI. Shutdown also
  frees the requests it used to leak (UCX warned "not returned to mpool").
- The 256 KB TCP segment size is applied on UCX >= 1.17 too, which matches
  transport options only by their prefixed name (`TCP_TX_SEG_SIZE`); the
  bare name used before was ignored there ("invalid configurations") and
  TCP gets ran with 8 KB fragments (loopback, 64 MiB gets, UCX 1.20:
  1.8 -> 5.6 GB/s). UCX 1.16 keeps the bare name it requires.

## 0.1.8

Performance:

- `transfer_batch_sync` waits on the last op of the batch first. Ops to one
  peer complete roughly in order, so the other waits then return at once;
  waiting in posting order spun briefly and parked once per op. Connex's
  fragmented KV pull (`benchmarks/pd/rs_batch_read.py` in Connex, mlx5 RDMA
  loopback, host memory, 32768 x 4 KiB reads): caller CPU 50 ms per-op ->
  14 ms batched, wall 50 -> 43 ms.

## 0.1.7

Performance:

- Puts to one peer that are posted in the same progress pass share one
  endpoint flush, instead of one flush per put. An endpoint flush completes
  only after every earlier operation on that endpoint, so one flush covers
  them all. Batches of 64 async 4 KiB puts over TCP loopback: 37-53k to
  80-87k ops/s (`tests/put_rate.rs`, 3 runs each, median of 10 rounds).
- Batch RMA API: `Engine::rma_batch` and, in Python, `rma_batch` /
  `transfer_batch_sync` queue many reads or writes to one peer under one
  command-queue lock and one wakeup. Over TCP loopback this gains nothing
  over separate `put_async` calls, because the flush was the cost.
- `put_chain` gate polls back off to at most 50 us (was 200 us). Median
  time from the gate opening to the flag: 196 to 102 us
  (`tests/gate_latency.rs`).

Fixes:

- The event ring had 4096 fixed entries. When it was full, events were
  dropped, and a dropped invalidate or rkey reply broke the peer. The ring
  now doubles up to 2^18 entries, and it is drained after every UCX
  progress call instead of once the progress loop is idle. A regression
  test pushes 20000 events across the 32-bit index wrap.
- Crossed connect: when an endpoint is replaced, the rkeys of ops that are
  still waiting are requested again on the new endpoint. A request sent on
  the old one may never be answered.

## 0.1.6

Performance (numbers in the README, "Data-plane microbenchmarks"):

- Connect to first read over rc_mlx5: 0.3-1.7 s down to about 50 ms. The IB
  transports allocated their 10-40 MB buffer pools with transparent huge
  pages, a direct-compaction stall on a host with fragmented memory. The
  engine now sets `IB_ALLOC=mmap,heap` on its UCX config (unless
  `UCX_*_ALLOC` is set).
- `put_chain` over RDMA posts the data put, the readback of its last word
  and the flag put back to back, ordered by UCX worker fences, instead of
  waiting a round trip after each: 11.7 to 7.7 µs at 4 KB cross-host. The
  flag still lands only after the data (checked with a consumer that polls
  the flag and reads the data in GPU memory, 9000 chains, 0 stale).
  `CONNEX_RS_CHAIN_SERIAL=1` restores the serial steps.
- Puts post their completion flush right behind the put (one progress pass
  and, over TCP, about 10% less latency).
- A completion takes no lock and makes no futex wake when its waiter is
  still spinning.
- Idle CPU: an epoll wake by the timer no longer restarts the 500 µs busy
  poll (an idle engine used 0.5% of a core, now 0.03%), and armed chains
  back off to 50 µs after 100 ms and 100 µs after 1 s of idle (22% to 7% of
  a core while a chain waits).
- TCP: `TCP_TX_SEG_SIZE`/`TCP_RX_SEG_SIZE=256k` (unless set): reads over
  TCP 0.9 to 3.3 GB/s at 1 MB.
- Python: the wheel is stripped (2.5 MB to 0.43 MB, installed 9 MB to
  1 MB); `send_msg`/`put_signal` copy a `bytes` payload with one memcpy
  instead of item by item (1 MB message: 21 to 3.6 ms); copies of 64 KB or
  more in `write_bytes_to_buffer`/`read_bytes_from_buffer` release the GIL.

Fixes:

- `Op.is_done()` (Python) and `Completion::is_done` also report done when
  the progress thread has died; a caller that polls instead of waiting no
  longer loops forever, and its result is the "progress thread died" error.
- The listen/connect check against `UCX_NET_DEVICES` accepts an address on
  an alias (`eth0:1` belongs to `eth0`) and skips deny lists (`^...`).
- The idle wait never drops below 1 ms (a sub-millisecond heartbeat
  interval turned it back into a busy poll).
- A panic on the progress thread left every caller waiting forever. It now
  fails queued commands, ends waits with an error within 100 ms and marks
  the engine shut down.
- `Endpoint.wait_event` and `wait_peer` busy-polled a core for their whole
  timeout; they now sleep on the worker's event fd between progress calls.
- `op_timeouts` counted a timed-out op once more for its peer; it now
  counts each timed-out op once.
- `post_send_ptr`/`post_recv_ptr`: documented that a cancel deferred after
  a timed-out wait, or a dropped `Op`, keeps the memory in use.
- A failed accept is left to UCX on purpose (it already rejects and frees
  the connection request); documented at the call.
- An address on an interface that `UCX_NET_DEVICES` does not list (for
  example 127.0.0.1 with `UCX_NET_DEVICES=mlx5_0:1,ib0`) used to join,
  fail with "Destination is unreachable" and fail the same way on every
  reconnect. `listen` (and so `Engine(...)`) now refuses such an address,
  and `connect` a loopback one, with an error that names the interface. An
  IPoIB address of a listed RDMA device is accepted (rdmacm reaches it).
- Fenced `put_chain`: when posting the readback or flag op failed after the
  data put was posted, the chain completed at once and freed the scratch
  words the posted ops still pointed into. It now waits for every posted op.
- RDMA detection treated an exclusion list that removes every IB transport
  (`UCX_TLS=^ib`, `^rc,dc,ud`) as RDMA, so the fenced chain path and the
  IB-only config keys were used over TCP.

Tools: `cxrma`, a data-plane microbenchmark (latency, bandwidth, put_chain,
connect time, idle CPU, chain ordering check), host or GPU memory.

## 0.1.5

- RMA from or into registered GPU memory below UCX's zero-copy threshold is
  rejected with an error instead of crashing. Below that threshold UCX takes
  the short / bcopy protocols, which copy the buffer with the CPU: a 2 KB
  put from GPU memory segfaulted in `uct_rc_mlx5_ep_put_short` /
  `put_bcopy` (HPC-X 2.18, rc_mlx5), also inside `put_chain`. The threshold
  is `UCX_ZCOPY_THRESH`; connex-rs now sets it to 4096 on its UCX config
  when the variable is unset, so the limit is known (`gpu_rma_min()`). The
  0.1.4 "known limit" note is replaced by this check.
- `put_chain`: a `cancel` word (a local u32 only the CPU writes; nonzero
  cancels the chain while it waits for its doorbell or gate). The 0.1.4
  cancel value 0x7FFFFFFF in the doorbell could be overwritten by a stream
  write that was still queued; without a cancel word the old behaviour
  stays. Doorbell and gate comparisons are now cyclic (`(int32)(word - val)
  >= 0`, as `CU_STREAM_WAIT_VALUE_GEQ`), so counters may wrap past 2^32 and
  pass 0x7FFFFFFF.
- `put_chain` deadlines: `arm_timeout` bounds the doorbell wait (default
  none), and the whole gate wait is bounded by `timeout` (it polled
  forever). A gate that is not open is read again after a growing pause
  (2 µs doubling to 200 µs) instead of back to back, and the progress
  thread's poll interval while chains are armed grows with the idle time
  (5 µs, then 10 µs after 1 ms, 20 µs after 5 ms) instead of 5 µs forever.
- A cancelled request that UCX has not completed after the cancel is kept,
  with its buffer, until UCX completes it (it was freed after a bounded
  spin even if UCX could still write the buffer). `Stats.cancel_deferred`
  counts them.
- Python: `Engine.put_chain(..., cancel=0, arm_timeout_ms=None)`.
- An RMA or `put_chain` whose address range wraps around the address
  space (`addr + len` overflows) is rejected with an invalid-argument error.
  It used to pass the region lookup (the end wrapped to inside the region)
  and was posted with a huge length; over TCP the serving peer segfaulted.
- The CUDA driver is looked up again (at most every 100 ms) until found,
  under a lock. It was looked up once per process: an engine created before
  CUDA was initialised (Python: `connex_rs.Engine` before `torch.cuda`)
  left that and every later engine without CUDA support, so GPU memory was
  registered as host memory (no GPUDirect, `cuMemGetAddressRange` errors,
  and the small-GPU-RMA check above did not apply).
- `cx_forget_ep` walked the event ring with a 64-bit index against the
  32-bit head/tail counters; after 2^32 events it never terminated.
- `Engine.recv_msg(None)` returns None once the engine is closed (it waited
  forever). `wait_event` / `recv_msg` waiters are woken under their locks at
  shutdown, so none can miss it.
- At shutdown endpoints are force-closed before callers are told their
  operations were canceled, so no RDMA can land in buffers they then free.
- The command eventfd is closed when the last reference to the engine's
  shared state goes away, not in `shutdown`: a command racing `shutdown`
  could write to a reused descriptor.
- An unregister waits for this engine's own in-flight RMA from or into the
  region before unmapping it.
- Timeouts too large for `Instant` (e.g. `Duration::MAX`) mean "no
  deadline" instead of panicking.
- `Endpoint::listen` a second time fails (it replaced and leaked the first
  listener, which kept accepting); a listener whose address query fails is
  destroyed. `Endpoint::connect` validates the address before it drops the
  current link to the peer. The shim checks its event ring allocation.
- `CONNEX_RS_DEBUG` is read once, not on every event.
- Python: `stats()` reports `cancel_deferred` (both classes) and
  `closes_pending` / `anon_eps` (Engine); heartbeat defaults no longer
  overflow for huge intervals; docstrings list the `up` event and the -5
  (canceled) return code.
- Tests: the put_chain deadline test wires up before its 300 ms chains (it
  failed on rc_mlx5 when run with the other tests); the UCX environment is
  set once (concurrent `setenv` / `getenv` is a data race); CI runs clippy
  without features too; `rust-version = "1.82"`.
- README: heartbeat is off unless configured, crossed connects converge on
  the lower id's connection, return code -5, the GPU RMA size limit.

## 0.1.4

- `Engine.put_chain` (Rust and Python): an armed put that the progress
  thread runs on its own. It waits until a u32 in local memory (a
  "doorbell", typically written by a CUDA stream with
  `cuStreamWriteValue32`) reaches a value, optionally until a u32 in the
  peer's memory reaches a value (polled with one-sided reads; a credit
  gate for ring slots), then puts the data, reads its last word back, and
  puts a u32 flag to the peer. The peer can wait for the flag on the GPU
  (`cuStreamWaitValue32` on registered host memory) and use the data with
  no application thread on either side involved. The read-back makes the
  data visible before the flag also on GPUs that do not order inbound RDMA
  writes (GDR flush, as NCCL does). Chains with the same `queue` run in
  order; the value 0x7FFFFFFF in the doorbell or the gate cancels. While
  chains are armed the progress thread polls every few microseconds
  instead of sleeping (its timer slack is now 1 µs). Used by Connex's
  pipeline-parallel plugin for cross-host stage hops.
- Known limit: a very small put from GPU memory (16 bytes here) takes
  UCX's inline path, which reads the source with the CPU and crashes (HPC-X
  2.18 UCX, rc_mlx5, also with the memory handle given); stage small
  payloads in host memory. 16 KB and larger from GPU memory is fine.

## 0.1.3

- Simultaneous connects between two peers (each side connecting to the
  other at once, e.g. a link-up connect crossing the other side's first
  read) now converge on one link. Both sides keep the connection opened by
  the lower logical id: the higher side switches to it (no rejoin, its own
  connection closes after its in-flight operations complete, cached rkeys
  are fetched again), the lower side parks the other connection until the
  peer closes it. Previously each side replaced the other's endpoint: an
  in-flight read failed, a live peer was reported reset, and the engine
  could miss `PeerUp`. The engine now reports `PeerUp` exactly once per
  link. No wire change, and the decision needs no message exchange. With a
  0.1.2 peer, a crossing converges when the 0.1.2 side has the higher id;
  when it has the lower id it replaces the link as before (same failure as
  between two 0.1.2 peers, no worse).
- `Stats.crossed_connects` counts tie-breaks.
- Fix heap corruption when an `Op` was dropped while still posted (neither
  waited for nor canceled): its buffer was freed, and a later message with
  the posted receive's tag (e.g. from the peer's next incarnation) was
  written into freed memory. Dropping a pending op now leaks its buffer
  instead; `Endpoint::wait` with a timeout remains the way to give one up.
- Endpoints are identified by address, and UCX reuses a freed endpoint's
  address for the next one (typically the accepted reconnect of a
  restarted peer). Closing an endpoint now drops its still-queued events,
  so they cannot be taken for the new one, and a bind never closes an "old"
  endpoint that is the new one at the same address. Previously a restarted
  peer could have each new connection closed right after its hello.
- Tests: the heartbeat test starts its healthy window once the link is up
  (wire-up can exceed the window on loaded CI runners); the process-level
  SIGKILL test binds its listeners to port 0 instead of a fixed port that
  could already be in use.

## 0.1.2

- Fix a sender crash during wire-up across hosts: the 1-byte heartbeat
  payload lived in read-only memory, and when UCX sent it zero-copy (low
  zero-copy threshold without a registration cache) registering it with the
  NIC failed. The buffer is now writable.

## 0.1.1

- Python: `Engine.put_async`, a posted one-sided write that returns a handle
  to wait on later (used by the Connex SGLang PD transfer backend for
  non-blocking KV writes).

## 0.1.0

First release of connex-rs as its own repository (previously
`native/connex-rs` in the Connex repository), the default data plane of
[Connex](https://github.com/HeterInfra/connex) on RDMA hosts.

- Rust crate over UCX (`csrc/cxshim.c` compiled against the system UCX;
  `$UCX_HOME`, else `/opt/hpcx/ucx`, else `/usr`) and a PyO3 binding
  `connex_rs` (abi3 wheel, Python >= 3.8, built with maturin).
- `connex_rs.Engine`: one-sided RMA (get/put) on registered host or GPU
  memory with GPUDirect RDMA, `put_signal` (write, then a message that
  arrives after the data), plain messages, on a dedicated progress thread;
  the GIL is released while waiting. Implements the TransferEngine surface
  that `connex.pp` uses.
- Identity-keyed peers (`ip:port#model|stage|shard|replica`): a stage
  restarted under the same identity rejoins without restarting its chain.
- Peer-failure events within milliseconds from UCX endpoint errors;
  heartbeat (default 1 s / 3 s) and per-op timeouts for hung peers.
- Integration tests over real UCX (threads and processes), failure-detection
  benchmark (`cxbench`), RMA and churn scripts in `python/`.
- PyPI and crates.io package name: `connex-rs`.
