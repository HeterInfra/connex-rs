// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Connex project
//! Threaded data-plane engine on top of [`Endpoint`].
//!
//! One dedicated progress thread owns the UCX worker (single-threaded mode);
//! every other thread talks to it through a command queue and waits on a
//! completion, so callers (including Python with the GIL released) never
//! touch UCX directly and never have to call `progress` themselves. Peer
//! failures, heartbeats and rejoins are therefore handled even while the
//! application thread is busy.
//!
//! Data path: registered memory and one-sided RMA. A peer's region is
//! addressed by `(peer url, remote address)`, like Mooncake's
//! `transfer_sync_read(url, dst, src, len)`. The first access to a remote
//! region fetches its packed rkey over an active message and caches it per
//! peer incarnation. Unregistering a region that peers have fetched first
//! invalidates their cached rkeys and waits for their acknowledgements (and
//! for their in-flight RMA on it), so a recycled address can never be read
//! with a stale key.
//!
//! Signals: small active messages ([`Engine::send_msg`]) that are delivered
//! in order with the data the same sender put before them
//! ([`Engine::put_signal`] flushes the put first).
//!
//! Peer URL: `ip:port#model|stage|shard|replica`. The logical id in the URL
//! lets the reader bind the connection to the sender's identity, so a
//! restarted sender that comes back under the same id and address is the
//! same peer, and failure events name logical ids.

use crate::{
    deadline_in, debug_enabled, Endpoint, Error, Event, Heartbeat, LogicalId, MemRegion, Req,
    Result, Rkey,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

mod coll;
pub use coll::{AllToAllV, CollWork, Group};

const K_RKEY_REQ: u8 = 1;
const K_RKEY_REP: u8 = 2;
const K_INVAL: u8 = 3;
const K_INVAL_ACK: u8 = 4;
const K_MSG: u8 = 5;

/// Default deadline for one RMA when the caller gives none.
pub const DEFAULT_OP_TIMEOUT: Duration = Duration::from_secs(3);
/// How long an unregister waits for readers to drop their cached rkeys.
const INVAL_TIMEOUT: Duration = Duration::from_secs(1);

/// Op deadline `t` from now; a timeout too large to represent is a deadline
/// that never comes (about a century).
fn op_deadline(t: Duration) -> Instant {
    deadline_in(t)
        .or_else(|| deadline_in(Duration::from_secs(100 * 365 * 86_400)))
        .unwrap_or_else(Instant::now)
}

/// `addr..addr+len` does not wrap around the address space.
fn range_ok(addr: u64, len: u64) -> bool {
    addr.checked_add(len).is_some() && len <= isize::MAX as u64
}

/// `a..a+alen` lies inside `b..b+blen` (no overflow).
fn within(a: u64, alen: u64, b: u64, blen: u64) -> bool {
    match (a.checked_add(alen), b.checked_add(blen)) {
        (Some(ae), Some(be)) => a >= b && ae <= be,
        _ => false,
    }
}

/// Parsed peer URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerUrl {
    pub ip: String,
    pub port: u16,
    pub id: LogicalId,
}

impl PeerUrl {
    pub fn parse(url: &str) -> Result<Self> {
        let bad = || {
            Error::Invalid(format!(
                "bad connex-rs url {url:?} (want ip:port#model|stage|shard|replica)"
            ))
        };
        let (addr, id) = url.split_once('#').ok_or_else(bad)?;
        let (ip, port) = addr.rsplit_once(':').ok_or_else(bad)?;
        let port = port.parse().map_err(|_| bad())?;
        let id = LogicalId::decode(id).ok_or_else(bad)?;
        Ok(PeerUrl {
            ip: ip.trim_matches(|c| c == '[' || c == ']').to_string(),
            port,
            id,
        })
    }

    pub fn format(ip: &str, port: u16, id: &LogicalId) -> String {
        format!("{ip}:{port}#{}", id.encode())
    }
}

/// Where a message goes: a URL (connect on demand) or an already bound peer
/// (for example a reader that connected to us).
#[derive(Clone, Debug)]
pub enum Target {
    Url(PeerUrl),
    Id(LogicalId),
}

impl Target {
    fn id(&self) -> &LogicalId {
        match self {
            Target::Url(u) => &u.id,
            Target::Id(i) => i,
        }
    }
}

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub id: LogicalId,
    /// Address to listen on ("" or "0.0.0.0" = any).
    pub listen_ip: String,
    /// 0 = ephemeral.
    pub port: u16,
    /// Address advertised in [`Engine::local_url`] (defaults to listen_ip).
    pub advertise_ip: Option<String>,
    pub heartbeat: Option<Heartbeat>,
    /// Busy-poll this long after the last activity before sleeping on the
    /// worker's event fd. Lower = less CPU, higher = lower wake latency.
    pub spin: Duration,
}

impl EngineConfig {
    pub fn new(id: LogicalId, listen_ip: &str, port: u16) -> Self {
        EngineConfig {
            id,
            listen_ip: listen_ip.into(),
            port,
            advertise_ip: None,
            heartbeat: None,
            spin: Duration::from_micros(500),
        }
    }
}

/// Engine counters (leak checks, tests).
#[derive(Clone, Debug, Default)]
pub struct EngineStats {
    pub ep: crate::Stats,
    pub regions: usize,
    pub region_bytes: u64,
    pub remote_rkeys: usize,
    pub inflight: usize,
    pub rma_ok: u64,
    pub rma_err: u64,
    pub rkey_fetches: u64,
    pub invalidations: u64,
    pub op_timeouts: u64,
    pub wakeups: u64,
    /// State dumps written by CONNEX_RS_STALL_DUMP_S.
    pub stall_dumps: u64,
    /// Collectives started, failed, and their posted messages.
    pub colls: u64,
    pub coll_failures: u64,
    pub coll_msgs: u64,
    /// Collectives running now.
    pub colls_running: usize,
}

// ------------------------------------------------------------- completions

/// A completion a caller can wait on (set once by the progress thread).
///
/// The result lives in a `OnceLock`; the mutex and condvar are only for
/// callers that stopped spinning. The progress thread therefore takes the
/// lock and makes the futex-wake syscall only when somebody is parked
/// (`parked` and `flag` are a SeqCst Dekker pair: either the setter sees the
/// waiter or the waiter sees the flag).
pub struct Completion {
    r: std::sync::OnceLock<Result<()>>,
    m: Mutex<()>,
    cv: Condvar,
    flag: AtomicBool,
    parked: std::sync::atomic::AtomicU32,
    /// The engine's "progress thread died" flag (callers' completions).
    dead: Option<Arc<AtomicBool>>,
}

/// A waiter spins this long before sleeping on the condvar: most RMA on
/// RDMA completes within it, and a futex wake costs several µs.
const WAIT_SPIN: Duration = Duration::from_micros(30);

impl Completion {
    fn new() -> Arc<Self> {
        Self::make(None)
    }

    /// A completion a caller waits on: the wait ends with `Canceled` if
    /// the progress thread dies (panics) before it answers.
    fn for_caller(dead: &Arc<AtomicBool>) -> Arc<Self> {
        Self::make(Some(dead.clone()))
    }

    fn make(dead: Option<Arc<AtomicBool>>) -> Arc<Self> {
        Arc::new(Completion {
            r: std::sync::OnceLock::new(),
            m: Mutex::new(()),
            cv: Condvar::new(),
            flag: AtomicBool::new(false),
            parked: std::sync::atomic::AtomicU32::new(0),
            dead,
        })
    }

    fn is_dead(&self) -> bool {
        self.dead.as_ref().is_some_and(|d| d.load(Ordering::SeqCst))
    }

    fn set(&self, r: Result<()>) {
        if self.r.set(r).is_err() {
            return; // first result wins
        }
        self.flag.store(true, Ordering::SeqCst);
        if self.parked.load(Ordering::SeqCst) > 0 {
            drop(self.m.lock().unwrap());
            self.cv.notify_all();
        }
    }

    /// Done, or never will be: a caller that polls must also see a dead
    /// progress thread (its `result` is then the "died" error).
    pub fn is_done(&self) -> bool {
        self.flag.load(Ordering::Acquire) || self.is_dead()
    }

    fn result(&self) -> Option<Result<()>> {
        if !self.flag.load(Ordering::Acquire) {
            return self
                .is_dead()
                .then(|| Err(Error::Invalid("connex-rs progress thread died".into())));
        }
        self.r.get().cloned()
    }

    /// Waits for the result. `None` timeout waits forever. A wait that
    /// times out leaves the operation running (it has its own deadline).
    pub fn wait(&self, timeout: Option<Duration>) -> Option<Result<()>> {
        let t0 = Instant::now();
        while !self.flag.load(Ordering::Acquire) && t0.elapsed() < WAIT_SPIN {
            std::hint::spin_loop();
        }
        if self.flag.load(Ordering::Acquire) {
            return self.r.get().cloned();
        }
        let deadline = timeout.and_then(deadline_in);
        self.parked.fetch_add(1, Ordering::SeqCst);
        let mut g = self.m.lock().unwrap();
        let mut out = None;
        loop {
            if self.flag.load(Ordering::SeqCst) {
                out = self.r.get().cloned();
                break;
            }
            if self.is_dead() {
                out = Some(Err(Error::Invalid("connex-rs progress thread died".into())));
                break;
            }
            // Slices of at most 100 ms so that a dead progress thread is
            // noticed (it cannot answer any more).
            let now = Instant::now();
            let slice = Duration::from_millis(100);
            let step = match deadline {
                None => slice,
                Some(d) if now >= d => break,
                Some(d) => (d - now).min(slice),
            };
            g = self.cv.wait_timeout(g, step).unwrap().0;
        }
        drop(g);
        self.parked.fetch_sub(1, Ordering::SeqCst);
        out
    }
}

enum Cmd {
    Register {
        addr: u64,
        len: u64,
        cuda_ctx: usize,
        done: Arc<Completion>,
    },
    Unregister {
        addr: u64,
        done: Arc<Completion>,
    },
    Rma {
        cuda_ctx: usize,
        url: PeerUrl,
        is_put: bool,
        local: u64,
        remote: u64,
        len: u64,
        deadline: Instant,
        signal: Option<Vec<u8>>,
        done: Arc<Completion>,
    },
    Msg {
        to: Target,
        data: Vec<u8>,
        done: Arc<Completion>,
    },
    Chain {
        cuda_ctx: usize,
        url: PeerUrl,
        spec: ChainSpec,
        done: Arc<Completion>,
    },
    Connect {
        url: PeerUrl,
        done: Arc<Completion>,
    },
    Disconnect {
        peer: LogicalId,
        done: Arc<Completion>,
    },
    Stats {
        out: mpsc::Sender<EngineStats>,
    },
    /// Text dump of the progress thread's state (Engine::debug_dump).
    Dump {
        out: mpsc::Sender<String>,
    },
    /// Test hook: panics the progress thread.
    TestPanic,
    /// Test hook: the progress thread sleeps this long inside a command.
    TestBlock(Duration),
    /// One collective (all its per-peer messages).
    Coll {
        cuda_ctx: usize,
        req: Box<coll::CollReq>,
    },
}

struct Shared {
    cmds: Mutex<VecDeque<Cmd>>,
    cmd_fd: i32,
    sleeping: AtomicBool,
    stop: AtomicBool,
    /// Set (under the cmds lock) when the thread no longer takes commands.
    closed: AtomicBool,
    events: Mutex<VecDeque<Event>>,
    events_cv: Condvar,
    msgs: Mutex<VecDeque<(LogicalId, Vec<u8>)>>,
    msgs_cv: Condvar,
    wakeups: AtomicU64,
    /// The progress thread panicked: nothing will answer any more.
    dead: Arc<AtomicBool>,
    /// Progress-loop passes, the now_ns() at the start of the current pass
    /// and the step the thread is in (SITE_*): readable without the
    /// progress thread's help (Engine::progress_state), so a thread stuck
    /// inside a UCX or CUDA call still shows where.
    loops: AtomicU64,
    loop_ns: AtomicU64,
    site: AtomicU64,
    /// Kernel tid and pthread_t of the progress thread (0 until it runs),
    /// for the stall watchdog's native stack capture.
    tid: AtomicU64,
    pthread: AtomicU64,
}

const SITE_NAMES: [&str; 9] = [
    "start",
    "ucp_worker_progress",
    "commands",
    "events",
    "inflight",
    "chains",
    "flush",
    "unregister",
    "sleep",
];
const SITE_PROGRESS: u64 = 1;
const SITE_CMDS: u64 = 2;
const SITE_EVENTS: u64 = 3;
const SITE_INFLIGHT: u64 = 4;
const SITE_CHAINS: u64 = 5;
const SITE_FLUSH: u64 = 6;
const SITE_UNREG: u64 = 7;
const SITE_SLEEP: u64 = 8;

/// Where the progress thread is, read without its help.
#[derive(Clone, Debug)]
pub struct ProgressState {
    /// Progress-loop passes so far (stops moving when the thread is stuck).
    pub loops: u64,
    /// Step of the current pass (ucp_worker_progress, chains, sleep, ...).
    pub site: &'static str,
    /// Nanoseconds since the current pass started.
    pub pass_ns: u64,
    /// The thread has exited (shutdown or panic).
    pub stopped: bool,
}

impl Shared {
    /// Wakes `wait_event` / `recv_msg` callers after `stop` was set. The
    /// locks are taken so that a waiter between its `stop` check and its
    /// condvar wait cannot miss the notification.
    fn wake_waiters(&self) {
        drop(self.events.lock().unwrap_or_else(|e| e.into_inner()));
        self.events_cv.notify_all();
        drop(self.msgs.lock().unwrap_or_else(|e| e.into_inner()));
        self.msgs_cv.notify_all();
    }

    /// Queues several commands under one lock (and one wakeup).
    fn push_all(&self, cs: Vec<Cmd>) {
        {
            let mut q = self.cmds.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                drop(q);
                for c in cs {
                    fail_cmd(c, Error::Invalid("engine is shut down".into()));
                }
                return;
            }
            q.extend(cs);
        }
        if self.sleeping.load(Ordering::SeqCst) {
            self.kick();
        }
    }

    fn push(&self, c: Cmd) {
        {
            let mut q = self.cmds.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                drop(q);
                fail_cmd(c, Error::Invalid("engine is shut down".into()));
                return;
            }
            q.push_back(c);
        }
        if self.sleeping.load(Ordering::SeqCst) {
            self.kick();
        }
    }

    fn kick(&self) {
        let one: u64 = 1;
        unsafe { libc::write(self.cmd_fd, &one as *const u64 as *const libc::c_void, 8) };
    }
}

/// The command fd lives as long as anything can still kick it: a caller
/// racing `shutdown` may kick after the thread exited, and closing the fd
/// in `shutdown` let that write land in whatever file reused the number.
impl Drop for Shared {
    fn drop(&mut self) {
        unsafe { libc::close(self.cmd_fd) };
    }
}

/// The engine handle. Cheap to share between threads (`&self` methods).
pub struct Engine {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
    url: String,
    id: LogicalId,
    port: u16,
    managed: Mutex<HashMap<u64, (u64, usize)>>,
}

impl Engine {
    /// Starts the progress thread, creates the UCX context and listens.
    pub fn start(cfg: EngineConfig) -> Result<Engine> {
        let cmd_fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if cmd_fd < 0 {
            return Err(Error::Invalid("eventfd failed".into()));
        }
        let shared = Arc::new(Shared {
            cmds: Mutex::new(VecDeque::new()),
            cmd_fd,
            sleeping: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            events: Mutex::new(VecDeque::new()),
            events_cv: Condvar::new(),
            msgs: Mutex::new(VecDeque::new()),
            msgs_cv: Condvar::new(),
            wakeups: AtomicU64::new(0),
            dead: Arc::new(AtomicBool::new(false)),
            loops: AtomicU64::new(0),
            loop_ns: AtomicU64::new(crate::now_ns()),
            site: AtomicU64::new(0),
            tid: AtomicU64::new(0),
            pthread: AtomicU64::new(0),
        });
        let (tx, rx) = mpsc::channel();
        let sh = shared.clone();
        let c2 = cfg.clone();
        let cuda_ctx = crate::cuda_ctx_current();
        let thread = std::thread::Builder::new()
            .name(format!("connex-rs-{}", cfg.id.stage))
            .spawn(move || {
                // UCX resolves CUDA memory support (lanes for device memory)
                // when the context and endpoints are created, so the thread
                // that creates them needs the caller's CUDA context.
                crate::cuda_ctx_set(cuda_ctx);
                sh.tid
                    .store(unsafe { libc::gettid() } as u64, Ordering::SeqCst);
                sh.pthread
                    .store(unsafe { libc::pthread_self() } as u64, Ordering::SeqCst);
                let sh2 = sh.clone();
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run(c2, sh, tx, cuda_ctx)
                }));
                if r.is_err() {
                    // A bug, not a peer failure: fail everything instead of
                    // leaving callers waiting forever on a dead thread.
                    // (The unwind drops the state, whose Drop runs the same
                    // teardown as a shutdown: endpoints closed, requests
                    // freed, regions unmapped before the context goes.)
                    eprintln!("connex-rs: progress thread panicked; engine is shut down");
                    sh2.dead.store(true, Ordering::SeqCst);
                    sh2.stop.store(true, Ordering::SeqCst);
                    let left = {
                        let mut q = sh2.cmds.lock().unwrap_or_else(|e| e.into_inner());
                        sh2.closed.store(true, Ordering::SeqCst);
                        std::mem::take(&mut *q)
                    };
                    for c in left {
                        fail_cmd(c, Error::Invalid("connex-rs progress thread died".into()));
                    }
                    sh2.wake_waiters();
                }
            })
            .map_err(|e| Error::Invalid(format!("spawn: {e}")))?;
        let port = match rx.recv() {
            Ok(Ok(p)) => p,
            Ok(Err(e)) => {
                let _ = thread.join();
                return Err(e);
            }
            Err(_) => {
                let _ = thread.join();
                return Err(Error::Invalid("progress thread died".into()));
            }
        };
        let ip = cfg
            .advertise_ip
            .clone()
            .unwrap_or_else(|| cfg.listen_ip.clone());
        let url = PeerUrl::format(&ip, port, &cfg.id);
        if let Some(limit) = stall_dump_limit() {
            spawn_stall_watchdog(shared.clone(), limit, cfg.id.to_string());
        }
        Ok(Engine {
            shared,
            thread: Mutex::new(Some(thread)),
            url,
            id: cfg.id,
            port,
            managed: Mutex::new(HashMap::new()),
        })
    }

    pub fn local_url(&self) -> &str {
        &self.url
    }

    pub fn id(&self) -> &LogicalId {
        &self.id
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn is_running(&self) -> bool {
        self.thread.lock().unwrap().is_some()
    }

    fn call(
        &self,
        make: impl FnOnce(Arc<Completion>) -> Cmd,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let done = Completion::for_caller(&self.shared.dead);
        self.shared.push(make(done.clone()));
        done.wait(timeout).unwrap_or(Err(Error::Timeout))
    }

    /// Registers host or GPU memory for RMA (local or remote side).
    pub fn register(&self, addr: u64, len: u64) -> Result<()> {
        let cuda_ctx = crate::cuda_ctx_current();
        self.call(
            |done| Cmd::Register {
                addr,
                len,
                cuda_ctx,
                done,
            },
            None,
        )
    }

    /// Unregisters a region previously registered at exactly `addr`. Readers
    /// that fetched its rkey drop it first (bounded wait).
    pub fn unregister(&self, addr: u64) -> Result<()> {
        self.call(|done| Cmd::Unregister { addr, done }, None)
    }

    /// Allocates and registers page-aligned host memory.
    pub fn alloc_managed(&self, size: usize) -> Result<u64> {
        let mut p: *mut libc::c_void = std::ptr::null_mut();
        if unsafe { libc::posix_memalign(&mut p, 4096, size.max(1)) } != 0 {
            return Err(Error::Invalid("posix_memalign failed".into()));
        }
        let addr = p as u64;
        if let Err(e) = self.register(addr, size as u64) {
            unsafe { libc::free(p) };
            return Err(e);
        }
        self.managed.lock().unwrap().insert(addr, (addr, size));
        Ok(addr)
    }

    pub fn free_managed(&self, addr: u64) -> Result<()> {
        let Some(_) = self.managed.lock().unwrap().remove(&addr) else {
            if !self.is_running() {
                return Ok(()); // freed at shutdown
            }
            return Err(Error::Invalid(format!("{addr:#x} is not a managed buffer")));
        };
        let r = self.unregister(addr);
        unsafe { libc::free(addr as *mut libc::c_void) };
        r
    }

    /// Starts a one-sided read (`is_put` false: remote `src` -> local `dst`)
    /// or write. The op fails with a peer error when the peer dies, and with
    /// `Timeout` after `timeout` (the connection to the peer is then closed,
    /// which also stops any late DMA into `local`).
    pub fn rma_async(
        &self,
        url: &str,
        is_put: bool,
        local: u64,
        remote: u64,
        len: u64,
        timeout: Option<Duration>,
        signal: Option<Vec<u8>>,
    ) -> Result<Arc<Completion>> {
        let url = PeerUrl::parse(url)?;
        if !range_ok(local, len) || !range_ok(remote, len) {
            return Err(Error::Invalid(format!(
                "RMA range wraps: local {local:#x}, remote {remote:#x}, len {len}"
            )));
        }
        let done = Completion::for_caller(&self.shared.dead);
        let deadline = op_deadline(timeout.unwrap_or(DEFAULT_OP_TIMEOUT));
        self.shared.push(Cmd::Rma {
            cuda_ctx: crate::cuda_ctx_current(),
            url,
            is_put,
            local,
            remote,
            len,
            deadline,
            signal,
            done: done.clone(),
        });
        Ok(done)
    }

    /// Starts several one-sided reads (`is_put` false) or writes to one peer
    /// at once: `ops` are (local, remote, len). One command-queue lock for
    /// all of them, and the puts posted together share one endpoint flush.
    pub fn rma_batch(
        &self,
        url: &str,
        is_put: bool,
        ops: &[(u64, u64, u64)],
        timeout: Option<Duration>,
    ) -> Result<Vec<Arc<Completion>>> {
        let url = PeerUrl::parse(url)?;
        for &(local, remote, len) in ops {
            if !range_ok(local, len) || !range_ok(remote, len) {
                return Err(Error::Invalid(format!(
                    "RMA range wraps: local {local:#x}, remote {remote:#x}, len {len}"
                )));
            }
        }
        let deadline = op_deadline(timeout.unwrap_or(DEFAULT_OP_TIMEOUT));
        let cuda_ctx = crate::cuda_ctx_current();
        let mut out = Vec::with_capacity(ops.len());
        let mut cmds = Vec::with_capacity(ops.len());
        for &(local, remote, len) in ops {
            let done = Completion::for_caller(&self.shared.dead);
            out.push(done.clone());
            cmds.push(Cmd::Rma {
                cuda_ctx,
                url: url.clone(),
                is_put,
                local,
                remote,
                len,
                deadline,
                signal: None,
                done,
            });
        }
        self.shared.push_all(cmds);
        Ok(out)
    }

    /// Blocking one-sided read of `len` bytes at `src` in the peer at `url`
    /// into local `dst`.
    pub fn get(
        &self,
        url: &str,
        dst: u64,
        src: u64,
        len: u64,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let c = self.rma_async(url, false, dst, src, len, timeout, None)?;
        c.wait(None).unwrap()
    }

    /// Blocking one-sided write of local `src` to `dst` in the peer.
    pub fn put(
        &self,
        url: &str,
        src: u64,
        dst: u64,
        len: u64,
        timeout: Option<Duration>,
    ) -> Result<()> {
        let c = self.rma_async(url, true, src, dst, len, timeout, None)?;
        c.wait(None).unwrap()
    }

    /// Put, then (once the put is remotely complete) a signal message to the
    /// same peer. The peer sees the message only after the data is in place.
    pub fn put_signal(
        &self,
        url: &str,
        src: u64,
        dst: u64,
        len: u64,
        msg: Vec<u8>,
        timeout: Option<Duration>,
    ) -> Result<Arc<Completion>> {
        self.rma_async(url, true, src, dst, len, timeout, Some(msg))
    }

    /// An armed put chain (see [`ChainSpec`]): runs on the progress thread
    /// once the local doorbell reaches its value, without the caller.
    pub fn put_chain(&self, url: &str, spec: ChainSpec) -> Result<Arc<Completion>> {
        let url = PeerUrl::parse(url)?;
        if !range_ok(spec.src, spec.len) || !range_ok(spec.dst, spec.len) {
            return Err(Error::Invalid(format!(
                "put_chain range wraps: src {:#x}, dst {:#x}, len {}",
                spec.src, spec.dst, spec.len
            )));
        }
        let done = Completion::for_caller(&self.shared.dead);
        self.shared.push(Cmd::Chain {
            cuda_ctx: crate::cuda_ctx_current(),
            url,
            spec,
            done: done.clone(),
        });
        Ok(done)
    }

    /// Sends a message (signal) to a peer. Completes once handed to UCX.
    pub fn send_msg(&self, to: Target, data: Vec<u8>) -> Result<()> {
        self.call(|done| Cmd::Msg { to, data, done }, None)
    }

    /// Next received message, waiting up to `timeout` (None = forever).
    /// Returns None once the engine is shut down (and the queue is empty).
    pub fn recv_msg(&self, timeout: Option<Duration>) -> Option<(LogicalId, Vec<u8>)> {
        let mut g = self.shared.msgs.lock().unwrap();
        let deadline = timeout.and_then(deadline_in);
        loop {
            if let Some(m) = g.pop_front() {
                return Some(m);
            }
            if self.shared.stop.load(Ordering::SeqCst) {
                return None;
            }
            match deadline {
                None => g = self.shared.msgs_cv.wait(g).unwrap(),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        return None;
                    }
                    g = self.shared.msgs_cv.wait_timeout(g, d - now).unwrap().0;
                }
            }
        }
    }

    /// Connects (wires up) ahead of the first transfer.
    pub fn connect(&self, url: &str) -> Result<()> {
        let url = PeerUrl::parse(url)?;
        self.call(|done| Cmd::Connect { url, done }, None)
    }

    /// Closes the connection to `peer` (no event); in-flight ops fail.
    pub fn disconnect(&self, peer: &LogicalId) -> Result<()> {
        let peer = peer.clone();
        self.call(|done| Cmd::Disconnect { peer, done }, None)
    }

    /// Next peer event (joined / failed), waiting up to `timeout`.
    pub fn wait_event(&self, timeout: Option<Duration>) -> Option<Event> {
        let mut g = self.shared.events.lock().unwrap();
        let deadline = timeout.and_then(deadline_in);
        loop {
            if let Some(e) = g.pop_front() {
                return Some(e);
            }
            if self.shared.stop.load(Ordering::SeqCst) {
                return None;
            }
            match deadline {
                None => g = self.shared.events_cv.wait(g).unwrap(),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        return None;
                    }
                    g = self.shared.events_cv.wait_timeout(g, d - now).unwrap().0;
                }
            }
        }
    }

    pub fn stats(&self) -> EngineStats {
        let (tx, rx) = mpsc::channel();
        self.shared.push(Cmd::Stats { out: tx });
        let mut s = rx.recv_timeout(Duration::from_secs(5)).unwrap_or_default();
        s.wakeups = self.shared.wakeups.load(Ordering::Relaxed);
        s
    }

    /// Text dump of the progress thread's state: armed chains per queue
    /// (stage, time in it, doorbell word), in-flight RMAs (age, flush
    /// state), rkey waits, pending flushes and endpoint counters. Answered
    /// by the progress thread; if it does not answer within `timeout`, the
    /// result says so and gives `progress_state()` instead (a thread stuck
    /// inside a UCX or CUDA call cannot answer). For debugging: the format
    /// is not stable.
    pub fn debug_dump(&self, timeout: Duration) -> String {
        let (tx, rx) = mpsc::channel();
        self.shared.push(Cmd::Dump { out: tx });
        match rx.recv_timeout(timeout) {
            Ok(s) => s,
            Err(_) => {
                let p = self.progress_state();
                format!(
                    "connex-rs {}: progress thread did not answer within {:?}; \
                     loops {}, in {} for {:.1} ms, stopped {}\n",
                    self.url,
                    timeout,
                    p.loops,
                    p.site,
                    p.pass_ns as f64 / 1e6,
                    p.stopped
                )
            }
        }
    }

    /// Where the progress thread is (loop passes, current step, time in
    /// the current pass), read without its help.
    pub fn progress_state(&self) -> ProgressState {
        let sh = &self.shared;
        let site = sh.site.load(Ordering::Relaxed) as usize;
        ProgressState {
            loops: sh.loops.load(Ordering::Relaxed),
            site: SITE_NAMES.get(site).copied().unwrap_or("?"),
            pass_ns: crate::now_ns().saturating_sub(sh.loop_ns.load(Ordering::Relaxed)),
            stopped: sh.closed.load(Ordering::SeqCst) || sh.dead.load(Ordering::SeqCst),
        }
    }

    /// Test hook: makes the progress thread panic (checks that callers
    /// are answered instead of waiting forever).
    #[doc(hidden)]
    pub fn test_panic(&self) {
        self.shared.push(Cmd::TestPanic);
    }

    /// Test hook: the progress thread sleeps for `d` inside a command, as
    /// if stuck in a blocking call (exercises the stall watchdog).
    #[doc(hidden)]
    pub fn test_block(&self, d: Duration) {
        self.shared.push(Cmd::TestBlock(d));
    }

    /// Stops the progress thread (closes all endpoints). Idempotent.
    pub fn shutdown(&self) {
        let t = self.thread.lock().unwrap().take();
        if let Some(t) = t {
            self.shared.stop.store(true, Ordering::SeqCst);
            self.shared.kick();
            let _ = t.join();
            self.shared.wake_waiters();
            for (_, (p, _)) in self.managed.lock().unwrap().drain() {
                unsafe { libc::free(p as *mut libc::c_void) };
            }
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

// ------------------------------------------------------------ progress thread

struct LocalRegion {
    region: MemRegion,
    readers: HashSet<LogicalId>,
    dying: bool,
}

struct RemoteRegion {
    base: u64,
    len: u64,
    rkey: Rc<Rkey>,
}

struct WaitingRma {
    is_put: bool,
    local: u64,
    remote: u64,
    len: u64,
    deadline: Instant,
    signal: Option<Vec<u8>>,
    done: Arc<Completion>,
}

#[derive(Default)]
struct RemotePeer {
    regions: Vec<RemoteRegion>,
    /// Ops waiting for an rkey reply, by requested address.
    waiting: Vec<WaitingRma>,
    /// Addresses with an outstanding rkey request.
    requested: HashSet<u64>,
    /// Address the peer was last connected at.
    addr: Option<(String, u16)>,
    /// Invalidations whose ack waits for in-flight ops on the region.
    deferred_acks: Vec<u64>,
}

struct Inflight {
    peer: LogicalId,
    req: Req,
    base: u64,
    /// Local buffer of the op (an unregister of it waits for the op).
    local: u64,
    len: u64,
    _rkey: Rc<Rkey>,
    deadline: Instant,
    /// Puts complete only once remotely complete (flush after the put).
    is_put: bool,
    /// Put + signal: after the flush, send this message.
    signal: Option<Vec<u8>>,
    flushing: bool,
    /// A put posted this pass: gets the peer's one flush of the pass.
    await_flush: bool,
    /// That flush, shared by the puts it covers; the op also waits for its
    /// own `req`.
    shared: Option<Rc<RefCell<SharedFlush>>>,
    done: Arc<Completion>,
    /// When it was posted (state dumps).
    posted: Instant,
    /// Already reported by a stall dump.
    dumped: bool,
}

/// One endpoint flush covering every put posted to the peer before it.
struct SharedFlush {
    req: Req,
    res: Option<Result<()>>,
}

impl SharedFlush {
    fn poll(&mut self) -> Option<Result<()>> {
        if self.res.is_none() {
            self.res = self.req.test();
        }
        self.res.clone()
    }
}

/// A put chain: the progress thread waits until the u32 at the local
/// `doorbell` address reaches `doorbell_val` (typically written by a GPU
/// stream with `cuStreamWriteValue32`), then until the u32 at the peer's
/// `gate` address reaches `gate_val` (polled with one-sided reads, backing
/// off while it does not), then puts `len` bytes from local `src` to the
/// peer's `dst`, reads its last word back (so the data is in the peer's
/// memory even where a GPU does not order RDMA writes), then puts the u32
/// `flag_val` to the peer's `flag` address. The peer can therefore wait for
/// `flag` (e.g. `cuStreamWaitValue32` on host memory) and then use the data,
/// with no thread of either side's application on the path. Chains with
/// the same `queue` run strictly in order. Zero addresses skip a step.
///
/// "Reaches" is a cyclic comparison, `(int32)(word - val) >= 0`, the same
/// as `CU_STREAM_WAIT_VALUE_GEQ`, so counters may wrap around 2^32.
///
/// Cancel: with a `cancel` address, a nonzero u32 there cancels the chain
/// while it waits for the doorbell or the gate. Only the application's CPU
/// should write that word: a doorbell value can be overwritten by a stream
/// write that was still queued. Without one (0.1.4 behaviour), the value
/// 0x7FFFFFFF in the doorbell or the gate cancels.
///
/// Deadlines: `arm_timeout` bounds the doorbell wait (None: forever);
/// `timeout` bounds each RMA and the whole gate wait.
#[derive(Clone, Debug, Default)]
pub struct ChainSpec {
    pub doorbell: u64,
    pub doorbell_val: u32,
    pub gate: u64,
    pub gate_val: u32,
    pub src: u64,
    pub dst: u64,
    pub len: u64,
    pub flag: u64,
    pub flag_val: u32,
    pub queue: u64,
    /// Deadline of each RMA of the chain and of the gate wait.
    pub timeout: Option<Duration>,
    /// Local u32 that cancels the chain when nonzero (0: none, see above).
    pub cancel: u64,
    /// Deadline of the doorbell wait (None: forever).
    pub arm_timeout: Option<Duration>,
}

/// Pause between two doorbell polls of the progress thread after `idle`
/// without work.
fn chain_poll_pause(idle: Duration) -> Duration {
    if idle < Duration::from_millis(1) {
        Duration::from_micros(5)
    } else if idle < Duration::from_millis(5) {
        Duration::from_micros(10)
    } else if idle < Duration::from_millis(100) {
        Duration::from_micros(20)
    } else if idle < Duration::from_secs(1) {
        // nothing for 100 ms (no step in flight): 0.2 -> ~0.1 cores
        Duration::from_micros(50)
    } else {
        Duration::from_micros(100)
    }
}

/// `word` has reached `val` in the cyclic order of u32 counters.
#[inline]
pub fn reached(word: u32, val: u32) -> bool {
    (word.wrapping_sub(val) as i32) >= 0
}

/// Gate polls back off from this ...
const GATE_POLL_MIN: Duration = Duration::from_micros(2);
/// ... up to this between two one-sided reads of a gate that is not open.
const GATE_POLL_MAX: Duration = Duration::from_micros(50);

const CANCEL: u32 = 0x7FFF_FFFF;
/// One RMA of the fenced chain sequence: (is_put, local, remote, len,
/// remote region base, its rkey, local memory handle).
type FencedOp = (bool, u64, u64, u64, u64, Rc<Rkey>, *mut std::ffi::c_void);

/// Chain stage: the fenced put / readback / flag sequence is posted.
const FENCED: u8 = 10;

struct Chain {
    peer: LogicalId,
    spec: ChainSpec,
    stage: u8,
    cur: Option<Arc<Completion>>,
    /// Fenced path: the data put and the readback, done before `cur`.
    fenced: Vec<Arc<Completion>>,
    /// Gate read destination and flag put source (host, unregistered).
    scratch: Box<[u32; 2]>,
    done: Arc<Completion>,
    /// When the chain was armed / started waiting for the gate.
    armed: Instant,
    gate_since: Option<Instant>,
    /// Next gate read not before this; current backoff.
    gate_next: Instant,
    gate_backoff: Duration,
    /// Stage seen at the last step and since when (state dumps).
    seen_stage: u8,
    stage_at: Instant,
    /// Already reported by a stall dump.
    dumped: bool,
}

impl Chain {
    fn canceled(&self, word: u32) -> bool {
        if self.spec.cancel != 0 {
            let c = unsafe { std::ptr::read_volatile(self.spec.cancel as *const u32) };
            c != 0
        } else {
            word == CANCEL
        }
    }
}

struct PendingUnreg {
    addr: u64,
    acks: HashSet<LogicalId>,
    deadline: Instant,
    done: Arc<Completion>,
}

struct State {
    ep: Endpoint,
    sh: Arc<Shared>,
    local: BTreeMap<u64, LocalRegion>,
    remote: HashMap<LogicalId, RemotePeer>,
    inflight: Vec<Inflight>,
    chains: HashMap<u64, VecDeque<Chain>>,
    /// Running collectives (coll.rs).
    colls: Vec<coll::Coll>,
    unreg: Vec<PendingUnreg>,
    /// Requests whose callers were already answered (peer closed); UCX
    /// completes them with an error later and they are freed then.
    orphans: Vec<Req>,
    /// Peers with puts posted since the last flush_batch.
    need_flush: Vec<LogicalId>,
    flushes: Vec<Rc<RefCell<SharedFlush>>>,
    /// Our connects waiting for their first flush (-> PeerUp).
    pending_up: Vec<(LogicalId, Req)>,
    /// PeerJoined events still to come from our own connects (Endpoint
    /// emits one per connect); any other join is the peer's hello.
    own_joins: HashMap<LogicalId, u32>,
    /// Peers whose current link was reported up (PeerUp once per link).
    up: HashSet<LogicalId>,
    cuda_ctx: usize,
    stats: EngineStats,
    /// Smallest RMA allowed on registered GPU memory (crate::gpu_rma_min).
    gpu_rma_min: u64,
    /// RDMA context: put chains use the fenced sequence.
    rdma: bool,
    /// Serial chains read back the last data word before the flag. Needed
    /// only over RDMA (GPU memory written by the NIC); elsewhere a put is
    /// complete only once remotely complete (its own request and a flush),
    /// so the data is already in place. CONNEX_RS_CHAIN_READBACK=1 forces it.
    readback: bool,
    /// [`State::teardown`] ran.
    torn_down: bool,
    /// Logical id (state dumps).
    name: String,
}

/// A panic in the progress thread unwinds through here: the teardown still
/// runs, so every registered region is unmapped, every request freed and
/// every rkey destroyed while the UCP context lives (the fields drop after
/// this, `ep` first, which destroys the worker and the context).
impl Drop for State {
    fn drop(&mut self) {
        self.teardown();
    }
}

fn rd64(b: &[u8], off: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[off..off + 8]);
    u64::from_le_bytes(a)
}

fn hdr(kind: u8, words: &[u64]) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + 8 * words.len());
    v.push(kind);
    for w in words {
        v.extend_from_slice(&w.to_le_bytes());
    }
    v
}

/// CONNEX_RS_STALL_DUMP_S=<seconds>, if set to a positive number.
fn stall_dump_limit() -> Option<Duration> {
    std::env::var("CONNEX_RS_STALL_DUMP_S")
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|s| s.is_finite() && *s > 0.0)
        .map(Duration::from_secs_f64)
}

/// Signal used to make a stuck progress thread print its own stack:
/// CONNEX_RS_STALL_SIGNAL=<n> or RTMIN+<k> (default RTMIN+7); 0 or off
/// turns the stack capture off (the step line is still printed).
fn stack_signal() -> Option<libc::c_int> {
    parse_stack_signal(std::env::var("CONNEX_RS_STALL_SIGNAL").ok().as_deref())
}

fn parse_stack_signal(v: Option<&str>) -> Option<libc::c_int> {
    let rtmin = libc::SIGRTMIN();
    let sig = match v.map(str::trim) {
        None | Some("") => rtmin + 7,
        Some("0") | Some("off") | Some("none") => return None,
        Some(v) => match v
            .strip_prefix("RTMIN+")
            .or_else(|| v.strip_prefix("SIGRTMIN+"))
        {
            Some(k) => rtmin + k.parse::<libc::c_int>().ok()?,
            None => v.parse::<libc::c_int>().ok()?,
        },
    };
    (1..=libc::SIGRTMAX()).contains(&sig).then_some(sig)
}

extern "C" {
    fn backtrace(buf: *mut *mut libc::c_void, size: libc::c_int) -> libc::c_int;
    fn backtrace_symbols_fd(buf: *const *mut libc::c_void, size: libc::c_int, fd: libc::c_int);
}

/// Runs on the progress thread when the watchdog signals it: writes the
/// thread's native stack to stderr. backtrace() was called once before the
/// handler was installed, so it does not allocate here.
extern "C" fn stack_handler(_: libc::c_int) {
    let mut buf = [std::ptr::null_mut::<libc::c_void>(); 64];
    unsafe {
        let n = backtrace(buf.as_mut_ptr(), buf.len() as libc::c_int);
        backtrace_symbols_fd(buf.as_ptr(), n, 2);
    }
}

/// Installs the stack handler on the configured signal, once per process.
/// Returns the signal, or None when the capture is off, the value is not
/// a valid signal, or the application already handles that signal (its
/// handler is left alone; choose another one with CONNEX_RS_STALL_SIGNAL).
fn install_stack_handler() -> Option<libc::c_int> {
    static SIG: std::sync::OnceLock<Option<libc::c_int>> = std::sync::OnceLock::new();
    *SIG.get_or_init(|| unsafe {
        let sig = stack_signal()?;
        let mut old: libc::sigaction = std::mem::zeroed();
        if libc::sigaction(sig, std::ptr::null(), &mut old) != 0 {
            return None;
        }
        if old.sa_sigaction != libc::SIG_DFL && old.sa_sigaction != libc::SIG_IGN {
            eprintln!(
                "connex-rs: signal {sig} already has a handler; stall stacks are off \
                 (set CONNEX_RS_STALL_SIGNAL to a free signal)"
            );
            return None;
        }
        // Loads libgcc_s now, outside the signal handler.
        let mut buf = [std::ptr::null_mut::<libc::c_void>(); 4];
        backtrace(buf.as_mut_ptr(), buf.len() as libc::c_int);
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = stack_handler as *const () as usize;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        (libc::sigaction(sig, &sa, std::ptr::null_mut()) == 0).then_some(sig)
    })
}

/// With CONNEX_RS_STALL_DUMP_S set: a side thread that watches the
/// progress loop from outside. When one pass of the loop has lasted
/// `limit` (the thread is stuck inside a UCX, CUDA or system call, so its
/// own stall dump cannot run), it prints the step, the kernel wait channel
/// and state of the thread, and makes the thread print its native stack
/// (a signal handler running backtrace(); no ptrace needed). Once per
/// stuck pass.
fn spawn_stall_watchdog(sh: Arc<Shared>, limit: Duration, name: String) {
    let stack_sig = install_stack_handler();
    let _ = std::thread::Builder::new()
        .name("connex-rs-watch".into())
        .spawn(move || {
            let mut reported = u64::MAX;
            while !sh.stop.load(Ordering::SeqCst)
                && !sh.closed.load(Ordering::SeqCst)
                && !sh.dead.load(Ordering::SeqCst)
            {
                std::thread::sleep(Duration::from_millis(100).min(limit));
                let loops = sh.loops.load(Ordering::Relaxed);
                let pass = crate::now_ns().saturating_sub(sh.loop_ns.load(Ordering::Relaxed));
                if loops == reported || pass < limit.as_nanos() as u64 {
                    continue;
                }
                // An idle thread waits in epoll for work (up to a heartbeat
                // tick, unbounded without one): not a stall.
                if sh.sleeping.load(Ordering::SeqCst)
                    && sh.site.load(Ordering::Relaxed) == SITE_SLEEP
                {
                    continue;
                }
                // Read loops again: a pass that just ended is not stuck.
                if sh.loops.load(Ordering::Relaxed) != loops {
                    continue;
                }
                reported = loops;
                let site = SITE_NAMES
                    .get(sh.site.load(Ordering::Relaxed) as usize)
                    .copied()
                    .unwrap_or("?");
                let tid = sh.tid.load(Ordering::SeqCst);
                let proc = |f: &str| {
                    std::fs::read_to_string(format!("/proc/self/task/{tid}/{f}"))
                        .map(|s| s.trim().to_string())
                        .unwrap_or_else(|e| format!("({e})"))
                };
                let state = proc("stat")
                    .rsplit(')')
                    .next()
                    .and_then(|r| r.split_whitespace().next().map(str::to_string))
                    .unwrap_or_default();
                eprintln!(
                    "CONNEX_RS_STALL_DUMP {name}: progress thread (tid {tid}) stuck in one pass for {} ms, \
                     loop {loops}, step {site}, kernel state {state}, wchan {}, syscall {}",
                    pass / 1_000_000,
                    proc("wchan"),
                    proc("syscall"),
                );
                let pt = sh.pthread.load(Ordering::SeqCst);
                if let (Some(sig), true) = (stack_sig, pt != 0) {
                    eprintln!("CONNEX_RS_STALL_DUMP {name}: native stack of tid {tid} follows");
                    unsafe { libc::pthread_kill(pt as libc::pthread_t, sig) };
                    std::thread::sleep(Duration::from_millis(50));
                    eprintln!("CONNEX_RS_STALL_DUMP {name}: end of stack of tid {tid}");
                }
            }
        });
}

fn run(cfg: EngineConfig, sh: Arc<Shared>, ready: mpsc::Sender<Result<u16>>, cuda_ctx: usize) {
    let mut ep = match Endpoint::new(cfg.id.clone()) {
        Ok(e) => e,
        Err(e) => {
            sh.closed.store(true, Ordering::SeqCst);
            let _ = ready.send(Err(e));
            return;
        }
    };
    let port = match ep.listen(&cfg.listen_ip, cfg.port) {
        Ok(p) => p,
        Err(e) => {
            sh.closed.store(true, Ordering::SeqCst);
            let _ = ready.send(Err(e));
            return;
        }
    };
    ep.set_heartbeat(cfg.heartbeat);
    let efd = ep.efd();
    let epfd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
    for fd in [efd, sh.cmd_fd] {
        if fd >= 0 {
            let mut ev = libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: fd as u64,
            };
            unsafe { libc::epoll_ctl(epfd, libc::EPOLL_CTL_ADD, fd, &mut ev) };
        }
    }
    let _ = ready.send(Ok(port));
    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1000 as libc::c_ulong, 0, 0, 0) };
    let mut st = State {
        ep,
        sh: sh.clone(),
        local: BTreeMap::new(),
        remote: HashMap::new(),
        inflight: Vec::new(),
        chains: HashMap::new(),
        colls: Vec::new(),
        unreg: Vec::new(),
        orphans: Vec::new(),
        need_flush: Vec::new(),
        flushes: Vec::new(),
        pending_up: Vec::new(),
        own_joins: HashMap::new(),
        up: HashSet::new(),
        cuda_ctx,
        stats: EngineStats::default(),
        gpu_rma_min: crate::gpu_rma_min(),
        rdma: false,
        readback: true,
        torn_down: false,
        name: cfg.id.to_string(),
    };
    st.rdma = st.ep.is_rdma() && std::env::var_os("CONNEX_RS_CHAIN_SERIAL").is_none();
    // Without RDMA the readback is a 4-byte GET of (often) GPU memory. Over
    // TCP the peer's progress thread serves it with a cuda_copy D2H copy and
    // waits for it; behind a stream parked in cuStreamWaitValue32 on the
    // same hardware queue that copy never runs and the peer's thread hangs
    // (4 ranks, cuda_ipc, receivers parked). It also costs a round trip
    // per chain.
    st.readback =
        st.ep.is_rdma() || std::env::var("CONNEX_RS_CHAIN_READBACK").is_ok_and(|v| v.trim() == "1");
    let spin = cfg.spin;
    let hb_tick = cfg
        .heartbeat
        .map(|h| h.interval.min(h.timeout / 4))
        .unwrap_or(Duration::from_millis(100));
    let mut last_work = Instant::now();
    // CONNEX_RS_STALL_DUMP_S=<seconds>: write a state dump to stderr when
    // an RMA or a chain step has made no progress for that long.
    let stall_dump = stall_dump_limit();
    let mut stall_check = Instant::now();
    let at = |site: u64| sh.site.store(site, Ordering::Relaxed);
    while !sh.stop.load(Ordering::SeqCst) {
        sh.loops.fetch_add(1, Ordering::Relaxed);
        sh.loop_ns.store(crate::now_ns(), Ordering::Relaxed);
        at(SITE_PROGRESS);
        let mut work = st.ep.progress() > 0;
        at(SITE_CMDS);
        work |= st.drain_cmds();
        at(SITE_EVENTS);
        work |= st.drain_events();
        at(SITE_INFLIGHT);
        work |= st.check_inflight();
        at(SITE_CHAINS);
        work |= st.check_chains();
        work |= st.check_colls();
        at(SITE_FLUSH);
        st.flush_batch(); // puts the chains just posted
        at(SITE_UNREG);
        st.check_unreg();
        if let Some(limit) = stall_dump {
            if stall_check.elapsed() >= Duration::from_millis(100) {
                stall_check = Instant::now();
                if st.mark_stalled(limit) {
                    st.stats.stall_dumps += 1;
                    eprintln!(
                        "CONNEX_RS_STALL_DUMP (no progress for {limit:?})\n{}",
                        st.dump()
                    );
                }
            }
        }
        at(SITE_SLEEP);
        if work {
            last_work = Instant::now();
            continue;
        }
        if !st.chains.is_empty() {
            // Armed chains poll their doorbells: no long sleep (the timer
            // slack of this thread is 1 µs). The pause grows with the idle
            // time, so a chain that waits long (a slow step upstream, a gate
            // that stays closed) costs little CPU, while back-to-back steps
            // keep a doorbell-to-put latency of a few µs.
            let idle = last_work.elapsed();
            if idle >= spin {
                std::thread::sleep(chain_poll_pause(idle));
            } else {
                std::hint::spin_loop();
            }
            continue;
        }
        if last_work.elapsed() < spin {
            std::hint::spin_loop();
            continue;
        }
        // Sleep on the worker fd + command fd until something happens, a
        // heartbeat is due or the nearest op deadline passes.
        sh.sleeping.store(true, Ordering::SeqCst);
        if !sh.cmds.lock().unwrap().is_empty() || sh.stop.load(Ordering::SeqCst) {
            sh.sleeping.store(false, Ordering::SeqCst);
            continue;
        }
        if efd >= 0 && !st.ep.arm() {
            sh.sleeping.store(false, Ordering::SeqCst);
            continue;
        }
        let mut wait = hb_tick;
        let now = Instant::now();
        for d in st
            .inflight
            .iter()
            .map(|o| o.deadline)
            .chain(st.unreg.iter().map(|u| u.deadline))
            .chain(st.colls.iter().map(|c| c.deadline()))
        {
            wait = wait.min(d.saturating_duration_since(now));
        }
        for p in st.remote.values() {
            for w in &p.waiting {
                wait = wait.min(w.deadline.saturating_duration_since(now));
            }
        }
        let ms = if efd < 0 {
            1
        } else {
            (wait.as_millis() as i32).clamp(1, 1000)
        };
        let mut evs = [libc::epoll_event { events: 0, u64: 0 }; 2];
        let n = unsafe { libc::epoll_wait(epfd, evs.as_mut_ptr(), 2, ms) };
        sh.sleeping.store(false, Ordering::SeqCst);
        sh.wakeups.fetch_add(1, Ordering::Relaxed);
        for e in evs.iter().take(n.max(0) as usize) {
            if e.u64 == sh.cmd_fd as u64 {
                let mut v: u64 = 0;
                unsafe { libc::read(sh.cmd_fd, &mut v as *mut u64 as *mut libc::c_void, 8) };
            }
        }
        if n > 0 {
            // Woken by traffic: spin again (more is likely to follow). A
            // timer wake (heartbeat tick, deadline) does not restart the
            // spin, which cost every idle engine 0.5% of a core.
            last_work = Instant::now();
        }
    }
    st.teardown();
    let left = {
        let mut q = sh.cmds.lock().unwrap();
        sh.closed.store(true, Ordering::SeqCst);
        std::mem::take(&mut *q)
    };
    for c in left {
        fail_cmd(c, Error::Canceled);
    }
    unsafe { libc::close(epfd) };
    drop(st);
    sh.wake_waiters();
}

fn fail_cmd(c: Cmd, e: Error) {
    match c {
        Cmd::Register { done, .. }
        | Cmd::Unregister { done, .. }
        | Cmd::Rma { done, .. }
        | Cmd::Msg { done, .. }
        | Cmd::Chain { done, .. }
        | Cmd::Connect { done, .. }
        | Cmd::Disconnect { done, .. } => done.set(Err(e)),
        Cmd::Coll { req, .. } => coll::fail_req(req, e),
        Cmd::Stats { .. } | Cmd::Dump { .. } | Cmd::TestPanic | Cmd::TestBlock(_) => {}
    }
}

impl State {
    /// Shutdown (idempotent). Close every endpoint first: answering callers
    /// frees their buffers (and the chains' scratch words), and RDMA already
    /// posted on a live QP could still land there. A force-closed endpoint
    /// does no further DMA. Then fail everything outstanding, hand the
    /// requests back to UCX (freed once the closes purge them), unmap.
    /// Leaving a region mapped until `ucp_cleanup` is a use-after-teardown
    /// (UCX built with assertions aborts on the still-referenced rcache
    /// region).
    fn teardown(&mut self) {
        if self.torn_down {
            return;
        }
        self.torn_down = true;
        self.cancel_colls();
        for p in self.ep.peers() {
            self.ep.drop_peer(&p);
        }
        for o in self.inflight.drain(..) {
            o.done.set(Err(Error::Canceled));
            o.req.release();
        }
        for (_, q) in self.chains.drain() {
            for c in q {
                c.done.set(Err(Error::Canceled));
            }
        }
        for (_, p) in self.remote.drain() {
            for w in p.waiting {
                w.done.set(Err(Error::Canceled));
            }
        }
        for u in self.unreg.drain(..) {
            u.done.set(Err(Error::Canceled));
        }
        for f in self.flushes.drain(..) {
            std::mem::replace(&mut f.borrow_mut().req, Req::done()).release();
        }
        for r in self.orphans.drain(..) {
            r.release();
        }
        for (_, r) in self.pending_up.drain(..) {
            r.release();
        }
        let regions: Vec<_> = std::mem::take(&mut self.local).into_values().collect();
        for r in regions {
            let _ = self.ep.mem_unmap(r.region);
        }
    }

    fn drain_cmds(&mut self) -> bool {
        let cmds: Vec<Cmd> = {
            let mut q = self.sh.cmds.lock().unwrap();
            if q.is_empty() {
                return false;
            }
            q.drain(..).collect()
        };
        for c in cmds {
            self.cmd(c);
        }
        true
    }

    fn cmd(&mut self, c: Cmd) {
        match c {
            Cmd::Register {
                addr,
                len,
                cuda_ctx,
                done,
            } => {
                self.use_cuda_ctx(cuda_ctx);
                if self.local.contains_key(&addr) {
                    done.set(Err(Error::Invalid(format!("{addr:#x} already registered"))));
                    return;
                }
                match self.ep.mem_map(addr, len) {
                    Ok(region) => {
                        if debug_enabled() {
                            eprintln!("connex-rs: registered {addr:#x}+{len} mem_type={} rkey={}B cuda_ctx={cuda_ctx:#x}", region.mem_type, region.rkey.len());
                        }
                        self.local.insert(
                            addr,
                            LocalRegion {
                                region,
                                readers: HashSet::new(),
                                dying: false,
                            },
                        );
                        done.set(Ok(()));
                    }
                    Err(e) => done.set(Err(e)),
                }
            }
            Cmd::Unregister { addr, done } => {
                let Some(r) = self.local.get_mut(&addr) else {
                    done.set(Err(Error::Invalid(format!("{addr:#x} not registered"))));
                    return;
                };
                if r.dying {
                    done.set(Err(Error::Invalid(format!(
                        "{addr:#x} already being unregistered"
                    ))));
                    return;
                }
                r.dying = true;
                let readers: Vec<LogicalId> = r.readers.drain().collect();
                let mut acks = HashSet::new();
                for p in readers {
                    if self.ep.is_connected(&p)
                        && self
                            .ep
                            .am_send(&p, hdr(K_INVAL, &[addr]), Vec::new())
                            .is_ok()
                    {
                        acks.insert(p);
                    }
                }
                self.stats.invalidations += acks.len() as u64;
                self.unreg.push(PendingUnreg {
                    addr,
                    acks,
                    deadline: Instant::now() + INVAL_TIMEOUT,
                    done,
                });
                self.check_unreg();
            }
            Cmd::Rma {
                cuda_ctx,
                url,
                is_put,
                local,
                remote,
                len,
                deadline,
                signal,
                done,
            } => {
                self.use_cuda_ctx(cuda_ctx);
                if let Err(e) = self.ensure_connected(&url) {
                    done.set(Err(e));
                    return;
                }
                let w = WaitingRma {
                    is_put,
                    local,
                    remote,
                    len,
                    deadline,
                    signal,
                    done,
                };
                self.start_rma(&url.id, w);
            }
            Cmd::Chain {
                cuda_ctx,
                url,
                spec,
                done,
            } => {
                self.use_cuda_ctx(cuda_ctx);
                if let Err(e) = self.ensure_connected(&url) {
                    done.set(Err(e));
                    return;
                }
                self.chains.entry(spec.queue).or_default().push_back(Chain {
                    peer: url.id.clone(),
                    spec,
                    stage: 0,
                    cur: None,
                    fenced: Vec::new(),
                    scratch: Box::new([0, 0]),
                    done,
                    armed: Instant::now(),
                    gate_since: None,
                    gate_next: Instant::now(),
                    gate_backoff: GATE_POLL_MIN,
                    seen_stage: 0,
                    stage_at: Instant::now(),
                    dumped: false,
                });
            }
            Cmd::Msg { to, data, done } => {
                if let Target::Url(u) = &to {
                    if let Err(e) = self.ensure_connected(u) {
                        done.set(Err(e));
                        return;
                    }
                }
                done.set(self.ep.am_send(to.id(), vec![K_MSG], data));
            }
            Cmd::Connect { url, done } => done.set(self.ensure_connected(&url)),
            Cmd::Disconnect { peer, done } => {
                self.ep.drop_peer(&peer);
                self.up.remove(&peer);
                self.peer_gone(&peer, Error::PeerFailed(peer.clone()));
                done.set(Ok(()));
            }
            Cmd::TestPanic => panic!("connex-rs test panic"),
            Cmd::TestBlock(d) => std::thread::sleep(d),
            Cmd::Coll { cuda_ctx, req } => {
                self.use_cuda_ctx(cuda_ctx);
                self.start_coll(req);
            }
            Cmd::Stats { out } => {
                let mut s = self.stats.clone();
                s.ep = self.ep.stats();
                s.regions = self.local.len();
                s.region_bytes = self.local.values().map(|r| r.region.len).sum();
                s.remote_rkeys = self.remote.values().map(|p| p.regions.len()).sum();
                s.inflight = self.inflight.len();
                s.colls_running = self.colls.len();
                let _ = out.send(s);
            }
            Cmd::Dump { out } => {
                let _ = out.send(self.dump());
            }
        }
    }

    /// Adopts the caller's CUDA context on the progress thread (UCX calls
    /// the CUDA driver for device memory from this thread).
    fn use_cuda_ctx(&mut self, ctx: usize) {
        if ctx != 0 && ctx != self.cuda_ctx && crate::cuda_ctx_set(ctx) {
            self.cuda_ctx = ctx;
        }
    }

    fn ensure_connected(&mut self, url: &PeerUrl) -> Result<()> {
        let addr = (url.ip.clone(), url.port);
        let rp = self.remote.entry(url.id.clone()).or_default();
        if self.ep.is_connected(&url.id) && rp.addr.as_ref().is_none_or(|a| *a == addr) {
            // Already linked, in either direction (an inbound link from the
            // peer serves our reads too: one endpoint per peer).
            rp.addr = Some(addr);
            return Ok(());
        }
        // New peer, or the id moved to another address (migration/rejoin
        // learned from the URL): drop whatever we had and connect fresh.
        rp.regions.clear();
        rp.requested.clear();
        rp.addr = Some(addr);
        self.ep.connect(&url.id, &url.ip, url.port)?;
        *self.own_joins.entry(url.id.clone()).or_default() += 1;
        // The link is up once a flush completes (wireup done, peer reached).
        match self.ep.flush(&url.id) {
            Ok(req) => self.pending_up.push((url.id.clone(), req)),
            Err(_) => {} // the endpoint error event follows
        }
        Ok(())
    }

    fn find_remote(&self, peer: &LogicalId, addr: u64, len: u64) -> Option<(u64, Rc<Rkey>)> {
        let p = self.remote.get(peer)?;
        p.regions
            .iter()
            .find(|r| within(addr, len, r.base, r.len))
            .map(|r| (r.base, r.rkey.clone()))
    }

    /// Memory handle and ucs memory type of the registered region holding
    /// `addr..addr+len` (null, -1 when unregistered).
    fn local_memh(&self, addr: u64, len: u64) -> (*mut std::ffi::c_void, i32) {
        if let Some((_, r)) = self.local.range(..=addr).next_back() {
            if within(addr, len, r.region.addr, r.region.len) {
                return (r.region.memh, r.region.mem_type);
            }
        }
        (std::ptr::null_mut(), -1)
    }

    fn start_rma(&mut self, peer: &LogicalId, w: WaitingRma) {
        match self.find_remote(peer, w.remote, w.len) {
            Some((base, rkey)) => self.post_rma(peer, base, rkey, w),
            None => {
                let rp = self.remote.entry(peer.clone()).or_default();
                let addr = w.remote;
                rp.waiting.push(w);
                if rp.requested.insert(addr) {
                    self.stats.rkey_fetches += 1;
                    if let Err(e) = self.ep.am_send(peer, hdr(K_RKEY_REQ, &[addr]), Vec::new()) {
                        self.fail_waiting(peer, e);
                    }
                }
            }
        }
    }

    fn post_rma(&mut self, peer: &LogicalId, base: u64, rkey: Rc<Rkey>, w: WaitingRma) {
        let (memh, mem_type) = self.local_memh(w.local, w.len);
        if !crate::rma_len_ok(mem_type, w.len, self.gpu_rma_min) {
            // UCX would copy the GPU buffer with the CPU (short / bcopy
            // protocol below the zero-copy threshold) and crash.
            self.stats.rma_err += 1;
            w.done.set(Err(Error::Invalid(format!(
                "{}-byte RMA {} GPU memory is below UCX_ZCOPY_THRESH ({}); \
                 use at least that many bytes or stage through host memory",
                w.len,
                if w.is_put { "from" } else { "into" },
                self.gpu_rma_min
            ))));
            return;
        }
        let r = unsafe {
            self.ep.post_rma(
                peer,
                w.is_put,
                w.local,
                w.len as usize,
                w.remote,
                &rkey,
                memh,
            )
        };
        match r {
            Ok(req) => {
                // A put completes once remotely complete: it gets a flush
                // right behind it instead of after its local completion
                // (one progress pass and, over TCP, one round trip less).
                // The puts posted to a peer in one pass share one flush
                // (flush_batch): it completes only after all of them.
                if w.is_put && !self.need_flush.contains(peer) {
                    self.need_flush.push(peer.clone());
                }
                self.inflight.push(Inflight {
                    peer: peer.clone(),
                    req,
                    base,
                    local: w.local,
                    len: w.len,
                    _rkey: rkey,
                    deadline: w.deadline,
                    is_put: w.is_put,
                    signal: w.signal,
                    flushing: false,
                    await_flush: w.is_put,
                    shared: None,
                    done: w.done,
                    posted: Instant::now(),
                    dumped: false,
                })
            }
            Err(e) => {
                self.stats.rma_err += 1;
                w.done.set(Err(e));
            }
        }
    }

    fn fail_waiting(&mut self, peer: &LogicalId, e: Error) {
        if let Some(rp) = self.remote.get_mut(peer) {
            rp.requested.clear();
            for w in rp.waiting.drain(..) {
                self.stats.rma_err += 1;
                w.done.set(Err(e.clone()));
            }
        }
    }

    /// One flush per peer for the puts posted since the last call.
    fn flush_batch(&mut self) {
        if self.need_flush.is_empty() {
            return;
        }
        for p in std::mem::take(&mut self.need_flush) {
            let f = self.ep.flush(&p).ok().map(|req| {
                let f = Rc::new(RefCell::new(SharedFlush { req, res: None }));
                self.flushes.push(f.clone());
                f
            });
            for o in self.inflight.iter_mut() {
                if o.await_flush && o.peer == p {
                    o.await_flush = false;
                    if let Some(f) = &f {
                        // The op completes once both its own request and the
                        // flush have: a flush does not wait for every
                        // transport's puts (UCX cuda_ipc flushes an endpoint
                        // at once, while its copy is still running on the
                        // GPU), the put's own request does.
                        o.shared = Some(f.clone());
                        o.flushing = true;
                    } // else: flushed on its own once locally complete
                }
            }
        }
    }

    fn check_inflight(&mut self) -> bool {
        self.flush_batch();
        let orphans = &mut self.orphans;
        self.flushes.retain(|f| {
            if Rc::strong_count(f) > 1 {
                return true;
            }
            // no op waits for it any more (failed or timed out): reap it
            let mut f = f.borrow_mut();
            if f.res.is_none() {
                orphans.push(std::mem::replace(&mut f.req, Req::done()));
            }
            false
        });
        self.orphans.retain_mut(|r| r.test().is_none());
        if !self.pending_up.is_empty() {
            let mut up = Vec::new();
            self.pending_up.retain_mut(|(p, r)| match r.test() {
                None => true,
                Some(Ok(())) => {
                    up.push(p.clone());
                    false
                }
                Some(Err(_)) => false,
            });
            for p in up {
                if self.ep.is_connected(&p) {
                    self.publish_up(p, crate::now_ns());
                }
            }
        }
        if self.inflight.is_empty() && self.remote.values().all(|p| p.waiting.is_empty()) {
            return false;
        }
        let now = Instant::now();
        let mut progressed = false;
        let mut timed_out: Vec<LogicalId> = Vec::new();
        let mut i = 0;
        while i < self.inflight.len() {
            let o = &mut self.inflight[i];
            let st = match &o.shared {
                Some(f) => match o.req.test() {
                    Some(Ok(())) => f.borrow_mut().poll(),
                    other => other,
                },
                None => o.req.test(),
            };
            match st {
                None => {
                    if now >= o.deadline {
                        // counted per op (an expired rkey wait below too);
                        // the peer drop that follows is not counted again
                        self.stats.op_timeouts += 1;
                        timed_out.push(o.peer.clone());
                    }
                    i += 1;
                }
                Some(Ok(())) if o.is_put && !o.flushing => {
                    // Put done locally: flush for remote completion (then signal).
                    let peer = o.peer.clone();
                    match self.ep.flush(&peer) {
                        Ok(req) => {
                            let o = &mut self.inflight[i];
                            o.req = req;
                            o.flushing = true;
                            i += 1;
                        }
                        Err(e) => {
                            let o = self.inflight.swap_remove(i);
                            self.stats.rma_err += 1;
                            o.done.set(Err(e));
                        }
                    }
                    progressed = true;
                }
                Some(r) => {
                    let o = self.inflight.swap_remove(i);
                    let r = match (r, o.signal) {
                        (Ok(()), Some(msg)) => self.ep.am_send(&o.peer, vec![K_MSG], msg),
                        (Ok(()), None) => Ok(()),
                        (Err(_), _) => Err(Error::PeerFailed(o.peer.clone())),
                    };
                    if r.is_ok() {
                        self.stats.rma_ok += 1;
                    } else {
                        self.stats.rma_err += 1;
                    }
                    o.done.set(r);
                    self.maybe_ack(&o.peer, o.base);
                    progressed = true;
                }
            }
        }
        // rkey replies that never came
        let mut expired: Vec<(LogicalId, Arc<Completion>)> = Vec::new();
        for (id, p) in self.remote.iter_mut() {
            p.waiting.retain(|w| {
                if now >= w.deadline {
                    expired.push((id.clone(), w.done.clone()));
                    false
                } else {
                    true
                }
            });
        }
        for (id, done) in expired {
            self.stats.op_timeouts += 1;
            done.set(Err(Error::Timeout));
            timed_out.push(id);
        }
        // A timed-out op means the peer is hung or unreachable: close the
        // connection so that no late DMA lands in the caller's buffer, fail
        // everything else on it and report the peer.
        timed_out.sort();
        timed_out.dedup();
        for peer in timed_out {
            if !self.ep.is_connected(&peer) {
                // already closed: just fail what is left (so a timed-out op
                // is neither counted nor reported twice)
                self.peer_gone(&peer, Error::Timeout);
                continue;
            }
            self.ep.drop_peer(&peer);
            self.peer_gone(&peer, Error::Timeout);
            self.publish(Event::PeerFailed {
                peer: Some(peer),
                status: 0,
                reason: "operation timeout".into(),
                ts_ns: crate::now_ns(),
            });
            progressed = true;
        }
        progressed
    }

    fn maybe_ack(&mut self, peer: &LogicalId, base: u64) {
        let busy = self
            .inflight
            .iter()
            .any(|o| &o.peer == peer && o.base == base);
        if busy {
            return;
        }
        if let Some(rp) = self.remote.get_mut(peer) {
            if let Some(pos) = rp.deferred_acks.iter().position(|&b| b == base) {
                rp.deferred_acks.swap_remove(pos);
                let _ = self.ep.am_send(peer, hdr(K_INVAL_ACK, &[base]), Vec::new());
            }
        }
    }

    fn check_chains(&mut self) -> bool {
        if self.chains.is_empty() {
            return false;
        }
        let mut chains = std::mem::take(&mut self.chains);
        let mut progressed = false;
        for q in chains.values_mut() {
            while let Some(c) = q.front_mut() {
                match self.step_chain(c) {
                    None => {
                        if c.stage != c.seen_stage {
                            c.seen_stage = c.stage;
                            c.stage_at = Instant::now();
                        }
                        break;
                    }
                    Some(r) => {
                        let c = q.pop_front().unwrap();
                        c.done.set(r);
                        progressed = true;
                    }
                }
            }
        }
        chains.retain(|_, q| !q.is_empty());
        // Commands handled inside step_chain cannot add chains (they come
        // only from drain_cmds), so nothing is lost by the swap.
        self.chains = chains;
        progressed
    }

    /// Advances one chain; Some(result) once it is finished.
    fn step_chain(&mut self, c: &mut Chain) -> Option<Result<()>> {
        loop {
            match c.stage {
                0 => {
                    if c.spec.doorbell != 0 {
                        let v = unsafe { std::ptr::read_volatile(c.spec.doorbell as *const u32) };
                        std::sync::atomic::fence(Ordering::Acquire);
                        if c.canceled(v) {
                            return Some(Err(Error::Canceled));
                        }
                        if !reached(v, c.spec.doorbell_val) {
                            if c.spec.arm_timeout.is_some_and(|t| c.armed.elapsed() >= t) {
                                self.stats.op_timeouts += 1;
                                return Some(Err(Error::Timeout));
                            }
                            return None;
                        }
                    }
                    c.stage = 1;
                }
                1 => {
                    if c.spec.gate == 0 {
                        c.stage = 2;
                        continue;
                    }
                    let now = Instant::now();
                    let since = *c.gate_since.get_or_insert(now);
                    match &c.cur {
                        None => {
                            if c.spec.cancel != 0 && c.canceled(0) {
                                return Some(Err(Error::Canceled));
                            }
                            if now.duration_since(since)
                                >= c.spec.timeout.unwrap_or(DEFAULT_OP_TIMEOUT)
                            {
                                self.stats.op_timeouts += 1;
                                return Some(Err(Error::Timeout));
                            }
                            if now < c.gate_next {
                                return None; // backing off
                            }
                            let ptr = c.scratch.as_mut_ptr() as u64;
                            c.cur = Some(self.chain_rma(
                                &c.peer,
                                false,
                                ptr,
                                c.spec.gate,
                                4,
                                c.spec.timeout,
                            ));
                            return None;
                        }
                        Some(d) => match d.result()? {
                            Err(e) => return Some(Err(e)),
                            Ok(()) => {
                                c.cur = None;
                                let v = unsafe { std::ptr::read_volatile(c.scratch.as_ptr()) };
                                if c.canceled(v) {
                                    return Some(Err(Error::Canceled));
                                }
                                if !reached(v, c.spec.gate_val) {
                                    // Not open: read again after a growing
                                    // pause (back-to-back 4-byte reads only
                                    // load the NIC and the peer's PCIe).
                                    c.gate_next = Instant::now() + c.gate_backoff;
                                    c.gate_backoff = (c.gate_backoff * 2).min(GATE_POLL_MAX);
                                    return None;
                                }
                                c.stage = 2;
                            }
                        },
                    }
                }
                3 => {
                    // Read back the last word of the data before the flag:
                    // a read cannot pass the writes before it on the
                    // peer's PCIe path, so once it returns the data is in
                    // the peer's (GPU) memory, also where the GPU does not
                    // order RDMA writes (GDR "flush", as NCCL does it).
                    if c.spec.dst == 0 || c.spec.len < 4 || !self.readback {
                        c.stage = 4;
                        continue;
                    }
                    match &c.cur {
                        None => {
                            let ptr = c.scratch.as_mut_ptr() as u64;
                            let at = c.spec.dst + (c.spec.len & !3) - 4;
                            c.cur =
                                Some(self.chain_rma(&c.peer, false, ptr, at, 4, c.spec.timeout));
                            return None;
                        }
                        Some(d) => match d.result()? {
                            Err(e) => return Some(Err(e)),
                            Ok(()) => {
                                c.cur = None;
                                c.stage = 4;
                            }
                        },
                    }
                }
                2 if c.cur.is_none() && self.rdma => {
                    // RDMA: post data put, readback and flag put at once,
                    // ordered by fences, instead of one round trip each.
                    if let Some(d) = self.chain_fenced(c) {
                        c.cur = Some(d);
                        c.stage = FENCED;
                        return None;
                    }
                    // keys not cached yet (first use): serial steps
                    let src = c.spec.src;
                    let (dst, len) = (c.spec.dst, c.spec.len);
                    if dst == 0 || len == 0 {
                        c.stage = 3;
                        continue;
                    }
                    c.cur = Some(self.chain_rma(&c.peer, true, src, dst, len, c.spec.timeout));
                    return None;
                }
                FENCED => {
                    let r = c.cur.as_ref().unwrap().result()?;
                    // Every posted op must be answered before the chain (and
                    // the scratch words the readback / flag ops point into)
                    // is dropped, also when a later post failed.
                    let mut first_err = None;
                    for d in &c.fenced {
                        if let Err(e) = d.result()? {
                            first_err.get_or_insert(e);
                        }
                    }
                    return Some(match (r, first_err) {
                        (Ok(()), Some(e)) => Err(e),
                        (r, _) => r,
                    });
                }
                2 | 4 => {
                    let (src, dst, len) = if c.stage == 2 {
                        (c.spec.src, c.spec.dst, c.spec.len)
                    } else {
                        c.scratch[1] = c.spec.flag_val;
                        (unsafe { c.scratch.as_ptr().add(1) } as u64, c.spec.flag, 4)
                    };
                    if dst == 0 || len == 0 {
                        c.stage += 1;
                        continue;
                    }
                    match &c.cur {
                        None => {
                            c.cur =
                                Some(self.chain_rma(&c.peer, true, src, dst, len, c.spec.timeout));
                            return None;
                        }
                        Some(d) => match d.result()? {
                            Err(e) => return Some(Err(e)),
                            Ok(()) => {
                                c.cur = None;
                                c.stage += 1;
                            }
                        },
                    }
                }
                _ => return Some(Ok(())),
            }
        }
    }

    /// Posts the data put, the 4-byte readback of its last word and the
    /// flag put back to back, separated by worker fences, and returns the
    /// completion of a flush behind them (the completions of the first two
    /// go to `c.fenced`). The readback cannot pass the data writes (RC
    /// executes a QP's requests in order, a PCIe read does not pass posted
    /// writes) and the fence keeps the flag put until the readback has
    /// returned, so the flag still lands only after the data is in the
    /// peer's memory, as with the serial steps, without three CPU round
    /// trips. None when a key is not cached or a check fails: the serial
    /// path then handles (and reports) it.
    fn chain_fenced(&mut self, c: &mut Chain) -> Option<Arc<Completion>> {
        let sp = &c.spec;
        if sp.dst == 0 || sp.len == 0 || sp.flag == 0 || !range_ok(sp.flag, 4) {
            return None;
        }
        let (dbase, dkey) = self.find_remote(&c.peer, sp.dst, sp.len)?;
        let (fbase, fkey) = self.find_remote(&c.peer, sp.flag, 4)?;
        let (memh, mt) = self.local_memh(sp.src, sp.len);
        if !crate::rma_len_ok(mt, sp.len, self.gpu_rma_min) || !self.ep.is_connected(&c.peer) {
            return None;
        }
        let deadline = op_deadline(sp.timeout.unwrap_or(DEFAULT_OP_TIMEOUT));
        let readback = sp.len >= 4;
        c.scratch[1] = sp.flag_val;
        let scratch = c.scratch.as_mut_ptr() as u64;
        let ops: [FencedOp; 3] = [
            (true, sp.src, sp.dst, sp.len, dbase, dkey.clone(), memh),
            (
                false,
                scratch,
                sp.dst + (sp.len & !3) - 4,
                4,
                dbase,
                dkey,
                std::ptr::null_mut(),
            ),
            (
                true,
                scratch + 4,
                sp.flag,
                4,
                fbase,
                fkey,
                std::ptr::null_mut(),
            ),
        ];
        c.fenced.clear();
        let peer = c.peer.clone();
        let n = ops.len();
        for (i, (is_put, local, remote, len, base, rkey, mh)) in ops.into_iter().enumerate() {
            if i == 1 && !readback {
                continue;
            }
            let done = Completion::new();
            if i > 0 {
                if let Err(e) = self.ep.fence() {
                    done.set(Err(e));
                    return Some(done);
                }
            }
            let r = unsafe {
                self.ep
                    .post_rma(&peer, is_put, local, len as usize, remote, &rkey, mh)
            };
            let mut req = match r {
                Ok(q) => q,
                Err(e) => {
                    self.stats.rma_err += 1;
                    done.set(Err(e));
                    return Some(done);
                }
            };
            if i == n - 1 {
                // remote completion of the whole sequence
                match self.ep.flush(&peer) {
                    Ok(f) => self.orphans.push(std::mem::replace(&mut req, f)),
                    Err(e) => {
                        self.orphans.push(req);
                        done.set(Err(e));
                        return Some(done);
                    }
                }
            }
            self.inflight.push(Inflight {
                peer: peer.clone(),
                req,
                base,
                local,
                len,
                _rkey: rkey,
                deadline,
                is_put,
                signal: None,
                flushing: true,
                await_flush: false,
                shared: None,
                done: done.clone(),
                posted: Instant::now(),
                dumped: false,
            });
            if i == n - 1 {
                return Some(done);
            }
            c.fenced.push(done);
        }
        None
    }

    fn chain_rma(
        &mut self,
        peer: &LogicalId,
        is_put: bool,
        local: u64,
        remote: u64,
        len: u64,
        timeout: Option<Duration>,
    ) -> Arc<Completion> {
        let done = Completion::new();
        let w = WaitingRma {
            is_put,
            local,
            remote,
            len,
            deadline: op_deadline(timeout.unwrap_or(DEFAULT_OP_TIMEOUT)),
            signal: None,
            done: done.clone(),
        };
        self.start_rma(peer, w);
        done
    }

    /// Marks RMAs and chain steps without progress for `limit` as reported;
    /// true when there was a new one. A chain waiting for its doorbell (not
    /// yet rung) or for the peer's gate is waiting on the application, not
    /// stalled.
    fn mark_stalled(&mut self, limit: Duration) -> bool {
        let mut new = false;
        for o in self.inflight.iter_mut() {
            if !o.dumped && o.posted.elapsed() >= limit {
                o.dumped = true;
                new = true;
            }
        }
        for q in self.chains.values_mut() {
            if let Some(c) = q.front_mut() {
                if c.dumped || c.stage_at.elapsed() < limit || c.stage == 1 {
                    continue;
                }
                if c.stage == 0 {
                    if c.spec.doorbell == 0 {
                        continue;
                    }
                    let v = unsafe { std::ptr::read_volatile(c.spec.doorbell as *const u32) };
                    if !reached(v, c.spec.doorbell_val) || c.canceled(v) {
                        continue;
                    }
                }
                c.dumped = true;
                new = true;
            }
        }
        new
    }

    /// Text state dump (Engine::debug_dump, CONNEX_RS_STALL_DUMP_S).
    fn dump(&self) -> String {
        use std::fmt::Write;
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        let mut o = String::new();
        let _ = writeln!(
            o,
            "connex-rs state {} pid {} loops {} rdma {} gpu_rma_min {}",
            self.name,
            std::process::id(),
            self.sh.loops.load(Ordering::Relaxed),
            self.rdma,
            self.gpu_rma_min
        );
        let nchains: usize = self.chains.values().map(|q| q.len()).sum();
        let _ = writeln!(o, "chains: {} queues, {} armed", self.chains.len(), nchains);
        let mut queues: Vec<_> = self.chains.iter().collect();
        queues.sort_by_key(|(q, _)| **q);
        for (q, cs) in queues {
            for (i, c) in cs.iter().enumerate() {
                if i == 8 {
                    let _ = writeln!(o, "  q={q} ... {} more", cs.len() - 8);
                    break;
                }
                let sp = &c.spec;
                let stage = match c.stage {
                    0 => "doorbell",
                    1 => "gate",
                    2 => "data",
                    3 => "readback",
                    4 => "flag",
                    FENCED => "fenced",
                    _ => "done",
                };
                let db = if sp.doorbell != 0 {
                    let v = unsafe { std::ptr::read_volatile(sp.doorbell as *const u32) };
                    format!("{:#x}={v}/{}", sp.doorbell, sp.doorbell_val)
                } else {
                    "-".into()
                };
                let cur = match &c.cur {
                    None => "none",
                    Some(d) if d.is_done() => "done",
                    Some(_) => "pending",
                };
                let fdone = c.fenced.iter().filter(|d| d.is_done()).count();
                let _ =
                    writeln!(
                    o,
                    "  q={q} #{i} peer={} stage={stage} armed={:.1}ms in_stage={:.1}ms cur={cur} \
                     fenced={fdone}/{} doorbell={db} gate={:#x}>={} flag={:#x}<-{} src={:#x} \
                     dst={:#x} len={}",
                    c.peer,
                    ms(c.armed.elapsed()),
                    if i == 0 { ms(c.stage_at.elapsed()) } else { 0.0 },
                    c.fenced.len(),
                    sp.gate,
                    sp.gate_val,
                    sp.flag,
                    sp.flag_val,
                    sp.src,
                    sp.dst,
                    sp.len
                );
            }
        }
        let _ = writeln!(o, "inflight: {}", self.inflight.len());
        for f in &self.inflight {
            let shared = match &f.shared {
                None => "none",
                Some(s) => match &s.borrow().res {
                    None => "pending",
                    Some(Ok(())) => "ok",
                    Some(Err(_)) => "err",
                },
            };
            let _ = writeln!(
                o,
                "  peer={} {} local={:#x} region={:#x} len={} age={:.1}ms deadline_in={:.1}ms \
                 flushing={} await_flush={} shared_flush={shared} signal={}",
                f.peer,
                if f.is_put { "put" } else { "get" },
                f.local,
                f.base,
                f.len,
                ms(f.posted.elapsed()),
                ms(f.deadline.saturating_duration_since(Instant::now())),
                f.flushing,
                f.await_flush,
                f.signal.is_some()
            );
        }
        let mut peers: Vec<_> = self.remote.iter().collect();
        peers.sort_by(|a, b| a.0.cmp(b.0));
        for (id, p) in peers {
            let _ = writeln!(
                o,
                "peer {id}: connected={} up={} regions={} rkey_waiting={} requested={}",
                self.ep.is_connected(id),
                self.up.contains(id),
                p.regions.len(),
                p.waiting.len(),
                p.requested.len()
            );
        }
        let _ = writeln!(
            o,
            "need_flush={} flushes={} orphans={} pending_up={} unreg={}",
            self.need_flush.len(),
            self.flushes.len(),
            self.orphans.len(),
            self.pending_up.len(),
            self.unreg.len()
        );
        let s = &self.stats;
        let _ = writeln!(
            o,
            "rma_ok={} rma_err={} rkey_fetches={} op_timeouts={} invalidations={} stall_dumps={}",
            s.rma_ok, s.rma_err, s.rkey_fetches, s.op_timeouts, s.invalidations, s.stall_dumps
        );
        let _ = writeln!(o, "ep {:?}", self.ep.stats());
        o
    }

    fn check_unreg(&mut self) {
        if self.unreg.is_empty() {
            return;
        }
        let now = Instant::now();
        let mut i = 0;
        while i < self.unreg.len() {
            let u = &mut self.unreg[i];
            u.acks.retain(|p| self.ep.is_connected(p));
            // Our own in-flight RMA from or into the region holds its memory
            // handle: unmap only after it (ops have their own deadlines).
            let (addr, rlen) = match self.local.get(&u.addr) {
                Some(r) => (r.region.addr, r.region.len),
                None => (u.addr, 0),
            };
            let busy = self.inflight.iter().any(|o| {
                o.local < addr.saturating_add(rlen) && addr < o.local.saturating_add(o.len)
            });
            if !busy && (u.acks.is_empty() || now >= u.deadline) {
                let u = self.unreg.swap_remove(i);
                if let Some(r) = self.local.remove(&u.addr) {
                    let r = self.ep.mem_unmap(r.region);
                    u.done.set(r);
                } else {
                    u.done.set(Ok(()));
                }
            } else {
                i += 1;
            }
        }
    }

    /// Fails all ops on `peer` and forgets its rkeys (its endpoint is gone).
    fn peer_gone(&mut self, peer: &LogicalId, e: Error) {
        let mut i = 0;
        while i < self.inflight.len() {
            if &self.inflight[i].peer == peer {
                // The request completes with an error once UCX purges the
                // closed endpoint; we answer the caller now. The buffer is
                // safe: a force-closed endpoint does no further DMA.
                let o = self.inflight.swap_remove(i);
                self.stats.rma_err += 1;
                o.done.set(Err(e.clone()));
                self.orphans.push(o.req);
            } else {
                i += 1;
            }
        }
        self.fail_waiting(peer, e);
        if let Some(rp) = self.remote.get_mut(peer) {
            rp.regions.clear();
            rp.deferred_acks.clear();
        }
        for r in self.local.values_mut() {
            r.readers.remove(peer);
        }
    }

    /// PeerUp, once per link (a crossed connect reports it from whichever
    /// of the inbound hello and our connect's flush comes first).
    fn publish_up(&mut self, peer: LogicalId, ts_ns: u64) {
        if self.up.insert(peer.clone()) {
            self.publish(Event::PeerUp { peer, ts_ns });
        }
    }

    fn publish(&self, ev: Event) {
        self.sh.events.lock().unwrap().push_back(ev);
        self.sh.events_cv.notify_all();
    }

    fn drain_events(&mut self) -> bool {
        let mut any = false;
        while let Some(ev) = self.ep.next_event() {
            any = true;
            match ev {
                Event::Am {
                    peer, hdr: h, data, ..
                } => self.on_am(peer, h, data),
                Event::PeerFailed { ref peer, .. } => {
                    if let Some(p) = peer {
                        self.up.remove(p);
                        self.peer_gone(p, Error::PeerFailed(p.clone()));
                        self.coll_peer_gone(p);
                    }
                    self.publish(ev);
                }
                Event::PeerUp { .. } => self.publish(ev),
                Event::PeerJoined {
                    ref peer,
                    rejoin,
                    ts_ns,
                } => {
                    let ours = match self.own_joins.get_mut(peer) {
                        Some(n) if *n > 0 => {
                            *n -= 1;
                            true
                        }
                        _ => false,
                    };
                    if rejoin {
                        self.up.remove(peer);
                    } else if !ours {
                        // The peer's hello, possibly replacing our own
                        // connect (crossed connects): rkeys were unpacked on
                        // the old endpoint; fetch them again on this one.
                        // Ops already posted keep theirs and complete.
                        // An rkey request sent on the old endpoint may never
                        // be answered: ask again for every op still waiting
                        // (a duplicate reply is harmless).
                        let mut again = Vec::new();
                        if let Some(rp) = self.remote.get_mut(peer) {
                            rp.regions.clear();
                            rp.requested.clear();
                            for w in &rp.waiting {
                                if rp.requested.insert(w.remote) {
                                    again.push(w.remote);
                                }
                            }
                        }
                        for a in again {
                            self.stats.rkey_fetches += 1;
                            if let Err(e) = self.ep.am_send(peer, hdr(K_RKEY_REQ, &[a]), Vec::new())
                            {
                                self.fail_waiting(peer, e);
                                break;
                            }
                        }
                    }
                    // Inbound: the link works. Our own connects report
                    // PeerUp after their flush instead.
                    if !ours {
                        self.publish_up(peer.clone(), ts_ns);
                    }
                    if rejoin {
                        // A new incarnation replaced the old endpoint: its
                        // ops are dead and its rkeys belong to the old one.
                        // (Our own reconnect also lands here.)
                        let p = peer.clone();
                        let waiting: Vec<WaitingRma> = self
                            .remote
                            .get_mut(&p)
                            .map(|rp| std::mem::take(&mut rp.waiting))
                            .unwrap_or_default();
                        self.peer_gone(&p, Error::PeerFailed(p.clone()));
                        // Ops queued for an rkey were not posted yet: retry
                        // them on the new endpoint.
                        for w in waiting {
                            self.start_rma(&p, w);
                        }
                    }
                    self.publish(ev);
                }
            }
        }
        any
    }

    fn on_am(&mut self, peer: LogicalId, h: Vec<u8>, data: Vec<u8>) {
        let Some(&kind) = h.first() else { return };
        match kind {
            K_RKEY_REQ if h.len() >= 9 => {
                let addr = rd64(&h, 1);
                let found = self
                    .local
                    .range_mut(..=addr)
                    .next_back()
                    .and_then(|(_, r)| {
                        if !r.dying && addr < r.region.addr.saturating_add(r.region.len) {
                            r.readers.insert(peer.clone());
                            Some((r.region.addr, r.region.len, r.region.rkey.clone()))
                        } else {
                            None
                        }
                    });
                let (base, len, rkey, ok) = match found {
                    Some((b, l, k)) => (b, l, k, 1),
                    None => (0, 0, Vec::new(), 0),
                };
                let _ = self
                    .ep
                    .am_send(&peer, hdr(K_RKEY_REP, &[addr, base, len, ok]), rkey);
            }
            K_RKEY_REP if h.len() >= 33 => {
                let (addr, base, len, ok) = (rd64(&h, 1), rd64(&h, 9), rd64(&h, 17), rd64(&h, 25));
                let rp = self.remote.entry(peer.clone()).or_default();
                rp.requested.remove(&addr);
                if ok == 1 {
                    match self.ep.rkey_unpack(&peer, &data) {
                        Ok(rk) => {
                            let rp = self.remote.get_mut(&peer).unwrap();
                            rp.regions.retain(|r| {
                                r.base.saturating_add(r.len) <= base
                                    || r.base >= base.saturating_add(len)
                            });
                            rp.regions.push(RemoteRegion {
                                base,
                                len,
                                rkey: Rc::new(rk),
                            });
                        }
                        Err(e) => {
                            self.fail_waiting(&peer, e);
                            return;
                        }
                    }
                }
                // Post every waiting op the new key covers. An op on the
                // requested address that it does not cover fails (the peer
                // has no such region); others keep waiting for their reply.
                let waiting: Vec<WaitingRma> = self
                    .remote
                    .get_mut(&peer)
                    .map(|rp| std::mem::take(&mut rp.waiting))
                    .unwrap_or_default();
                for w in waiting {
                    if let Some((b, rk)) = self.find_remote(&peer, w.remote, w.len) {
                        self.post_rma(&peer, b, rk, w);
                    } else if w.remote == addr {
                        self.stats.rma_err += 1;
                        w.done.set(Err(Error::Invalid(format!(
                            "peer {peer} has no registered region at {:#x}+{}",
                            w.remote, w.len
                        ))));
                    } else {
                        let rp = self.remote.get_mut(&peer).unwrap();
                        let again = rp.requested.insert(w.remote);
                        let a = w.remote;
                        rp.waiting.push(w);
                        if again {
                            let _ = self.ep.am_send(&peer, hdr(K_RKEY_REQ, &[a]), Vec::new());
                        }
                    }
                }
            }
            K_INVAL if h.len() >= 9 => {
                let base = rd64(&h, 1);
                let rp = self.remote.entry(peer.clone()).or_default();
                rp.regions.retain(|r| r.base != base);
                rp.deferred_acks.push(base);
                self.maybe_ack(&peer, base);
            }
            K_INVAL_ACK if h.len() >= 9 => {
                let base = rd64(&h, 1);
                for u in self.unreg.iter_mut().filter(|u| u.addr == base) {
                    u.acks.remove(&peer);
                }
                self.check_unreg();
            }
            K_MSG => {
                self.sh.msgs.lock().unwrap().push_back((peer, data));
                self.sh.msgs_cv.notify_all();
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod completion_tests {
    use super::*;

    #[test]
    fn polling_caller_sees_a_dead_progress_thread() {
        let dead = Arc::new(AtomicBool::new(false));
        let c = Completion::for_caller(&dead);
        assert!(!c.is_done() && c.result().is_none());
        dead.store(true, Ordering::SeqCst);
        assert!(c.is_done());
        assert!(matches!(c.result(), Some(Err(_))));
    }
}

#[cfg(test)]
mod stall_signal_tests {
    use super::parse_stack_signal;

    #[test]
    fn parse() {
        let rtmin = libc::SIGRTMIN();
        assert_eq!(parse_stack_signal(None), Some(rtmin + 7));
        assert_eq!(parse_stack_signal(Some("")), Some(rtmin + 7));
        assert_eq!(parse_stack_signal(Some("off")), None);
        assert_eq!(parse_stack_signal(Some("0")), None);
        assert_eq!(parse_stack_signal(Some("RTMIN+3")), Some(rtmin + 3));
        assert_eq!(parse_stack_signal(Some("SIGRTMIN+2")), Some(rtmin + 2));
        assert_eq!(parse_stack_signal(Some("12")), Some(12));
        assert_eq!(parse_stack_signal(Some("999")), None);
        assert_eq!(parse_stack_signal(Some("x")), None);
    }
}
