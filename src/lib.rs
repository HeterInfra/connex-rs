// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Connex project
//! connex-rs: a Connex-native transport prototype over UCX.
//!
//! An [`Endpoint`] is owned by one process and named by a [`LogicalId`]
//! (model, stage, shard, replica). Peers are addressed by their logical id,
//! never by a UCX endpoint handle, so a peer that dies and comes back under
//! the same id is the same peer to everyone else:
//!
//! * every UCX endpoint is created with `UCP_ERR_HANDLING_MODE_PEER`; its
//!   error callback becomes an [`Event::PeerFailed`] with a monotonic
//!   timestamp taken inside the callback;
//! * the connecting side sends a `hello` active message carrying its logical
//!   id; the accepting side binds the new UCX endpoint to that id. If the id
//!   is already bound (the old incarnation was not yet detected as dead, or
//!   was), the old endpoint is force-closed and replaced
//!   ([`Event::PeerJoined`] with `rejoin = true`);
//! * [`Endpoint::reconnect`] does the same from the connecting side (drop the
//!   old endpoint, connect fresh) for a rejoin/migrate event learned from the
//!   control plane.
//!
//! Data moves with UCP tagged messages. The 64-bit tag is
//! `hash16(sender id) << 48 | correlation id (48 bits)`, so a receive names
//! (peer, correlation id) and matches whatever incarnation of that peer sends
//! it. Single-threaded: all calls must come from the thread that created the
//! endpoint (UCS_THREAD_MODE_SINGLE); progress happens inside the blocking
//! calls or [`Endpoint::progress`].

pub mod engine;
mod ffi;
#[cfg(feature = "python")]
mod python;

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{c_void, CString};
use std::fmt;
use std::time::{Duration, Instant};

pub const CORR_BITS: u32 = 48;
pub const CORR_MASK: u64 = (1u64 << CORR_BITS) - 1;

/// Heartbeat timeout before a peer has been heard from once.
pub const CONNECT_GRACE_NS: u64 = 5_000_000_000;

/// Progress rounds a cancel waits for UCX to complete the request before it
/// defers the release (see [`Endpoint`]'s cancel).
const CANCEL_SPINS: u32 = 10_000;

/// Default `UCX_ZCOPY_THRESH` connex-rs runs UCX with when the variable is
/// not set (the shim sets it on the UCX config).
pub const DEFAULT_ZCOPY_THRESH: u64 = 4096;

/// Smallest one-sided transfer allowed from or into registered GPU memory.
///
/// Below UCX's zero-copy threshold, RMA takes the short / bcopy protocols,
/// which copy the local buffer with the CPU: on a GPU pointer that is a
/// segfault in the progress thread (`uct_rc_mlx5_ep_put_short`), not an
/// error. The threshold is `UCX_ZCOPY_THRESH` (a byte count, optionally
/// with a k/m/g suffix) or [`DEFAULT_ZCOPY_THRESH`]; "inf" forbids GPU RMA.
pub fn gpu_rma_min() -> u64 {
    parse_zcopy_thresh(std::env::var("UCX_ZCOPY_THRESH").ok().as_deref())
}

fn parse_zcopy_thresh(v: Option<&str>) -> u64 {
    let Some(v) = v.map(str::trim).filter(|v| !v.is_empty()) else {
        return DEFAULT_ZCOPY_THRESH;
    };
    if v.eq_ignore_ascii_case("inf") {
        return u64::MAX;
    }
    let (num, mul) = match v.chars().last().map(|c| c.to_ascii_lowercase()) {
        Some('k') => (&v[..v.len() - 1], 1u64 << 10),
        Some('m') => (&v[..v.len() - 1], 1u64 << 20),
        Some('g') => (&v[..v.len() - 1], 1u64 << 30),
        Some('b') => (&v[..v.len() - 1], 1),
        _ => (v, 1),
    };
    // "auto" and anything unparsable: UCX's default stays in force, which
    // was not below 4 KiB in any UCX we ran; be conservative.
    num.trim()
        .parse::<u64>()
        .map(|n| n.saturating_mul(mul))
        .unwrap_or(DEFAULT_ZCOPY_THRESH)
}

/// Why an endpoint listening on (or connecting to) `ip` cannot work with
/// the configured UCX devices, if so: `UCX_NET_DEVICES` lists devices but
/// not the interface that carries `ip` (`lo` for a loopback address). UCX's
/// connection manager only uses listed devices: the endpoint wires up, fails
/// with "Destination is unreachable", and every reconnect fails the same way.
/// An interface on a listed RDMA device (IPoIB) is reached through rdmacm.
pub fn net_devices_exclude(ip: &str) -> Option<String> {
    let devices = std::env::var("UCX_NET_DEVICES").ok()?;
    net_devices_exclude_with(ip, &devices, iface_of, |iface, dev| {
        std::path::Path::new("/sys/class/net")
            .join(iface)
            .join("device/infiniband")
            .join(dev)
            .exists()
    })
}

fn net_devices_exclude_with(
    ip: &str,
    devices: &str,
    iface_of: impl Fn(std::net::Ipv4Addr) -> Option<String>,
    on_rdma_dev: impl Fn(&str, &str) -> bool,
) -> Option<String> {
    let devices = devices.trim();
    let listed: Vec<&str> = devices.split(',').map(str::trim).collect();
    // "^..." is a deny list: anything not named is usable, not checked here.
    if devices.is_empty()
        || devices.starts_with('^')
        || listed.iter().any(|d| d.eq_ignore_ascii_case("all"))
    {
        return None;
    }
    let addr = ip
        .trim_matches(|c| c == '[' || c == ']')
        .parse::<std::net::IpAddr>()
        .ok()?;
    let iface = match addr {
        a if a.is_loopback() => "lo".to_string(),
        // An address alias ("eth0:1") belongs to the interface "eth0".
        std::net::IpAddr::V4(a) if !a.is_unspecified() => {
            let name = iface_of(a)?;
            name.split(':').next().unwrap_or(&name).to_string()
        }
        _ => return None,
    };
    let reached = listed.contains(&iface.as_str())
        || listed
            .iter()
            .filter_map(|d| d.split_once(':').map(|(dev, _)| dev))
            .any(|dev| on_rdma_dev(&iface, dev));
    (!reached).then(|| {
        format!(
            "{ip} is on interface {iface:?}, which UCX_NET_DEVICES={devices:?} does not list \
             (add \"{iface}\", unset UCX_NET_DEVICES, or use an address on a listed interface)"
        )
    })
}

/// The interface that carries the IPv4 address `a`.
fn iface_of(a: std::net::Ipv4Addr) -> Option<String> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return None;
    }
    let mut out = None;
    let mut p = head;
    while !p.is_null() {
        let ifa = unsafe { &*p };
        if !ifa.ifa_addr.is_null() && unsafe { (*ifa.ifa_addr).sa_family } as i32 == libc::AF_INET {
            let sin = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
            if u32::from_be(sin.sin_addr.s_addr) == u32::from(a) {
                out = Some(
                    unsafe { std::ffi::CStr::from_ptr(ifa.ifa_name) }
                        .to_string_lossy()
                        .into_owned(),
                );
                break;
            }
        }
        p = ifa.ifa_next;
    }
    unsafe { libc::freeifaddrs(head) };
    out
}

/// Whether an RMA of `len` bytes from/into local memory of `mem_type`
/// (ucs_memory_type_t: 0 host, 1 CUDA, 2 CUDA managed, ...) is safe; see
/// [`gpu_rma_min`].
pub fn rma_len_ok(mem_type: i32, len: u64, min: u64) -> bool {
    !(mem_type == 1 || mem_type == 2) || len >= min
}

/// The calling thread's current CUDA context (null without CUDA).
pub fn cuda_ctx_current() -> usize {
    unsafe { ffi::cx_cuda_ctx_current() as usize }
}

/// Makes `ctx` current on the calling thread; false if CUDA is unavailable.
pub fn cuda_ctx_set(ctx: usize) -> bool {
    ctx != 0 && unsafe { ffi::cx_cuda_ctx_set(ctx as *mut c_void) } == 0
}

/// `now + t`, or None when that is not representable (a timeout so large
/// it means "never"; `Instant + Duration` would panic).
pub(crate) fn deadline_in(t: Duration) -> Option<Instant> {
    Instant::now().checked_add(t)
}

/// `CONNEX_RS_DEBUG` is set (read once: the environment lock is not taken
/// on every event).
pub(crate) fn debug_enabled() -> bool {
    static D: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *D.get_or_init(|| std::env::var_os("CONNEX_RS_DEBUG").is_some())
}

/// Monotonic clock (CLOCK_MONOTONIC, ns), the same clock event timestamps use.
pub fn now_ns() -> u64 {
    unsafe { ffi::cx_now_ns() }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LogicalId {
    pub model: String,
    pub stage: u32,
    pub shard: u32,
    pub replica: u32,
}

impl LogicalId {
    pub fn new(model: &str, stage: u32, shard: u32, replica: u32) -> Self {
        LogicalId {
            model: model.to_string(),
            stage,
            shard,
            replica,
        }
    }

    /// Wire form: `model|stage|shard|replica`.
    pub fn encode(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.model, self.stage, self.shard, self.replica
        )
    }

    pub fn decode(s: &str) -> Option<Self> {
        let mut it = s.rsplitn(4, '|');
        let replica = it.next()?.parse().ok()?;
        let shard = it.next()?.parse().ok()?;
        let stage = it.next()?.parse().ok()?;
        let model = it.next()?.to_string();
        Some(LogicalId {
            model,
            stage,
            shard,
            replica,
        })
    }

    /// 16-bit sender prefix of the tag (FNV-1a folded). Collisions between
    /// two peers of one endpoint are detected at hello time.
    pub fn tag_prefix(&self) -> u64 {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in self.encode().bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        (h ^ (h >> 16) ^ (h >> 32) ^ (h >> 48)) & 0xffff
    }

    pub fn tag(&self, corr: u64) -> u64 {
        (self.tag_prefix() << CORR_BITS) | (corr & CORR_MASK)
    }
}

impl fmt::Display for LogicalId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/s{}/sh{}/r{}",
            self.model, self.stage, self.shard, self.replica
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A peer bound its logical id to a new UCX endpoint. `rejoin` is true
    /// when the id was already bound (old endpoint replaced) or had failed
    /// before.
    PeerJoined {
        peer: LogicalId,
        rejoin: bool,
        ts_ns: u64,
    },
    /// The UCX endpoint of a peer reported an error (peer failure). `peer`
    /// is None for an accepted endpoint that never said hello.
    PeerFailed {
        peer: Option<LogicalId>,
        status: i32,
        reason: String,
        ts_ns: u64,
    },
    /// The link to a peer is known to work ([`engine::Engine`] only): our
    /// connect completed a round trip, or the peer's hello arrived.
    PeerUp { peer: LogicalId, ts_ns: u64 },
    /// A user active message ([`Endpoint::am_send`]) from a bound peer.
    Am {
        peer: LogicalId,
        hdr: Vec<u8>,
        data: Vec<u8>,
        ts_ns: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum Error {
    Ucx(i32, String),
    UnknownPeer(LogicalId),
    PeerFailed(LogicalId),
    Timeout,
    Canceled,
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Ucx(st, s) => write!(f, "UCX error {st}: {s}"),
            Error::UnknownPeer(p) => write!(f, "unknown peer {p}"),
            Error::PeerFailed(p) => write!(f, "peer {p} failed"),
            Error::Timeout => write!(f, "timeout"),
            Error::Canceled => write!(f, "canceled"),
            Error::Invalid(s) => write!(f, "invalid: {s}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

fn ucx_err(st: i32) -> Error {
    Error::Ucx(st, ffi::status_string(st))
}

struct Peer {
    ep: *mut c_void,
    /// Incarnation counter of this id as seen by this endpoint.
    generation: u64,
    /// Heartbeat bookkeeping (monotonic ns).
    last_heard: u64,
    /// False until the first heartbeat arrives; until then the (longer)
    /// connect grace applies, because wireup (rdmacm, first registration) can
    /// take hundreds of ms.
    heard: bool,
    last_ping: u64,
    /// We opened this endpoint (connect), as opposed to accepting it.
    outbound: bool,
    /// Something (heartbeat, message) arrived on this endpoint: the peer
    /// uses it, so an inbound hello can no longer be a crossed connect.
    confirmed: bool,
}

/// Optional application-level heartbeat. UCX's own error handling reports
/// a peer whose process died (its kernel tears the connection down), but not
/// a peer that is hung or unreachable while its kernel/HCA still ACKs, nor (in
/// time) a lost node; this covers those cases. Pongs are sent from
/// `progress`, so the peer must call progress at least every `timeout`.
#[derive(Clone, Copy, Debug)]
pub struct Heartbeat {
    pub interval: Duration,
    pub timeout: Duration,
}

/// Counters for leak checks.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub eps_created: u64,
    pub eps_closed: u64,
    pub closes_pending: usize,
    pub live_peers: usize,
    pub anon_eps: usize,
    pub failures: u64,
    pub rejoins: u64,
    pub dropped_events: u64,
    pub heartbeat_failures: u64,
    /// Simultaneous connects resolved by the tie-break (either side).
    pub crossed_connects: u64,
    /// Canceled requests UCX had not completed when the cancel returned
    /// (kept, with their buffers, until UCX completes them).
    pub cancel_deferred: u64,
}

/// A pending send or receive that owns its buffer.
#[allow(dead_code)]
pub struct Op {
    req: *mut c_void,
    is_recv: bool,
    peer: LogicalId,
    /// UCX endpoint the op was posted on (sends) / peer generation (recvs).
    ep: *mut c_void,
    generation: u64,
    buf: Option<Vec<u8>>,
    len: usize,
    done: Option<Result<usize>>,
}

/// An op dropped while UCX still owns its buffer (not waited for, not
/// canceled) must not free that buffer: a posted receive would later be
/// matched by a message with its tag and UCX would write into freed memory.
/// The buffer and the request are leaked instead; use [`Endpoint::wait`]
/// (with a timeout, which cancels) to give an op up.
impl Drop for Op {
    fn drop(&mut self) {
        if !self.req.is_null() {
            if let Some(b) = self.buf.take() {
                std::mem::forget(b);
            }
        }
    }
}

impl Op {
    pub fn peer(&self) -> &LogicalId {
        &self.peer
    }
    pub fn is_done(&self) -> bool {
        self.done.is_some()
    }
    pub fn is_recv_op(&self) -> bool {
        self.is_recv
    }
    /// The result once [`Endpoint::test`] returned true: the transferred
    /// length, or the error.
    pub fn result(&self) -> Option<&Result<usize>> {
        self.done.as_ref()
    }
    /// The owned buffer of a completed op (posted with `post_send` or
    /// `post_recv`); None while UCX still owns it.
    pub fn take_buf(&mut self) -> Option<Vec<u8>> {
        if self.req.is_null() {
            self.buf.take()
        } else {
            None
        }
    }
}

type Callback = Box<dyn FnMut(&Event)>;

pub struct Endpoint {
    ctx: *mut ffi::CxCtx,
    me: LogicalId,
    hello: Box<[u8]>,
    peers: HashMap<LogicalId, Peer>,
    owner: HashMap<usize, LogicalId>,
    anon: HashSet<usize>,
    /// Parked endpoints of a crossed connect that lost the tie-break: the
    /// peer's connect to us while ours to it is the link. Messages arriving
    /// on them are still delivered (sent before the peer switched); they are
    /// never sent on, and the peer closes them. Promoted if the link fails.
    aliases: HashMap<usize, LogicalId>,
    closing: Vec<*mut c_void>,
    hellos: Vec<*mut c_void>,
    /// generation per id survives failures so a rejoin is recognised.
    generations: HashMap<LogicalId, u64>,
    prefixes: HashMap<u64, LogicalId>,
    events: VecDeque<Event>,
    callback: Option<Callback>,
    stats: Stats,
    heartbeat: Option<Heartbeat>,
    /// Fire-and-forget AM sends with the buffers they must keep alive.
    am_pending: Vec<(*mut c_void, Vec<u8>, Vec<u8>)>,
    /// Canceled requests UCX has not completed yet, with the buffers it may
    /// still write (freed only once UCX is done with them).
    canceled: Vec<(*mut c_void, bool, Option<Vec<u8>>)>,
}

/// A registered memory region ([`Endpoint::mem_map`]).
pub struct MemRegion {
    pub memh: *mut c_void,
    pub addr: u64,
    pub len: u64,
    /// ucs_memory_type_t (0 host, 1 cuda, ...).
    pub mem_type: i32,
    /// Packed remote key, to be sent to peers.
    pub rkey: Vec<u8>,
}

/// An unpacked remote key, valid for the UCX endpoint it was unpacked on.
pub struct Rkey(pub(crate) *mut c_void);

impl Drop for Rkey {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { ffi::cx_rkey_destroy(self.0) };
        }
    }
}

/// A raw UCX request (RMA, flush). `None` inside = completed at post time.
pub struct Req(*mut c_void);

impl Req {
    /// A request that is already complete.
    pub fn done() -> Req {
        Req(std::ptr::null_mut())
    }

    /// Non-blocking test (does not progress): None while pending.
    pub fn test(&mut self) -> Option<Result<()>> {
        if self.0.is_null() {
            return Some(Ok(()));
        }
        let st = unsafe { ffi::cx_req_test(self.0, 0, std::ptr::null_mut()) };
        if st == unsafe { ffi::cx_inprogress() } {
            return None;
        }
        unsafe { ffi::cx_req_free(self.0) };
        self.0 = std::ptr::null_mut();
        Some(if st == 0 { Ok(()) } else { Err(ucx_err(st)) })
    }

    /// Hands the request back to UCX without waiting for it: freed now if
    /// complete, else by UCX when it completes. Call it while the endpoint
    /// that posted it still exists.
    pub fn release(self) {
        if !self.0.is_null() {
            unsafe { ffi::cx_req_free(self.0) };
        }
    }
}

fn req_from(r: *mut c_void) -> Result<Req> {
    let st = unsafe { ffi::cx_is_err(r) };
    if st != 0 {
        return Err(ucx_err(st));
    }
    Ok(Req(r))
}

impl Endpoint {
    /// Creates the UCP context + worker. UCX is configured through the usual
    /// environment (UCX_TLS, UCX_NET_DEVICES, UCX_KEEPALIVE_INTERVAL,
    /// UCX_RC_TIMEOUT, UCX_RC_RETRY_COUNT, UCX_TCP_KEEPIDLE ...).
    pub fn new(me: LogicalId) -> Result<Self> {
        let mut ctx = std::ptr::null_mut();
        let st = unsafe { ffi::cx_create(&mut ctx) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        let hello = me.encode().into_bytes().into_boxed_slice();
        if hello.len() > ffi::HELLO_MAX {
            unsafe { ffi::cx_destroy(ctx) };
            return Err(Error::Invalid("logical id too long".into()));
        }
        Ok(Endpoint {
            ctx,
            me,
            hello,
            peers: HashMap::new(),
            owner: HashMap::new(),
            anon: HashSet::new(),
            aliases: HashMap::new(),
            closing: Vec::new(),
            hellos: Vec::new(),
            generations: HashMap::new(),
            prefixes: HashMap::new(),
            events: VecDeque::new(),
            callback: None,
            stats: Stats::default(),
            heartbeat: None,
            am_pending: Vec::new(),
            canceled: Vec::new(),
        })
    }

    pub fn id(&self) -> &LogicalId {
        &self.me
    }

    /// Called synchronously (from inside progress) for every event, in
    /// addition to queueing it for [`Endpoint::poll_event`].
    pub fn set_callback(&mut self, cb: Option<Callback>) {
        self.callback = cb;
    }

    /// Enables (Some) or disables (None) the application-level heartbeat.
    pub fn set_heartbeat(&mut self, hb: Option<Heartbeat>) {
        self.heartbeat = hb;
        let now = now_ns();
        for p in self.peers.values_mut() {
            p.last_heard = now;
        }
    }

    /// Listens on `ip:port` (port 0 = ephemeral). Returns the bound port.
    pub fn listen(&mut self, ip: &str, port: u16) -> Result<u16> {
        if let Some(why) = net_devices_exclude(ip) {
            return Err(Error::Invalid(why));
        }
        let cip = CString::new(ip).map_err(|_| Error::Invalid(ip.into()))?;
        let r = unsafe { ffi::cx_listen(self.ctx, cip.as_ptr(), port) };
        if r <= 0 {
            return Err(ucx_err(r));
        }
        Ok(r as u16)
    }

    /// Connects to the endpoint listening at `ip:port`, which the caller
    /// knows (from the control plane) to be `peer`. Any existing endpoint to
    /// `peer` is dropped first, which makes this also the identity-aware
    /// reconnect.
    pub fn connect(&mut self, peer: &LogicalId, ip: &str, port: u16) -> Result<()> {
        // Validate before dropping the current endpoint: a bad address must
        // not cost the caller a working link.
        if !ip.is_empty() && ip.parse::<std::net::Ipv4Addr>().is_err() {
            return Err(Error::Invalid(format!("not an IPv4 address: {ip:?}")));
        }
        // (A remote address is on no local interface: only a loopback
        // target can be checked here.)
        if ip
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|a| a.is_loopback())
        {
            if let Some(why) = net_devices_exclude(ip) {
                return Err(Error::Invalid(why));
            }
        }
        let cip = CString::new(ip).map_err(|_| Error::Invalid(ip.into()))?;
        self.drop_peer(peer);
        let mut ep = std::ptr::null_mut();
        let st = unsafe { ffi::cx_connect(self.ctx, cip.as_ptr(), port, &mut ep) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        self.stats.eps_created += 1;
        let r =
            unsafe { ffi::cx_hello(ep, self.hello.as_ptr() as *const c_void, self.hello.len()) };
        let st = unsafe { ffi::cx_is_err(r) };
        if st != 0 {
            self.close_ep(ep);
            return Err(ucx_err(st));
        }
        if !r.is_null() {
            self.hellos.push(r);
        }
        self.bind(peer.clone(), ep, ffi_now(), true);
        Ok(())
    }

    /// Rejoin/migrate notification from the control plane: drop the old
    /// endpoint to `peer` and connect to its new address.
    pub fn reconnect(&mut self, peer: &LogicalId, ip: &str, port: u16) -> Result<()> {
        self.connect(peer, ip, port)
    }

    /// Forgets `peer` and force-closes its endpoint (no event).
    pub fn drop_peer(&mut self, peer: &LogicalId) {
        if let Some(p) = self.peers.remove(peer) {
            self.owner.remove(&(p.ep as usize));
            self.close_ep(p.ep);
        }
        for ep in self.aliases_of(peer) {
            self.aliases.remove(&ep);
            self.close_ep(ep as *mut c_void);
        }
    }

    fn aliases_of(&self, peer: &LogicalId) -> Vec<usize> {
        self.aliases
            .iter()
            .filter(|(_, p)| *p == peer)
            .map(|(&e, _)| e)
            .collect()
    }

    /// The link to `peer` failed: a parked endpoint of a crossed connect
    /// (if any) becomes the link, as a new incarnation (the peer restarted
    /// and connected to us while our connect to its old incarnation won).
    fn promote_alias(&mut self, peer: &LogicalId, ts_ns: u64) {
        if let Some(&ep) = self.aliases_of(peer).first() {
            self.aliases.remove(&ep);
            self.bind(peer.clone(), ep as *mut c_void, ts_ns, false);
        }
    }

    /// An inbound hello from `peer` while our own connect to it is bound:
    /// both sides connected at once. Both sides keep the connection opened
    /// by the lower id, without any message exchange (the decision only
    /// needs the two ids, which both sides know). Returns true if handled.
    fn crossed_connect(&mut self, peer: &LogicalId, ep: *mut c_void, ts_ns: u64) -> bool {
        let Some(p) = self.peers.get(peer) else {
            return false;
        };
        if !p.outbound {
            return false;
        }
        if self.me < *peer {
            // Ours wins: park theirs; the peer switches to ours and closes it.
            self.aliases.insert(ep as usize, peer.clone());
            self.stats.crossed_connects += 1;
            return true;
        }
        if p.confirmed {
            // The peer has used our connection: this is a new incarnation
            // connecting, not a crossed connect (bind handles the rejoin).
            return false;
        }
        // Theirs wins: switch to it. Same incarnation, so no rejoin; our
        // connection closes after its in-flight operations complete.
        let old = self.peers.get_mut(peer).unwrap();
        let old_ep = std::mem::replace(&mut old.ep, ep);
        old.outbound = false;
        old.last_heard = now_ns();
        self.owner.remove(&(old_ep as usize));
        self.owner.insert(ep as usize, peer.clone());
        unsafe { ffi::cx_forget_ep(self.ctx, old_ep) };
        let r = unsafe { ffi::cx_ep_close(old_ep, 0) };
        self.stats.eps_closed += 1;
        if !r.is_null() {
            self.closing.push(r);
        }
        self.stats.crossed_connects += 1;
        self.emit(Event::PeerJoined {
            peer: peer.clone(),
            rejoin: false,
            ts_ns,
        });
        true
    }

    pub fn is_connected(&self, peer: &LogicalId) -> bool {
        self.peers.contains_key(peer)
    }

    pub fn peers(&self) -> Vec<LogicalId> {
        let mut v: Vec<_> = self.peers.keys().cloned().collect();
        v.sort();
        v
    }

    pub fn generation(&self, peer: &LogicalId) -> Option<u64> {
        self.peers.get(peer).map(|p| p.generation)
    }

    pub fn stats(&self) -> Stats {
        let mut s = self.stats.clone();
        s.closes_pending = self.closing.len();
        s.live_peers = self.peers.len();
        s.anon_eps = self.anon.len();
        s.dropped_events = unsafe { ffi::cx_dropped_events(self.ctx) };
        s
    }

    fn bind(&mut self, peer: LogicalId, ep: *mut c_void, ts_ns: u64, outbound: bool) {
        let prefix = peer.tag_prefix();
        if let Some(other) = self.prefixes.get(&prefix) {
            if *other != peer {
                eprintln!("connex-rs: tag prefix collision between {other} and {peer}");
            }
        }
        self.prefixes.insert(prefix, peer.clone());
        let gen = self.generations.entry(peer.clone()).or_insert(0);
        let rejoin = *gen > 0;
        *gen += 1;
        let generation = *gen;
        let now = now_ns();
        if let Some(old) = self.peers.insert(
            peer.clone(),
            Peer {
                ep,
                generation,
                last_heard: now,
                last_ping: 0,
                heard: false,
                outbound,
                confirmed: false,
            },
        ) {
            // The same address means the old endpoint is gone and UCX gave
            // its memory to this one: nothing to close.
            if old.ep != ep {
                self.owner.remove(&(old.ep as usize));
                self.close_ep(old.ep);
            }
        }
        self.owner.insert(ep as usize, peer.clone());
        if rejoin {
            self.stats.rejoins += 1;
        }
        self.emit(Event::PeerJoined {
            peer,
            rejoin,
            ts_ns,
        });
    }

    fn close_ep(&mut self, ep: *mut c_void) {
        unsafe { ffi::cx_forget_ep(self.ctx, ep) };
        let r = unsafe { ffi::cx_ep_close(ep, 1) };
        self.stats.eps_closed += 1;
        if !r.is_null() {
            self.closing.push(r);
        }
    }

    fn emit(&mut self, ev: Event) {
        if debug_enabled() {
            eprintln!("connex-rs[{}]: {:?}", self.me, ev);
        }
        if let Some(cb) = self.callback.as_mut() {
            cb(&ev);
        }
        self.events.push_back(ev);
    }

    /// Drives UCX and turns callback records into events. Returns the number
    /// of UCX progress steps that did work.
    pub fn progress(&mut self) -> u32 {
        let mut n = 0;
        let mut ev = ffi::CxEvent::default();
        loop {
            let k = unsafe { ffi::cx_progress(self.ctx) };
            n += k;
            // Drain as we go: a long burst of completions must not pile up
            // in the shim's event ring (it grows, but is bounded).
            while unsafe { ffi::cx_poll_event(self.ctx, &mut ev) } == 1 {
                self.handle(&ev);
            }
            if k == 0 {
                break;
            }
        }
        if self.heartbeat.is_some() {
            self.heartbeat_tick();
        }
        self.reap();
        n
    }

    fn heartbeat_tick(&mut self) {
        let hb = self.heartbeat.unwrap();
        let now = now_ns();
        let (iv, to) = (hb.interval.as_nanos() as u64, hb.timeout.as_nanos() as u64);
        let mut dead = Vec::new();
        let mut reqs = Vec::new();
        for (id, p) in self.peers.iter_mut() {
            let limit = if p.heard {
                to
            } else {
                to.max(CONNECT_GRACE_NS)
            };
            if now.saturating_sub(p.last_heard) > limit {
                dead.push(id.clone());
                continue;
            }
            if now.saturating_sub(p.last_ping) >= iv {
                p.last_ping = now;
                let r = unsafe { ffi::cx_hb(p.ep, 0) };
                if !r.is_null() && unsafe { ffi::cx_is_err(r) } == 0 {
                    reqs.push(r);
                }
            }
        }
        self.hellos.extend(reqs);
        for id in dead {
            if let Some(p) = self.peers.remove(&id) {
                self.owner.remove(&(p.ep as usize));
                self.close_ep(p.ep);
                self.stats.failures += 1;
                self.stats.heartbeat_failures += 1;
                self.emit(Event::PeerFailed {
                    peer: Some(id.clone()),
                    status: 0,
                    reason: "heartbeat timeout".into(),
                    ts_ns: now,
                });
                self.promote_alias(&id, now);
            }
        }
    }

    fn handle(&mut self, ev: &ffi::CxEvent) {
        match ev.kind {
            ffi::EV_CONN_REQUEST => {
                let mut ep = std::ptr::null_mut();
                let st = unsafe { ffi::cx_accept(self.ctx, ev.ep, &mut ep) };
                if st == 0 {
                    self.stats.eps_created += 1;
                    self.anon.insert(ep as usize);
                }
                // On failure the request is not rejected here on purpose:
                // ucp_ep_create(conn_request) already rejects and frees it
                // on nearly every error path (UCX 1.16 wireup_cm.c,
                // ucp_ep.c), so a ucp_listener_reject now would be a use
                // after free. The client then sees its connect fail.
            }
            ffi::EV_HELLO => {
                let s = String::from_utf8_lossy(&ev.data[..ev.len as usize]).into_owned();
                let Some(peer) = LogicalId::decode(&s) else {
                    return;
                };
                let key = ev.ep as usize;
                if self.anon.remove(&key) && !self.crossed_connect(&peer, ev.ep, ev.ts_ns) {
                    self.bind(peer, ev.ep, ev.ts_ns, false);
                }
            }
            ffi::EV_HB => {
                let key = ev.ep as usize;
                if let Some(id) = self.owner.get(&key) {
                    if let Some(p) = self.peers.get_mut(id) {
                        p.last_heard = p.last_heard.max(ev.ts_ns);
                        p.heard = true;
                        p.confirmed = true;
                    }
                    if ev.data[0] == b'P' {
                        let r = unsafe { ffi::cx_hb(ev.ep, 1) };
                        if !r.is_null() && unsafe { ffi::cx_is_err(r) } == 0 {
                            self.hellos.push(r);
                        }
                    }
                }
            }
            ffi::EV_AM => {
                let data = if ev.payload.is_null() {
                    Vec::new()
                } else {
                    let v = unsafe { std::slice::from_raw_parts(ev.payload as *const u8, ev.plen) }
                        .to_vec();
                    unsafe { ffi::cx_free(ev.payload) };
                    v
                };
                let key = ev.ep as usize;
                let peer = match self.owner.get(&key) {
                    Some(id) => {
                        if let Some(p) = self.peers.get_mut(id) {
                            p.confirmed = true;
                        }
                        Some(id.clone())
                    }
                    None => self.aliases.get(&key).cloned(),
                };
                if let Some(peer) = peer {
                    let hdr = ev.data[..ev.len as usize].to_vec();
                    self.emit(Event::Am {
                        peer,
                        hdr,
                        data,
                        ts_ns: ev.ts_ns,
                    });
                }
            }
            ffi::EV_ERROR => {
                let key = ev.ep as usize;
                let reason = ffi::status_string(ev.status);
                if self.aliases.remove(&key).is_some() {
                    // the losing side of a crossed connect, closed by the peer
                    self.close_ep(ev.ep);
                } else if let Some(peer) = self.owner.remove(&key) {
                    self.peers.remove(&peer);
                    self.close_ep(ev.ep);
                    self.stats.failures += 1;
                    self.emit(Event::PeerFailed {
                        peer: Some(peer.clone()),
                        status: ev.status,
                        reason,
                        ts_ns: ev.ts_ns,
                    });
                    self.promote_alias(&peer, ev.ts_ns);
                } else if self.anon.remove(&key) {
                    self.close_ep(ev.ep);
                    self.emit(Event::PeerFailed {
                        peer: None,
                        status: ev.status,
                        reason,
                        ts_ns: ev.ts_ns,
                    });
                }
                // else: endpoint already replaced/closed by us; nothing to do.
            }
            _ => {}
        }
    }

    fn reap(&mut self) {
        let inprog = unsafe { ffi::cx_inprogress() };
        self.closing.retain(|&r| {
            let st = unsafe { ffi::cx_req_test(r, 0, std::ptr::null_mut()) };
            if st == inprog {
                true
            } else {
                unsafe { ffi::cx_req_free(r) };
                false
            }
        });
        self.am_pending.retain(|(r, _, _)| {
            let st = unsafe { ffi::cx_req_test(*r, 0, std::ptr::null_mut()) };
            if st == inprog {
                true
            } else {
                unsafe { ffi::cx_req_free(*r) };
                false
            }
        });
        self.canceled.retain_mut(|(r, is_recv, buf)| {
            let st = unsafe { ffi::cx_req_test(*r, *is_recv as i32, std::ptr::null_mut()) };
            if st == inprog {
                true
            } else {
                unsafe { ffi::cx_req_free(*r) };
                drop(buf.take());
                false
            }
        });
        self.hellos.retain(|&r| {
            let st = unsafe { ffi::cx_req_test(r, 0, std::ptr::null_mut()) };
            if st == inprog {
                true
            } else {
                unsafe { ffi::cx_req_free(r) };
                false
            }
        });
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        if self.events.is_empty() {
            self.progress();
        }
        self.events.pop_front()
    }

    /// Progresses until an event is available or `timeout` passes.
    pub fn wait_event(&mut self, timeout: Duration) -> Option<Event> {
        let deadline = deadline_in(timeout);
        loop {
            if let Some(e) = self.poll_event() {
                return Some(e);
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return None;
            }
            self.idle_wait(deadline);
        }
    }

    /// Sleeps on the worker's event fd until UCX has something to do, at
    /// most until `deadline` and for 10 ms (heartbeats are sent from
    /// `progress`). Before, `wait_event` and `wait_peer` busy-polled a core
    /// for their whole timeout.
    fn idle_wait(&mut self, deadline: Option<Instant>) {
        let fd = self.efd();
        if fd < 0 || !self.arm() {
            return; // no fd, or work pending: progress again
        }
        let mut ms = 10i64;
        if let Some(hb) = self.heartbeat {
            // at least 1 ms: a sub-millisecond interval must not turn this
            // into a busy poll
            ms = ms.min((hb.interval.as_millis() as i64).max(1));
        }
        if let Some(d) = deadline {
            let left = d.saturating_duration_since(Instant::now());
            ms = ms.min(left.as_micros().div_ceil(1000) as i64);
        }
        let mut p = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        unsafe { libc::poll(&mut p, 1, ms.max(0) as i32) };
    }

    /// Pops a queued event without progressing.
    pub fn next_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// The worker's wakeup fd (see [`Endpoint::arm`]).
    pub fn efd(&self) -> i32 {
        unsafe { ffi::cx_efd(self.ctx) }
    }

    /// Arms the wakeup fd. Returns false when there is pending work, in
    /// which case the caller must progress instead of sleeping.
    pub fn arm(&mut self) -> bool {
        unsafe { ffi::cx_arm(self.ctx) == 0 }
    }

    // ------------------------------------------------------------ AM / RMA

    /// Sends a user active message (eager) to `peer`. Completion is not
    /// reported: a failed peer shows up as [`Event::PeerFailed`].
    pub fn am_send(&mut self, peer: &LogicalId, hdr: Vec<u8>, data: Vec<u8>) -> Result<()> {
        if hdr.len() > ffi::HELLO_MAX {
            return Err(Error::Invalid("AM header too long".into()));
        }
        let ep = self
            .peers
            .get(peer)
            .ok_or_else(|| Error::UnknownPeer(peer.clone()))?
            .ep;
        let r = unsafe {
            ffi::cx_am_send(
                ep,
                hdr.as_ptr() as *const c_void,
                hdr.len(),
                data.as_ptr() as *const c_void,
                data.len(),
            )
        };
        let st = unsafe { ffi::cx_is_err(r) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        if !r.is_null() {
            self.am_pending.push((r, hdr, data));
        }
        Ok(())
    }

    /// Registers `addr..addr+len` (host or GPU memory) and packs its rkey.
    pub fn mem_map(&mut self, addr: u64, len: u64) -> Result<MemRegion> {
        let mut memh = std::ptr::null_mut();
        let st = unsafe { ffi::cx_mem_map(self.ctx, addr as *mut c_void, len as usize, &mut memh) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        let mut buf = std::ptr::null_mut();
        let mut blen: usize = 0;
        let st = unsafe { ffi::cx_rkey_pack(self.ctx, memh, &mut buf, &mut blen) };
        if st != 0 {
            unsafe { ffi::cx_mem_unmap(self.ctx, memh) };
            return Err(ucx_err(st));
        }
        let rkey = unsafe { std::slice::from_raw_parts(buf as *const u8, blen) }.to_vec();
        unsafe { ffi::cx_rkey_buffer_release(buf) };
        let mem_type = unsafe { ffi::cx_mem_type(memh) };
        Ok(MemRegion {
            memh,
            addr,
            len,
            mem_type,
            rkey,
        })
    }

    pub fn mem_unmap(&mut self, region: MemRegion) -> Result<()> {
        let st = unsafe { ffi::cx_mem_unmap(self.ctx, region.memh) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        Ok(())
    }

    /// Unpacks a peer's packed rkey on the current endpoint to `peer`.
    pub fn rkey_unpack(&mut self, peer: &LogicalId, packed: &[u8]) -> Result<Rkey> {
        let ep = self
            .peers
            .get(peer)
            .ok_or_else(|| Error::UnknownPeer(peer.clone()))?
            .ep;
        let mut rk = std::ptr::null_mut();
        let st = unsafe { ffi::cx_rkey_unpack(ep, packed.as_ptr() as *const c_void, &mut rk) };
        if st != 0 {
            return Err(ucx_err(st));
        }
        Ok(Rkey(rk))
    }

    /// One-sided get (remote -> `local`) or put (`local` -> remote).
    ///
    /// # Safety
    /// `local..local+len` must stay valid until the request completes, and
    /// `rkey` must have been unpacked on the current endpoint to `peer`.
    pub unsafe fn post_rma(
        &mut self,
        peer: &LogicalId,
        is_put: bool,
        local: u64,
        len: usize,
        raddr: u64,
        rkey: &Rkey,
        memh: *mut c_void,
    ) -> Result<Req> {
        let ep = self
            .peers
            .get(peer)
            .ok_or_else(|| Error::UnknownPeer(peer.clone()))?
            .ep;
        req_from(ffi::cx_rma(
            ep,
            is_put as i32,
            local as *mut c_void,
            len,
            raddr,
            rkey.0,
            memh,
        ))
    }

    /// Orders RMA: ops posted after the fence start only after the ops
    /// posted before it (UCX worker fence).
    pub fn fence(&mut self) -> Result<()> {
        let st = unsafe { ffi::cx_fence(self.ctx) };
        if st == 0 {
            Ok(())
        } else {
            Err(ucx_err(st))
        }
    }

    /// The context was set up for RDMA (an IB device usable under UCX_TLS
    /// and UCX_NET_DEVICES).
    pub fn is_rdma(&self) -> bool {
        unsafe { ffi::cx_is_rdma(self.ctx) != 0 }
    }

    /// Flushes `peer`'s endpoint: completes when all RMA posted before it
    /// is remotely complete.
    pub fn flush(&mut self, peer: &LogicalId) -> Result<Req> {
        let ep = self
            .peers
            .get(peer)
            .ok_or_else(|| Error::UnknownPeer(peer.clone()))?
            .ep;
        req_from(unsafe { ffi::cx_ep_flush(ep) })
    }

    // ------------------------------------------------------------ data path

    fn post(
        &mut self,
        is_recv: bool,
        peer: &LogicalId,
        corr: u64,
        ptr: *mut u8,
        len: usize,
        buf: Option<Vec<u8>>,
    ) -> Result<Op> {
        let mut imm_len = len;
        let (r, ep, generation) = if is_recv {
            let generation = self.peers.get(peer).map(|p| p.generation).unwrap_or(0);
            let r = unsafe {
                ffi::cx_tag_recv(
                    self.ctx,
                    ptr as *mut c_void,
                    len,
                    peer.tag(corr),
                    u64::MAX,
                    &mut imm_len,
                )
            };
            (r, std::ptr::null_mut(), generation)
        } else {
            let p = self
                .peers
                .get(peer)
                .ok_or_else(|| Error::UnknownPeer(peer.clone()))?;
            let (ep, generation) = (p.ep, p.generation);
            let r = unsafe { ffi::cx_tag_send(ep, ptr as *const c_void, len, self.me.tag(corr)) };
            (r, ep, generation)
        };
        let mut op = Op {
            req: r,
            is_recv,
            peer: peer.clone(),
            ep,
            generation,
            buf,
            len,
            done: None,
        };
        let st = unsafe { ffi::cx_is_err(r) };
        if st != 0 {
            op.req = std::ptr::null_mut();
            op.done = Some(Err(ucx_err(st)));
        } else if r.is_null() {
            op.done = Some(Ok(imm_len));
        }
        Ok(op)
    }

    /// Posts a send of `buf` to `peer` under correlation id `corr`.
    pub fn post_send(&mut self, peer: &LogicalId, corr: u64, mut buf: Vec<u8>) -> Result<Op> {
        let (ptr, len) = (buf.as_mut_ptr(), buf.len());
        self.post(false, peer, corr, ptr, len, Some(buf))
    }

    /// Posts a receive of up to `buf.len()` bytes from `peer` (any
    /// incarnation) with correlation id `corr`.
    pub fn post_recv(&mut self, peer: &LogicalId, corr: u64, mut buf: Vec<u8>) -> Result<Op> {
        let (ptr, len) = (buf.as_mut_ptr(), buf.len());
        self.post(true, peer, corr, ptr, len, Some(buf))
    }

    /// Send from caller-owned memory (host, or GPU memory when UCX was built
    /// with CUDA: UCX detects the memory type of the pointer).
    ///
    /// # Safety
    /// `ptr..ptr+len` must stay valid and unmodified until the op completes.
    /// "Completes" includes the end of a canceled op: a [`Endpoint::wait`]
    /// that times out cancels the op, and when UCX does not finish the
    /// cancel at once (counted in [`Stats::cancel_deferred`]) it may still
    /// access the memory until a later [`Endpoint::progress`] reaps it.
    /// Dropping the returned [`Op`] without waiting does not cancel it at
    /// all; the memory must then stay valid until the endpoint is dropped.
    pub unsafe fn post_send_ptr(
        &mut self,
        peer: &LogicalId,
        corr: u64,
        ptr: *const u8,
        len: usize,
    ) -> Result<Op> {
        self.post(false, peer, corr, ptr as *mut u8, len, None)
    }

    /// Receive into caller-owned memory.
    ///
    /// # Safety
    /// `ptr..ptr+len` must stay valid and untouched until the op completes.
    /// "Completes" includes the end of a canceled op: a [`Endpoint::wait`]
    /// that times out cancels the op, and when UCX does not finish the
    /// cancel at once (counted in [`Stats::cancel_deferred`]) it may still
    /// access the memory until a later [`Endpoint::progress`] reaps it.
    /// Dropping the returned [`Op`] without waiting does not cancel it at
    /// all; the memory must then stay valid until the endpoint is dropped.
    pub unsafe fn post_recv_ptr(
        &mut self,
        peer: &LogicalId,
        corr: u64,
        ptr: *mut u8,
        len: usize,
    ) -> Result<Op> {
        self.post(true, peer, corr, ptr, len, None)
    }

    /// Non-blocking completion check (does not progress).
    pub fn test(&mut self, op: &mut Op) -> bool {
        if op.done.is_some() {
            return true;
        }
        let mut len: usize = 0;
        let st = unsafe { ffi::cx_req_test(op.req, op.is_recv as i32, &mut len) };
        if st == unsafe { ffi::cx_inprogress() } {
            // A send on an endpoint that has since failed / been replaced is
            // completed by UCX with an error; a receive is worker-wide, so we
            // fail it ourselves when its peer is gone and has not come back.
            if op.is_recv
                && !self.peers.contains_key(&op.peer)
                && self.generations.get(&op.peer).copied().unwrap_or(0) > 0
            {
                self.cancel(op);
                op.done = Some(Err(Error::PeerFailed(op.peer.clone())));
                return true;
            }
            return false;
        }
        unsafe { ffi::cx_req_free(op.req) };
        op.req = std::ptr::null_mut();
        op.done = Some(if st == 0 {
            Ok(if op.is_recv { len } else { op.len })
        } else if st == unsafe { ffi::cx_err_canceled() } {
            Err(Error::Canceled)
        } else if !op.is_recv {
            Err(Error::PeerFailed(op.peer.clone()))
        } else {
            Err(ucx_err(st))
        });
        true
    }

    fn cancel(&mut self, op: &mut Op) {
        if op.req.is_null() {
            return;
        }
        unsafe { ffi::cx_req_cancel(self.ctx, op.req) };
        // A canceled request usually completes on the next progress.
        let inprog = unsafe { ffi::cx_inprogress() };
        for _ in 0..CANCEL_SPINS {
            unsafe { ffi::cx_progress(self.ctx) };
            let st = unsafe { ffi::cx_req_test(op.req, op.is_recv as i32, std::ptr::null_mut()) };
            if st != inprog {
                unsafe { ffi::cx_req_free(op.req) };
                op.req = std::ptr::null_mut();
                return;
            }
        }
        // Not completed yet: UCX may still write the buffer (a receive being
        // matched, an RMA in the NIC). Keep the request and the buffer alive
        // until it completes ([`Endpoint::progress`] frees them); freeing the
        // request now could hand the buffer back while UCX still uses it.
        self.stats.cancel_deferred += 1;
        self.canceled.push((op.req, op.is_recv, op.buf.take()));
        op.req = std::ptr::null_mut();
    }

    /// Gives up a pending op: cancels it and marks it failed with
    /// `error`. A receive into caller memory that UCX does not release at
    /// once stays owned by UCX until a later [`Endpoint::progress`] reaps
    /// it (see [`Endpoint::post_recv_ptr`]).
    pub fn abandon(&mut self, op: &mut Op, error: Error) {
        if op.done.is_none() {
            self.cancel(op);
            op.done = Some(Err(error));
        }
    }

    /// Progresses until `op` completes or `timeout` passes (then cancels it).
    /// Returns the buffer and the transferred length.
    pub fn wait(&mut self, mut op: Op, timeout: Option<Duration>) -> (Vec<u8>, Result<usize>) {
        let deadline = timeout.and_then(deadline_in);
        loop {
            self.progress();
            if self.test(&mut op) {
                break;
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                self.cancel(&mut op);
                op.done = Some(Err(Error::Timeout));
                break;
            }
        }
        let buf = op.buf.take().unwrap_or_default();
        (buf, op.done.take().unwrap())
    }

    /// Blocking send. The buffer is returned for reuse.
    pub fn send(
        &mut self,
        peer: &LogicalId,
        corr: u64,
        buf: Vec<u8>,
        timeout: Option<Duration>,
    ) -> (Vec<u8>, Result<usize>) {
        match self.post_send(peer, corr, buf) {
            Ok(op) => self.wait(op, timeout),
            Err(e) => (Vec::new(), Err(e)),
        }
    }

    /// Blocking receive into `buf`. Returns the buffer and received length.
    pub fn recv(
        &mut self,
        peer: &LogicalId,
        corr: u64,
        buf: Vec<u8>,
        timeout: Option<Duration>,
    ) -> (Vec<u8>, Result<usize>) {
        match self.post_recv(peer, corr, buf) {
            Ok(op) => self.wait(op, timeout),
            Err(e) => (Vec::new(), Err(e)),
        }
    }

    /// Waits until `peer` is bound (hello received / connect issued).
    pub fn wait_peer(&mut self, peer: &LogicalId, timeout: Duration) -> bool {
        let deadline = deadline_in(timeout);
        while !self.peers.contains_key(peer) {
            if self.progress() > 0 {
                continue;
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                return false;
            }
            self.idle_wait(deadline);
        }
        true
    }
}

fn ffi_now() -> u64 {
    now_ns()
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        let eps: Vec<_> = self.peers.drain().map(|(_, p)| p.ep).collect();
        for ep in eps {
            self.close_ep(ep);
        }
        let mut anon: Vec<_> = self.anon.drain().collect();
        anon.extend(self.aliases.drain().map(|(e, _)| e));
        for ep in anon {
            self.close_ep(ep as *mut c_void);
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while (!self.closing.is_empty()
            || !self.hellos.is_empty()
            || !self.am_pending.is_empty()
            || !self.canceled.is_empty())
            && Instant::now() < deadline
        {
            unsafe { ffi::cx_progress(self.ctx) };
            self.reap();
        }
        // Requests UCX never completed: their buffers are leaked, not freed
        // (the context is gone, but a buffer handed back could still be
        // written by a late completion during teardown).
        for (_, _, buf) in self.canceled.drain(..) {
            if let Some(b) = buf {
                std::mem::forget(b);
            }
        }
        unsafe { ffi::cx_destroy(self.ctx) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zcopy_threshold_parsing() {
        assert_eq!(parse_zcopy_thresh(None), 4096);
        assert_eq!(parse_zcopy_thresh(Some("8192")), 8192);
        assert_eq!(parse_zcopy_thresh(Some("16k")), 16384);
        assert_eq!(parse_zcopy_thresh(Some("1M")), 1 << 20);
        assert_eq!(parse_zcopy_thresh(Some("inf")), u64::MAX);
        assert_eq!(parse_zcopy_thresh(Some("auto")), 4096);
    }

    #[test]
    fn small_gpu_rma_is_rejected() {
        // host memory: any size
        assert!(rma_len_ok(0, 4, 4096));
        // CUDA memory below the zero-copy threshold would take put_short /
        // bcopy (CPU reads of a GPU pointer: segfault)
        assert!(!rma_len_ok(1, 2048, 4096));
        assert!(!rma_len_ok(2, 16, 4096));
        assert!(rma_len_ok(1, 4096, 4096));
        assert!(rma_len_ok(1, 8192, 4096));
        assert!(!rma_len_ok(1, 1 << 30, u64::MAX));
    }

    /// cx_forget_ep walked the event ring with a 64-bit index against the
    /// 32-bit head/tail: once the counters wrapped it never met `tail`.
    #[test]
    fn forget_ep_across_ring_counter_wrap() {
        let mut ep = Endpoint::new(LogicalId::new("wrap", 0, 0, 0)).unwrap();
        let ctx = ep.ctx as usize;
        unsafe { ffi::cx_test_ring_at(ep.ctx, u32::MAX - 1) };
        for _ in 0..4 {
            assert_eq!(unsafe { ffi::cx_test_push(ep.ctx, 0x10 as *mut c_void) }, 0);
        }
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            unsafe { ffi::cx_forget_ep(ctx as *mut ffi::CxCtx, 0x10 as *mut c_void) };
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(5))
            .expect("cx_forget_ep did not return");
        // The forgotten events are drained as no-ops.
        ep.progress();
        assert!(ep.next_event().is_none());
    }

    /// A full event ring grew instead of dropping (a dropped invalidate or
    /// rkey reply broke the peer), also across the 32-bit counter wrap.
    #[test]
    fn event_ring_grows_instead_of_dropping() {
        let ep = Endpoint::new(LogicalId::new("grow", 0, 0, 0)).unwrap();
        unsafe { ffi::cx_test_ring_at(ep.ctx, u32::MAX - 100) };
        for _ in 0..20_000 {
            assert_eq!(unsafe { ffi::cx_test_push(ep.ctx, 0x10 as *mut c_void) }, 0);
        }
        assert_eq!(unsafe { ffi::cx_dropped_events(ep.ctx) }, 0);
        let mut ev = ffi::CxEvent::default();
        let mut n = 0;
        while unsafe { ffi::cx_poll_event(ep.ctx, &mut ev) } == 1 {
            assert_eq!(ev.ep as usize, 0x10);
            n += 1;
        }
        assert_eq!(n, 20_000);
    }

    #[test]
    fn deadline_overflow_means_never() {
        assert!(deadline_in(Duration::MAX).is_none());
        assert!(deadline_in(Duration::from_secs(1)).is_some());
    }

    #[test]
    fn logical_id_roundtrip() {
        let id = LogicalId::new("llama|8b", 2, 1, 3);
        assert_eq!(LogicalId::decode(&id.encode()), Some(id.clone()));
        assert!(LogicalId::decode("bad").is_none());
    }

    #[test]
    fn tag_layout() {
        let id = LogicalId::new("m", 0, 0, 0);
        let t = id.tag(0x1234);
        assert_eq!(t & CORR_MASK, 0x1234);
        assert_eq!(t >> CORR_BITS, id.tag_prefix());
        assert_eq!(id.tag(CORR_MASK + 5) & CORR_MASK, 4);
    }

    #[test]
    fn replicas_get_distinct_prefixes() {
        let mut seen = HashSet::new();
        for stage in 0..4 {
            for replica in 0..8 {
                seen.insert(LogicalId::new("llama-8b", stage, 0, replica).tag_prefix());
            }
        }
        assert_eq!(seen.len(), 32);
    }
}

#[cfg(test)]
mod net_devices_tests {
    fn f(ip: &str, devices: &str, own: fn(std::net::Ipv4Addr) -> Option<String>) -> Option<String> {
        super::net_devices_exclude_with(ip, devices, own, |iface, dev| {
            iface == "ib0" && dev == "mlx5_0"
        })
    }

    fn own(a: std::net::Ipv4Addr) -> Option<String> {
        if a == std::net::Ipv4Addr::new(10, 0, 0, 2) {
            return Some("ib0".into());
        }
        if a == std::net::Ipv4Addr::new(10, 0, 0, 4) {
            return Some("eth1:1".into()); // an address alias
        }
        (a == std::net::Ipv4Addr::new(10, 0, 0, 3)).then(|| "eth1".to_string())
    }

    #[test]
    fn listen_interface_must_be_listed() {
        assert!(f("127.0.0.1", "mlx5_0:1,ib0", own).is_some());
        assert!(f("::1", "mlx5_0:1", own).is_some());
        assert!(f("127.0.0.1", "mlx5_0:1,ib0,lo", own).is_none());
        assert!(f("10.0.0.3", "mlx5_0:1,ib0", own).is_some());
        assert!(f("10.0.0.3", "mlx5_0:1,eth1", own).is_none());
        assert!(f("127.0.0.1", "all", own).is_none());
        assert!(f("127.0.0.1", "", own).is_none());
        assert!(f("10.0.0.1", "mlx5_0:1", own).is_none()); // on no local interface
        assert!(f("10.0.0.2", "mlx5_0:1", own).is_none()); // IPoIB of a listed device
        assert!(f("10.0.0.2", "mlx5_1:1", own).is_some());
        assert!(f("0.0.0.0", "mlx5_0:1", own).is_none());
        assert!(f("", "mlx5_0:1", own).is_none());
        assert!(f("10.0.0.4", "mlx5_0:1,eth1", own).is_none()); // alias of a listed interface
        assert!(f("10.0.0.4", "mlx5_0:1", own).is_some());
        assert!(f("127.0.0.1", "^mlx5_1:1", own).is_none()); // deny list: not checked
    }
}
