// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Connex project
//! Fixed-membership collectives on the engine's progress thread.
//!
//! A [`Group`] is an immutable member list. Ranks are the sort order of the
//! members' encoded logical ids, so every member computes the same ranks
//! without a coordinator. Every member issues the same collectives in the
//! same order; each one takes the next per-group sequence number, which is
//! part of the tag of each of its messages, so the traffic of consecutive
//! collectives never matches the wrong receive.
//!
//! One collective is one engine command: the progress thread posts every
//! per-peer receive and send itself (UCX tagged messages from the caller's
//! host or GPU memory; UCX picks eager or zero-copy rendezvous per
//! message). Nothing needs registering and no remote address is exchanged.
//!
//! A failed collective (peer failure, transport error, timeout, a message
//! of the wrong size) breaks its group: members may now disagree on the
//! sequence, so every later collective on the group fails at once.
//! Recovery is a new group.

use super::*;
use crate::Op;

/// Correlation-id layout of collective traffic (48 bits): bit 47 marks
/// collectives (the engine uses no other tags), then 22 bits of group id,
/// 24 bits of sequence number and 1 bit of phase.
const COLL_BIT: u64 = 1 << 47;
const GROUP_BITS: u32 = 22;
const SEQ_BITS: u32 = 24;

pub(crate) fn coll_corr(group: u64, seq: u64, phase: u64) -> u64 {
    COLL_BIT
        | ((group & ((1 << GROUP_BITS) - 1)) << (SEQ_BITS + 1))
        | ((seq & ((1 << SEQ_BITS) - 1)) << 1)
        | (phase & 1)
}

const PHASE_COUNTS: u64 = 0;
const PHASE_DATA: u64 = 1;

/// A fixed-membership group of engines (see the module docs).
pub struct Group {
    id: u64,
    rank: usize,
    members: Vec<PeerUrl>,
    seq: AtomicU64,
    broken: Arc<AtomicBool>,
}

impl Group {
    /// The group of `urls` (any order; must contain `me` exactly once).
    pub fn new(me: &LogicalId, urls: &[String]) -> Result<Group> {
        let mut members = urls
            .iter()
            .map(|u| PeerUrl::parse(u))
            .collect::<Result<Vec<_>>>()?;
        members.sort_by_key(|m| m.id.encode());
        for w in members.windows(2) {
            if w[0].id == w[1].id {
                return Err(Error::Invalid(format!(
                    "duplicate group member {}",
                    w[0].id
                )));
            }
        }
        let rank = members
            .iter()
            .position(|m| &m.id == me)
            .ok_or_else(|| Error::Invalid(format!("{me} is not a member of the group")))?;
        let mut h: u64 = 0xcbf29ce484222325;
        for m in &members {
            for b in m.id.encode().bytes().chain(std::iter::once(0)) {
                h ^= b as u64;
                h = h.wrapping_mul(0x100000001b3);
            }
        }
        let id = (h ^ (h >> 22) ^ (h >> 44)) & ((1 << GROUP_BITS) - 1);
        Ok(Group {
            id,
            rank,
            members,
            seq: AtomicU64::new(0),
            broken: Arc::new(AtomicBool::new(false)),
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn rank(&self) -> usize {
        self.rank
    }
    pub fn size(&self) -> usize {
        self.members.len()
    }
    /// Member logical ids in rank order.
    pub fn members(&self) -> Vec<LogicalId> {
        self.members.iter().map(|m| m.id.clone()).collect()
    }
    /// Member URLs in rank order.
    pub fn member_urls(&self) -> Vec<String> {
        self.members
            .iter()
            .map(|m| PeerUrl::format(&m.ip, m.port, &m.id))
            .collect()
    }
    /// Collectives issued so far.
    pub fn issued(&self) -> u64 {
        self.seq.load(Ordering::SeqCst)
    }
    pub fn is_broken(&self) -> bool {
        self.broken.load(Ordering::SeqCst)
    }
    /// Marks the group broken: later collectives fail at once. A running
    /// collective is not stopped (it ends at its deadline or completes).
    pub fn mark_broken(&self) {
        self.broken.store(true, Ordering::SeqCst);
    }
}

/// Arguments of [`Engine::all_to_all_v`]. All sizes and displacements are
/// in bytes and indexed by rank.
#[derive(Clone, Debug, Default)]
pub struct AllToAllV {
    pub send: u64,
    pub send_sizes: Vec<u64>,
    /// Default: contiguous in rank order.
    pub send_displs: Option<Vec<u64>>,
    pub recv: u64,
    /// Capacity of the receive buffer: every receive must fit in it.
    pub recv_cap: u64,
    /// Known receive sizes skip the count exchange. Default: exchanged.
    pub recv_sizes: Option<Vec<u64>>,
    /// Default: contiguous in rank order.
    pub recv_displs: Option<Vec<u64>>,
    /// Copy this rank's own slice (`send` to `recv`) with a host memcpy.
    /// Turn it off for GPU memory and copy that slice on the device.
    pub copy_self: bool,
    pub timeout: Option<Duration>,
}

/// A running collective: wait on `done`; `recv_sizes` holds the per-rank
/// receive sizes once the collective succeeded.
pub struct CollWork {
    pub done: Arc<Completion>,
    recv_sizes: Mutex<Option<Vec<u64>>>,
    pub seq: u64,
}

impl CollWork {
    pub fn recv_sizes(&self) -> Option<Vec<u64>> {
        self.recv_sizes.lock().unwrap().clone()
    }
}

/// The command handed to the progress thread.
pub(super) struct CollReq {
    group: u64,
    rank: usize,
    members: Vec<PeerUrl>,
    seq: u64,
    broken: Arc<AtomicBool>,
    a: AllToAllV,
    send_displs: Vec<u64>,
    deadline: Instant,
    pub(super) work: Arc<CollWork>,
}

fn prefix(sizes: &[u64]) -> Vec<u64> {
    let mut d = Vec::with_capacity(sizes.len());
    let mut at = 0u64;
    for &s in sizes {
        d.push(at);
        at = at.saturating_add(s);
    }
    d
}

fn check_layout(what: &str, sizes: &[u64], displs: &[u64], cap: Option<u64>) -> Result<()> {
    for (j, (&s, &d)) in sizes.iter().zip(displs).enumerate() {
        let end = d.checked_add(s).ok_or_else(|| {
            Error::Invalid(format!(
                "{what} slice of rank {j} wraps: displ {d}, size {s}"
            ))
        })?;
        if let Some(c) = cap {
            if end > c {
                return Err(Error::Invalid(format!(
                    "{what} slice of rank {j} ends at {end}, past the buffer ({c} bytes)"
                )));
            }
        }
    }
    Ok(())
}

impl Engine {
    /// A group over `urls` with this engine as one member (no traffic).
    pub fn group(&self, urls: &[String]) -> Result<Group> {
        Group::new(&self.id, urls)
    }

    /// Variable all-to-all: rank `r` sends `send_sizes[j]` bytes at
    /// `send + send_displs[j]` to rank `j` and receives rank `j`'s slice at
    /// `recv + recv_displs[j]`. One command for the whole collective.
    pub fn all_to_all_v(&self, g: &Group, a: AllToAllV) -> Result<Arc<CollWork>> {
        let n = g.size();
        if a.send_sizes.len() != n {
            return Err(Error::Invalid(format!(
                "send_sizes has {} entries, group has {n} members",
                a.send_sizes.len()
            )));
        }
        for (name, v) in [
            ("send_displs", &a.send_displs),
            ("recv_sizes", &a.recv_sizes),
            ("recv_displs", &a.recv_displs),
        ] {
            if let Some(v) = v {
                if v.len() != n {
                    return Err(Error::Invalid(format!(
                        "{name} has {} entries, group has {n} members",
                        v.len()
                    )));
                }
            }
        }
        let send_displs = a
            .send_displs
            .clone()
            .unwrap_or_else(|| prefix(&a.send_sizes));
        check_layout("send", &a.send_sizes, &send_displs, None)?;
        let send_end = a
            .send_sizes
            .iter()
            .zip(&send_displs)
            .map(|(s, d)| s + d)
            .max()
            .unwrap_or(0);
        if !range_ok(a.send, send_end) || !range_ok(a.recv, a.recv_cap) {
            return Err(Error::Invalid("collective buffer range wraps".into()));
        }
        if let Some(rs) = &a.recv_sizes {
            if rs[g.rank] != a.send_sizes[g.rank] {
                return Err(Error::Invalid(format!(
                    "recv_sizes[self] = {} but send_sizes[self] = {}",
                    rs[g.rank], a.send_sizes[g.rank]
                )));
            }
            let rd = a.recv_displs.clone().unwrap_or_else(|| prefix(rs));
            check_layout("recv", rs, &rd, Some(a.recv_cap))?;
        }
        if g.is_broken() {
            return Err(Error::Invalid(
                "group is broken by an earlier failed collective; create a new group".into(),
            ));
        }
        let seq = g.seq.fetch_add(1, Ordering::SeqCst);
        let work = Arc::new(CollWork {
            done: Completion::for_caller(&self.shared.dead),
            recv_sizes: Mutex::new(None),
            seq,
        });
        let deadline = op_deadline(a.timeout.unwrap_or(DEFAULT_OP_TIMEOUT));
        self.shared.push(Cmd::Coll {
            cuda_ctx: crate::cuda_ctx_current(),
            req: Box::new(CollReq {
                group: g.id,
                rank: g.rank,
                members: g.members.clone(),
                seq,
                broken: g.broken.clone(),
                a,
                send_displs,
                deadline,
                work: work.clone(),
            }),
        });
        Ok(work)
    }
}

/// Progress-thread state of one collective.
pub(super) struct Coll {
    req: Box<CollReq>,
    phase: u64,
    /// Per posted op: peer rank, the size it must move, the op, and
    /// whether its result was checked (an op can complete when posted).
    ops: Vec<(usize, u64, Op, bool)>,
    recv_sizes: Vec<u64>,
}

impl Coll {
    fn peers(&self) -> impl Iterator<Item = usize> + '_ {
        let n = self.req.members.len();
        let r = self.req.rank;
        // Rank r talks to r+1, r+2, ... first, so the ranks do not all
        // start with rank 0.
        (1..n).map(move |k| (r + k) % n)
    }

    pub(super) fn involves(&self, p: &LogicalId) -> bool {
        self.req.members.iter().any(|m| &m.id == p)
    }

    pub(super) fn deadline(&self) -> Instant {
        self.req.deadline
    }
}

impl State {
    pub(super) fn start_coll(&mut self, req: Box<CollReq>) {
        self.stats.colls += 1;
        let n = req.members.len();
        let mut c = Coll {
            req,
            phase: PHASE_COUNTS,
            ops: Vec::new(),
            recv_sizes: vec![0; n],
        };
        let r = c.req.rank;
        for j in c.peers().collect::<Vec<_>>() {
            let url = c.req.members[j].clone();
            if let Err(e) = self.ensure_connected(&url) {
                return self.fail_coll(c, e);
            }
        }
        let res = if let Some(rs) = c.req.a.recv_sizes.clone() {
            c.recv_sizes = rs;
            self.post_coll_data(&mut c)
        } else {
            c.recv_sizes[r] = c.req.a.send_sizes[r];
            self.post_coll_counts(&mut c)
        };
        match res {
            Ok(()) => self.colls.push(c),
            Err(e) => self.fail_coll(c, e),
        }
    }

    fn post_coll_counts(&mut self, c: &mut Coll) -> Result<()> {
        let corr = coll_corr(c.req.group, c.req.seq, PHASE_COUNTS);
        let peers: Vec<usize> = c.peers().collect();
        for &j in &peers {
            let id = c.req.members[j].id.clone();
            let op = self.ep.post_recv(&id, corr, vec![0u8; 8])?;
            c.ops.push((j, 8, op, false));
        }
        for &j in &peers {
            let id = c.req.members[j].id.clone();
            let buf = c.req.a.send_sizes[j].to_le_bytes().to_vec();
            let op = self.ep.post_send(&id, corr, buf)?;
            c.ops.push((j, 8, op, false));
        }
        Ok(())
    }

    fn post_coll_data(&mut self, c: &mut Coll) -> Result<()> {
        c.phase = PHASE_DATA;
        let a = &c.req.a;
        let r = c.req.rank;
        let recv_displs = a
            .recv_displs
            .clone()
            .unwrap_or_else(|| prefix(&c.recv_sizes));
        check_layout("recv", &c.recv_sizes, &recv_displs, Some(a.recv_cap))?;
        let corr = coll_corr(c.req.group, c.req.seq, PHASE_DATA);
        let peers: Vec<usize> = c.peers().collect();
        let mut posted = Vec::new();
        for &j in &peers {
            let len = c.recv_sizes[j];
            if len == 0 {
                continue;
            }
            let id = c.req.members[j].id.clone();
            let ptr = (a.recv + recv_displs[j]) as *mut u8;
            // SAFETY: the caller keeps the receive buffer alive until the
            // collective completes (documented on the Python API).
            let op = unsafe { self.ep.post_recv_ptr(&id, corr, ptr, len as usize)? };
            posted.push((j, len, op, false));
        }
        for &j in &peers {
            let len = a.send_sizes[j];
            if len == 0 {
                continue;
            }
            let id = c.req.members[j].id.clone();
            let ptr = (a.send + c.req.send_displs[j]) as *const u8;
            // SAFETY: as above, for the send buffer.
            let op = unsafe { self.ep.post_send_ptr(&id, corr, ptr, len as usize)? };
            posted.push((j, len, op, false));
        }
        c.ops.extend(posted);
        let len = a.send_sizes[r];
        if a.copy_self && len > 0 {
            // SAFETY: both ranges were checked against their buffers; the
            // caller's buffers are host memory when copy_self is set.
            unsafe {
                std::ptr::copy(
                    (a.send + c.req.send_displs[r]) as *const u8,
                    (a.recv + recv_displs[r]) as *mut u8,
                    len as usize,
                )
            };
        }
        self.stats.coll_msgs += c.ops.len() as u64;
        Ok(())
    }

    /// Advances the running collectives; true if any made progress.
    pub(super) fn check_colls(&mut self) -> bool {
        if self.colls.is_empty() {
            return false;
        }
        let mut any = false;
        let now = Instant::now();
        let colls = std::mem::take(&mut self.colls);
        for mut c in colls {
            let mut err = None;
            for (j, want, op, checked) in c.ops.iter_mut() {
                if *checked {
                    continue;
                }
                if !op.is_done() && !self.ep.test(op) {
                    continue;
                }
                *checked = true;
                any = true;
                match op.result() {
                    Some(Ok(len)) if *len as u64 == *want => {}
                    Some(Ok(len)) => {
                        err = Some(Error::Invalid(format!(
                            "collective size mismatch: rank {j} moved {len} bytes, expected {want}"
                        )));
                    }
                    Some(Err(Error::Ucx(-9, _))) if op.is_recv_op() => {
                        // UCS_ERR_MESSAGE_TRUNCATED
                        err = Some(Error::Invalid(format!(
                            "collective size mismatch: rank {j} sent more than the expected {want} bytes"
                        )));
                    }
                    Some(Err(e)) => {
                        err = Some(match e {
                            Error::PeerFailed(_) | Error::Timeout | Error::Canceled => e.clone(),
                            e => Error::Invalid(format!("collective with rank {j}: {e}")),
                        });
                    }
                    None => {}
                }
                if err.is_some() {
                    break;
                }
            }
            if err.is_none()
                && now >= c.req.deadline
                && c.ops.iter().any(|(_, _, o, _)| !o.is_done())
            {
                err = Some(Error::Timeout);
            }
            if let Some(e) = err {
                self.fail_coll(c, e);
                continue;
            }
            if c.ops.iter().any(|(_, _, o, _)| !o.is_done()) {
                self.colls.push(c);
                continue;
            }
            if c.phase == PHASE_COUNTS {
                for (j, _, op, _) in c.ops.drain(..) {
                    let mut op = op;
                    if op.is_recv_op() {
                        let b = op.take_buf().unwrap_or_default();
                        c.recv_sizes[j] = rd64(&b, 0);
                    }
                }
                match self.post_coll_data(&mut c) {
                    Ok(()) => self.colls.push(c),
                    Err(e) => self.fail_coll(c, e),
                }
                any = true;
                continue;
            }
            *c.req.work.recv_sizes.lock().unwrap() = Some(std::mem::take(&mut c.recv_sizes));
            c.req.work.done.set(Ok(()));
        }
        any
    }

    /// Fails `c`: abandons its pending ops and breaks its group.
    pub(super) fn fail_coll(&mut self, mut c: Coll, e: Error) {
        for (_, _, op, _) in c.ops.iter_mut() {
            self.ep.abandon(op, Error::Canceled);
        }
        c.req.broken.store(true, Ordering::SeqCst);
        self.stats.coll_failures += 1;
        c.req.work.done.set(Err(e));
    }

    /// A peer failed: every collective that involves it fails.
    pub(super) fn coll_peer_gone(&mut self, p: &LogicalId) {
        let (dead, live): (Vec<Coll>, Vec<Coll>) = std::mem::take(&mut self.colls)
            .into_iter()
            .partition(|c| c.involves(p));
        self.colls = live;
        for c in dead {
            self.fail_coll(c, Error::PeerFailed(p.clone()));
        }
    }

    /// Teardown: every collective fails with `Canceled`.
    pub(super) fn cancel_colls(&mut self) {
        for c in std::mem::take(&mut self.colls) {
            self.fail_coll(c, Error::Canceled);
        }
    }
}

pub(super) fn fail_req(req: Box<CollReq>, e: Error) {
    req.broken.store(true, Ordering::SeqCst);
    req.work.done.set(Err(e));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corr_layout() {
        let c = coll_corr(0x3f_ffff, 0xff_ffff, 1);
        assert_eq!(c, crate::CORR_MASK);
        assert_eq!(coll_corr(0, 0, 0), COLL_BIT);
        // Sequence numbers wrap within their field.
        assert_eq!(coll_corr(1, 1 << SEQ_BITS, 0), coll_corr(1, 0, 0));
        assert_ne!(coll_corr(1, 2, 0), coll_corr(2, 2, 0));
        assert_ne!(coll_corr(1, 2, 0), coll_corr(1, 2, 1));
    }

    #[test]
    fn group_ranks_are_order_free() {
        let ids: Vec<LogicalId> = (0..4).map(|i| LogicalId::new("m", 0, i, 0)).collect();
        let urls: Vec<String> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| PeerUrl::format("127.0.0.1", 9000 + i as u16, id))
            .collect();
        let mut rev = urls.clone();
        rev.reverse();
        let a = Group::new(&ids[2], &urls).unwrap();
        let b = Group::new(&ids[2], &rev).unwrap();
        assert_eq!(a.rank(), b.rank());
        assert_eq!(a.id(), b.id());
        assert_eq!(a.members(), b.members());
        let other = Group::new(&ids[2], &urls[1..]).unwrap();
        assert_ne!(a.id(), other.id());
        assert!(Group::new(&LogicalId::new("x", 0, 0, 0), &urls).is_err());
        let mut dup = urls.clone();
        dup.push(urls[0].clone());
        assert!(Group::new(&ids[0], &dup).is_err());
    }

    #[test]
    fn layout_checks() {
        assert!(check_layout("recv", &[4, 4], &[0, 4], Some(8)).is_ok());
        assert!(check_layout("recv", &[4, 5], &[0, 4], Some(8)).is_err());
        assert!(check_layout("send", &[1], &[u64::MAX], None).is_err());
        assert_eq!(prefix(&[3, 0, 2]), vec![0, 3, 3]);
    }
}
