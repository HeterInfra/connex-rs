// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Connex project
//! Python binding (feature "python", built with maturin).
//!
//! `connex_rs.Engine` is the data plane used by connex.pp (TransferEngine
//! surface, one-sided RMA, signals, peer events; GIL released while
//! waiting). `connex_rs.Endpoint` is the single-threaded step-1 endpoint
//! (tagged messages), kept for the failure-detection benchmarks.
//!
//! ```python
//! import connex_rs
//! ep = connex_rs.Endpoint("llama-8b", 0, 0, 0)
//! port = ep.listen("0.0.0.0", 0)
//! ep.connect(("llama-8b", 1, 0, 0), "10.0.0.2", 13337)
//! ep.send(("llama-8b", 1, 0, 0), corr=7, data=b"...")
//! data = ep.recv(("llama-8b", 1, 0, 0), corr=7, nbytes=1 << 20, timeout_ms=1000)
//! for ev in ep.poll_events(): ...   # {"type": "failed"|"joined"|"am", "peer": (...), "ts_ns": ...}
//! ```
//!
//! Peers are tuples (model, stage, shard, replica). Blocking calls hold the
//! GIL (the endpoint is single-threaded and not Send); use timeouts.
// pyo3 0.22 #[pymethods] expands to an Into<PyErr> on PyResult (clippy false positive).
#![allow(clippy::useless_conversion)]

use crate::engine::{
    AllToAllV, CollWork, Completion, Engine, EngineConfig, Group, PeerUrl, Target,
};
use crate::{now_ns, Endpoint, Error, Event, Heartbeat, LogicalId};
use pyo3::exceptions::{PyConnectionError, PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use std::sync::Arc;
use std::time::Duration;

type PeerT = (String, u32, u32, u32);

fn lid(p: &PeerT) -> LogicalId {
    LogicalId::new(&p.0, p.1, p.2, p.3)
}

fn tup(p: &LogicalId) -> PeerT {
    (p.model.clone(), p.stage, p.shard, p.replica)
}

fn to_py(e: Error) -> PyErr {
    match e {
        Error::Timeout => PyTimeoutError::new_err(
            "connex-rs: operation timed out (peer hung or unreachable; its connection was closed)",
        ),
        Error::PeerFailed(p) => PyConnectionError::new_err(format!("peer {p} failed")),
        Error::UnknownPeer(p) => PyConnectionError::new_err(format!("unknown peer {p}")),
        Error::Invalid(s) => PyValueError::new_err(s),
        e => PyRuntimeError::new_err(e.to_string()),
    }
}

/// A message payload: `bytes` is copied with one memcpy (extracting a
/// `Vec<u8>` walks it as a sequence, item by item); other buffers such as
/// bytearray or lists of ints still work through that slower path.
fn bytes_arg(o: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    match o.downcast::<PyBytes>() {
        Ok(b) => Ok(b.as_bytes().to_vec()),
        Err(_) => o.extract(),
    }
}

/// Copies at least this large release the GIL.
const GIL_COPY_MIN: usize = 64 << 10;

fn ms(t: Option<u64>) -> Option<Duration> {
    t.map(Duration::from_millis)
}

#[pyclass(unsendable, name = "Endpoint")]
struct PyEndpoint {
    ep: Endpoint,
}

#[pymethods]
impl PyEndpoint {
    #[new]
    fn new(model: &str, stage: u32, shard: u32, replica: u32) -> PyResult<Self> {
        Ok(PyEndpoint {
            ep: Endpoint::new(LogicalId::new(model, stage, shard, replica)).map_err(to_py)?,
        })
    }

    #[getter]
    fn id(&self) -> PeerT {
        tup(self.ep.id())
    }

    /// interval_ms = 0 disables the heartbeat.
    #[pyo3(signature = (interval_ms, timeout_ms=None))]
    fn set_heartbeat(&mut self, interval_ms: u64, timeout_ms: Option<u64>) {
        self.ep.set_heartbeat((interval_ms > 0).then(|| Heartbeat {
            interval: Duration::from_millis(interval_ms),
            timeout: Duration::from_millis(timeout_ms.unwrap_or(interval_ms.saturating_mul(6))),
        }));
    }

    fn listen(&mut self, ip: &str, port: u16) -> PyResult<u16> {
        self.ep.listen(ip, port).map_err(to_py)
    }

    fn connect(&mut self, peer: PeerT, ip: &str, port: u16) -> PyResult<()> {
        self.ep.connect(&lid(&peer), ip, port).map_err(to_py)
    }

    /// Rejoin/migrate: drop the old endpoint of `peer`, connect to its new address.
    fn reconnect(&mut self, peer: PeerT, ip: &str, port: u16) -> PyResult<()> {
        self.ep.reconnect(&lid(&peer), ip, port).map_err(to_py)
    }

    fn drop_peer(&mut self, peer: PeerT) {
        self.ep.drop_peer(&lid(&peer))
    }

    fn wait_peer(&mut self, peer: PeerT, timeout_ms: u64) -> bool {
        self.ep
            .wait_peer(&lid(&peer), Duration::from_millis(timeout_ms))
    }

    fn is_connected(&self, peer: PeerT) -> bool {
        self.ep.is_connected(&lid(&peer))
    }

    fn peers(&self) -> Vec<PeerT> {
        self.ep.peers().iter().map(tup).collect()
    }

    #[pyo3(signature = (peer, corr, data, timeout_ms=None))]
    fn send(
        &mut self,
        peer: PeerT,
        corr: u64,
        data: &[u8],
        timeout_ms: Option<u64>,
    ) -> PyResult<usize> {
        self.ep
            .send(&lid(&peer), corr, data.to_vec(), ms(timeout_ms))
            .1
            .map_err(to_py)
    }

    #[pyo3(signature = (peer, corr, nbytes, timeout_ms=None))]
    fn recv<'py>(
        &mut self,
        py: Python<'py>,
        peer: PeerT,
        corr: u64,
        nbytes: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let (buf, r) = self
            .ep
            .recv(&lid(&peer), corr, vec![0u8; nbytes], ms(timeout_ms));
        let n = r.map_err(to_py)?;
        Ok(PyBytes::new_bound(py, &buf[..n]))
    }

    /// Send `length` bytes at address `ptr` (host or, with CUDA-enabled UCX,
    /// device memory, e.g. tensor.data_ptr()).
    #[pyo3(signature = (peer, corr, ptr, length, timeout_ms=None))]
    fn send_ptr(
        &mut self,
        peer: PeerT,
        corr: u64,
        ptr: usize,
        length: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<usize> {
        let op = unsafe {
            self.ep
                .post_send_ptr(&lid(&peer), corr, ptr as *const u8, length)
        }
        .map_err(to_py)?;
        self.ep.wait(op, ms(timeout_ms)).1.map_err(to_py)
    }

    #[pyo3(signature = (peer, corr, ptr, length, timeout_ms=None))]
    fn recv_ptr(
        &mut self,
        peer: PeerT,
        corr: u64,
        ptr: usize,
        length: usize,
        timeout_ms: Option<u64>,
    ) -> PyResult<usize> {
        let op = unsafe {
            self.ep
                .post_recv_ptr(&lid(&peer), corr, ptr as *mut u8, length)
        }
        .map_err(to_py)?;
        self.ep.wait(op, ms(timeout_ms)).1.map_err(to_py)
    }

    fn progress(&mut self) -> u32 {
        self.ep.progress()
    }

    /// Drains queued events (progressing once).
    fn poll_events<'py>(&mut self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        let mut out = Vec::new();
        while let Some(ev) = self.ep.poll_event() {
            out.push(event_dict(py, &ev)?);
        }
        Ok(out)
    }

    fn wait_event<'py>(
        &mut self,
        py: Python<'py>,
        timeout_ms: u64,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        match self.ep.wait_event(Duration::from_millis(timeout_ms)) {
            Some(ev) => Ok(Some(event_dict(py, &ev)?)),
            None => Ok(None),
        }
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.ep.stats();
        let d = PyDict::new_bound(py);
        d.set_item("eps_created", s.eps_created)?;
        d.set_item("eps_closed", s.eps_closed)?;
        d.set_item("closes_pending", s.closes_pending)?;
        d.set_item("live_peers", s.live_peers)?;
        d.set_item("anon_eps", s.anon_eps)?;
        d.set_item("failures", s.failures)?;
        d.set_item("rejoins", s.rejoins)?;
        d.set_item("heartbeat_failures", s.heartbeat_failures)?;
        d.set_item("crossed_connects", s.crossed_connects)?;
        d.set_item("dropped_events", s.dropped_events)?;
        d.set_item("cancel_deferred", s.cancel_deferred)?;
        Ok(d)
    }
}

fn event_dict<'py>(py: Python<'py>, ev: &Event) -> PyResult<Bound<'py, PyDict>> {
    let d = PyDict::new_bound(py);
    match ev {
        Event::PeerJoined {
            peer,
            rejoin,
            ts_ns,
        } => {
            d.set_item("type", "joined")?;
            d.set_item("peer", tup(peer))?;
            d.set_item("rejoin", *rejoin)?;
            d.set_item("ts_ns", *ts_ns)?;
        }
        Event::PeerFailed {
            peer,
            status,
            reason,
            ts_ns,
        } => {
            d.set_item("type", "failed")?;
            d.set_item("peer", peer.as_ref().map(tup))?;
            d.set_item("status", *status)?;
            d.set_item("reason", reason)?;
            d.set_item("ts_ns", *ts_ns)?;
        }
        Event::PeerUp { peer, ts_ns } => {
            d.set_item("type", "up")?;
            d.set_item("peer", tup(peer))?;
            d.set_item("ts_ns", *ts_ns)?;
        }
        Event::Am { peer, ts_ns, .. } => {
            d.set_item("type", "am")?;
            d.set_item("peer", tup(peer))?;
            d.set_item("ts_ns", *ts_ns)?;
        }
    }
    Ok(d)
}

// ------------------------------------------------------------------ Engine

/// Return codes of the TransferEngine-style calls (Mooncake returns < 0 on
/// failure; the endpoint only checks the sign).
fn code(e: &Error) -> i64 {
    match e {
        Error::PeerFailed(_) | Error::UnknownPeer(_) => -2,
        Error::Timeout => -3,
        Error::Invalid(_) => -4,
        Error::Canceled => -5,
        Error::Ucx(..) => -1,
    }
}

/// Completion handle of an async RMA (`get_async`, `put_signal`).
#[pyclass(frozen, name = "Transfer")]
struct PyTransfer {
    c: Arc<Completion>,
}

#[pymethods]
impl PyTransfer {
    fn done(&self) -> bool {
        self.c.is_done()
    }

    /// Waits (GIL released). Returns True when done; raises on failure;
    /// False when `timeout_ms` passed first.
    #[pyo3(signature = (timeout_ms=None))]
    fn wait(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<bool> {
        let c = self.c.clone();
        match py.allow_threads(move || c.wait(ms(timeout_ms))) {
            None => Ok(false),
            Some(Ok(())) => Ok(true),
            Some(Err(e)) => Err(to_py(e)),
        }
    }
}

/// A fixed-membership group (Engine.group). Ranks are the sort order of
/// the members' logical ids, the same on every member.
#[pyclass(frozen, name = "Group")]
struct PyGroup {
    g: Arc<Group>,
}

#[pymethods]
impl PyGroup {
    #[getter]
    fn rank(&self) -> usize {
        self.g.rank()
    }
    #[getter]
    fn size(&self) -> usize {
        self.g.size()
    }
    #[getter]
    fn id(&self) -> u64 {
        self.g.id()
    }
    /// Member URLs in rank order.
    #[getter]
    fn members(&self) -> Vec<String> {
        self.g.member_urls()
    }
    /// Collectives issued on this group so far.
    #[getter]
    fn issued(&self) -> u64 {
        self.g.issued()
    }
    /// True after a collective failed: later collectives raise at once.
    #[getter]
    fn broken(&self) -> bool {
        self.g.is_broken()
    }
    /// Refuse further collectives (abort). A running one ends at its
    /// deadline or completes.
    fn abort(&self) {
        self.g.mark_broken();
    }
}

/// Handle of a running collective.
#[pyclass(frozen, name = "CollWork")]
struct PyCollWork {
    w: Arc<CollWork>,
}

#[pymethods]
impl PyCollWork {
    fn done(&self) -> bool {
        self.w.done.is_done()
    }
    /// Waits (GIL released). Returns True when done; raises on failure;
    /// False when `timeout_ms` passed first.
    #[pyo3(signature = (timeout_ms=None))]
    fn wait(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<bool> {
        let c = self.w.done.clone();
        match py.allow_threads(move || c.wait(ms(timeout_ms))) {
            None => Ok(false),
            Some(Ok(())) => Ok(true),
            Some(Err(e)) => Err(to_py(e)),
        }
    }
    /// Bytes received from each rank (after a successful wait).
    fn recv_sizes(&self) -> Option<Vec<u64>> {
        self.w.recv_sizes()
    }
    /// Sequence number of this collective in its group.
    #[getter]
    fn seq(&self) -> u64 {
        self.w.seq
    }
}

/// Threaded data-plane engine: one progress thread owns UCX; every method
/// releases the GIL while it waits. Implements the TransferEngine surface
/// used by connex.pp (allocate/free/write/read managed buffers,
/// register/unregister memory, transfer_sync_read) plus one-sided writes,
/// signals and peer events.
#[pyclass(frozen, name = "Engine")]
struct PyEngine {
    e: Arc<Engine>,
}

fn target(peer: &Bound<'_, PyAny>) -> PyResult<Target> {
    if let Ok(url) = peer.extract::<String>() {
        return Ok(Target::Url(PeerUrl::parse(&url).map_err(to_py)?));
    }
    let p: PeerT = peer.extract()?;
    Ok(Target::Id(lid(&p)))
}

#[pymethods]
impl PyEngine {
    #[new]
    #[pyo3(signature = (model, stage, shard=0, replica=0, listen_ip="0.0.0.0", port=0, advertise_ip=None, heartbeat_ms=0, heartbeat_timeout_ms=None, spin_us=500))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        model: &str,
        stage: u32,
        shard: u32,
        replica: u32,
        listen_ip: &str,
        port: u16,
        advertise_ip: Option<String>,
        heartbeat_ms: u64,
        heartbeat_timeout_ms: Option<u64>,
        spin_us: u64,
    ) -> PyResult<Self> {
        let mut cfg = EngineConfig::new(
            LogicalId::new(model, stage, shard, replica),
            listen_ip,
            port,
        );
        cfg.advertise_ip = advertise_ip;
        cfg.spin = Duration::from_micros(spin_us);
        cfg.heartbeat = (heartbeat_ms > 0).then(|| Heartbeat {
            interval: Duration::from_millis(heartbeat_ms),
            timeout: Duration::from_millis(
                heartbeat_timeout_ms.unwrap_or(heartbeat_ms.saturating_mul(3)),
            ),
        });
        let e = py.allow_threads(|| Engine::start(cfg)).map_err(to_py)?;
        Ok(PyEngine { e: Arc::new(e) })
    }

    #[getter]
    fn local_url(&self) -> String {
        self.e.local_url().to_string()
    }

    #[getter]
    fn id(&self) -> PeerT {
        tup(self.e.id())
    }

    #[getter]
    fn port(&self) -> u16 {
        self.e.port()
    }

    // ---- TransferEngine protocol

    fn allocate_managed_buffer(&self, py: Python<'_>, size: usize) -> PyResult<u64> {
        let e = self.e.clone();
        py.allow_threads(move || e.alloc_managed(size))
            .map_err(to_py)
    }

    #[pyo3(signature = (ptr, size=0))]
    fn free_managed_buffer(&self, py: Python<'_>, ptr: u64, size: usize) -> PyResult<()> {
        let _ = size;
        let e = self.e.clone();
        py.allow_threads(move || e.free_managed(ptr)).map_err(to_py)
    }

    /// Copies `data[:length]` to host address `ptr` (a managed buffer).
    /// Large copies release the GIL (`data` is immutable bytes the caller
    /// holds for the duration of the call).
    fn write_bytes_to_buffer(
        &self,
        py: Python<'_>,
        ptr: u64,
        data: &[u8],
        length: usize,
    ) -> PyResult<()> {
        if length > data.len() {
            return Err(PyValueError::new_err("length > len(data)"));
        }
        let src = data.as_ptr() as usize;
        let copy = move || unsafe {
            std::ptr::copy_nonoverlapping(src as *const u8, ptr as *mut u8, length)
        };
        if length >= GIL_COPY_MIN {
            py.allow_threads(copy);
        } else {
            copy();
        }
        Ok(())
    }

    fn read_bytes_from_buffer<'py>(
        &self,
        py: Python<'py>,
        ptr: u64,
        length: usize,
    ) -> PyResult<Bound<'py, PyBytes>> {
        PyBytes::new_bound_with(py, length, |buf| {
            let dst = buf.as_mut_ptr() as usize;
            let copy = move || unsafe {
                std::ptr::copy_nonoverlapping(ptr as *const u8, dst as *mut u8, length)
            };
            if length >= GIL_COPY_MIN {
                py.allow_threads(copy);
            } else {
                copy();
            }
            Ok(())
        })
    }

    /// One-sided read of `length` bytes at `src_ptr` in the peer at
    /// `remote_url` into local `dst_ptr`. Returns 0, or < 0 on failure
    /// (-2 peer failed, -3 timeout, -4 invalid, -5 canceled, -1 other).
    #[pyo3(signature = (remote_url, dst_ptr, src_ptr, length, timeout_ms=None))]
    fn transfer_sync_read(
        &self,
        py: Python<'_>,
        remote_url: &str,
        dst_ptr: u64,
        src_ptr: u64,
        length: u64,
        timeout_ms: Option<u64>,
    ) -> i64 {
        let e = self.e.clone();
        match py.allow_threads(move || e.get(remote_url, dst_ptr, src_ptr, length, ms(timeout_ms)))
        {
            Ok(()) => 0,
            Err(err) => {
                if std::env::var_os("CONNEX_RS_DEBUG").is_some() {
                    eprintln!("connex-rs: read from {remote_url} failed: {err}");
                }
                code(&err)
            }
        }
    }

    /// One-sided write of local `src_ptr` to `dst_ptr` in the peer.
    #[pyo3(signature = (remote_url, src_ptr, dst_ptr, length, timeout_ms=None))]
    fn transfer_sync_write(
        &self,
        py: Python<'_>,
        remote_url: &str,
        src_ptr: u64,
        dst_ptr: u64,
        length: u64,
        timeout_ms: Option<u64>,
    ) -> i64 {
        let e = self.e.clone();
        match py.allow_threads(move || e.put(remote_url, src_ptr, dst_ptr, length, ms(timeout_ms)))
        {
            Ok(()) => 0,
            Err(err) => code(&err),
        }
    }

    fn register_memory(&self, py: Python<'_>, ptr: u64, length: u64) -> i64 {
        let e = self.e.clone();
        match py.allow_threads(move || e.register(ptr, length)) {
            Ok(()) => 0,
            Err(err) => {
                eprintln!("connex-rs: register_memory({ptr:#x}, {length}) failed: {err}");
                code(&err)
            }
        }
    }

    fn unregister_memory(&self, py: Python<'_>, ptr: u64) -> i64 {
        let e = self.e.clone();
        match py.allow_threads(move || e.unregister(ptr)) {
            Ok(()) => 0,
            Err(err) => code(&err),
        }
    }

    // ---- async / signals / events

    /// Starts a one-sided read; returns a Transfer handle.
    #[pyo3(signature = (remote_url, dst_ptr, src_ptr, length, timeout_ms=None))]
    fn get_async(
        &self,
        remote_url: &str,
        dst_ptr: u64,
        src_ptr: u64,
        length: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<PyTransfer> {
        let c = self
            .e
            .rma_async(
                remote_url,
                false,
                dst_ptr,
                src_ptr,
                length,
                ms(timeout_ms),
                None,
            )
            .map_err(to_py)?;
        Ok(PyTransfer { c })
    }

    /// Starts several one-sided reads (`is_put` False: `ops` are
    /// (local dst, remote src, length)) or writes ((local src, remote dst,
    /// length)) to one peer in one call; returns a list of Transfer handles.
    #[pyo3(signature = (remote_url, is_put, ops, timeout_ms=None))]
    fn rma_batch(
        &self,
        remote_url: &str,
        is_put: bool,
        ops: Vec<(u64, u64, u64)>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Vec<PyTransfer>> {
        let cs = self
            .e
            .rma_batch(remote_url, is_put, &ops, ms(timeout_ms))
            .map_err(to_py)?;
        Ok(cs.into_iter().map(|c| PyTransfer { c }).collect())
    }

    /// `rma_batch` and wait for all of it (GIL released). Returns 0, or the
    /// code of the first failure (< 0, as `transfer_sync_read`).
    #[pyo3(signature = (remote_url, is_put, ops, timeout_ms=None))]
    fn transfer_batch_sync(
        &self,
        py: Python<'_>,
        remote_url: &str,
        is_put: bool,
        ops: Vec<(u64, u64, u64)>,
        timeout_ms: Option<u64>,
    ) -> i64 {
        let e = self.e.clone();
        let url = remote_url.to_string();
        py.allow_threads(move || {
            let cs = match e.rma_batch(&url, is_put, &ops, ms(timeout_ms)) {
                Ok(cs) => cs,
                Err(err) => return code(&err),
            };
            // Wait on the last op first: ops to one peer complete roughly in
            // order, so by then the others are done and their waits return
            // at once. Waiting in posting order spun and parked once per op
            // (each wait spins briefly before it sleeps), which cost about
            // as much caller CPU as posting the ops one by one.
            let mut rc = 0;
            for c in cs.iter().rev() {
                if let Some(Err(err)) = c.wait(None) {
                    if rc == 0 {
                        rc = code(&err);
                    }
                }
            }
            rc
        })
    }

    /// Starts a one-sided write of local `src_ptr` to `dst_ptr` in the peer;
    /// returns a Transfer handle (completes once the data is in place).
    #[pyo3(signature = (remote_url, src_ptr, dst_ptr, length, timeout_ms=None))]
    fn put_async(
        &self,
        remote_url: &str,
        src_ptr: u64,
        dst_ptr: u64,
        length: u64,
        timeout_ms: Option<u64>,
    ) -> PyResult<PyTransfer> {
        let c = self
            .e
            .rma_async(
                remote_url,
                true,
                src_ptr,
                dst_ptr,
                length,
                ms(timeout_ms),
                None,
            )
            .map_err(to_py)?;
        Ok(PyTransfer { c })
    }

    /// One-sided write followed (after remote completion) by a signal
    /// message carrying `msg`; the peer receives it with recv_msg().
    #[pyo3(signature = (remote_url, src_ptr, dst_ptr, length, msg, timeout_ms=None))]
    fn put_signal(
        &self,
        remote_url: &str,
        src_ptr: u64,
        dst_ptr: u64,
        length: u64,
        msg: &Bound<'_, PyAny>,
        timeout_ms: Option<u64>,
    ) -> PyResult<PyTransfer> {
        let msg = bytes_arg(msg)?;
        let c = self
            .e
            .put_signal(remote_url, src_ptr, dst_ptr, length, msg, ms(timeout_ms))
            .map_err(to_py)?;
        Ok(PyTransfer { c })
    }

    /// Armed put chain (see connex_rs ChainSpec): once the u32 at local
    /// `doorbell` reaches `doorbell_val` and the peer's u32 at `gate`
    /// reaches `gate_val`, put `length` bytes src -> dst, then (remotely
    /// complete) the u32 `flag_val` to the peer's `flag`. Runs on the
    /// progress thread; chains of one `queue` run in order. Comparisons are
    /// cyclic (counters may wrap). `cancel`: address of a local u32 that
    /// cancels the chain when nonzero (write it from the CPU only); without
    /// it the value 0x7FFFFFFF in the doorbell or gate cancels.
    /// `arm_timeout_ms` bounds the doorbell wait, `timeout_ms` each RMA and
    /// the gate wait. A put from GPU memory smaller than UCX_ZCOPY_THRESH
    /// (4096 by default) fails with an error instead of crashing in UCX.
    /// Over cuda_ipc, finish one transfer with each peer and region before
    /// a stream of the same process parks in cuStreamWaitValue32: the first
    /// cuda_ipc copy to a peer can be held behind such a parked stream.
    /// Into GPU memory over TCP (no cuda_ipc, no RDMA) the receiver's
    /// progress thread copies the data in with CUDA calls; those can block
    /// while a stream of the receiver is parked in cuStreamWaitValue32, so
    /// such a receiver should wait on the host instead.
    #[pyo3(signature = (remote_url, doorbell, doorbell_val, gate, gate_val, src_ptr, dst_ptr,
                        length, flag, flag_val, queue=0, timeout_ms=None, cancel=0,
                        arm_timeout_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn put_chain(
        &self,
        remote_url: &str,
        doorbell: u64,
        doorbell_val: u32,
        gate: u64,
        gate_val: u32,
        src_ptr: u64,
        dst_ptr: u64,
        length: u64,
        flag: u64,
        flag_val: u32,
        queue: u64,
        timeout_ms: Option<u64>,
        cancel: u64,
        arm_timeout_ms: Option<u64>,
    ) -> PyResult<PyTransfer> {
        let spec = crate::engine::ChainSpec {
            doorbell,
            doorbell_val,
            gate,
            gate_val,
            src: src_ptr,
            dst: dst_ptr,
            len: length,
            flag,
            flag_val,
            queue,
            timeout: ms(timeout_ms),
            cancel,
            arm_timeout: ms(arm_timeout_ms),
        };
        let c = self.e.put_chain(remote_url, spec).map_err(to_py)?;
        Ok(PyTransfer { c })
    }

    /// Sends a message to a peer given by URL (connects on demand) or by
    /// logical-id tuple (an already connected peer).
    fn send_msg(
        &self,
        py: Python<'_>,
        peer: &Bound<'_, PyAny>,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let t = target(peer)?;
        let data = bytes_arg(data)?;
        let e = self.e.clone();
        py.allow_threads(move || e.send_msg(t, data)).map_err(to_py)
    }

    /// Next message as (peer tuple, bytes), or None after `timeout_ms` (or
    /// once the engine is closed).
    #[pyo3(signature = (timeout_ms=None))]
    fn recv_msg<'py>(
        &self,
        py: Python<'py>,
        timeout_ms: Option<u64>,
    ) -> Option<(PeerT, Bound<'py, PyBytes>)> {
        let e = self.e.clone();
        let m = py.allow_threads(move || e.recv_msg(ms(timeout_ms)));
        m.map(|(p, d)| (tup(&p), PyBytes::new_bound(py, &d)))
    }

    fn connect(&self, py: Python<'_>, remote_url: &str) -> PyResult<()> {
        let e = self.e.clone();
        py.allow_threads(move || e.connect(remote_url))
            .map_err(to_py)
    }

    fn disconnect(&self, py: Python<'_>, peer: PeerT) -> PyResult<()> {
        let e = self.e.clone();
        py.allow_threads(move || e.disconnect(&lid(&peer)))
            .map_err(to_py)
    }

    /// Next peer event dict ({"type": "up"|"joined"|"failed", "peer", ...}) or
    /// None after `timeout_ms` (or once the engine is closed).
    #[pyo3(signature = (timeout_ms=None))]
    fn wait_event<'py>(
        &self,
        py: Python<'py>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        let e = self.e.clone();
        match py.allow_threads(move || e.wait_event(ms(timeout_ms))) {
            Some(ev) => Ok(Some(event_dict(py, &ev)?)),
            None => Ok(None),
        }
    }

    /// The group of `urls` (member URLs in any order, this engine's
    /// included). No traffic: connections open on first use.
    fn group(&self, urls: Vec<String>) -> PyResult<PyGroup> {
        let g = self.e.group(&urls).map_err(to_py)?;
        Ok(PyGroup { g: Arc::new(g) })
    }

    /// Variable all-to-all over `group` (sizes and displacements in bytes,
    /// indexed by rank): send_sizes[j] bytes at send_ptr + send_displs[j]
    /// go to rank j, rank j's slice lands at recv_ptr + recv_displs[j].
    /// Displacements default to contiguous in rank order. Without
    /// `recv_sizes` the sizes are exchanged first (one 8-byte message per
    /// peer); every slice must fit in `recv_cap` bytes. Host or GPU memory,
    /// no registration; both buffers must stay valid and the send buffer
    /// unmodified until the returned CollWork completes (and, if it fails,
    /// until the engine closes: a canceled receive may still be written).
    /// `copy_self` copies this rank's own slice with a host memcpy: turn it
    /// off for GPU memory and copy that slice on the device. Every member
    /// must issue the same collectives in the same order. A failure breaks
    /// the group (later collectives raise): create a new group.
    #[pyo3(signature = (group, send_ptr, send_sizes, recv_ptr, recv_cap, recv_sizes=None,
                        send_displs=None, recv_displs=None, copy_self=true, timeout_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn all_to_all_v(
        &self,
        group: &PyGroup,
        send_ptr: u64,
        send_sizes: Vec<u64>,
        recv_ptr: u64,
        recv_cap: u64,
        recv_sizes: Option<Vec<u64>>,
        send_displs: Option<Vec<u64>>,
        recv_displs: Option<Vec<u64>>,
        copy_self: bool,
        timeout_ms: Option<u64>,
    ) -> PyResult<PyCollWork> {
        let w = self
            .e
            .all_to_all_v(
                &group.g,
                AllToAllV {
                    send: send_ptr,
                    send_sizes,
                    send_displs,
                    recv: recv_ptr,
                    recv_cap,
                    recv_sizes,
                    recv_displs,
                    copy_self,
                    timeout: ms(timeout_ms),
                },
            )
            .map_err(to_py)?;
        Ok(PyCollWork { w })
    }

    /// All-to-all with `size` bytes per rank pair (contiguous slices, no
    /// count exchange). Same buffer rules as all_to_all_v.
    #[pyo3(signature = (group, send_ptr, recv_ptr, size, copy_self=true, timeout_ms=None))]
    fn all_to_all(
        &self,
        group: &PyGroup,
        send_ptr: u64,
        recv_ptr: u64,
        size: u64,
        copy_self: bool,
        timeout_ms: Option<u64>,
    ) -> PyResult<PyCollWork> {
        let n = group.g.size();
        let cap = size
            .checked_mul(n as u64)
            .ok_or_else(|| PyValueError::new_err("size * group size overflows"))?;
        let w = self
            .e
            .all_to_all_v(
                &group.g,
                AllToAllV {
                    send: send_ptr,
                    send_sizes: vec![size; n],
                    recv: recv_ptr,
                    recv_cap: cap,
                    recv_sizes: Some(vec![size; n]),
                    copy_self,
                    timeout: ms(timeout_ms),
                    ..Default::default()
                },
            )
            .map_err(to_py)?;
        Ok(PyCollWork { w })
    }

    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let e = self.e.clone();
        let s = py.allow_threads(move || e.stats());
        let d = PyDict::new_bound(py);
        d.set_item("eps_created", s.ep.eps_created)?;
        d.set_item("eps_closed", s.ep.eps_closed)?;
        d.set_item("live_peers", s.ep.live_peers)?;
        d.set_item("failures", s.ep.failures)?;
        d.set_item("rejoins", s.ep.rejoins)?;
        d.set_item("heartbeat_failures", s.ep.heartbeat_failures)?;
        d.set_item("crossed_connects", s.ep.crossed_connects)?;
        d.set_item("dropped_events", s.ep.dropped_events)?;
        d.set_item("closes_pending", s.ep.closes_pending)?;
        d.set_item("anon_eps", s.ep.anon_eps)?;
        d.set_item("cancel_deferred", s.ep.cancel_deferred)?;
        d.set_item("regions", s.regions)?;
        d.set_item("region_bytes", s.region_bytes)?;
        d.set_item("remote_rkeys", s.remote_rkeys)?;
        d.set_item("inflight", s.inflight)?;
        d.set_item("rma_ok", s.rma_ok)?;
        d.set_item("rma_err", s.rma_err)?;
        d.set_item("rkey_fetches", s.rkey_fetches)?;
        d.set_item("invalidations", s.invalidations)?;
        d.set_item("op_timeouts", s.op_timeouts)?;
        d.set_item("wakeups", s.wakeups)?;
        d.set_item("stall_dumps", s.stall_dumps)?;
        d.set_item("colls", s.colls)?;
        d.set_item("coll_failures", s.coll_failures)?;
        d.set_item("coll_msgs", s.coll_msgs)?;
        d.set_item("colls_running", s.colls_running)?;
        Ok(d)
    }

    /// Text dump of the progress thread's state for debugging (format not
    /// stable): armed chains per queue with their stage, time in it and
    /// doorbell word, in-flight RMAs with age and flush state, rkey waits,
    /// counters. If the progress thread does not answer within
    /// `timeout_ms` (it is stuck inside a UCX or CUDA call), says so and
    /// gives progress_state() instead. Setting CONNEX_RS_STALL_DUMP_S=<s>
    /// before the engine starts writes this dump to stderr when an RMA or
    /// a chain step has made no progress for that long.
    #[pyo3(signature = (timeout_ms=2000))]
    fn debug_dump(&self, py: Python<'_>, timeout_ms: u64) -> String {
        let e = self.e.clone();
        py.allow_threads(move || e.debug_dump(Duration::from_millis(timeout_ms)))
    }

    /// Test hook: the progress thread sleeps `ms` inside a command, as if
    /// stuck in a blocking call.
    fn _test_block(&self, ms: u64) {
        self.e.test_block(std::time::Duration::from_millis(ms));
    }

    /// Where the progress thread is, read without its help: loops (passes
    /// so far; stops moving when it is stuck), site (step of the current
    /// pass), pass_ns (time in the current pass), stopped.
    fn progress_state<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let p = self.e.progress_state();
        let d = PyDict::new_bound(py);
        d.set_item("loops", p.loops)?;
        d.set_item("site", p.site)?;
        d.set_item("pass_ns", p.pass_ns)?;
        d.set_item("stopped", p.stopped)?;
        Ok(d)
    }

    fn close(&self, py: Python<'_>) {
        let e = self.e.clone();
        py.allow_threads(move || e.shutdown());
    }

    #[getter]
    fn closed(&self) -> bool {
        !self.e.is_running()
    }
}

#[pyfunction(name = "now_ns")]
fn py_now_ns() -> u64 {
    now_ns()
}

#[pymodule]
fn connex_rs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyEndpoint>()?;
    m.add_class::<PyEngine>()?;
    m.add_class::<PyTransfer>()?;
    m.add_class::<PyGroup>()?;
    m.add_class::<PyCollWork>()?;
    m.add_function(wrap_pyfunction!(py_now_ns, m)?)?;
    Ok(())
}
