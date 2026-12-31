// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Connex project
//! Collective tests: real UCX on loopback ($CONNEX_RS_TEST_TLS, default tcp).
use connex_rs::engine::{AllToAllV, Engine, EngineConfig, Group};
use connex_rs::{Error, LogicalId};
use std::sync::Arc;
use std::time::Duration;

fn setup() -> String {
    static ENV: std::sync::Once = std::sync::Once::new();
    ENV.call_once(|| {
        let tls = std::env::var("CONNEX_RS_TEST_TLS").unwrap_or_else(|_| "tcp".into());
        std::env::set_var("UCX_TLS", tls);
        std::env::set_var("UCX_WARN_UNUSED_ENV_VARS", "n");
        std::env::set_var("UCX_TCP_CM_REUSEADDR", "y");
    });
    std::env::var("CONNEX_RS_TEST_IP").unwrap_or_else(|_| "127.0.0.1".into())
}

/// `n` engines (model `name`) and the group each of them sees.
fn world(name: &str, n: usize) -> Vec<(Arc<Engine>, Group)> {
    let ip = setup();
    let engines: Vec<Arc<Engine>> = (0..n)
        .map(|i| {
            let mut c = EngineConfig::new(LogicalId::new(name, i as u32, 0, 0), &ip, 0);
            c.spin = Duration::from_micros(200);
            Arc::new(Engine::start(c).expect("engine"))
        })
        .collect();
    let urls: Vec<String> = engines.iter().map(|e| e.local_url().to_string()).collect();
    engines
        .into_iter()
        .map(|e| {
            let g = e.group(&urls).unwrap();
            (e, g)
        })
        .collect()
}

/// Byte `i` of the slice rank `src` sends rank `dst` in iteration `it`.
fn val(src: usize, dst: usize, it: usize, i: usize) -> u8 {
    (src * 31 + dst * 7 + it * 3 + i) as u8
}

/// Bytes rank `src` sends rank `dst` in iteration `it`: uneven, with zeros
/// and with slices above the rendezvous threshold.
fn size(src: usize, dst: usize, it: usize) -> u64 {
    match (src + 2 * dst + it) % 5 {
        0 => 0,
        1 => 7,
        2 => 4096 + src as u64,
        3 => (1 << 20) + 13 * dst as u64,
        _ => 300_000,
    }
}

fn run_rank(
    e: &Engine,
    g: &Group,
    it: usize,
    known_counts: bool,
) -> connex_rs::Result<(Vec<u8>, Vec<u64>)> {
    let n = g.size();
    let r = g.rank();
    let send_sizes: Vec<u64> = (0..n).map(|j| size(r, j, it)).collect();
    let mut send = Vec::new();
    for (j, &s) in send_sizes.iter().enumerate() {
        send.extend((0..s as usize).map(|i| val(r, j, it, i)));
    }
    let recv_sizes: Vec<u64> = (0..n).map(|j| size(j, r, it)).collect();
    let total: u64 = recv_sizes.iter().sum();
    // Extra room: with exchanged counts the layout is computed, not given.
    let mut recv = vec![0xEEu8; total as usize + 64];
    let w = e.all_to_all_v(
        g,
        AllToAllV {
            send: send.as_ptr() as u64,
            send_sizes,
            recv: recv.as_mut_ptr() as u64,
            recv_cap: recv.len() as u64,
            recv_sizes: known_counts.then(|| recv_sizes.clone()),
            copy_self: true,
            timeout: Some(Duration::from_secs(10)),
            ..Default::default()
        },
    )?;
    w.done.wait(None).unwrap()?;
    let got = w.recv_sizes().unwrap();
    Ok((recv, got))
}

fn check(r: usize, n: usize, it: usize, recv: &[u8], got: &[u64]) {
    let mut at = 0usize;
    for (j, &g) in got.iter().enumerate().take(n) {
        let s = size(j, r, it) as usize;
        assert_eq!(g, s as u64, "rank {r} size from {j} it {it}");
        for i in 0..s {
            assert_eq!(
                recv[at + i],
                val(j, r, it, i),
                "rank {r} from {j} byte {i} it {it}"
            );
        }
        at += s;
    }
    assert!(
        recv[at..].iter().all(|&b| b == 0xEE),
        "rank {r} wrote past its slices"
    );
}

fn all_ranks<R: Send + 'static>(
    w: &[(Arc<Engine>, Group)],
    f: impl Fn(&Engine, &Group) -> R + Send + Sync + 'static,
) -> Vec<R> {
    let f = Arc::new(f);
    std::thread::scope(|s| {
        let hs: Vec<_> = w
            .iter()
            .map(|(e, g)| {
                let f = f.clone();
                s.spawn(move || f(e, g))
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

#[test]
fn all_to_all_v_uneven_zero_and_large() {
    let w = world("a2av", 4);
    for it in 0..6 {
        let known = it % 2 == 1;
        let out = all_ranks(&w, move |e, g| run_rank(e, g, it, known));
        for (r, res) in out.into_iter().enumerate() {
            let (recv, got) = res.unwrap();
            check(r, 4, it, &recv, &got);
        }
    }
    for (e, g) in &w {
        let s = e.stats();
        assert_eq!(s.colls, 6, "one engine command per collective");
        assert_eq!(s.coll_failures, 0);
        assert_eq!(s.colls_running, 0);
        assert_eq!(g.issued(), 6);
        assert!(!g.is_broken());
    }
}

#[test]
fn two_ranks_and_single_rank() {
    let w = world("a2a2", 2);
    let out = all_ranks(&w, |e, g| run_rank(e, g, 3, false));
    for (r, res) in out.into_iter().enumerate() {
        let (recv, got) = res.unwrap();
        check(r, 2, 3, &recv, &got);
    }
    let one = world("a2a1", 1);
    let (recv, got) = run_rank(&one[0].0, &one[0].1, 2, false).unwrap();
    check(0, 1, 2, &recv, &got);
}

#[test]
fn size_mismatch_breaks_the_group() {
    // Several rounds: the short receive can complete when it is posted (the
    // message arrived first) or later, and both must be caught.
    for round in 0..6 {
        mismatch_round(round);
    }
}

fn mismatch_round(round: usize) {
    let w = world(&format!("a2amis{round}"), 3);
    let out = all_ranks(&w, |e, g| {
        let n = g.size();
        let r = g.rank();
        let send = vec![1u8; 1024];
        let mut recv = vec![0u8; 4096];
        // Every rank sends 100 bytes to each peer, but rank 0 expects 99.
        let want = if r == 0 { 99 } else { 100 };
        let mut recv_sizes = vec![want; n];
        recv_sizes[r] = 100;
        let w = e
            .all_to_all_v(
                g,
                AllToAllV {
                    send: send.as_ptr() as u64,
                    send_sizes: vec![100; n],
                    recv: recv.as_mut_ptr() as u64,
                    recv_cap: recv.len() as u64,
                    recv_sizes: Some(recv_sizes),
                    copy_self: true,
                    timeout: Some(Duration::from_secs(5)),
                    ..Default::default()
                },
            )
            .unwrap();
        let r = w.done.wait(None).unwrap();
        (r, g.is_broken())
    });
    let (r0, broken0) = &out[0];
    assert!(
        matches!(r0, Err(Error::Invalid(m)) | Err(Error::Ucx(_, m)) if !m.is_empty()),
        "rank 0: {r0:?}"
    );
    assert!(broken0);
    // A broken group refuses further collectives at once.
    let (e, g) = &w[0];
    let buf = [0u8; 8];
    let err = e
        .all_to_all_v(
            g,
            AllToAllV {
                send: buf.as_ptr() as u64,
                send_sizes: vec![0; 3],
                recv: buf.as_ptr() as u64,
                recv_cap: 8,
                ..Default::default()
            },
        )
        .err()
        .unwrap();
    assert!(format!("{err}").contains("broken"), "{err}");
}

#[test]
fn missing_member_times_out() {
    let w = world("a2ato", 3);
    // Ranks 0 and 1 run; rank 2 never calls.
    let out = all_ranks(&w[..2], |e, g| {
        let n = g.size();
        let send = [0u8; 64];
        let mut recv = vec![0u8; 256];
        let w = e
            .all_to_all_v(
                g,
                AllToAllV {
                    send: send.as_ptr() as u64,
                    send_sizes: vec![16; n],
                    recv: recv.as_mut_ptr() as u64,
                    recv_cap: recv.len() as u64,
                    copy_self: true,
                    timeout: Some(Duration::from_millis(300)),
                    ..Default::default()
                },
            )
            .unwrap();
        let t0 = std::time::Instant::now();
        let r = w.done.wait(None).unwrap();
        (r, t0.elapsed(), g.is_broken())
    });
    for (r, dt, broken) in out {
        assert_eq!(r, Err(Error::Timeout));
        assert!(dt < Duration::from_secs(3), "{dt:?}");
        assert!(broken);
    }
}

#[test]
fn peer_death_fails_the_collective() {
    let w = world("a2adie", 3);
    // Links first, so the death is seen as a peer failure.
    for r in all_ranks(&w, |e, g| run_rank(e, g, 0, false).map(|_| ())) {
        r.unwrap();
    }
    let out = std::thread::scope(|s| {
        let hs: Vec<_> = w[..2]
            .iter()
            .map(|(e, g)| {
                s.spawn(move || {
                    let n = g.size();
                    let send = [0u8; 64];
                    let mut recv = vec![0u8; 256];
                    let w = e
                        .all_to_all_v(
                            g,
                            AllToAllV {
                                send: send.as_ptr() as u64,
                                send_sizes: vec![16; n],
                                recv: recv.as_mut_ptr() as u64,
                                recv_cap: recv.len() as u64,
                                recv_sizes: Some(vec![16; n]),
                                copy_self: true,
                                timeout: Some(Duration::from_secs(20)),
                                ..Default::default()
                            },
                        )
                        .unwrap();
                    let t0 = std::time::Instant::now();
                    (w.done.wait(None).unwrap(), t0.elapsed())
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(200));
        w[2].0.shutdown();
        hs.into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    for (r, dt) in out {
        assert!(matches!(r, Err(Error::PeerFailed(_))), "{r:?}");
        assert!(dt < Duration::from_secs(10), "{dt:?}");
    }
}
