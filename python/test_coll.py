# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the Connex project
"""Collectives from Python: all_to_all_v / all_to_all across processes, one
engine each, host memory. Uneven and zero sizes, exchanged and known
receive counts, one engine command per collective, and a broken group after
a size mismatch.

usage: PYTHONPATH=<dir with connex_rs> UCX_TLS=tcp python3 python/test_coll.py [world]
"""
import ctypes
import multiprocessing as mp
import sys

import connex_rs

ITERS = 8


def size(src, dst, it):
    return [0, 5, 4096, 1 << 20, 70_000][(src + 2 * dst + it) % 5]


def fill(src, dst, it, n):
    return bytes((src * 31 + dst * 7 + it * 3 + i) & 0xFF for i in range(n)) if n < 4096 else \
        (bytes(((src * 31 + dst * 7 + it * 3 + i) & 0xFF) for i in range(256)) * (n // 256 + 1))[:n]


def rank_main(i, world, urls_q, urls_all, out_q):
    e = connex_rs.Engine("coll", i, listen_ip="127.0.0.1")
    urls_q.put((i, e.local_url))
    urls = urls_all.get()
    g = e.group(urls)
    assert g.size == world and sorted(g.members) == sorted(urls)
    r = g.rank
    try:
        for it in range(ITERS):
            sizes = [size(r, j, it) for j in range(world)]
            send = b"".join(fill(r, j, it, s) for j, s in enumerate(sizes))
            sbuf = ctypes.create_string_buffer(send, len(send) or 1)
            want = [size(j, r, it) for j in range(world)]
            cap = sum(want) + 64
            rbuf = ctypes.create_string_buffer(b"\xee" * cap, cap)
            known = want if it % 2 else None
            w = e.all_to_all_v(g, ctypes.addressof(sbuf), sizes, ctypes.addressof(rbuf), cap,
                               recv_sizes=known, timeout_ms=10000)
            assert w.seq == it
            assert w.wait(), "wait timed out"
            assert w.recv_sizes() == want, (w.recv_sizes(), want)
            got = rbuf.raw
            at = 0
            for j in range(world):
                assert got[at:at + want[j]] == fill(j, r, it, want[j]), f"rank {r} from {j} it {it}"
                at += want[j]
            assert got[at:] == b"\xee" * (cap - at)
        # Equal-size all_to_all.
        k = 1000
        send = b"".join(fill(r, j, 99, k) for j in range(world))
        sbuf = ctypes.create_string_buffer(send, len(send))
        rbuf = ctypes.create_string_buffer(world * k)
        assert e.all_to_all(g, ctypes.addressof(sbuf), ctypes.addressof(rbuf), k,
                            timeout_ms=10000).wait()
        assert rbuf.raw == b"".join(fill(j, r, 99, k) for j in range(world))
        st = e.stats()
        assert st["colls"] == ITERS + 1 and st["coll_failures"] == 0 and st["colls_running"] == 0, st
        # Size mismatch: rank 0 expects one byte less from everyone.
        n = 64
        sbuf = ctypes.create_string_buffer(n * world)
        rbuf = ctypes.create_string_buffer(n * world)
        rs = [n - 1 if (r == 0 and j != r) else n for j in range(world)]
        w = e.all_to_all_v(g, ctypes.addressof(sbuf), [n] * world, ctypes.addressof(rbuf),
                           n * world, recv_sizes=rs, timeout_ms=3000)
        try:
            w.wait()
            failed = False
        except Exception as ex:  # noqa: BLE001
            failed = True
            msg = str(ex)
        if r == 0:
            assert failed and g.broken, "rank 0 must see the mismatch"
            try:
                e.all_to_all(g, ctypes.addressof(sbuf), ctypes.addressof(rbuf), 1)
                raise AssertionError("broken group accepted a collective")
            except ValueError as ex:
                assert "broken" in str(ex), ex
            print(f"rank 0 mismatch: {msg}")
        out_q.put((r, "ok"))
    except Exception as ex:  # noqa: BLE001
        out_q.put((r, f"FAIL {type(ex).__name__}: {ex}"))
    finally:
        e.close()


def main():
    world = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    ctx = mp.get_context("spawn")
    urls_q, out_q = ctx.Queue(), ctx.Queue()
    alls = [ctx.Queue() for _ in range(world)]
    ps = [ctx.Process(target=rank_main, args=(i, world, urls_q, alls[i], out_q)) for i in range(world)]
    for p in ps:
        p.start()
    urls = [None] * world
    for _ in range(world):
        i, u = urls_q.get(timeout=30)
        urls[i] = u
    for q in alls:
        q.put(urls)
    res = sorted(out_q.get(timeout=120) for _ in range(world))
    for p in ps:
        p.join(timeout=30)
    print(res)
    bad = [x for x in res if x[1] != "ok"]
    if bad:
        sys.exit(1)
    print(f"test_coll: ok (world {world})")


if __name__ == "__main__":
    main()
