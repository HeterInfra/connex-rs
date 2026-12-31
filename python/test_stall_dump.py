# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the Connex project
"""CONNEX_RS_STALL_DUMP_S and Engine.debug_dump / progress_state.

A peer process is stopped (SIGSTOP) after it registered its buffers; a put
chain to it then cannot complete over TCP, so the sender's progress thread
must write one CONNEX_RS_STALL_DUMP to stderr naming the stuck chain and
RMA, while debug_dump() keeps answering and progress_state() keeps moving.

usage: PYTHONPATH=<dir with connex_rs> UCX_TLS=tcp python3 python/test_stall_dump.py
"""
import json
import os
import signal
import subprocess
import sys
import time

N = 1 << 20


def peer():
    import connex_rs
    e = connex_rs.Engine("sd", 1, listen_ip="127.0.0.1")
    dst = e.allocate_managed_buffer(N)
    flag = e.allocate_managed_buffer(64)
    print(json.dumps({"url": e.local_url, "dst": dst, "flag": flag}), flush=True)
    sys.stdin.readline()
    e.close()


def sender():
    import connex_rs
    p = subprocess.Popen([sys.executable, __file__, "peer"], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, text=True)
    try:
        info = json.loads(p.stdout.readline())
        e = connex_rs.Engine("sd", 0, listen_ip="127.0.0.1")
        src = e.allocate_managed_buffer(N)
        e.write_bytes_to_buffer(src, b"\x5a" * N, N)
        e.connect(info["url"])
        # warm: rkeys cached, link up
        e.put_chain(info["url"], 0, 0, 0, 0, src, info["dst"], N, info["flag"], 1,
                    timeout_ms=5000).wait(5000)
        os.kill(p.pid, signal.SIGSTOP)
        t = e.put_chain(info["url"], 0, 0, 0, 0, src, info["dst"], N, info["flag"], 2,
                        queue=3, timeout_ms=4000)
        time.sleep(1.5)
        d = e.debug_dump()
        s1 = e.progress_state()
        time.sleep(0.05)
        s2 = e.progress_state()
        st = e.stats()
        os.kill(p.pid, signal.SIGCONT)
        try:
            t.wait(6000)
        except Exception as ex:  # noqa: BLE001  (timeout or peer failure is fine here)
            print("chain after SIGCONT:", repr(ex)[:120])
        print(d)
        print("progress_state", s1, s2)
        assert d.startswith("connex-rs state"), d
        assert "q=3 #0" in d, d
        assert st["stall_dumps"] >= 1, st
        assert s2["loops"] > s1["loops"] and not s2["stopped"], (s1, s2)
        e.close()
        print("OK test_stall_dump")
    finally:
        if p.poll() is None:
            os.kill(p.pid, signal.SIGCONT)
            p.kill()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "peer":
        peer()
    else:
        os.environ.setdefault("CONNEX_RS_STALL_DUMP_S", "0.5")
        sender()
