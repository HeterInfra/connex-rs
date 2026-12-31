# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the Connex project
"""CONNEX_RS_STALL_DUMP_S and Engine.debug_dump / progress_state.

A peer process is stopped (SIGSTOP) after it registered its buffers; a put
chain to it then cannot complete over TCP, so the sender's progress thread
must write one CONNEX_RS_STALL_DUMP to stderr naming the stuck chain and
RMA, while debug_dump() keeps answering and progress_state() keeps moving.

Second case ("stuck"): the progress thread itself is held inside one call
(test hook). The side watchdog must name the step and print the thread's
native stack (signal handler, no ptrace), and debug_dump() must say the
thread did not answer.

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


def stuck_child():
    if os.environ.get("TAKE_SIGNAL") == "1":
        # the application owns the default signal: connex-rs must leave it
        signal.signal(signal.SIGRTMIN + 7, lambda *_: None)
    import connex_rs
    e = connex_rs.Engine("sd", 2, listen_ip="127.0.0.1")
    e._test_block(2500)
    time.sleep(1.5)
    s1 = e.progress_state()
    d = e.debug_dump(timeout_ms=300)
    time.sleep(1.5)
    s2 = e.progress_state()
    print(json.dumps({"s1": s1, "s2": s2, "dump": d}), flush=True)
    e.close()


def run_stuck(**extra):
    env = dict(os.environ, CONNEX_RS_STALL_DUMP_S="0.5", **extra)
    return subprocess.run([sys.executable, __file__, "stuck"], env=env,
                          capture_output=True, text=True, timeout=60)


def stuck_variants():
    for extra, note in (({"CONNEX_RS_STALL_SIGNAL": "off"}, None),
                        ({"TAKE_SIGNAL": "1"}, "already has a handler")):
        r = run_stuck(**extra)
        assert r.returncode == 0, (extra, r.returncode, r.stderr)
        err = r.stderr
        assert "stuck in one pass" in err and "step commands" in err, (extra, err)
        assert "native stack of tid" not in err, (extra, err)
        if note:
            assert note in err, (extra, err)
    print("OK test_stall_dump signal off / taken")


def stuck():
    r = run_stuck()
    print(r.stderr)
    assert r.returncode == 0, r.returncode
    out = json.loads(r.stdout.strip().splitlines()[-1])
    err = r.stderr
    assert out["s1"]["site"] == "commands", out
    assert "did not answer" in out["dump"], out["dump"]
    assert out["s2"]["loops"] > out["s1"]["loops"], out
    assert "stuck in one pass" in err and "step commands" in err, err
    assert "native stack of tid" in err and "end of stack" in err, err
    stack = err.split("native stack of tid", 1)[1].split("end of stack", 1)[0]
    assert "nanosleep" in stack or "connex_rs" in stack, stack
    assert err.count("stuck in one pass") == 1, err
    print("OK test_stall_dump stuck")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "peer":
        peer()
    elif len(sys.argv) > 1 and sys.argv[1] == "stuck":
        stuck_child()
    else:
        os.environ.setdefault("CONNEX_RS_STALL_DUMP_S", "0.5")
        sender()
        stuck()
        stuck_variants()
