"""Linux loopback CAS comparison. Run npm ci --ignore-scripts first.
Run python3 scripts/http_pair.py from a clean tree. Redirect JSON outside it.
Set TMPDIR to choose the storage filesystem. Both services use fresh stores.
"""
import hashlib
import http.client
import json
import os
import platform
import re
import select
import signal
import subprocess
import tempfile
import time
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / 'native/target/release/forge-cas'
BUILD = ['cargo', 'build', '--release', '--locked', '--bin', 'forge-cas',
         '--manifest-path', 'native/Cargo.toml', '--target-dir', 'native/target']
SEED, SIZE, WARM, COUNT = 42, 60 * 1024, 16, 128
CAP = 64 * 1024 * 1024
TICK_MS = 1000 / os.sysconf('SC_CLK_TCK')


def output(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True, timeout=30).strip()


def revision():
    if output('git', 'status', '--porcelain', '--untracked-files=normal'):
        raise RuntimeError('Benchmark requires a clean checkout')
    return output('git', 'rev-parse', 'HEAD')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def fixtures():
    state = SEED
    trace = []
    for _ in range(WARM + COUNT):
        data = bytearray(SIZE)
        for i in range(SIZE):
            state = (state * 1664525 + 1013904223) & 0xffffffff
            data[i] = state >> 24
        trace.append((sha(data), bytes(data)))
    if len({key for key, _ in trace}) != len(trace):
        raise RuntimeError('Duplicate fixture')
    return trace


def sample(pid):
    base = Path('/proc') / str(pid)
    # Skip the command name in parentheses, which may contain spaces.
    fields = (base / 'stat').read_text().rsplit(')', 1)[1].split()
    status = (base / 'status').read_text()
    mem = dict(re.findall(r'^(VmRSS|VmHWM):\s+(\d+) kB', status, re.M))
    return int(fields[11]), int(fields[12]), int(mem['VmRSS']), int(mem['VmHWM'])


def request(port, method, key, data):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    try:
        start = time.perf_counter_ns()
        conn.request(method, '/cas/' + key, data if method == 'PUT' else None,
                     {'Connection': 'close'})
        response = conn.getresponse()
        body = response.read(SIZE + 1)
        elapsed = time.perf_counter_ns() - start
        if response.status != 200:
            raise RuntimeError(f'{method} {key} returned {response.status}')
        if method == 'GET' and (sha(body) != key or body != data):
            raise RuntimeError(f'Incorrect response for {key}')
        return elapsed
    finally:
        conn.close()


def listen_port(stream):
    out = b''
    while len(out) < 8192:
        if not select.select([stream], [], [], 8)[0]:
            raise TimeoutError('Server startup')
        buf = os.read(stream.fileno(), 4096)
        if not buf:
            break
        out += buf
        match = re.search(rb'(?:^|http://)127\.0\.0\.1:(\d+)\n', out)
        if match and 0 < int(match[1]) <= 65535:
            return int(match[1])
    raise RuntimeError('Expected an ephemeral loopback HTTP endpoint')


def distribution(times):
    times = sorted(times)
    n = len(times)
    return dict(n=n, insufficient=n < 100, **{
        f'p{q}': round(times[(n*q+99)//100-1] / 1e6, 4) for q in (50, 95, 99)
    })


def measure(proc, trace):
    port = listen_port(proc.stdout)
    for key, data in trace[:WARM]:
        request(port, 'PUT', key, data)
        request(port, 'GET', key, data)
    user, system, rss, _ = sample(proc.pid)
    puts, gets = [], []
    start = time.perf_counter_ns()
    for key, data in trace[WARM:]:
        puts.append(request(port, 'PUT', key, data))
        gets.append(request(port, 'GET', key, data))
    ms = (time.perf_counter_ns() - start) / 1e6
    u2, s2, last, peak = sample(proc.pid)
    return dict(elapsedMs=round(ms, 3), putMs=distribution(puts), getMs=distribution(gets),
                userMs=(u2-user)*TICK_MS, sysMs=(s2-system)*TICK_MS,
                rssStartKiB=rss, rssEndKiB=last, lifetimeHwmKiB=peak)


def trial(kind, pair, trace):
    with tempfile.TemporaryDirectory(prefix='forge-pair-') as folder:
        env = dict(os.environ, TMPDIR=folder, FORGE_MAX_BYTES=str(CAP),
                   FORGE_MAX_OBJECTS='65536', FORGE_MAX_PARTS='262144')
        env.pop('NODE_COMPILE_CACHE', None)
        cmd = ([str(BINARY), folder, '0'] if kind == 'rust' else
               ['node', str(ROOT / 'src/server.mjs'), 'cache.db', '0', '0'])
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, cwd=folder, env=env) as proc:
            try:
                signal.alarm(60)
                result = dict(kind=kind, pair=pair, **measure(proc, trace))
                if proc.poll() is not None:
                    raise RuntimeError(f'{kind} exited during trial')
            finally:
                signal.alarm(0)
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
                    raise
            expected = -signal.SIGTERM if kind == 'rust' else 0
            if proc.returncode != expected:
                raise RuntimeError(f'{kind} unexpected shutdown {proc.returncode}')
            return result


def timeout(*_):
    raise TimeoutError('Trial exceeded 60 seconds')


def main():
    head = revision()
    subprocess.run(BUILD, cwd=ROOT, check=True, timeout=900, stdout=subprocess.DEVNULL)
    trace = fixtures()
    cpu = re.search(r'^model name\s*:\s*(.+)', Path('/proc/cpuinfo').read_text(), re.M)
    info = dict(revision=head, build=BUILD, binarySha256=sha(BINARY.read_bytes()),
                node=output('node', '-v'), rust=output('rustc', '-V'), cargo=output('cargo', '-V'),
                python=platform.python_version(), kernel=platform.release(), arch=platform.machine(),
                cpu=cpu[1] if cpu else None, cpuTickMs=TICK_MS, logicalCPUs=os.cpu_count(),
                ramBytes=os.sysconf('SC_PHYS_PAGES') * os.sysconf('SC_PAGE_SIZE'),
                filesystem=output('stat', '-f', '-c', '%T', tempfile.gettempdir()),
                seed=SEED, bytes=SIZE, concurrency=1, capBytes=CAP, warmPairs=WARM,
                measuredPairs=COUNT, traceSha256=sha(''.join(k for k, _ in trace).encode()),
                journal='SQLite WAL FULL, Rust syncs separate payload groups',
                scope='Shared host assumed, serial PUT then immediate GET, fresh TCP per request',
                timing='Nearest rank incl. connection, elapsed includes verification, HWM includes startup',
                hostWrites=None)
    if info['traceSha256'] != '98c08918cb9a5ff319100ee2f7ef8fb78e2b459ae5ca4b5ad17d81746e7c7644':
        raise RuntimeError('HTTP workload v1 changed')
    signal.signal(signal.SIGALRM, timeout)
    rows = []
    for pair in range(1, 6):
        for kind in (['rust', 'node'] if pair % 2 else ['node', 'rust']):
            rows.append(trial(kind, pair, trace))
    if revision() != head or sha(BINARY.read_bytes()) != info['binarySha256']:
        raise RuntimeError('Revision or binary changed during benchmark')
    summary = {}
    for kind in ['rust', 'node']:
        elapsed = [row['elapsedMs'] for row in rows if row['kind'] == kind]
        summary[kind] = dict(min=min(elapsed), median=median(elapsed), max=max(elapsed))
    print(json.dumps(dict(version=1, info=info, trials=rows, elapsedMs=summary), indent=2))


if __name__ == '__main__':
    main()
