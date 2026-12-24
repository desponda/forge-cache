"""Run five alternating pairs against fresh loopback-only CAS servers on Linux."""
import hashlib
import http.client
import json
from pathlib import Path
import platform
import signal
import os
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
BUILD = '20261223T153852Z-0a23ec3'
DIGEST = '12e1260021e3e1a3f839d6b665c078ba5ffe2c54c688eedacaadf6e10d3c29ac'


def owns_listeners(pid, ports):
    # Match listening socket inodes to this child, including the metrics server.
    owned = set()
    for fd in Path(f'/proc/{pid}/fd').iterdir():
        try:
            owned.add(os.readlink(fd))
        except FileNotFoundError:
            continue
    listening = set()
    for row in Path('/proc/net/tcp').read_text().splitlines()[1:]:
        fields = row.split()
        address, port = fields[1].split(':')
        if address == '0100007F' and fields[3] == '0A' and f'socket:[{fields[9]}]' in owned:
            listening.add(int(port, 16))
    return ports <= listening


def ready(server, ports):
    for _ in range(150):
        if server.poll() is not None:
            raise RuntimeError('server exited during startup')
        if owns_listeners(server.pid, ports):
            return
        time.sleep(0.1)
    raise TimeoutError('server startup')


def cpu_seconds(pid):
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')


def refresh_bytes():
    conn = http.client.HTTPConnection('127.0.0.1', 9980, timeout=5)
    try:
        conn.request('GET', '/metrics')
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError('missing Buildbarn metrics')
        prefix = 'buildbarn_blobstore_flat_blob_access_refreshes_size_bytes_sum'
        values = [float(line.split()[1]) for line in response.read().decode().splitlines()
                  if line.startswith(prefix + '{') and 'storage_type="cs"' in line
                  and 'operation="Get"' in line]
        if len(values) != 1 or not values[0].is_integer() or values[0] < 0:
            raise RuntimeError('invalid Buildbarn refresh counter')
        return int(values[0])
    finally:
        conn.close()


def trial(name, binary):
    with tempfile.TemporaryDirectory(prefix='forge-pair-') as work:
        if name == 'buildbarn':
            for store in ('cas', 'cms', 'ac'):
                (Path(work) / store).mkdir()
            cmd = [binary, ROOT / 'benchmarks/bb_storage.jsonnet']
        else:
            cmd = ['node', ROOT / 'tools/compare-server.mjs']
        ports = {8980, 9980} if name == 'buildbarn' else {8980}
        server = subprocess.Popen(cmd, cwd=work, stdout=sys.stderr)
        try:
            ready(server, ports)
            cpu = cpu_seconds(server.pid)
            start = time.monotonic()
            result = subprocess.check_output(
                ['node', ROOT / 'tools/compare.mjs', '8980'], timeout=60)
            elapsed = time.monotonic() - start
            cpu = cpu_seconds(server.pid) - cpu
            if server.poll() is not None or not owns_listeners(server.pid, ports):
                raise RuntimeError('lost server during trial')
            status = Path(f'/proc/{server.pid}/status').read_text().splitlines()
            peak = next(int(line.split()[1]) for line in status if line.startswith('VmHWM:'))
            if name == 'buildbarn':
                refresh = refresh_bytes()
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
                    raise

        # Ephemeral Buildbarn can exit directly on our SIGTERM.
        expected = (0, -signal.SIGTERM) if name == "buildbarn" else (0,)
        if server.returncode not in expected:
            raise RuntimeError(f'{name} exited with {server.returncode}')
        if name == 'forge':
            writes = json.loads((Path(work) / 'writes.json').read_text())
            refresh = writes['refreshBytes']
            if refresh != 0:
                raise RuntimeError('unexpected Forge payload refresh')
        return dict(server=name, clientSeconds=elapsed, serverPeakKiB=peak,
                    serverCpuSeconds=round(cpu, 4), getRefreshBytes=refresh, **json.loads(result))


def main():
    binary = Path(sys.argv[1]).resolve()
    with binary.open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != DIGEST:
            raise ValueError('expected bb_storage.linux_amd64 ' + BUILD)

    def git(*args):
        return subprocess.check_output(['git', *args], cwd=ROOT, text=True).strip()
    cpu = next(line.split(':', 1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
               if line.startswith('model name'))
    report = dict(cpu=cpu, ramBytes=os.sysconf('SC_PHYS_PAGES') * os.sysconf('SC_PAGE_SIZE'),
                  filesystem=subprocess.check_output(['stat', '-f', '-c', '%T', tempfile.gettempdir()], text=True).strip(),
                  buildbarn=BUILD, forge=git('rev-parse', 'HEAD'), dirty=bool(git('status', '--porcelain')),
                  kernel=platform.release(), node=subprocess.check_output(['node', '-v'], text=True).strip(),
                  trials=[])
    for pair in range(5):
        order = ['forge', 'buildbarn']
        for name in (order if pair % 2 == 0 else reversed(order)):
            report['trials'].append(trial(name, binary))
    print(json.dumps(report))


if __name__ == '__main__':
    main()
