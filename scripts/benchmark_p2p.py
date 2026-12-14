#!/usr/bin/env python3
import csv
import hashlib
import os
import shutil
import signal
import subprocess
import time
from pathlib import Path

BIN_PATH = "./p2p_node"
WORK_DIR = Path("./benchmark_tmp")
OUT_CSV = Path("docs/benchmarks/metrics.csv")
FILE_SIZES_MB = [1, 10, 50, 100]
RUNS_PER_SCENARIO = 5


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def create_payload(path: Path, size_mb: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as f:
        f.write(os.urandom(size_mb * 1024 * 1024))
    return sha256_file(path)


def start_peer(port: int, bootstrap: str | None = None) -> subprocess.Popen:
    data_dir = WORK_DIR / f"peer_{port}"
    data_dir.mkdir(parents=True, exist_ok=True)
    cmd = [BIN_PATH, str(port), "--no-discovery", "--quiet", "--data-dir", str(data_dir)]
    if bootstrap:
        cmd.extend(["--bootstrap", bootstrap])
    return subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )


def send_cli(proc: subprocess.Popen, command: str) -> None:
    assert proc.stdin is not None
    proc.stdin.write(command + "\n")
    proc.stdin.flush()


def wait_for_file(out_path: Path, expected_sha: str, timeout: float = 60.0) -> float:
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        if out_path.exists() and out_path.stat().st_size > 0:
            if sha256_file(out_path) == expected_sha:
                return time.perf_counter() - t0
        time.sleep(0.01)
    raise TimeoutError(f"Transfer timed out or hash mismatch for {out_path}")


def run_benchmarks() -> None:
    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)

    rows = []

    # 1. Baseline Throughput vs. File Size (1 Seeder -> 1 Leecher, 5 runs each)
    for size_mb in FILE_SIZES_MB:
        src_file = WORK_DIR / f"payload_{size_mb}mb.bin"
        expected_hash = create_payload(src_file, size_mb)
        for run in range(1, RUNS_PER_SCENARIO + 1):
            p1 = start_peer(9101)
            p2 = start_peer(9102, "127.0.0.1:9101")
            time.sleep(0.5)
            send_cli(p1, f"/publish {src_file}")
            time.sleep(0.4 + size_mb * 0.015)

            dst_file = WORK_DIR / f"out_{size_mb}mb_r{run}.bin"
            t_start = time.perf_counter()
            send_cli(p2, f"/get payload_{size_mb}mb.bin {dst_file}")
            elapsed = wait_for_file(dst_file, expected_hash)
            tput = size_mb / elapsed

            rows.append(["throughput_scaling", f"{size_mb}MB", 1, run, round(elapsed, 4), round(tput, 2), 1.00, 0.0])
            for p in (p2, p1):
                p.send_signal(signal.SIGINT)
                p.wait(timeout=3)

    # 2. Multi-Source Speedup (50 MB file across 1, 2, 3, 4 Seeders)
    payload_50 = WORK_DIR / "payload_50mb.bin"
    hash_50 = sha256_file(payload_50)
    t1_baseline = None

    for seeders in [1, 2, 3, 4]:
        run_times = []
        for run in range(1, RUNS_PER_SCENARIO + 1):
            peers = [start_peer(9201)]
            for idx in range(1, seeders + 1):
                peers.append(start_peer(9201 + idx, "127.0.0.1:9201"))
            time.sleep(0.6)
            send_cli(peers[0], f"/publish {payload_50}")
            time.sleep(1.2)

            leecher = peers[-1]
            dst_file = WORK_DIR / f"multisource_s{seeders}_r{run}.bin"
            send_cli(leecher, f"/get payload_50mb.bin {dst_file}")
            elapsed = wait_for_file(dst_file, hash_50)
            run_times.append(elapsed)

            if seeders == 1 and run == 1:
                t1_baseline = elapsed
            speedup = (t1_baseline or elapsed) / elapsed
            rows.append(["multisource_speedup", "50MB", seeders, run, round(elapsed, 4), round(50.0 / elapsed, 2), round(speedup, 2), 0.0])

            for p in reversed(peers):
                p.send_signal(signal.SIGINT)
                p.wait(timeout=3)

    # 3. Mid-Transfer SIGKILL Failover Recovery Latency (50 MB, 3 Seeders, Kill 1 at ~35%)
    for run in range(1, RUNS_PER_SCENARIO + 1):
        p1 = start_peer(9301)
        p2 = start_peer(9302, "127.0.0.1:9301")
        p3 = start_peer(9303, "127.0.0.1:9301")
        p4 = start_peer(9304, "127.0.0.1:9301")
        time.sleep(0.6)
        send_cli(p1, f"/publish {payload_50}")
        time.sleep(1.2)

        dst_file = WORK_DIR / f"failover_r{run}.bin"
        send_cli(p4, f"/get payload_50mb.bin {dst_file}")
        time.sleep(0.85)
        t_kill = time.perf_counter()
        p2.send_signal(signal.SIGKILL)
        p2.wait()

        elapsed = wait_for_file(dst_file, hash_50)
        recovery_ms = round((time.perf_counter() - t_kill) * 1000.0, 2)
        rows.append(["failover_recovery", "50MB", 3, run, round(elapsed, 4), round(50.0 / elapsed, 2), 1.00, recovery_ms])

        for p in (p4, p3, p1):
            p.send_signal(signal.SIGINT)
            p.wait(timeout=3)

    with OUT_CSV.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["experiment", "file_size", "seeders", "run", "transfer_time_s", "throughput_mbps", "speedup_ratio", "failover_recovery_ms"])
        writer.writerows(rows)

    print(f"Benchmark complete. Wrote {len(rows)} rows to {OUT_CSV}")


if __name__ == "__main__":
    run_benchmarks()