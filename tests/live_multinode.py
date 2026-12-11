#!/usr/bin/env python3
"""Localhost smoke test for mesh, encrypted chat, replication, download, and source loss."""
import hashlib
import os
import pathlib
import re
import queue
import signal
import shutil
import subprocess
import threading
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
BUILD = ROOT / "build"
LIVE = BUILD / "live-system"
NODE = BUILD / "p2p_node"


class Node:
    def __init__(self, port, bootstrap=None):
        args = [str(NODE), "--port", str(port), "--key", "local-demo-key"]
        if bootstrap:
            args += ["--bootstrap", bootstrap]
        self.proc = subprocess.Popen(args, cwd=ROOT, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, bufsize=1)
        self.lines = []
        self.cv = threading.Condition()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            with self.cv:
                self.lines.append(line.rstrip())
                self.cv.notify_all()

    def send(self, text):
        self.proc.stdin.write(text + "\n")
        self.proc.stdin.flush()

    def wait_for(self, needle, timeout=20):
        end = time.monotonic() + timeout
        with self.cv:
            while time.monotonic() < end:
                if any(needle in line for line in self.lines):
                    return True
                self.cv.wait(min(0.25, end - time.monotonic()))
        return False

    def snapshot(self):
        with self.cv:
            return list(self.lines)

    def stop(self):
        if self.proc.poll() is None:
            self.send("/quit")
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def main():
    LIVE.mkdir(parents=True, exist_ok=True)
    source = LIVE / "shared.bin"
    downloaded = LIVE / "downloaded_shared.bin"
    blob = bytes((i * 37 + 19) & 255 for i in range(2 * 1024 * 1024 + 123))
    source.write_bytes(blob)
    nodes = []
    peer_ids = []
    base = 9001
    try:
        nodes.append(Node(base))
        time.sleep(3.8)  # allow the first serverless genesis election to settle
        for index in range(1, 4):
            nodes.append(Node(base + index, f"127.0.0.1:{base}"))
            time.sleep(1.2)
        time.sleep(2.0)

        for node in nodes:
            match = re.search(r"P2P node starting peer=(\d+)", "\n".join(node.snapshot()))
            require(match is not None, "could not identify a node's storage directory")
            peer_ids.append(match.group(1))
            shutil.rmtree(ROOT / f".p2p_chunks_{match.group(1)}", ignore_errors=True)

        for node in nodes:
            node.send("/peers")
        time.sleep(1.0)
        require(all(sum("peer=" in line for line in node.snapshot()) >= 3 for node in nodes),
                "mesh did not converge to four peers")
        print("[PASS] four-node localhost mesh converged")

        node1_id = re.search(r"P2P node starting peer=(\d+)", "\n".join(nodes[1].snapshot()))
        peer_lines = [line for line in nodes[0].snapshot() if "peer=" in line]
        remote_id = node1_id.group(1) if node1_id else None
        require(remote_id is not None and any(f"peer={remote_id} " in line for line in peer_lines),
                "target node is not present in the peer list")
        nodes[0].send(f"/msg 0x{int(remote_id):04x} encrypted-private-check")
        require(nodes[1].wait_for("encrypted-private-check", 10), "private chat did not arrive")
        print("[PASS] encrypted private chat reached its selected peer")

        nodes[0].send("/chat encrypted-group-check")
        for node in nodes[1:]:
            require(node.wait_for("encrypted-group-check", 10), "encrypted group chat did not arrive")
        print("[PASS] encrypted group chat reached all peers")

        nodes[0].send("/selftest 100")
        for node in nodes[1:]:
            require(node.wait_for("100/100 received, IN ORDER", 20), "encrypted self-test did not verify FIFO")
        print("[PASS] /selftest 100 verified FIFO at every receiver")

        nodes[0].send(f"/share {source}")
        require(nodes[0].wait_for("shared shared.bin", 10), "share command failed")
        lines = nodes[0].snapshot()
        file_id = next((line.split("id=", 1)[1].split()[0] for line in lines if "shared shared.bin" in line and "id=" in line), None)
        require(file_id is not None, "could not read file id")
        time.sleep(3.0)
        for node in nodes[1:]:
            node.send("/files")
            require(node.wait_for(file_id, 10), "manifest/availability did not reach all peers")
        print(f"[PASS] /share announced {file_id} to all peers")

        full_hash = hashlib.sha256(source.read_bytes()).hexdigest()
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            replicated = True
            for index in range(33):
                copies = sum((ROOT / f".p2p_chunks_{peer}" / f"{full_hash}_chunk_{index}.bin").is_file()
                             for peer in peer_ids)
                if copies < 2:
                    replicated = False
                    break
            if replicated:
                break
            time.sleep(0.25)
        require(replicated, "some chunks did not reach R >= 2 replicas")
        print("[PASS] all 33 chunks are stored on at least two distinct nodes")

        # Restart Node 4 with an empty chunk directory so this exercises a real
        # network download instead of reassembling a fully replicated local copy.
        nodes[3].stop()
        shutil.rmtree(ROOT / f".p2p_chunks_{peer_ids[3]}", ignore_errors=True)
        nodes[3] = Node(base + 3, f"127.0.0.1:{base}")
        require(nodes[3].wait_for("P2P node starting peer=", 10), "fresh download node did not start")
        fresh_id = re.search(r"P2P node starting peer=(\d+)", "\n".join(nodes[3].snapshot()))
        require(fresh_id is not None, "could not identify fresh download node")
        peer_ids[3] = fresh_id.group(1)
        manifest_deadline = time.monotonic() + 10
        while time.monotonic() < manifest_deadline and not any(file_id in line for line in nodes[3].snapshot()):
            nodes[3].send("/files")
            time.sleep(0.1)
        require(any(file_id in line for line in nodes[3].snapshot()), "fresh download node did not receive the manifest")

        nodes[3].send(f"/download {file_id} {downloaded}")
        require(nodes[3].wait_for("download started", 10), "download did not start")
        time.sleep(0.25)
        os.kill(nodes[1].proc.pid, signal.SIGKILL)
        nodes[1].proc.wait(timeout=3)
        require(nodes[3].wait_for("download complete", 45), "download did not recover after source SIGKILL")
        require(downloaded.exists(), "download output missing")
        expected = full_hash
        actual = hashlib.sha256(downloaded.read_bytes()).hexdigest()
        require(actual == expected, "downloaded SHA-256 differs")
        print("[PASS] source SIGKILL failover completed and SHA-256 matched")
        print(f"source_sha256={expected}")
        surviving_ids = [peer for i, peer in enumerate(peer_ids) if i != 1]
        heal_deadline = time.monotonic() + 15
        while time.monotonic() < heal_deadline:
            healed = all(sum((ROOT / f".p2p_chunks_{peer}" / f"{full_hash}_chunk_{index}.bin").is_file()
                             for peer in surviving_ids) >= 2 for index in range(33))
            if healed:
                break
            time.sleep(0.25)
        require(healed, "replica count did not recover to R >= 2 after source loss")
        print("[PASS] surviving nodes restored R >= 2 for all 33 chunks")
        print("--- node logs (verification lines) ---")
        for index, node in enumerate(nodes):
            for line in node.snapshot():
                if any(tag in line for tag in ("peer=", "encrypted-group-check", "SELFTEST", "shared shared.bin", "download started", "download complete", "failover")):
                    print(f"node{index}: {line}")
    except Exception:
        for index, node in enumerate(nodes):
            print(f"--- node{index} debug log ---")
            for line in node.snapshot():
                print(line)
        raise
    finally:
        for node in nodes:
            node.stop()
        shutil.rmtree(LIVE, ignore_errors=True)
        for peer in peer_ids:
            shutil.rmtree(ROOT / f".p2p_chunks_{peer}", ignore_errors=True)


if __name__ == "__main__":
    main()
