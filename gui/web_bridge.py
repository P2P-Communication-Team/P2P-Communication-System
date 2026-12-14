#!/usr/bin/env python3
import argparse
import base64
import json
import os
import queue
import re
import socket
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


class NodeBridge:
    def __init__(self, binary_path, udp_port, bootstrap, chat_key):
        self.binary_path = binary_path
        self.udp_port = udp_port
        self.bootstrap = bootstrap
        self.chat_key = chat_key

        self.proc = None
        self.lock = threading.Lock()
        self.subscribers = []

        self.node_info = {"peer_id": 0, "hex_id": "0000", "port": udp_port, "running": False}
        self.peers = {}          # remote peer_id (int) -> dict
        self.files = []          # parsed file objects
        self.chat_stats = {"sent": 0, "received": 0, "failures": 0}
        self.messages = []
        self.logs = []

        self._poll_peer_buffer = []
        self._poll_file_buffer = []
        self._last_poll_ts = 0.0

    def start(self):
        cmd = [self.binary_path, "--port", str(self.udp_port)]
        if self.bootstrap:
            cmd += ["--bootstrap", self.bootstrap]
        if self.chat_key:
            cmd += ["--key", self.chat_key]

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        self.node_info["running"] = True
        threading.Thread(target=self._read_stdout, daemon=True).start()
        threading.Thread(target=self._poll_loop, daemon=True).start()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.send_cmd("/quit")
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
        self.node_info["running"] = False

    def send_cmd(self, cmd_line):
        if not self.proc or self.proc.poll() is not None:
            return False
        with self.lock:
            try:
                self.proc.stdin.write(cmd_line.strip() + "\n")
                self.proc.stdin.flush()
                return True
            except Exception:
                return False

    def _broadcast(self, event_type, payload):
        dead = []
        msg = f"event: {event_type}\ndata: {json.dumps(payload)}\n\n"
        for q in list(self.subscribers):
            try:
                q.put_nowait(msg)
            except Exception:
                dead.append(q)
        for q in dead:
            if q in self.subscribers:
                self.subscribers.remove(q)

    def _format_ip(self, raw_ip):
        if "." in raw_ip:
            return raw_ip
        try:
            return socket.inet_ntoa(struct.pack("!I", int(raw_ip)))
        except Exception:
            return raw_ip

    def _add_message(self, kind, sender, text, target="all"):
        ts = time.strftime("%H:%M")
        item = {
            "id": f"{time.time():.6f}",
            "ts": ts,
            "kind": kind,        # "group", "private", "system"
            "sender": sender,
            "target": target,    # "all" or peer hex_id (lowercase without 0x)
            "text": text,
        }
        self.messages.append(item)
        if len(self.messages) > 250:
            self.messages.pop(0)
        self._broadcast("message", item)

    def _reconcile_peers(self, fresh_peers_dict):
        old_ids = set(self.peers.keys())
        new_ids = set(fresh_peers_dict.keys())

        joined = new_ids - old_ids
        left = old_ids - new_ids

        self.peers = fresh_peers_dict

        for pid in sorted(joined):
            p = fresh_peers_dict[pid]
            self._add_message(
                "system",
                "mesh",
                f"Peer 0x{p['hex_id']} joined the network ({p['ip']}:{p['port']})",
                "all",
            )
        for pid in sorted(left):
            self._add_message(
                "system",
                "mesh",
                f"Peer 0x{pid:04x} left the network",
                "all",
            )
        if joined or left:
            self._broadcast("state", self.snapshot())

    def _read_stdout(self):
        for raw_line in self.proc.stdout:
            line = raw_line.rstrip("\r\n")
            if not line:
                continue

            # 1. Startup banner: "P2P node starting peer=48579 port=9001"
            m_start = re.search(r"P2P node starting peer=(\d+)\s+port=(\d+)", line)
            if m_start:
                pid = int(m_start.group(1))
                self.node_info["peer_id"] = pid
                self.node_info["hex_id"] = f"{pid:04x}"
                self.node_info["port"] = int(m_start.group(2))
                self._add_message("system", "node", f"Connected as Peer 0x{pid:04x} on UDP port {self.node_info['port']}")
                self._broadcast("state", self.snapshot())
                continue

            # 2. Output from /peers: "peer=<id> <ip>:<port>" (filter out self)
            m_peer = re.match(r"^peer=(\d+)\s+([^:]+):(\d+)$", line.strip())
            if m_peer:
                pid = int(m_peer.group(1))
                if pid != self.node_info["peer_id"]:
                    self._poll_peer_buffer.append((pid, {
                        "peer_id": pid,
                        "hex_id": f"{pid:04x}",
                        "ip": self._format_ip(m_peer.group(2)),
                        "port": int(m_peer.group(3)),
                    }))
                continue

            # 3. Output from /stats: "sent=X received=Y delivery_failures=Z"
            m_stats = re.match(r"^sent=(\d+)\s+received=(\d+)\s+delivery_failures=(\d+)$", line.strip())
            if m_stats:
                self.chat_stats = {
                    "sent": int(m_stats.group(1)),
                    "received": int(m_stats.group(2)),
                    "failures": int(m_stats.group(3)),
                }
                self._broadcast("state", self.snapshot())
                continue

            # 4. Output from /files: "<hex_id>  <filename>  <size> bytes  chunks=<N> holders=<M>"
            m_file = re.match(r"^([0-9a-fA-F]+)\s{2,}(.+?)\s{2,}(\d+)\s+bytes\s+chunks=(\d+)\s+holders=(\d+)$", line.strip())
            if m_file:
                self._poll_file_buffer.append({
                    "file_id": m_file.group(1).lower(),
                    "filename": m_file.group(2).strip(),
                    "size": int(m_file.group(3)),
                    "chunks": int(m_file.group(4)),
                    "holders": int(m_file.group(5)),
                })
                continue

            # 5. Output from /share: "shared <filename> id=<hex_id> chunks=<N>"
            m_shared = re.match(r"^shared\s+(.+?)\s+id=([0-9a-fA-F]+)\s+chunks=(\d+)$", line.strip())
            if m_shared:
                self._add_message(
                    "system",
                    "storage",
                    f"Published '{m_shared.group(1)}' ({m_shared.group(3)} chunks) to swarm",
                    "all",
                )
                self.send_cmd("/files")
                continue

            # 6. Private incoming chat: "[18:08:29] (private from 0x1dcc) hello"
            m_priv = re.match(r"^(?:\[\d{2}:\d{2}:\d{2}\]\s*)?\(private from 0x([0-9a-fA-F]+)\)\s*(.*)$", line)
            if m_priv:
                sender_hex = m_priv.group(1).lower()
                body = m_priv.group(2)
                self._add_message("private", f"0x{sender_hex}", body, sender_hex)
                continue

            # 7. Group incoming chat: "[18:08:29] <0x1dcc> hello"
            m_grp = re.match(r"^(?:\[\d{2}:\d{2}:\d{2}\]\s*)?<0x([0-9a-fA-F]+)>\s*(.*)$", line)
            if m_grp:
                sender_hex = m_grp.group(1).lower()
                body = m_grp.group(2)
                if sender_hex != self.node_info["hex_id"].lower():
                    self._add_message("group", f"0x{sender_hex}", body, "all")
                continue

            # 8. Log all other status lines (download complete, etc.)
            if line.strip() != "no known shared files":
                ts = time.strftime("%H:%M:%S")
                self.logs.append({"ts": ts, "line": line})
                if len(self.logs) > 150:
                    self.logs.pop(0)
                self._broadcast("log", {"ts": ts, "line": line})
                if any(w in line.lower() for w in ["download", "complete", "saved", "verified", "failed"]):
                    self._add_message("system", "storage", line, "all")

        self.node_info["running"] = False
        self._broadcast("state", self.snapshot())

    def _poll_loop(self):
        time.sleep(0.5)
        while self.proc and self.proc.poll() is None:
            if self._last_poll_ts > 0:
                fresh_peers = {pid: info for pid, info in self._poll_peer_buffer}
                self._reconcile_peers(fresh_peers)
                if self._poll_file_buffer != self.files:
                    self.files = list(self._poll_file_buffer)
                    self._broadcast("state", self.snapshot())

            self._poll_peer_buffer = []
            self._poll_file_buffer = []
            self._last_poll_ts = time.time()

            self.send_cmd("/peers")
            time.sleep(0.2)
            self.send_cmd("/files")
            time.sleep(0.2)
            self.send_cmd("/stats")
            time.sleep(1.2)

    def snapshot(self):
        return {
            "node": self.node_info,
            "peers": list(self.peers.values()),
            "files": self.files,
            "chat_stats": self.chat_stats,
            "messages": self.messages[-150:],
            "logs": self.logs[-80:],
        }


def make_handler(bridge, html_path):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _json(self, code, obj):
            data = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/":
                with open(html_path, "rb") as f:
                    content = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)
            elif parsed.path == "/api/state":
                self._json(200, bridge.snapshot())
            elif parsed.path == "/api/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                q = queue.Queue(maxsize=150)
                bridge.subscribers.append(q)
                try:
                    init_msg = f"event: state\ndata: {json.dumps(bridge.snapshot())}\n\n"
                    self.wfile.write(init_msg.encode("utf-8"))
                    self.wfile.flush()
                    while True:
                        msg = q.get(timeout=15)
                        self.wfile.write(msg.encode("utf-8"))
                        self.wfile.flush()
                except Exception:
                    pass
                finally:
                    if q in bridge.subscribers:
                        bridge.subscribers.remove(q)
            else:
                self._json(404, {"error": "not found"})

        def do_POST(self):
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length", 0))
            chunks = bytearray()
            while len(chunks) < length:
                part = self.rfile.read(length - len(chunks))
                if not part: break
                chunks.extend(part)
            body = json.loads(chunks or b"{}")

            if parsed.path == "/api/chat":
                target = body.get("target", "all").strip().lower()
                text = body.get("text", "").strip()
                if text:
                    if target == "all":
                        bridge.send_cmd(f"/chat {text}")
                        bridge._add_message("group", "You", text, "all")
                    else:
                        bridge.send_cmd(f"/msg {target} {text}")
                        bridge._add_message("private", "You", text, target)
                self._json(200, {"ok": True})

            elif parsed.path == "/api/download":
                file_id = body.get("file_id", "").strip()
                raw_name = os.path.basename(body.get("filename", f"{file_id}.bin"))
                safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", raw_name)
                if file_id:
                    os.makedirs("downloads", exist_ok=True)
                    rel_path = f"downloads/{safe_name}"
                    bridge.send_cmd(f"/download {file_id} {rel_path}")
                    bridge._add_message("system", "storage", f"Downloading '{safe_name}' into downloads/...", "all")
                self._json(200, {"ok": True})

            elif parsed.path == "/api/cmd":
                cmd = body.get("cmd", "").strip()
                if cmd:
                    bridge.send_cmd(cmd)
                self._json(200, {"ok": True})

            elif parsed.path == "/api/upload":
                os.makedirs("shared_uploads", exist_ok=True)
                raw_name = os.path.basename(body.get("filename", "shared.bin"))
                # Replace spaces with underscores so CLI /share parses path cleanly
                safe_name = re.sub(r"[^A-Za-z0-9._-]", "_", raw_name)
                raw = base64.b64decode(body.get("data_b64", ""))
                dest = os.path.abspath(os.path.join("shared_uploads", safe_name))
                with open(dest, "wb") as f:
                    f.write(raw)
                bridge.send_cmd(f"/share {dest}")
                self._json(200, {"ok": True, "filename": safe_name})

            else:
                self._json(404, {"error": "not found"})

    return Handler


def main():
    parser = argparse.ArgumentParser(description="Modern Web GUI for C++17 P2P Node")
    parser.add_argument("--bin", default="./build/p2p_node", help="Path to compiled p2p_node binary")
    parser.add_argument("--udp-port", type=int, default=9000, help="UDP port for p2p_node")
    parser.add_argument("--web-port", type=int, default=8080, help="HTTP port for Web GUI")
    parser.add_argument("--bootstrap", default="", help="Bootstrap peer ip:port")
    parser.add_argument("--key", default="", help="Chat encryption passphrase")
    args = parser.parse_args()

    if not os.path.exists(args.bin):
        print(f"Error: binary not found at {args.bin}. Run 'make' first.")
        sys.exit(1)

    html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
    bridge = NodeBridge(args.bin, args.udp_port, args.bootstrap, args.key)
    bridge.start()

    server = ThreadingHTTPServer(("0.0.0.0", args.web_port), make_handler(bridge, html_path))
    print(f"P2P Mesh GUI ready at: http://localhost:{args.web_port}  (UDP :{args.udp_port})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        bridge.stop()
        server.shutdown()


if __name__ == "__main__":
    main()
