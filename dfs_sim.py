import argparse
import hashlib
import json
import os
import shutil
import socket
import socketserver
import sys
import threading
import time
import zlib

HOST = "127.0.0.1"
PORT = 9201
LIMIT = 1024 * 1024
DEFAULT_CHUNK_SIZE = 32
REPLICATION_FACTOR = 2
DATANODES = ("DataNode_1", "DataNode_2", "DataNode_3")
BASE_STORAGE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "datanodes")


def send_rpc(port: int, msg: dict, timeout: float = 5.0) -> dict:
    with socket.create_connection((HOST, port), timeout=timeout) as sock:
        sock.sendall((json.dumps(msg) + "\n").encode("utf-8"))
        line = sock.makefile("rb").readline(LIMIT)
        if not line:
            raise ConnectionError(f"Server on port {port} closed connection")
        return json.loads(line.decode("utf-8"))


class DFSServerState:
    """Combined NFS VFS/Metadata Manager + HDFS Master with 2x chunk replication on disk."""

    def __init__(self, storage_dir: str = BASE_STORAGE_DIR, chunk_size: int = DEFAULT_CHUNK_SIZE):
        self.storage_dir = storage_dir
        self.chunk_size = chunk_size
        self.lock = threading.Lock()
        self.alive_nodes: list[str] = list(DATANODES)
        self.path_to_fh: dict[str, str] = {}
        # Note: in-memory metadata tables for lab simulation; production HDFS persists FSImage + EditLog.
        self.files: dict[str, dict] = {}
        self.chunks: dict[int, dict] = {}
        self._next_inode = 1
        self._next_chunk_id = 101
        self._rr_cursor = 0

        if os.path.exists(self.storage_dir):
            shutil.rmtree(self.storage_dir)
        for dn in DATANODES:
            os.makedirs(os.path.join(self.storage_dir, dn), exist_ok=True)

    def _chunk_path(self, datanode: str, chunk_id: int) -> str:
        return os.path.join(self.storage_dir, datanode, f"chunk_{chunk_id}.bin")

    def _make_handle(self, path: str, inode: int, gen: int) -> str:
        digest = hashlib.sha256(f"vol1:{inode}:{gen}:{path}".encode("utf-8")).hexdigest()[:6].upper()
        return f"0x{digest}"

    def _pick_datanodes(self, count: int) -> list[str]:
        if len(self.alive_nodes) < count:
            raise RuntimeError(f"Not enough alive DataNodes (need {count}, have {len(self.alive_nodes)})")
        chosen = []
        for _ in range(count):
            chosen.append(self.alive_nodes[self._rr_cursor % len(self.alive_nodes)])
            self._rr_cursor += 1
        return chosen

    def _write_chunks(self, raw: bytes) -> list[int]:
        slices = [raw[i : i + self.chunk_size] for i in range(0, len(raw), self.chunk_size)] or [b""]
        chunk_ids = []
        for block in slices:
            cid = self._next_chunk_id
            self._next_chunk_id += 1
            crc = zlib.crc32(block) & 0xFFFFFFFF
            targets = self._pick_datanodes(REPLICATION_FACTOR)
            for dn in targets:
                with open(self._chunk_path(dn, cid), "wb") as fh:
                    fh.write(block)
            self.chunks[cid] = {"replicas": targets, "crc32": crc, "size": len(block)}
            chunk_ids.append(cid)
        return chunk_ids

    def _read_chunks(self, chunk_ids: list[int]) -> bytes:
        out = bytearray()
        for cid in chunk_ids:
            meta = self.chunks.get(cid)
            if not meta:
                raise FileNotFoundError(f"Chunk {cid} metadata missing")
            block = None
            for dn in list(meta["replicas"]):
                if dn not in self.alive_nodes:
                    continue
                cpath = self._chunk_path(dn, cid)
                if not os.path.exists(cpath):
                    continue
                with open(cpath, "rb") as fh:
                    candidate = fh.read()
                if (zlib.crc32(candidate) & 0xFFFFFFFF) == meta["crc32"]:
                    block = candidate
                    break
                print(f"[HDFS_MASTER] CRC-32 mismatch on {dn} Chunk {cid}; trying next replica.", flush=True)
            if block is None:
                raise IOError(f"Chunk {cid} unreadable from all replicas")
            out.extend(block)
        return bytes(out)

    def _delete_chunks(self, chunk_ids: list[int]):
        for cid in chunk_ids:
            meta = self.chunks.pop(cid, None)
            if not meta:
                continue
            for dn in meta["replicas"]:
                cpath = self._chunk_path(dn, cid)
                if os.path.exists(cpath):
                    os.remove(cpath)

    def lookup(self, path: str, create: bool = True) -> dict:
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError("Path must be an absolute string starting with '/'")
        with self.lock:
            fh = self.path_to_fh.get(path)
            if fh is None:
                if not create:
                    raise FileNotFoundError(f"No such file: {path}")
                inode = self._next_inode
                self._next_inode += 1
                gen = 1
                fh = self._make_handle(path, inode, gen)
                cids = self._write_chunks(b"")
                mtime = int(time.time() * 1000)
                self.path_to_fh[path] = fh
                self.files[fh] = {
                    "path": path,
                    "inode": inode,
                    "generation": gen,
                    "mtime": mtime,
                    "size": 0,
                    "chunks": cids,
                }
            meta = self.files[fh]
            return {"fh": fh, "mtime": meta["mtime"], "size": meta["size"], "chunks": list(meta["chunks"])}

    def getattr(self, fh: str) -> dict:
        with self.lock:
            meta = self.files.get(fh)
            if not meta:
                raise FileNotFoundError(f"Unknown FileHandle {fh}")
            return {"fh": fh, "path": meta["path"], "mtime": meta["mtime"], "size": meta["size"], "chunks": list(meta["chunks"])}

    def read(self, fh: str) -> dict:
        with self.lock:
            meta = self.files.get(fh)
            if not meta:
                raise FileNotFoundError(f"Unknown FileHandle {fh}")
            data = self._read_chunks(meta["chunks"]).decode("utf-8")
            return {"fh": fh, "mtime": meta["mtime"], "size": meta["size"], "data": data}

    def write(self, fh: str, data: str, client_id: str) -> dict:
        if not isinstance(data, str):
            raise ValueError("Data must be a string")
        raw = data.encode("utf-8")
        with self.lock:
            meta = self.files.get(fh)
            if not meta:
                raise FileNotFoundError(f"Unknown FileHandle {fh}")
            old_chunks = meta["chunks"]
            new_chunks = self._write_chunks(raw)
            self._delete_chunks(old_chunks)
            now_ms = int(time.time() * 1000)
            # Guarantee strictly monotonic mtime even for rapid back-to-back writes
            meta["mtime"] = max(now_ms, meta["mtime"] + 1)
            meta["size"] = len(raw)
            meta["chunks"] = new_chunks
            print(
                f"[{client_id}] WRITE FileHandle {fh} -> Modified server file "
                f"(mtime={meta['mtime']}, chunks={new_chunks}).",
                flush=True,
            )
            return {"fh": fh, "mtime": meta["mtime"], "size": meta["size"], "chunks": list(new_chunks)}

    def fail_datanode(self, datanode: str) -> dict:
        with self.lock:
            if datanode not in DATANODES:
                raise ValueError(f"Unknown DataNode '{datanode}'")
            if datanode not in self.alive_nodes:
                return {"datanode": datanode, "re_replicated": [], "note": "Already failed"}
            self.alive_nodes.remove(datanode)
            dn_dir = os.path.join(self.storage_dir, datanode)
            if os.path.exists(dn_dir):
                shutil.rmtree(dn_dir)

            re_replicated = []
            for cid, meta in self.chunks.items():
                if datanode not in meta["replicas"]:
                    continue
                meta["replicas"].remove(datanode)
                survivors = [dn for dn in meta["replicas"] if dn in self.alive_nodes]
                candidates = [dn for dn in self.alive_nodes if dn not in meta["replicas"]]
                if not survivors or not candidates:
                    raise RuntimeError(f"Cannot re-replicate Chunk {cid}: insufficient healthy DataNodes")
                src, dst = survivors[0], candidates[0]
                with open(self._chunk_path(src, cid), "rb") as fh:
                    block = fh.read()
                if (zlib.crc32(block) & 0xFFFFFFFF) != meta["crc32"]:
                    raise IOError(f"Source replica {src} for Chunk {cid} failed CRC-32")
                with open(self._chunk_path(dst, cid), "wb") as fh:
                    fh.write(block)
                meta["replicas"].append(dst)
                re_replicated.append({"chunk_id": cid, "from": src, "to": dst})
                print(
                    f"[HDFS_MASTER] {datanode} failed! Re-replicating Chunk {cid} to {dst} (2x restored).",
                    flush=True,
                )
            return {"datanode": datanode, "alive_nodes": list(self.alive_nodes), "re_replicated": re_replicated}

    def status(self) -> dict:
        with self.lock:
            return {
                "alive_nodes": list(self.alive_nodes),
                "files": {fh: dict(m) for fh, m in self.files.items()},
                "chunks": {str(cid): dict(m) for cid, m in self.chunks.items()},
            }


class ThreadingTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


def run_server(port: int, chunk_size: int = DEFAULT_CHUNK_SIZE):
    state = DFSServerState(chunk_size=chunk_size)

    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                line = self.rfile.readline(LIMIT)
            except OSError:
                return
            if not line:
                return
            try:
                req = json.loads(line.decode("utf-8"))
                if not isinstance(req, dict):
                    raise ValueError("Request must be a JSON object")
                op = req.get("op")
                if op == "LOOKUP":
                    res = state.lookup(req.get("path"), create=bool(req.get("create", True)))
                elif op == "GETATTR":
                    res = state.getattr(req.get("fh"))
                elif op == "READ":
                    res = state.read(req.get("fh"))
                elif op == "WRITE":
                    res = state.write(req.get("fh"), req.get("data"), req.get("client_id", "CLIENT"))
                elif op == "FAIL_DATANODE":
                    res = state.fail_datanode(req.get("datanode"))
                elif op == "STATUS":
                    res = state.status()
                else:
                    raise ValueError(f"Unknown RPC op '{op}'")
                resp = {"ok": True, "data": res}
            except Exception as exc:
                resp = {"ok": False, "error": str(exc)}
            self.wfile.write((json.dumps(resp) + "\n").encode("utf-8"))

    with ThreadingTCPServer((HOST, port), Handler) as srv:
        print(
            f"[DFS_SERVER] VFS + HDFS Master listening on {HOST}:{port} "
            f"(DataNodes={list(DATANODES)}, chunk_size={chunk_size}B, 2x replication)",
            flush=True,
        )
        srv.serve_forever()


class DFSClient:
    """NFS-style Close-to-Open client with local data cache and mtime TTL validation."""

    def __init__(self, client_id: str, port: int = PORT, attr_ttl: float = 2.0):
        self.client_id = client_id
        self.port = port
        self.attr_ttl = attr_ttl
        self.path_to_fh: dict[str, str] = {}
        self.cache: dict[str, dict] = {}
        self.read_rpc_count = 0

    def _call(self, payload: dict) -> dict:
        resp = send_rpc(self.port, payload)
        if not resp.get("ok"):
            raise RuntimeError(resp.get("error", "RPC failed"))
        return resp["data"]

    def lookup(self, path: str, create: bool = True) -> str:
        res = self._call({"op": "LOOKUP", "path": path, "create": create})
        fh = res["fh"]
        self.path_to_fh[path] = fh
        print(f"[{self.client_id}] LOOKUP path='{path}' -> Obtained FileHandle {fh}.", flush=True)
        return fh

    def open(self, path: str) -> str:
        fh = self.path_to_fh.get(path) or self.lookup(path)
        attrs = self._call({"op": "GETATTR", "fh": fh})
        entry = self.cache.get(fh)
        if entry is None or entry["mtime"] != attrs["mtime"]:
            fetched = self._call({"op": "READ", "fh": fh})
            self.read_rpc_count += 1
            self.cache[fh] = {
                "data": fetched["data"],
                "mtime": fetched["mtime"],
                "cached_at": time.monotonic(),
                "dirty": False,
            }
            print(
                f"[{self.client_id}] OPEN -> Fetched Attributes (mtime={fetched['mtime']}). Cached locally.",
                flush=True,
            )
        else:
            entry["cached_at"] = time.monotonic()
            print(
                f"[{self.client_id}] OPEN -> Cache valid (mtime={entry['mtime']}). Reused local cache.",
                flush=True,
            )
        return fh

    def read(self, path: str) -> str:
        fh = self.path_to_fh.get(path)
        if not fh or fh not in self.cache:
            fh = self.open(path)
            return self.cache[fh]["data"]

        entry = self.cache[fh]
        if entry["dirty"] or (time.monotonic() - entry["cached_at"]) < self.attr_ttl:
            print(f"[{self.client_id}] READ -> Served from local cache (TTL valid, mtime={entry['mtime']}).", flush=True)
            return entry["data"]

        # TTL expired -> re-validate mtime via GETATTR
        attrs = self._call({"op": "GETATTR", "fh": fh})
        if attrs["mtime"] != entry["mtime"]:
            print(
                f"[{self.client_id}] READ -> TTL expired. Re-validated mtime "
                f"({attrs['mtime']} != {entry['mtime']}). Local cache invalidated!",
                flush=True,
            )
            fetched = self._call({"op": "READ", "fh": fh})
            self.read_rpc_count += 1
            self.cache[fh] = {
                "data": fetched["data"],
                "mtime": fetched["mtime"],
                "cached_at": time.monotonic(),
                "dirty": False,
            }
        else:
            entry["cached_at"] = time.monotonic()
            print(
                f"[{self.client_id}] READ -> TTL expired. Re-validated mtime ({attrs['mtime']} unchanged). Cache kept.",
                flush=True,
            )
        return self.cache[fh]["data"]

    def write(self, path: str, data: str):
        """Buffer write locally (Close-to-Open: flushed to server on close())."""
        fh = self.path_to_fh.get(path) or self.open(path)
        entry = self.cache.get(fh, {"mtime": 0, "cached_at": time.monotonic()})
        self.cache[fh] = {
            "data": data,
            "mtime": entry["mtime"],
            "cached_at": time.monotonic(),
            "dirty": True,
        }
        print(f"[{self.client_id}] WRITE (buffered locally) path='{path}' ({len(data)} bytes). Pending close().", flush=True)

    def close(self, path: str) -> dict | None:
        """Close-to-Open flush: push dirty buffer to server if modified."""
        fh = self.path_to_fh.get(path)
        if not fh or fh not in self.cache:
            return None
        entry = self.cache[fh]
        if not entry["dirty"]:
            print(f"[{self.client_id}] CLOSE path='{path}' -> Clean buffer, nothing to flush.", flush=True)
            return None
        res = self._call({"op": "WRITE", "fh": fh, "data": entry["data"], "client_id": self.client_id})
        entry["mtime"] = res["mtime"]
        entry["cached_at"] = time.monotonic()
        entry["dirty"] = False
        print(
            f"[{self.client_id}] CLOSE -> Flushed dirty buffer to server (fh={fh}, mtime={res['mtime']}).",
            flush=True,
        )
        return res

    def fail_datanode(self, datanode: str) -> dict:
        return self._call({"op": "FAIL_DATANODE", "datanode": datanode})

    def status(self) -> dict:
        return self._call({"op": "STATUS"})


def run_interactive_client(client_id: str, port: int, attr_ttl: float):
    client = DFSClient(client_id, port=port, attr_ttl=attr_ttl)
    print(f"[{client_id}] Connected to DFS server {HOST}:{port} (attr_ttl={attr_ttl}s).", flush=True)
    print("Commands: open <path> | read <path> | write <path> <text> | close <path> | fail <DataNode_X> | status | quit", flush=True)
    for line in sys.stdin:
        cmd = line.strip()
        if not cmd:
            continue
        if cmd == "quit":
            break
        try:
            parts = cmd.split(" ", 2)
            op = parts[0]
            if op == "open" and len(parts) >= 2:
                client.open(parts[1])
            elif op == "read" and len(parts) >= 2:
                print(f"[{client_id}] DATA: {client.read(parts[1])}", flush=True)
            elif op == "write" and len(parts) == 3:
                client.write(parts[1], parts[2])
            elif op == "close" and len(parts) >= 2:
                client.close(parts[1])
            elif op == "fail" and len(parts) >= 2:
                print(json.dumps(client.fail_datanode(parts[1])), flush=True)
            elif op == "status":
                print(json.dumps(client.status(), indent=2), flush=True)
            else:
                print("Usage: open <path> | read <path> | write <path> <text> | close <path> | fail <DataNode_X> | status | quit", flush=True)
        except Exception as exc:
            print(f"[{client_id}] ERROR: {exc}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Lect 12: Distributed File System (NFS/HDFS) Simulator")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_srv = sub.add_parser("server")
    p_srv.add_argument("--port", type=int, default=PORT)
    p_srv.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE)

    p_cli = sub.add_parser("client")
    p_cli.add_argument("client_id")
    p_cli.add_argument("--port", type=int, default=PORT)
    p_cli.add_argument("--ttl", type=float, default=2.0)

    args = parser.parse_args()
    if args.cmd == "server":
        run_server(args.port, args.chunk_size)
    elif args.cmd == "client":
        run_interactive_client(args.client_id, args.port, args.ttl)


if __name__ == "__main__":
    main()
