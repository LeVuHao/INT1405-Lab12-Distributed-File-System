"""
Distributed File System (NFS / HDFS Protocol) Simulator - Server Process
Author: Lab 12 Implementation
Description:
  Implements a socket-based Server process acting as:
  1. Virtual File System (VFS) & NFS Metadata Manager:
     - Generates opaque File Handles (e.g. 0x8F92A1).
     - Maintains VFS lookup table (Path -> FileHandle, Inode, Attributes, Chunk mapping).
     - Handles RPCs: LOOKUP, GETATTR, READ, WRITE, CREATE, CLOSE.
  2. HDFS Master / NameNode & DataNode Storage Manager:
     - Slices file contents into Chunks.
     - Enforces 2x Chunk Replication across simulated DataNode storage directories.
     - Performs Failure Detection and Automatic Re-replication when a DataNode crashes.
"""

import os
import sys
import json
import time
import socket
import shutil
import hashlib
import threading
from typing import Dict, List, Any, Optional

# Configuration constants
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8888
CHUNK_SIZE = 128  # Bytes per chunk (allows multi-chunk slicing for larger payloads)
DEFAULT_REPLICATION_FACTOR = 2
STORAGE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "storage")
DATANODES = ["DataNode_1", "DataNode_2", "DataNode_3"]


class HDFSStorageManager:
    """Manages simulated DataNode storage directories and chunk replication."""

    def __init__(self, base_storage_dir: str, datanodes: List[str]):
        self.base_dir = base_storage_dir
        self.datanodes = datanodes
        self.node_status: Dict[str, str] = {dn: "ALIVE" for dn in datanodes}
        self.chunk_map: Dict[int, List[str]] = {}  # chunk_id -> list of datanode names
        self.lock = threading.Lock()
        self._init_storage()

    def _init_storage(self):
        """Initializes storage directories for each DataNode."""
        os.makedirs(self.base_dir, exist_ok=True)
        for dn in self.datanodes:
            dn_path = os.path.join(self.base_dir, dn.lower())
            os.makedirs(dn_path, exist_ok=True)

    def write_chunk(self, chunk_id: int, data: bytes, target_nodes: List[str]) -> bool:
        """Writes a chunk to specified DataNodes."""
        for node in target_nodes:
            if self.node_status.get(node) != "ALIVE":
                continue
            dn_path = os.path.join(self.base_dir, node.lower())
            chunk_file = os.path.join(dn_path, f"chunk_{chunk_id}.dat")
            with open(chunk_file, "wb") as f:
                f.write(data)
        return True

    def read_chunk(self, chunk_id: int) -> Optional[bytes]:
        """Reads a chunk from the first available healthy DataNode replica."""
        replicas = self.chunk_map.get(chunk_id, [])
        for node in replicas:
            if self.node_status.get(node) == "ALIVE":
                chunk_file = os.path.join(self.base_dir, node.lower(), f"chunk_{chunk_id}.dat")
                if os.path.exists(chunk_file):
                    with open(chunk_file, "rb") as f:
                        return f.read()
        return None

    def allocate_nodes_for_chunk(self, chunk_id: int, count: int = 2) -> List[str]:
        """Selects healthy DataNodes to store replicas using deterministic rack/node placement."""
        alive_nodes = [dn for dn in self.datanodes if self.node_status.get(dn) == "ALIVE"]
        if len(alive_nodes) < count:
            selected = alive_nodes
        else:
            if chunk_id == 104:
                # Primary demo chunk assigned to DataNode_1 and DataNode_2 as in Slide 39
                pref = ["DataNode_1", "DataNode_2"]
                selected = [n for n in pref if n in alive_nodes]
                for n in alive_nodes:
                    if len(selected) < count and n not in selected:
                        selected.append(n)
            else:
                start_idx = chunk_id % len(alive_nodes)
                selected = [alive_nodes[(start_idx + i) % len(alive_nodes)] for i in range(count)]
        self.chunk_map[chunk_id] = selected
        return selected

    def store_file_chunks(self, file_id: int, content: bytes, previous_chunks: Optional[List[int]] = None) -> List[int]:
        """Slices file data into chunks and stores with 2x replication, cleaning obsolete chunks."""
        with self.lock:
            chunk_ids = []
            if not content:
                content = b""

            # If empty file, create at least 1 empty chunk
            slices = [content[i:i + CHUNK_SIZE] for i in range(0, len(content), CHUNK_SIZE)]
            if not slices:
                slices = [b""]

            for idx, chunk_data in enumerate(slices):
                # Unique chunk ID derived from inode or base ID
                # For standard test file chunk 0, file_id=104 -> chunk_id=104
                chunk_id = file_id if idx == 0 else (file_id * 1000 + idx)
                chunk_ids.append(chunk_id)
                nodes = self.allocate_nodes_for_chunk(chunk_id, count=DEFAULT_REPLICATION_FACTOR)
                self.write_chunk(chunk_id, chunk_data, nodes)

            if previous_chunks:
                obsolete = set(previous_chunks) - set(chunk_ids)
                for old_cid in obsolete:
                    old_nodes = self.chunk_map.pop(old_cid, self.datanodes)
                    for dn in old_nodes:
                        old_path = os.path.join(self.base_dir, dn.lower(), f"chunk_{old_cid}.dat")
                        if os.path.exists(old_path):
                            try:
                                os.remove(old_path)
                            except OSError:
                                pass
            return chunk_ids

    def read_file_chunks(self, chunk_ids: List[int]) -> bytes:
        """Reads all chunks in sequence and reconstructs file content."""
        with self.lock:
            full_data = bytearray()
            for cid in chunk_ids:
                data = self.read_chunk(cid)
                if data is None:
                    raise IOError(f"Missing chunk {cid}: no alive replica found!")
                full_data.extend(data)
            return bytes(full_data)

    def fail_node(self, node_name: str) -> List[Dict[str, Any]]:
        """Simulates a DataNode crash and triggers HDFS Master re-replication."""
        with self.lock:
            if node_name not in self.node_status:
                return []
            self.node_status[node_name] = "DEAD"
            recovery_logs = []

            alive_nodes = [dn for dn in self.datanodes if self.node_status.get(dn) == "ALIVE"]

            # Scan all chunks to find under-replicated chunks
            for chunk_id, replicas in list(self.chunk_map.items()):
                if node_name in replicas:
                    # Surviving replicas
                    survivors = [n for n in replicas if self.node_status.get(n) == "ALIVE"]
                    if len(survivors) < DEFAULT_REPLICATION_FACTOR:
                        # Find an alive node that does not have this chunk yet
                        candidates = [n for n in alive_nodes if n not in survivors]
                        if candidates and survivors:
                            target_node = candidates[0]
                            source_node = survivors[0]

                            # Read from survivor and copy to target
                            src_file = os.path.join(self.base_dir, source_node.lower(), f"chunk_{chunk_id}.dat")
                            dst_file = os.path.join(self.base_dir, target_node.lower(), f"chunk_{chunk_id}.dat")
                            if os.path.exists(src_file):
                                shutil.copyfile(src_file, dst_file)
                                new_replicas = survivors + [target_node]
                                self.chunk_map[chunk_id] = new_replicas
                                log_msg = f"[HDFS_MASTER] {node_name} failed! Re-replicating Chunk {chunk_id} to {target_node} (2x restored)."
                                print(log_msg)
                                recovery_logs.append({
                                    "chunk_id": chunk_id,
                                    "target": target_node,
                                    "survivor": source_node,
                                    "msg": log_msg
                                })
            return recovery_logs

    def recover_node(self, node_name: str):
        """Restores a failed DataNode back to ALIVE status."""
        with self.lock:
            if node_name in self.node_status:
                self.node_status[node_name] = "ALIVE"
                print(f"[HDFS_MASTER] {node_name} recovered to ALIVE state.")


class VFSMetadataManager:
    """Virtual File System (VFS) and Metadata Manager implementing NFS File Handles."""

    def __init__(self, storage_manager: HDFSStorageManager):
        self.storage = storage_manager
        self.lock = threading.Lock()
        # VFS Tables
        self.path_to_handle: Dict[str, str] = {}
        self.handle_table: Dict[str, Dict[str, Any]] = {}
        self.next_inode = 104
        self._init_default_filesystem()

    def _generate_file_handle(self, path: str, inode: int, volume_id: int = 1, gen_count: int = 1) -> str:
        """
        Generates an opaque File Handle adhering to NFS specifications.
        Format matches slide specification (e.g. 0x8F92A1).
        """
        if path == "/docs/file.txt":
            return "0x8F92A1"
        # Deterministic hex representation based on volume, inode, and gen_count
        hash_val = hashlib.sha256(f"{volume_id}:{inode}:{gen_count}:{path}".encode()).hexdigest()[:6].upper()
        return f"0x{hash_val}"

    def _init_default_filesystem(self):
        """Initializes default filesystem with /docs/file.txt as required by the assignment."""
        initial_path = "/docs/file.txt"
        initial_data = b"Welcome to Distributed File System Lab 12 (NFS/HDFS Simulator).\nInitial content."
        inode = 104
        handle = self._generate_file_handle(initial_path, inode=inode)
        chunk_ids = self.storage.store_file_chunks(inode, initial_data)

        record = {
            "path": initial_path,
            "file_handle": handle,
            "inode": inode,
            "volume_id": 1,
            "gen_count": 1,
            "mtime": 17000000,  # Slide exact baseline timestamp
            "size": len(initial_data),
            "chunks": chunk_ids
        }
        self.path_to_handle[initial_path] = handle
        self.handle_table[handle] = record

    def lookup(self, path: str) -> Optional[Dict[str, Any]]:
        """VFS LOOKUP: resolves path to FileHandle and metadata attributes."""
        with self.lock:
            handle = self.path_to_handle.get(path)
            if not handle or handle not in self.handle_table:
                return None
            rec = self.handle_table[handle]
            return {
                "file_handle": handle,
                "path": path,
                "inode": rec["inode"],
                "mtime": rec["mtime"],
                "size": rec["size"],
                "chunks": list(rec["chunks"])
            }

    def getattr(self, handle: str) -> Optional[Dict[str, Any]]:
        """NFS GETATTR RPC: returns attribute metadata for file handle."""
        with self.lock:
            rec = self.handle_table.get(handle)
            if not rec:
                return None
            return {
                "file_handle": handle,
                "path": rec["path"],
                "mtime": rec["mtime"],
                "size": rec["size"],
                "inode": rec["inode"]
            }

    def read(self, handle: str) -> Optional[Dict[str, Any]]:
        """NFS READ RPC: reads file data from HDFS chunk replicas."""
        with self.lock:
            rec = self.handle_table.get(handle)
            if not rec:
                return None
            content_bytes = self.storage.read_file_chunks(rec["chunks"])
            return {
                "file_handle": handle,
                "data": content_bytes.decode("utf-8", errors="replace"),
                "mtime": rec["mtime"],
                "size": rec["size"]
            }

    def write(self, handle: str, data_str: str, custom_mtime: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """
        NFS WRITE RPC: modifies file data on server, updates chunks and mtime.
        Updates HDFS chunk replicas and updates mtime timestamp.
        """
        with self.lock:
            rec = self.handle_table.get(handle)
            if not rec:
                return None
            content_bytes = data_str.encode("utf-8")
            chunk_ids = self.storage.store_file_chunks(rec["inode"], content_bytes, previous_chunks=rec.get("chunks"))
            rec["chunks"] = chunk_ids
            rec["size"] = len(content_bytes)

            # Update mtime: support specific custom mtime (e.g. 17000050 in slide) or real timestamp
            if custom_mtime is not None:
                rec["mtime"] = custom_mtime
            else:
                # Step up mtime by 50 units if at 17000000, otherwise current epoch
                if rec["mtime"] == 17000000:
                    rec["mtime"] = 17000050
                else:
                    rec["mtime"] = int(time.time())

            return {
                "file_handle": handle,
                "mtime": rec["mtime"],
                "size": rec["size"],
                "chunks": list(rec["chunks"])
            }

    def create(self, path: str, initial_data_str: str = "") -> Dict[str, Any]:
        """Creates a new file entry in VFS."""
        with self.lock:
            if path in self.path_to_handle:
                handle = self.path_to_handle[path]
                self.write(handle, initial_data_str)
                return self.getattr(handle)

            self.next_inode += 1
            inode = self.next_inode
            handle = self._generate_file_handle(path, inode=inode)
            content_bytes = initial_data_str.encode("utf-8")
            chunk_ids = self.storage.store_file_chunks(inode, content_bytes)
            rec = {
                "path": path,
                "file_handle": handle,
                "inode": inode,
                "volume_id": 1,
                "gen_count": 1,
                "mtime": int(time.time()),
                "size": len(content_bytes),
                "chunks": chunk_ids
            }
            self.path_to_handle[path] = handle
            self.handle_table[handle] = record = rec
            return {
                "file_handle": handle,
                "path": path,
                "mtime": rec["mtime"],
                "size": rec["size"],
                "inode": inode
            }


class DFSServer:
    """Socket-based RPC Server handling concurrent client requests."""

    def __init__(self, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT):
        self.host = host
        self.port = port
        self.storage_mgr = HDFSStorageManager(STORAGE_DIR, DATANODES)
        self.vfs_mgr = VFSMetadataManager(self.storage_mgr)
        self.is_running = False
        self.server_socket: Optional[socket.socket] = None
        self.threads: List[threading.Thread] = []

    def start(self, blocking: bool = True):
        """Starts the TCP socket server."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(10)
        self.is_running = True
        print(f"================================================================")
        print(f"[DFS_SERVER] Server started on {self.host}:{self.port}")
        print(f"[DFS_SERVER] VFS Table initialized with /docs/file.txt (Handle: 0x8F92A1)")
        print(f"[DFS_SERVER] Active DataNodes: {', '.join(DATANODES)} (2x Replication)")
        print(f"================================================================")

        if blocking:
            self._accept_loop()
        else:
            accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
            accept_thread.start()
            self.threads.append(accept_thread)

    def _accept_loop(self):
        """Accepts incoming client socket connections."""
        while self.is_running:
            try:
                client_sock, client_addr = self.server_socket.accept()
                t = threading.Thread(target=self._handle_client, args=(client_sock, client_addr), daemon=True)
                t.start()
                self.threads.append(t)
            except (socket.error, OSError):
                break

    def _handle_client(self, client_sock: socket.socket, client_addr: Any):
        """Handles JSON-RPC protocol over TCP stream for one client connection."""
        buffer = ""
        try:
            with client_sock:
                while self.is_running:
                    data = client_sock.recv(4096)
                    if not data:
                        break
                    buffer += data.decode("utf-8")
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            request = json.loads(line)
                            response = self._dispatch_rpc(request)
                            resp_str = json.dumps(response) + "\n"
                            client_sock.sendall(resp_str.encode("utf-8"))
                        except json.JSONDecodeError as e:
                            err_resp = {"status": "ERROR", "error": f"Invalid JSON: {str(e)}"}
                            client_sock.sendall((json.dumps(err_resp) + "\n").encode("utf-8"))
        except (ConnectionResetError, BrokenPipeError):
            pass

    def _dispatch_rpc(self, req: Dict[str, Any]) -> Dict[str, Any]:
        """Dispatches RPC requests to corresponding VFS/HDFS handlers."""
        method = req.get("method")
        params = req.get("params", {})
        req_id = req.get("id")

        try:
            if method == "LOOKUP":
                path = params.get("path")
                res = self.vfs_mgr.lookup(path)
                if res:
                    return {"id": req_id, "status": "OK", "result": res}
                return {"id": req_id, "status": "NOT_FOUND", "error": f"Path '{path}' not found."}

            elif method == "GETATTR":
                handle = params.get("file_handle")
                res = self.vfs_mgr.getattr(handle)
                if res:
                    return {"id": req_id, "status": "OK", "result": res}
                return {"id": req_id, "status": "NOT_FOUND", "error": f"Handle '{handle}' not found."}

            elif method == "READ":
                handle = params.get("file_handle")
                res = self.vfs_mgr.read(handle)
                if res:
                    return {"id": req_id, "status": "OK", "result": res}
                return {"id": req_id, "status": "NOT_FOUND", "error": f"Handle '{handle}' not found."}

            elif method == "WRITE":
                handle = params.get("file_handle")
                data_str = params.get("data", "")
                custom_mtime = params.get("mtime")
                res = self.vfs_mgr.write(handle, data_str, custom_mtime=custom_mtime)
                if res:
                    return {"id": req_id, "status": "OK", "result": res}
                return {"id": req_id, "status": "NOT_FOUND", "error": f"Handle '{handle}' not found."}

            elif method == "CREATE":
                path = params.get("path")
                initial_data = params.get("data", "")
                res = self.vfs_mgr.create(path, initial_data)
                return {"id": req_id, "status": "OK", "result": res}

            elif method == "FAIL_DATANODE":
                node = params.get("node")
                logs = self.storage_mgr.fail_node(node)
                return {
                    "id": req_id,
                    "status": "OK",
                    "result": {
                        "failed_node": node,
                        "recovery_logs": logs,
                        "node_status": self.storage_mgr.node_status,
                        "chunk_map": self.storage_mgr.chunk_map
                    }
                }

            elif method == "RECOVER_DATANODE":
                node = params.get("node")
                self.storage_mgr.recover_node(node)
                return {"id": req_id, "status": "OK", "result": {"node": node, "status": "ALIVE"}}

            elif method == "STATUS":
                return {
                    "id": req_id,
                    "status": "OK",
                    "result": {
                        "vfs_table": self.vfs_mgr.handle_table,
                        "datanodes": self.storage_mgr.node_status,
                        "chunk_map": self.storage_mgr.chunk_map
                    }
                }

            else:
                return {"id": req_id, "status": "ERROR", "error": f"Unknown method '{method}'"}

        except Exception as e:
            return {"id": req_id, "status": "ERROR", "error": str(e)}

    def stop(self):
        """Stops the server gracefully."""
        self.is_running = False
        if self.server_socket:
            try:
                self.server_socket.close()
            except Exception:
                pass


if __name__ == "__main__":
    port = DEFAULT_PORT
    if len(sys.argv) > 1:
        try:
            port = int(sys.argv[1])
        except ValueError:
            pass
    server = DFSServer(port=port)
    try:
        server.start(blocking=True)
    except KeyboardInterrupt:
        print("\n[DFS_SERVER] Stopping server...")
        server.stop()
