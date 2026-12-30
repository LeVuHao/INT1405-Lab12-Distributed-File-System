"""
Distributed File System (NFS / HDFS Protocol) Simulator - Client Process
Author: Lab 12 Implementation
Description:
  Implements a socket-based NFS Client featuring:
  1. File Handle lookup and attribute tracking.
  2. Close-to-Open consistency caching model:
     - Attribute caching with configurable TTL (Time-To-Live).
     - Local cache validation against server mtime.
     - Automatic cache invalidation upon detected modifications.
     - Buffer flush on close.
  3. Formatted RPC interaction trace logging matching slide specifications:
     - [CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0x8F92A1.
     - [CLIENT_1] OPEN -> Fetched Attributes (mtime=17000000). Cached locally.
     - [CLIENT_2] WRITE FileHandle 0x8F92A1 -> Modified server file (mtime=17000050).
     - [CLIENT_1] READ -> TTL expired. Re-validated mtime (17000050 != 17000000). Local cache invalidated!
"""

import os
import sys
import json
import time
import socket
import argparse
from typing import Dict, Any, Optional

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8888
DEFAULT_TTL = 3.0  # Seconds before cached attributes expire


class DFSClient:
    """NFS Client with Close-to-Open Consistency Caching."""

    def __init__(self, client_id: str = "CLIENT_1", host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, ttl: float = DEFAULT_TTL):
        self.client_id = client_id.upper()
        self.host = host
        self.port = port
        self.ttl = ttl
        self.req_counter = 0

        # Local cache directory
        self.cache_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "client_cache", self.client_id.lower())
        os.makedirs(self.cache_dir, exist_ok=True)

        # In-memory cache: handle -> CacheEntry
        # {
        #   "path": str,
        #   "data": str,
        #   "mtime": int,
        #   "cached_at": float (timestamp),
        #   "dirty": bool,
        #   "dirty_data": str
        # }
        self.cache: Dict[str, Dict[str, Any]] = {}
        # Path <-> Handle mappings in client
        self.known_handles: Dict[str, str] = {}
        self.handle_to_path: Dict[str, str] = {}
        self.open_files: Dict[str, bool] = {}

    def _send_rpc(self, method: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Sends an RPC request to the DFS server over a short-lived or streaming TCP socket."""
        if params is None:
            params = {}
        self.req_counter += 1
        req = {
            "id": self.req_counter,
            "method": method,
            "params": params
        }
        req_json = json.dumps(req) + "\n"

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect((self.host, self.port))
            sock.sendall(req_json.encode("utf-8"))

            resp_buf = ""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                resp_buf += chunk.decode("utf-8")
                if "\n" in resp_buf:
                    break
            line = resp_buf.strip().split("\n")[0]
            return json.loads(line)
        except Exception as e:
            return {"status": "ERROR", "error": f"RPC connection failed: {str(e)}"}
        finally:
            sock.close()

    def lookup(self, path: str) -> Optional[str]:
        """
        Performs NFS LOOKUP RPC.
        Resolves path to FileHandle.
        """
        resp = self._send_rpc("LOOKUP", {"path": path})
        if resp.get("status") == "OK":
            res = resp["result"]
            handle = res["file_handle"]
            self.known_handles[path] = handle
            self.handle_to_path[handle] = path
            print(f"[{self.client_id}] LOOKUP path='{path}' -> Obtained FileHandle {handle}.")
            return handle
        else:
            print(f"[{self.client_id}] LOOKUP path='{path}' -> FAILED ({resp.get('error')})")
            return None

    def open(self, path_or_handle: str) -> Optional[str]:
        """
        NFS OPEN with Attribute Caching:
        - Resolves handle if path was provided.
        - Fetches initial attributes from server.
        - Caches attributes and data locally with TTL timestamp.
        """
        handle = path_or_handle
        path = path_or_handle
        if not path_or_handle.startswith("0x"):
            # It's a path
            handle = self.lookup(path_or_handle)
            if not handle:
                return None
        else:
            path = self.handle_to_path.get(handle, "unknown_path")

        # Fetch attributes from server (GETATTR RPC)
        attr_resp = self._send_rpc("GETATTR", {"file_handle": handle})
        if attr_resp.get("status") != "OK":
            print(f"[{self.client_id}] OPEN -> Failed to get attributes for {handle}")
            return None

        server_mtime = attr_resp["result"]["mtime"]

        # Read actual data from server to populate local cache
        read_resp = self._send_rpc("READ", {"file_handle": handle})
        if read_resp.get("status") != "OK":
            print(f"[{self.client_id}] OPEN -> Failed to read file data for {handle}")
            return None

        content = read_resp["result"]["data"]

        # Cache locally
        self.cache[handle] = {
            "path": path,
            "data": content,
            "mtime": server_mtime,
            "cached_at": time.time(),
            "dirty": False,
            "dirty_data": None
        }
        self.open_files[handle] = True

        # Write to physical disk cache
        cache_file = os.path.join(self.cache_dir, f"{handle}.cache")
        try:
            with open(cache_file, "w", encoding="utf-8") as f:
                f.write(content)
        except Exception:
            pass

        print(f"[{self.client_id}] OPEN -> Fetched Attributes (mtime={server_mtime}). Cached locally.")
        return handle

    def read(self, handle: str) -> Optional[str]:
        """
        NFS READ with TTL & Close-to-Open Validation:
        - If cached_at is within TTL: returns cached content directly.
        - If TTL expired: calls GETATTR RPC to validate server mtime.
          - If mtime unchanged: refreshes TTL and uses cached content.
          - If mtime changed: invalidates local cache, re-fetches fresh content.
        """
        if handle not in self.cache:
            # File not opened yet, attempt open
            self.open(handle)
            if handle not in self.cache:
                return None

        entry = self.cache[handle]
        age = time.time() - entry["cached_at"]

        if age > self.ttl:
            # TTL expired! Must re-validate attributes against server
            attr_resp = self._send_rpc("GETATTR", {"file_handle": handle})
            if attr_resp.get("status") == "OK":
                server_mtime = attr_resp["result"]["mtime"]
                cached_mtime = entry["mtime"]

                if server_mtime != cached_mtime:
                    # Stale cache detected!
                    print(f"[{self.client_id}] READ -> TTL expired. Re-validated mtime ({server_mtime} != {cached_mtime}). Local cache invalidated!")
                    # Invalidate and fetch fresh data
                    fresh_resp = self._send_rpc("READ", {"file_handle": handle})
                    if fresh_resp.get("status") == "OK":
                        new_content = fresh_resp["result"]["data"]
                        entry["data"] = new_content
                        entry["mtime"] = server_mtime
                        entry["cached_at"] = time.time()
                        # Update disk cache
                        cache_file = os.path.join(self.cache_dir, f"{handle}.cache")
                        with open(cache_file, "w", encoding="utf-8") as f:
                            f.write(new_content)
                else:
                    # Attributes still match server, cache valid
                    print(f"[{self.client_id}] READ -> TTL expired. Re-validated mtime ({server_mtime} == {cached_mtime}). Local cache valid!")
                    entry["cached_at"] = time.time()
            else:
                print(f"[{self.client_id}] READ -> Server attribute validation failed, using cached fallback.")
        else:
            # Within TTL: Cache hit
            print(f"[{self.client_id}] READ -> Cache Hit (age={age:.1f}s <= TTL={self.ttl}s).")

        return self.cache[handle]["data"]

    def _flush_write(self, handle: str, content: str, custom_mtime: Optional[int] = None) -> bool:
        """Flushes dirty content to the DFS server via WRITE RPC."""
        params = {"file_handle": handle, "data": content}
        if custom_mtime is not None:
            params["mtime"] = custom_mtime

        resp = self._send_rpc("WRITE", params)
        if resp.get("status") == "OK":
            server_mtime = resp["result"]["mtime"]
            self.cache[handle] = {
                "path": self.handle_to_path.get(handle, "unknown"),
                "data": content,
                "mtime": server_mtime,
                "cached_at": time.time(),
                "dirty": False,
                "dirty_data": None,
                "dirty_mtime": None,
            }
            cache_file = os.path.join(self.cache_dir, f"{handle}.cache")
            with open(cache_file, "w", encoding="utf-8") as f:
                f.write(content)

            print(f"[{self.client_id}] WRITE FileHandle {handle} -> Modified server file (mtime={server_mtime}).")
            return True
        else:
            print(f"[{self.client_id}] WRITE FileHandle {handle} -> FAILED ({resp.get('error')})")
            return False

    def write(self, handle: str, content: str, custom_mtime: Optional[int] = None, flush_immediately: bool = False) -> bool:
        """
        NFS WRITE operation (Close-to-Open semantics):
        By default, buffers modified content locally as dirty until close() flushes to the server.
        """
        if flush_immediately:
            return self._flush_write(handle, content, custom_mtime=custom_mtime)

        entry = self.cache.get(handle, {})
        self.cache[handle] = {
            "path": entry.get("path") or self.handle_to_path.get(handle, "unknown"),
            "data": content,
            "mtime": entry.get("mtime", 0),
            "cached_at": time.time(),
            "dirty": True,
            "dirty_data": content,
            "dirty_mtime": custom_mtime,
        }
        cache_file = os.path.join(self.cache_dir, f"{handle}.cache")
        with open(cache_file, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"[{self.client_id}] WRITE (buffered locally) FileHandle {handle} -> Marked dirty until CLOSE.")
        return True

    def close(self, handle: str):
        """
        NFS CLOSE operation:
        Enforces Close-to-Open semantics: flushes any dirty buffer to server upon close.
        """
        if handle in self.cache and self.cache[handle].get("dirty"):
            dirty_content = self.cache[handle]["dirty_data"]
            dirty_mtime = self.cache[handle].get("dirty_mtime")
            self._flush_write(handle, dirty_content, custom_mtime=dirty_mtime)

        self.open_files.pop(handle, None)
        print(f"[{self.client_id}] CLOSE -> FileHandle {handle} closed successfully.")

    def trigger_fail_datanode(self, node_name: str) -> Dict[str, Any]:
        """Admin command to trigger DataNode failure simulation on server."""
        return self._send_rpc("FAIL_DATANODE", {"node": node_name})


def interactive_cli(client: DFSClient):
    """Interactive command-line interface for testing client operations."""
    print("================================================================")
    print(f" DFS Client CLI: {client.client_id} (TTL={client.ttl}s)")
    print(" Commands:")
    print("   lookup <path>                  - Resolve file path to FileHandle")
    print("   open <path|handle>             - Open file and cache attributes")
    print("   read <handle>                  - Read content (TTL validation)")
    print("   write <handle> <text> [mtime]  - Write content to file")
    print("   close <handle>                 - Close file (flush buffers)")
    print("   failnode <DataNode_2>          - Simulate DataNode crash")
    print("   status                         - Show local cache status")
    print("   exit / quit                    - Exit CLI")
    print("================================================================")

    current_handle = None

    while True:
        try:
            line = input(f"[{client.client_id}]> ").strip()
            if not line:
                continue
            parts = line.split()
            cmd = parts[0].lower()

            if cmd in ["exit", "quit"]:
                print("Exiting...")
                break

            elif cmd == "lookup":
                if len(parts) < 2:
                    print("Usage: lookup <path>")
                    continue
                h = client.lookup(parts[1])
                if h:
                    current_handle = h

            elif cmd == "open":
                target = parts[1] if len(parts) > 1 else current_handle
                if not target:
                    print("Usage: open <path|handle>")
                    continue
                h = client.open(target)
                if h:
                    current_handle = h

            elif cmd == "read":
                target = parts[1] if len(parts) > 1 else current_handle
                if not target:
                    print("Usage: read <handle>")
                    continue
                content = client.read(target)
                if content is not None:
                    print(f"--- CONTENT BEGIN ---\n{content}\n--- CONTENT END ---")

            elif cmd == "write":
                if len(parts) < 3 and not (current_handle and len(parts) >= 2):
                    print("Usage: write <handle> <text> [mtime] OR write <text>")
                    continue
                if parts[1].startswith("0x"):
                    handle = parts[1]
                    text = " ".join(parts[2:])
                else:
                    handle = current_handle
                    text = " ".join(parts[1:])

                if not handle:
                    print("Error: no active file handle. Run 'lookup <path>' or pass <handle> explicitly.")
                    continue

                custom_mtime = None
                # Check if last word is a custom mtime number (flag-style or >= 8 digit epoch)
                words = text.split()
                if len(words) > 1 and words[-1].isdigit() and len(words[-1]) >= 8:
                    custom_mtime = int(words[-1])
                    text = " ".join(words[:-1])

                client.write(handle, text, custom_mtime=custom_mtime)

            elif cmd == "close":
                target = parts[1] if len(parts) > 1 else current_handle
                if not target:
                    print("Usage: close <handle>")
                    continue
                client.close(target)

            elif cmd == "failnode":
                node = parts[1] if len(parts) > 1 else "DataNode_2"
                resp = client.trigger_fail_datanode(node)
                print(f"Server response: {json.dumps(resp, indent=2)}")

            elif cmd == "status":
                print(f"Client: {client.client_id}")
                print(f"Known handles: {client.known_handles}")
                print(f"Cache entries:")
                for h, e in client.cache.items():
                    age = time.time() - e['cached_at']
                    print(f"  Handle {h}: mtime={e['mtime']}, age={age:.1f}s, size={len(e['data'])} bytes")

            else:
                print(f"Unknown command '{cmd}'. Type 'lookup', 'open', 'read', 'write', 'close', 'status', 'exit'")

        except (KeyboardInterrupt, EOFError):
            print("\nExiting...")
            break


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DFS NFS/HDFS Client")
    parser.add_argument("--id", default="CLIENT_1", help="Client ID (e.g. CLIENT_1, CLIENT_2, CLIENT_3)")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Server IP")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Server Port")
    parser.add_argument("--ttl", type=float, default=DEFAULT_TTL, help="Attribute Cache TTL in seconds")
    args = parser.parse_args()

    client = DFSClient(client_id=args.id, host=args.host, port=args.port, ttl=args.ttl)
    interactive_cli(client)
