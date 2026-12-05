"""Minimal JSONL command-line client."""
from __future__ import annotations

import argparse
import base64
import json

from .contracts import ResourceBudget
from .http_range import RemoteHTTPSource
from .observer import observe_range


def _emit(value):
    print(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="filevisor")
    commands = parser.add_subparsers(dest="command", required=True)
    describe = commands.add_parser("describe", help="inspect remote metadata")
    describe.add_argument("url")
    describe.add_argument("--allow-host", action="append", required=True)
    read = commands.add_parser("read", help="observe one bounded byte interval")
    read.add_argument("url")
    read.add_argument("--offset", type=int, required=True)
    read.add_argument("--length", type=int, required=True)
    read.add_argument("--allow-host", action="append", required=True)
    serve_pdf = commands.add_parser("serve-pdf", help="open a remote PDF through a loopback range viewer")
    serve_pdf.add_argument("url")
    serve_pdf.add_argument("--allow-host", action="append", required=True)
    serve_pdf.add_argument("--port", type=int, default=0)
    serve_pdf.add_argument("--max-total-bytes", type=int, default=64 * 1024 * 1024)
    serve_pdf.add_argument("--max-requests", type=int, default=256)
    args = parser.parse_args(argv)
    try:
        if args.command == "serve-pdf":
            from .server import LocalPDFRangeServer
            budget = ResourceBudget(
                max_bytes=1_048_576,
                max_total_bytes=args.max_total_bytes,
                max_requests=args.max_requests,
                max_memory_bytes=2_097_152,
                timeout_seconds=15.0,
            )
            source = RemoteHTTPSource(
                args.url, allowed_hosts=set(args.allow_host), budget=budget,
            )
            server = LocalPDFRangeServer(source, port=args.port)
            _emit({
                "kind": "viewer",
                "url": server.viewer_url,
                "binding": "127.0.0.1",
                "retention": "stateless",
            })
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0
        source = RemoteHTTPSource(args.url, allowed_hosts=set(args.allow_host))
        if args.command == "describe":
            _emit({"kind": "source", "payload": source.describe().to_dict()})
            return 0
        for event in observe_range(source, args.offset, args.length):
            item = event.to_dict()
            if event.data is not None:
                item["payload"]["data_base64"] = base64.b64encode(event.data).decode("ascii")
            _emit(item)
        return 0
    except Exception as exc:
        _emit({"kind": "refusal", "error": type(exc).__name__, "message": str(exc)})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
