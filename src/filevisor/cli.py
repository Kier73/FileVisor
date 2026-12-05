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
    serve = commands.add_parser("serve", help="host the authenticated loopback NDJSON observation API")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8765)
    serve.add_argument("--allow-host", action="append", required=True)
    serve.add_argument("--max-bytes", type=int, default=1_048_576)
    serve.add_argument("--max-total-bytes", type=int, default=16 * 1024 * 1024)
    serve.add_argument("--max-requests", type=int, default=8)
    serve.add_argument("--max-memory-bytes", type=int, default=2 * 1024 * 1024)
    serve.add_argument("--max-concurrent", type=int, default=4)
    serve.add_argument("--timeout", type=float, default=10.0)
    serve_pdf = commands.add_parser("serve-pdf", help="open a remote PDF through a loopback range viewer")
    serve_pdf.add_argument("url")
    serve_pdf.add_argument("--allow-host", action="append", required=True)
    serve_pdf.add_argument("--port", type=int, default=0)
    serve_pdf.add_argument("--max-total-bytes", type=int, default=64 * 1024 * 1024)
    serve_pdf.add_argument("--max-requests", type=int, default=256)
    inspect = commands.add_parser("inspect", help="survey exact candidate interpretations of a bounded remote byte window")
    inspect.add_argument("url")
    inspect.add_argument("--offset", type=int, required=True)
    inspect.add_argument("--length", type=int, required=True)
    inspect.add_argument("--allow-host", action="append", required=True)
    inspect.add_argument("--lens", choices=("opaque", "uint-be", "uint-le", "utf8", "json", "ipv4-datagram"))
    args = parser.parse_args(argv)
    try:
        if args.command == "inspect":
            import mailcpu.data_ground  # fail before network acquisition if the optional E-CPU adapter is absent
            from .integrations.ecpu import build_data_ground
            from .contracts import ObservationReceipt
            if args.length > 65_536:
                raise ValueError("inspect windows are limited to 65,536 bytes")
            source = RemoteHTTPSource(args.url, allowed_hosts=set(args.allow_host))
            observation = source.read_range(args.offset, args.length)
            descriptor = source.describe()
            adapter = build_data_ground(observation, descriptor)
            result = adapter.candidate_views()
            selected = None
            verified = None
            interactable = None
            if args.lens:
                claim = adapter.interpret(args.lens)
                selected = claim.to_dict()
                verified = adapter.verify_interpretation(claim)
                from .interactables import render_interactable
                interactable = render_interactable(adapter, claim)
            receipt = ObservationReceipt.create(
                source_id=descriptor.source_id,
                revision_id=descriptor.revision_id,
                locator={"start": observation.start, "end": observation.end},
                result_digest=observation.content_digest,
                epistemic_status="exact",
                evidence_scope=observation.scope,
                revision_strength=descriptor.revision_strength,
                resources={
                    "bytes_read": observation.bytes_transferred,
                    "bytes_transferred": source.bytes_transferred,
                    "requests": source.request_count,
                    "memory_peak_estimate": len(observation.data),
                },
            )
            _emit({
                "kind": "candidate-interpretations",
                "source": descriptor.to_dict(),
                "observation": observation.to_dict(),
                "candidate_views": result,
                "interpretation_selected": selected,
                "interpretation_verified": verified,
                "interactable": interactable,
                "receipt": receipt.to_dict(),
                "retention": "ephemeral-inline",
            })
            return 0
        if args.command == "serve":
            from .api import create_observation_server
            budget = ResourceBudget(
                max_bytes=args.max_bytes,
                max_total_bytes=args.max_total_bytes,
                max_requests=args.max_requests,
                max_memory_bytes=args.max_memory_bytes,
                timeout_seconds=args.timeout,
            )
            server = create_observation_server(
                host=args.host,
                port=args.port,
                allowed_hosts=set(args.allow_host),
                budget=budget,
                max_concurrent=args.max_concurrent,
            )
            _emit({
                "kind": "api-server",
                "url": server.base_url,
                "token": server.token,
                "authorization": "Bearer",
                "binding": "loopback-only",
                "allowed_hosts": sorted(server.allowed_hosts),
                "retention": "stateless",
            })
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0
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
