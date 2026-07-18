"""Entry point: `python -m audionet.main` or the `audionet` console script."""

from __future__ import annotations

import argparse

import uvicorn

from .api import create_app
from .config import load_settings
from .logging_setup import setup_logging


def main() -> None:
    parser = argparse.ArgumentParser(prog="audionet",
                                     description="AudioNet ultrasonic networking node")
    parser.add_argument("--name", help="human-readable node name")
    parser.add_argument("--node-id", help="6-char node id (default: random)")
    parser.add_argument("--transport", choices=["ggwave", "udp"],
                        help="physical layer (udp = local dev simulation)")
    parser.add_argument("--port", type=int, help="API port (default 8710)")
    parser.add_argument("--udp-loss", type=float,
                        help="simulated frame loss for udp transport, 0..1")
    parser.add_argument("--log-json", help="also write JSON-lines log to this file")
    args = parser.parse_args()

    overrides = {}
    if args.name: overrides["node_name"] = args.name
    if args.node_id: overrides["node_id"] = args.node_id
    if args.transport: overrides["transport"] = args.transport
    if args.port: overrides["api_port"] = args.port
    if args.udp_loss is not None: overrides["udp_loss"] = args.udp_loss

    settings = load_settings(**overrides)
    setup_logging(settings.log_level, json_file=args.log_json)
    app = create_app(settings)
    uvicorn.run(app, host=settings.api_host, port=settings.api_port,
                log_level=settings.log_level.lower())


if __name__ == "__main__":
    main()
