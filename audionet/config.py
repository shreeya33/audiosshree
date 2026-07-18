"""Typed, environment-overridable configuration.

Every knob in the stack is configured here and injected downwards; no module
reads environment variables on its own.  Override any field with an
``AUDIONET_``-prefixed environment variable, e.g. ``AUDIONET_NODE_NAME=lab-mac``.
"""

from __future__ import annotations

import secrets
import string
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_ID_ALPHABET = string.ascii_uppercase + string.digits


def generate_node_id(length: int = 6) -> str:
    """Short, collision-unlikely node id that fits ultrasonic frame budgets."""
    return "".join(secrets.choice(_ID_ALPHABET) for _ in range(length))


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="AUDIONET_", env_file=".env", extra="ignore")

    # ---- identity -------------------------------------------------------
    node_id: str = Field(default_factory=generate_node_id)
    node_name: str = "audionet-node"

    # ---- transport (physical layer) --------------------------------------
    transport: Literal["ggwave", "udp", "mock"] = "ggwave"
    # ggwave protocol id: 2 = AUDIBLE_FAST, 5 = ULTRASOUND_FAST, 4 = ULTRASOUND_NORMAL
    ggwave_protocol_id: int = 5
    ggwave_volume: int = Field(default=35, ge=1, le=100)
    sample_rate: int = 48_000
    input_device: int | None = None   # sounddevice index; None = system default
    output_device: int | None = None
    # UDP transport (development simulation of the acoustic channel)
    udp_port: int = 52_000
    udp_loss: float = Field(default=0.0, ge=0.0, le=1.0)  # simulated frame loss

    # ---- link / MAC ------------------------------------------------------
    max_frame_bytes: int = 140          # ggwave hard payload ceiling
    tx_gap_ms: int = 250                # silence between frames (half-duplex guard)
    tx_jitter_ms: int = 400             # random backoff before TX (collision avoidance)

    # ---- network layer ---------------------------------------------------
    hello_interval_s: float = 45.0      # periodic re-announce
    heartbeat_interval_s: float = 8.0
    peer_stale_after_s: float = 20.0    # missed ~2.5 heartbeats -> STALE
    peer_offline_after_s: float = 40.0  # missed ~5 heartbeats  -> OFFLINE
    ack_timeout_s: float = 6.0
    max_retries: int = 3
    retry_backoff: float = 1.6          # exponential backoff multiplier
    dedup_window_s: float = 120.0
    dedup_capacity: int = 512
    packet_log_size: int = 500

    # ---- API -------------------------------------------------------------
    api_host: str = "127.0.0.1"
    api_port: int = 8710
    log_level: str = "INFO"

    @field_validator("node_id")
    @classmethod
    def _upper(cls, v: str) -> str:
        return v.strip().upper()


def load_settings(**overrides: object) -> Settings:
    return Settings(**overrides)  # type: ignore[arg-type]
