from ..config import Settings
from .base import AcousticTransport, TransportError, TransportInfo
from .mock_transport import MockBus, MockTransport
from .udp_transport import UdpTransport


def build_transport(settings: Settings) -> AcousticTransport:
    """Factory: pick the physical layer from configuration."""
    if settings.transport == "ggwave":
        from .ggwave_transport import GgwaveTransport  # lazy: needs audio stack
        return GgwaveTransport(
            protocol_id=settings.ggwave_protocol_id,
            volume=settings.ggwave_volume,
            sample_rate=settings.sample_rate,
            input_device=settings.input_device,
            output_device=settings.output_device,
            max_frame_bytes=settings.max_frame_bytes,
        )
    if settings.transport == "udp":
        return UdpTransport(port=settings.udp_port, loss=settings.udp_loss,
                            max_frame_bytes=settings.max_frame_bytes)
    raise ValueError("mock transport must be constructed explicitly with a MockBus")


__all__ = ["AcousticTransport", "TransportError", "TransportInfo",
           "MockBus", "MockTransport", "UdpTransport", "build_transport"]
