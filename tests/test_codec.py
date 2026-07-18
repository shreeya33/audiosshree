import pytest

from audionet.protocol import (CodecError, FrameTooLarge, Packet, PacketType,
                               decode, encode)


def test_round_trip_all_types():
    samples = [
        Packet.hello("AAAAAA", "alpha"),
        Packet.heartbeat("AAAAAA", seq=7, peers_online=2),
        Packet.message("AAAAAA", "BBBBBB", "status ok", seq=3),
        Packet.ack("BBBBBB", "AAAAAA", ref="abcd1234"),
        Packet.ping("AAAAAA", "BBBBBB", seq=4),
        Packet.pong("BBBBBB", "AAAAAA", ref="p1", echo={"t": 1.0}),
        Packet.alert("AAAAAA", "temp high", severity="warning", seq=5),
    ]
    for original in samples:
        restored = decode(encode(original))
        assert restored.type == original.type
        assert restored.id == original.id
        assert restored.src == original.src
        assert restored.dst == original.dst
        assert restored.seq == original.seq
        assert restored.ack_required == original.ack_required
        assert restored.ref == original.ref
        assert restored.payload == original.payload


def test_wire_format_is_compact():
    frame = encode(Packet.heartbeat("AAAAAA", seq=12, peers_online=3))
    assert len(frame) < 80, f"heartbeat frame too fat: {len(frame)}B: {frame!r}"
    frame = encode(Packet.message("AAAAAA", "BBBBBB", "x" * 48, seq=9))
    assert len(frame) <= 140


def test_frame_too_large_raises():
    pkt = Packet.message("AAAAAA", "BBBBBB", "y" * 300, seq=1)
    with pytest.raises(FrameTooLarge):
        encode(pkt, max_bytes=140)


@pytest.mark.parametrize("garbage", [b"not json", b"[1,2,3]", b'{"t":"MSG"}',
                                     b'{"t":"ZZZ","i":"x","s":"A"}'])
def test_decode_rejects_garbage(garbage):
    with pytest.raises(CodecError):
        decode(garbage)


def test_message_defaults_require_ack():
    pkt = Packet.message("AAAAAA", "BBBBBB", "hi", seq=1)
    assert pkt.ack_required is True
    assert pkt.type is PacketType.MESSAGE
