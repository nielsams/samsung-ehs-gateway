"""FrameBuffer: accumulates raw bytes and extracts complete NASA packets."""

from __future__ import annotations

import logging

_LOGGER = logging.getLogger(__name__)

STX = 0x32
ETX = 0x34
MAX_BUFFER_SIZE = 65536
# Minimum packet: STX(1) + Size(2) + header(10) + CRC(2) + ETX(1) = 16
MIN_PACKET_LEN = 16
# Largest realistic NASA packet: ~20 messages × 6 bytes + 16 overhead ≈ 136.
# 256 is very generous. Prevents false STX bytes from stalling the buffer.
MAX_PACKET_LEN = 256


def _is_ascii_hex(data: bytes) -> bool:
    """Return True if all bytes are ASCII hex characters or whitespace."""
    for b in data:
        if b in (0x20, 0x0A, 0x0D, 0x09):  # space, newline, CR, tab
            continue
        if 0x30 <= b <= 0x39:  # 0-9
            continue
        if 0x41 <= b <= 0x46:  # A-F
            continue
        if 0x61 <= b <= 0x66:  # a-f
            continue
        return False
    return True


class FrameBuffer:
    """Reassembles NASA packets from chunked binary or hex-string input."""

    def __init__(self, max_size: int = MAX_BUFFER_SIZE) -> None:
        self._buf = bytearray()
        self._max_size = max_size

    def add(self, data: bytes | str) -> list[bytes]:
        """Add raw data (bytes or hex string) and return any complete packets."""
        raw = self._normalize(data)
        if raw is None:
            return []
        self._buf.extend(raw)
        if len(self._buf) > self._max_size:
            _LOGGER.warning("Buffer overflow (%d bytes), resetting", len(self._buf))
            self._buf.clear()
            return []
        return self._extract_packets()

    def reset(self) -> None:
        self._buf.clear()

    @staticmethod
    def _normalize(data: bytes | str) -> bytes | None:
        """Convert hex string or bytes to raw bytes.

        MQTT payloads are always bytes, so a hex-encoded frame arrives as
        ASCII bytes (e.g. b"320B00...") rather than raw binary (b"\\x32\\x0b...").
        We detect this by checking whether the payload looks like ASCII hex.
        """
        if isinstance(data, str):
            data = data.encode("ascii", errors="ignore")

        if isinstance(data, (bytes, bytearray)):
            if len(data) >= 2 and _is_ascii_hex(data):
                text = data.decode("ascii").strip().replace(" ", "").replace("\n", "")
                if not text:
                    return None
                if len(text) % 2 != 0:
                    _LOGGER.warning("Odd-length hex string, dropping: %d chars", len(text))
                    return None
                try:
                    return bytes.fromhex(text)
                except ValueError:
                    _LOGGER.warning("Invalid hex string, dropping")
                    return None
            return bytes(data)

        return None

    def _extract_packets(self) -> list[bytes]:
        packets: list[bytes] = []
        while True:
            stx_idx = self._buf.find(bytes([STX]))
            if stx_idx == -1:
                self._buf.clear()
                break
            if stx_idx > 0:
                _LOGGER.debug("Skipping %d bytes of garbage before STX", stx_idx)
                del self._buf[:stx_idx]

            # Need at least STX + 2 size bytes
            if len(self._buf) < 3:
                break

            size_val = (self._buf[1] << 8) | self._buf[2]
            expected_len = size_val + 2  # size field counts from itself, +STX and +ETX

            if expected_len < MIN_PACKET_LEN:
                _LOGGER.debug("Size field too small (%d), skipping STX", size_val)
                del self._buf[:1]
                continue

            if expected_len > MAX_PACKET_LEN:
                _LOGGER.debug("Packet too large (%d bytes), skipping false STX", expected_len)
                del self._buf[:1]
                continue

            if len(self._buf) < expected_len:
                break  # wait for more data

            if self._buf[expected_len - 1] != ETX:
                _LOGGER.debug(
                    "Invalid ETX at position %d (got 0x%02x), skipping STX",
                    expected_len - 1,
                    self._buf[expected_len - 1],
                )
                del self._buf[:1]
                continue

            packet = bytes(self._buf[:expected_len])
            del self._buf[:expected_len]
            packets.append(packet)

        return packets
