"""ROS 2 messages without ROS: CDR encoding (XCDR1, little endian) for the few message types OPAL
streams, and their definitions in the concatenated ``ros2msg`` form MCAP schemas carry.

Alignment follows Fast-CDR: it counts from the end of the 4-byte encapsulation header, and an
empty array is not aligned. Any MCAP tool (Brewric, Foxglove, ``ros2 bag``) reads the result.
"""

from __future__ import annotations

import math
import struct
from typing import Iterable, Sequence

_SEP = "\n" + "=" * 80 + "\n"
_TIME = _SEP + "MSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n"
_HEADER = _SEP + "MSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id\n" + _TIME

JOINT_STATE = (
    "# Joint positions [rad or m], velocities and efforts of a set of joints.\n"
    "std_msgs/Header header\n\nstring[] name\nfloat64[] position\nfloat64[] velocity\nfloat64[] effort\n" + _HEADER
)
COMPRESSED_IMAGE = "std_msgs/Header header\nstring format\nuint8[] data\n" + _HEADER
BATTERY_STATE = (
    "uint8 POWER_SUPPLY_STATUS_UNKNOWN = 0\nuint8 POWER_SUPPLY_STATUS_CHARGING = 1\n"
    "uint8 POWER_SUPPLY_STATUS_DISCHARGING = 2\nuint8 POWER_SUPPLY_STATUS_NOT_CHARGING = 3\n"
    "uint8 POWER_SUPPLY_STATUS_FULL = 4\nuint8 POWER_SUPPLY_HEALTH_UNKNOWN = 0\nuint8 POWER_SUPPLY_HEALTH_GOOD = 1\n"
    "uint8 POWER_SUPPLY_TECHNOLOGY_LION = 2\n"
    "std_msgs/Header  header\nfloat32 voltage\nfloat32 temperature\nfloat32 current\nfloat32 charge\n"
    "float32 capacity\nfloat32 design_capacity\nfloat32 percentage\nuint8   power_supply_status\n"
    "uint8   power_supply_health\nuint8   power_supply_technology\nbool    present\n"
    "float32[] cell_voltage\nfloat32[] cell_temperature\nstring location\nstring serial_number\n" + _HEADER
)

SCHEMAS = {
    "sensor_msgs/msg/JointState": JOINT_STATE,
    "sensor_msgs/msg/CompressedImage": COMPRESSED_IMAGE,
    "sensor_msgs/msg/BatteryState": BATTERY_STATE,
}


class CdrWriter:
    def __init__(self) -> None:
        self.b = bytearray(b"\x00\x01\x00\x00")

    def _align(self, n: int) -> None:
        pad = (-(len(self.b) - 4)) % n
        if pad:
            self.b += b"\x00" * pad

    def u8(self, v: int) -> None:
        self.b.append(int(v) & 0xFF)

    def boolean(self, v: bool) -> None:
        self.b.append(1 if v else 0)

    def u32(self, v: int) -> None:
        self._align(4)
        self.b += struct.pack("<I", v)

    def i32(self, v: int) -> None:
        self._align(4)
        self.b += struct.pack("<i", v)

    def f32(self, v: float) -> None:
        self._align(4)
        self.b += struct.pack("<f", v)

    def string(self, s: str) -> None:
        data = s.encode()
        self.u32(len(data) + 1)
        self.b += data + b"\x00"

    def header(self, t_ns: int, frame_id: str = "") -> None:
        sec, nsec = divmod(int(t_ns), 1_000_000_000)
        self.i32(sec)
        self.u32(nsec)
        self.string(frame_id)

    def strings(self, v: Sequence[str]) -> None:
        self.u32(len(v))
        for s in v:
            self.string(s)

    def f64_seq(self, v: Sequence[float]) -> None:
        self.u32(len(v))
        if len(v):
            self._align(8)
            self.b += struct.pack(f"<{len(v)}d", *(float(x) for x in v))

    def f32_seq(self, v: Sequence[float]) -> None:
        self.u32(len(v))
        if len(v):
            self._align(4)
            self.b += struct.pack(f"<{len(v)}f", *(float(x) for x in v))

    def bytes_seq(self, v: bytes) -> None:
        self.u32(len(v))
        self.b += v


def _floats(v: Iterable[float] | None) -> list[float]:
    return [] if v is None else [float(x) for x in v]


def joint_state(t_ns: int, names: Sequence[str], position: Iterable[float] | None = None,
                velocity: Iterable[float] | None = None, effort: Iterable[float] | None = None, frame_id: str = "") -> bytes:
    w = CdrWriter()
    w.header(t_ns, frame_id)
    w.strings(list(names))
    w.f64_seq(_floats(position))
    w.f64_seq(_floats(velocity))
    w.f64_seq(_floats(effort))
    return bytes(w.b)


def compressed_image(t_ns: int, fmt: str, data: bytes, frame_id: str = "") -> bytes:
    w = CdrWriter()
    w.header(t_ns, frame_id)
    w.string(fmt)
    w.bytes_seq(data)
    return bytes(w.b)


def _f(v: float | None) -> float:
    return math.nan if v is None else float(v)


def battery_state(t_ns: int, voltage: float | None = None, temperature: float | None = None, current: float | None = None,
                  charge: float | None = None, capacity: float | None = None, design_capacity: float | None = None,
                  percentage: float | None = None, status: int = 0, health: int = 0, technology: int = 0, present: bool = True,
                  cell_voltage: Iterable[float] | None = None, cell_temperature: Iterable[float] | None = None,
                  location: str = "", serial_number: str = "", frame_id: str = "") -> bytes:
    """``percentage`` is 0..1, as in sensor_msgs/BatteryState; unknown values go out as NaN."""
    w = CdrWriter()
    w.header(t_ns, frame_id)
    for v in (voltage, temperature, current, charge, capacity, design_capacity, percentage):
        w.f32(_f(v))
    w.u8(status)
    w.u8(health)
    w.u8(technology)
    w.boolean(present)
    w.f32_seq(_floats(cell_voltage))
    w.f32_seq(_floats(cell_temperature))
    w.string(location)
    w.string(serial_number)
    return bytes(w.b)
