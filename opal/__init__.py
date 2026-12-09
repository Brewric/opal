"""OPAL (Open Physical-AI Layer) Python SDK.

Stream a robot's telemetry to Brewric while it runs, upload recordings and LeRobot datasets, and
record OPAL-conformant MCAP files (resource metadata + task spans + events next to ROS 2 data).

    from opal import Live

    live = Live("arm-01", robot_type="dual_arm")    # $BREWRIC_URL, $BREWRIC_TOKEN
    live.joints("left_arm", names, position, velocity, effort)
    live.image("head", jpeg_bytes)
    with live.span("task.pick", **{"policy.version": "act-v3"}) as pick:
        pick.fail("grasp.slip", intervention="teleop")
    live.close()

The ``opal`` command does the rest without code: ``opal import-lerobot DATASET``,
``opal watch-lerobot DATASET``, ``opal upload FILE.mcap``, ``opal forward --file RUN.mcap``.
"""

__version__ = "0.3.0"
OPAL_VERSION = "0.1"

from .client import BrewricError, Client, RestartSession  # noqa: E402
from .live import Live, LiveSpan  # noqa: E402
from .recorder import Recorder, Span  # noqa: E402

__all__ = ["Live", "LiveSpan", "Recorder", "Span", "Client", "BrewricError", "RestartSession"]
