# OPAL: robot telemetry into Brewric

OPAL (Open Physical-AI Layer) is a small set of conventions for robot telemetry on top of MCAP and
OpenTelemetry ([spec](spec/README.md)). This package is its Python SDK and the `opal` command:
everything you need to send a robot's data, or a LeRobot dataset, to [Brewric](https://brewric.com).

## Install

```bash
pip install "opal-telemetry[lerobot] @ git+https://github.com/Brewric/opal"
```

Python 3.9 or newer, no ROS needed. Without extras you get the live streamer and uploads (`mcap`
and `zstandard` only). `[images]` adds Pillow and numpy for camera and depth arrays; `[lerobot]`
adds those and pyarrow, PyAV and huggingface_hub for datasets.

## Connect

In Brewric, open **Pipelines > Create pipeline**, pick **LeRobot** (or **MCAP stream** for a live
robot), and copy the token it shows once. Not sure which? Describe your robot in the box under the
tiles and the setup assistant gives you the commands for it. Then:

```bash
export BREWRIC_URL=https://app.brewric.com      # your Brewric
export BREWRIC_TOKEN=brw_...                    # the pipeline's ingest token
opal check                                      # ok: ... accepted an event
```

## Send a LeRobot dataset

```bash
opal import-lerobot ~/.cache/huggingface/lerobot/me/pick_cup --robot arm-01
opal import-lerobot lerobot/svla_so101_pickplace --episodes 0-9      # from Hugging Face
opal watch-lerobot  ~/.cache/huggingface/lerobot/me/pick_cup --robot arm-01   # each new episode as it is saved
```

Each episode becomes one recording, indexed as it arrives. Works with LeRobot datasets v2.x and
v3.0, any robot (SO-100/101, Koch, ALOHA, bimanual arms, your own).

| In the dataset | In Brewric |
| --- | --- |
| `observation.state`, `action` | `sensor_msgs/JointState` on `/observation/state` and `/action`, one column per joint (an arm per topic past 16 joints, by the `left`/`right` names) |
| other numeric features | a table per feature, one column per name |
| cameras (`video` or `image` features) | `sensor_msgs/CompressedImage` on `/<camera>/image/compressed`, JPEG at `--camera-fps` 10 and `--max-width` 640 |
| depth maps (`info.is_depth_map`) | `/<camera>/depth/compressed`, 16-bit PNG in millimetres (`16UC1; png compressed`), drawn in colour on the timeline |
| the episode | an OPAL span `episode` with `task`, `dataset.name`, `dataset.episode`, `model.version` and its outcome |

Outcomes make failures searchable and let Brewric find what they have in common:

```bash
opal import-lerobot DATASET --model-version smolvla-ft@07 --failed 3,7 --failure-class grasp.slip
opal import-lerobot DATASET --outcomes outcomes.csv
```

`outcomes.csv` has `episode_index,status,failure_class` and any other columns you want as
attributes (`intervention`, `object`, `operator`...). A `next.success` column is used when there
is no outcome. LeRobot keeps time from each episode's start, so episodes are placed back to back
ending now; `--start 2026-12-01T09:00:00Z` puts them elsewhere. `--out DIR` writes the MCAP files
instead of sending them.

## Stream a robot live

Call it from your control loop; nothing blocks and nothing raises because of the network.

```python
from opal import Live

live = Live("arm-01", robot_type="dual_arm", fleet="lab")   # $BREWRIC_URL, $BREWRIC_TOKEN

while running:
    s = robot.read_state()
    live.joints("left_arm", LEFT_JOINTS, s.left.q, s.left.dq, s.left.tau)     # /left_arm/joint_states
    live.joints("right_arm", RIGHT_JOINTS, s.right.q, s.right.dq, s.right.tau)
    live.values("motors", {"left_j4_temp_c": 41.2, "left_j4_current_a": 1.3}) # /motors, a column per key
    live.image("head", rgb_array_or_jpeg_bytes)                                # /head/image/compressed
    live.depth("head", depth_array)                    # /head/depth/compressed, uint16 mm or float metres
    live.battery(voltage=48.1, current=-3.2, percentage=0.82)                  # /battery_state

with live.span("task.pick", **{"policy.version": "act@3", "object": "cup"}) as pick:
    ...
    pick.fail("grasp.slip", intervention="teleop")        # a failed task, with who stepped in

live.event("safety.estop", "E-stop pressed", severity="warn")
live.close()
```

A background thread sends a compressed MCAP fragment every 0.25 s to `/v1/mcap/stream`. While
Brewric is unreachable, data waits (up to 64 MB) and goes when it is back; if Brewric restarted,
the stream carries on in a new session on its own. Keep a joint message to 16 joints (one per arm).

Cameras can be called every control tick: each keeps at most `camera_fps` frames a second
(`Live(..., camera_fps=10)`, `None` for all), and frames are copied and encoded on the background
thread, not yours. `depth()` takes `uint16` millimetres or float metres (`scale=` converts other
units, e.g. `0.001` for a RealSense's raw `z16`) and also writes `/<camera>/depth/stats`: the
share of valid pixels and the nearest and median distance, as columns you can chart and alert on.

## Other ways in

```bash
opal upload run-0042.mcap --robot arm-01                 # any MCAP recording
ros2 bag record -s mcap -o run-0042 -a &                 # a ROS 2 robot, unchanged
opal forward --file run-0042/run-0042_0.mcap --robot arm-01
```

`opal.Recorder` writes OPAL spans and events into your own MCAP files, and `opal.Client` calls
Brewric's API (`upload`, `stream`, `send_spans`, `send_events`, and `sql` with a read token).

## What to look at in Brewric

Your robots appear under **Catalog**, each topic as a table you can query in **SQL**:

```sql
SELECT time, position_0, position_1 FROM left_arm_joint_states WHERE robot_id = 'arm-01' ORDER BY time DESC LIMIT 100;
SELECT time, robot_id, name, failure_class, recording_uri, recording_t FROM spans WHERE status = 'failed';
```

A failed span links to its recording at that moment, camera frames included. Incidents open when
a task's failure rate changes, and the RCA agent compares failed and good runs to say what
differs (a policy version, an object, a robot).

## License

Apache-2.0.
