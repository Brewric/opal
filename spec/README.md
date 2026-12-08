# OPAL — Open Physical-AI Layer · v0.1 (draft)

**OPAL is a vendor-neutral set of semantic conventions for robot telemetry.** It says how a
machine in the real world describes *who it is*, *what it was doing*, *how it failed*, *who
intervened*, *which model was running* and *where the synced sensor recording is* — on top
of the two formats robotics already uses:

* **OpenTelemetry (OTLP)** for spans, events, logs and metrics, and
* **MCAP** (the ROS 2 default bag format) for raw, synchronized sensor recordings.

OPAL adds no new wire protocol. It is a shared vocabulary plus two small JSON schemas, so the
same data can be captured once and sent to any tool: Brewric, an OpenTelemetry collector,
Foxglove, a data lake, or your own scripts.

```yaml
# The canonical example: one failed pick, fully explained in nine attributes
resource:
  robot.id: arm-0207
  robot.fleet: site-07
  model.version: grasp-policy@12.4
span:
  name: task.pick
  status: failed
  failure.class: grasp.slip
  intervention: remote.operator
recording:
  uri: s3://fleet/site-07/run-8841.mcap
  t: 1421.38
```

---

## 1. Design principles

1. **Build on what robots already emit.** ROS 2 topics stay ROS 2 topics; recordings stay
   MCAP; software tracing stays OpenTelemetry. OPAL only names things consistently.
2. **Every failure is a span.** Tasks (`task.pick`, `task.deliver`, `task.scan_aisle`) are
   spans with a status. A failure is a span with `status = failed` and a `failure.class`;
   there is no separate "error" record to reconcile.
3. **Every signal links back to the recording.** Spans and events carry `recording.uri` and
   `recording.t` (seconds into the recording) so any row in any tool can jump to the exact
   synchronized sensor frame.
4. **Model versions are first-class.** Physical AI regressions are model regressions, so
   `model.version` is a resource attribute *and* a span attribute (the policy that actually
   executed the task).
5. **Low cardinality where it matters.** Resource attributes identify a machine; span
   attributes describe one execution. High-cardinality values (SKU ids, trace ids) never
   become tags.

## 2. Data model

| OPAL concept | OpenTelemetry mapping | MCAP mapping |
|---|---|---|
| **Resource** (a machine) | `Resource` attributes | `Metadata` record named `opal.resource` |
| **Task / operation** | `Span` (root span = task, children = steps) | JSON message on channel `/opal/spans`, schema `opal.Span` |
| **Event** (intervention, deploy, alert) | `Span` event or `LogRecord` with `event.name` | JSON message on channel `/opal/events`, schema `opal.Event` |
| **Log** | `LogRecord` | `/rosout` (`rcl_interfaces/msg/Log`) |
| **Signal** (joint state, force, battery…) | `Gauge` metric (for derived values) | the robot's own ROS 2 topics, unchanged |
| **Recording** | `recording.uri` + `recording.t` attributes | the MCAP file itself |
| **Mission** (one task across robots) | one trace: a mission span from the orchestrator, a step span per robot | each robot's spans in its own recording, joined by `trace_id` |
| **Handoff** (an object passed between robots) | a `Span.link` with `opal.link.type = handoff` | `links` on the receiving step's span |
| **PLC tag** (a line's controller) | a series row, an event (a fault code) or a span (a cycle, a weld) | none: PLCs stream tags, not recordings |

### 2.1 Resource attributes (`opal.resource`)

| Attribute | Type | Req. | Description | Example |
|---|---|---|---|---|
| `robot.id` | string | **required** | Unique, stable machine id within the organization | `arm-0207` |
| `robot.type` | enum | **required** | `industrial_arm`, `amr`, `drone`, `humanoid`, `mobile_manipulator`, `delivery_robot`, `vehicle`, or `system` for a source that is not a machine (fleet OS, WMS, PLC gateway) | `industrial_arm` |
| `robot.fleet` | string | recommended | Fleet / site grouping used for rollups | `site-07` |
| `site.id` | string | recommended | Physical site | `site-07` |
| `robot.model` | string | recommended | Hardware model | `xr7` |
| `firmware` | string | recommended | Controller / autopilot firmware | `ctrl-4.2.1` |
| `model.version` | string | recommended | Default AI model / policy deployed on the machine (`name@version`) | `grasp-policy@12.4` |
| `recording.uri` | string | recommended | Where this session's recording lives | `s3://fleet/site-07/run-8841.mcap` |
| `opal.version` | string | recommended | Version of these conventions | `0.1` |

### 2.2 Span attributes (tasks)

| Attribute | Type | Req. | Description | Example |
|---|---|---|---|---|
| span `name` | string | **required** | `task.<verb>` for root spans, `<subsystem>.<step>` for children | `task.pick`, `perception.infer`, `grasp.exec` |
| span `status` | enum | **required** | `ok` or `failed` | `failed` |
| `failure.class` | string | required if failed | Dotted, stable taxonomy: `<subsystem>.<mode>` | `grasp.slip`, `nav.localization_lost`, `battery.sag` |
| `failure.detail` | string | optional | Free text | `force dropped 21.3 → 1.8 N` |
| `intervention` | enum | optional | Who recovered: `remote.operator`, `onsite.operator`, `auto.retry`, `none` | `remote.operator` |
| `model.version` | string | recommended | Policy / model that executed this span | `grasp-policy@12.4` |
| `zone` | string | recommended | Where in the site the task happened | `aisle-14` |
| `sku.class` | string | optional | Item class handled (manipulation) | `polybag` |
| `recording.uri` | string | recommended | Recording that contains this span | `s3://fleet/site-07/run-8841.mcap` |
| `recording.t` | double | recommended | Seconds from recording start to the end of the span | `1421.38` |

Domain attributes use a namespace per subsystem (`grasp.force_peak_n`,
`localization.confidence_min`, `battery.voltage_min`, `battery.lot`). Numeric attributes
end in their unit (`_n`, `_mm_s`, `_kg`, `_ms`, `_v`) so tools can render them correctly.

### 2.3 Events

| Name | When | Key attributes |
|---|---|---|
| `intervention.remote_operator` | a human took over remotely | `operator`, `reason` (a `failure.class`), `duration_s` |
| `deploy.rollout` | a model/software version was deployed | `model.version`, `previous.version`, `robots`, `strategy` (`canary`, `full`), `target` |
| `deploy.battery_packs` / `maintenance.*` | hardware changes | `battery.lot`, `robots` |
| `site.change` | environment change (layout, materials, lighting) | `zone`, `change`, free-form details |
| `alert.*` | an on-robot monitor fired | `severity`, `value`, `threshold` |

Change events are what lets an RCA engine say *"the failure rate changed 4 minutes after
the rollout of grasp-policy@12.4"*. Fleet managers, MES/WMS systems and CI/CD pipelines
should emit them with the same resource conventions (e.g. `robot.id: fleet-manager`).

### 2.4 Failure taxonomy (starter set)

| Domain | `failure.class` values |
|---|---|
| Manipulation | `grasp.slip`, `grasp.collision`, `grasp.miss`, `perception.miss`, `place.misdrop` |
| Navigation | `nav.localization_lost`, `nav.blocked`, `nav.stuck`, `nav.path_failed`, `nav.traction_lost` |
| Aerial | `battery.sag`, `link.loss`, `gps.degraded`, `flight.abort` |
| Whole body (humanoids) | `balance.item_dropped`, `balance.fall` |
| Platform | `hardware.motor_fault`, `hardware.estop`, `software.crash`, `comms.timeout` |

A failed mission span carries the `failure.class` of the step that failed (§2.5).

### 2.5 Missions: one trace across robots

A **mission** is one task that passes through several robots, such as an AMR bringing a tote, a
humanoid picking from it, then another AMR taking it to outbound. It is **one trace**, the way
distributed tracing follows one request across services:

```
mission.tote_pick              fleet-os   ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  task.fetch_tote   fetch      amr-0183   ━━━━━━━━━━━━━━━━━━━━━━━━━━┓
  task.pick         pick       hum-0302                              ┗▶ ━━━━━━━━━━━━━━━━━━━┓   handoff: tote
  task.deliver_tote deliver    amr-0190               ━━━━━━━━━━━━━━━━━━━━━━━━━━━ handoff.wait ┗▶ ━━━━━━━━━━━━━━━
```

* **The mission span.** The system that plans the mission (fleet OS, WMS, orchestrator) starts
  the trace and records the root span `mission.<type>` on its own resource (`robot.type:
  system`). It ends when the mission completes or fails. A failed mission carries the failed
  step's `failure.class` and `mission.failed_step`.
* **Step spans.** Each robot records the part it was assigned as one span, a child of the
  mission span, with its own `robot.id` (from its resource) and `mission.step` (its role:
  `fetch`, `pick`, `deliver`). Its own steps (`nav.drive`, `grasp.exec`…) are its children, as
  for any task.
* **Trace context.** When the orchestrator assigns a step it sends the robot W3C trace context
  with the assignment:

  ```
  traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
                   trace id = the mission           parent = the mission span
  baggage:     mission.id=MSN-104233,mission.type=tote_pick
  ```

  Over HTTP or gRPC these are the standard `traceparent` and `baggage` headers. Over MQTT
  (VDA 5050) they are MQTT 5 user properties on the order, or the action parameters
  `opal.traceparent` and `opal.baggage` with MQTT 3.1.1. For ROS 2 actions and services they are
  string fields `traceparent` and `baggage` on the goal or request. The robot records its step
  span with that trace id and parent, and copies the baggage onto it, so every step span carries
  `mission.id` even when it arrives before the mission span does.
* **Handoffs.** When a step finishes the robot reports its span context back with its result
  (the step's own `traceparent`). The orchestrator passes it on with the next assignment, and the
  receiving robot links its step span to the giving robot's: a span link with `opal.link.type =
  handoff`, plus `handoff.from_robot`, `handoff.from_step` and `handoff.object` on the step. A
  robot that is ready before the object is (it arrived and the pick isn't done) records the wait
  as a child span `handoff.wait`. When the object waits for the robot instead (a tote set down
  until the humanoid is free), the gap between the giving step's end and the receiving step's
  start is the handoff gap.
* **Order of arrival.** Each robot sends its spans in its own recording, whenever its link
  allows. Nothing depends on order: spans join by `trace_id`, a step knows its mission from
  `mission.id`, and a handoff names its giving span.

From these, a consumer can rebuild the whole mission with a lane per robot, find its **critical
path** (the chain of steps and handoffs that set its end time: a step that waited for a handoff
continues the path in the step it waited for), and name the **responsible step**: the failed
step, or for a slow mission the step or handoff on the critical path with the most time above
the median for that step.

| Attribute | Type | On | Description | Example |
|---|---|---|---|---|
| `mission.id` | string | mission span (**required**), steps, `handoff.wait` | The mission, from the orchestrator | `MSN-104233` |
| `mission.type` | string | mission span, steps | Kind of mission | `tote_pick` |
| `mission.step` | string | step spans (**required**) | The step's role in the mission | `fetch`, `pick`, `deliver` |
| `mission.step_index` | int | step spans | 1-based order of the step | `2` |
| `mission.robots` | int | mission span | Robots the mission was assigned to | `3` |
| `mission.failed_step` | string | failed mission span | `mission.step` of the step that failed | `pick` |
| `mission.cancelled` | boolean | step spans | The orchestrator stopped this step because an earlier one failed | `true` |
| `handoff.from_robot` | string | receiving step, `handoff.wait` | Robot that handed the object over | `amr-0183` |
| `handoff.from_step` | string | receiving step, `handoff.wait` | Its `mission.step` | `fetch` |
| `handoff.object` | string | receiving step, `handoff.wait` | What changed hands | `tote` |
| `opal.link.type` | enum | span link | Why a span links to another: `handoff`, `follows` | `handoff` |

### 2.6 PLCs and robot controllers (industrial lines)

Lines that run on PLCs and industrial robot controllers speak OPC UA (or Modbus), not ROS 2 or
OpenTelemetry. A connector reads their tags and writes OPAL, so incidents and root cause
analysis work on a weld line as they do on a fleet:

* **Resource.** A tag belongs to a robot (`robot.id` like `line2-st040-r1`, `robot.type:
  industrial_arm`), or to a station when no robot owns it (`robot.id: line2-st040`,
  `robot.type: system`). `site.id` is the plant. Every record carries `line` and `station`.
* **Series.** A tag's values become rows of a table, tagged `robot_id`, `line`, `station`,
  `site` and `robot_type`.
* **Events.** A fault code that changes becomes an event: what the code means (for example
  `maintenance.tip_dress_skipped`), else `plc.fault`, with `fault.code` and `fault.text`;
  back to 0 is `plc.fault_cleared`. A code that means the process changed (a skipped tip dress,
  a new weld schedule) carries `change`, the attribute root cause analysis lines the failure
  rate changes of the same site up with, as it does deploys.
* **Spans.** A station's cycle is a `station.cycle` span per robot of the station (`part.id`,
  `weld.count`, `weld.current_min_ka`, `weld.current_mean_ka`, `weld.tip_wear_max`), failed
  when one of its welds failed or the cycle faulted. Each weld is a `weld.spot` span under
  its robot's cycle, with the weld's values and `weld.result` (`ok`, `cold`, `expulsion`,
  `stuck`); a weld that isn't ok fails with `failure.class: weld.<result>`.
* **Read only.** A connector never writes to a PLC: it browses, reads and subscribes, and
  nothing else.

| Domain | `failure.class` values |
|---|---|
| Spot welding | `weld.cold`, `weld.expulsion`, `weld.stuck` |
| Station | `station.fault` |

## 3. MCAP profile

An OPAL-conformant MCAP file (ROS 2 profile) contains:

1. A `Metadata` record named **`opal.resource`** with the resource attributes, written before
   the first chunk.
2. The robot's ROS 2 channels, unchanged (`cdr` + `ros2msg` schemas, exactly as rosbag2 writes
   them).
3. Channel **`/opal/spans`** (`message_encoding: json`, schema `opal.Span`, schema encoding
   `jsonschema`) with one message per finished span. A span that takes over from another
   robot's carries `links` (§2.5).
4. Channel **`/opal/events`** (`json`, schema `opal.Event`).
5. Optionally **`/fleet/state`**: a periodic robot state document (position, status, battery,
   current task), in the spirit of VDA 5050 `state` messages.

Because spans live *inside* the recording, the recording is self-describing: any MCAP tool
can show the task timeline next to the sensor data, and any indexer can join them.

**Streaming.** An OPAL recorder may flush time-bounded chunks (e.g. every 100 ms) and ship
each fragment as it is written. Fragments concatenate into a valid MCAP file, so the same
bytes serve live observability and the archive.

## 4. OpenTelemetry mapping

* Resource attributes → OTLP `Resource.attributes` (string values).
* Tasks → OTLP spans. `status = failed` ⇔ `Status.code = STATUS_CODE_ERROR`;
  `failure.class` is a span attribute.
* Events → span events or log records with an `event.name` attribute.
* Robot software already instrumented with OpenTelemetry (planners, perception services,
  cloud components) needs only the resource attributes above to join the same fleet view.

**Traces across robots.** A fleet OS that already speaks OpenTelemetry sends missions as
ordinary OTLP traces:

* Each robot's spans go in their own `ResourceSpans`, with `robot.id` and `robot.type` as
  resource attributes, whether each robot exports its own or one exporter sends them all. An
  exporter that can't split resources may set `robot.id` (and `robot.type`) as span attributes
  instead; a span attribute wins over the resource.
* Trace context is W3C (`traceparent`, `baggage`), so `Span.trace_id`, `Span.parent_span_id` and
  the remote-parent bit of `Span.flags` come from any OpenTelemetry SDK's default propagators.
  Copy `mission.id` and `mission.type` from baggage onto spans (a baggage span processor).
* The mission span is `SPAN_KIND_PRODUCER` (or `INTERNAL`); step spans that started from an
  assignment are `SPAN_KIND_CONSUMER`.
* A handoff is a `Span.link` to the giving step with the attribute `opal.link.type = handoff`.
* `recording.uri` and `recording.t` as span attributes link a step to the robot's recording.

## 5. JSON schemas

* [`schemas/opal.resource.schema.json`](schemas/opal.resource.schema.json)
* [`schemas/opal.span.schema.json`](schemas/opal.span.schema.json)
* [`schemas/opal.event.schema.json`](schemas/opal.event.schema.json)
* Attribute registry (machine-readable): [`attributes.yaml`](attributes.yaml)

## 6. Examples

* [`examples/failed_pick.yaml`](examples/failed_pick.yaml): the canonical example above
* [`examples/failed_pick.span.json`](examples/failed_pick.span.json): the same span as an OPAL JSON message
* [`examples/deploy_rollout.event.json`](examples/deploy_rollout.event.json): a change event
* [`examples/mission_trace.json`](examples/mission_trace.json): one mission across three robots
  (an AMR fetches a tote, a humanoid picks from it, another AMR delivers it), as OPAL JSON spans

## 7. Versioning

OPAL follows semantic versioning. v0.x attribute names may change with a deprecation note;
from v1.0 attribute names are stable and only additive changes are allowed.
