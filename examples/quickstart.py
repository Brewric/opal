"""Record a pick task with OPAL, upload it to Brewric, and query it back.

    python sdk/python/examples/quickstart.py [http://localhost:7070]
"""

import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from opal import Client, Recorder  # noqa: E402

url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:7070"
path = os.path.join(tempfile.mkdtemp(), "run-0001.mcap")

with Recorder(path, robot_id="arm-9001", robot_type="industrial_arm", fleet="site-99",
              model_version="grasp-policy@12.4", uri="s3://fleet/site-99/run-0001.mcap") as rec:
    rec.event("deploy.rollout", "canary rollout", **{"model.version": "grasp-policy@12.4", "previous.version": "grasp-policy@12.3"})
    for i in range(5):
        with rec.span("task.pick", **{"sku.class": "polybag", "grasp.force_peak_n": 18.0 + i}) as pick:
            with pick.child("perception.infer", latency_ms=41):
                time.sleep(0.01)
            with pick.child("grasp.exec") as g:
                time.sleep(0.01)
                if i == 3:
                    g.fail("grasp.slip")
                    pick.fail("grasp.slip", intervention="remote.operator")

client = Client(url)
print("upload:", client.upload(path, "site-99/arm-9001/run-0001"))
r = client.sql("SELECT name, status, failure_class, intervention, recording_uri, recording_t FROM spans WHERE robot_id = 'arm-9001' ORDER BY time")
for row in r["rows"]:
    print(row)
