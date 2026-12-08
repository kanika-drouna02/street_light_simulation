import asyncio
import json
import time
import uuid
import requests

import aiocoap
import aiocoap.resource as resource

from config import (
    LOCAL_IP,
    NODE2_PORT,
    HEARTBEAT_INTERVAL,
    MISSED_HEARTBEATS,
    MAINTENANCE_API
)

NODE_ID = 3
COAP_PORT = 5685

NEIGHBOURS = {
    2: ("10.2.36.92", NODE2_PORT)
}

last_seen = {
    2: None
}

failed = set()
failure_ids = {}


def send_maintenance_alert(failed_node):

    event_id = failure_ids.setdefault(
        failed_node, str(uuid.uuid4())
    )

    payload = {
        "event_id": event_id,
        "event": "STREETLIGHT_FAILURE",
        "failed_node": failed_node,
        "detected_by": NODE_ID,
        "failure_type": "HEARTBEAT_TIMEOUT",
        "missed_heartbeats": MISSED_HEARTBEATS,
        "status": "PENDING_MAINTENANCE"
    }

    try:
        response = requests.post(
            MAINTENANCE_API,
            json=payload,
            timeout=5
        )

        print("Maintenance API:", response.status_code)

    except requests.RequestException as error:
        print("Maintenance notification failed:", error)


class HeartbeatReceiver(resource.Resource):

    async def render_put(self, request):

        try:
            data = json.loads(request.payload.decode())

            sender = int(data["node_id"])

            if sender not in NEIGHBOURS:
                return aiocoap.Message(
                    code=aiocoap.BAD_REQUEST
                )

            last_seen[sender] = time.monotonic()

            print(
                f"[Node 3] Heartbeat received from Node {sender}"
            )

            return aiocoap.Message(
                code=aiocoap.CHANGED,
                payload=b"Heartbeat received"
            )

        except Exception as error:

            print("Invalid heartbeat:", error)

            return aiocoap.Message(
                code=aiocoap.BAD_REQUEST
            )


async def send_heartbeats(context):

    while True:

        for neighbour, (ip, port) in NEIGHBOURS.items():

            payload = {
                "node_id": NODE_ID,
                "status": "OPERATIONAL",
                "heartbeat": True
            }

            message = aiocoap.Message(
                code=aiocoap.PUT,
                uri=f"coap://{ip}:{port}/heartbeat",
                payload=json.dumps(payload).encode()
            )

            try:
                response = await context.request(message).response

                print(
                    f"[Node 3] Heartbeat sent to Node {neighbour}:",
                    response.code
                )

            except Exception as error:
                print(
                    f"[Node 3] Could not reach Node {neighbour}:",
                    error
                )

        await asyncio.sleep(HEARTBEAT_INTERVAL)


async def monitor_neighbours():

    timeout = HEARTBEAT_INTERVAL * MISSED_HEARTBEATS

    while True:

        now = time.monotonic()

        for neighbour, timestamp in last_seen.items():

            if timestamp is None:
                continue

            is_failed = now - timestamp >= timeout

            if is_failed and neighbour not in failed:

                print(
                    f"\n[Node 3] FAILURE DETECTED: Node {neighbour}"
                )

                failed.add(neighbour)

                send_maintenance_alert(neighbour)

            elif not is_failed and neighbour in failed:

                print(
                    f"[Node 3] Node {neighbour} recovered"
                )

                failed.remove(neighbour)

                failure_ids.pop(neighbour, None)

        await asyncio.sleep(0.25)


async def main():

    root = resource.Site()

    root.add_resource(
        ["heartbeat"],
        HeartbeatReceiver()
    )

    context = await aiocoap.Context.create_server_context(
        root,
        bind=("127.0.0.1", COAP_PORT)
    )

    print("\nNODE 3 STARTED")
    print("CoAP port:", COAP_PORT)
    print("Monitoring Node 2")

    await asyncio.gather(
        send_heartbeats(context),
        monitor_neighbours()
    )


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("Node 3 stopped.")