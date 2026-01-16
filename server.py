import json
import os
from flask import Flask, send_from_directory
from flask_sock import Sock

app = Flask(__name__)
sock = Sock(app)

# -------------------------
# Connected WebSocket Clients
# -------------------------
transmitters = set()
receivers = set()

# -------------------------
# WebSocket Endpoint
# -------------------------
@sock.route("/ws")
def ws_handler(ws):
    """
    One WS endpoint for both transmitter & receivers.
    Role is determined by first message.
    """

    role = None

    try:
        while True:
            msg = ws.receive()
            if msg is None:
                break

            data = json.loads(msg)

            # -------------------------
            # First message: identify role
            # -------------------------
            if data.get("type") == "hello":
                role = data.get("role")

                if role == "tx":
                    transmitters.add(ws)
                    print("[TX] connected")

                elif role == "rx":
                    receivers.add(ws)
                    print("[RX] connected")

                broadcast_client_count()
                continue

            # -------------------------
            # DATA from TRANSMITTER
            # -------------------------
            if role == "tx" and data.get("type") == "data":
                broadcast_to_receivers(data)

            # -------------------------
            # EOF from TRANSMITTER
            # -------------------------
            if role == "tx" and data.get("type") == "eof":
                broadcast_to_receivers(data)

    except Exception as e:
        print("WS error:", e)

    finally:
        transmitters.discard(ws)
        receivers.discard(ws)
        broadcast_client_count()
        print("[WS] disconnected")


# -------------------------
# Broadcast Helpers
# -------------------------
def broadcast_to_receivers(message):
    dead = []
    msg = json.dumps(message)

    for ws in receivers:
        try:
            ws.send(msg)
        except:
            dead.append(ws)

    for d in dead:
        receivers.discard(d)


def broadcast_client_count():
    msg = json.dumps({
        "type": "clients",
        "count": len(receivers)
    })

    dead = []
    for ws in transmitters | receivers:
        try:
            ws.send(msg)
        except:
            dead.append(ws)

    for d in dead:
        transmitters.discard(d)
        receivers.discard(d)


# -------------------------
# UI Routes
# -------------------------
@app.route("/")
def transmitter_ui():
    return send_from_directory("static", "transmitter.html")


@app.route("/receiver")
def receiver_ui():
    return send_from_directory("static", "receiver.html")


# -------------------------
# Run
# -------------------------
if __name__ == "__main__":
    print("🚀 Server running on http://0.0.0.0:9001")
    app.run(host="0.0.0.0", port=9001, threaded=True)
