import gi
import asyncio
import websockets
import json
import threading

gi.require_version('Gst', '1.0')
gi.require_version('GstWebRTC', '1.0')
gi.require_version('GstSdp', '1.0')
from gi.repository import Gst, GstWebRTC, GstSdp, GLib

PIPELINE_DESC = """
videotestsrc is-live=true pattern=ball ! videoconvert ! x264enc tune=zerolatency !
rtph264pay config-interval=1 ! capssetter caps="application/x-rtp,media=video,encoding-name=H264,payload=96" !
webrtcbin name=sendrecv bundle-policy=max-bundle
"""

class WebRTCClient:
    def __init__(self, websocket):
        self.websocket = websocket
        self.loop = asyncio.get_event_loop()
        self.pipeline = Gst.parse_launch(PIPELINE_DESC)
        self.webrtc = self.pipeline.get_by_name('sendrecv')
        self.webrtc.connect('on-ice-candidate', self.on_ice_candidate)
        self.webrtc.connect('notify::ice-connection-state', self.on_ice_connection_state)

    def on_ice_candidate(self, _, mlineindex, candidate):
        msg = json.dumps({'type': 'ice', 'mlineindex': mlineindex, 'candidate': candidate})
        asyncio.run_coroutine_threadsafe(self.websocket.send(msg), self.loop)

    def on_ice_connection_state(self, webrtc, prop):
        state = webrtc.get_property('ice-connection-state')
        print(f"ICE connection state: {state}")

    def on_offer_created(self, promise):
        reply = promise.get_reply()
        offer = reply.get_value('offer')
        set_promise = Gst.Promise.new()
        self.webrtc.emit('set-local-description', offer, set_promise)
        set_promise.interrupt()
        sdp_text = offer.sdp.as_text()
        msg = json.dumps({'type': 'offer', 'sdp': sdp_text})
        asyncio.run_coroutine_threadsafe(self.websocket.send(msg), self.loop)
        print("Offer sent to browser.")

    def start(self):
        self.pipeline.set_state(Gst.State.PLAYING)
        promise = Gst.Promise.new_with_change_func(self.on_offer_created)
        self.webrtc.emit('create-offer', None, promise)

    def handle_answer(self, sdp_text):
        sdp = GstWebRTC.WebRTCSessionDescription.new(
            GstWebRTC.WebRTCSDPType.ANSWER,
            GstSdp.SDPMessage.new_from_text(sdp_text)[1]
        )
        promise = Gst.Promise.new()
        self.webrtc.emit('set-remote-description', sdp, promise)
        promise.interrupt()
        print("Answer received and set.")

    def handle_ice(self, candidate, mlineindex):
        self.webrtc.emit('add-ice-candidate', mlineindex, candidate)

    def stop(self):
        self.pipeline.set_state(Gst.State.NULL)


async def handler(websocket):
    print(f"Browser connected: {websocket.remote_address}")
    client = WebRTCClient(websocket)

    glib_loop = GLib.MainLoop()
    t = threading.Thread(target=glib_loop.run, daemon=True)
    t.start()

    client.start()

    try:
        async for message in websocket:
            msg = json.loads(message)
            if msg['type'] == 'answer':
                client.handle_answer(msg['sdp'])
            elif msg['type'] == 'ice':
                client.handle_ice(msg['candidate'], msg['mlineindex'])
    except websockets.exceptions.ConnectionClosed:
        print("Browser disconnected.")
    finally:
        client.stop()
        glib_loop.quit()


async def main():
    Gst.init(None)
    print("Signaling server listening on ws://localhost:8765")
    print("Open index.html in your browser.")
    async with websockets.serve(handler, "localhost", 8765):
        await asyncio.Future()  # run forever

asyncio.run(main())
