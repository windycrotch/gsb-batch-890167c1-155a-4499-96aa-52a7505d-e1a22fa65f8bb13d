# WebSocket Client Demo
To run this demo, build and start `ffmpegd` and load `http://localhost:8080/demo` in your browser.

```
go build -v && ./ffmpegd
```

http://localhost:8080/demo/

## Example
Use the JavaScript WebSocket API to connect and send an encode payload based on the [ffmpeg-commander](https://ffmpeg-commander.com) JSON format:

```javascript
var wsUri = "ws://localhost:8080/ws";
var payload = {
    "format": {
        "container": "mp4",
        "clip": false
    },
    "video": {
        "codec": "libx264",
        "preset": "veryslow",
        "pass": "1",
        "crf": 23,
        "pixel_format": "auto",
        "frame_rate": "auto",
        "speed": "auto",
        "tune": "none",
        "profile": "none",
        "level": "none",
        "faststart": false,
        "size": "source",
        "width": "1080",
        "height": "1920",
        "format": "widescreen",
        "aspect": "auto",
        "scaling": "auto",
        "codec_options": ""
    },
    "audio": {
        "codec": "copy",
        "channel": "source",
        "quality": "auto",
        "sampleRate": "auto",
        "volume": "100"
    },
    "filter": {
        "deband": false,
        "deshake": false,
        "deflicker": false,
        "dejudder": false,
        "denoise": "none",
        "deinterlace": "none",
        "brightness": "0",
        "contrast": "1",
        "saturation": "0",
        "gamma": "0",
        "acontrast": "33"
    }
};
websocket = new WebSocket(wsUri);
websocket.send(JSON.stringify({
    type: 'encode',
    input: 'input.mp4',
    output: 'output.mp4',
    payload: JSON.stringify(payload) // The payload is sent as a JSON string.
}));
```

Paths are relative to the directory `ffmpegd` was started in. Encodes run one at a time, in the order they are sent.

## Sessions
Every connection belongs to a session, which is the owner of the jobs it
submits. The server sends the session id as soon as the socket opens:

```JSON
{"type":"hello","session":"8f14e45fceea167a5a36dedd4bea2543","jobs":[]}
```

A page that reloads can rejoin its session, either by connecting to
`ws://localhost:8080/ws?session=<id>` or by sending
`{"type":"session","session":"<id>"}`. The `hello` reply then lists every job
the session still knows about, so progress picked up where it left off. A
client that never sends an id is given a fresh, empty session.

Only the session that submitted a job can see its progress or cancel it.

## Responses
Every message about a job carries the job's `id`, its `state` (`queued`,
`running`, `completed`, `cancelled` or `failed`) and a `type` that matches:

```JSON
{"type":"queued","state":"queued","id":"…","position":2,"percent":0,"speed":"","fps":0}
```

While encoding, the server sends progress about once a second:

```JSON
{"type":"progress","state":"running","id":"…","percent":34.68,"speed":"3.37x","fps":80.77}
```

Progress is measured against the length of the output, so it works for audio-only encodes and clips. For two-pass encodes, each pass is half of the total. `percent` stays below 100 until the job is finished.

Each job ends in exactly one of three terminal messages:

```JSON
{"type":"done","state":"completed","id":"…","percent":100,"speed":"","fps":0}
{"type":"cancelled","state":"cancelled","id":"…","percent":0,"speed":"","fps":0}
{"type":"error","state":"failed","id":"…","percent":0,"speed":"","fps":0,"err":"Unknown encoder 'libaom-av1'"}
```

A terminal state is written once. Progress sent afterwards is dropped, so a
cancelled job never reports 100%, and a finished job never moves again. If a
job fails, or a message can't be read, `err` holds the reason, usually
ffmpeg's error output.

## Cancelling
Cancel everything the current session has queued or running:

```javascript
websocket.send(JSON.stringify({ type: 'cancel' }));
```

Or cancel one job by id (it must belong to the current session):

```javascript
websocket.send(JSON.stringify({ type: 'cancel', job: '<id>' }));
```

The server answers with the ids it cancelled, or with `err` when there was
nothing of this session's to stop. Cancelling another session's job is
refused rather than silently ignored:

```JSON
{"type":"cancel-result","job":"<id>","cancelled":["<id>"]}
{"type":"cancel-result","cancelled":[],"err":"job belongs to another client"}
```

## Disconnects
Jobs still queued when a session's last connection closes are dropped. A job
that is already running finishes; its terminal state is kept, so the same
session can reconnect and read it.
