# FrameNote Relay

FrameNote Relay is the intentionally small internet transport for FrameNote watch sessions. It keeps no project database and does no video decoding, remuxing, or transcoding. A host registers a six-digit session over WebSocket; guest HTTP requests are forwarded to the host and their responses are returned to the guest.

Media is transferred as bounded 512 KiB byte ranges. Requests are single-flight per host, with control and note traffic prioritized between media chunks so playback synchronization cannot be starved by video reads. The smaller bound keeps any one media upload from delaying a playback barrier for several seconds on slower connections. Binary responses are associated with the originating host and request ID, and the relay verifies their declared length before writing an exact HTTP `Content-Length`.

## Run and test

```sh
npm ci
npm test
npm start
```

Configuration is through `HOST` (default `0.0.0.0`) and `PORT` (default `3780`). The included Dockerfile runs the service on Node 22 Alpine.

The relay changes no codecs and cannot lower the bitrate of unique source bytes. FrameNote guests fetch lazily and cache aligned ranges to avoid duplicate transfer. A lower-bandwidth quality selector would require the host to provide a separately encoded rendition, which is deliberately outside this lightweight relay.

Pushing this repository may deploy the live `framenote.pulsardigital.sk` service. Run the relay test together with the matching desktop build before pushing protocol changes.
