# snapcast-heos

Play a [Snapcast](https://github.com/badaix/snapcast) stream on a Denon or Marantz
[HEOS](https://www.denon.com/heos) player.

HEOS players can't run a Snapcast client, but they can play audio from a URL. `snapcast-heos`
connects to your Snapcast server as a regular client, serves the audio as a WAV stream over HTTP
and tells the HEOS player to play it, together with the title of the current track:

```text
Snapcast server ──► snapcast-heos ──► http://<bridge>:8080/stream.wav ──► HEOS player
                          │                                                    ▲
                          ├──────────── UPnP (play, track metadata) ───────────┤
                          └──────────── HEOS CLI (volume) ─────────────────────┘
```

Playback starts whenever audio starts on the Snapcast side: when the bridge starts, after a
reconnect and when the stream format changes. If you switch the HEOS player to another source,
the bridge leaves it alone until the Snapcast audio restarts. To stop playback from Snapcast,
mute the bridge's client: the bridge stops the HEOS player and starts it again when the client is
unmuted.

> [!NOTE]
> This project is in early development. HEOS players buffer several seconds of audio, so playback
> on the HEOS player is not in sync with other Snapcast clients.

## Running with Docker

Images for `linux/amd64` and `linux/arm64` are published to `ghcr.io/holzhaus/snapcast-heos`.

### Host networking

With host networking, the bridge finds the HEOS system with SSDP and the HEOS player can reach the
stream on the host's address. This is the simplest setup:

```yaml
services:
  snapcast-heos:
    image: ghcr.io/holzhaus/snapcast-heos:main
    restart: unless-stopped
    network_mode: host
    environment:
      SH_SNAPSERVER_HOST: snapserver.local
      SH_HOST_ID: snapcast-heos-living-room
      SH_HEOS_PLAYER: Living Room
    read_only: true
    cap_drop: [ALL]
    security_opt: [no-new-privileges:true]
```

### Bridge networking

Without host networking, SSDP discovery does not work and the container's own address is not
reachable from the HEOS player. Set the HEOS device address and the URL under which the player can
reach the published port:

```yaml
services:
  snapcast-heos:
    image: ghcr.io/holzhaus/snapcast-heos:main
    restart: unless-stopped
    ports:
      - 8080:8080
    environment:
      SH_SNAPSERVER_HOST: snapserver.local
      SH_HOST_ID: snapcast-heos-living-room
      SH_HEOS_HOST: 192.168.1.50
      SH_HEOS_PLAYER: Living Room
      SH_STREAM_URL: http://192.168.1.10:8080/stream.wav
    read_only: true
    cap_drop: [ALL]
    security_opt: [no-new-privileges:true]
```

Here `192.168.1.50` is any HEOS device and `192.168.1.10` is the Docker host.

The image has no shell, runs as user `65532` and needs no writable paths or capabilities, so the
restrictions in the examples above are safe to keep.

### Health checks

The image reports its health to Docker through `snapcast-heos healthcheck`, which requests
`/healthz` from the running bridge. For Kubernetes, point an HTTP probe at that endpoint:

```yaml
livenessProbe:
  httpGet:
    path: /healthz
    port: 8080
```

The endpoint shows that the bridge is running and serving. It does not report whether Snapcast or
the HEOS player are reachable, because the bridge reconnects to them on its own.

## Configuration

Every option can be set as an environment variable or as a command-line flag (see `--help`). The
variables share the prefix `SH_` (short for Snapcast-HEOS), so that the variables Kubernetes
creates for other services in the namespace, such as `SNAPSERVER_PORT` for a service named
`snapserver`, do not change the configuration.

| Variable | Flag | Default | Description |
| --- | --- | --- | --- |
| `SH_SNAPSERVER_HOST` | `--snapserver-host` | *(required)* | Hostname or IP address of the Snapcast server. |
| `SH_SNAPSERVER_PORT` | `--snapserver-port` | `1704` | Stream port of the Snapcast server. |
| `SH_SNAPSERVER_CONTROL_PORT` | `--snapserver-control-port` | `1705` | Port of the Snapcast server's JSON-RPC control interface, used for track metadata. |
| `SH_DISABLE_METADATA` | `--disable-metadata` | `false` | Do not read track metadata from the Snapcast server. |
| `SH_CLIENT_NAME` | `--client-name` | `snapcast-heos` | Client name shown in Snapcast. |
| `SH_HOST_ID` | `--host-id` | MAC address | Unique client ID. Set it, because a container's MAC address changes when it is recreated, and Snapcast would then forget the client's group and volume. |
| `SH_HEOS_HOST` | `--heos-host` | SSDP discovery | IP address of any HEOS device in the system. |
| `SH_HEOS_PLAYER` | `--heos-player` | the only player | Name or player ID of the HEOS player. Required if the system has more than one player. |
| `SH_LISTEN` | `--listen` | `0.0.0.0:8080` | Address of the HTTP stream server. |
| `SH_STREAM_URL` | `--stream-url` | derived | URL under which the HEOS player can reach the stream. Defaults to the local address used to reach the HEOS device. |
| `SH_UPNP_STREAM` | `--upnp-stream` | `true` | Play the stream over UPnP, so that the HEOS player shows the current track. With `false`, the stream is started with the HEOS CLI and the player shows `Url Stream`. |
| `SH_SYNC_VOLUME` | `--sync-volume` | `false` | Apply the Snapcast volume to the HEOS player. Muting the client stops playback in any case. |
| `SH_SYNC_VOLUME_MAX` | `--sync-volume-max` | `100` | HEOS volume in percent that a Snapcast volume of 100% is mapped to. Lower Snapcast volumes are scaled accordingly. |
| `RUST_LOG` | | `info` | Log level, for example `debug` or `snapcast_heos=debug`. |

> [!WARNING]
> New Snapcast clients start at 100% volume. With `SH_SYNC_VOLUME` enabled, the bridge sets the
> HEOS player to that volume when playback starts. Set `SH_SYNC_VOLUME_MAX` to a safe level, or
> lower the client's volume in Snapcast first. With `SH_SYNC_VOLUME_MAX=40`, for example, 100% in
> Snapcast sets the HEOS player to 40% and 50% sets it to 20%.

## Track metadata

The bridge reads the title, artist and album of the current track from the JSON-RPC control
interface of the Snapcast server (TCP port `1705`). To find its own client, it looks for the client
ID `SH_HOST_ID`, or for the client name `SH_CLIENT_NAME` if no host ID is set. If the control
interface is unreachable, the bridge logs a warning and keeps playing without metadata.

By default, the bridge plays the stream through the UPnP media renderer of the HEOS device (TCP
port `60006` on the device of the selected player), which shows the metadata sent along with the
stream URL. Each track is played as a stream of its own: when the track changes, the bridge
announces the next stream with the new metadata, and the player switches to it without a gap. The
name of the Snapcast stream is shown if a track has no title or album.

With `SH_UPNP_STREAM=false`, the bridge starts the stream with the HEOS CLI instead. HEOS then
shows `Url Stream` as title, artist and album: the CLI has no way to name a stream, and HEOS
ignores the ICY metadata that the bridge sends to players that ask for it.

## Building

```sh
docker build -t snapcast-heos .
```

To build and test without Docker, see [CONTRIBUTING.md](CONTRIBUTING.md).

## License

This program is free software: you can redistribute it and/or modify it under the terms of the
[GNU General Public License, version 3](LICENSE.md).
